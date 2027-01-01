//! `CALL (x) { }` runs a read once for each row before it (#939). The rows follow Neo4j 5: a
//! body that gives no rows drops the outer row, an aggregate with no grouping key always gives
//! one, and `ORDER BY`, `SKIP`, `LIMIT`, and `DISTINCT` apply within each outer row.

use humemdb::{Database, Value};
use rusqlite::{Connection, StatementStatus};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE person(id INT64, name STRING, age INT64, score DOUBLE, nick STRING,
                                  born DATE, vip BOOL, PRIMARY KEY (id));
         CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT);
         CREATE REL TABLE knows(FROM person TO person);
         INSERT INTO person VALUES (1, 'Ann', 30, 30.0, 'x', '2020-01-01', 1),
             (2, 'Bob', 25, 2.5, 'X', '2021-02-03', 0), (3, 'Cid', NULL, NULL, NULL, NULL, NULL);
         INSERT INTO topic VALUES (1, 'rust'), (2, 'Ann');
         INSERT INTO knows(src, dst) VALUES (1, 2), (2, 3), (1, 3);",
    )
    .unwrap();
    // a date is compared only where an index finds the values stored in another form
    let error = db
        .cypher("MATCH (p:person) RETURN DISTINCT p.born AS v", &[])
        .unwrap_err()
        .to_string();
    db.execute_batch(&error[error.find("CREATE INDEX").unwrap()..])
        .unwrap();
    db
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => format!("{f:?}"),
        Value::Boolean(b) => b.to_string(),
        Value::Text(t) => t.clone(),
        Value::List(xs) => format!("[{}]", xs.iter().map(cell).collect::<Vec<_>>().join(",")),
        other => format!("{other:?}"),
    }
}

/// The rows of a result: cells joined by `,` and rows by `; `.
fn text(rows: &[Vec<Value>]) -> String {
    rows.iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(","))
        .collect::<Vec<_>>()
        .join("; ")
}

fn run(db: &Database, query: &str, params: &[(&str, Value)]) -> (Vec<String>, Vec<Vec<Value>>) {
    let rows = db
        .cypher(query, params)
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    (rows.columns.to_vec(), rows.to_values())
}

/// Each query with its rows. Without an `ORDER BY` the order is not fixed, so they are sorted.
#[track_caller]
fn check(cases: &[(&str, &str)]) {
    let db = db();
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(q, want)| {
            let mut rows = run(&db, q, &[]).1;
            if !q.contains("ORDER BY") {
                rows.sort_by_key(|r| text(std::slice::from_ref(r)));
            }
            let got = text(&rows);
            (got != *want).then(|| format!("{q}: {got}, not {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_row_runs_the_body_once_for_itself() {
    check(&[
        // an aggregate gives a row also where nothing matches
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,1; Cid,0",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH f ORDER BY f.name RETURN collect(f.name) AS names, sum(f.age) AS s, min(f.age) AS low, count(*) AS n } RETURN p.name, names, s, low, n ORDER BY p.name",
            "Ann,[Bob,Cid],25,25,2; Bob,[Cid],0,null,1; Cid,[],0,null,0",
        ),
        // rows drop the outer row where the body gives none
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f } RETURN p.name, f ORDER BY p.name, f",
            "Ann,Bob; Ann,Cid; Bob,Cid",
        ),
        // a grouping key makes the aggregate give no row for no input
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f, count(*) AS n } RETURN p.name, f, n ORDER BY p.name, f",
            "Ann,Bob,1; Ann,Cid,1; Bob,Cid,1",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN p.name AS who, count(f) AS n } RETURN who, n ORDER BY who",
            "Ann,2; Bob,1",
        ),
        // ORDER BY and LIMIT and SKIP are per outer row
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f ORDER BY f DESC LIMIT 1 } RETURN p.name, f ORDER BY p.name",
            "Ann,Cid; Bob,Cid",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f ORDER BY f.name SKIP 1 LIMIT 5 } RETURN p.name, f.name ORDER BY p.name",
            "Ann,Cid",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f LIMIT 0 } RETURN p.name, f",
            "",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n ORDER BY n SKIP 1 } RETURN p.name, n",
            "",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN DISTINCT p.name = 'Ann' AS ann } RETURN p.name, ann ORDER BY p.name",
            "Ann,true; Bob,false",
        ),
        // equal outer rows stay apart
        (
            "UNWIND [1, 1, 3] AS i CALL (i) { MATCH (p:person) WHERE p.id >= i RETURN count(*) AS n } RETURN i, n ORDER BY i",
            "1,3; 1,3; 3,1",
        ),
        (
            "UNWIND [1, 1] AS i CALL (i) { MATCH (p:person {id: i})-[:knows]->(f) RETURN f.name AS f ORDER BY f LIMIT 1 } RETURN i, f",
            "1,Bob; 1,Bob",
        ),
        (
            "UNWIND [1, 1] AS i CALL (i) { MATCH (p:person {id: i})-[:knows]->(f) RETURN count(DISTINCT f) AS n } RETURN i, n",
            "1,2; 1,2",
        ),
        // a null import matches nothing
        (
            "MATCH (p:person) OPTIONAL MATCH (p)-[:knows]->(q) CALL (q) { MATCH (q)-[:knows]->(r) RETURN count(r) AS n } RETURN p.name, q.name, n ORDER BY p.name, q.name",
            "Ann,Bob,1; Ann,Cid,0; Bob,Cid,0; Cid,null,0",
        ),
        (
            "MATCH (p:person) OPTIONAL MATCH (p)-[:knows]->(q) CALL (q) { MATCH (q)-[:knows]->(r) RETURN r.name AS r } RETURN p.name, q.name, r",
            "Ann,Bob,Cid",
        ),
        (
            "MATCH (p:person) OPTIONAL MATCH (p)-[:knows]->(q) CALL (q) { RETURN q.name AS n } RETURN p.name, n ORDER BY p.name, n",
            "Ann,Bob; Ann,Cid; Bob,Cid; Cid,null",
        ),
        // OPTIONAL MATCH and a second clause in the body
        (
            "MATCH (p:person) CALL (p) { OPTIONAL MATCH (p)-[:knows]->(f) RETURN f.name AS f } RETURN p.name, f ORDER BY p.name, f",
            "Ann,Bob; Ann,Cid; Bob,Cid; Cid,null",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH count(f) AS n WHERE n > 0 MATCH (q:person {id: n}) RETURN q.name AS q, n + p.id AS m } RETURN p.name, q, m ORDER BY p.name",
            "Ann,Bob,3; Bob,Ann,3",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH count(f) AS n WHERE n = 0 RETURN n } RETURN p.name, n",
            "Cid,0",
        ),
        // UNION inside the body, per outer row
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f UNION MATCH (p)<-[:knows]-(f) RETURN f } RETURN p.name, f.name ORDER BY p.name, f.name",
            "Ann,Bob; Ann,Cid; Bob,Ann; Bob,Cid; Cid,Ann; Cid,Bob",
        ),
        (
            "UNWIND [1, 1] AS i CALL (i) { RETURN i + 1 AS x UNION RETURN i + 1 AS x } RETURN i, x",
            "1,2; 1,2",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n UNION ALL MATCH (p)<-[:knows]-(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name, n",
            "Ann,0; Ann,2; Bob,1; Bob,1; Cid,0; Cid,2",
        ),
        // the older importing WITH, and CALL (*)
        (
            "MATCH (p:person) CALL { WITH p MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,1; Cid,0",
        ),
        (
            "MATCH (p:person) CALL { WITH p MATCH (p)-[:knows]->(f) RETURN f.name AS f UNION WITH p MATCH (p)<-[:knows]-(f) RETURN f.name AS f } RETURN p.name, f ORDER BY p.name, f",
            "Ann,Bob; Ann,Cid; Bob,Ann; Bob,Cid; Cid,Ann; Cid,Bob",
        ),
        // after an importing WITH drops the variable, its name is free again
        (
            "MATCH (p:person) CALL { WITH p WITH count(*) AS one MATCH (p:person) RETURN count(p) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,3; Bob,3; Cid,3",
        ),
        (
            "MATCH (p:person) CALL (*) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,1; Cid,0",
        ),
        (
            "MATCH (p:person) CALL { WITH * MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,1; Cid,0",
        ),
        // of no rows, what an expression binds itself is still there
        (
            "UNWIND [1] AS i CALL () { UNWIND [] AS y RETURN count(*) = 0 AND any(x IN [1] WHERE x = 1) AS ok } RETURN ok",
            "true",
        ),
        // the scope clause keeps its variables after a WITH
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH count(f) AS n RETURN p.name AS who, n } RETURN who, n ORDER BY who",
            "Ann,2; Bob,1; Cid,0",
        ),
        // clauses after the CALL
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } WITH p, n WHERE n > 0 RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,1",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f } MATCH (f)-[:knows]->(g) RETURN p.name, f.name, g.name",
            "Ann,Bob,Cid",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } CALL (p, n) { MATCH (p)<-[:knows]-(g) WITH count(g) AS c RETURN c + n AS m } RETURN p.name, m ORDER BY p.name",
            "Ann,2; Bob,2; Cid,2",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN sum(n) AS s, count(*) AS rows",
            "3,3",
        ),
        // a relationship, a path length, and an EXISTS of an import
        (
            "MATCH (p:person)-[k:knows]->() CALL (k) { RETURN endNode(k).name AS b } RETURN p.name, b ORDER BY p.name, b",
            "Ann,Bob; Ann,Cid; Bob,Cid",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows*1..2]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,3; Bob,1; Cid,0",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (f:person) WHERE EXISTS { (p)-[:knows]->(f) } RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,1; Cid,0",
        ),
        // not leading, and no import
        (
            "MATCH (p:person) CALL () { MATCH (t:topic) RETURN count(t) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,2; Cid,2",
        ),
        ("CALL { RETURN 1 AS x } RETURN x", "1"),
        // projections in a row inside one body
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH f ORDER BY f.name DESC LIMIT 1 RETURN count(f) AS n, collect(f.name) AS names } RETURN p.name, n, names ORDER BY p.name",
            "Ann,1,[Cid]; Bob,1,[Cid]; Cid,0,[]",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH f.name AS f, count(*) AS c RETURN max(c) AS m, count(*) AS groups } RETURN p.name, m, groups ORDER BY p.name",
            "Ann,1,2; Bob,1,1; Cid,null,0",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH count(f) AS n RETURN sum(n) + 1 AS m } RETURN p.name, m ORDER BY p.name",
            "Ann,3; Bob,2; Cid,1",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH collect(f) AS fs UNWIND fs AS f RETURN f.name AS f } RETURN p.name, f ORDER BY p.name, f",
            "Ann,Bob; Ann,Cid; Bob,Cid",
        ),
        (
            "MATCH (p:person) CALL (p) { UNWIND [p.id, p.id] AS x RETURN DISTINCT x ORDER BY x LIMIT 3 } RETURN p.name, x ORDER BY p.name",
            "Ann,1; Bob,2; Cid,3",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows*]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,3; Bob,1; Cid,0",
        ),
        (
            "MATCH (p:person) WHERE p.name <> 'Cid' CALL (p) { MATCH (q:person {name: 'Cid'}) MATCH s = shortestPath((p)-[:knows*..3]->(q)) RETURN length(s) AS d } RETURN p.name, d ORDER BY p.name",
            "Ann,1; Bob,1",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]-(f) RETURN count(f) AS n, count(DISTINCT f.name) AS d } RETURN p.name, n, d ORDER BY p.name",
            "Ann,2,2; Bob,2,2; Cid,2,2",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN collect({name: f.name}) AS m } RETURN p.name, size(m) AS n ORDER BY p.name",
            "Ann,2; Bob,1; Cid,0",
        ),
        // names inside the braces are their own, and patterns that nothing reads still count
        (
            "MATCH (p:person), (f:topic) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, f.name, n ORDER BY p.name, f.name",
            "Ann,Ann,2; Ann,rust,2; Bob,Ann,1; Bob,rust,1; Cid,Ann,0; Cid,rust,0",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (:topic) RETURN count(*) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,2; Cid,2",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (:topic) RETURN p.name AS x } RETURN count(*) AS n",
            "6",
        ),
        (
            "MATCH (:person) CALL () { RETURN 1 AS x } RETURN count(x) AS n",
            "3",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (t:topic) RETURN t.name AS t ORDER BY t LIMIT 1 } MATCH (t2:topic {name: t}) RETURN p.name, t2.id ORDER BY p.name",
            "Ann,2; Bob,2; Cid,2",
        ),
        (
            "MATCH (p:person)-[:knows]->(f) CALL (f) { RETURN 1 AS x } RETURN DISTINCT p.name, x ORDER BY p.name",
            "Ann,1; Bob,1",
        ),
        // the order of the rows before the CALL stays
        (
            "MATCH (p:person) WITH p ORDER BY p.name DESC CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, n",
            "Cid,0; Bob,1; Ann,2",
        ),
        (
            "MATCH (p:person) WITH p ORDER BY p.name DESC CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f ORDER BY f DESC } RETURN p.name, f /* ORDER BY of the body */",
            "Bob,Cid; Ann,Cid; Ann,Bob",
        ),
        (
            "MATCH (p:person) WITH collect(p) AS ps UNWIND ps AS p CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,2; Bob,1; Cid,0",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) > 0 AS has, avg(f.age) AS a, collect(f.age) AS ages } OPTIONAL MATCH (p)<-[:knows]-(g) RETURN p.name, has, a, size(ages), count(g) ORDER BY p.name",
            "Ann,true,25.0,1,0; Bob,true,null,0,1; Cid,false,null,0,2",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WITH DISTINCT [f.name] AS l RETURN l[0] AS x ORDER BY x DESC LIMIT 1 } RETURN p.name, x ORDER BY p.name",
            "Ann,Cid; Bob,Cid",
        ),
        (
            "UNWIND [1] AS i CALL (i) { RETURN 1 / count(*) AS x } RETURN x",
            "1",
        ),
        (
            "UNWIND [1] AS i CALL (i) { WITH i, 1 AS a WITH i, a RETURN i + a AS x } RETURN x",
            "2",
        ),
        (
            "UNWIND [1, 2] AS i CALL (i) { RETURN count(*) AS n ORDER BY count(*) + 1 LIMIT 1 } RETURN i, n ORDER BY i",
            "1,1; 2,1",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN sum(COUNT { (f)-[:knows]->() }) AS n } RETURN p.name, n ORDER BY p.name",
            "Ann,1; Bob,0; Cid,0",
        ),
    ]);
    let db = db();
    let q = "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) WHERE f.name <> $skip \
             RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name";
    let skip = Value::Text("Bob".to_owned());
    let rows = run(&db, q, &[("skip", skip)]).1;
    assert_eq!(text(&rows), "Ann,1; Bob,1; Cid,0");
    let q = "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f \
             ORDER BY f SKIP $s LIMIT $l } RETURN p.name, f ORDER BY p.name";
    let params = [("s", Value::Integer(1)), ("l", Value::Integer(1))];
    assert_eq!(text(&run(&db, q, &params).1), "Ann,Cid");
    // whole nodes come out of the body and pass it
    let q = "MATCH (p:person) WHERE p.id = 1 CALL (p) { MATCH (p)-[:knows]->(f) RETURN f \
             ORDER BY f.name LIMIT 1 UNION ALL MATCH (p) RETURN p AS f } RETURN p, f";
    let rows = run(&db, q, &[]).1;
    let got: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
    assert_eq!(got.len(), 2);
    assert!(got[0].contains("Ann") && got[0].contains("Bob"), "{got:?}");
    assert!(!got[1].contains("Bob"), "{got:?}");
}

#[test]
fn what_a_call_cannot_run_is_refused() {
    let db = db();
    for (q, says) in [
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) + COUNT { (q:person) WHERE q.id = 1 } AS n } RETURN n",
            "inside a CALL",
        ),
        (
            "UNWIND [1] AS i CALL () { MATCH (p:person) RETURN DISTINCT 1 AS x ORDER BY COUNT { (p)-[:knows]->() } LIMIT 3 } RETURN x",
            "inside a CALL",
        ),
        (
            "MATCH (p:person) CALL (p) { RETURN 1 AS p } RETURN p",
            "imported",
        ),
        (
            "MATCH (p:person) CALL (p) { WITH 1 AS p RETURN p AS x } RETURN x",
            "imported",
        ),
        (
            "MATCH (p:person) CALL () { RETURN 1 AS p } RETURN p",
            "already declared",
        ),
        (
            "MATCH (p:person) CALL (p) { RETURN p } RETURN p",
            "already declared",
        ),
        (
            "MATCH (p:person) CALL (p) { RETURN * } RETURN p",
            "name the columns",
        ),
        (
            "MATCH (p:person) CALL () { RETURN p.name AS n } RETURN n",
            "not defined",
        ),
        (
            "MATCH (p:person) CALL { MATCH (q:person) WHERE q.id = p.id RETURN q.id AS n } RETURN n",
            "not defined",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN p.age + count(f) AS n } RETURN n",
            "Ambiguous",
        ),
        (
            "MATCH (p:person) CALL (p) { CALL (p) { RETURN 1 AS x } RETURN x } RETURN x",
            "ext.call_subquery",
        ),
        (
            "OPTIONAL CALL () { RETURN 1 AS x } RETURN x",
            "ext.call_subquery",
        ),
        (
            "MATCH (p:person) CALL (p) { SET p.age = 1 RETURN 1 AS x } RETURN x",
            "ext.call_subquery",
        ),
        (
            "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f } SET p.age = 1",
            "ext.call_subquery",
        ),
        (
            "MATCH (p:person) CALL (p) { RETURN 1 AS x } RETURN x UNION RETURN 1 AS x",
            "ext.call_subquery",
        ),
        (
            "MATCH path = (p:person)-[:knows]->() CALL (path) { RETURN length(path) AS n } RETURN n",
            "ext.call_subquery",
        ),
    ] {
        let error = match db.cypher(q, &[]) {
            Ok(rows) => panic!("{q}: {}", text(&rows.to_values())),
            Err(e) => e.to_string(),
        };
        assert!(error.contains(says), "{q}: {error}");
    }
}

/// The rows before a CALL are numbered in the order they are read, which the copy does not keep.
#[cfg(feature = "analytics")]
#[test]
fn a_call_stays_on_sqlite() {
    // a database in memory has no copy
    let path = std::env::temp_dir().join(format!("humemdb-call-duck-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(
        "CREATE NODE TABLE person(id INT64, name STRING, age INT64, PRIMARY KEY (id));
         CREATE REL TABLE knows(FROM person TO person);
         INSERT INTO person VALUES (1, 'Ann', 30), (2, 'Bob', 25), (3, 'Cid', NULL);
         INSERT INTO knows(src, dst) VALUES (1, 2), (2, 3), (1, 3);",
    )
    .unwrap();
    for q in [
        "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN p.name, n ORDER BY p.name",
        "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f ORDER BY f DESC LIMIT 1 } RETURN p.name, f ORDER BY p.name",
        "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN f.name AS f UNION MATCH (p)<-[:knows]-(f) RETURN f.name AS f } RETURN p.name, f ORDER BY p.name, f",
        "MATCH (p:person) CALL (p) { MATCH (p)-[:knows]->(f) RETURN collect(f.name) AS f, sum(f.age) AS s } RETURN p.name, size(f), s ORDER BY p.name",
    ] {
        let routed = db.cypher_on(q, &[], humemdb::Engine::DuckDb).unwrap();
        assert_eq!(routed.engine, humemdb::Engine::Sqlite, "{}", routed.reason);
        assert_eq!(
            text(&routed.rows.to_values()),
            text(&run(&db, q, &[]).1),
            "{q}"
        );
    }
    drop(db);
    for end in ["", "-wal", "-shm", "-duckdb"] {
        let _ = std::fs::remove_file(format!("{}{end}", path.display()));
    }
}

/// The virtual machine steps of a read whose values are literals, and its row count, on a ring
/// of `people`, each of whom knows the next two.
fn steps(people: u32, query: &str) -> (usize, i32) {
    let path = std::env::temp_dir().join(format!(
        "humemdb-call-{}-{people}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(&format!(
        "CREATE NODE TABLE person(id INT64, name STRING, PRIMARY KEY (id));
         CREATE REL TABLE knows(FROM person TO person);
         WITH RECURSIVE n(i) AS (VALUES (1) UNION ALL SELECT i + 1 FROM n WHERE i < {people})
         INSERT INTO person SELECT i, 'p' || i FROM n;
         INSERT INTO knows(src, dst) SELECT id, id % {people} + 1 FROM person;
         INSERT INTO knows(src, dst) SELECT id, (id + 1) % {people} + 1 FROM person;"
    ))
    .unwrap();
    let explained = db.explain(query, &[]).unwrap();
    let step = explained.steps.into_iter().rfind(|s| s.kind == "query");
    let sql = step.unwrap().sql.unwrap();
    let connection = Connection::open(&path).unwrap();
    humemdb_conformance::register_functions(&connection).unwrap();
    let mut statement = connection.prepare(&sql).unwrap();
    let mut rows = statement.raw_query();
    let mut count = 0;
    while rows.next().unwrap().is_some() {
        count += 1;
    }
    drop(rows);
    let steps = statement.get_status(StatementStatus::VmStep);
    drop(statement);
    drop(connection);
    drop(db);
    for end in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{end}", path.display()));
    }
    (count, steps)
}

#[test]
fn the_work_follows_the_rows_before_the_call_not_the_tables() {
    let bodies = [
        "MATCH (p)-[:knows]->(f) RETURN f.name AS x",
        "MATCH (p)-[:knows]->(f) RETURN count(f) AS x",
        "MATCH (p)-[:knows]->(f) RETURN f.name AS x ORDER BY x LIMIT 1",
        "MATCH (p)-[:knows]-(f) RETURN count(DISTINCT f) AS x",
        "MATCH (p)-[:knows]->(f) RETURN f.name AS x UNION MATCH (p)<-[:knows]-(f) RETURN f.name AS x",
        "MATCH (p)-[:knows]->(f) WITH f MATCH (f)-[:knows]->(g) RETURN count(g) AS x",
        "MATCH (p)-[:knows*1..2]->(f) RETURN count(f) AS x",
        "OPTIONAL MATCH (p)-[:knows]->(f) WITH f.name AS n ORDER BY n RETURN collect(n) AS x",
    ];
    let grown: Vec<String> = bodies
        .iter()
        .filter_map(|body| {
            let query =
                format!("MATCH (p:person {{id: 1}}) CALL (p) {{ {body} }} RETURN p.name, x");
            let (rows, small) = steps(100, &query);
            let (same, large) = steps(10_000, &query);
            assert_eq!(rows, same, "{query}");
            assert!(rows > 0, "{query}");
            (large > small * 2).then(|| format!("{body}: {small} steps, then {large}"))
        })
        .collect();
    assert!(grown.is_empty(), "{}", grown.join("\n"));

    // with every row of a table before the CALL, the work grows as the table does
    let grown: Vec<String> = bodies
        .iter()
        .filter_map(|body| {
            let query = format!("MATCH (p:person) CALL (p) {{ {body} }} RETURN p.name, x");
            let (_, small) = steps(100, &query);
            let (_, large) = steps(2_000, &query);
            (large > small * 40).then(|| format!("{body}: {small} steps, then {large}"))
        })
        .collect();
    assert!(grown.is_empty(), "{}", grown.join("\n"));
}

#[test]
fn unread_patterns_of_a_call_are_counted_part_by_part() {
    let db = db();
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES (4) UNION ALL SELECT i + 1 FROM n WHERE i < 1100)
         INSERT INTO person(id) SELECT i FROM n;",
    )
    .unwrap();
    for q in [
        "UNWIND [1] AS i CALL () { MATCH (:person) RETURN count(*) AS n UNION ALL \
         MATCH (:person) RETURN count(*) AS n } RETURN n",
        "UNWIND [1] AS i CALL () { MATCH (:person), (:person) RETURN DISTINCT 1 AS x } RETURN x",
        "UNWIND [1] AS i CALL () { MATCH (:person) RETURN 1 AS x } RETURN count(*)",
    ] {
        db.cypher(q, &[]).unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    for q in [
        "UNWIND [1] AS i CALL () { MATCH (:person), (:person) RETURN 1 AS x } RETURN x",
        "UNWIND [1] AS i CALL () { MATCH (:person) RETURN 1 AS x } \
         CALL () { MATCH (:person) RETURN 1 AS y } RETURN x",
        "MATCH (:person) CALL () { MATCH (:person) RETURN count(*) AS n } RETURN n",
    ] {
        let error = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
        assert!(error.contains("MAX_UNREAD_PRODUCT"), "{q}: {error}");
    }
}

#[test]
fn a_chain_of_aggregating_calls_runs_up_to_what_sqlite_takes() {
    let chain = |n: usize| {
        let calls: String = (0..n)
            .map(|i| format!("CALL (p) {{ MATCH (p)-[:knows]->(f) RETURN count(f) AS n{i} }} "))
            .collect();
        format!("MATCH (p:person {{id: 1}}) {calls}MATCH (p)-[:knows*]->(g) RETURN count(g), n0")
    };
    assert_eq!(text(&run(&db(), &chain(7), &[]).1), "3,2");
    for n in [8, 40] {
        let error = db()
            .cypher(&chain(n), &[])
            .map(|_| ())
            .unwrap_err()
            .to_string();
        assert!(error.contains("ext.call_subquery"), "{error}");
    }
}

/// The restricted patterns in the bodies add to what SQLite expands: the statement failed with
/// "too many CTEs" where the plan without them runs.
#[test]
fn restricting_the_patterns_of_calls_stays_within_what_sqlite_takes() {
    let db = db();
    let start = "MATCH (p:person {id: 1}) ";
    let walks: String = (0..5)
        .map(|i| format!("CALL (p) {{ MATCH (p)-[:knows*1..2]->(f) RETURN count(f) AS n{i} }} "))
        .collect();
    let steps: String = (0..6)
        .map(|i| {
            format!("CALL (p) {{ MATCH (p)-[:knows]-(f)-[:knows]-(g) RETURN count(g) AS n{i} }} ")
        })
        .collect();
    for (calls, want) in [(walks, "3"), (steps, "2")] {
        let q = format!("{start}{calls}RETURN n0");
        assert_eq!(text(&run(&db, &q, &[]).1), want, "{q}");
    }
}

/// A leading `WITH *` that does more than import was read as an ordinary `WITH` of no variable,
/// so that the patterns after it matched anything.
#[test]
fn an_importing_with_that_does_more_is_refused() {
    let db = db();
    let one = "MATCH (p:person {id: 1}) ";
    let body = "MATCH (p)-[:knows]->(f) RETURN count(f) AS n } RETURN n";
    for with in [
        "WITH *, 1 AS k",
        "WITH DISTINCT *",
        "WITH * WHERE p.id > 1",
        "WITH * ORDER BY p.id",
        "WITH * SKIP 1",
        "WITH * LIMIT 1",
    ] {
        let q = format!("{one}CALL {{ {with} {body}");
        let error = db.cypher(&q, &[]).map(|_| ()).unwrap_err().to_string();
        assert!(error.contains("importing WITH"), "{q}: {error}");
    }
    for with in ["WITH *", "WITH path"] {
        let q = format!(
            "MATCH path = (p:person)-[:knows]->() CALL {{ {with} MATCH (p:person) RETURN count(*) AS n }} RETURN n"
        );
        let error = db.cypher(&q, &[]).map(|_| ()).unwrap_err().to_string();
        assert!(error.contains("not the path itself"), "{q}: {error}");
    }
}

/// Two nodes of 1,000 columns are more than SQLite takes in one `SELECT`: what `DISTINCT`, a
/// grouping, or a `UNION` in a CALL compares is the body's values and the outer row (#1301).
#[test]
fn a_call_compares_its_values_not_the_columns_of_wide_outer_nodes() {
    let db = Database::open_in_memory().unwrap();
    let columns: String = (1..1000).map(|i| format!(", c{i} INT64")).collect();
    db.execute_batch(&format!(
        "CREATE NODE TABLE t(id INT64{columns}, PRIMARY KEY (id));
         INSERT INTO t(id, c999) VALUES (1, 10), (2, 20);"
    ))
    .unwrap();
    for (body, want) in [
        ("RETURN DISTINCT 1 AS x", "1; 1; 1; 1"),
        (
            "UNWIND [2, 1, 2] AS i RETURN DISTINCT i AS x ORDER BY x",
            "1; 2; 1; 2; 1; 2; 1; 2",
        ),
        (
            "UNWIND [2, 1, 2] AS i RETURN DISTINCT i AS x ORDER BY x DESC LIMIT 1",
            "2; 2; 2; 2",
        ),
        (
            "UNWIND [1, 1] AS i WITH DISTINCT i RETURN i AS x",
            "1; 1; 1; 1",
        ),
        (
            "UNWIND [1, 1] AS i RETURN i AS x, count(*) AS n",
            "1; 1; 1; 1",
        ),
        (
            "UNWIND [1, 1] AS i RETURN DISTINCT i AS x, count(*) AS n",
            "1; 1; 1; 1",
        ),
        ("RETURN 1 AS x UNION RETURN 1 AS x", "1; 1; 1; 1"),
        (
            "RETURN 1 AS x UNION RETURN 2 AS x",
            "1; 1; 1; 1; 2; 2; 2; 2",
        ),
    ] {
        let q = format!("MATCH (a:t), (b:t) CALL () {{ {body} }} RETURN x");
        let mut got: Vec<String> = run(&db, &q, &[]).1.iter().map(|r| cell(&r[0])).collect();
        // the order is fixed within an outer row only
        let mut want: Vec<&str> = want.split("; ").collect();
        got.sort();
        want.sort_unstable();
        assert_eq!(got, want, "{q}");
    }
    // the outer nodes are still there after the CALL, and rows of equal values stay apart
    check_in(
        &db,
        "MATCH (a:t), (b:t) CALL () { RETURN DISTINCT 1 AS x } \
         RETURN a.c999, b.c999, x ORDER BY a.id, b.id",
        "10,10,1; 10,20,1; 20,10,1; 20,20,1",
    );
    check_in(
        &db,
        "MATCH (a:t), (b:t) CALL () { RETURN 1 AS x UNION RETURN 1 AS x } \
         RETURN a.c999, b.c999, x ORDER BY a.id, b.id",
        "10,10,1; 10,20,1; 20,10,1; 20,20,1",
    );
}

#[track_caller]
fn check_in(db: &Database, query: &str, want: &str) {
    assert_eq!(text(&run(db, query, &[]).1), want, "{query}");
}
