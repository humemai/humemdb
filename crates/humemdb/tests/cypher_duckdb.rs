//! A Cypher read on the analytical copy (#49, feature `analytics`): every form that the router sends to
//! DuckDB is run on both engines with `Database::cypher_on`, and the answers must be the same; a form
//! that the router does not prove stays on SQLite and says why. The data holds NULLs, duplicate edges,
//! self loops, text that differs in case only, integers past 2^53, and a property of mixed types.
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "humemdb-cypher-duckdb-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn graph(name: &str) -> Database {
    let db = Database::open(scratch(name).join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, score REAL, big INTEGER);
         CREATE TABLE thing(id INTEGER PRIMARY KEY, tag);
         CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), w INTEGER,
             PRIMARY KEY (src, dst));
         CREATE TABLE met(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), at INTEGER);
         INSERT INTO person VALUES
            (1,'a',10,1.5,9007199254740993),
            (2,'B',NULL,2.5,9007199254740992),
            (3,'c',30,NULL,-9007199254740993),
            (4,'A',40,4.5,NULL),
            (5,'b',40,4.5,9223372036854775807),
            (6,'ä',50,0.5,0);
         INSERT INTO thing VALUES (1,'x'),(2,7),(3,'7'),(4,NULL),(5,2.5);
         INSERT INTO knows VALUES (1,2,1),(2,3,2),(1,3,3),(3,1,4),(3,3,5),(2,4,6),(4,1,7),(5,5,8),(4,5,NULL);
         INSERT INTO met VALUES (1,2,1),(1,2,1),(2,1,2),(3,3,3),(3,3,3),(4,4,NULL);",
    )
    .unwrap();
    db
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Route {
    Duck,
    Sqlite,
}

fn key(
    db: &Database,
    q: &str,
    p: &[(&str, Value)],
    engine: Engine,
) -> (Vec<String>, Engine, String) {
    let r = db
        .cypher_on(q, p, engine)
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut rows: Vec<String> = r
        .rows
        .to_values()
        .iter()
        .map(|v| format!("{v:?}"))
        .collect();
    if !q.to_lowercase().contains("order by") {
        rows.sort();
    }
    (rows, r.engine, r.reason.to_string())
}

/// Run on both engines: the same rows, on the engine expected.
fn check(db: &Database, cases: &[(&str, Route)]) {
    let mut bad = Vec::new();
    for (q, want) in cases {
        let (a, ea, _) = key(db, q, &[], Engine::Sqlite);
        let (b, eb, why) = key(db, q, &[], Engine::DuckDb);
        assert_eq!(ea, Engine::Sqlite);
        eprintln!("{eb:?}: {q}\n    {why}");
        if a != b {
            bad.push(format!("WRONG ANSWER {q}\n  sqlite {a:?}\n  other  {b:?}"));
        }
        let got = if eb == Engine::DuckDb {
            Route::Duck
        } else {
            Route::Sqlite
        };
        if got != *want {
            bad.push(format!("ROUTE {q}: wanted {want:?}, got {got:?} ({why})"));
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn whole_graph_patterns_run_on_the_copy_with_sqlites_answer() {
    let db = graph("whole");
    check(
        &db,
        &[
            (
                "MATCH (a:person)-[:knows]->(b:person)-[:knows]->(c:person), (a)-[:knows]->(c) RETURN count(*) AS n",
                Route::Duck,
            ),
            (
                "MATCH (a:person)-[:knows]->(b:person)-[:knows]->(c:person), (a)-[:knows]->(c) RETURN a.name AS a, b.name AS b, c.name AS c ORDER BY a, b, c",
                Route::Duck,
            ),
            // a self loop and a duplicate edge
            (
                "MATCH (a:person)-[:met]->(b:person) RETURN count(*) AS n",
                Route::Duck,
            ),
            (
                "MATCH (a:person)-[:met]->(a) RETURN count(*) AS n",
                Route::Duck,
            ),
            (
                "MATCH (a:person)-[:met]->(b:person)-[:met]->(c:person) RETURN a.id AS a, count(*) AS n ORDER BY a",
                Route::Duck,
            ),
            // not an aggregate and no longer than one join: not a read that the router looks at
            (
                "MATCH (a:person)-[:knows]->(a) RETURN a.name AS x ORDER BY x",
                Route::Sqlite,
            ),
        ],
    );
}

#[test]
fn counts_extremes_and_groups_over_typed_properties() {
    let db = graph("agg");
    check(
        &db,
        &[
            (
                "MATCH (p:person) RETURN count(*) AS n, count(p.age) AS c, min(p.age) AS lo, max(p.age) AS hi",
                Route::Duck,
            ),
            (
                "MATCH (p:person) RETURN p.age AS age, count(*) AS n ORDER BY age",
                Route::Duck,
            ),
            (
                "MATCH (p:person) RETURN p.age AS age, count(*) AS n ORDER BY age DESC",
                Route::Duck,
            ),
            (
                "MATCH (p:person) WHERE p.age > 15 RETURN count(*) AS n",
                Route::Duck,
            ),
            (
                "MATCH (p:person) WHERE p.age > 1000 RETURN count(*) AS n, min(p.age) AS lo",
                Route::Duck,
            ),
            (
                "MATCH (p:person) WHERE p.age IS NULL RETURN count(*) AS n",
                Route::Duck,
            ),
            // no row at all: the count is 0 and the extremes are null
            (
                "MATCH (p:person) WHERE p.age IS NULL AND p.age IS NOT NULL RETURN count(*) AS n, min(p.age) AS lo, max(p.name) AS hi",
                Route::Duck,
            ),
            (
                "MATCH (p:person)-[:knows]->(q:person) WHERE p.id IS NULL RETURN q.age AS age, count(*) AS n ORDER BY age",
                Route::Duck,
            ),
            (
                "MATCH (p:person) RETURN min(p.name) AS lo, max(p.name) AS hi",
                Route::Duck,
            ),
            (
                "MATCH (p:person) RETURN p.name AS name, count(*) AS n ORDER BY name LIMIT 4",
                Route::Duck,
            ),
            (
                "MATCH (p:person) RETURN min(p.big) AS lo, max(p.big) AS hi, count(p.big) AS n",
                Route::Duck,
            ),
            (
                "MATCH (p:person) WHERE p.big > 9007199254740992 RETURN count(*) AS n",
                Route::Sqlite,
            ),
            (
                "MATCH (p:person) RETURN p.score AS s, count(*) AS n ORDER BY s",
                Route::Duck,
            ),
            (
                "MATCH (p:person)-[k:knows]->(q:person) RETURN q.age AS age, max(k.w) AS w ORDER BY age",
                Route::Duck,
            ),
        ],
    );
}

#[test]
fn text_that_differs_in_case_and_a_mixed_property_keep_sqlites_answer() {
    let db = graph("text");
    check(
        &db,
        &[
            // a comparison reads a column through the alias of a derived table, which the router
            // traces to its column (#714)
            (
                "MATCH (p:person) WHERE p.name = 'a' RETURN count(*) AS n",
                Route::Duck,
            ),
            (
                "MATCH (p:person) WHERE p.name < 'b' RETURN count(*) AS n",
                Route::Duck,
            ),
            (
                "MATCH (p:person) RETURN p.name AS name, count(*) AS n ORDER BY name",
                Route::Duck,
            ),
            // `tag` has no declared type, and holds an integer, a text of digits, a real, a blob
            ("MATCH (t:thing) RETURN count(t.tag) AS n", Route::Sqlite),
            (
                "MATCH (t:thing) WHERE t.tag = 7 RETURN count(*) AS n",
                Route::Sqlite,
            ),
            ("MATCH (t:thing) RETURN max(t.tag) AS m", Route::Sqlite),
        ],
    );
}

#[test]
fn forms_that_differ_between_the_engines_stay_on_sqlite() {
    let db = graph("differ");
    check(
        &db,
        &[
            // integer division, remainder, sums of integers (overflow), functions with another meaning
            ("MATCH (p:person) RETURN sum(p.age / 3) AS s", Route::Sqlite),
            (
                "MATCH (p:person) RETURN count(*) AS n, toUpper(min(p.name)) AS m",
                Route::Sqlite,
            ),
            (
                "MATCH (p:person) WHERE p.name STARTS WITH 'a' RETURN count(*) AS n",
                Route::Sqlite,
            ),
            (
                "MATCH (p:person)-[:knows*1..3]->(q:person) RETURN count(*) AS n",
                Route::Sqlite,
            ),
            (
                "MATCH (p:person) RETURN count(DISTINCT p.age) AS n",
                Route::Duck,
            ),
            (
                "MATCH (p:person) RETURN p.age % 7 AS m, count(*) AS n ORDER BY m",
                Route::Sqlite,
            ),
        ],
    );
}

#[test]
fn parameters_are_bound_in_the_order_they_occur() {
    let db = graph("params");
    let mut routed = 0;
    for (q, p) in [
        (
            "MATCH (a:person)-[:met]->(b:person) RETURN max($y) AS y, count(*) AS n, max($x) AS x, min($y) AS again",
            vec![("x", Value::Integer(1)), ("y", Value::from("why"))],
        ),
        (
            "MATCH (a:person)-[:met]->(b:person) RETURN min($x) AS x, count(*) AS n, max($y) AS y, max($x) AS z",
            vec![("x", Value::Integer(-4)), ("y", Value::from("zed"))],
        ),
        (
            "MATCH (p:person) WHERE p.age > $lo RETURN p.age AS a, count(*) AS n ORDER BY a LIMIT $k",
            vec![("lo", Value::Integer(5)), ("k", Value::Integer(2))],
        ),
    ] {
        let a = db.cypher_on(q, &p, Engine::Sqlite).unwrap();
        let b = db.cypher_on(q, &p, Engine::DuckDb).unwrap();
        eprintln!("{:?}: {q}\n    {}", b.engine, b.reason);
        assert_eq!(a.rows.to_values(), b.rows.to_values(), "{q}");
        routed += usize::from(b.engine == Engine::DuckDb);
    }
    assert!(
        routed >= 2,
        "the parameters of two reads were not bound on the copy"
    );
}

#[test]
fn the_automatic_choice_gives_sqlites_answer() {
    let db = graph("auto");
    let q = "MATCH (a:person)-[:knows]->(b:person)-[:knows]->(c:person), (a)-[:knows]->(c) RETURN count(*) AS n";
    let want = db
        .cypher_on(q, &[], Engine::Sqlite)
        .unwrap()
        .rows
        .to_values();
    for _ in 0..3 {
        assert_eq!(db.cypher(q, &[]).unwrap().to_values(), want);
    }
}

#[test]
fn a_write_is_refused_on_both_engines_and_a_missing_parameter_is_an_error() {
    let db = graph("refused");
    for engine in [Engine::Sqlite, Engine::DuckDb] {
        assert!(
            db.cypher_on("CREATE (:person {id: 70})", &[], engine)
                .is_err()
        );
        let q = "MATCH (p:person) RETURN count($missing) AS n, count(*) AS m";
        let err = db.cypher_on(q, &[], engine).unwrap_err().to_string();
        assert!(err.contains("missing"), "{engine:?}: {err}");
    }
    let n = db
        .query("SELECT count(*) FROM person WHERE id = 70", &[])
        .unwrap();
    assert_eq!(n.to_values()[0][0], Value::Integer(0));
}

#[test]
fn a_schema_change_by_another_connection_never_changes_the_answer() {
    let db = graph("changing");
    let q = "MATCH (a:person)-[:knows]->(b:person)-[:knows]->(c:person), (a)-[:knows]->(c) RETURN count(*) AS n";
    let want = db
        .cypher_on(q, &[], Engine::Sqlite)
        .unwrap()
        .rows
        .to_values();
    let other = db.clone();
    let writer = std::thread::spawn(move || {
        for i in 0..30 {
            other
                .execute_batch(&format!(
                    "CREATE INDEX idx_met_{i} ON met(at); DROP INDEX idx_met_{i}"
                ))
                .unwrap();
        }
    });
    let mut on_copy = 0;
    for _ in 0..30 {
        let r = db.cypher_on(q, &[], Engine::DuckDb).unwrap();
        assert_eq!(r.rows.to_values(), want);
        on_copy += usize::from(r.engine == Engine::DuckDb);
        assert_eq!(db.cypher(q, &[]).unwrap().to_values(), want);
    }
    writer.join().unwrap();
    // the first call sets the copy up, which changes the schema version itself, and the read is
    // tried again: it still ends on the copy
    assert!(on_copy > 0);
}

/// `EXISTS { }` and `COUNT { }` (#939): each form on both engines, with the outer row read
/// through a relationship or through a property alone.
#[test]
fn exists_and_count_answer_as_sqlite_does() {
    let db = graph("exists-count");
    let inners = [
        "(p)-[:knows]->()",
        "(p)-[:met]->()",
        "(p)-[:knows]->(f:person) WHERE f.age > p.age",
        "(p)-[:knows]->(f:person) WHERE f.age > 1000",
        "(p)-[r:knows]->() WHERE r.w IS NULL",
        "(p)-[:knows {w: 1}]->()",
        "(p)-[:knows]-()-[:knows]-()",
        "(p)-[:knows*1..3]->()",
        "(f:person) WHERE f.score = p.score",
        "(f:person) WHERE f.age = p.age",
        "(f:person) WHERE f.name = p.name",
        "(f:person) WHERE f.big < p.big",
        "(t:thing) WHERE t.tag = p.age",
        "(t:thing) WHERE t.id = p.id AND t.tag IS NULL",
    ];
    let mut queries = Vec::new();
    for inner in inners {
        for w in [
            format!("EXISTS {{ {inner} }}"),
            format!("COUNT {{ {inner} }}"),
        ] {
            let filter = if w.starts_with("COUNT") {
                format!("{w} > 0")
            } else {
                w.clone()
            };
            queries.extend([
                format!("MATCH (p:person) RETURN p.id AS id, {w} AS v ORDER BY id"),
                format!("MATCH (p:person) WHERE {filter} RETURN p.id AS id ORDER BY id"),
                format!("MATCH (p:person) WHERE NOT ({filter}) RETURN count(*) AS c"),
                format!("MATCH (p:person) RETURN p.id AS id ORDER BY {w} DESC, id"),
                format!(
                    "MATCH (p:person) RETURN {w} AS k, count(*) AS c, min(p.id) AS m ORDER BY k"
                ),
            ]);
        }
        let count = format!("COUNT {{ {inner} }}");
        for w in [format!("EXISTS {{ {inner} }}"), format!("{count} > 0")] {
            queries.push(format!(
                "MATCH (p:person) WHERE {w} RETURN count(*) AS c, min(p.id) AS m"
            ));
        }
        queries.extend([
            format!("MATCH (p:person) OPTIONAL MATCH (p)-[:met]->(g:person) RETURN {count} AS n, count(g) AS c, count(*) AS r ORDER BY n, c"),
            format!("MATCH (p:person) RETURN sum({count}) AS s, max({count}) AS m, avg({count}) AS a"),
            format!("MATCH (p:person) RETURN count(DISTINCT {count}) AS c"),
            format!("MATCH (p:person) WHERE p.id > 100 RETURN sum({count}) AS s"),
            format!("MATCH (p:person) OPTIONAL MATCH (p)-[:met]->(g:person) RETURN p.id AS id, g.id AS g, {count} AS v ORDER BY id, g"),
        ]);
    }
    queries.extend(
        [
            "MATCH (p:person) OPTIONAL MATCH (p)-[:met]->(g:person) RETURN p.id AS id, g.id AS g, COUNT { (g)-[:knows]->() } AS n, EXISTS { (g)-[:knows]->() } AS e ORDER BY id, g",
            "MATCH (p:person) WHERE COUNT { (p)-[:knows]->(f) WHERE COUNT { (f)-[:knows]->() } > 1 } > 0 RETURN p.id AS id ORDER BY id",
            "UNWIND [10, 40, null] AS a MATCH (p:person) RETURN a, p.id AS id, COUNT { (p)-[:knows]->(f:person) WHERE f.age > a } AS n ORDER BY a, id",
            "RETURN COUNT { (:person)-[:knows]->(:person) } AS n",
            "MATCH (p:person) RETURN p.name AS n, count(*) AS c ORDER BY COUNT { (p)-[:knows]->() }, n",
            "MATCH (p:person) RETURN count(*) AS c ORDER BY COUNT { (p)-[:knows]->() }",
            "MATCH (p:person) RETURN COUNT { (p)-[:knows]->() } AS k, count(*) AS c ORDER BY COUNT { (p)-[:knows]->() }",
            "MATCH (p:person) RETURN (p)-[:knows]->() AS k, count(*) AS c ORDER BY NOT (p)-[:knows]->()",
            "MATCH (p:person) RETURN p.name AS n, count(*) > 0 AND (:person {name: p.name})-[:knows]->() AS x ORDER BY n",
            "MATCH (p:person) OPTIONAL MATCH (p)-[:met]->(g:person) RETURN COUNT { (g)-[:knows]->() } AS n, EXISTS { (g)-[:knows]->() } AS e, count(*) AS c ORDER BY n, e",
            "MATCH (p:person) OPTIONAL MATCH (p)-[:met]->(g:person) WITH p, g WHERE NOT EXISTS { (g)-[:knows]->(f:person) WHERE f.age > 20 } RETURN count(*) AS c, count(g) AS n",
            "UNWIND [10, 40, null] AS a MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f:person) WHERE f.age > a } RETURN a, count(*) AS c ORDER BY a",
        ]
        .map(String::from),
    );
    let mut bad = Vec::new();
    let mut on_duck = 0;
    for q in &queries {
        let run = |engine| {
            db.cypher_on(q, &[], engine).map(|r| {
                (
                    format!("{:?}", r.rows.to_values()),
                    r.engine,
                    r.reason.to_string(),
                )
            })
        };
        match (run(Engine::Sqlite), run(Engine::DuckDb)) {
            (Ok(a), Ok(b)) => {
                on_duck += usize::from(b.1 == Engine::DuckDb);
                if a.0 != b.0 {
                    bad.push(format!("WRONG {q}\n  sqlite {}\n  duckdb {}", a.0, b.0));
                }
                if b.1 != Engine::DuckDb {
                    eprintln!("SQLITE {q}\n    {}", b.2);
                }
            }
            (a, b) => bad.push(format!(
                "ERROR {q}\n  sqlite {:?}\n  duckdb {:?}",
                a.err(),
                b.err()
            )),
        }
    }
    eprintln!("{} queries, {on_duck} on DuckDB", queries.len());
    // grouped reads are what the router sends to the copy: the comparison must reach it
    assert!(on_duck >= 45, "{on_duck}");
    assert!(bad.is_empty(), "{} bad:\n{}", bad.len(), bad.join("\n"));
}

/// The copy's `json_type` gives other names than SQLite's, so a read that asks for the JSON type
/// of a stored value stays on SQLite (#1034).
#[test]
fn the_json_type_of_a_stored_value_is_read_on_sqlite() {
    let db = Database::open(scratch("json").join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, tags JSON, names TEXT);
         INSERT INTO memory VALUES (1, '[\"a\"]', '[\"a\"]'), (2, '[\"b\"]', '[\"b\"]');
         CREATE PROPERTY GRAPH g VERTEX TABLES (memory PROPERTIES (id, tags, CAST(names AS JSON) AS names))",
    )
    .unwrap();
    let mut cases = Vec::new();
    let mut queries = Vec::new();
    for p in ["tags", "names"] {
        for v in [
            format!("head(m.{p})"),
            format!("last(m.{p})"),
            format!("m.{p}[0]"),
            format!("properties(m).{p}[0]"),
        ] {
            queries.push(format!("MATCH (m:memory) WHERE {v} = 'a' RETURN count(*)"));
        }
    }
    for q in &queries {
        cases.push((q.as_str(), Route::Sqlite));
    }
    check(&db, &cases);
}

/// `apoc.meta.data` answers from the mapping, inside the statement (#1285): it has no copy form.
#[test]
fn the_schema_by_apoc_meta_data_stays_on_sqlite() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE thing(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let q = "CALL apoc.meta.data() YIELD elementType, type \
             RETURN elementType, type, count(*) AS n ORDER BY type";
    let routed = db.cypher_on(q, &[], Engine::DuckDb).unwrap();
    assert_eq!(routed.engine, Engine::Sqlite, "{}", routed.reason);
    assert_eq!(routed.rows.len(), 2);
    assert_eq!(
        routed.rows.to_values(),
        db.cypher(q, &[]).unwrap().to_values()
    );
}
