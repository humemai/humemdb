//! List comprehensions, `[x IN list WHERE predicate | projection]`, in Cypher (#939).

use humemdb::{Database, Options, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, score REAL,
                             born DATE, vip BOOLEAN);
         INSERT INTO person VALUES (1, 'Ann', 30, 1.0, '2020-01-01', 1),
             (2, 'Bob', 25, 2.5, '2021-02-03', 0), (3, 'Cid', NULL, NULL, NULL, NULL);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES
             (person PROPERTIES (id, name, age, score, CAST(born AS DATE) AS born, vip))",
        &[],
    )
    .unwrap();
    db
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => format!("{f:?}"),
        Value::Boolean(b) => b.to_string(),
        Value::Text(t) => format!("'{t}'"),
        Value::List(xs) => format!("[{}]", xs.iter().map(cell).collect::<Vec<_>>().join(",")),
        other => format!("{other:?}"),
    }
}

/// The rows of a result, cells joined by a space and rows by `; `, or the error.
fn run(db: &Database, query: &str, params: &[(&str, Value)]) -> String {
    match db.cypher(query, params) {
        Ok(rows) => rows
            .to_values()
            .iter()
            .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => format!("error: {e}"),
    }
}

/// Each query with its rows, or with a part of its error after `error: `.
#[track_caller]
fn check(db: &Database, cases: &[(&str, &str)]) {
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(q, want)| {
            let got = run(db, q, &[]);
            let ok = match want.strip_prefix("error: ") {
                Some(part) => got.starts_with("error: ") && got.contains(part),
                None => got == *want,
            };
            (!ok).then(|| format!("{q}\n    got  {got}\n    want {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

#[test]
fn the_forms_keep_order_nulls_and_types() {
    check(
        &db(),
        &[
            ("RETURN [x IN [3, 1, 2]] AS v", "[3,1,2]"),
            ("RETURN [x IN [3, 1, 2] WHERE x > 1] AS v", "[3,2]"),
            ("RETURN [x IN [3, 1, 2] | x * 10] AS v", "[30,10,20]"),
            (
                "RETURN [x IN [3, 1, 2] WHERE x > 1 | x * 10] AS v",
                "[30,20]",
            ),
            ("RETURN [x IN [1, null, 2]] AS v", "[1,null,2]"),
            ("RETURN [x IN [1, null, 2] WHERE x > 0] AS v", "[1,2]"),
            ("RETURN [x IN [1, null] | x + 1] AS v", "[2,null]"),
            ("RETURN [x IN [] | x] AS v", "[]"),
            ("RETURN [x IN null | x] AS v", "null"),
            ("RETURN size([x IN [1, 2, 3] WHERE x > 1]) AS v", "2"),
            ("RETURN [x IN [true, false, null]] AS v", "[true,false,null]"),
            ("RETURN [x IN [true, false] | NOT x] AS v", "[false,true]"),
            ("RETURN [x IN [1, 2] | x > 1] AS v", "[false,true]"),
            ("RETURN [x IN [1.0, 2.5]] AS v", "[1.0,2.5]"),
            ("RETURN [x IN [1, 2.0, 'a']] AS v", "[1,2.0,'a']"),
            ("RETURN [x IN [1, 2] | 0] AS v", "[0,0]"),
            ("RETURN [x IN [[1], [2, 3]]] AS v", "[[1],[2,3]]"),
            (
                "RETURN [x IN [[1], [2, 3]] | [y IN x | y * 2]] AS v",
                "[[2],[4,6]]",
            ),
            (
                "RETURN [x IN [1, 2] | [x IN [x, 5] | x + 1]] AS v",
                "[[2,6],[3,6]]",
            ),
            (
                "WITH 7 AS x RETURN [x IN [1, 2] | x] AS v, x AS w",
                "[1,2] 7",
            ),
            ("RETURN [x IN [1, 2] | x][0] AS v", "1"),
            ("RETURN 2 IN [x IN [1, 2] | x * 2] AS v", "true"),
            (
                "RETURN any(y IN [x IN [1, 2] | x * 2] WHERE y = 4) AS v",
                "true",
            ),
            (
                "UNWIND [x IN [1, 2] | x > 1] AS y RETURN y",
                "false; true",
            ),
            (
                "RETURN [x IN [1, 'a'] | CASE WHEN x = 1 THEN true ELSE x END] AS v",
                "[true,'a']",
            ),
            ("RETURN [x IN [{a: true}] | x.a] AS v", "[true]"),
            (
                "MATCH (p:person) RETURN [x IN [1, 2] | p.name] AS v ORDER BY p.id",
                "['Ann','Ann']; ['Bob','Bob']; ['Cid','Cid']",
            ),
            (
                "MATCH (p:person) WITH p ORDER BY p.id WITH collect(p) AS ps
                 RETURN [x IN ps WHERE x.age > 26 | x.name] AS v",
                "['Ann']",
            ),
            (
                "MATCH (p:person) WITH p ORDER BY p.id WITH collect(p) AS ps
                 RETURN [x IN ps | x.vip] AS v",
                "[true,false,null]",
            ),
            (
                "MATCH (p:person) WITH p ORDER BY p.id WITH collect(p) AS ps
                 RETURN [x IN ps | x.score] AS v",
                "[1.0,2.5,null]",
            ),
            (
                "MATCH (p:person) WITH p ORDER BY p.id WITH collect(p.born) AS ds
                 RETURN [d IN ds WHERE d > date('2020-06-01')] AS v",
                "['2021-02-03']",
            ),
            (
                "MATCH (p:person) WITH collect(p) AS ps
                 RETURN [x IN ps WHERE x.born > date('2020-06-01') | x.name] AS v",
                "?",
            ),
            (
                "MATCH (p:person) WITH collect(p) AS ps
                 RETURN any(x IN ps WHERE x.born > date('2020-06-01')) AS v",
                "?",
            ),
        ],
    );
}

#[test]
fn what_is_refused() {
    check(
        &db(),
        &[
            (
                "MATCH (p:person) RETURN [x IN collect(p.name) | x] AS v",
                "error: WITH collect(n) AS ns RETURN [x IN ns | x.name]",
            ),
            (
                "MATCH (p:person) RETURN [x IN [1] | count(p)] AS v",
                "error: aggregation is not allowed here",
            ),
            (
                "UNWIND [x IN [true, 1] | x] AS y RETURN y",
                "error: elements are all lists",
            ),
            ("RETURN [x IN [1] | y] AS v", "error: `y` not defined"),
            ("RETURN [x IN [1] | x] AS v, x", "error: `x` not defined"),
            ("RETURN [x IN 'abc' | x] AS v", "error: cannot be a String"),
            (
                "RETURN [x IN [1] WHERE 'a' | x] AS v",
                "error: not a Boolean",
            ),
            (
                "MATCH (p:person) RETURN [(p)-->(q) | q.name] AS v",
                "error: read.pattern_comprehension",
            ),
        ],
    );
}

#[test]
fn parameters() {
    let db = db();
    let q = "RETURN [x IN $l | x] AS v";
    let list = |v: &[Value]| [("l", Value::List(v.to_vec()))];
    let p = list(&[Value::Boolean(true), Value::Boolean(false)]);
    assert_eq!(run(&db, q, &p), "[true,false]");
    let p = list(&[Value::Real(1.0), Value::Null, Value::Integer(1)]);
    assert_eq!(run(&db, q, &p), "[1.0,null,1]");
    assert_eq!(run(&db, q, &[("l", Value::Null)]), "null");
    let q = "RETURN all(x IN $l WHERE x IS NULL) AS v";
    assert_eq!(run(&db, q, &[("l", Value::Null)]), "?");
}

/// A list kept in a property of the open graph, read and written.
#[test]
fn stored_lists_and_writes() {
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    let ok = |q: &str, params: &[(&str, Value)]| {
        db.cypher(q, params)
            .unwrap_or_else(|e| panic!("{q}: {e}"));
    };
    ok(
        "CREATE (:n {id: 1, tags: ['a', 'b', true, 1.0]}), (:n {id: 2, tags: []}), (:n {id: 3})",
        &[],
    );
    check(
        &db,
        &[
            (
                "MATCH (p:n) RETURN [x IN p.tags WHERE x <> 'a'] AS v ORDER BY p.id",
                "['b',true,1.0]; []; null",
            ),
            (
                "MATCH (p:n) WHERE size([x IN p.tags WHERE x = 'b']) = 1 RETURN p.id AS v",
                "1",
            ),
            (
                "MATCH (p:n) WITH p ORDER BY p.id RETURN collect([x IN p.tags | x]) AS v",
                "?",
            ),
        ],
    );
    ok(
        "MATCH (p:n {id: 1}) SET p.tags = [x IN p.tags WHERE x <> $t]",
        &[("t", Value::Text("a".into()))],
    );
    ok(
        "MATCH (p:n {id: 2}) SET p.tags = [x IN $l | x * 2]",
        &[("l", Value::List(vec![Value::Integer(4)]))],
    );
    ok("CREATE (:n {id: 9, tags: [x IN [1, 2] | x * 2]})", &[]);
    check(
        &db,
        &[(
            "MATCH (p:n) RETURN p.tags AS v ORDER BY p.id",
            "['b',true,1.0]; [8]; null; [2,4]",
        )],
    );
}
