//! An ordering (`<`, `<=`, `>`, `>=`) of a value whose type is not known when the query is
//! compiled: a text is not ordered against a number, so the answer is null, where SQLite puts
//! the text after every number (#1290). `ORDER BY`, `min()`, and `max()` keep their order.

use humemdb::{Database, Value};

const NULL: Value = Value::Null;
const YES: Value = Value::Boolean(true);
const NO: Value = Value::Boolean(false);

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, age INTEGER, name TEXT, tags json);
         INSERT INTO person VALUES (1, NULL, 'x', '[1,\"x\",true]');
         CREATE TABLE item(id INTEGER PRIMARY KEY, x, n INTEGER);
         CREATE INDEX item_x ON item(x);
         INSERT INTO item VALUES (1, 'x', 1), (2, 5, 2), (3, NULL, NULL);
         CREATE TABLE Note(id INTEGER PRIMARY KEY, props TEXT);
         CREATE PROPERTY GRAPH g VERTEX TABLES (person PROPERTIES (id, age, name, CAST(tags AS JSON) AS tags), item, Note PROPERTIES (id) DYNAMIC PROPERTIES (props));",
    )
    .unwrap();
    db.cypher("CREATE (:Note {id: 1, t: 'x', n: 1, yes: true})", &[])
        .unwrap();
    db
}

fn rows(db: &Database, query: &str) -> Vec<Vec<Value>> {
    let params = [
        ("z", Value::Null),
        ("n", Value::Integer(1)),
        ("t", Value::Text("a".into())),
    ];
    let used: Vec<(&str, Value)> = params
        .into_iter()
        .filter(|(name, _)| query.contains(&format!("${name}")))
        .collect();
    db.cypher(query, &used)
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
}

/// `v` is `'x'`, the lowest of `[1, 'x']`, and `w` is `1`, the highest.
const PICKED: &str = "UNWIND [1, 'x'] AS n WITH min(n) AS v, max(n) AS w ";

#[test]
fn what_min_and_max_pick() {
    let db = db();
    for (rest, want) in [
        ("RETURN v > 0, v >= 0, v < 0, v <= 0", vec![NULL; 4]),
        ("RETURN 0 > v, 0 < v, v > 1.5, v > $n", vec![NULL; 4]),
        (
            "RETURN v < 'y', v > 'y', v > $t, 'z' > v",
            vec![YES, NO, YES, YES],
        ),
        (
            "RETURN w < 5, w > 'a', 'a' < w, w < $t",
            vec![YES, NULL, NULL, NULL],
        ),
        (
            "RETURN v < w, v >= w, v <= v, w >= w",
            vec![NULL, NULL, YES, YES],
        ),
        ("WITH w AS u, v RETURN u > 'a', v > 0", vec![NULL, NULL]),
        (
            "RETURN coalesce($z, v) > 0, coalesce(v, 0) < 'y'",
            vec![NULL, YES],
        ),
        (
            "RETURN CASE WHEN true THEN v ELSE 0 END > 0, CASE WHEN true THEN w END > 'a'",
            vec![NULL, NULL],
        ),
        (
            "RETURN [v][0] > 0, head([v]) > 0, {a: v}.a > 0",
            vec![NULL; 3],
        ),
        (
            "RETURN v + 1 > 0, 0 < v < 'y', 'a' < v < 'y'",
            vec![NULL, NULL, YES],
        ),
        (
            "RETURN any(e IN [1, 2] WHERE e > v), all(e IN ['a'] WHERE e < v)",
            vec![NULL, YES],
        ),
        (
            "RETURN v < date('2026-01-01'), w < date('2026-01-01'), v > false",
            vec![NO, NULL, NULL],
        ),
        (
            "RETURN coalesce(v, COUNT { (:Note) }) > 0, COUNT { (:Note) } < w",
            vec![NULL, NO],
        ),
    ] {
        let query = format!("{PICKED}{rest}");
        assert_eq!(rows(&db, &query), [want], "{query}");
    }
    let query = format!("{PICKED}WHERE v > 0 RETURN v");
    assert!(rows(&db, &query).is_empty(), "{query}");
}

#[test]
fn what_a_list_a_map_or_a_property_gives() {
    let db = db();
    for (query, want) in [
        (
            "UNWIND [1, 'x'] AS n RETURN min(n) > 0, max(n) > 'a'",
            vec![NULL, NULL],
        ),
        (
            "UNWIND [1, 'x'] AS n WITH collect(n) AS l WITH min(l[1]) AS v RETURN v > 0",
            vec![NULL],
        ),
        (
            "UNWIND [1, 'x'] AS n WITH max(n) AS v WITH [v, 'x'] AS l RETURN max(l[1]) > 0",
            vec![NULL],
        ),
        (
            "CALL { UNWIND [1, 'x'] AS n RETURN min(n) AS v } RETURN v > 0",
            vec![NULL],
        ),
        (
            "MATCH (p:person) UNWIND [p.id, p.name] AS n WITH min(n) AS v RETURN v > 0",
            vec![NULL],
        ),
        (
            "MATCH (p:person) UNWIND p.tags AS n WITH min(n) AS v RETURN v > 0",
            vec![NULL],
        ),
        (
            "MATCH (d:Note) WITH min(d.t) AS v RETURN v > 0, v > 'a'",
            vec![NULL, YES],
        ),
        (
            "MATCH (d:Note) WITH max(d.n) AS v RETURN v > 'a', v > 0",
            vec![NULL, YES],
        ),
        (
            "MATCH (d:Note) WITH d.n AS n, min(d.t) AS v RETURN n > v, v > n",
            vec![NULL, NULL],
        ),
        ("MATCH (d:Note) RETURN min(d.t) > 0", vec![NULL]),
        (
            "MATCH (d:Note) RETURN d.n < date('2026-01-01'), d.yes > false",
            vec![NULL, YES],
        ),
        (
            "MATCH (i:item {id: 2}) RETURN i.x > 'a', i.x > 0",
            vec![NULL, YES],
        ),
    ] {
        assert_eq!(rows(&db, query), [want], "{query}");
    }
}

/// A side that the test reads again is bound once where that costs: an aggregate stays in its
/// own `SELECT`, and orderings inside orderings do not double the statement at each level.
#[test]
fn a_side_is_not_computed_twice() {
    let db = db();
    for (query, want) in [
        (
            "UNWIND [1, 2] AS n RETURN count(*) > abs(head([x IN [1, 'x'] | x])) AS r",
            YES,
        ),
        (
            "UNWIND [1, 2] AS n RETURN head([x IN [1, 'x'] | x]) < count(*) AS r",
            YES,
        ),
        (
            "MATCH (i:item {id: 3}) RETURN coalesce(i.x, COUNT { (j:item) WHERE j.id > 0 }) > 0",
            YES,
        ),
    ] {
        assert_eq!(rows(&db, query), [[want]], "{query}");
    }
    // a sort key names the column of an aggregate
    let query = "MATCH (i:item {id: 2}) RETURN i.x AS v, count(*) AS c \
                 ORDER BY (CASE WHEN v > 0 THEN v ELSE 0 END) > c";
    assert_eq!(
        rows(&db, query),
        [[Value::Integer(5), Value::Integer(1)]],
        "{query}"
    );
    let mut value = "i.x".to_string();
    let mut lengths = Vec::new();
    for _ in 0..8 {
        value = format!("CASE WHEN {value} > 0 THEN i.x ELSE 0 END");
        let query = format!("MATCH (i:item {{id: 2}}) RETURN {value} AS r");
        assert_eq!(rows(&db, &query), [[Value::Integer(5)]], "{query}");
        let steps = db.explain(&query, &[]).unwrap().steps;
        lengths.push(steps[0].sql.as_ref().unwrap().len());
    }
    let step = |i: usize| lengths[i] - lengths[i - 1];
    assert!(step(7) < 2 * step(3), "{lengths:?}");
}

/// A column with no type holds what was written: each row answers for itself, and the index of
/// the column still serves the comparison.
#[test]
fn a_column_with_no_type() {
    let db = db();
    for (filter, want) in [
        ("i.x > 3", &[2][..]),
        ("i.x < 'y'", &[1]),
        ("i.x > $n", &[2]),
        ("i.x > $t", &[1]),
        ("i.x > i.n", &[2]),
        ("NOT i.x > 3", &[]),
    ] {
        let query = format!("MATCH (i:item) WHERE {filter} RETURN i.id ORDER BY i.id");
        let want: Vec<Vec<Value>> = want.iter().map(|i| vec![Value::Integer(*i)]).collect();
        assert_eq!(rows(&db, &query), want, "{query}");
    }
    let sql = db
        .explain("MATCH (i:item) WHERE i.x > 3 RETURN i.id", &[])
        .unwrap()
        .steps
        .remove(0)
        .sql
        .unwrap();
    let plan = db
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
        .unwrap()
        .to_values();
    assert!(format!("{plan:?}").contains("item_x (x>?)"), "{plan:?}");
}

#[test]
fn order_by_min_and_max_keep_their_order() {
    let db = db();
    let text = |s: &str| Value::Text(s.into());
    assert_eq!(
        rows(&db, "UNWIND [2, 'x', 1, 'a'] AS n RETURN n ORDER BY n"),
        [
            [text("a")],
            [text("x")],
            [Value::Integer(1)],
            [Value::Integer(2)]
        ]
    );
    assert_eq!(
        rows(&db, "UNWIND [2, 'x', 1] AS n RETURN min(n), max(n)"),
        [[text("x"), Value::Integer(2)]]
    );
}

/// Where both types are known the comparison is the SQL it was: nothing is added to it.
#[test]
fn a_comparison_of_known_types_is_plain() {
    let db = db();
    for query in [
        "MATCH (p:person) WHERE p.name > 'a' RETURN p.id",
        "MATCH (p:person) WHERE p.id > 0 RETURN p.id",
        "MATCH (a:person), (b:person) WHERE id(a) < id(b) RETURN a.id",
    ] {
        let sql: String = db
            .explain(query, &[])
            .unwrap()
            .steps
            .iter()
            .filter_map(|s| s.sql.clone())
            .collect();
        assert!(!sql.contains("< ''") && !sql.contains(">= ''"), "{sql}");
    }
}
