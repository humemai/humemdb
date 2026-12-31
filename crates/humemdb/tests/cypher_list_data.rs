//! A query on a list does not depend on the data of one call or row (#1027): an empty list
//! parameter, and a stored value that is not a list.

use humemdb::{Database, Value};

fn open() -> Database {
    Database::open_in_memory().unwrap()
}

fn run(db: &Database, query: &str, params: &[(&str, Value)]) -> String {
    match db.cypher(query, params) {
        Ok(rows) => format!("{:?}", rows.to_values()),
        Err(e) => format!("error: {e}"),
    }
}

#[test]
fn an_empty_list_parameter_writes_nothing() {
    let db = open();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, name TEXT, tags JSON);
         INSERT INTO t VALUES (1, 7, 'a', '[\"x\"]');
         CREATE TABLE n(id INTEGER PRIMARY KEY, props TEXT);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (t PROPERTIES (id, v, name, CAST(tags AS JSON) AS tags), n PROPERTIES (id) DYNAMIC PROPERTIES (props))",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:n {id: 1, v: 7})", &[]).unwrap();
    let empty = [("l", Value::List(Vec::new()))];
    let nothing = [
        // UNWIND with SET, CREATE, MERGE, of a mapped and of an open node
        "UNWIND $l AS x MATCH (p:t {id: 1}) SET p.v = x * 2",
        "UNWIND $l AS x MATCH (p:n {id: 1}) SET p.v = x * 2",
        "UNWIND $l AS x MATCH (p:t {id: 1}) SET p.name = toUpper(x)",
        "UNWIND $l AS x MATCH (p:t {id: 1}) SET p.v = abs(x)",
        "UNWIND $l AS x CREATE (:t {id: x, v: x + 1})",
        "UNWIND $l AS x CREATE (:n {id: x, v: -x})",
        "UNWIND $l AS x MERGE (:t {id: x})",
        "UNWIND $l AS x MERGE (p:t {id: x}) ON CREATE SET p.v = x * 2 ON MATCH SET p.v = x",
        "UNWIND $l AS x MERGE (:n {id: x})",
        "UNWIND $l AS row CREATE (:t {id: row.id, v: row.v})",
        "UNWIND $l AS row MATCH (p:t {id: row.id}) SET p.v = row.v",
        "UNWIND $l AS row MERGE (p:t {id: row.id}) SET p.name = row.name",
        "UNWIND $l AS row MERGE (p:n {id: row.id}) SET p += row",
        "UNWIND $l AS x MATCH (p:t {id: x}) DELETE p",
        "MATCH (p:t) WHERE p.id IN $l SET p.v = 0",
        "MATCH (p:t) WHERE p.id IN $l DELETE p",
    ];
    for q in nothing {
        assert_eq!(run(&db, q, &empty), "[]", "{q}");
    }
    let read = "MATCH (p:t) RETURN p.id, p.v, p.name";
    assert_eq!(
        run(&db, read, &[]),
        "[[Integer(1), Integer(7), Text(\"a\")]]"
    );
    assert_eq!(
        run(&db, "MATCH (p:n) RETURN p.id, p.v", &[]),
        "[[Integer(1), Integer(7)]]"
    );
    // a comprehension of the empty list is the empty list
    for q in [
        "MATCH (p:t {id: 1}) SET p.tags = [x IN $l | x * 2]",
        "MATCH (p:t {id: 1}) SET p.tags = [x IN $l | toUpper(x)]",
        "MATCH (p:t {id: 1}) SET p.tags = [x IN $l WHERE x > 1]",
        "MATCH (p:t {id: 1}) SET p.tags = $l",
        "MATCH (p:n {id: 1}) SET p.tags = [x IN $l | x * 2]",
        "CREATE (:n {id: 2, tags: [x IN $l | x * 2]})",
        "MERGE (p:n {id: 3}) ON CREATE SET p.tags = [x IN $l | x * 2]",
        "MATCH (p:t {id: 1}) SET p.tags = [x IN $l | abs(x)]",
        "UNWIND $l AS x WITH collect(x) AS c MATCH (p:t {id: 1}) SET p.tags = c",
    ] {
        assert_eq!(run(&db, q, &empty), "[]", "{q}");
    }
    assert_eq!(run(&db, "MATCH (p:t) RETURN p.tags", &[]), "[[List([])]]");
    assert_eq!(
        run(&db, "MATCH (p:n) RETURN p.tags ORDER BY p.id", &[]),
        "[[List([])], [List([])], [List([])]]"
    );
    // the sum of no values is 0
    let sum = "UNWIND $l AS x WITH sum(x) AS s MATCH (p:t {id: 1}) SET p.v = s RETURN p.v";
    assert_eq!(run(&db, sum, &empty), "[[Integer(0)]]");
    // an empty parameter goes with other lists as `[]` does
    for (q, want) in [
        ("RETURN coalesce($l, [])", "[[List([])]]"),
        ("RETURN CASE WHEN true THEN $l ELSE [] END", "[[List([])]]"),
        ("RETURN [$l, []]", "[[List([List([]), List([])])]]"),
        ("RETURN coalesce($l, [1])", "[[List([])]]"),
    ] {
        assert_eq!(run(&db, q, &empty), want, "{q}");
    }
    // a list whose values differ in type is still refused where the write needs one type
    let mixed = [(
        "l",
        Value::List(vec![Value::Integer(1), Value::Text("a".into())]),
    )];
    for q in [
        "UNWIND $l AS x MATCH (p:t {id: 1}) SET p.v = x * 2",
        "MATCH (p:t {id: 1}) SET p.tags = [x IN $l | x * 2]",
    ] {
        let got = run(&db, q, &mixed);
        assert!(got.contains("write.set.property"), "{q}: {got}");
    }
}

#[test]
fn a_stored_value_that_is_no_list_is_a_list_of_one() {
    let db = open();
    db.execute_batch(
        "CREATE TABLE d(id INTEGER PRIMARY KEY, meta JSON);
         INSERT INTO d VALUES (1, '{\"a\":1}'), (2, 'true'), (3, '\"abc\"'), (4, 'null'), (5, NULL),
             (6, '[1,2]');
         CREATE TABLE p(id INTEGER PRIMARY KEY, props TEXT);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (d PROPERTIES (id, CAST(meta AS JSON) AS meta), p PROPERTIES (id) DYNAMIC PROPERTIES (props))",
        &[],
    )
    .unwrap();
    for q in [
        "CREATE (:p {id: 1, v: 'plain'})",
        "CREATE (:p {id: 2, v: true})",
        "CREATE (:p {id: 3, v: 2.0})",
        "CREATE (:p {id: 4})",
        "CREATE (:p {id: 5, v: ['x', 'y']})",
    ] {
        db.cypher(q, &[]).unwrap();
    }
    let open = "[[Integer(1), Text(\"plain\")], [Integer(2), Boolean(true)], [Integer(3), Real(2.0)], [Integer(5), Text(\"x\")], [Integer(5), Text(\"y\")]]";
    assert_eq!(
        run(
            &db,
            "MATCH (p:p) UNWIND p.v AS x RETURN p.id, x ORDER BY p.id, x",
            &[]
        ),
        open
    );
    assert_eq!(
        run(
            &db,
            "MATCH (p:p) WITH p.id AS i, [x IN p.v] AS l RETURN i, l ORDER BY i",
            &[]
        ),
        "[[Integer(1), List([Text(\"plain\")])], [Integer(2), List([Boolean(true)])], [Integer(3), List([Real(2.0)])], [Integer(4), Null], [Integer(5), List([Text(\"x\"), Text(\"y\")])]]"
    );
    assert_eq!(
        run(
            &db,
            "MATCH (p:p) WHERE any(x IN p.v WHERE x = true) RETURN p.id",
            &[]
        ),
        "[[Integer(2)]]"
    );
    assert_eq!(
        run(&db, "MATCH (p:d) RETURN [x IN p.meta] ORDER BY p.id", &[]),
        "[[List([Map({\"a\": Integer(1)})])], [List([Boolean(true)])], [List([Text(\"abc\")])], [Null], [Null], [List([Integer(1), Integer(2)])]]"
    );
    assert_eq!(
        run(&db, "MATCH (p:d) UNWIND p.meta AS x RETURN count(*)", &[]),
        "[[Integer(5)]]"
    );
    assert_eq!(
        run(
            &db,
            "MATCH (p:d) WITH p.meta AS m ORDER BY p.id UNWIND m AS x RETURN count(x)",
            &[]
        ),
        "[[Integer(5)]]"
    );
    // the items of a collected column are read as the column is
    assert_eq!(
        run(
            &db,
            "MATCH (p:d) WITH p.id AS i, collect(p.meta) AS ms UNWIND ms AS m UNWIND m AS x \
             RETURN count(x)",
            &[]
        ),
        "[[Integer(5)]]"
    );
    // a list of one map is no more storable than other lists of maps
    let back = run(&db, "MATCH (p:d {id: 1}) SET p.meta = [x IN p.meta]", &[]);
    assert!(back.contains("write.set.property"), "{back}");
}

#[test]
fn an_empty_list_goes_with_any_list() {
    let db = open();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, tags JSON);
         INSERT INTO t VALUES (1, 7, NULL);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (t PROPERTIES (id, v, CAST(tags AS JSON) AS tags))",
        &[],
    )
    .unwrap();
    let ints = |v: &[i64]| Value::List(v.iter().map(|&i| Value::Integer(i)).collect());
    let mut wrong = Vec::new();
    for l in [ints(&[]), ints(&[1, 2]), Value::Null] {
        for q in [
            "MATCH (p:t {id: 1}) SET p.tags = coalesce($l, [])",
            "MATCH (p:t {id: 1}) SET p.tags = coalesce($l, [1])",
            "MATCH (p:t {id: 1}) SET p.tags = CASE WHEN p.id = 1 THEN $l ELSE [3] END",
        ] {
            let got = run(&db, q, &[("l", l.clone())]);
            if got != "[]" {
                wrong.push(format!("{q} {l:?}: {got}"));
            }
        }
    }
    let ab = [
        ("a", ints(&[])),
        ("b", Value::List(vec![Value::Text("x".into())])),
    ];
    let q = "UNWIND [$a, $b] AS l RETURN l";
    let got = run(&db, q, &ab);
    if got != "[[List([])], [List([Text(\"x\")])]]" {
        wrong.push(format!("{q}: {got}"));
    }
    let nested = [("l", Value::List(vec![ints(&[]), ints(&[4])]))];
    let q = "UNWIND $l AS x UNWIND x AS y RETURN y * 2";
    let got = run(&db, q, &nested);
    if got != "[[Integer(8)]]" {
        wrong.push(format!("{q}: {got}"));
    }
    let q = "UNWIND $l AS x RETURN date(sum(x))";
    let got = run(&db, q, &[("l", ints(&[]))]);
    if !got.contains("take a date") {
        wrong.push(format!("{q}: {got}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
