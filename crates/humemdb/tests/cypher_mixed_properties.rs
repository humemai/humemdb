//! One variable over several tables that give a property different types (#1389): each row is
//! compared as what its own table holds, so `true` is not `1` and `1` is not `'1'`.

use humemdb::{Database, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE A(id INT64, flag BOOL, s STRING, l INT64[], seen INT64, PRIMARY KEY (id));
         CREATE NODE TABLE B(id INT64, flag INT64, s INT64, l STRING, seen INT64, PRIMARY KEY (id));
         CREATE REL TABLE RA(FROM A TO A, w BOOL);
         CREATE REL TABLE RB(FROM B TO B, w INT64);
         INSERT INTO A VALUES (1, true, '1', '[1]', 0), (3, false, 'x', '[2]', 0), (5, NULL, NULL, NULL, 0);
         INSERT INTO B VALUES (2, 1, 1, '[1]', 0), (4, 0, 7, 'q', 0);
         INSERT INTO RA(src, dst, w) VALUES (1, 3, true);
         INSERT INTO RB(src, dst, w) VALUES (2, 4, 1);",
    )
    .unwrap();
    db
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Text(t) => format!("'{t}'"),
        Value::List(xs) => format!("[{}]", xs.iter().map(cell).collect::<Vec<_>>().join(",")),
        Value::Map(m) => {
            let entries: Vec<String> = m.iter().map(|(k, v)| format!("{k}:{}", cell(v))).collect();
            format!("{{{}}}", entries.join(","))
        }
        other => format!("{other:?}"),
    }
}

fn rows(db: &Database, q: &str) -> String {
    match db.cypher(q, &[]) {
        Ok(rows) => rows
            .to_values()
            .iter()
            .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(","))
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => e.to_string(),
    }
}

#[track_caller]
fn check(cases: &[(&str, &str)]) {
    let db = db();
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(q, want)| {
            let got = rows(&db, q);
            (got != *want).then(|| format!("{q}\n    got  {got}\n    want {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

const IDS: &str = "RETURN n.id AS i ORDER BY i";

#[test]
fn a_comparison_keeps_the_type_of_each_table() {
    let cases: Vec<(String, &str)> = [
        ("MATCH (n:A|B {flag: true})", "1"),
        ("MATCH (n:A|B) WHERE n.flag = 1", "2"),
        ("MATCH (n:A|B) WHERE n.flag <> true", "2; 3; 4"),
        ("MATCH (n:A|B) WHERE n.flag IN [true, 0]", "1; 4"),
        ("MATCH (n:A|B) WHERE n.flag > false", "1"),
        ("MATCH (n:A|B) WHERE n.flag >= 0", "2; 4"),
        ("MATCH (n:A|B {s: '1'})", "1"),
        ("MATCH (n:A|B) WHERE n.s = 1", "2"),
        ("MATCH (n:A|B) WHERE n.l = [1]", "1"),
        ("MATCH (n:A|B) WHERE n.l = '[1]'", "2"),
        ("MATCH (n:A|B) WITH n.flag AS f, n WHERE f = true", "1"),
    ]
    .into_iter()
    .map(|(q, want)| (format!("{q} {IDS}"), want))
    .collect();
    check(
        &cases
            .iter()
            .map(|(q, w)| (q.as_str(), *w))
            .collect::<Vec<_>>(),
    );
}

#[test]
fn a_result_keeps_the_type_of_each_table() {
    check(&[
        (
            "MATCH (n:A|B) RETURN n.flag, n.s ORDER BY n.id",
            "true,'1'; 1,1; false,'x'; 0,7; null,null",
        ),
        (
            "MATCH (n:A|B) RETURN DISTINCT n.flag AS f ORDER BY f",
            "false; true; 0; 1; null",
        ),
        (
            "MATCH (n:A|B) RETURN n.flag AS f, count(*) ORDER BY f DESC",
            "null,1; 1,1; 0,1; true,1; false,1",
        ),
        ("MATCH (n:A|B) RETURN n.id ORDER BY n.flag", "3; 1; 4; 2; 5"),
        ("MATCH (n:A|B) RETURN count(DISTINCT n.flag)", "4"),
    ]);
}

/// A whole node or relationship, which is returned as typed columns.
#[test]
fn a_whole_entity_keeps_the_type_of_its_table() {
    let db = db();
    for (q, values) in [
        (
            "MATCH (n:A|B {id: 1}) RETURN n",
            "values: [Integer(1), Boolean(true), Text(\"1\"), List([Integer(1)]), Integer(0)]",
        ),
        (
            "MATCH ()-[r:RA|RB {w: true}]->() RETURN r",
            "values: [Boolean(true)]",
        ),
    ] {
        let got = format!("{:?}", db.cypher(q, &[]).unwrap().to_values());
        assert!(got.contains(values), "{q}\n    got {got}");
    }
}

#[test]
fn a_write_touches_only_the_rows_that_match() {
    for (write, left) in [
        ("MATCH (n:A|B {flag: true}) DETACH DELETE n", "2; 3; 4; 5"),
        (
            "MATCH (n:A|B) WHERE n.flag = 1 DETACH DELETE n",
            "1; 3; 4; 5",
        ),
    ] {
        let db = db();
        db.cypher(write, &[]).unwrap();
        assert_eq!(rows(&db, &format!("MATCH (n:A|B) {IDS}")), left, "{write}");
    }
    let db = db();
    db.cypher("MATCH ()-[r:RA|RB {w: true}]->() DELETE r", &[])
        .unwrap();
    assert_eq!(rows(&db, "MATCH ()-[r:RA|RB]->() RETURN type(r)"), "'RB'");
}

/// A subscript reads each column as it is stored: a text column may hold a list, and a string in a
/// column of JSON is no list.
#[test]
fn a_subscript_reads_each_column_as_it_is_stored() {
    let db = db();
    // (text that is not JSON has no element to read)
    db.cypher("MATCH (n:B {id: 4}) DETACH DELETE n", &[])
        .unwrap();
    db.execute_batch("INSERT INTO A(id, l) VALUES (7, '\"[1]\"')")
        .unwrap();
    assert_eq!(
        rows(&db, &format!("MATCH (n:A|B) WHERE n.l[0] = 1 {IDS}")),
        "1; 2"
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (n:A|B) WHERE n.id IN [1, 2, 7] RETURN n.l[0], head(n.l), n.flag ORDER BY n.id"
        ),
        "1,1,true; 1,1,1; null,null,null"
    );
    // DISTINCT and a grouping keep what a text column holds
    for with in ["WITH DISTINCT n.l AS l", "WITH n.l AS l, count(*) AS c"] {
        assert_eq!(
            rows(
                &db,
                &format!("MATCH (n:A|B {{id: 2}}) {with} RETURN l[0], head(l)")
            ),
            "1,1"
        );
    }
}

#[test]
fn a_boolean_beside_bytes_still_equals_a_carried_boolean() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE A(id INT64, d BOOL, PRIMARY KEY (id));
         CREATE NODE TABLE B(id INT64, d BLOB, PRIMARY KEY (id));
         INSERT INTO A VALUES (1, 1), (2, 0);",
    )
    .unwrap();
    for (condition, want) in [("n.d = m.v", "1"), ("n.d <> m.v", "2")] {
        assert_eq!(
            rows(
                &db,
                &format!("MATCH (n:A|B) WITH n, {{v: true}} AS m WHERE {condition} {IDS}")
            ),
            want
        );
    }
}

#[test]
fn bytes_beside_another_type_stay_bytes() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE A(id INT64, d BLOB, PRIMARY KEY (id));
         CREATE NODE TABLE B(id INT64, d STRING, PRIMARY KEY (id));
         CREATE TABLE C(id INTEGER PRIMARY KEY, d);
         CREATE NODE TABLE E(id INT64, d BOOL, PRIMARY KEY (id));
         INSERT INTO A VALUES (1, x'01');
         INSERT INTO B VALUES (2, 'x');
         INSERT INTO C VALUES (3, x'01');",
    )
    .unwrap();
    assert_eq!(
        rows(&db, "MATCH (n:A|B) RETURN n.d ORDER BY n.id"),
        "Blob([1]); 'x'"
    );
    let got = rows(&db, "MATCH (n:C|E) RETURN n.d");
    assert!(got.contains("holds bytes"), "{got}");
}

#[test]
fn a_long_list_of_literals_stays_flat() {
    let db = db();
    let list: Vec<String> = (2..1200).map(|i| i.to_string()).collect();
    let list = list.join(", ");
    for (q, want) in [
        (format!("MATCH (n:A|B) WHERE n.s IN [{list}] {IDS}"), "4"),
        (
            format!("MATCH (n:A|B) WHERE n.s IN ['x', {list}] {IDS}"),
            "3; 4",
        ),
        (
            format!("MATCH (n:A|B) WHERE NOT n.s IN ['x', {list}] {IDS}"),
            "1; 2",
        ),
        (format!("MATCH (n:A|B) WHERE n.s IN [null, 'x'] {IDS}"), "3"),
        (
            format!("MATCH (n:A|B) WHERE NOT n.s IN [null, 'x'] {IDS}"),
            "",
        ),
    ] {
        assert_eq!(rows(&db, &q), want, "{}", &q[..60]);
    }
}

#[test]
fn a_boolean_is_written_as_text_by_its_name() {
    check(&[(
        "MATCH (n:A|B) RETURN toString(n.flag) ORDER BY n.id",
        "'true'; '1'; 'false'; '0'; null",
    )]);
}

/// A `CASE` may declare a type for a branch whose column is null.
#[test]
fn a_null_from_a_branch_stays_null() {
    let case = "CASE WHEN n.id = 5 THEN n.s ELSE 1 END";
    check(&[
        (
            &format!("MATCH (n:A|B {{id: 5}}) RETURN ({case}) IN [1], count(DISTINCT {case})"),
            "null,0",
        ),
        (
            "MATCH (n:A) RETURN n.id ORDER BY CASE WHEN n.id = 5 THEN n.s ELSE n.id END",
            "1; 3; 5",
        ),
    ]);
}

#[test]
fn a_json_column_may_hold_json5_or_jsonb() {
    let db = db();
    db.execute_batch("INSERT INTO A(id, l) VALUES (7, '[1,]'), (9, jsonb('[1]'))")
        .unwrap();
    assert_eq!(
        rows(&db, &format!("MATCH (n:A|B) WHERE 1 IN n.l {IDS}")),
        "1; 7; 9"
    );
}

/// A column with no declared type holds no boolean, so a `true` of a column of JSON is not its 1.
#[test]
fn a_carried_boolean_is_not_the_number_of_an_untyped_column() {
    let db = db();
    db.execute_batch(
        "CREATE TABLE C(id INTEGER PRIMARY KEY, x);
         INSERT INTO C VALUES (1, 1);
         INSERT INTO A(id, l) VALUES (7, 'true');",
    )
    .unwrap();
    let ids = |test: &str| {
        let q = format!("MATCH (n:A|B), (m:C) WHERE {test} {IDS}");
        rows(&db, &q)
    };
    assert_eq!(ids("n.l = m.x"), "");
    assert_eq!(ids("m.x = n.l"), "");
    assert_eq!(ids("n.flag = m.x"), "2");
    assert_eq!(ids("n.l >= m.x"), "");
    assert_eq!(ids("n.id = 7 AND n.l <> m.x"), "7");
}

#[test]
fn an_alias_and_a_picked_value_read_as_what_they_name() {
    let db = db();
    db.execute_batch(
        "CREATE TABLE C(id INTEGER PRIMARY KEY, x);
         INSERT INTO C VALUES (1, NULL);
         UPDATE A SET flag = 2 WHERE id = 1;",
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (n:A|B {id: 2}) WITH n.l AS l RETURN l[0], head(l)"
        ),
        "1,1"
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (c:C) WITH c, {v: true} AS m RETURN m.v = coalesce(c.x, true)"
        ),
        "true"
    );
    assert_eq!(
        rows(&db, &format!("MATCH (n:A|B) WHERE n.flag IN [true] {IDS}")),
        "1"
    );
}

#[test]
fn an_element_and_a_container_keep_their_types() {
    let db = db();
    db.execute_batch(
        "CREATE TABLE C(id INTEGER PRIMARY KEY, x);
         INSERT INTO C VALUES (1, '[1]');
         INSERT INTO A(id, l) VALUES (7, '[ 1 ]');
         UPDATE A SET flag = 2 WHERE id = 1;",
    )
    .unwrap();
    // the list of node 7, and not the text '[1]' of node 2
    assert_eq!(
        rows(&db, &format!("MATCH (n:A|B) WHERE [1] IN n.l {IDS}")),
        ""
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (n:A|B {id: 7}), (m:C) RETURN n.l = m.x, n.l <> m.x"
        ),
        "false,true"
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (n:A|B {id: 1}) RETURN (CASE WHEN n.id = 1 THEN n.flag ELSE 1 END) IN [true]"
        ),
        "true"
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (n:A|B {id: 2}) WITH n.s AS s, n.l AS l RETURN s, l[0]"
        ),
        "1,1"
    );
}

#[test]
fn an_aggregate_is_looked_for_in_a_list_of_a_map() {
    check(&[(
        "MATCH (n:A) WITH {ids: [3]} AS m, count(*) AS c RETURN c IN m.ids",
        "true",
    )]);
    let db = db();
    let map = Value::Map([("ids".to_owned(), Value::List(vec![Value::Integer(3)]))].into());
    let got = db
        .cypher("MATCH (n:A) RETURN count(*) IN $m.ids", &[("m", map)])
        .unwrap()
        .to_values();
    assert_eq!(format!("{got:?}"), "[[Boolean(true)]]");
}

/// Keys of a JSON value: `m.k` is true in row 1, 1 in row 2, false in row 3, and absent in row 4.
fn keys() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE K(id INT64, g STRING, m STRING, PRIMARY KEY (id));
         INSERT INTO K VALUES (1, 'x', '{\"k\": true}'), (2, 'x', '{\"k\": 1}'),
            (3, 'y', '{\"k\": false}'), (4, 'y', '{}');",
    )
    .unwrap();
    db
}

#[test]
fn a_value_that_carries_its_type_is_a_predicate_only_as_a_boolean() {
    let db = keys();
    for q in [
        "MATCH (n:K) WHERE n.m.k RETURN n.id",
        "MATCH (n:K) WHERE NOT n.m.k RETURN n.id",
        "MATCH (n:K) WHERE n.m.k AND n.id > 0 RETURN n.id",
        "MATCH (n:K) WHERE n.id > 0 AND (n.m.k OR false) RETURN n.id",
        "MATCH (n:K) RETURN n.m.k XOR true",
        "MATCH (n:K) RETURN CASE WHEN n.m.k THEN 1 ELSE 0 END",
        "MATCH (n:K) WITH n.m.k AS k WHERE k RETURN k",
        "MATCH (n:K) RETURN any(x IN [n.id] WHERE n.m.k)",
        "MATCH (n:K) RETURN [x IN [n.id] WHERE n.m.k | x]",
        "MATCH (n:K) WHERE EXISTS { MATCH (o:K) WHERE o.id = n.id AND o.m.k } RETURN n.id",
    ] {
        let got = rows(&db, q);
        assert!(got.contains("TypeError"), "{q}: {got}");
    }
    // a null that a branch gives is no value of another type
    check(&[
        (
            "MATCH (n:A {id: 5}) RETURN NOT (CASE WHEN n.id = 5 THEN n.s ELSE false END)",
            "null",
        ),
        (
            "MATCH (n:A {id: 5}) RETURN (CASE WHEN n.id = 5 THEN n.s ELSE 1 END) - 1",
            "null",
        ),
        (
            "MATCH (n:A|B {id: 1}) RETURN toString(CASE WHEN toString(n.id) = '1' THEN n.flag ELSE false END)",
            "'true'",
        ),
    ]);
    let only = "MATCH (n:K) WHERE n.id <> 2";
    for (q, want) in [
        ("AND n.m.k RETURN n.id", "1"),
        ("AND NOT n.m.k RETURN n.id", "3"),
        (
            "RETURN CASE WHEN n.m.k THEN n.id ELSE 0 END AS c ORDER BY c",
            "0; 0; 1",
        ),
    ] {
        let q = format!("{only} {q}");
        assert_eq!(rows(&db, &q), want, "{q}");
    }
}

#[test]
fn min_and_max_order_booleans_before_numbers() {
    let db = keys();
    for (q, want) in [
        ("MATCH (n:K) RETURN min(n.m.k), max(n.m.k)", "false,1"),
        (
            "MATCH (n:K) RETURN n.g AS g, min(n.m.k), max(n.m.k) ORDER BY g",
            "'x',true,1; 'y',false,false",
        ),
        (
            "MATCH (n:K) WITH min(n.m.k) AS lo, max(n.m.k) AS hi RETURN lo = false, hi = true",
            "true,false",
        ),
        (
            "MATCH (n:K) RETURN {a: min(n.m.k)}, [max(n.m.k)]",
            "{a:false},[1]",
        ),
        (
            "MATCH (n:K) RETURN size(max(n.m.z)), max(n.m.k) + 1",
            "null,2",
        ),
        (
            "MATCH (n:K) WHERE n.id = 4 RETURN min(n.m.k), max(n.m.k)",
            "null,null",
        ),
        (
            "MATCH (n:K) WITH n.g AS g, max(n.m.k) AS hi WHERE g = 'y' RETURN toString(hi)",
            "'false'",
        ),
    ] {
        assert_eq!(rows(&db, q), want, "{q}");
    }
    // a property that tables give different types, and text below a boolean
    check(&[
        ("MATCH (n:A|B) RETURN min(n.flag), max(n.flag)", "false,1"),
        ("MATCH (n:A|B) RETURN min(n.s), max(n.s)", "'1',7"),
    ]);
}

#[test]
fn to_string_of_a_key_writes_a_boolean_by_its_name() {
    let db = keys();
    for (q, want) in [
        (
            "MATCH (n:K) RETURN toString(n.m.k) AS t ORDER BY n.id",
            "'true'; '1'; 'false'; null",
        ),
        (
            "MATCH (n:K {id: 1}) RETURN toString(head([n.m.k]))",
            "'true'",
        ),
        (
            "MATCH (n:K {id: 1}) RETURN toString(coalesce(n.m.z, n.m.k))",
            "'true'",
        ),
        (
            "MATCH (n:K) RETURN toString(min(n.m.k)), toString(max(n.m.k))",
            "'false','1'",
        ),
        (
            "MATCH (n:K {id: 1}) RETURN toString(toString(n.m.k))",
            "'true'",
        ),
    ] {
        assert_eq!(rows(&db, q), want, "{q}");
    }
}
