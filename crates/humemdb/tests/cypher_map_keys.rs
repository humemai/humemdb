//! Maps that write a key twice, keys of values inside maps, and `toInteger()` of a value of no
//! type, answered as Neo4j answers them (#1310; recorded with Neo4j 2026.10.2).

use humemdb::{Database, Value};

fn rows(cypher: &str) -> Vec<Vec<Value>> {
    let db = Database::open_in_memory().unwrap();
    db.cypher(cypher, &[])
        .unwrap_or_else(|e| panic!("{cypher}: {e}"))
        .to_values()
}

fn error(cypher: &str) -> String {
    let db = Database::open_in_memory().unwrap();
    db.cypher(cypher, &[]).expect_err(cypher).to_string()
}

#[test]
fn a_repeated_key_has_its_last_value() {
    for query in [
        "RETURN {year: 1, year: 2}.year",
        "WITH {a: 'x', a: 2} AS m RETURN m.a",
        "RETURN {b: {a: 1}, b: {a: 2}}.b.a",
        "WITH {a: 1, a: 2} AS m UNWIND [m] AS x RETURN x.a",
        "RETURN {a: 1, a: count(*) + 1}.a",
    ] {
        assert_eq!(rows(query), [[Value::Integer(2)]], "{query}");
    }
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1);")
        .unwrap();
    assert_eq!(
        db.cypher("MATCH (n:p) RETURN n {.id, id: 9}.id", &[])
            .unwrap()
            .to_values(),
        [[Value::Integer(9)]]
    );
    // a projection writes its entries one over the other, and still aggregates for each
    let found = db
        .cypher(
            "MATCH (n:p) UNWIND [1, 2] AS i WITH n, n {a: count(i), a: 9} AS m RETURN m.a",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(found, [[Value::Integer(9)]]);
    // nothing that looks at a projection sees an entry that a later one overwrites
    for query in [
        "MATCH (n:p) RETURN n {a: date('2026-01-01'), a: 9}.a AS a",
        "MATCH (n:p) RETURN n {a: n, a: 9}.a AS a UNION RETURN 9 AS a",
        "MATCH (n:p) WITH n {a: 1, b: 2, a: 9} AS m RETURN m.a AS a UNION MATCH (n:p) WITH n {b: 2, a: 9} AS m RETURN m.a AS a",
    ] {
        assert_eq!(
            db.cypher(query, &[]).unwrap().to_values(),
            [[Value::Integer(9)]],
            "{query}"
        );
    }
    // Neo4j still aggregates for the entry that it overwrites
    let refused = error("UNWIND [1, 2] AS i RETURN {a: count(*), a: 1}");
    assert!(refused.contains("each key of a map once"), "{refused}");
}

#[test]
fn a_key_of_a_value_inside_a_map_that_is_no_map_is_a_type_error() {
    for (query, kind) in [
        ("RETURN {a: {d: 5}}.a.d.year", "Integer"),
        ("RETURN {a: {d: 1.5}}.a.d.year", "Float"),
        ("WITH {d: 'abc'} AS m RETURN m.d.year", "String"),
        // a text that holds JSON is a text, not a map
        (r#"WITH {d: '{"year": 1}'} AS m RETURN m.d.year"#, "String"),
        ("WITH {d: true} AS m RETURN m.d.year", "Boolean"),
        ("WITH {d: [1]} AS m RETURN m.d.year", "List"),
        ("WITH {d: 'abc'} AS m RETURN m['d']['year']", "String"),
        ("WITH {d: 'abc'} AS m RETURN m.d.year.month", "String"),
        ("WITH [{d: 'abc'}] AS l RETURN l[0].d.year", "String"),
        (r#"RETURN {d: 0, d: '{"year": 1}'}['d']['year']"#, "String"),
    ] {
        let found = error(query);
        let want = format!("InvalidArgumentType: property `year` of a {kind}");
        assert!(found.contains(&want), "{query}: {found}");
    }
    assert_eq!(
        rows(
            "WITH {d: {year: 4}, n: null} AS m RETURN m.d.year, m.d.gone.year, m.n.year, m.gone.year"
        ),
        [[Value::Integer(4), Value::Null, Value::Null, Value::Null]]
    );
}

#[test]
fn to_integer_and_to_float_read_a_text_that_min_picked() {
    assert_eq!(
        rows("UNWIND [1, 'x'] AS n WITH min(n) AS v RETURN toInteger(v), toFloat(v)"),
        [[Value::Null, Value::Null]]
    );
    assert_eq!(
        rows("UNWIND [1, '7.9'] AS n WITH min(n) AS v RETURN toInteger(v), toFloat(v)"),
        [[Value::Integer(7), Value::Real(7.9)]]
    );
    assert_eq!(
        rows("UNWIND [1, 'x'] AS n WITH max(n) AS v RETURN toInteger(v), toFloat(v)"),
        [[Value::Integer(1), Value::Real(1.0)]]
    );
}
