//! A write that names what nobody declared is refused with what to run (#1323): for every shape,
//! the statements of the message run, and then the refused statement runs.

use humemdb::{Database, Value};

/// The refusal of `statement`, after `setup` (statements of Cypher or of the graph schema).
fn refusal(db: &Database, setup: &[&str], statement: &str) -> String {
    for s in setup {
        db.execute(s, &[])
            .map(drop)
            .or_else(|_| db.cypher(s, &[]).map(drop))
            .unwrap_or_else(|e| panic!("setup {s}: {e}"));
    }
    match db.cypher(statement, &[]) {
        Ok(_) => panic!("not refused: {statement}"),
        Err(e) => e.to_string(),
    }
}

/// Run what the message says to run: the statements of the graph after `Run: `, and those of SQL
/// after `did not make the table: `.
fn follow(db: &Database, message: &str) {
    let part = |after: &str| -> Vec<String> {
        let Some((_, rest)) = message.split_once(after) else {
            return Vec::new();
        };
        let end = [". And with conn.execute", "; then this statement again"]
            .iter()
            .filter_map(|e| rest.find(e))
            .min()
            .unwrap_or_else(|| panic!("no end: {message}"));
        rest[..end].split("; ").map(str::to_owned).collect()
    };
    let graph = if message.contains(". Run: ") {
        part(". Run: ")
    } else {
        Vec::new()
    };
    let sql = part("did not make the table: ");
    assert!(
        !graph.is_empty() || !sql.is_empty(),
        "nothing to run: {message}"
    );
    for s in graph {
        let s = s.replace("<type>", "INT64");
        db.cypher(&s, &[])
            .unwrap_or_else(|e| panic!("{s}: {e}\nfrom: {message}"));
    }
    for s in sql {
        db.execute(&s, &[])
            .unwrap_or_else(|e| panic!("{s}: {e}\nfrom: {message}"));
    }
}

#[track_caller]
fn check(setup: &[&str], statement: &str) -> String {
    let db = Database::open_in_memory().unwrap();
    let message = refusal(&db, setup, statement);
    println!("{statement}\n    {message}");
    assert!(!message.contains("one of ;"), "{message}");
    assert!(!message.contains("open_graph"), "{message}");
    follow(&db, &message);
    db.cypher(statement, &[])
        .unwrap_or_else(|e| panic!("{statement}: {e}\nfollowed: {message}"));
    message
}

const P: &str = "CREATE NODE TABLE P(id SERIAL, name STRING, PRIMARY KEY (id))";
const Q: &str = "CREATE NODE TABLE Q(id INT64, PRIMARY KEY (id))";
const R: &str = "CREATE REL TABLE R(FROM P TO Q)";
const ROWS: &str = "CREATE (:P {id: 1}), (:Q {id: 1})";

#[test]
fn a_node_of_an_undeclared_label() {
    let m = check(&[], "CREATE (:Thing {name: 'x'})");
    assert!(
        m.contains("Run: CREATE NODE TABLE Thing(id SERIAL, name STRING, PRIMARY KEY (id))"),
        "{m}"
    );
    check(&[], "CREATE (:Thing)");
    check(&[P], "CREATE (:Thing {name: 'x'})");
    check(&[], "CREATE (:Thing {id: 1, name: 'x'})");
    check(&[], "CREATE (:Thing {id: 'a'})");
    check(&[], "CREATE (:Thing {id: 'a'}), (:Thing {name: 'b'})");
    check(&[], "CREATE (:Thing {id: 7}), (:Thing {name: 'b'})");
    check(
        &[],
        "CREATE (:E {x: -1.5, b: true, d: date('2026-01-31'), t: datetime('2026-01-31T09:30:00Z'), \
         l: localdatetime('2026-01-31T09:30:00'), n: null})",
    );
    check(&[], "CREATE (:`My Label` {`a b`: 1})");
    let m = check(&[], "UNWIND [1, 2] AS v CREATE (:Fresh {a: v})");
    assert!(m.contains("Fresh.a has a type that cannot be known"), "{m}");
    check(&[], "CREATE (a:Thing {v: 1}) WITH a CREATE (:Other {w: 2})");
}

#[test]
fn a_merge_of_an_undeclared_label() {
    check(&[], "MERGE (:Thing {name: 'x'})");
    check(&[], "MERGE (:Thing {id: 1})");
    check(&[], "MERGE (:Thing {id: 'a'})");
    check(&[], "MERGE (:Thing {id: 1, name: 'x'})");
    check(&[], "MERGE (:Thing {a: 1, b: 2})");
    check(
        &[],
        "MERGE (n:Thing {name: 'x'}) ON CREATE SET n.age = 1 ON MATCH SET n.seen = true",
    );
}

#[test]
fn a_relationship_of_an_undeclared_type() {
    check(
        &[],
        "CREATE (:Person {name: 'a'})-[:KNOWS {since: 2020}]->(:Person {name: 'b'})",
    );
    check(&[], "CREATE (:A)<-[:R]-(:B)");
    check(&[], "CREATE (a:A)-[:R]->(a)");
    check(&[], "CREATE (:`My Label`)-[:`HAS IT`]->(:`My Label`)");
    let m = check(&[P, Q, ROWS], "MATCH (a:P), (b:Q) CREATE (a)-[:T]->(b)");
    assert!(m.contains("Run: CREATE REL TABLE T(FROM P TO Q);"), "{m}");
    check(
        &[P, Q, ROWS],
        "MATCH (a:P), (b:Q) CREATE (b)<-[:T {w: 'x'}]-(a)",
    );
    check(
        &[P, Q, ROWS],
        "MATCH (a:P), (b:Q) MERGE (a)-[r:T]->(b) ON CREATE SET r.since = 2020",
    );
    check(&[P, Q, R, ROWS], "MATCH (a:P), (b:Q) CREATE (a)-[:T]->(b)");
    check(
        &[P, Q, ROWS],
        "MATCH (a:P), (b:Q) WITH a AS x, b AS y CREATE (x)-[:T]->(y)",
    );
    // tables that were made in SQL and are mapped by their keys
    check(
        &[
            "CREATE TABLE own(k TEXT PRIMARY KEY)",
            "INSERT INTO own VALUES ('a')",
        ],
        "MATCH (a:own), (b:own) CREATE (a)-[:S]->(b)",
    );
}

#[test]
fn a_property_that_the_table_lacks() {
    let m = check(&[P], "CREATE (:P {age: 1})");
    assert!(m.contains("Run: ALTER TABLE P ADD age INT64;"), "{m}");
    check(&[P], "CREATE (:P {age: 1, nick: 'n'})");
    check(&[P], "MERGE (n:P {id: 1}) ON CREATE SET n.age = 1");
    check(&[P, ROWS_P], "MATCH (n:P) SET n.age = 1");
    check(&[P, ROWS_P], "MATCH (n:P) SET n += {age: 1, nick: 'n'}");
    check(&[P, ROWS_P], "MATCH (n:P) SET n = {id: 1, age: 1}");
    check(&[P, ROWS_P], "MATCH (n:P) WITH n AS x SET x.age = 1.5");
    check(&[P, ROWS_P], "MATCH (n:P) SET n.age = 1 + 1");
    check(
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:Q) CREATE (a)-[:R {w: 1}]->(b)",
    );
    check(
        &[P, Q, R, ROWS, "MATCH (a:P), (b:Q) CREATE (a)-[:R]->(b)"],
        "MATCH ()-[r:R]->() SET r.w = 1",
    );
    // a table that was made in SQL takes its column in SQL
    let m = check(
        &["CREATE TABLE own(k TEXT PRIMARY KEY)"],
        "CREATE (:own {k: 'a', w: 1, s: 'x', t: ['a']})",
    );
    assert!(
        m.contains("Run with conn.execute") && m.contains("ADD COLUMN \"w\" INTEGER"),
        "{m}"
    );
}

const ROWS_P: &str = "CREATE (:P {id: 1})";

#[test]
fn what_no_statement_declares_is_said() {
    let said = |setup: &[&str], statement: &str, part: &str| {
        let db = Database::open_in_memory().unwrap();
        let m = refusal(&db, setup, statement);
        println!("{statement}\n    {m}");
        assert!(m.contains(part), "{m}");
        assert!(!m.contains("one of ;") && !m.contains("open_graph"), "{m}");
    };
    said(&[], "CREATE ()", "a node needs a label");
    said(&[P], "CREATE ()", "as in (:P), or declare one");
    said(&[P], "CREATE (:p)", "Labels are case sensitive: write (:P)");
    said(&[], "CREATE (:A:B {v: 1})", "write one label");
    said(
        &[],
        "CREATE (:A {tags: [1]})",
        "write it as a string of JSON",
    );
    said(
        &[],
        "CREATE (:A {v: 1}), (:A {v: 'x'})",
        "values of two types",
    );
    said(
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:Q) CREATE (b)-[:R]->(a)",
        "write the arrow the other way",
    );
    said(
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:P) CREATE (a)-[:R]->(b)",
        "Run: CREATE REL TABLE R_P_P(FROM P TO P)",
    );
    said(
        &[P, Q],
        "MATCH (a:Ghost), (b:Q) CREATE (a)-[:T]->(b)",
        "No node table has the label Ghost",
    );
    // the keys of a parameter's map are not in the statement
    let db = Database::open_in_memory().unwrap();
    db.cypher(P, &[]).unwrap();
    db.cypher("CREATE (:P)", &[]).unwrap();
    let m = db
        .cypher(
            "MATCH (n:P) SET n += $m",
            &[(
                "m",
                Value::Map([("age".to_owned(), Value::Integer(1))].into()),
            )],
        )
        .unwrap_err()
        .to_string();
    println!("MATCH (n:P) SET n += $m\n    {m}");
    assert!(m.contains("ALTER TABLE P ADD <property> <type>"), "{m}");
}

#[test]
fn a_name_that_with_passes_on_is_the_one_that_is_written() {
    let m = check(
        &[
            "CREATE NODE TABLE A(id SERIAL, PRIMARY KEY (id))",
            "CREATE NODE TABLE B(id SERIAL, PRIMARY KEY (id))",
            "CREATE (:A), (:B)",
        ],
        "MATCH (n:A), (m:B) WITH m AS n SET n.age = 1",
    );
    assert!(!m.contains("ALTER TABLE A "), "{m}");
}

#[test]
fn names_that_the_graph_ddl_reads_as_words_are_quoted() {
    check(&[], "CREATE (:Thing {`primary`: 1})");
    check(&[], "CREATE (:`if` {x: 1})");
    check(&[], "CREATE (:A)-[:R {`from`: 'x', one_one: 1}]->(:B)");
    check(&[P], "CREATE (:P {`primary`: 1})");
}

#[test]
fn an_id_that_is_written_twice_is_not_the_key() {
    check(&[], "CREATE (:Thing {id: 1}), (:Thing {id: 1})");
}

#[test]
fn a_column_is_added_once_and_a_merge_gets_its_constraint() {
    // one table that carries two labels
    check(
        &[
            "CREATE TABLE both_(id INTEGER PRIMARY KEY)",
            "CREATE PROPERTY GRAPH g VERTEX TABLES (both_ LABEL A LABEL B)",
            "INSERT INTO both_ VALUES (1)",
        ],
        "MATCH (a:A), (b:B) SET a.score = 1, b.score = 2",
    );
    check(&[P], "MERGE (:P {email: 'a'})");
    check(&[P], "MERGE (:P {name: 'a', age: 1})");
    check(
        &["CREATE TABLE own(k INTEGER PRIMARY KEY)"],
        "MERGE (:own {email: 'a'})",
    );
}

#[test]
fn a_strict_table_takes_the_types_it_has() {
    check(
        &["CREATE TABLE s(k TEXT PRIMARY KEY) STRICT"],
        "CREATE (:s {k: 'a', w: 1, x: 1.5, t: 'x'})",
    );
    let db = Database::open_in_memory().unwrap();
    let m = refusal(
        &db,
        &["CREATE TABLE s(k TEXT PRIMARY KEY) STRICT"],
        "CREATE (:s {k: 'a', b: true, l: [1]})",
    );
    assert!(
        m.contains("ADD COLUMN \"b\" INTEGER") && m.contains("ADD COLUMN \"l\" TEXT"),
        "{m}"
    );
    assert!(m.contains("toInteger()"), "{m}");
    follow(&db, &m);
    let m = refusal(&db, &[], "CREATE (:s {k: 'b', u: 1 + 1})");
    assert!(m.contains("ADD COLUMN \"u\" <type>"), "{m}");
}

#[test]
fn a_property_that_the_property_graph_does_not_list_is_not_added_again() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, age INTEGER); \
         CREATE PROPERTY GRAPH g VERTEX TABLES (t PROPERTIES (id))",
    )
    .unwrap();
    let m = refusal(&db, &[], "CREATE (:t {id: 1, age: 2})");
    assert!(!m.contains("ADD COLUMN") && m.contains("PROPERTIES"), "{m}");
    let m = refusal(&db, &[], "CREATE (:t {id: 1, n: 2})");
    assert!(
        m.contains("ADD COLUMN \"n\"") && m.contains("PROPERTIES"),
        "{m}"
    );
}

#[test]
fn every_pair_of_an_undeclared_type_is_said() {
    let db = Database::open_in_memory().unwrap();
    let m = refusal(
        &db,
        &[
            "CREATE NODE TABLE A(id SERIAL, PRIMARY KEY (id))",
            "CREATE NODE TABLE B(id SERIAL, PRIMARY KEY (id))",
            "CREATE NODE TABLE C(id SERIAL, PRIMARY KEY (id))",
            "CREATE (:A), (:B), (:C)",
        ],
        "MATCH (a:A), (b:B), (c:C) CREATE (a)-[:R]->(b), (a)-[:R]->(c)",
    );
    assert!(m.contains("name a type for each pair"), "{m}");
}

#[test]
fn a_type_for_a_second_pair_keeps_the_properties() {
    let db = Database::open_in_memory().unwrap();
    let m = refusal(
        &db,
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:P) CREATE (a)-[:R {since: 2020}]->(b)",
    );
    assert!(
        m.contains("Run: CREATE REL TABLE R_P_P(FROM P TO P, since INT64);"),
        "{m}"
    );
}

#[test]
fn any_list_of_the_property_graph_is_said() {
    for (tables, graph, table) in [
        (
            "CREATE TABLE t(id INTEGER PRIMARY KEY)",
            "CREATE PROPERTY GRAPH g VERTEX TABLES (t LABEL A PROPERTIES (id) LABEL B)",
            "A:B",
        ),
        (
            "CREATE NODE TABLE P(id INT64, PRIMARY KEY (id))",
            "CREATE OR REPLACE PROPERTY GRAPH g VERTEX TABLES (P PROPERTIES (id))",
            "P",
        ),
    ] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(tables).unwrap();
        let m = refusal(
            &db,
            &[graph],
            &format!("CREATE (:{table} {{id: 1, age: 2}})"),
        );
        assert!(m.contains("add \"age\" to its PROPERTIES"), "{m}");
    }
}

#[test]
fn the_type_of_a_property_is_that_of_the_node_that_is_written() {
    let db = Database::open_in_memory().unwrap();
    let m = refusal(
        &db,
        &[
            "CREATE NODE TABLE A(id INT64, status INT64, PRIMARY KEY (id))",
            "CREATE NODE TABLE B(id INT64, PRIMARY KEY (id))",
            "CREATE REL TABLE LINK(FROM A TO B)",
        ],
        "MATCH (a:A)-[:LINK]->(b) SET a.status = 1, b.status = 'ready'",
    );
    assert!(m.contains("ALTER TABLE B ADD status STRING"), "{m}");
}

#[test]
fn a_generated_key_takes_a_free_name_and_covers_every_row() {
    check(&[], "UNWIND [1, 2] AS x CREATE (:Thing {id: 7})");
    check(&[], "CREATE (:Thing {ID: 1})");
    check(&[], "CREATE (:Thing {ID: 1, node_id: 2})");
}

#[test]
fn a_column_of_sql_is_not_added_without_a_type() {
    let db = Database::open_in_memory().unwrap();
    let m = refusal(
        &db,
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY)",
            "INSERT INTO t VALUES (1)",
        ],
        "MATCH (n:t) SET n.active = NOT false",
    );
    assert!(m.contains("ADD COLUMN \"active\" <type>"), "{m}");
    let m = db
        .cypher(
            "MATCH (n:t) SET n += $m",
            &[(
                "m",
                Value::Map([("age".to_owned(), Value::Integer(1))].into()),
            )],
        )
        .unwrap_err()
        .to_string();
    assert!(m.contains("ADD COLUMN <property> <type>"), "{m}");
}

#[test]
fn a_rel_table_is_not_offered_where_it_cannot_end() {
    let db = Database::open_in_memory().unwrap();
    let m = refusal(
        &db,
        &[
            "CREATE TABLE person(id INTEGER PRIMARY KEY)",
            "CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person)",
            "INSERT INTO person VALUES (1)",
        ],
        "MATCH (a:Person), (b:Person) CREATE (a)-[:KNOWS]->(b)",
    );
    assert!(
        !m.contains("CREATE REL TABLE KNOWS(") && m.contains("PROPERTY GRAPH"),
        "{m}"
    );
}
