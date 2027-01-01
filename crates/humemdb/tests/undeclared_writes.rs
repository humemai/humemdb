//! A write that names what nobody declared is refused (#1323). For the plain shapes the message
//! has statements to run: they run, and then the refused statement runs. Any other shape gets a
//! note and no statement.

use humemdb::{Database, Mapping, Options, Value};
use humemdb_cypher::mapping::{NodeSource, Property, ValueType};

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

/// Run what the message says to run: the statements after `Run: `.
fn follow(db: &Database, message: &str) {
    let (_, rest) = message
        .split_once(". Run: ")
        .unwrap_or_else(|| panic!("nothing to run: {message}"));
    let (run, _) = rest
        .split_once("; then this statement again")
        .unwrap_or_else(|| panic!("no end: {message}"));
    for s in run.split("; ") {
        db.cypher(s, &[])
            .unwrap_or_else(|e| panic!("{s}: {e}\nfrom: {message}"));
    }
}

/// A mapping that has one node table, keyed by `key`.
fn mapping(table: &str, label: &str, key: &str) -> Mapping {
    Mapping {
        nodes: vec![NodeSource {
            labels: vec![label.into()],
            table: table.into(),
            key: vec![key.into()],
            properties: vec![Property {
                name: key.into(),
                column: key.into(),
                value_type: ValueType::Integer,
            }],
        }],
        ..Mapping::default()
    }
}

/// A database opened with [`mapping`].
fn given(table: &str, label: &str, key: &str) -> Database {
    let options = Options::with_mapping(mapping(table, label, key));
    Database::open_in_memory_with(options).unwrap()
}

/// A refusal with no statement to run, which says `part`.
#[track_caller]
fn said(setup: &[&str], statement: &str, part: &str) {
    said_of(&Database::open_in_memory().unwrap(), setup, statement, part);
}

#[track_caller]
fn said_of(db: &Database, setup: &[&str], statement: &str, part: &str) {
    let m = refusal(db, setup, statement);
    println!("{statement}\n    {m}");
    assert!(m.contains(part), "{m}");
    assert!(!m.contains("Run: "), "{m}");
    assert!(!m.contains("one of ;") && !m.contains("open_graph"), "{m}");
}

#[track_caller]
fn check(setup: &[&str], statement: &str) -> String {
    check_of(&Database::open_in_memory().unwrap(), setup, statement)
}

#[track_caller]
fn check_of(db: &Database, setup: &[&str], statement: &str) -> String {
    let message = refusal(db, setup, statement);
    println!("{statement}\n    {message}");
    assert!(!message.contains("one of ;"), "{message}");
    assert!(!message.contains("open_graph"), "{message}");
    follow(db, &message);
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
    check(&[], "CREATE (:Thing {id: 1}), (:Thing {id: 2})");
    check(
        &[],
        "CREATE (:E {x: -1.5, b: true, d: date('2026-01-31'), t: datetime('2026-01-31T09:30:00Z'), \
         l: localdatetime('2026-01-31T09:30:00'), n: null})",
    );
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
}

#[test]
fn a_property_that_the_table_lacks() {
    let m = check(&[P], "CREATE (:P {age: 1})");
    assert!(m.contains("Run: ALTER TABLE P ADD age INT64;"), "{m}");
    check(&[P], "CREATE (:P {age: 1, nick: 'n'})");
    check(&[P], "MERGE (n:P {id: 1}) ON CREATE SET n.age = 1");
    check(&[P], "MERGE (:P {email: 'a'})");
    check(&[P], "MERGE (:P {name: 'a', age: 1})");
    check(&[P, ROWS_P], "MATCH (n:P) SET n.age = 1");
    check(
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:Q) CREATE (a)-[:R {w: 1}]->(b)",
    );
    check(
        &[P, Q, R, ROWS, "MATCH (a:P), (b:Q) CREATE (a)-[:R]->(b)"],
        "MATCH ()-[r:R]->() SET r.w = 1",
    );
}

#[test]
fn an_unusual_shape_gets_a_note_and_no_statement() {
    let thing = "no node table has the label (:Thing)";
    said(&[], "CREATE ()", "a node needs a label");
    said(&[P], "CREATE ()", "as in (:P), or declare one");
    said(&[P], "CREATE (:p)", "Labels are case sensitive: write (:P)");
    said(&[], "CREATE (:A:B {v: 1})", "write one label");
    said(
        &[],
        "CREATE (:Thing {tags: [1, 'a']})",
        "all of one type and with no null",
    );
    said(
        &[],
        "CREATE (:Thing {meta: {a: 1}})",
        "write it as a string of JSON",
    );
    said(
        &[],
        "CREATE (:Thing {v: 1}), (:Thing {v: 'x'})",
        "values of two types",
    );
    said(&[], "UNWIND [1, 2] AS v CREATE (:Thing {a: v})", thing);
    said(
        &[],
        "CREATE (a:Thing {v: 1}) WITH a CREATE (:Other {w: 2})",
        thing,
    );
    said(&[], "CREATE (:Thing {a: 1 + 1})", thing);
    said(&[], "CREATE (:Thing {ID: 1})", thing);
    said(&[], "CREATE (:Thing {id: 1}), (:Thing {id: 1})", thing);
    said(&[], "CREATE (:Thing {`a b`: 1})", thing);
    said(&[], "CREATE (:Thing {`primary`: 1})", thing);
    said(
        &[],
        "CREATE (:`My Label`)",
        "no node table has the label (:My Label)",
    );
    said(
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:Q) CREATE (b)-[:R]->(a)",
        "write the arrow the other way",
    );
    said(
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:P) CREATE (a)-[:R {since: 2020}]->(b)",
        "declare another type for this pair first",
    );
    said(
        &[P, Q],
        "MATCH (a:Ghost), (b:Q) CREATE (a)-[:T]->(b)",
        "No node table has the label Ghost",
    );
    // a table that was made in SQL
    said(
        &["CREATE TABLE own(k TEXT PRIMARY KEY)"],
        "CREATE (:own {k: 'a', w: 1})",
        "add the column w to it with ALTER TABLE in SQL first",
    );
    said(
        &[
            "CREATE TABLE own(k TEXT PRIMARY KEY)",
            "INSERT INTO own VALUES ('a')",
        ],
        "MATCH (a:own), (b:own) CREATE (a)-[:S]->(b)",
        "CREATE REL TABLE",
    );
}

/// The shapes that a review found a statement to be wrong or short for.
#[test]
fn a_mix_of_given_and_omitted_ids() {
    said(
        &[],
        "CREATE (:Thing {id: 1}), (:Thing), (:Thing {id: 2})",
        "no node table has the label (:Thing)",
    );
}

#[test]
fn a_map_set_on_an_unlabeled_variable() {
    said(
        &[P, ROWS_P],
        "MATCH (n) SET n += {age: 1, nick: 'n'}",
        "add the label",
    );
}

#[test]
fn a_table_that_a_given_mapping_keys_by_another_column() {
    let db = given("person", "person", "code");
    said_of(
        &db,
        &[
            "CREATE TABLE person(id INTEGER PRIMARY KEY, code INTEGER UNIQUE)",
            "INSERT INTO person VALUES (1, 1)",
        ],
        "MATCH (a:person), (b:person) CREATE (a)-[:KNOWS]->(b)",
        "CREATE REL TABLE",
    );
}

#[test]
fn a_name_used_as_a_label_and_as_a_type() {
    said(
        &[],
        "CREATE (:Thing)-[:Thing]->(:Thing)",
        "each table needs its own name",
    );
}

#[test]
fn a_reserved_property_of_a_relationship() {
    said(
        &[],
        "CREATE (:A)-[:R {src: 1}]->(:B)",
        "no node table has the label (:A)",
    );
}

#[test]
fn a_property_that_is_a_word_of_alter_table() {
    said(&[P], "CREATE (:P {column: 1})", "has no property column");
}

#[test]
fn a_name_or_a_shape_that_sqlite_or_a_write_refuses() {
    said(&[P], "CREATE (:P {rowid: 1})", "has no property rowid");
    said(
        &["CREATE TABLE Thing(x)"],
        "CREATE (:Thing {a: 1})",
        "no node table has the label (:Thing)",
    );
    said(
        &["CREATE TABLE base(x)", "CREATE INDEX Thing ON base(x)"],
        "CREATE (:Thing {a: 1})",
        "no node table has the label (:Thing)",
    );
    said(
        &[],
        "CREATE (n:Thing {a: 1}) SET n.b = 2",
        "no node table has the label (:Thing)",
    );
}

#[test]
fn a_merge_that_no_declaration_lets_through() {
    said(
        &[],
        "MERGE (:Thing {email: null})",
        "no node table has the label (:Thing)",
    );
    said(
        &["CREATE NODE TABLE C(a INT64, b INT64, PRIMARY KEY (a, b))"],
        "MERGE (:C {email: 'a'})",
        "has no property email",
    );
}

/// A file where `CREATE NODE TABLE` declared `P`, opened again with a mapping that gives the
/// table `u` the label `p`.
fn p_beside_p(declaration: &str, tag: &str) -> (Database, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "humemdb-undeclared-{}-{tag}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(&format!(
        "{declaration}; CREATE TABLE u(id INTEGER PRIMARY KEY);"
    ))
    .unwrap();
    drop(db);
    let db = Database::open_with(&path, Options::with_mapping(mapping("u", "p", "id"))).unwrap();
    (db, path)
}

#[test]
fn a_label_that_differs_from_another_only_by_case() {
    let (db, path) = p_beside_p("CREATE NODE TABLE P(id SERIAL, PRIMARY KEY (id))", "label");
    check_of(&db, &[], "CREATE (:P {age: 1})");
    drop(db);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_rel_table_cannot_reference_a_key_that_is_not_unique() {
    said_of(
        &given("P", "P", "code"),
        &["CREATE TABLE P(id INTEGER PRIMARY KEY, code INTEGER)"],
        "MATCH (a:P), (b:P) CREATE (a)-[:R]->(b)",
        "CREATE REL TABLE",
    );
}

#[test]
fn an_end_whose_label_differs_from_another_only_by_case() {
    let (db, path) = p_beside_p("CREATE NODE TABLE P(id INT64, PRIMARY KEY (id))", "end");
    said_of(
        &db,
        &[],
        "MATCH (a:P), (b:P) CREATE (a)-[:R]->(b)",
        "CREATE REL TABLE",
    );
    drop(db);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_merge_that_is_refused_whatever_is_declared() {
    said(
        &[P, Q, ROWS],
        "MATCH (a:P), (b:Q) MERGE (a)-[:T {w: null}]->(b)",
        "CREATE REL TABLE",
    );
    said(
        &[],
        "MERGE (n:Thing {x: 1}) ON CREATE SET n.x = 2",
        "no node table has the label (:Thing)",
    );
}

#[test]
fn a_label_that_two_node_tables_carry() {
    let mut two = mapping("a", "P", "id");
    two.nodes.extend(mapping("b", "P", "id").nodes);
    let db = Database::open_in_memory_with(Options::with_mapping(two)).unwrap();
    let m = refusal(
        &db,
        &[
            "CREATE TABLE a(id INTEGER PRIMARY KEY)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY)",
        ],
        "MATCH (a:P), (b:P) CREATE (a)-[:R]->(b)",
    );
    assert!(!m.contains("Run: "), "{m}");
}

#[test]
fn on_create_and_on_match_set_change_only_what_the_merge_writes() {
    let note = "change what their MERGE writes";
    said(
        &[P, ROWS_P],
        "MATCH (p:P) MERGE (n:Thing {name: 'x'}) ON CREATE SET p.age = 1",
        note,
    );
    said(
        &[P, ROWS_P],
        "MATCH (p:P) MERGE (n:Thing {name: 'x'}) ON MATCH SET p.age = 1",
        note,
    );
    said(
        &[P, Q, ROWS],
        "MATCH (a:P), (b:Q) MERGE (a)-[:T]->(b) ON CREATE SET a.age = 1",
        note,
    );
    // the way the note names
    check(
        &[P, ROWS_P],
        "MATCH (p:P) MERGE (n:Thing {name: 'x'}) SET p.age = 1",
    );
}

#[test]
fn a_set_after_a_merge() {
    let m = check(&[P], "MERGE (n:P {id: 1}) SET n.age = 1");
    assert!(m.contains("Run: ALTER TABLE P ADD age INT64;"), "{m}");
    check(&[], "MERGE (n:Thing {id: 1}) SET n.age = 1");
    check(
        &[],
        "MERGE (n:Thing {name: 'x'}) SET n.name = 'y', n.age = 1",
    );
    check(
        &[P, Q, R, ROWS],
        "MATCH (a:P), (b:Q) MERGE (a)-[r:R]->(b) SET r.w = 1",
    );
    check(
        &[P, Q, ROWS],
        "MATCH (a:P), (b:Q) MERGE (a)-[r:T]->(b) SET r.w = 1",
    );
}

#[test]
fn a_merge_on_a_unique_constraint() {
    let unique = "CREATE CONSTRAINT FOR (n:P) REQUIRE n.name IS UNIQUE";
    let m = check(
        &[P, unique],
        "MERGE (n:P {name: 'a'}) ON CREATE SET n.age = 1",
    );
    assert!(m.contains("Run: ALTER TABLE P ADD age INT64;"), "{m}");
    check(&[P, unique], "MERGE (n:P {name: 'a'}) SET n.age = 1");
}

#[test]
fn a_set_of_an_id_that_is_not_the_key() {
    let m = check(
        &[P, Q, R, ROWS, "MATCH (a:P), (b:Q) CREATE (a)-[:R]->(b)"],
        "MATCH ()-[r:R]->() SET r.id = 7",
    );
    assert!(m.contains("Run: ALTER TABLE R ADD id INT64;"), "{m}");
    let keyed = "CREATE NODE TABLE C(code INT64, PRIMARY KEY (code))";
    check(
        &[keyed, "CREATE (:C {code: 1})"],
        "MATCH (n:C) SET n.id = 7",
    );
}

#[test]
fn a_set_of_the_key_gets_no_statement() {
    said(
        &[P, ROWS_P],
        "MATCH (n:P) SET n.age = 1, n.id = 7",
        "has no property age",
    );
    said(
        &["CREATE NODE TABLE C(a INT64, b INT64, PRIMARY KEY (a, b))"],
        "MATCH (n:C) SET n.age = 1",
        "a key of one column",
    );
}

#[test]
fn a_negative_integer_id() {
    check(&[], "CREATE (:Thing {id: -1})");
    check(&[], "CREATE (:Thing {id: -1}), (:Thing {id: 1})");
    check(&[], "MERGE (:Thing {id: -1})");
    said(
        &[],
        "CREATE (:Thing {id: -1}), (:Thing {id: -1})",
        "no node table has the label (:Thing)",
    );
}

#[test]
fn a_set_of_the_key_of_a_table_to_declare() {
    said(
        &[],
        "MERGE (n:Thing {id: 1}) SET n.id = 2",
        "no node table has the label (:Thing)",
    );
    said(
        &[],
        "MERGE (n:Thing {name: 'x'}) SET n.id = 2",
        "no node table has the label (:Thing)",
    );
}

/// A node table whose key is a text, which the database does not fill.
const C: &str = "CREATE NODE TABLE C(code STRING, PRIMARY KEY (code))";

#[test]
fn a_key_that_on_create_set_gives() {
    let m = check(&[C], "MERGE (n:C {email: 'a'}) ON CREATE SET n.code = 'c'");
    assert!(
        m.contains("ALTER TABLE C ADD email STRING; CREATE CONSTRAINT"),
        "{m}"
    );
}

#[test]
fn a_new_row_without_its_key_gets_no_statement() {
    let setup = [
        C,
        "ALTER TABLE C ADD email STRING",
        "CREATE CONSTRAINT FOR (n:C) REQUIRE n.email IS UNIQUE",
    ];
    for statement in [
        "MERGE (n:C {email: 'a'}) ON CREATE SET n.age = 1",
        "CREATE (:C {age: 1})",
        "CREATE (:C {code: 'a', age: 1}), (:C)",
    ] {
        said(&setup, statement, "has no property age");
    }
    said(&[C], "MERGE (:C {email: 'a'})", "has no property email");
    check(
        &setup,
        "MERGE (n:C {email: 'a'}) ON CREATE SET n.code = 'c', n.age = 1",
    );
}

#[test]
fn a_property_written_twice() {
    said(
        &[P],
        "CREATE (:New) MERGE (:P {a: 1, a: 2})",
        "no node table has the label (:New)",
    );
    said(
        &[],
        "CREATE (:Thing {a: 1, a: 2})",
        "no node table has the label (:Thing)",
    );
    said(
        &[],
        "CREATE (:A)-[:R {w: 1, w: 2}]->(:B)",
        "no node table has the label (:A)",
    );
}

#[test]
fn a_negation_that_overflows() {
    for statement in [
        "CREATE (:Thing {id: -(-9223372036854775808)})",
        "CREATE (:Thing {a: -(-9223372036854775808)})",
    ] {
        said(&[], statement, "no node table has the label (:Thing)");
    }
}

const ROWS_P: &str = "CREATE (:P {id: 1})";

#[test]
fn a_parameter_map_names_no_key() {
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
fn a_set_on_a_relationship_without_a_key_of_one_column() {
    let person = "CREATE TABLE person(id INTEGER PRIMARY KEY)";
    let knows = "CREATE TABLE knows(src INTEGER REFERENCES person(id), \
                 dst INTEGER REFERENCES person(id), PRIMARY KEY (src, dst))";
    // the `SET` is refused whatever else is declared
    said(
        &[person, knows],
        "MATCH ()-[r:knows]->() CREATE (:Thing) SET r.id = 7",
        "Thing",
    );
}

#[test]
fn a_list_of_one_type_gets_a_list_column() {
    check(
        &[],
        "CREATE (:Thing {s: ['a'], i: [1, -2], d: [1.5], b: [true]})",
    );
}

#[test]
fn a_list_in_a_merge_pattern_or_of_a_declared_property() {
    said(&[], "MERGE (:Thing {tags: ['x']})", "ON CREATE SET");
    let m = "CREATE NODE TABLE M(id SERIAL PRIMARY KEY, s STRING[])";
    check(&[m], "CREATE (:M {s: [], hits: [1]})");
}
