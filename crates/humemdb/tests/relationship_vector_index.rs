//! A vector index on a relationship type (humemdb#481): `CREATE VECTOR INDEX ... FOR
//! ()-[r:FACT]-() ON r.embedding` on an edge table whose key is an integer (the key is the
//! `rowid` of the vector index) and on one whose key is text (a key table). After every write,
//! through Cypher and through SQL, the index must rank what the table holds, with the score
//! that a node index gives.

use humemdb::{Database, Options, Value};
use humemdb_cypher::mapping::{
    End, Mapping, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};

const VECTOR: &str = "CREATE VECTOR INDEX fe IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding \
                      OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";
use ValueType::{Bytes, Integer, String as Text};

/// `(label, table, properties)` of a node table keyed by `id`.
type Node<'a> = (&'a str, &'a str, &'a [(&'a str, ValueType)]);

/// `(type, table, [source, destination])` of a table of relationships keyed by `id`, whose ends
/// are its columns `src` and `dst`.
type Edge<'a> = (&'a str, &'a str, [&'a str; 2]);

fn properties(columns: &[(&str, ValueType)]) -> Vec<Property> {
    columns
        .iter()
        .map(|(name, value_type)| Property {
            name: (*name).into(),
            column: (*name).into(),
            value_type: *value_type,
        })
        .collect()
}

/// An empty database opened with this mapping: the tables of these tests have no foreign keys, so
/// that rows without an end can be made, and no key of theirs says which is a relationship.
/// `id` is the type of the key of the relationship tables.
fn open_mapped(nodes: &[Node], edges: &[Edge], id: ValueType) -> Database {
    let end = |column: &str, table: &str| End {
        table: table.into(),
        columns: vec![column.into()],
        referenced: vec!["id".into()],
    };
    let mapping = Mapping {
        nodes: nodes
            .iter()
            .map(|(label, table, columns)| NodeSource {
                labels: vec![(*label).into()],
                table: (*table).into(),
                key: vec!["id".into()],
                properties: properties(columns),
            })
            .collect(),
        relationships: edges
            .iter()
            .map(|(rel_type, table, [from, to])| RelationshipSource {
                rel_type: (*rel_type).into(),
                origin: RelationshipOrigin::Table {
                    table: (*table).into(),
                    key: vec!["id".into()],
                },
                from: end("src", from),
                to: end("dst", to),
                properties: properties(&[("id", id), ("owner", Text), ("embedding", Bytes)]),
                enforced: false,
            })
            .collect(),
        ..Mapping::default()
    };
    Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap()
}

/// `(:Entity)` and `[:FACT]` from one to another.
fn facts(entity_id: ValueType, fact_id: ValueType) -> Database {
    open_mapped(
        &[("Entity", "entity", &[("id", entity_id), ("name", Text)])],
        &[("FACT", "fact", ["entity", "entity"])],
        fact_id,
    )
}

fn database(key_type: &str) -> Database {
    let db = facts(Integer, if key_type == "TEXT" { Text } else { Integer });
    db.execute_batch(&format!(
        "CREATE TABLE entity(id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO entity VALUES (1, 'a'), (2, 'b');
         CREATE TABLE fact(id {key_type} PRIMARY KEY, src INTEGER, dst INTEGER, owner TEXT, embedding BLOB);
         INSERT INTO fact VALUES ({}, 1, 2, 'x', vector_from_json('[1, 0, 0]'));",
        id(key_type, 1)
    ))
    .unwrap();
    db.cypher(VECTOR, &[]).unwrap();
    db
}

fn id(key_type: &str, i: i64) -> String {
    if key_type == "TEXT" {
        format!("'f{i}'")
    } else {
        i.to_string()
    }
}

fn show(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Text(s) => s.clone(),
        other => panic!("{other:?}"),
    }
}

/// The rows of the table: key and vector.
fn table(db: &Database) -> Vec<(String, Vec<f64>)> {
    db.query("SELECT id, embedding FROM fact", &[])
        .unwrap()
        .to_values()
        .iter()
        .filter_map(|r| {
            // a row with no vector is not in the index
            match &r[1] {
                Value::Blob(b) => Some((
                    show(&r[0]),
                    b.as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| f64::from(f32::from_le_bytes(*c)))
                        .collect(),
                )),
                _ => None,
            }
        })
        .collect()
}

fn list(q: &[f64]) -> Value {
    Value::List(q.iter().map(|x| Value::Real(*x)).collect())
}

fn nearest(db: &Database, q: &[f64], k: i64) -> Vec<(String, f64)> {
    db.cypher(
        "CALL db.index.vector.queryRelationships('fe', $k, $q) YIELD relationship, score \
         RETURN relationship.id AS id, score",
        &[("k", Value::Integer(k)), ("q", list(q))],
    )
    .unwrap()
    .to_values()
    .iter()
    .map(|r| {
        let Value::Real(s) = r[1] else {
            panic!("{:?}", r[1])
        };
        (show(&r[0]), s)
    })
    .collect()
}

#[test]
fn match_vector_search_and_delete_agree_on_untyped_references() {
    let db = facts(Text, Integer);
    db.execute_batch(
        "CREATE TABLE entity(id TEXT PRIMARY KEY, name TEXT);
         INSERT INTO entity VALUES ('1', 'a'), ('2', 'b');
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src, dst, owner TEXT, embedding BLOB);
         INSERT INTO fact VALUES (1, 1, 2, 'x', vector_from_json('[1, 0, 0]'));",
    )
    .unwrap();
    db.cypher(VECTOR, &[]).unwrap();
    let q = "MATCH (a:Entity)-[r:FACT]->(b:Entity) RETURN r.id";
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values(),
        vec![vec![Value::Integer(1)]]
    );
    assert_eq!(nearest(&db, &[1., 0., 0.], 1), vec![("1".to_string(), 1.)]);
    db.cypher(
        "MATCH (a:Entity {name:'a'}), (b:Entity {name:'b'}) MERGE (a)-[:FACT]->(b)",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT id FROM fact", &[]).unwrap().to_values(),
        vec![vec![Value::Integer(1)]]
    );
    let err = db
        .cypher("MATCH (a:Entity {name:'a'}) DELETE a", &[])
        .unwrap_err();
    assert!(err.to_string().contains("still has relationships"), "{err}");
    db.cypher("MATCH (a:Entity {name:'a'}) DETACH DELETE a", &[])
        .unwrap();
    assert!(table(&db).is_empty());
}

/// The cosine score of a node index: `(1 + cos) / 2`.
fn cosine(a: &[f64], b: &[f64]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
    (1.0 + dot / (norm(a) * norm(b))) / 2.0
}

/// The index returns the rows of the table nearest to each query, with the score of the formula.
fn in_step(db: &Database, what: &str) {
    let rows = table(db);
    for q in [[1.0, 0.0, 0.0], [0.1, 0.9, 0.4], [0.3, 0.2, 0.9]] {
        let mut want: Vec<(String, f64)> = rows
            .iter()
            .map(|(k, v)| (k.clone(), cosine(v, &q)))
            .collect();
        want.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        let got = nearest(db, &q, 50);
        assert_eq!(
            got.iter().map(|g| &g.0).collect::<Vec<_>>(),
            want.iter().map(|w| &w.0).collect::<Vec<_>>(),
            "{what}: rows for {q:?}"
        );
        for (g, w) in got.iter().zip(&want) {
            assert!((g.1 - w.1).abs() < 1e-6, "{what}: score {g:?} {w:?}");
        }
    }
}

fn writes(key_type: &str) {
    let db = database(key_type);
    in_step(&db, "the row that was there before the index");
    let k = |i| id(key_type, i);
    // SQL
    db.execute(
        &format!(
            "INSERT INTO fact VALUES ({}, 1, 2, 'x', vector_from_json('[0, 1, 0]'))",
            k(2)
        ),
        &[],
    )
    .unwrap();
    in_step(&db, "SQL insert");
    db.execute(
        &format!(
            "UPDATE fact SET embedding = vector_from_json('[0, 0, 1]') WHERE id = {}",
            k(2)
        ),
        &[],
    )
    .unwrap();
    in_step(&db, "SQL update");
    db.execute(
        &format!(
            "INSERT OR REPLACE INTO fact VALUES ({}, 2, 1, 'y', vector_from_json('[0.5, 0.5, 0]'))",
            k(2)
        ),
        &[],
    )
    .unwrap();
    in_step(&db, "SQL replace");
    db.execute(&format!("DELETE FROM fact WHERE id = {}", k(1)), &[])
        .unwrap();
    in_step(&db, "SQL delete");
    // Cypher
    let (a, b) = (
        if key_type == "TEXT" { "'f3'" } else { "3" },
        if key_type == "TEXT" { "f3" } else { "3" },
    );
    db.cypher(
        &format!(
            "MATCH (a:Entity {{id: 1}}), (b:Entity {{id: 2}}) \
             CREATE (a)-[:FACT {{id: {a}, owner: 'z', embedding: [0.2, 0.9, 0.1]}}]->(b)"
        ),
        &[],
    )
    .unwrap();
    in_step(&db, &format!("Cypher create {b}"));
    db.cypher(
        &format!("MATCH ()-[r:FACT {{id: {a}}}]->() SET r.embedding = [1.0, 1.0, 1.0]"),
        &[],
    )
    .unwrap();
    in_step(&db, "Cypher set");
    db.cypher("MATCH ()-[r:FACT {owner: 'z'}]->() REMOVE r.embedding", &[])
        .unwrap();
    in_step(&db, "Cypher remove");
    db.cypher("MATCH ()-[r:FACT {owner: 'y'}]->() DELETE r", &[])
        .unwrap();
    in_step(&db, "Cypher delete");
}

#[test]
fn every_write_keeps_a_relationship_index_right_for_an_integer_key() {
    writes("INTEGER");
}

#[test]
fn every_write_keeps_a_relationship_index_right_for_a_text_key() {
    writes("TEXT");
}

#[test]
fn the_search_clause_ranks_the_relationships_that_pass_its_filter() {
    let db = database("INTEGER");
    db.execute_batch(
        "INSERT INTO fact VALUES (2, 1, 2, 'y', vector_from_json('[0.9, 0.1, 0]')), (3, 2, 1, 'x', vector_from_json('[0.8, 0.2, 0]'))",
    )
    .unwrap();
    let rows = db
        .cypher(
            "MATCH ()-[r:FACT]-() SEARCH r IN (VECTOR INDEX fe FOR $q WHERE r.owner = 'x' LIMIT 2) \
             SCORE AS s RETURN r.id AS id, s ORDER BY s DESC",
            &[("q", list(&[1.0, 0.0, 0.0]))],
        )
        .unwrap()
        .to_values();
    let ids: Vec<String> = rows.iter().map(|r| show(&r[0])).collect();
    assert_eq!(ids, ["1", "3"]);
    let want = nearest(&db, &[1.0, 0.0, 0.0], 3);
    let Value::Real(s) = rows[0][1] else { panic!() };
    assert_eq!(s, want.iter().find(|w| w.0 == "1").unwrap().1);
}

#[test]
fn a_relationship_yields_its_type_and_properties() {
    let db = database("INTEGER");
    let rows = db
        .cypher(
            "CALL db.index.vector.queryRelationships('fe', 1, [1, 0, 0]) YIELD relationship AS r \
             RETURN type(r) AS t, r.owner AS o",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        rows,
        [[Value::Text("FACT".into()), Value::Text("x".into())]]
    );
}

#[test]
fn drop_index_removes_the_index_and_the_triggers() {
    for key_type in ["INTEGER", "TEXT"] {
        let db = database(key_type);
        db.cypher("DROP INDEX fe", &[]).unwrap();
        let left = db
            .query(
                "SELECT name FROM sqlite_schema WHERE name LIKE 'humemdb_vector_%' OR name LIKE 'humemdb_key_%'",
                &[],
            )
            .unwrap()
            .to_values();
        assert!(left.is_empty(), "{left:?}");
        let e = db
            .cypher(
                "CALL db.index.vector.queryRelationships('fe', 1, [1, 0, 0]) YIELD relationship RETURN relationship",
                &[],
            )
            .unwrap_err()
            .to_string();
        assert!(e.contains("No such index"), "{e}");
        // the table is writable again with no trigger left behind
        db.execute("DELETE FROM fact", &[]).unwrap();
    }
}

fn refusal(db: &Database, statement: &str) -> String {
    db.cypher(statement, &[]).unwrap_err().to_string()
}

#[test]
fn the_cases_the_mapping_cannot_serve_are_refused_with_the_fix() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, embedding BLOB);
         CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE LINKS(a INTEGER REFERENCES person(id), b INTEGER REFERENCES person(id),
             embedding BLOB, PRIMARY KEY (a, b));
         INSERT INTO person VALUES (1, 'a', vector_from_json('[1, 0]'));",
    )
    .unwrap();
    let make =
        |t: &str| format!("CREATE VECTOR INDEX v IF NOT EXISTS FOR ()-[r:{t}]-() ON r.embedding");
    let e = refusal(&db, &make("NOPE"));
    assert!(
        e.contains("no table of the mapping carries this relationship type"),
        "{e}"
    );
    let e = refusal(&db, &make("LINKS"));
    assert!(e.contains("key is one column"), "{e}");
    let e = refusal(
        &db,
        "CREATE FULLTEXT INDEX f IF NOT EXISTS FOR ()-[r:LINKS]-() ON EACH [r.embedding]",
    );
    assert!(
        e.contains("full-text index on a relationship type is not built"),
        "{e}"
    );
    // a node index is not searched as relationships, and the other way round
    db.cypher(
        "CREATE VECTOR INDEX nv IF NOT EXISTS FOR (p:person) ON p.embedding",
        &[],
    )
    .unwrap();
    let e = refusal(
        &db,
        "CALL db.index.vector.queryRelationships('nv', 1, [1, 0]) YIELD relationship RETURN relationship",
    );
    assert!(e.contains("No such index"), "{e}");
    let e = refusal(
        &db,
        "MATCH ()-[r:LINKS]-() SEARCH r IN (VECTOR INDEX nv FOR [1, 0] LIMIT 1) RETURN r",
    );
    assert!(e.contains("No such index"), "{e}");
}

#[test]
fn a_foreign_key_relationship_is_refused() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE city(id INTEGER PRIMARY KEY);
         CREATE TABLE person(id INTEGER PRIMARY KEY, city_id INTEGER REFERENCES city(id), embedding BLOB);
         INSERT INTO city VALUES (1); INSERT INTO person VALUES (1, 1, NULL);",
    )
    .unwrap();
    let rows = db
        .cypher(
            "MATCH (:person)-[r]->(:city) RETURN type(r) AS t LIMIT 1",
            &[],
        )
        .unwrap()
        .to_values();
    let Value::Text(t) = &rows[0][0] else {
        panic!("{rows:?}")
    };
    let e = refusal(
        &db,
        &format!("CREATE VECTOR INDEX v IF NOT EXISTS FOR ()-[r:{t}]-() ON r.embedding"),
    );
    assert!(e.contains("foreign key of a node table"), "{e}");
}

#[test]
fn a_search_variable_that_is_bound_already_is_refused() {
    let db = database("INTEGER");
    let e = refusal(
        &db,
        "MATCH ()-[r:FACT]->() MATCH ()-[r:FACT]-() SEARCH r IN (VECTOR INDEX fe FOR [1, 0, 0] LIMIT 1) RETURN r.id",
    );
    assert!(e.contains("already declared"), "{e}");
}

#[test]
fn an_edge_table_that_two_types_share_is_refused() {
    let db = open_mapped(
        &[("Entity", "entity", &[("id", Integer)])],
        &[
            ("FIRST", "fact", ["entity", "entity"]),
            ("FACT", "fact", ["entity", "entity"]),
        ],
        Integer,
    );
    db.execute_batch(
        "CREATE TABLE entity(id INTEGER PRIMARY KEY);
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER, embedding BLOB);
         INSERT INTO entity VALUES (1);
         INSERT INTO fact VALUES (1, 1, 1, vector_from_json('[1, 0]'));",
    )
    .unwrap();
    let e = refusal(
        &db,
        "CREATE VECTOR INDEX v IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding",
    );
    assert!(e.contains("shares its table"), "{e}");
}

/// Edges that `MATCH` does not bind (a `NULL` end, a dangling end) are no hits of a search, and
/// take none of the `k` places: the endpoint check runs before the nearest `k` are taken.
fn orphans(key_type: &str) {
    let db = database(key_type);
    // the three orphans lie nearer to the query than the valid edges
    db.execute_batch(&format!(
        "INSERT INTO fact VALUES ({}, NULL, 2, 'x', vector_from_json('[0.9, 0.1, 0]')),
                                 ({}, 1, NULL, 'x', vector_from_json('[0.95, 0.05, 0]')),
                                 ({}, 1, 99, 'x', vector_from_json('[0.99, 0.01, 0]')),
                                 ({}, 2, 1, 'x', vector_from_json('[0, 1, 0]')),
                                 ({}, 2, 2, 'y', vector_from_json('[0, 0, 1]'));",
        id(key_type, 2),
        id(key_type, 3),
        id(key_type, 4),
        id(key_type, 5),
        id(key_type, 6)
    ))
    .unwrap();
    let valid = |ids: Vec<(String, f64)>| ids.into_iter().map(|g| g.0).collect::<Vec<_>>();
    let want = [1, 5, 6].map(|i| id(key_type, i).trim_matches('\'').to_owned());
    let q = [1.0, 0.0, 0.0];
    for k in [3, 10] {
        assert_eq!(valid(nearest(&db, &q, k)), want, "queryRelationships k={k}");
    }
    assert_eq!(
        valid(nearest(&db, &q, 2)),
        want[..2],
        "k valid hits, not fewer"
    );
    // orphans exist but none is among the nearest k: the plain search answers
    assert_eq!(
        valid(nearest(&db, &[0.0, 1.0, 0.0], 1)),
        [id(key_type, 5).trim_matches('\'').to_owned()],
        "orphans outside the nearest k"
    );
    for filter in ["", "WHERE r.owner IN ['x', 'y'] "] {
        let rows = db
            .cypher(
                &format!(
                    "MATCH ()-[r:FACT]-() SEARCH r IN (VECTOR INDEX fe FOR $q {filter}LIMIT 3) \
                     RETURN r.id AS id"
                ),
                &[("q", list(&q))],
            )
            .unwrap()
            .to_values();
        let got: Vec<String> = rows.iter().map(|r| show(&r[0])).collect();
        assert_eq!(got, want, "SEARCH r {filter}");
    }
    // a node that goes later takes its edges out of the search at once
    db.execute("DELETE FROM entity WHERE id = 1", &[]).unwrap();
    assert_eq!(
        valid(nearest(&db, &q, 10)),
        want[2..],
        "after a node is deleted"
    );
}

#[test]
fn an_edge_without_both_ends_is_no_hit_for_an_integer_key() {
    orphans("INTEGER");
}

#[test]
fn an_edge_without_both_ends_is_no_hit_for_a_text_key() {
    orphans("TEXT");
}

#[test]
fn a_table_that_is_also_a_node_table_is_refused_for_a_relationship_index() {
    let db = open_mapped(
        &[
            ("Entity", "entity", &[("id", Integer)]),
            ("Note", "fact", &[("id", Integer), ("embedding", Bytes)]),
        ],
        &[("FACT", "fact", ["entity", "entity"])],
        Integer,
    );
    db.execute_batch(
        "CREATE TABLE entity(id INTEGER PRIMARY KEY);
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER, embedding BLOB);
         INSERT INTO entity VALUES (1);
         INSERT INTO fact VALUES (1, 1, 1, vector_from_json('[1, 0]'));",
    )
    .unwrap();
    let e = refusal(
        &db,
        "CREATE VECTOR INDEX v IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding",
    );
    assert!(e.contains("also gives as a node table"), "{e}");
    assert!(e.contains("table of their own"), "{e}");
}

/// A script that ran before the refusal and replays `CREATE VECTOR INDEX IF NOT EXISTS` for a
/// relationship type on a node table: the error also says that the index of that name is a node
/// index, and what to do with it.
#[test]
fn the_overlap_refusal_names_the_existing_node_index() {
    let db = open_mapped(
        &[
            ("Entity", "entity", &[("id", Integer)]),
            ("Note", "fact", &[("id", Integer), ("embedding", Bytes)]),
        ],
        &[("FACT", "fact", ["entity", "entity"])],
        Integer,
    );
    db.execute_batch(
        "CREATE TABLE entity(id INTEGER PRIMARY KEY);
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER, embedding BLOB);
         INSERT INTO entity VALUES (1);
         INSERT INTO fact VALUES (1, 1, 1, vector_from_json('[1, 0]'));",
    )
    .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX v IF NOT EXISTS FOR (n:Note) ON n.embedding",
        &[],
    )
    .unwrap();
    let e = refusal(
        &db,
        "CREATE VECTOR INDEX v IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding",
    );
    assert!(
        e.contains("An index of this name that already exists is a node index"),
        "{e}"
    );
    assert!(
        e.contains("removing this statement") && e.contains("drop it"),
        "{e}"
    );
}

/// The internal names of the plain search must not shadow a table of the mapping: a node table
/// named like the old CTE names still answers.
#[test]
fn a_node_table_named_like_an_internal_name_still_answers() {
    let db = open_mapped(
        &[
            ("Hit", "fast_hits", &[("id", Integer)]),
            ("Ok", "fast_ok", &[("id", Integer)]),
        ],
        &[("FACT", "fact", ["fast_hits", "fast_ok"])],
        Integer,
    );
    db.execute_batch(
        "CREATE TABLE fast_hits(id INTEGER PRIMARY KEY);
         CREATE TABLE fast_ok(id INTEGER PRIMARY KEY);
         INSERT INTO fast_hits VALUES (1), (2);
         INSERT INTO fast_ok VALUES (1), (2);
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER, embedding BLOB);
         INSERT INTO fact VALUES (1, 1, 2, vector_from_json('[1, 0, 0]')), (2, 2, 1, vector_from_json('[0, 1, 0]'));",
    )
    .unwrap();
    db.cypher(VECTOR, &[]).unwrap();
    let got = nearest(&db, &[1.0, 0.0, 0.0], 2);
    assert_eq!(
        got.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(),
        ["1", "2"]
    );
}
