//! The functions of APOC that Cypher accepts (#1285), in the two statements of the agent corpus
//! that they are the only thing in the way of, and the other `apoc.` names, which are refused.
//! Their answers are tested against Neo4j's in `humemdb-conformance` (`tests/apoc.rs`).

use humemdb::{Database, Value};
use serde_json::{Value as Json, json};
use std::path::Path;

/// The statement `id` of the agent corpus, as the framework sends it.
fn statement(id: &str) -> String {
    let corpus = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/research/experiments/agent-cypher/corpus/statements.jsonl");
    std::fs::read_to_string(corpus)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Json>(l).unwrap())
        .find(|v| v["id"] == id)
        .unwrap()["statement"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// A database in a file, which a build with `analytics` can copy for DuckDB.
fn file(name: &str) -> Database {
    let dir =
        std::env::temp_dir().join(format!("humemdb-cypher-apoc-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    Database::open(dir.join("a.db")).unwrap()
}

fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

/// The rows of a query as JSON, the same on the SQLite path and, in a build with `analytics`,
/// when DuckDB is asked for: no function of APOC is on the closed list of the router.
fn read(db: &Database, query: &str, params: &[(&str, Value)]) -> Vec<Vec<Json>> {
    let json = |rows: Vec<Vec<Value>>| -> Vec<Vec<Json>> {
        rows.iter()
            .map(|r| r.iter().map(|v| v.to_json()).collect())
            .collect()
    };
    let rows = json(db.cypher(query, params).unwrap().to_values());
    #[cfg(feature = "analytics")]
    {
        let other = db
            .cypher_on(query, params, humemdb::Engine::DuckDb)
            .unwrap();
        assert_eq!(other.engine, humemdb::Engine::Sqlite, "{query}");
        assert_eq!(json(other.rows.to_values()), rows, "{query}");
    }
    rows
}

#[test]
fn a_map_without_its_embedding_in_a_collected_list() {
    let db = file("971");
    db.execute_batch(
        "CREATE TABLE Entity(id TEXT PRIMARY KEY, name TEXT, embedding TEXT, created_at TEXT);
         CREATE TABLE Preference(id TEXT PRIMARY KEY);
         CREATE TABLE Fact(id TEXT PRIMARY KEY);
         CREATE TABLE RELATED_TO(k INTEGER PRIMARY KEY, src TEXT REFERENCES Entity(id),
                                 dst TEXT REFERENCES Entity(id), confidence REAL);
         INSERT INTO Entity VALUES ('e1', 'Alice', '[0.5,1.0]', '2026-01-01T00:00:00+00:00');
         CREATE PROPERTY GRAPH g
             VERTEX TABLES (Entity PROPERTIES (id, name, CAST(embedding AS JSON) AS embedding,
                                               CAST(created_at AS TIMESTAMP WITH TIME ZONE) AS created_at),
                            Preference, Fact)
             EDGE TABLES (RELATED_TO SOURCE KEY (src) REFERENCES Entity (id)
                                     DESTINATION KEY (dst) REFERENCES Entity (id));",
    )
    .unwrap();
    let query = statement("agent-memory.module.971");
    let params = [
        ("since", Value::DateTime("2025-01-01T00:00:00+00:00".into())),
        ("until", Value::DateTime("2027-01-01T00:00:00+00:00".into())),
        ("include_embeddings", Value::Boolean(false)),
        ("limit", Value::Integer(5)),
    ];
    // a date is compared where an index finds the values stored in another form
    let error = db.cypher(&query, &params).unwrap_err().to_string();
    db.execute_batch(&error[error.find("CREATE INDEX").unwrap()..])
        .unwrap();
    let rows = read(&db, &query, &params);
    assert_eq!(
        rows[0][0],
        json!([{"id": "e1", "labels": ["Entity"], "properties":
            {"id": "e1", "name": "Alice", "created_at": {"$datetime": "2026-01-01T00:00:00+00:00"}}}])
    );
}

#[test]
fn set_adds_a_row_of_a_parameter_without_its_empty_values() {
    let db = file("33-2");
    db.execute_batch(
        "CREATE TABLE __Covariate__(id TEXT PRIMARY KEY, subject TEXT, object TEXT);
         CREATE TABLE __Chunk__(id TEXT PRIMARY KEY);
         CREATE TABLE HAS_COVARIATE(k INTEGER PRIMARY KEY, src TEXT REFERENCES __Chunk__(id),
                                    dst TEXT REFERENCES __Covariate__(id), UNIQUE (src, dst));
         INSERT INTO __Chunk__ VALUES ('t1');
         CREATE PROPERTY GRAPH g VERTEX TABLES (__Covariate__, __Chunk__)
             EDGE TABLES (HAS_COVARIATE SOURCE KEY (src) REFERENCES __Chunk__ (id)
                          DESTINATION KEY (dst) REFERENCES __Covariate__ (id));",
    )
    .unwrap();
    let row = map(&[
        ("id", text("c1")),
        ("subject", text("ALICE")),
        ("object", text("")),
        ("text_unit_id", text("t1")),
        ("document_ids", Value::List(vec![text("d1")])),
        ("n_tokens", Value::Integer(3)),
    ]);
    db.cypher(
        &statement("graphrag.module.33-2"),
        &[("rows", Value::List(vec![row]))],
    )
    .unwrap();
    assert_eq!(
        read(
            &db,
            "MATCH (ch:__Chunk__)-[:HAS_COVARIATE]->(c:__Covariate__) RETURN apoc.map.clean(c, [], []) AS c, ch.id AS chunk",
            &[]
        ),
        [[json!({"id": "c1", "subject": "ALICE"}), json!("t1")]]
    );
}

#[test]
fn another_apoc_name_is_refused_with_a_fix() {
    let db = Database::open_in_memory().unwrap();
    for query in [
        "RETURN apoc.text.upperCamelCase('a b') AS x",
        "RETURN apoc.coll.sum([1]) AS x",
    ] {
        let error = db.cypher(query, &[]).unwrap_err().to_string();
        assert!(
            error.contains("write the expression in Cypher or in the host"),
            "{query}: {error}"
        );
    }
}

#[test]
fn a_key_that_is_removed_may_hold_bytes() {
    let db = file("bytes");
    db.execute_batch(
        "CREATE TABLE memo (id INTEGER PRIMARY KEY, name TEXT, photo BLOB);
         INSERT INTO memo VALUES (1, 'a', x'0102');
         CREATE PROPERTY GRAPH g VERTEX TABLES (memo LABEL Memo);",
    )
    .unwrap();
    for query in [
        "MATCH (m:Memo) RETURN apoc.map.removeKeys(m, ['photo']) AS x",
        "MATCH (m:Memo) RETURN apoc.map.clean(m, ['photo'], []) AS x",
    ] {
        assert_eq!(
            read(&db, query, &[]),
            [[json!({"id": 1, "name": "a"})]],
            "{query}"
        );
    }
    let row = map(&[("name", text("b")), ("embedding", Value::Blob(vec![1]))]);
    db.cypher(
        "MATCH (m:Memo) SET m += apoc.map.removeKeys($row, ['embedding'])",
        &[("row", row)],
    )
    .unwrap();
    assert_eq!(
        read(&db, "MATCH (m:Memo) RETURN m.name AS x", &[]),
        [[json!("b")]]
    );
    // bytes under a key that is left are written as they are
    let row = map(&[("photo", Value::Blob(vec![3])), ("name", text("c"))]);
    db.cypher(
        "MATCH (m:Memo) SET m += apoc.map.removeKeys($row, ['embedding'])",
        &[("row", row)],
    )
    .unwrap();
    assert_eq!(
        read(
            &db,
            "MATCH (m:Memo) WHERE m.name = 'c' RETURN size(m.photo) AS x",
            &[]
        )
        .len(),
        1
    );
}
