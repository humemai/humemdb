//! A vector is a BLOB of packed 32-bit floats (#482): Cypher writes and reads lists, SQL binds
//! blobs or calls `vec1_from_json`, the index triggers pass a blob to `vec1`.

use humemdb::{Database, Value};

const SCHEMA: &str = "CREATE TABLE doc(id INTEGER PRIMARY KEY, title TEXT, embedding BLOB);";
const INDEX: &str = "CREATE VECTOR INDEX doc_embedding IF NOT EXISTS FOR (d:doc) ON d.embedding \
    OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";
const SEARCH: &str = "CALL db.index.vector.queryNodes('doc_embedding', 3, $v) YIELD node, score \
    RETURN node.id AS id ORDER BY score DESC, id";

fn floats(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_ne_bytes()).collect())
}

fn list(v: &[f64]) -> Value {
    Value::List(v.iter().map(|f| Value::Real(*f)).collect())
}

fn ids(db: &Database, v: &[f64]) -> Vec<Value> {
    let rows = db.cypher(SEARCH, &[("v", list(v))]).unwrap();
    rows.to_values().into_iter().map(|r| r[0].clone()).collect()
}

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(INDEX, &[]).unwrap();
    db
}

#[test]
fn cypher_stores_a_blob_and_reads_the_list_back() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: $v})",
        &[("v", list(&[1.0, 0.0, 0.0]))],
    )
    .unwrap();
    db.cypher(
        "CREATE (:doc {id: 2, title: 'b', embedding: [0.0, 1.0, 0.0]})",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (d:doc {id: 2}) SET d.embedding = $v",
        &[("v", list(&[0.0, 1.0, 0.5]))],
    )
    .unwrap();
    let kinds = db
        .query(
            "SELECT typeof(embedding), length(embedding) FROM doc ORDER BY id",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(kinds[0], vec![Value::from("blob"), Value::from(12)]);
    assert_eq!(kinds[1], vec![Value::from("blob"), Value::from(12)]);
    let back = db
        .cypher("MATCH (d:doc {id: 2}) RETURN d.embedding AS e", &[])
        .unwrap()
        .to_values();
    assert_eq!(back[0][0], list(&[0.0, 1.0, 0.5]));
    assert_eq!(
        ids(&db, &[1.0, 0.0, 0.0]),
        vec![Value::from(1), Value::from(2)]
    );
    let score = db
        .cypher(
            "MATCH (d:doc {id: 1}) RETURN round(vector.similarity.cosine(d.embedding, $v) * 1000) AS s",
            &[("v", list(&[1.0, 0.0, 0.0]))],
        )
        .unwrap()
        .to_values();
    assert_eq!(score[0][0], Value::Real(1000.0));
}

#[test]
fn sql_binds_a_blob_or_calls_vec1_from_json_and_the_trigger_checks_it() {
    let db = db();
    db.execute(
        "INSERT INTO doc VALUES (1, 'a', ?1)",
        &[floats(&[1.0, 0.0, 0.0])],
    )
    .unwrap();
    db.execute_batch("INSERT INTO doc VALUES (2, 'b', vec1_from_json('[0, 1, 0]'))")
        .unwrap();
    assert_eq!(
        ids(&db, &[0.0, 1.0, 0.0]),
        vec![Value::from(2), Value::from(1)]
    );
    // a blob of another length, and one with a value that is not finite
    for bad in [
        floats(&[1.0, 0.0]),
        floats(&[1.0, f32::NAN, 0.0]),
        floats(&[f32::INFINITY, 0.0, 0.0]),
    ] {
        let err = db
            .execute("INSERT INTO doc VALUES (3, 'c', ?1)", &[bad])
            .unwrap_err()
            .to_string();
        // the length is the trigger's, and `vec1` itself refuses a value that is not finite
        assert!(
            err.contains("vec1_from_json") || err.contains("non-finite"),
            "{err}"
        );
    }
    let err = db
        .execute(
            "UPDATE doc SET embedding = ?1 WHERE id = 1",
            &[floats(&[1.0])],
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("12 bytes"), "{err}");
}

#[test]
fn cypher_refuses_a_list_of_the_wrong_length_with_the_fix() {
    let db = db();
    let err = db
        .cypher(
            "CREATE (:doc {id: 1, title: 'a', embedding: $v})",
            &[("v", list(&[1.0, 0.0]))],
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("declares 3"), "{err}");
    assert!(err.contains("pass a list"), "{err}");
}

#[test]
fn json_text_in_a_vector_column_is_refused_with_the_fix() {
    let db = db();
    let err = db
        .execute("INSERT INTO doc VALUES (1, 'a', '[1.0, 0.0, 0.0]')", &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("vec1_from_json"), "{err}");
}

const EDGES: &str = "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
    INSERT INTO person VALUES (1, 'a'), (2, 'b');
    CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER, embedding BLOB);";
const GRAPH: &str = "CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL person) \
    EDGE TABLES (fact SOURCE KEY (src) REFERENCES person (id) \
    DESTINATION KEY (dst) REFERENCES person (id) LABEL FACT)";
const EDGE_INDEX: &str = "CREATE VECTOR INDEX fact_embedding IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding \
    OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";

#[test]
fn a_relationship_property_under_a_vector_index_is_a_blob_and_reads_as_a_list() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(EDGES).unwrap();
    db.execute(GRAPH, &[]).unwrap();
    db.cypher(EDGE_INDEX, &[]).unwrap();
    db.cypher(
        "MATCH (a:person {id: 1}), (b:person {id: 2}) CREATE (a)-[:FACT {id: 1, embedding: $v}]->(b)",
        &[("v", list(&[1.0, 0.0, 0.0]))],
    )
    .unwrap();
    db.cypher(
        "MATCH ()-[r:FACT {id: 1}]->() SET r.embedding = $v",
        &[("v", list(&[0.0, 1.0, 0.5]))],
    )
    .unwrap();
    let kind = db
        .query("SELECT typeof(embedding), length(embedding) FROM fact", &[])
        .unwrap()
        .to_values();
    assert_eq!(kind[0], vec![Value::from("blob"), Value::from(12)]);
    let back = db
        .cypher("MATCH ()-[r:FACT {id: 1}]->() RETURN r.embedding AS e", &[])
        .unwrap()
        .to_values();
    assert_eq!(back[0][0], list(&[0.0, 1.0, 0.5]));
    let err = db
        .cypher(
            "MATCH ()-[r:FACT {id: 1}]->() SET r.embedding = $v",
            &[("v", list(&[1.0, 0.0]))],
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("declares 3"), "{err}");
}

#[test]
fn a_list_equals_the_vector_that_was_written() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1.0, 0.0, 0.0]})",
        &[],
    )
    .unwrap();
    let rows = db
        .cypher(
            "MATCH (d:doc) WHERE d.embedding = [1.0, 0.0, 0.0] RETURN d.id AS id",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(rows, vec![vec![Value::from(1)]]);
}

#[test]
fn an_integer_list_equals_the_vector_written_with_those_numbers() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    let count = |q: &str| db.cypher(q, &[]).unwrap().to_values().len();
    assert_eq!(
        count("MATCH (d:doc) WHERE d.embedding = [1, 0, 0] RETURN d.id"),
        1
    );
    assert_eq!(
        count("MATCH (d:doc) WHERE [1, 0, 0] = d.embedding RETURN d.id"),
        1
    );
    assert_eq!(
        count("MATCH (d:doc) WHERE d.embedding = [1e0, 0, 0.0] RETURN d.id"),
        1
    );
    assert_eq!(
        count("MATCH (d:doc) WHERE d.embedding <> [1, 0, 0] RETURN d.id"),
        0
    );
    assert_eq!(
        count("MATCH (d:doc) WHERE d.embedding = [0, 1, 0] RETURN d.id"),
        0
    );
    assert_eq!(
        count("MATCH (d:doc) WHERE d.embedding = [1, 0] RETURN d.id"),
        0
    );
    assert_eq!(
        count("MATCH (d:doc) WHERE d.embedding = 'x' RETURN d.id"),
        0
    );
}

#[test]
fn an_index_with_no_declared_dimensions_reads_back_what_it_stored() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(
        "CREATE VECTOR INDEX any_dim IF NOT EXISTS FOR (d:doc) ON d.embedding \
         OPTIONS {indexConfig: {`vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: $v})",
        &[("v", list(&[1.0, 2.0, 3.0]))],
    )
    .unwrap();
    let back = db
        .cypher("MATCH (d:doc) RETURN d.embedding AS e", &[])
        .unwrap()
        .to_values();
    assert_eq!(back[0][0], list(&[1.0, 2.0, 3.0]));
}

#[test]
fn a_list_read_under_a_key_of_a_map_is_stored_as_a_blob() {
    let db = db();
    let row = |id: i64, v: &[f64]| {
        Value::Map(
            [
                ("id".to_owned(), Value::from(id)),
                ("embedding".to_owned(), list(v)),
            ]
            .into(),
        )
    };
    let rows = Value::List(vec![row(1, &[1.0, 0.0, 0.0]), row(2, &[0.0, 1.0, 0.0])]);
    db.cypher(
        "UNWIND $rows AS row CREATE (:doc {id: row.id, title: 't', embedding: row.embedding})",
        &[("rows", rows)],
    )
    .unwrap();
    db.cypher(
        "UNWIND $rows AS row MATCH (d:doc {id: row.id}) SET d.embedding = row.embedding",
        &[("rows", Value::List(vec![row(2, &[0.0, 0.5, 0.5])]))],
    )
    .unwrap();
    let kinds = db
        .query("SELECT typeof(embedding) FROM doc ORDER BY id", &[])
        .unwrap()
        .to_values();
    assert_eq!(
        kinds,
        vec![vec![Value::from("blob")], vec![Value::from("blob")]]
    );
    assert_eq!(ids(&db, &[0.0, 0.5, 0.5])[0], Value::from(2));
}

#[test]
fn a_set_on_an_absent_target_does_not_pack_its_value() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1.0, 0.0, 0.0]})",
        &[],
    )
    .unwrap();
    let row = Value::Map([("embedding".to_owned(), list(&[1.0, 2.0]))].into());
    // no node matches: the list of the wrong length is not read, and nothing is written
    db.cypher(
        "OPTIONAL MATCH (d:doc {id: 999}) SET d.embedding = $row.embedding",
        &[("row", row.clone())],
    )
    .unwrap();
    // a node that matches still has its value checked
    let error = db
        .cypher(
            "OPTIONAL MATCH (d:doc {id: 1}) SET d.embedding = $row.embedding",
            &[("row", row)],
        )
        .unwrap_err();
    assert!(error.to_string().contains("2 elements"), "{error}");
    assert_eq!(ids(&db, &[1.0, 0.0, 0.0]), vec![Value::from(1)]);
}

#[test]
fn an_index_over_json_text_vectors_is_refused_with_the_fix() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch("INSERT INTO doc VALUES (1, 'a', '[1,0,0]')")
        .unwrap();
    let error = db.cypher(INDEX, &[]).unwrap_err().to_string();
    assert!(
        error.contains("JSON text") && error.contains("vec1_from_json"),
        "{error}"
    );
    // the fix the message names makes the index possible
    db.execute_batch(
        "UPDATE doc SET embedding = vec1_from_json(embedding) WHERE typeof(embedding) = 'text'",
    )
    .unwrap();
    db.cypher(INDEX, &[]).unwrap();
    assert_eq!(ids(&db, &[1.0, 0.0, 0.0]), vec![Value::from(1)]);
}

#[test]
fn a_merge_upsert_with_a_vector_in_a_map_compiles_and_writes() {
    let db = db();
    let row = Value::Map([("embedding".to_owned(), list(&[1.0, 0.0, 0.0]))].into());
    db.cypher(
        "MERGE (d:doc {id: 1}) SET d += $row",
        &[("row", row.clone())],
    )
    .unwrap();
    db.cypher("MERGE (d:doc {id: 1}) SET d += $row", &[("row", row)])
        .unwrap();
    assert_eq!(ids(&db, &[1.0, 0.0, 0.0]), vec![Value::from(1)]);
}

/// Put the JSON-form maintenance triggers of an index made before #482 in place of the current
/// ones, in `sqlite_schema` and in the record.
fn make_legacy(db: &Database) {
    db.execute_batch(
        "DROP TRIGGER humemdb_vec_doc_embedding_insert;
         DROP TRIGGER humemdb_vec_doc_embedding_delete;
         DROP TRIGGER humemdb_vec_doc_embedding_update;
         CREATE TRIGGER humemdb_vec_doc_embedding_insert AFTER INSERT ON doc BEGIN
           INSERT INTO humemdb_vec_doc_embedding(rowid, vector)
           SELECT new.id, vec1_from_json(new.embedding) WHERE CASE WHEN json_valid(new.embedding) THEN json_type(new.embedding) = 'array' ELSE 0 END; END;
         CREATE TRIGGER humemdb_vec_doc_embedding_delete AFTER DELETE ON doc BEGIN
           DELETE FROM humemdb_vec_doc_embedding WHERE rowid = old.id; END;
         CREATE TRIGGER humemdb_vec_doc_embedding_update AFTER UPDATE OF id, embedding ON doc BEGIN
           DELETE FROM humemdb_vec_doc_embedding WHERE rowid = old.id;
           INSERT INTO humemdb_vec_doc_embedding(rowid, vector)
           SELECT new.id, vec1_from_json(new.embedding) WHERE CASE WHEN json_valid(new.embedding) THEN json_type(new.embedding) = 'array' ELSE 0 END; END;
         UPDATE humemdb_objects SET sql = (SELECT sql FROM sqlite_schema WHERE name = object)
           WHERE type = 'trigger';",
    )
    .unwrap();
}

#[test]
fn an_index_with_json_triggers_is_refused_with_the_fix() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    make_legacy(&db);
    for statement in [
        INDEX,
        "MATCH (d:doc {id: 1}) SET d.embedding = [0, 1, 0]",
        "CREATE (:doc {id: 2, title: 'b', embedding: [0, 1, 0]})",
    ] {
        let error = db.cypher(statement, &[]).unwrap_err().to_string();
        assert!(
            error.contains("DROP INDEX `doc_embedding`") && error.contains("vec1_from_json"),
            "{statement}: {error}"
        );
    }
    // the fix the message names: drop, convert, create again
    db.cypher("DROP INDEX doc_embedding", &[]).unwrap();
    db.cypher(INDEX, &[]).unwrap();
    db.cypher("MATCH (d:doc {id: 1}) SET d.embedding = [0, 1, 0]", &[])
        .unwrap();
    assert_eq!(ids(&db, &[0.0, 1.0, 0.0]), vec![Value::from(1)]);
}

#[test]
fn an_index_over_a_blob_of_the_wrong_length_is_refused_with_the_fix() {
    for schema in [
        SCHEMA,
        "CREATE TABLE doc(id TEXT PRIMARY KEY, title TEXT, embedding BLOB);",
    ] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(schema).unwrap();
        db.execute_batch(
            "INSERT INTO doc VALUES (1, 'ok', vec1_from_json('[1,0,0]')), (2, 'none', NULL), \
             (3, 'short', x'0000803f00000000')",
        )
        .unwrap();
        let error = db.cypher(INDEX, &[]).unwrap_err().to_string();
        assert!(
            error.contains("12 bytes")
                && error.contains("UPDATE \"doc\" SET \"embedding\" = NULL")
                && !error.contains("DELETE"),
            "{error}"
        );
        db.execute_batch("DELETE FROM doc WHERE id = 3").unwrap();
        db.cypher(INDEX, &[]).unwrap();
        assert_eq!(ids(&db, &[1.0, 0.0, 0.0]).len(), 1);
    }
}

#[test]
fn a_vector_equals_a_list_after_a_projection() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    let count = |q: &str| db.cypher(q, &[]).unwrap().to_values();
    for (query, want) in [
        (
            "MATCH (d:doc) WITH d.embedding AS e RETURN e = [1, 0, 0] AS r",
            true,
        ),
        (
            "MATCH (d:doc) WITH d.embedding AS e RETURN [1, 0, 0] = e AS r",
            true,
        ),
        (
            "MATCH (d:doc) WITH d.embedding AS e RETURN e <> [1, 0, 0] AS r",
            false,
        ),
        (
            "MATCH (d:doc) WITH d.embedding AS e RETURN e = [0, 1, 0] AS r",
            false,
        ),
        ("MATCH (d:doc) RETURN d.embedding = [1, 0, 0] AS r", true),
    ] {
        assert_eq!(count(query), vec![vec![Value::Boolean(want)]], "{query}");
    }
}

#[test]
fn an_ordinary_list_keeps_its_precision() {
    let db = db();
    let rows = db
        .cypher("RETURN [16777216] = [16777217] AS r", &[])
        .unwrap()
        .to_values();
    assert_eq!(rows, vec![vec![Value::Boolean(false)]]);
}

#[test]
fn a_projected_vector_equals_a_json_list_property() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB, tags TEXT);
         INSERT INTO doc VALUES (1, vec1_from_json('[1,0,0]'), '[1,0,0]');",
    )
    .unwrap();
    db.cypher(INDEX, &[]).unwrap();
    for query in [
        "MATCH (d:doc) RETURN d.embedding = d.tags AS r",
        "MATCH (d:doc) WITH d.embedding AS e, d RETURN e = d.tags AS r",
    ] {
        let rows = db.cypher(query, &[]).unwrap().to_values();
        assert_eq!(rows, vec![vec![Value::Boolean(true)]], "{query}");
    }
}

#[test]
fn a_current_index_with_json_valid_in_its_name_is_not_legacy() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(
        &INDEX.replace("doc_embedding", "doc_json_valid_embedding"),
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    db.cypher("MATCH (d:doc {id: 1}) SET d.embedding = [0, 1, 0]", &[])
        .unwrap();
}

#[test]
fn a_repeated_if_not_exists_with_other_dimensions_leaves_the_index_alone() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    db.cypher(&INDEX.replace("dimensions`: 3", "dimensions`: 8"), &[])
        .unwrap();
    assert_eq!(ids(&db, &[1.0, 0.0, 0.0]), vec![Value::from(1)]);
}

#[test]
fn a_map_without_the_vector_updates_the_rest_on_a_legacy_index() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    make_legacy(&db);
    db.cypher(
        "MATCH (d:doc {id: 1}) SET d += $p",
        &[(
            "p",
            Value::Map([("title".to_owned(), Value::from("b"))].into()),
        )],
    )
    .unwrap();
    let title = db.query("SELECT title FROM doc", &[]).unwrap().to_values();
    assert_eq!(title, vec![vec![Value::from("b")]]);
    let error = db
        .cypher(
            "MATCH (d:doc {id: 1}) SET d += $p",
            &[(
                "p",
                Value::Map([("embedding".to_owned(), list(&[0.0, 1.0, 0.0]))].into()),
            )],
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("DROP INDEX `doc_embedding`"), "{error}");
}

#[test]
fn an_explicit_assignment_from_a_map_entry_is_refused_on_a_legacy_index() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    make_legacy(&db);
    let patch = Value::Map([("embedding".to_owned(), list(&[0.0, 1.0, 0.0]))].into());
    let error = db
        .cypher(
            "MATCH (d:doc {id: 1}) SET d.embedding = $p.embedding",
            &[("p", patch)],
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("DROP INDEX `doc_embedding`"), "{error}");
}

#[test]
fn a_merge_on_a_legacy_index_refuses_the_vector_only_in_the_branch_that_runs() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    make_legacy(&db);
    let patch = Value::Map([("embedding".to_owned(), list(&[0.0, 1.0, 0.0]))].into());
    // the row exists: ON MATCH SET runs and takes the vector
    let error = db
        .cypher(
            "MERGE (d:doc {id: 1}) ON MATCH SET d += $p",
            &[("p", patch.clone())],
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("DROP INDEX `doc_embedding`"), "{error}");
    // no row: the MERGE creates it and ON MATCH SET does not run
    db.cypher(
        "MERGE (d:doc {id: 2}) ON MATCH SET d += $p",
        &[("p", patch)],
    )
    .unwrap();
    let rows = db
        .cypher(
            "MATCH (d:doc {id: 2}) RETURN d.embedding IS NULL AS missing",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(rows, vec![vec![Value::from(true)]]);
}

#[test]
fn a_refused_merge_item_keeps_the_earlier_work_of_its_transaction() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: [1, 0, 0]})",
        &[],
    )
    .unwrap();
    make_legacy(&db);
    // an earlier item of the MERGE writes `title`, where a trigger ends the transaction
    db.execute_batch(
        "CREATE TRIGGER doc_title_guard BEFORE UPDATE OF title ON doc
         BEGIN SELECT RAISE(ROLLBACK, 'title is locked'); END;",
    )
    .unwrap();
    let patch = Value::Map([("embedding".to_owned(), list(&[0.0, 1.0, 0.0]))].into());
    let outcome = db.transaction(|tx| {
        tx.query("INSERT INTO doc VALUES (7, 'kept', NULL)", &[])?;
        let refused = tx
            .cypher(
                "MERGE (d:doc {id: 1}) ON MATCH SET d.title = 'b', d += $p",
                &[("p", patch.clone())],
            )
            .is_err();
        Ok(refused)
    });
    assert!(matches!(outcome, Ok(true)), "{outcome:?}");
    let kept = db
        .cypher("MATCH (d:doc {id: 7}) RETURN d.title", &[])
        .unwrap()
        .to_values();
    assert_eq!(kept, vec![vec![Value::from("kept")]], "{outcome:?}");
}

#[test]
fn a_range_index_of_the_same_name_does_not_exempt_a_vector_index_from_the_check() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch("INSERT INTO doc VALUES (1, 'short', x'0000803f00000000')")
        .unwrap();
    db.cypher(
        "CREATE INDEX doc_embedding IF NOT EXISTS FOR (d:doc) ON (d.title)",
        &[],
    )
    .unwrap();
    let error = db.cypher(INDEX, &[]).unwrap_err().to_string();
    assert!(error.contains("12 bytes"), "{error}");
}

#[test]
fn the_suggested_fixes_quote_the_names_they_use() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE \"my docs\"(id INTEGER PRIMARY KEY, embedding BLOB);")
        .unwrap();
    db.execute_batch("INSERT INTO \"my docs\" VALUES (1, x'0000803f00000000')")
        .unwrap();
    let index = "CREATE VECTOR INDEX `my idx` IF NOT EXISTS FOR (d:`my docs`) ON d.embedding \
        OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";
    let error = db.cypher(index, &[]).unwrap_err().to_string();
    assert!(
        error.contains("UPDATE \"my docs\" SET \"embedding\" = NULL") && !error.contains("DELETE"),
        "{error}"
    );
    db.execute_batch(
        "UPDATE \"my docs\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = 'blob'",
    )
    .unwrap();
    db.cypher(index, &[]).unwrap();
    db.execute_batch(
        "DROP TRIGGER \"humemdb_vec_my idx_update\";
         CREATE TRIGGER \"humemdb_vec_my idx_update\" AFTER UPDATE OF id, embedding ON \"my docs\" BEGIN
           SELECT 1 WHERE CASE WHEN json_valid(new.embedding) THEN 1 ELSE 0 END; END;
         UPDATE humemdb_objects SET sql = (SELECT sql FROM sqlite_schema WHERE name = object)
           WHERE type = 'trigger';",
    )
    .unwrap();
    let error = db
        .cypher("MATCH (d:`my docs`) SET d.embedding = [1, 0, 0]", &[])
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("DROP INDEX `my idx`")
            && error
                .contains("UPDATE \"my docs\" SET \"embedding\" = vec1_from_json(\"embedding\")"),
        "{error}"
    );
}

// A list parameter that is a whole vector goes to `humemdb_vector_blob` as the blob (#490). The
// same list through a comprehension is not a parameter in the plan, so it is sent as JSON text:
// the two must store the same bytes and refuse the same values with the same text.
const WRITE: &str = "CREATE (:doc {id: 1, embedding: $v})";
const WRITE_AS_TEXT: &str = "CREATE (:doc {id: 1, embedding: coalesce($v, null)})";

fn stored(write: &str, v: &Value) -> Vec<u8> {
    let db = db();
    db.cypher(write, &[("v", v.clone())]).unwrap();
    match &db
        .query("SELECT embedding FROM doc", &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Blob(b) => b.clone(),
        other => panic!("not a blob: {other:?}"),
    }
}

fn refusal(write: &str, v: &Value) -> String {
    let db = db();
    let e = db.cypher(write, &[("v", v.clone())]).unwrap_err();
    format!("{e:?}")
}

#[test]
fn a_list_parameter_stores_the_bytes_that_its_json_text_stores() {
    let reals = list(&[0.1, -1.5, 3.4e38]);
    let ints = Value::List(vec![
        Value::Integer(3),
        Value::Integer(-7),
        Value::Integer(0),
    ]);
    let mixed = Value::List(vec![Value::Real(0.5), Value::Integer(2), Value::Real(-0.0)]);
    for v in [&reals, &ints, &mixed] {
        let blob = stored(WRITE, v);
        assert_eq!(blob, stored(WRITE_AS_TEXT, v), "{v:?}");
        assert_eq!(blob.len(), 12);
    }
    assert_eq!(
        stored(WRITE, &ints),
        match floats(&[3.0, -7.0, 0.0]) {
            Value::Blob(b) => b,
            _ => unreachable!(),
        }
    );
}

#[test]
fn a_list_parameter_that_is_not_a_vector_is_refused_as_its_json_text_is() {
    let bad = [
        list(&[1.0, f64::NAN, 0.0]),
        list(&[1.0, f64::INFINITY, 0.0]),
        list(&[1.0, 1e300, 0.0]),
        list(&[1.0, 0.0]),
        list(&[1.0, 0.0, 0.0, 0.0]),
        list(&[]),
        Value::List(vec![
            Value::Real(1.0),
            Value::Text("a".into()),
            Value::Real(0.0),
        ]),
        Value::List(vec![
            Value::Real(1.0),
            Value::List(vec![Value::Real(0.0)]),
            Value::Real(0.0),
        ]),
        Value::List(vec![Value::Real(1.0), Value::Null, Value::Real(0.0)]),
    ];
    for v in &bad {
        let a = refusal(WRITE, v);
        assert_eq!(a, refusal(WRITE_AS_TEXT, v), "{v:?}");
        assert!(a.len() > 20, "{v:?} was not refused: {a}");
    }
}

fn err(db: &Database, q: &str, v: Value) -> String {
    db.cypher(q, &[("v", v)]).unwrap_err().to_string()
}

#[test]
fn vector_constructor_takes_a_list_or_a_float32_buffer_and_stores_the_blob() {
    let db = db();
    for (id, v) in [
        (1, list(&[1.0, 0.0, 0.0])),
        (2, floats(&[0.0, 1.0, 0.0])),
        (3, list(&[0.0, 0.0, 1.0])),
    ] {
        db.cypher(
            &format!("CREATE (:doc {{id: {id}, title: 't', embedding: vector($v, 3, FLOAT32)}})"),
            &[("v", v)],
        )
        .unwrap();
    }
    // a lower-case coordinate type, a literal list, and a SET
    db.cypher(
        "CREATE (:doc {id: 4, title: 't', embedding: vector([0.5, 0.5, 0.0], 3, float32)})",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (d:doc {id: 3}) SET d.embedding = vector($v, 3, FLOAT32)",
        &[("v", list(&[0.0, 0.5, 1.0]))],
    )
    .unwrap();
    let kinds = db
        .query(
            "SELECT typeof(embedding), length(embedding) FROM doc ORDER BY id",
            &[],
        )
        .unwrap()
        .to_values();
    assert!(
        kinds
            .iter()
            .all(|k| k == &vec![Value::from("blob"), Value::from(12)])
    );
    assert_eq!(
        ids(&db, &[1.0, 0.0, 0.0]),
        vec![Value::from(1), Value::from(4), Value::from(2)]
    );
}

#[test]
fn vector_constructor_refuses_a_wrong_dimension_and_other_coordinates_with_the_fix() {
    let db = db();
    let create = |dim: &str, coord: &str| {
        format!("CREATE (:doc {{id: 1, title: 't', embedding: vector($v, {dim}, {coord})}})")
    };
    // the dimension of the call and of the list differ
    let e = err(&db, &create("3", "FLOAT32"), list(&[1.0, 2.0]));
    assert!(
        e.contains("declares 3") && e.contains("pass a list of 3 numbers"),
        "{e}"
    );
    // the call and the index differ
    let e = err(&db, &create("2", "FLOAT32"), list(&[1.0, 2.0]));
    assert!(e.contains("3"), "{e}");
    // a buffer of the wrong length
    let e = err(&db, &create("3", "FLOAT32"), floats(&[1.0, 2.0]));
    assert!(e.contains("12 bytes"), "{e}");
    for coord in ["FLOAT", "INTEGER", "FLOAT64", "INTEGER8"] {
        let e = err(&db, &create("3", coord), list(&[1.0, 2.0, 3.0]));
        assert!(e.contains("FLOAT32"), "{coord}: {e}");
    }
    // a dimension that is not a literal
    let e = db
        .cypher(
            "CREATE (:doc {id: 1, title: 't', embedding: vector($v, $n, FLOAT32)})",
            &[("v", list(&[1.0, 2.0, 3.0])), ("n", Value::from(3))],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("integer literal"), "{e}");
    let count = db
        .query("SELECT count(*) FROM doc", &[])
        .unwrap()
        .to_values();
    assert_eq!(count[0][0], Value::from(0));
}

#[test]
fn vector_dimension_count_is_the_size_of_the_vector_that_was_read() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 't', embedding: vector($v, 3, FLOAT32)})",
        &[("v", list(&[1.0, 2.0, 3.0]))],
    )
    .unwrap();
    let n = db
        .cypher(
            "MATCH (d:doc {id: 1}) RETURN vector_dimension_count(d.embedding) AS n",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(n[0][0], Value::from(3));
}

#[test]
fn vector_constructor_of_a_null_parameter_is_null() {
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 't', embedding: vector($v, 3, FLOAT32)})",
        &[("v", Value::Null)],
    )
    .unwrap();
    db.cypher(
        "CREATE (:doc {id: 2, title: 't', embedding: vector($v, 3, FLOAT32)})",
        &[("v", list(&[1.0, 2.0, 3.0]))],
    )
    .unwrap();
    db.cypher(
        "MATCH (d:doc {id: 2}) SET d.embedding = vector($v, 3, FLOAT32)",
        &[("v", Value::Null)],
    )
    .unwrap();
    let rows = db
        .query("SELECT count(*) FROM doc WHERE embedding IS NULL", &[])
        .unwrap()
        .to_values();
    assert_eq!(rows[0][0], Value::from(2));
}

#[test]
fn a_vector_column_is_typed_and_still_reads_as_a_list() {
    use humemdb::Type;
    let db = db();
    db.cypher(
        "CREATE (:doc {id: 1, title: 'a', embedding: vector($v, 3, FLOAT32)})",
        &[("v", list(&[0.25, 0.5, 1.0]))],
    )
    .unwrap();
    // a property, a variable that holds it, and a null one: typed, and the values are lists
    let rows = db
        .cypher(
            "MATCH (d:doc) WITH d.embedding AS w, d.id AS id, d.title AS title RETURN w, id, title",
            &[],
        )
        .unwrap();
    let property = db
        .cypher("MATCH (d:doc) RETURN d.embedding AS e, d.title AS t", &[])
        .unwrap();
    assert_eq!(property.types(), [Type::Vector, Type::String]);
    assert_eq!(
        property.to_values()[0],
        vec![list(&[0.25, 0.5, 1.0]), Value::from("a")]
    );
    assert_eq!(rows.types()[0], Type::Vector);
    assert_eq!(rows.to_values()[0][0], list(&[0.25, 0.5, 1.0]));
    db.cypher(
        "CREATE (:doc {id: 2, title: 'b', embedding: vector($v, 3, FLOAT32)})",
        &[("v", Value::Null)],
    )
    .unwrap();
    let nulls = db
        .cypher("MATCH (d:doc {id: 2}) RETURN d.embedding AS e", &[])
        .unwrap();
    assert_eq!(nulls.types(), [Type::Vector]);
    assert_eq!(nulls.to_values()[0][0], Value::Null);
    // a vector inside an expression is not a vector column
    let size = db
        .cypher(
            "MATCH (d:doc {id: 1}) RETURN vector_dimension_count(d.embedding) AS n",
            &[],
        )
        .unwrap();
    assert_ne!(size.types(), [Type::Vector]);
}

#[test]
fn the_strict_recipe_keeps_an_index_and_a_composite_uniqueness_constraint() {
    // docs/cypher.md, "Upgrading from 0.2.0": the STRICT rebuild (#573)
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE note (id INTEGER PRIMARY KEY, text TEXT, category TEXT, embedding TEXT) STRICT;
         INSERT INTO note VALUES (1, 'a', 'x', '[1.0, 0.0, 0.0]'), (2, 'b', 'x', '[0.0, 1.0, 0.0]');",
    )
    .unwrap();
    db.cypher(
        "CREATE INDEX note_embedding_index IF NOT EXISTS FOR (n:note) ON (n.embedding)",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT note_text_category IF NOT EXISTS FOR (n:note) REQUIRE (n.text, n.category) IS UNIQUE",
        &[],
    )
    .unwrap();
    // step 1: the indexes, then the uniqueness constraints, saved before they are dropped
    let indexes = db
        .query(
            "SELECT DISTINCT name, kind FROM humemdb_objects WHERE tbl = 'note' AND kind <> 'UNIQUENESS'",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        indexes,
        vec![vec![
            Value::from("note_embedding_index"),
            Value::from("RANGE")
        ]]
    );
    let constraints = db
        .query(
            "SELECT name, entity, columns FROM humemdb_objects WHERE tbl = 'note' AND kind = 'UNIQUENESS'",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        constraints,
        vec![vec![
            Value::from("note_text_category"),
            Value::from("note"),
            Value::from("[\"text\",\"category\"]"),
        ]]
    );
    db.cypher("DROP INDEX note_embedding_index", &[]).unwrap();
    db.cypher("DROP CONSTRAINT note_text_category", &[])
        .unwrap();
    // step 2: no index of the user's own is left to save
    let own = db
        .query(
            "SELECT sql FROM sqlite_schema WHERE tbl_name = 'note' AND type IN ('index', 'trigger') AND sql IS NOT NULL AND name NOT LIKE 'humemdb%'",
            &[],
        )
        .unwrap()
        .to_values();
    assert!(own.is_empty());
    // step 3: the rebuild, in one transaction
    db.execute_batch(
        "BEGIN;
         CREATE TABLE note_new (id INTEGER PRIMARY KEY, text TEXT, category TEXT, embedding BLOB) STRICT;
         INSERT INTO note_new SELECT id, text, category, CASE WHEN typeof(embedding) = 'text' THEN vec1_from_json(embedding) ELSE embedding END FROM note;
         DROP TABLE note;
         ALTER TABLE note_new RENAME TO note;
         COMMIT;",
    )
    .unwrap();
    // step 4: the index and the constraint again
    db.cypher(
        "CREATE INDEX note_embedding_index IF NOT EXISTS FOR (n:note) ON (n.embedding)",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT note_text_category IF NOT EXISTS FOR (n:note) REQUIRE (n.text, n.category) IS UNIQUE",
        &[],
    )
    .unwrap();
    let strict = db
        .query(
            "SELECT strict FROM pragma_table_list WHERE name = 'note'",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(strict, vec![vec![Value::from(1)]]);
    let objects = db
        .query(
            "SELECT name, kind FROM humemdb_objects WHERE tbl = 'note' ORDER BY name",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        objects,
        vec![
            vec![Value::from("note_embedding_index"), Value::from("RANGE")],
            vec![Value::from("note_text_category"), Value::from("UNIQUENESS")],
        ]
    );
    let in_schema = db
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE type = 'index' AND name IN ('note_embedding_index', 'note_text_category')",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(in_schema, vec![vec![Value::from(2)]]);
    let rows = db
        .query(
            "SELECT id, typeof(embedding), length(embedding) FROM note ORDER BY id",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        rows,
        vec![
            vec![Value::from(1), Value::from("blob"), Value::from(12)],
            vec![Value::from(2), Value::from("blob"), Value::from(12)],
        ]
    );
    // ('a', 'y') is a new pair under the composite constraint, so it is accepted
    db.cypher("CREATE (:note {id: 3, text: 'a', category: 'y'})", &[])
        .unwrap();
    // ('a', 'x') repeats row 1, so the uniqueness check refuses it and nothing is written
    let dup = db
        .cypher("CREATE (:note {id: 4, text: 'a', category: 'x'})", &[])
        .unwrap_err()
        .to_string();
    assert!(dup.contains("ConstraintValidationFailed"), "{dup}");
    let count = db
        .query("SELECT count(*) FROM note", &[])
        .unwrap()
        .to_values();
    assert_eq!(count, vec![vec![Value::from(3)]]);
}

/// What the parts of a statement ask of a parameter's maps adds up: a vector and bytes that only
/// a later part writes are taken.
#[test]
fn a_part_after_a_write_takes_a_vector_and_bytes_from_the_rows() {
    let db = db();
    db.execute_batch("CREATE TABLE author(id INTEGER PRIMARY KEY, raw BLOB)")
        .unwrap();
    let row = Value::Map(
        [
            ("id".to_owned(), Value::from(1)),
            ("vec".to_owned(), floats(&[1.0, 0.0, 0.0])),
            ("raw".to_owned(), Value::Blob(vec![0, 1, 2])),
        ]
        .into(),
    );
    db.cypher(
        "UNWIND $rows AS row MERGE (a:author {id: row.id}) WITH a, row \
         CREATE (:doc {id: row.id, title: 't', embedding: row.vec}) WITH row \
         MATCH (b:author {id: row.id}) SET b.raw = row.raw",
        &[("rows", Value::List(vec![row]))],
    )
    .unwrap();
    let stored = db
        .query(
            "SELECT d.embedding, a.raw FROM doc d JOIN author a ON a.id = d.id",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        stored,
        vec![vec![floats(&[1.0, 0.0, 0.0]), Value::Blob(vec![0, 1, 2])]]
    );
}
