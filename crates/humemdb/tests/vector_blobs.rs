//! A vector is a BLOB of packed 32-bit floats (#482): Cypher writes and reads lists, SQL binds
//! blobs or calls `vec1_from_json`, the index triggers pass a blob to `vec1`, and a column that
//! still holds JSON text from an older file is read as before.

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
        assert!(err.contains("vec1_from_json"), "{err}");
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
fn json_text_in_a_column_is_still_read() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, title TEXT, embedding TEXT);
         INSERT INTO doc VALUES (1, 'a', '[1.0, 0.0, 0.0]'), (2, 'b', '[0.0, 1.0, 0.0]');",
    )
    .unwrap();
    db.cypher(INDEX, &[]).unwrap();
    assert_eq!(
        ids(&db, &[1.0, 0.0, 0.0]),
        vec![Value::from(1), Value::from(2)]
    );
    db.execute_batch("INSERT INTO doc VALUES (3, 'c', '[0.9, 0.1, 0.0]')")
        .unwrap();
    assert_eq!(ids(&db, &[0.9, 0.1, 0.0])[0], Value::from(3));
    let back = db
        .cypher("MATCH (d:doc {id: 1}) RETURN d.embedding AS e", &[])
        .unwrap()
        .to_values();
    assert_eq!(back[0][0], list(&[1.0, 0.0, 0.0]));
}
