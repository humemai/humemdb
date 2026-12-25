//! What loading stores: rows that a caller holds in typed columns (#967), and a float32 array or
//! bytes in the rows of `UNWIND`.

use std::collections::BTreeMap;

use humemdb::{
    ColumnType, Database, ImportKind, ImportOptions, OnConflict, Result, RowSource, Value,
};

struct Rows(Vec<(String, ColumnType)>, std::vec::IntoIter<Vec<Value>>);

impl RowSource for Rows {
    fn columns(&self) -> &[(String, ColumnType)] {
        &self.0
    }
    fn next_row(&mut self) -> Result<Option<Vec<Value>>> {
        Ok(self.1.next())
    }
}

fn load(db: &Database, kind: ImportKind, columns: &[(&str, ColumnType)], rows: Vec<Vec<Value>>) {
    let options = ImportOptions {
        kind,
        format: None,
        on_conflict: OnConflict::Fail,
    };
    let columns = columns.iter().map(|(n, t)| ((*n).to_owned(), *t)).collect();
    let tx = db.begin().unwrap();
    tx.import_rows(&mut Rows(columns, rows.into_iter()), &options)
        .unwrap();
    tx.commit().unwrap();
}

fn table(name: &str) -> ImportKind {
    ImportKind::Table {
        name: name.into(),
        key: None,
    }
}

fn q(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql, &[]).unwrap().to_values()
}

fn floats(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_ne_bytes()).collect())
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

#[test]
fn a_float32_is_written_as_text_with_its_own_shortest_digits() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t(s TEXT)").unwrap();
    let wide = |f: f32| vec![Value::Real(f64::from(f))];
    load(
        &db,
        table("t"),
        &[("s", ColumnType::Float32)],
        vec![wide(0.1), wide(f32::NAN)],
    );
    assert_eq!(
        q(&db, "SELECT s FROM t"),
        vec![vec![text("0.1")], vec![Value::Null]]
    );
    load(
        &db,
        ImportKind::Documents { name: "d".into() },
        &[("x", ColumnType::Float32), ("v", ColumnType::Vector)],
        vec![vec![Value::Real(f64::from(0.1f32)), floats(&[0.2])]],
    );
    assert_eq!(
        q(&db, "SELECT doc FROM d"),
        vec![vec![text("{\"v\":[0.2],\"x\":0.1}")]]
    );
}

#[test]
fn bytes_go_into_a_column_that_a_graph_reads_as_bytes() {
    let db = Database::open_in_memory().unwrap();
    for (i, declared) in ["BYTEA", "BINARY(16)", "VARBINARY"].iter().enumerate() {
        let name = format!("t{i}");
        db.execute_batch(&format!("CREATE TABLE {name}(v {declared})"))
            .unwrap();
        load(
            &db,
            table(&name),
            &[("v", ColumnType::Bytes)],
            vec![vec![Value::Blob(vec![1, 2])]],
        );
        assert_eq!(
            q(&db, &format!("SELECT v FROM {name}")),
            vec![vec![Value::Blob(vec![1, 2])]]
        );
    }
}

fn rows(entries: &[(&str, Value)]) -> Value {
    let map: BTreeMap<String, Value> = entries
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    Value::List(vec![Value::Map(map)])
}

#[test]
fn vector_of_a_float32_array_in_a_row_is_written() {
    for indexed in [false, true] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, e BLOB)")
            .unwrap();
        if indexed {
            db.execute(
                "CREATE VECTOR INDEX note_e ON note(e) WITH (dimensions = 2)",
                &[],
            )
            .unwrap();
        }
        let run = |query: &str, v: Value| {
            db.cypher(
                query,
                &[("rows", rows(&[("id", Value::Integer(1)), ("v", v)]))],
            )
        };
        run(
            "UNWIND $rows AS r CREATE (:note {id: r.id, e: vector(r.v, 2, FLOAT32)})",
            floats(&[1.0, 0.0]),
        )
        .unwrap();
        let set = "UNWIND $rows AS r MATCH (n:note {id: r.id}) SET n.e = vector(r.v, 2, FLOAT32)";
        run(set, floats(&[0.0, 1.0])).unwrap();
        assert_eq!(
            q(&db, "SELECT e FROM note"),
            vec![vec![floats(&[0.0, 1.0])]]
        );
        // a list is taken too, and a wrong length is refused
        run(set, Value::List(vec![Value::Real(2.0), Value::Real(3.0)])).unwrap();
        assert!(run(set, floats(&[1.0, 2.0, 3.0])).is_err());
        assert_eq!(
            q(&db, "SELECT e FROM note"),
            vec![vec![floats(&[2.0, 3.0])]]
        );
    }
}

#[test]
fn vector_of_a_nested_key_does_not_take_bytes() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, e BLOB)")
        .unwrap();
    let nested = Value::Map([("v".to_owned(), Value::Blob(b"ab".to_vec()))].into());
    let e = db
        .cypher(
            "UNWIND $rows AS r CREATE (:note {id: r.id, e: vector(r.a.v, 2, FLOAT32)})",
            &[("rows", rows(&[("id", Value::Integer(1)), ("a", nested)]))],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("as a parameter of their own"), "{e}");
}

#[test]
fn vector_of_a_row_that_is_not_of_a_parameter_itself_does_not_take_bytes() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, e BLOB)")
        .unwrap();
    let batch = rows(&[("id", Value::Integer(1)), ("v", floats(&[1.0, 2.0]))]);
    for query in [
        "UNWIND $b[0] AS r CREATE (:note {e: vector(r.v, 8, FLOAT32)})",
        "WITH $b[0][0] AS r CREATE (:note {e: vector(r.v, 8, FLOAT32)})",
    ] {
        let e = db
            .cypher(query, &[("b", Value::List(vec![batch.clone()]))])
            .unwrap_err()
            .to_string();
        assert!(e.contains("as a parameter of their own"), "{query}: {e}");
    }
    assert_eq!(
        q(&db, "SELECT count(*) FROM note"),
        vec![vec![Value::Integer(0)]]
    );
}

#[test]
fn a_merge_that_compares_bytes_of_a_row_says_what_works() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(hash BLOB PRIMARY KEY)")
        .unwrap();
    for h in [text("ab"), Value::Blob(b"ab".to_vec())] {
        let e = db
            .cypher(
                "UNWIND $rows AS r MERGE (n:doc {hash: r.h})",
                &[("rows", rows(&[("h", h)]))],
            )
            .unwrap_err()
            .to_string();
        assert!(e.contains("as a parameter of their own"), "{e}");
    }
    db.cypher(
        "MERGE (n:doc {hash: $h})",
        &[("h", Value::Blob(b"ab".to_vec()))],
    )
    .unwrap();
    assert_eq!(
        q(&db, "SELECT count(*) FROM doc"),
        vec![vec![Value::Integer(1)]]
    );
}
