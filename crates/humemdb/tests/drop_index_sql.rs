//! `DROP INDEX` in SQL drops a vector or a full-text index, as it does in Cypher (#1131).

use humemdb::{Database, Error, Value};

const MAKE: &str =
    "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine', dimensions = 2)";

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, name TEXT, embedding BLOB);
         INSERT INTO doc VALUES (1, 'ada', vector_from_json('[1,2]'));",
    )
    .unwrap();
    db.execute(MAKE, &[]).unwrap();
    db
}

/// The tables, indexes, and triggers in the file, beside those of `doc` and of the catalog.
fn objects(db: &Database) -> Value {
    db.query(
        "SELECT count(*) FROM sqlite_schema WHERE name LIKE '%doc_v%' OR name LIKE '%doc_f%'",
        &[],
    )
    .unwrap()
    .to_values()[0][0]
        .clone()
}

#[test]
fn sql_drops_a_vector_index_that_sql_made() {
    for drop in [
        "DROP INDEX doc_v",
        "drop index if exists DOC_V;",
        "DROP INDEX main.\"doc_v\"",
        "DROP INDEX IF EXISTS 'doc_v'",
        "/* the index */ DROP INDEX [doc_v] -- goes",
        "; DROP INDEX IF EXISTS doc_v;; -- goes\n;",
    ] {
        let db = db();
        assert_ne!(objects(&db), Value::from(0));
        db.execute(drop, &[]).unwrap();
        assert_eq!(objects(&db), Value::from(0), "{drop}");
        // the name is free again, and the rows are there
        db.execute(MAKE, &[]).unwrap();
        db.execute_batch(&format!(
            "INSERT INTO doc VALUES (2, 'bob', vector_from_json('[2,1]')); {drop}"
        ))
        .unwrap();
        assert_eq!(objects(&db), Value::from(0), "{drop}");
    }
}

#[test]
fn sql_drops_a_full_text_index() {
    let db = db();
    db.cypher(
        "CREATE FULLTEXT INDEX doc_f IF NOT EXISTS FOR (d:doc) ON EACH [d.name]",
        &[],
    )
    .unwrap();
    db.execute("DROP INDEX doc_v", &[]).unwrap();
    assert_ne!(objects(&db), Value::from(0));
    db.execute("DROP INDEX doc_f", &[]).unwrap();
    assert_eq!(objects(&db), Value::from(0));
}

#[test]
fn a_rollback_brings_the_index_back() {
    let db = db();
    let before = objects(&db);
    let undone: Result<(), Error> = db.transaction(|tx| {
        tx.execute("DROP INDEX doc_v", &[])?;
        let left = tx.query("SELECT 1 FROM sqlite_schema WHERE name LIKE '%doc_v%'", &[])?;
        assert!(left.to_values().is_empty());
        Err(Error::Misuse("undo".into()))
    });
    undone.unwrap_err();
    assert_eq!(objects(&db), before);
    let found = db
        .query(
            "SELECT id FROM doc ORDER BY vector_distance(embedding, vector_from_json('[1,2]'), 'cosine') LIMIT 1",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(found, vec![vec![Value::from(1)]]);
}

#[test]
fn other_indexes_and_names_stay_with_sqlite() {
    let db = db();
    let before = objects(&db);
    db.execute_batch("CREATE INDEX doc_name ON doc(name); DROP INDEX doc_name;")
        .unwrap();
    // a temp index of the name comes first in SQLite
    db.execute_batch("CREATE TEMP TABLE t(x); CREATE INDEX temp.doc_v ON t(x); DROP INDEX doc_v;")
        .unwrap();
    assert_eq!(objects(&db), before);
    let e = db.execute("DROP INDEX none", &[]).unwrap_err().to_string();
    assert!(e.contains("no such index: none"), "{e}");
    db.execute("DROP INDEX IF EXISTS none", &[]).unwrap();
    db.execute("ATTACH ':memory:' AS other", &[]).unwrap();
    let e = db
        .execute("DROP INDEX other.doc_v", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("no such index: other.doc_v"), "{e}");
    assert_eq!(objects(&db), before);
}

#[test]
fn an_index_of_sqlite_with_the_name_goes_first() {
    let db = db();
    let count = |sql: &str| db.query(sql, &[]).unwrap().to_values().len();
    let plain = "SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = 'doc_v'";
    let search = "SELECT 1 FROM humemdb_objects WHERE name = 'doc_v'";
    db.execute("CREATE INDEX doc_v ON doc(name)", &[]).unwrap();
    db.execute("DROP INDEX doc_v", &[]).unwrap();
    assert_eq!((count(plain), count(search) > 0), (0, true));
    // `main` passes over a temp index, and each statement of a script finds its own
    db.execute_batch("CREATE TEMP TABLE t(x); CREATE INDEX temp.doc_v ON t(x);")
        .unwrap();
    db.execute("DROP INDEX main.doc_v", &[]).unwrap();
    assert_eq!(count(search), 0);
    db.execute(MAKE, &[]).unwrap();
    db.execute_batch("DROP INDEX temp.doc_v; DROP INDEX IF EXISTS doc_v;")
        .unwrap();
    assert_eq!(count(search), 0);
    assert_eq!(
        count("SELECT 1 FROM temp.sqlite_schema WHERE type = 'index'"),
        0
    );
}

#[test]
fn a_parameter_is_refused_before_anything_is_dropped() {
    let db = db();
    let before = objects(&db);
    for drop in [
        db.execute("DROP INDEX doc_v", &[Value::from(1)])
            .map(|_| ()),
        db.query("DROP INDEX doc_v", &[Value::from(1)]).map(|_| ()),
    ] {
        drop.unwrap_err();
    }
    assert_eq!(objects(&db), before);
}

#[test]
fn a_declared_table_of_the_name_stays() {
    let db = db();
    db.execute("CREATE NODE TABLE doc_v(id INT64 PRIMARY KEY)", &[])
        .unwrap();
    db.execute("DROP INDEX doc_v", &[]).unwrap();
    // the index is gone: what is left of the name is the table and its declaration
    assert_eq!(objects(&db), Value::from(1));
    let declared = db
        .query(
            "SELECT count(*) FROM humemdb_objects WHERE kind = 'GRAPH TABLE' AND name = 'doc_v'",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(declared, [[Value::from(1)]]);
}

#[test]
fn a_name_that_fits_two_indexes_drops_none() {
    let db = db();
    db.cypher(
        "CREATE FULLTEXT INDEX Doc_V IF NOT EXISTS FOR (d:doc) ON EACH [d.name]",
        &[],
    )
    .unwrap();
    let before = objects(&db);
    let e = db.execute("DROP INDEX DOC_V", &[]).unwrap_err().to_string();
    assert!(e.contains("Doc_V") && e.contains("doc_v"), "{e}");
    assert_eq!(objects(&db), before);
    db.execute("DROP INDEX Doc_V", &[]).unwrap();
    db.execute("DROP INDEX DOC_V", &[]).unwrap();
    assert_eq!(objects(&db), Value::from(0));
}
