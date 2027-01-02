//! A search index belongs to its table (humemdb#817). `DROP TABLE` through HumemDB drops the index
//! with it, `ALTER TABLE ... RENAME TO` through HumemDB keeps it working under the new name, and a
//! table that was changed in another way (another program, SQLite's twelve steps run outside
//! HumemDB) leaves an index whose triggers are missing or on another table: every use of that
//! index is refused with the statements that make it again, never answered from the old rows.

use humemdb::{Database, Value};

const FULLTEXT: &str = "CREATE FULLTEXT INDEX zf IF NOT EXISTS FOR (n:z) ON EACH [n.b]";
const SEARCH: &str = "CALL db.index.fulltext.queryNodes('zf', $q) YIELD node RETURN node.id AS i";
const VECTOR: &str = "CREATE VECTOR INDEX zv ON z(e) WITH (metric = 'l2')";
const NEAREST: &str =
    "SELECT id FROM z ORDER BY vector_distance(e, vector_from_json(?), 'l2') LIMIT 1";

fn ids(db: &Database, q: &str) -> Result<Vec<i64>, String> {
    let rows = db
        .cypher(SEARCH, &[("q", Value::Text(q.into()))])
        .map_err(|e| e.to_string())?;
    Ok(rows
        .to_values()
        .into_iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{other:?}"),
        })
        .collect())
}

fn nearest(db: &Database, to: &str) -> Result<Vec<i64>, String> {
    let rows = db
        .query(NEAREST, &[Value::Text(to.into())])
        .map_err(|e| e.to_string())?;
    Ok(rows
        .to_values()
        .into_iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{other:?}"),
        })
        .collect())
}

fn make(db: &Database) {
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT, e BLOB);
         INSERT INTO z VALUES (1, 'kiwi', vector_from_json('[1,0]')), (2, 'fig', vector_from_json('[0,1]'));",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    db.execute(VECTOR, &[]).unwrap();
}

fn file(name: &str) -> (Database, std::path::PathBuf, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("humemdb-817-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("i.db");
    (Database::open(&path).unwrap(), path, dir)
}

fn objects(db: &Database) -> Vec<String> {
    db.query(
        "SELECT name FROM sqlite_schema WHERE name LIKE 'humemdb\\_%' ESCAPE '\\' ORDER BY name",
        &[],
    )
    .unwrap()
    .to_values()
    .into_iter()
    .map(|r| format!("{:?}", r[0]))
    .collect()
}

#[test]
fn drop_table_drops_its_indexes_and_the_new_table_has_none() {
    let db = Database::open_in_memory().unwrap();
    make(&db);
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    assert_eq!(nearest(&db, "[1,0]").unwrap(), [1]);
    db.execute("DROP TABLE z", &[]).unwrap();
    // nothing of the index is left: not its search tables, not its triggers, not its record
    assert!(
        objects(&db).iter().all(|o| o.contains("objects")),
        "{:?}",
        objects(&db)
    );
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT, e BLOB);
         INSERT INTO z VALUES (1, 'plum', vector_from_json('[0,1]')), (2, 'new', vector_from_json('[1,0]')), (3, 'far', vector_from_json('[5,5]'));",
    )
    .unwrap();
    // the old index is not there to answer
    assert!(ids(&db, "kiwi").unwrap_err().contains("zf"));
    db.cypher(FULLTEXT, &[]).unwrap();
    db.execute(VECTOR, &[]).unwrap();
    assert_eq!(ids(&db, "plum").unwrap(), [1]);
    assert!(ids(&db, "kiwi").unwrap().is_empty());
    assert_eq!(nearest(&db, "[5,5]").unwrap(), [3]);
}

#[test]
fn drop_table_if_exists_and_a_table_without_an_index_are_as_before() {
    let db = Database::open_in_memory().unwrap();
    db.execute("DROP TABLE IF EXISTS missing_table", &[])
        .unwrap();
    db.execute("CREATE TABLE plain(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    db.execute("DROP TABLE main.plain", &[]).unwrap();
    make(&db);
    db.execute("DROP TABLE IF EXISTS main.z", &[]).unwrap();
    assert!(db.execute("DROP TABLE z", &[]).is_err());
}

#[test]
fn a_drop_inside_a_transaction_is_undone_by_its_rollback() {
    let db = Database::open_in_memory().unwrap();
    make(&db);
    let before = objects(&db);
    let tx = db.begin().unwrap();
    tx.execute("DROP TABLE z", &[]).unwrap();
    tx.rollback().unwrap();
    assert_eq!(objects(&db), before);
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    assert_eq!(nearest(&db, "[1,0]").unwrap(), [1]);
    // and committed, it is gone
    let tx = db.begin().unwrap();
    tx.execute("DROP TABLE z", &[]).unwrap();
    tx.commit().unwrap();
    assert!(objects(&db).iter().all(|o| o.contains("objects")));
}

#[test]
fn rename_table_keeps_the_indexes_working_under_the_new_name() {
    let db = Database::open_in_memory().unwrap();
    make(&db);
    db.execute("ALTER TABLE z RENAME TO y", &[]).unwrap();
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    db.execute(
        "INSERT INTO y VALUES (3, 'plum', vector_from_json('[5,5]'))",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&db, "plum").unwrap(), [3]);
    let rows = db
        .query(
            "SELECT id FROM y ORDER BY vector_distance(e, vector_from_json('[5,5]'), 'l2') LIMIT 1",
            &[],
        )
        .unwrap();
    assert_eq!(rows.to_values(), [[Value::Integer(3)]]);
    // the index of the new name is dropped with the table
    db.execute("DROP TABLE y", &[]).unwrap();
    assert!(objects(&db).iter().all(|o| o.contains("objects")));
}

#[test]
fn the_twelve_steps_of_sqlite_through_humemdb_leave_no_index_that_answers() {
    let db = Database::open_in_memory().unwrap();
    make(&db);
    db.execute_batch(
        "CREATE TABLE z_new(id INTEGER PRIMARY KEY, b TEXT, e BLOB, x INT);
         INSERT INTO z_new SELECT id, b, e, 1 FROM z;
         DROP TABLE z;
         ALTER TABLE z_new RENAME TO z;
         INSERT INTO z(id, b, e) VALUES (3, 'plum', vector_from_json('[5,5]'));",
    )
    .unwrap();
    // the rebuilt table has no index: a search says so, and the statements make it again
    let e = ids(&db, "kiwi").unwrap_err();
    assert!(e.contains("zf"), "{e}");
    db.cypher(FULLTEXT, &[]).unwrap();
    db.execute(VECTOR, &[]).unwrap();
    assert_eq!(ids(&db, "plum").unwrap(), [3]);
    assert_eq!(nearest(&db, "[5,5]").unwrap(), [3]);
}

/// The table is dropped and made again by another program: the file holds an index whose triggers
/// are gone.
fn dropped_outside(db: &Database, path: &std::path::Path) {
    let outside = rusqlite::Connection::open(path).unwrap();
    outside
        .execute_batch(
            "DROP TABLE z;
             CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT, e BLOB);
             INSERT INTO z VALUES (1, 'plum', NULL), (2, 'new', NULL);",
        )
        .unwrap();
    drop(outside);
    let _ = db;
}

#[test]
fn an_index_whose_table_was_made_again_outside_is_refused_never_answered() {
    let (db, path, dir) = file("outside");
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT, e BLOB);
         INSERT INTO z VALUES (1, 'kiwi', NULL), (2, 'fig', NULL);",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    dropped_outside(&db, &path);
    for q in ["kiwi", "plum"] {
        let e = ids(&db, q).unwrap_err();
        assert!(
            e.contains("zf")
                && e.contains("DROP INDEX `zf`")
                && e.contains("CREATE FULLTEXT INDEX"),
            "{e}"
        );
    }
    // IF NOT EXISTS is not a success for it
    let e = db.cypher(FULLTEXT, &[]).unwrap_err().to_string();
    assert!(e.contains("DROP INDEX `zf`"), "{e}");
    // a second connection (another handle on the file) is refused the same way
    let other = Database::open(&path).unwrap();
    assert!(ids(&other, "plum").unwrap_err().contains("DROP INDEX `zf`"));
    // the statements that the message names make it again
    db.cypher("DROP INDEX zf", &[]).unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    assert_eq!(ids(&db, "plum").unwrap(), [1]);
    assert!(ids(&db, "kiwi").unwrap().is_empty());
    assert_eq!(ids(&other, "new").unwrap(), [2]);
    drop((db, other));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_check_holds_inside_a_transaction_and_after_its_rollback() {
    let (db, path, dir) = file("transaction");
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT, e BLOB);
         INSERT INTO z VALUES (1, 'kiwi', NULL), (2, 'fig', NULL);",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    // a trigger taken away inside a transaction, which is then rolled back
    let tx = db.begin().unwrap();
    tx.execute("DROP TRIGGER humemdb_fts_zf_insert", &[])
        .unwrap();
    let e = tx
        .cypher(SEARCH, &[("q", Value::Text("kiwi".into()))])
        .unwrap_err()
        .to_string();
    assert!(e.contains("DROP INDEX `zf`"), "{e}");
    tx.rollback().unwrap();
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    // and committed, the refusal is the file's, for this handle and for another
    let tx = db.begin().unwrap();
    tx.execute("DROP TRIGGER humemdb_fts_zf_insert", &[])
        .unwrap();
    tx.commit().unwrap();
    assert!(ids(&db, "kiwi").unwrap_err().contains("DROP INDEX `zf`"));
    let other = Database::open(&path).unwrap();
    assert!(ids(&other, "kiwi").unwrap_err().contains("DROP INDEX `zf`"));
    drop((db, other));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_rename_outside_leaves_triggers_on_another_table_and_is_refused() {
    let (db, path, dir) = file("rename");
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT, e BLOB);
         INSERT INTO z VALUES (1, 'kiwi', NULL);",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    let outside = rusqlite::Connection::open(&path).unwrap();
    outside.execute_batch("ALTER TABLE z RENAME TO y").unwrap();
    drop(outside);
    // never a panic, and the refusal names the index and the statement that makes it again
    let e = ids(&db, "kiwi").unwrap_err();
    assert!(e.contains("zf") && e.contains("DROP INDEX `zf`"), "{e}");
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_vector_index_of_a_table_rebuilt_outside_is_refused_in_sql_and_in_cypher() {
    let (db, path, dir) = file("vector");
    make(&db);
    assert_eq!(nearest(&db, "[1,0]").unwrap(), [1]);
    // SQLite's twelve steps, run by another program
    let outside = rusqlite::Connection::open(&path).unwrap();
    outside
        .execute_batch(
            "CREATE TABLE z_new(id INTEGER PRIMARY KEY, b TEXT, e BLOB, x INT);
             INSERT INTO z_new SELECT id, b, e, 1 FROM z;
             DROP TABLE z;
             ALTER TABLE z_new RENAME TO z;",
        )
        .unwrap();
    drop(outside);
    let e = nearest(&db, "[1,0]").unwrap_err();
    assert!(
        e.contains("DROP INDEX `zv`") && e.contains("CREATE VECTOR INDEX zv ON z(e)"),
        "{e}"
    );
    let e = db
        .cypher(
            "MATCH (n:z) SEARCH n IN (VECTOR INDEX zv FOR [1.0, 0.0] LIMIT 1) SCORE AS s RETURN n.id AS i",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("DROP INDEX `zv`"), "{e}");
    // writing the vector column in Cypher is refused too, since the index would not see it
    let e = db
        .cypher("MATCH (n:z {id: 1}) SET n.e = [0.0, 1.0]", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("DROP INDEX `zv`"), "{e}");
    // IF NOT EXISTS is no success; the plain statement says the name is taken
    let e = db
        .execute(
            "CREATE VECTOR INDEX IF NOT EXISTS zv ON z(e) WITH (metric = 'l2')",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("DROP INDEX `zv`"), "{e}");
    assert!(db.execute(VECTOR, &[]).is_err());
    // the statements that the message names make it again, and the rows are the table's
    db.cypher("DROP INDEX zv", &[]).unwrap();
    db.execute(VECTOR, &[]).unwrap();
    assert_eq!(nearest(&db, "[0,1]").unwrap(), [2]);
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_search_after_a_rename_outside_never_panics() {
    let (db, path, dir) = file("panic");
    // (the other program has only SQLite)
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT, e BLOB);
         INSERT INTO z VALUES (1, 'kiwi', NULL), (2, 'fig', NULL);",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    let outside = rusqlite::Connection::open(&path).unwrap();
    outside.execute_batch("ALTER TABLE z RENAME TO y").unwrap();
    drop(outside);
    assert!(ids(&db, "kiwi").is_err());
    // the database still works
    assert_eq!(
        db.query("SELECT count(*) FROM y", &[]).unwrap().to_values(),
        [[Value::Integer(2)]]
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// A rename of the table or column of a full-text index `a-b` leaves a vector index of another table alone,
/// whose name is how `humemdb-vector` would write the first.
#[test]
fn a_rename_leaves_the_vector_index_of_another_table_alone() {
    let (db, _, dir) = file("same-name");
    db.execute_batch(
        "CREATE TABLE w(id INTEGER PRIMARY KEY, e TEXT); CREATE TABLE z(id INTEGER PRIMARY KEY, e BLOB); \
         INSERT INTO z VALUES (1, vector_from_json('[1, 0]'))",
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX `a-b` IF NOT EXISTS FOR (n:w) ON EACH [n.e]",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE VECTOR INDEX a_2db ON z(e) WITH (metric = 'l2')",
        &[],
    )
    .unwrap();
    db.execute("ALTER TABLE w RENAME COLUMN e TO body", &[])
        .unwrap();
    db.execute("ALTER TABLE w RENAME TO w2", &[]).unwrap();
    db.execute("INSERT INTO z VALUES (2, vector_from_json('[0, 1]'))", &[])
        .unwrap();
    assert_eq!(nearest(&db, "[0, 1]"), Ok(vec![2]));
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// An index that lost its `_meta` table is refused, and `DROP INDEX` removes what is left of it, so
/// that it can be made again.
#[test]
fn an_index_without_its_meta_table_can_be_dropped_and_made_again() {
    let (db, path, dir) = file("no-meta");
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, e BLOB); \
         INSERT INTO z VALUES (1, vector_from_json('[1, 0]'))",
    )
    .unwrap();
    db.execute(VECTOR, &[]).unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE humemdb_vector_zv_meta")
        .unwrap();
    let e = nearest(&db, "[1, 0]").unwrap_err();
    assert!(e.contains("DROP INDEX"), "{e}");
    // a table that a person made under the name of another one stays, with the columns of the index's too
    db.execute_batch(
        "DROP TABLE humemdb_vector_zv_first; CREATE TABLE humemdb_vector_zv_first(id, v); \
         INSERT INTO humemdb_vector_zv_first VALUES (7, 'mine')",
    )
    .unwrap();
    db.cypher("DROP INDEX zv", &[]).unwrap();
    let e = db.execute(VECTOR, &[]).unwrap_err().to_string();
    assert!(e.contains("humemdb_vector_zv_first already exists"), "{e}");
    assert_eq!(
        db.query("SELECT v FROM humemdb_vector_zv_first", &[])
            .unwrap()
            .to_values(),
        [[Value::Text("mine".into())]]
    );
    db.execute("DROP TABLE humemdb_vector_zv_first", &[])
        .unwrap();
    db.execute(VECTOR, &[]).unwrap();
    assert_eq!(nearest(&db, "[1, 0]"), Ok(vec![1]));
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// A record that names no column is a broken index, not a panic.
#[test]
fn a_record_without_a_column_refuses_the_index() {
    let (db, path, dir) = file("no-column");
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, e BLOB); \
         INSERT INTO z VALUES (1, vector_from_json('[1, 0]'))",
    )
    .unwrap();
    db.execute(VECTOR, &[]).unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "UPDATE humemdb_objects SET columns = '[]' WHERE name = 'zv'; CREATE TABLE bump(a)",
        )
        .unwrap();
    let e = db
        .cypher(
            "CALL db.index.vector.queryNodes('zv', 1, [1.0, 0.0]) YIELD node RETURN node.id",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("does not name one column"), "{e}");
    assert_eq!(nearest(&db, "[1, 0]"), Ok(vec![1]), "the exact scan");
    db.cypher("DROP INDEX zv", &[]).unwrap();
    db.execute(VECTOR, &[]).unwrap();
    assert_eq!(nearest(&db, "[1, 0]"), Ok(vec![1]));
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// A declared table with a search index is dropped with its record, so the graph still loads
/// (#1380).
#[test]
fn drop_of_a_declared_table_with_an_index_leaves_the_graph_whole() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE z(id INT64, b STRING, PRIMARY KEY (id)); \
         CREATE NODE TABLE city(id INT64, PRIMARY KEY (id))",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    let before = objects(&db);
    let tx = db.begin().unwrap();
    tx.execute("DROP TABLE z", &[]).unwrap();
    tx.rollback().unwrap();
    assert_eq!(objects(&db), before);
    db.execute("DROP TABLE main.z;", &[]).unwrap();
    assert!(
        db.cypher("MATCH (c:city) RETURN c.id", &[])
            .unwrap()
            .to_values()
            .is_empty()
    );
    assert!(
        objects(&db).iter().all(|o| o.contains("objects")),
        "{:?}",
        objects(&db)
    );
    let rows = db
        .query("SELECT name FROM humemdb_objects WHERE tbl = 'z'", &[])
        .unwrap();
    assert!(rows.to_values().is_empty());
}

/// A refusal of the graph schema, here of a node table that a relationship table ends at, leaves
/// the search index as it was.
#[test]
fn a_refused_drop_keeps_the_index() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE z(id INT64, b STRING, PRIMARY KEY (id)); \
         CREATE REL TABLE r(FROM z TO z)",
    )
    .unwrap();
    db.cypher("CREATE (:z {id: 1, b: 'kiwi'})", &[]).unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    let e = db.execute("DROP TABLE z", &[]).unwrap_err().to_string();
    assert!(e.contains("DROP TABLE r"), "{e}");
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
}

/// The full-text table of a table of SQL reads the renamed table, not the old name (#1380).
#[test]
fn rename_of_an_sql_table_moves_the_content_of_its_fulltext_index() {
    let db = Database::open_in_memory().unwrap();
    make(&db);
    let tx = db.begin().unwrap();
    tx.execute("ALTER TABLE z RENAME TO y", &[]).unwrap();
    tx.commit().unwrap();
    // FTS5 reads its content table for this
    let rows = db
        .query("SELECT b FROM humemdb_fts_zf ORDER BY rowid", &[])
        .unwrap();
    assert_eq!(
        rows.to_values(),
        [[Value::Text("kiwi".into())], [Value::Text("fig".into())]]
    );
    db.execute(
        "INSERT INTO humemdb_fts_zf(humemdb_fts_zf, rank) VALUES ('integrity-check', 1)",
        &[],
    )
    .unwrap();
}

/// A broken index, here one that lost a trigger, does not stop the rename of its table or column,
/// and is left as it is.
#[test]
fn a_table_with_a_broken_index_is_still_renamed() {
    let (db, path, dir) = file("broken-rename");
    make(&db);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER humemdb_fts_zf_delete")
        .unwrap();
    db.execute("ALTER TABLE z RENAME COLUMN b TO c", &[])
        .unwrap();
    db.execute("ALTER TABLE z RENAME TO y", &[]).unwrap();
    let e = ids(&db, "kiwi").unwrap_err();
    assert!(e.contains("of the table y does not fit"), "{e}");
    db.cypher("DROP INDEX zf", &[]).unwrap();
    db.execute("DROP TABLE y", &[]).unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// A rename of a column of a table of SQL, the text or the key, is followed by the full-text index
/// (#1380), with the analyzer it was made with.
#[test]
fn rename_of_a_column_is_followed_by_the_fulltext_index() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE `my notes`(id INTEGER PRIMARY KEY, body TEXT); \
         INSERT INTO `my notes` VALUES (1, 'kiwi fruit')",
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX zf IF NOT EXISTS FOR (n:`my notes`) ON EACH [n.body] \
         OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}",
        &[],
    )
    .unwrap();
    let read = |column: &str| {
        db.query(&format!("SELECT {column} FROM humemdb_fts_zf"), &[])
            .unwrap()
            .to_values()
    };
    let search = |key: &str| {
        db.cypher(
            &format!("CALL db.index.fulltext.queryNodes('zf', 'iwi') YIELD node RETURN node.{key}"),
            &[],
        )
        .unwrap()
        .to_values()
    };
    db.execute(
        "ALTER TABLE `my notes` RENAME COLUMN body TO `the text`",
        &[],
    )
    .unwrap();
    assert_eq!(read("`the text`"), [[Value::Text("kiwi fruit".into())]]);
    // a trigram index finds the middle of a word
    assert_eq!(search("id"), [[Value::Integer(1)]]);
    db.execute("ALTER TABLE `my notes` RENAME COLUMN id TO nid", &[])
        .unwrap();
    assert_eq!(read("`the text`"), [[Value::Text("kiwi fruit".into())]]);
    assert_eq!(search("nid"), [[Value::Integer(1)]]);
    db.execute("ALTER TABLE `my notes` RENAME TO memo", &[])
        .unwrap();
    db.execute("INSERT INTO memo VALUES (2, 'kiwi')", &[])
        .unwrap();
    assert_eq!(read("`the text`").len(), 2);
    assert_eq!(search("nid").len(), 2);
}

/// With a key of text the FTS5 table holds a copy of the text, and its column is renamed all the
/// same. A view that reads the FTS5 table does not stop the rename.
#[test]
fn a_column_rename_is_followed_with_a_text_key_and_under_a_view() {
    for key in ["TEXT", "INTEGER"] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE z(id {key} PRIMARY KEY, b TEXT); INSERT INTO z VALUES (1, 'kiwi')"
        ))
        .unwrap();
        db.cypher(FULLTEXT, &[]).unwrap();
        db.execute("CREATE VIEW v AS SELECT rowid FROM humemdb_fts_zf", &[])
            .unwrap();
        db.execute("ALTER TABLE z RENAME COLUMN b TO title", &[])
            .unwrap();
        let rows = db
            .cypher(SEARCH, &[("q", Value::Text("title:kiwi".into()))])
            .unwrap();
        assert_eq!(rows.to_values().len(), 1, "{key}");
        assert_eq!(
            db.query("SELECT count(*) FROM v", &[]).unwrap().to_values(),
            [[Value::Integer(1)]]
        );
    }
}

/// An index with a tokenizer that no command asks for today keeps it when it is made again.
#[test]
fn a_column_rename_keeps_the_tokenizer_of_the_index() {
    let (db, path, dir) = file("old-tokenizer");
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT); INSERT INTO z VALUES (1, 'running')",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    drop(db);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("UPDATE humemdb_objects SET tokenizer = 'unicode61' WHERE name = 'zf'")
        .unwrap();
    let db = Database::open(&path).unwrap();
    db.execute("ALTER TABLE z RENAME COLUMN b TO c", &[])
        .unwrap();
    // without the porter stemmer, `run` is not `running`
    assert!(ids(&db, "run").unwrap().is_empty());
    assert_eq!(ids(&db, "running").unwrap(), [1]);
    let sql = db
        .query(
            "SELECT sql FROM sqlite_schema WHERE name = 'humemdb_fts_zf'",
            &[],
        )
        .unwrap();
    assert!(format!("{:?}", sql.to_values()).contains("tokenize='unicode61'"));
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// A full-text index is not made again while a temp table or view hides its table, which it would
/// be filled and fed from (#1380). What renames no indexed text or key goes through.
#[test]
fn a_column_rename_is_refused_while_a_temp_object_hides_the_table() {
    let hiding = [
        "CREATE TEMP TABLE z(id, b, title); INSERT INTO temp.z VALUES (1, 'fig', 'fig')",
        "CREATE TEMP VIEW z AS SELECT 1 AS x",
    ];
    for (key, temp) in ["INTEGER", "TEXT"]
        .into_iter()
        .flat_map(|key| hiding.map(|temp| (key, temp)))
    {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE z(id {key} PRIMARY KEY, b TEXT, e BLOB); \
             INSERT INTO z VALUES (1, 'kiwi', vector_from_json('[1,0]'))"
        ))
        .unwrap();
        db.cypher(FULLTEXT, &[]).unwrap();
        db.execute(VECTOR, &[]).unwrap();
        db.execute_batch(temp).unwrap();
        let before = objects(&db);
        let e = db
            .execute("ALTER TABLE main.z RENAME COLUMN b TO title", &[])
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("named z hides the table to index"),
            "{key} {temp}: {e}"
        );
        assert_eq!(objects(&db), before);
        // the vector index follows its column, and both follow the table
        db.execute("ALTER TABLE main.z RENAME COLUMN e TO v", &[])
            .unwrap();
        db.execute("ALTER TABLE main.z RENAME TO y", &[]).unwrap();
        db.execute(
            if temp.contains("VIEW") {
                "DROP VIEW temp.z"
            } else {
                "DROP TABLE temp.z"
            },
            &[],
        )
        .unwrap();
        db.execute("ALTER TABLE y RENAME COLUMN b TO title", &[])
            .unwrap();
        let rows = db
            .cypher(SEARCH, &[("q", Value::Text("title:kiwi".into()))])
            .unwrap();
        assert_eq!(rows.to_values().len(), 1, "{key} {temp}");
        db.execute(
            "INSERT INTO y VALUES (2, 'plum', vector_from_json('[0,1]'))",
            &[],
        )
        .unwrap();
        let rows = db
            .cypher(SEARCH, &[("q", Value::Text("plum".into()))])
            .unwrap();
        assert_eq!(rows.to_values().len(), 1, "{key} {temp}");
    }
}

/// An index is made again on the table it is recorded for, whatever the label it was made under
/// names now (#1380).
#[test]
fn a_column_rename_keeps_the_index_on_its_table_whatever_its_label_was() {
    let (db, path, dir) = file("old-label");
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, b TEXT); INSERT INTO z VALUES (1, 'kiwi'); \
         CREATE TABLE note(id INTEGER PRIMARY KEY, c TEXT); INSERT INTO note VALUES (7, 'fig')",
    )
    .unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    drop(db);
    // as after a mapping that was given at open, with a label of its own for z
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("UPDATE humemdb_objects SET entity = 'note' WHERE name = 'zf'")
        .unwrap();
    let db = Database::open(&path).unwrap();
    db.execute("ALTER TABLE z RENAME COLUMN b TO c", &[])
        .unwrap();
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    assert!(ids(&db, "fig").unwrap().is_empty());
    let rows = db
        .query("SELECT DISTINCT tbl, entity FROM humemdb_objects", &[])
        .unwrap();
    assert_eq!(
        rows.to_values(),
        [[Value::Text("z".into()), Value::Text("z".into())]]
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// A view that reads a column of the FTS5 table would be left broken by the new column name, and
/// SQLite would then refuse every later rename: the rename is refused, naming the view (#1380).
#[test]
fn a_column_rename_that_would_break_a_view_of_the_fts_table_is_refused() {
    let db = Database::open_in_memory().unwrap();
    make(&db);
    db.execute("CREATE VIEW reads_b AS SELECT b FROM humemdb_fts_zf", &[])
        .unwrap();
    let before = objects(&db);
    let e = db
        .execute("ALTER TABLE z RENAME COLUMN b TO title", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("reads_b"), "{e}");
    assert_eq!(objects(&db), before);
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
    assert_eq!(
        db.query("SELECT count(*) FROM reads_b", &[])
            .unwrap()
            .to_values(),
        [[Value::Integer(2)]]
    );
    db.execute("DROP VIEW reads_b", &[]).unwrap();
    db.execute("ALTER TABLE z RENAME COLUMN b TO title", &[])
        .unwrap();
    assert_eq!(ids(&db, "kiwi").unwrap(), [1]);
}

/// The key that an FTS5 table reads by is its option, not the same text in the name of a column.
#[test]
fn a_column_named_as_the_key_option_does_not_make_the_index_again() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, `content_rowid='tag'` TEXT, tag TEXT)",
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX zf IF NOT EXISTS FOR (n:z) ON EACH [n.`content_rowid='tag'`]",
        &[],
    )
    .unwrap();
    // an index that is made again would be refused here
    db.execute_batch("CREATE TEMP TABLE z(x)").unwrap();
    db.execute("ALTER TABLE main.z RENAME COLUMN tag TO label", &[])
        .unwrap();
}
