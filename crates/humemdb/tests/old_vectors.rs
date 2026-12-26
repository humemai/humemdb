//! A file of HumemDB 0.6.0, whose vector indexes are tables of SQLite's `vec1` extension, opens
//! with its indexes made again (#1079). `old-vectors/060.db` was made by `old-vectors/make.py` with
//! the released 0.6.0.

use std::path::{Path, PathBuf};

use humemdb::{Database, Options, Value};

/// A copy of the old file in a folder of its own, removed when dropped.
struct Old(PathBuf);

impl Old {
    fn new(name: &str) -> Old {
        let dir = std::env::temp_dir().join(format!("humemdb-old-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let old = Old(dir);
        std::fs::copy(fixture(), old.file()).unwrap();
        old
    }

    fn file(&self) -> PathBuf {
        self.0.join("v.db")
    }
}

impl Drop for Old {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/old-vectors/060.db")
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql, &[]).unwrap().to_values()
}

/// The ids that a search of the index gives, nearest first.
fn nearest(db: &Database, index: &str, k: usize, q: &str) -> Vec<Value> {
    db.cypher(
        &format!(
            "CALL db.index.vector.queryNodes('{index}', {k}, {q}) YIELD node, score \
             RETURN node.id AS id ORDER BY score DESC"
        ),
        &[],
    )
    .unwrap()
    .to_values()
    .into_iter()
    .map(|mut r| r.remove(0))
    .collect()
}

fn ids(ids: &[i64]) -> Vec<Value> {
    ids.iter().map(|i| Value::from(*i)).collect()
}

/// Every index of the file answers and follows its table, and the file is whole.
fn converted(db: &Database) {
    assert_eq!(
        rows(db, "PRAGMA integrity_check"),
        [[Value::Text("ok".into())]]
    );
    assert_eq!(nearest(db, "doc vectors", 3, "[1.0, 0.0]"), ids(&[1, 3, 2]));
    let text = |t: &str| Value::Text(t.into());
    assert_eq!(
        nearest(db, "note_v", 2, "[5.0, 5.0]"),
        [text("b"), text("a")]
    );
    let score = db
        .cypher(
            "CALL db.index.vector.queryNodes('note_v', 1, [1.0, 2.0]) YIELD node, score RETURN score",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(score, [[Value::Real(0.5)]], "still the euclidean index");
    let edge = db
        .cypher(
            "CALL db.index.vector.queryRelationships('fact_v', 1, [0.0, 1.0]) \
             YIELD relationship AS r RETURN r.id AS id",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(edge, [ids(&[2])]);
    // the empty table of the index that cannot be made again
    assert_eq!(
        rows(
            db,
            "SELECT name FROM sqlite_schema WHERE name GLOB 'humemdb_vec_*' ORDER BY name"
        ),
        [[text("humemdb_vec_aged_v")]]
    );
}

#[test]
fn an_old_file_opens_with_its_vector_indexes_made_again() {
    let old = Old::new("open");
    {
        let db = Database::open(old.file()).unwrap();
        converted(&db);
        db.execute_batch(
            "INSERT INTO doc VALUES (5, 'five', vector_from_json('[0.99, 0.01]'));
             DELETE FROM fact WHERE id = 1;
             DELETE FROM doc WHERE id = 1;
             UPDATE note SET embedding = vector_from_json('[9, 9]') WHERE id = 'b';
             INSERT INTO note VALUES ('c', vector_from_json('[5, 5]'));",
        )
        .unwrap();
        db.cypher("CREATE (:doc {id: 6, embedding: [1.0, 0.0]})", &[])
            .unwrap();
        assert_eq!(
            nearest(&db, "doc vectors", 3, "[1.0, 0.0]"),
            ids(&[6, 5, 3])
        );
        assert_eq!(
            nearest(&db, "note_v", 1, "[5.0, 5.0]"),
            [Value::Text("c".into())]
        );
        // the full-text index of the file is as it was
        let text = db
            .cypher(
                "CALL db.index.fulltext.queryNodes('doc_text', 'three') YIELD node RETURN node.id AS id",
                &[],
            )
            .unwrap();
        assert_eq!(text.to_values(), [ids(&[3])]);
    }
    // the second open has nothing to do
    let version = |db: &Database| rows(db, "PRAGMA schema_version");
    let db = Database::open(old.file()).unwrap();
    let before = version(&db);
    drop(db);
    let db = Database::open(old.file()).unwrap();
    assert_eq!(version(&db), before);
    db.cypher("DROP INDEX `doc vectors`", &[]).unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) FROM humemdb_objects WHERE name = 'doc vectors'"
        ),
        [ids(&[0])]
    );
}

#[test]
fn an_index_over_json_text_is_refused_until_it_is_made_again() {
    let old = Old::new("json");
    let db = Database::open(old.file()).unwrap();
    let search =
        "CALL db.index.vector.queryNodes('aged_v', 1, [1.0, 0.0]) YIELD node RETURN node.id AS id";
    let e = db.cypher(search, &[]).unwrap_err().to_string();
    assert!(e.contains("is not converted"), "{e}");
    let statements = e
        .split("run DROP INDEX")
        .nth(1)
        .unwrap_or_else(|| panic!("no statements in {e}"));
    let make = statements.split(", then ").nth(1).unwrap();
    // the table is not held up by the triggers of the old index
    db.execute("INSERT INTO aged VALUES (2, NULL)", &[])
        .unwrap();
    let before = rows(&db, "SELECT count(*) FROM sqlite_schema");
    let db = {
        // the next open does not try again
        drop(db);
        Database::open(old.file()).unwrap()
    };
    assert_eq!(rows(&db, "SELECT count(*) FROM sqlite_schema"), before);
    db.cypher("DROP INDEX aged_v", &[]).unwrap();
    let e = db.execute(make, &[]).unwrap_err().to_string();
    assert!(e.contains("vector_from_json"), "{e}");
    db.execute(
        "UPDATE aged SET embedding = vector_from_json(embedding) WHERE typeof(embedding) = 'text'",
        &[],
    )
    .unwrap();
    db.execute(make, &[]).unwrap();
    assert_eq!(db.cypher(search, &[]).unwrap().to_values(), [ids(&[1])]);
}

#[test]
fn an_integer_key_that_is_not_the_row_id_is_converted_and_so_are_two_names_alike() {
    let old = Old::new("loose");
    let db = Database::open(old.file()).unwrap();
    assert_eq!(nearest(&db, "a-b", 2, "[1.0, 0.0]"), ids(&[20, 10]));
    // `a_2db` is what the new index calls `a-b`: each answers from its own table
    let twin = || rows(&db, "SELECT id FROM twin");
    assert_eq!(nearest(&db, "a_2db", 9, "[1.0, 0.0]").len(), twin().len());
    // and a change of the one's table does not touch the other
    db.execute("DROP PROPERTY GRAPH g", &[]).unwrap();
    db.execute_batch(
        "ALTER TABLE twin RENAME COLUMN embedding TO v; ALTER TABLE twin RENAME TO twin2",
    )
    .unwrap();
    assert_eq!(nearest(&db, "a-b", 2, "[1.0, 0.0]"), ids(&[20, 10]));
    db.cypher("DROP INDEX a_2db", &[]).unwrap();
    db.execute("DELETE FROM loose WHERE id = 20", &[]).unwrap();
    assert_eq!(nearest(&db, "a-b", 2, "[1.0, 0.0]"), ids(&[10]));
}

#[test]
fn a_table_of_vec1_that_a_person_made_is_left_alone() {
    let old = Old::new("mine");
    let db = Database::open(old.file()).unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name = 'mine' AND sql LIKE '%vec1%'"
        ),
        [ids(&[1])]
    );
    let e = db
        .query("SELECT rowid FROM mine", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("no such module: vec1"), "{e}");
    // a table that only looks like one of its own is a node
    db.execute_batch(
        "CREATE VIRTUAL TABLE words USING fts5(body, content='vec1_docs'); \
         CREATE TABLE words_meta(id INTEGER PRIMARY KEY); INSERT INTO words_meta VALUES (1)",
    )
    .unwrap();
    let mine = db.cypher("MATCH (n:words_meta) RETURN n.id", &[]).unwrap();
    assert_eq!(mine.to_values(), [ids(&[1])]);
    // nor are its own tables nodes, which Cypher could write
    assert_eq!(
        rows(&db, "SELECT count(*) > 0 FROM mine_config"),
        [ids(&[1])]
    );
    let none = db
        .cypher("MATCH (n:mine_config) DETACH DELETE n", &[])
        .unwrap();
    assert_eq!(
        none.notices,
        ["the label mine_config is not in the mapping"]
    );
    assert_eq!(
        rows(&db, "SELECT count(*) > 0 FROM mine_config"),
        [ids(&[1])]
    );
}

#[test]
fn a_declared_mapping_that_leaves_the_tables_out_does_not_stop_the_conversion() {
    let old = Old::new("declared");
    drop(Database::open_with(old.file(), Options::with_mapping(Default::default())).unwrap());
    converted(&Database::open(old.file()).unwrap());
}

#[test]
fn an_index_by_another_key_than_the_mapping_has_is_not_made() {
    let old = Old::new("key");
    // what a file looks like whose index was made with a mapping that has another key than the table
    let raw = rusqlite::Connection::open_with_flags_and_vfs(
        old.file(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        c"unix",
    )
    .unwrap();
    raw.execute(
        "UPDATE humemdb_objects SET sql = replace(sql, 'old.\"id\"', 'old.\"slug\"') WHERE name = 'note_v'",
        [],
    )
    .unwrap();
    // a full-text index of the same name keeps its record
    raw.execute(
        "UPDATE humemdb_objects SET name = 'doc vectors' WHERE kind = 'FULLTEXT'",
        [],
    )
    .unwrap();
    drop(raw);
    let db = Database::open(old.file()).unwrap();
    let e = db
        .cypher(
            "CALL db.index.vector.queryNodes('note_v', 1, [1.0, 1.0]) YIELD node RETURN node.id",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("is not converted"), "{e}");
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) > 0 FROM humemdb_objects WHERE name = 'doc vectors' AND kind = 'FULLTEXT'"
        ),
        [ids(&[1])]
    );
}

#[test]
fn a_file_that_cannot_be_written_opens_and_names_what_to_do() {
    let old = Old::new("read-only");
    let mut read_only = std::fs::metadata(old.file()).unwrap().permissions();
    read_only.set_readonly(true);
    std::fs::set_permissions(old.file(), read_only).unwrap();
    let before = std::fs::read(old.file()).unwrap();
    {
        let db = Database::open(old.file()).unwrap();
        assert_eq!(rows(&db, "SELECT count(*) FROM doc"), [ids(&[4])]);
        let e = db
            .cypher(
                "CALL db.index.vector.queryNodes('note_v', 1, [1.0, 1.0]) YIELD node RETURN node.id",
                &[],
            )
            .unwrap_err()
            .to_string();
        assert!(e.contains("open it once where it can be written"), "{e}");
    }
    assert!(std::fs::read(old.file()).unwrap() == before);
}

#[test]
fn two_handles_that_open_an_old_file_at_once_convert_it_once() {
    let old = Old::new("two");
    let each: Vec<_> = (0..2)
        .map(|_| {
            let file = old.file();
            std::thread::spawn(move || Database::open(file).unwrap())
        })
        .collect();
    for db in each.into_iter().map(|t| t.join().unwrap()) {
        converted(&db);
    }
}

/// The process ends in the middle of the conversion: the file is the old one, and the next open
/// converts it.
#[cfg(feature = "failpoints")]
#[test]
fn a_kill_during_the_conversion_leaves_the_old_file() {
    if let Some(file) = std::env::var_os("HUMEMDB_OLD_VECTORS_CHILD") {
        drop(Database::open(file));
        unreachable!("the failpoint ends the process");
    }
    for point in humemdb::failpoints::CONVERSION_POINTS {
        let old = Old::new(point);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_kill_during_the_conversion_leaves_the_old_file",
            ])
            .env("HUMEMDB_OLD_VECTORS_CHILD", old.file())
            .env("HUMEMDB_FAILPOINT", format!("{point}:abort:1"))
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(!status.success(), "{point}: the child was not killed");
        let schema = |file: &Path| -> Vec<String> {
            let c = rusqlite::Connection::open(file).unwrap();
            let mut st = c
                .prepare("SELECT type || name || coalesce(sql, '') FROM sqlite_schema ORDER BY 1")
                .unwrap();
            let found = st.query_map([], |r| r.get(0)).unwrap();
            found.collect::<rusqlite::Result<_>>().unwrap()
        };
        assert_eq!(schema(&old.file()), schema(&fixture()), "{point}");
        converted(&Database::open(old.file()).unwrap());
    }
}

/// An old index whose table was dropped and whose name another virtual table has by now: only a
/// table of `vec1` is removed.
#[test]
fn another_virtual_table_under_the_name_of_an_old_index_is_left_alone() {
    let old = Old::new("replaced");
    let raw = rusqlite::Connection::open(old.file()).unwrap();
    let table: String = raw
        .query_row(
            "SELECT object FROM humemdb_objects WHERE name = 'doc vectors' AND kind = 'VECTOR' \
             AND type = 'table' AND object NOT LIKE 'humemdb\\_key\\_%' ESCAPE '\\'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    raw.execute_batch(&format!(
        "PRAGMA writable_schema = ON; DELETE FROM sqlite_schema WHERE name = '{table}'; \
         PRAGMA writable_schema = RESET; \
         DROP TABLE \"{table}_config\"; DROP TABLE \"{table}_base\"; DROP TABLE \"{table}_idx\"; \
         DROP TABLE \"{table}_model\"; DROP TABLE \"{table}_meta\"; \
         CREATE VIRTUAL TABLE \"{table}\" USING fts5(body); \
         INSERT INTO \"{table}\" VALUES ('mine')"
    ))
    .unwrap();
    drop(raw);
    let db = Database::open(old.file()).unwrap();
    assert_eq!(
        rows(&db, &format!("SELECT body FROM \"{table}\"")),
        [[Value::Text("mine".into())]]
    );
    for own in ["config", "data", "idx"] {
        assert_eq!(
            rows(
                &db,
                &format!("SELECT count(*) FROM sqlite_schema WHERE name = '{table}_{own}'")
            ),
            [ids(&[1])],
            "{own}"
        );
    }
    // the old index is off its table: a write does not reach the other table, and nothing is left to drop
    db.execute("DELETE FROM doc WHERE id = 4", &[]).unwrap();
    db.execute(
        "INSERT INTO doc VALUES (9, 'nine', vector_from_json('[1, 1]'))",
        &[],
    )
    .unwrap();
    db.cypher("DROP INDEX `doc vectors` IF EXISTS", &[])
        .unwrap();
    assert_eq!(
        rows(&db, &format!("SELECT body FROM \"{table}\"")),
        [[Value::Text("mine".into())]]
    );
    db.cypher(
        "CREATE VECTOR INDEX `doc vectors` IF NOT EXISTS FOR (n:doc) ON n.embedding",
        &[],
    )
    .unwrap();
    assert_eq!(nearest(&db, "doc vectors", 1, "[1.0, 1.0]"), ids(&[9]));
}

/// The file, changed before HumemDB opens it.
fn change(old: &Old, sql: &str) {
    let raw = rusqlite::Connection::open_with_flags_and_vfs(
        old.file(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        c"unix",
    )
    .unwrap();
    humemdb_vector::register(&raw, 1_000).unwrap();
    raw.execute_batch(sql).unwrap();
}

fn refused(db: &Database, index: &str) {
    let e = db
        .cypher(
            &format!("CALL db.index.vector.queryNodes('{index}', 1, [1.0, 1.0]) YIELD node RETURN node.id"),
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("is not converted"), "{e}");
}

#[test]
fn an_index_that_has_the_name_of_an_old_one_is_not_taken_for_it() {
    let old = Old::new("taken");
    change(
        &old,
        "CREATE TABLE other(id INTEGER PRIMARY KEY, v BLOB); \
         CREATE TABLE humemdb_vector_note_v_meta(k TEXT PRIMARY KEY, v); \
         INSERT INTO humemdb_vector_note_v_meta VALUES('incarnation', 1)",
    );
    let db = Database::open(old.file()).unwrap();
    refused(&db, "note_v");
    db.cypher("DROP INDEX note_v", &[]).unwrap();
    assert_eq!(
        rows(&db, "SELECT count(*) FROM humemdb_vector_note_v_meta"),
        [ids(&[1])]
    );
}

#[test]
fn a_table_of_a_person_under_the_name_of_a_key_table_is_left_alone() {
    let old = Old::new("keys");
    change(
        &old,
        "DROP TABLE humemdb_key_note_v; \
         CREATE TABLE humemdb_key_note_v(rid INTEGER PRIMARY KEY, key, extra)",
    );
    let db = Database::open(old.file()).unwrap();
    refused(&db, "note_v");
    db.cypher("DROP INDEX note_v", &[]).unwrap();
    assert_eq!(
        rows(&db, "SELECT count(*) FROM humemdb_key_note_v"),
        [ids(&[0])]
    );
}

/// The table of an old index was replaced, and SQLite rewrote a column in its triggers since.
#[test]
fn a_trigger_that_is_not_as_recorded_stays_until_the_index_is_dropped() {
    let old = Old::new("rewritten");
    change(
        &old,
        "PRAGMA writable_schema = ON; DELETE FROM sqlite_schema WHERE name = 'humemdb_vec_doc vectors'; \
         PRAGMA writable_schema = RESET; \
         CREATE TABLE \"humemdb_vec_doc vectors\"(vector); \
         UPDATE humemdb_objects SET sql = replace(sql, 'new.\"embedding\"', 'new.\"before\"') \
         WHERE name = 'doc vectors'",
    );
    let db = Database::open(old.file()).unwrap();
    let triggers = "SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' \
                    AND name GLOB 'humemdb_vec_doc vectors_*'";
    assert_eq!(rows(&db, triggers), [ids(&[2])]);
    db.cypher("DROP INDEX `doc vectors`", &[]).unwrap();
    assert_eq!(rows(&db, triggers), [ids(&[0])]);
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name = 'humemdb_vec_doc vectors'"
        ),
        [ids(&[1])]
    );
}

/// A person's trigger may have the name that one of an old index had.
#[test]
fn a_trigger_of_a_person_under_the_name_of_an_old_one_is_left_alone() {
    let old = Old::new("person");
    let raw = rusqlite::Connection::open(old.file()).unwrap();
    let name: String = raw
        .query_row(
            "SELECT object FROM humemdb_objects WHERE name = 'doc vectors' AND type = 'trigger' LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    drop(raw);
    change(
        &old,
        &format!(
            "PRAGMA writable_schema = ON; DELETE FROM sqlite_schema WHERE name = 'humemdb_vec_doc vectors'; \
             PRAGMA writable_schema = RESET; \
             CREATE TABLE \"humemdb_vec_doc vectors\"(vector); DROP TRIGGER \"{name}\"; \
             CREATE TABLE other(id INTEGER PRIMARY KEY); \
             CREATE TRIGGER \"{name}\" AFTER INSERT ON other BEGIN SELECT 1; END"
        ),
    );
    let db = Database::open(old.file()).unwrap();
    let _ = db.cypher("DROP INDEX `doc vectors`", &[]);
    let kept =
        format!("SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND name = '{name}'");
    assert_eq!(rows(&db, &kept), [ids(&[1])]);
}

/// A trigger may have the name of a table, so it does not keep an index from being made again.
#[test]
fn a_trigger_under_the_name_of_a_key_table_does_not_stop_the_conversion() {
    let old = Old::new("named");
    change(
        &old,
        "CREATE TABLE other(id INTEGER PRIMARY KEY); \
         CREATE TRIGGER humemdb_key_note_v AFTER INSERT ON other BEGIN SELECT 1; END",
    );
    let db = Database::open(old.file()).unwrap();
    db.cypher(
        "CALL db.index.vector.queryNodes('note_v', 1, [1.0, 1.0]) YIELD node RETURN node.id",
        &[],
    )
    .unwrap();
}
