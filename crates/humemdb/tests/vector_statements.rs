//! HumemDB's own statements on a vector index that is a graph (#1079): what a transaction, another
//! process, a filter, the copy, and a backup do to it.

use std::path::PathBuf;

use humemdb::{Database, Options, Value};

/// More than the 256 distinct vectors that the graph starts at.
const ROWS: i64 = 600;
const DIM: usize = 16;

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir = std::env::temp_dir().join(format!("humemdb-vst-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    fn file(&self) -> PathBuf {
        self.0.join("v.db")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn vector(seed: i64) -> Vec<f32> {
    let mut x = (seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (0..DIM)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x % 2_000) as f32 / 1_000.0 - 1.0
        })
        .collect()
}

fn blob(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_le_bytes()).collect())
}

/// Every search of it walks the graph where it has one.
fn walking() -> Options {
    Options::default().with_search_scan_up_to(0)
}

fn filled(dir: &Dir, key: &str) -> Database {
    let db = Database::open_with(dir.file(), walking()).unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE doc(id {key} PRIMARY KEY, part INTEGER, embedding BLOB)"
    ))
    .unwrap();
    db.transaction(|tx| {
        for id in 0..ROWS {
            tx.execute(
                "INSERT INTO doc VALUES (?1, ?2, ?3)",
                &[id.into(), (id % 10).into(), blob(&vector(id))],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.execute(
        "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine')",
        &[],
    )
    .unwrap();
    db
}

const NEAREST: &str =
    "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1";
const FILTERED: &str = "MATCH (d:doc) SEARCH d IN (VECTOR INDEX doc_v FOR $q WHERE d.part = $p LIMIT 10) \
                        SCORE AS s RETURN d.id AS id ORDER BY s DESC";

/// The id of the row nearest to `q`, as an integer also for a text key.
fn nearest(db: &Database, q: &[f32]) -> i64 {
    id(&db.query(NEAREST, &[blob(q)]).unwrap().to_values()[0][0])
}

fn id(v: &Value) -> i64 {
    match v {
        Value::Integer(i) => *i,
        Value::Text(t) => t.parse().unwrap(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_transaction_sees_its_own_writes_and_a_rollback_takes_them_back() {
    for key in ["INTEGER", "TEXT"] {
        let dir = Dir::new(&format!("tx-{key}"));
        let db = filled(&dir, key);
        let (new, moved) = (vector(9_001), vector(9_002));
        let before = (nearest(&db, &new), nearest(&db, &moved));
        let rolled: humemdb::Result<()> = db.transaction(|tx| {
            tx.execute("INSERT INTO doc VALUES (9001, 0, ?1)", &[blob(&new)])?;
            tx.execute(
                "UPDATE doc SET embedding = ?1 WHERE id = 5",
                &[blob(&moved)],
            )?;
            tx.execute("DELETE FROM doc WHERE id = 7", &[])?;
            let find = |q: &[f32]| -> humemdb::Result<i64> {
                Ok(id(&tx.query(NEAREST, &[blob(q)])?.to_values()[0][0]))
            };
            assert_eq!((find(&new)?, find(&moved)?), (9001, 5), "{key}");
            assert_ne!(find(&vector(7))?, 7, "{key}");
            Err(humemdb::Error::Misuse("roll back".into()))
        });
        assert!(rolled.is_err());
        assert_eq!((nearest(&db, &new), nearest(&db, &moved)), before, "{key}");
        for row in [5, 7] {
            assert_eq!(nearest(&db, &vector(row)), row, "{key}");
        }
        // the same writes, kept
        db.execute("INSERT INTO doc VALUES (9001, 0, ?1)", &[blob(&new)])
            .unwrap();
        db.execute(
            "UPDATE doc SET embedding = ?1 WHERE id = 5",
            &[blob(&moved)],
        )
        .unwrap();
        db.execute("DELETE FROM doc WHERE id = 7", &[]).unwrap();
        assert_eq!((nearest(&db, &new), nearest(&db, &moved)), (9001, 5));
        assert_ne!(nearest(&db, &vector(7)), 7);
        assert_ne!(nearest(&db, &vector(5)), 5);
    }
}

#[test]
fn a_filter_is_kept_while_the_graph_is_walked() {
    let dir = Dir::new("filter");
    let db = filled(&dir, "INTEGER");
    let exact = Database::open(dir.file()).unwrap();
    let (mut found, mut wanted) = (0, 0);
    for part in 0..10i64 {
        let q = vector(20_000 + part);
        let ask = |db: &Database| -> Vec<i64> {
            db.cypher(FILTERED, &[("q", blob(&q)), ("p", part.into())])
                .unwrap()
                .to_values()
                .iter()
                .map(|r| id(&r[0]))
                .collect()
        };
        let (walked, all) = (ask(&db), ask(&exact));
        assert_eq!((walked.len(), all.len()), (10, 10));
        assert!(walked.iter().all(|id| id % 10 == part), "{walked:?}");
        wanted += all.len();
        found += all.iter().filter(|id| walked.contains(id)).count();
    }
    assert!(found * 10 >= wanted * 9, "{found} of {wanted}");
}

#[test]
fn a_search_finds_what_another_process_wrote() {
    const CHILD: &str = "HUMEMDB_VECTOR_STATEMENTS_CHILD";
    if let Some(file) = std::env::var_os(CHILD) {
        let db = Database::open_with(file, walking()).unwrap();
        assert_eq!(nearest(&db, &vector(3)), 3);
        db.execute(
            "INSERT INTO doc VALUES (9001, 0, ?1)",
            &[blob(&vector(9_001))],
        )
        .unwrap();
        db.execute("DELETE FROM doc WHERE id = 3", &[]).unwrap();
        return;
    }
    let dir = Dir::new("process");
    let db = filled(&dir, "INTEGER");
    assert_eq!(nearest(&db, &vector(3)), 3);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "a_search_finds_what_another_process_wrote"])
        .env(CHILD, dir.file())
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(nearest(&db, &vector(9_001)), 9001);
    assert_ne!(nearest(&db, &vector(3)), 3);
}

#[test]
fn a_copy_of_the_database_searches_and_a_file_that_cannot_be_written_does_too() {
    let dir = Dir::new("copy");
    let db = filled(&dir, "TEXT");
    let copy = dir.0.join("copy.db");
    db.execute(
        "VACUUM INTO ?1",
        &[Value::Text(copy.to_str().unwrap().into())],
    )
    .unwrap();
    db.execute("DELETE FROM doc WHERE id = 3", &[]).unwrap();
    assert_ne!(nearest(&db, &vector(3)), 3);
    let copied = Database::open_with(&copy, walking()).unwrap();
    assert_eq!(nearest(&copied, &vector(3)), 3);
    copied
        .execute(
            "INSERT INTO doc VALUES (9001, 0, ?1)",
            &[blob(&vector(9_001))],
        )
        .unwrap();
    assert_eq!(nearest(&copied, &vector(9_001)), 9001);
    drop(copied);
    let mut permissions = std::fs::metadata(&copy).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&copy, permissions).unwrap();
    let copied = Database::open_with(&copy, walking()).unwrap();
    assert_eq!(nearest(&copied, &vector(9_001)), 9001);
}

#[test]
fn the_index_follows_a_column_and_a_table_that_are_renamed() {
    for key in ["INTEGER", "TEXT"] {
        let dir = Dir::new(&format!("rename-{key}"));
        let db = filled(&dir, key);
        db.execute_batch(
            // SQLite takes a name in single quotes too
            "ALTER TABLE 'doc' RENAME COLUMN 'embedding' TO v; ALTER TABLE doc RENAME TO 'paper'",
        )
        .unwrap();
        db.execute(
            "INSERT INTO paper VALUES (9001, 0, ?1)",
            &[blob(&vector(9_001))],
        )
        .unwrap();
        let sql = "SELECT id FROM paper ORDER BY vector_distance(v, ?1, 'cosine') LIMIT 1";
        let by_index = db
            .cypher(
                "CALL db.index.vector.queryNodes('doc_v', 1, $q) YIELD node RETURN node.id AS id",
                &[("q", blob(&vector(9_001)))],
            )
            .unwrap();
        assert_eq!(id(&by_index.to_values()[0][0]), 9001, "{key}");
        let by_sql = db.query(sql, &[blob(&vector(3))]).unwrap();
        assert_eq!(id(&by_sql.to_values()[0][0]), 3, "{key}");
    }
}

#[test]
fn a_deleted_vector_is_not_left_in_the_file() {
    let dir = Dir::new("deleted");
    // its bytes are text that no other row has
    let marker: Vec<f32> = b"QzDeletedVector!"
        .iter()
        .chain(b"QzDeletedVector!".iter())
        .chain(b"QzDeletedVector!".iter())
        .chain(b"QzDeletedVector!".iter())
        .copied()
        .collect::<Vec<u8>>()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect();
    let held = || {
        ["v.db", "v.db-wal"]
            .iter()
            .map(|f| std::fs::read(dir.0.join(f)).unwrap_or_default())
            .any(|bytes| bytes.windows(16).any(|w| w == b"QzDeletedVector!"))
    };
    {
        let db = filled(&dir, "INTEGER");
        db.execute("INSERT INTO doc VALUES (9001, 0, ?1)", &[blob(&marker)])
            .unwrap();
        assert_eq!(nearest(&db, &marker), 9001);
    }
    assert!(held());
    {
        let db = Database::open_with(dir.file(), walking()).unwrap();
        db.execute("DELETE FROM doc WHERE id = 9001", &[]).unwrap();
        assert_ne!(nearest(&db, &marker), 9001);
    }
    assert!(!held());
}

/// The copy logs the writes of the table by triggers of its own, next to those of the index.
#[cfg(feature = "analytics")]
#[test]
fn the_copy_and_the_index_follow_the_same_writes() {
    let dir = Dir::new("duckdb");
    let db = filled(&dir, "INTEGER");
    let counts = "SELECT part, count(*) FROM doc GROUP BY part ORDER BY part";
    assert_eq!(
        db.analytical_internal(counts, &[])
            .unwrap()
            .to_values()
            .len(),
        10
    );
    db.transaction(|tx| {
        tx.execute(
            "INSERT INTO doc VALUES (9001, 77, ?1)",
            &[blob(&vector(9_001))],
        )?;
        tx.execute(
            "UPDATE doc SET part = 78, embedding = ?1 WHERE id = 5",
            &[blob(&vector(9_002))],
        )?;
        tx.execute("DELETE FROM doc WHERE id = 7", &[])?;
        Ok(())
    })
    .unwrap();
    let copied = db.analytical_internal(counts, &[]).unwrap().to_values();
    assert_eq!(copied, db.query(counts, &[]).unwrap().to_values());
    assert_eq!(copied.len(), 12);
    assert_eq!(nearest(&db, &vector(9_001)), 9001);
    assert_eq!(nearest(&db, &vector(9_002)), 5);
    assert_ne!(nearest(&db, &vector(7)), 7);
}

#[test]
fn if_not_exists_leaves_the_index_of_the_name_alone_also_for_another_table() {
    for (first, second) in [("TEXT", "INTEGER"), ("INTEGER", "TEXT")] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE doc(id {first} PRIMARY KEY, v BLOB); CREATE TABLE note(id {second} PRIMARY KEY, v BLOB);
             INSERT INTO doc VALUES (1, vector_from_json('[1, 0]'))"
        ))
        .unwrap();
        let make = |label: &str| {
            db.cypher(
                &format!(
                    "CREATE VECTOR INDEX i IF NOT EXISTS FOR (n:{label}) ON n.v OPTIONS \
                     {{indexConfig: {{`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}}}"
                ),
                &[],
            )
            .unwrap()
        };
        make("doc");
        let schema = "SELECT count(*) FROM sqlite_schema";
        let before = db.query(schema, &[]).unwrap().to_values();
        make("note");
        assert_eq!(db.query(schema, &[]).unwrap().to_values(), before);
        let found = db
            .cypher(
                "CALL db.index.vector.queryNodes('i', 1, [1.0, 0.0]) YIELD score RETURN score",
                &[],
            )
            .unwrap();
        assert_eq!(found.to_values().len(), 1);
    }
}

#[test]
fn a_statement_on_a_temp_table_of_the_name_leaves_the_index_alone() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, v BLOB);
         INSERT INTO doc VALUES (1, vector_from_json('[1, 0]'));",
    )
    .unwrap();
    db.execute("CREATE VECTOR INDEX i ON doc(v)", &[]).unwrap();
    db.transaction(|tx| {
        tx.execute("CREATE TEMP TABLE doc(id INTEGER, v BLOB)", &[])?;
        tx.execute("ALTER TABLE doc RENAME COLUMN v TO w", &[])?;
        tx.execute("DROP TABLE doc", &[])?;
        tx.execute(
            "INSERT INTO doc VALUES (2, vector_from_json('[0, 1]'))",
            &[],
        )?;
        let found = tx.query(
            "SELECT id FROM doc ORDER BY vector_distance(v, vector_from_json('[0, 1]'), 'cosine') LIMIT 1",
            &[],
        )?;
        assert_eq!(found.to_values(), [[Value::Integer(2)]]);
        let kept = tx.query("SELECT count(*) > 0 FROM humemdb_objects WHERE name = 'i'", &[])?;
        assert_eq!(kept.to_values(), [[Value::Integer(1)]]);
        Ok(())
    })
    .unwrap();
}
