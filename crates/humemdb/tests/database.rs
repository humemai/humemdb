//! The database of #21 with the connection model of #19 (model A): a file or memory, the
//! bundled SQLite with FTS5 and a vector index, one writer and a pool of readers behind one handle, SQL
//! and Cypher in one transaction block, and the program cache of #131.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use humemdb::{Database, Error, Options, Progress, Transaction, Value};

/// A file name in the temporary directory, removed with its WAL files when dropped.
struct TempFile(PathBuf);

impl TempFile {
    fn new(name: &str) -> TempFile {
        let p = std::env::temp_dir().join(format!("humemdb-test-{}-{name}.db", std::process::id()));
        TempFile(p)
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut p = self.0.clone().into_os_string();
            p.push(suffix);
            let _ = std::fs::remove_file(p);
        }
    }
}

fn one(rows: &humemdb::Rows) -> Value {
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows.to_values()[0][0].clone()
}

fn count(db: &Database, table: &str) -> Value {
    one(&db
        .query(&format!("SELECT count(*) FROM {table}"), &[])
        .unwrap())
}

/// What a block returns to be rolled back.
fn undo<T>() -> humemdb::Result<T> {
    Err(Error::Rollback("undo".into()))
}

#[test]
fn the_writer_connection_comes_back_to_the_pool_after_every_call_it_ends_in() {
    // the pool lends its connections boxed (#161): the same connection must come back each time,
    // after a call that works, one that fails, and a transaction that ends either way. A temp
    // table lives and dies with one connection, so it shows whether the same one answers.
    let db = Database::open_in_memory().unwrap();
    db.query("CREATE TEMP TABLE held(x INTEGER)", &[]).unwrap();
    db.query("INSERT INTO held VALUES (1)", &[]).unwrap();
    assert!(db.query("SELECT nope FROM nothing", &[]).is_err());
    assert_eq!(count(&db, "held"), Value::Integer(1));
    let tx = db.begin().unwrap();
    tx.query("INSERT INTO held VALUES (2)", &[]).unwrap();
    tx.rollback().unwrap();
    assert_eq!(count(&db, "held"), Value::Integer(1));
    let tx = db.begin().unwrap();
    tx.query("INSERT INTO held VALUES (3)", &[]).unwrap();
    drop(tx); // dropped without an end: rolled back, and the connection goes back
    assert_eq!(count(&db, "held"), Value::Integer(1));
    let tx = db.begin().unwrap();
    tx.query("INSERT INTO held VALUES (4)", &[]).unwrap();
    tx.commit().unwrap();
    assert_eq!(count(&db, "held"), Value::Integer(2));
    // many calls in a row use the one connection
    for i in 0..1000 {
        db.query("INSERT INTO held VALUES (?)", &[Value::Integer(i)])
            .unwrap();
    }
    assert_eq!(count(&db, "held"), Value::Integer(1002));
}

#[test]
fn the_handle_is_shared_between_threads() {
    fn shared<T: Send + Sync + Clone + 'static>() {}
    shared::<Database>();
}

#[test]
fn a_file_opens_in_wal_mode_with_foreign_keys_on_the_bundled_sqlite() {
    let f = TempFile::new("open");
    let db = Database::open(&f.0).unwrap();
    assert_eq!(db.path(), Some(f.0.as_path()));
    let q = |sql: &str| one(&db.query(sql, &[]).unwrap());
    assert_eq!(q("PRAGMA journal_mode"), Value::from("wal"));
    assert_eq!(q("PRAGMA foreign_keys"), Value::from(1));
    assert_eq!(q("PRAGMA busy_timeout"), Value::from(5000));
    // on a reader
    assert_eq!(q("SELECT sqlite_version()"), Value::from("3.55.0"));
    assert_eq!(
        q("SELECT count(*) FROM pragma_compile_options WHERE compile_options = 'ENABLE_FTS5'"),
        Value::from(1)
    );
    // foreign keys are enforced
    db.execute_batch(
        "CREATE TABLE a(id INTEGER PRIMARY KEY); CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES a(id));",
    )
    .unwrap();
    assert!(db.execute("INSERT INTO b VALUES (1, 99)", &[]).is_err());
    // a query that writes runs on the writer, and commits
    let id = db
        .query("INSERT INTO a VALUES (7) RETURNING id", &[])
        .unwrap();
    assert_eq!(one(&id), Value::from(7));
    drop(db);
    // the file keeps WAL, and a new handle opens it
    let again = Database::open(&f.0).unwrap();
    assert_eq!(count(&again, "a"), Value::from(1));
}

#[test]
fn fts5_and_vectors_need_no_extension_load_on_the_writer_and_the_readers() {
    let f = TempFile::new("search");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(
        "CREATE VIRTUAL TABLE notes USING fts5(body);
         INSERT INTO notes(rowid, body) VALUES (1, 'the cat sat'), (2, 'a dog ran');
         CREATE TABLE vecs(id INTEGER PRIMARY KEY, vector BLOB);
         INSERT INTO vecs VALUES (1, vector_from_json('[1, 0, 0]')),
           (2, vector_from_json('[0, 1, 0]')), (3, vector_from_json('[0.9, 0.1, 0]'));",
    )
    .unwrap();
    db.execute("CREATE VECTOR INDEX vecs_v ON vecs(vector)", &[])
        .unwrap();
    let hit = db
        .query("SELECT rowid FROM notes WHERE notes MATCH 'dog'", &[])
        .unwrap();
    assert_eq!(one(&hit), Value::from(2));
    let near = |rows: humemdb::Rows| -> Vec<Value> {
        rows.to_values().iter().map(|r| r[0].clone()).collect()
    };
    let sql = "SELECT id FROM vecs ORDER BY vector_distance(vector, ?1, 'cosine') LIMIT 2";
    let want = vec![Value::from(1), Value::from(3)];
    // on a reader
    assert_eq!(near(db.query(sql, &["[1, 0, 0]".into()]).unwrap()), want);
    // and on the writer, in a block
    let in_block = db
        .transaction(|tx| tx.query(sql, &["[1, 0, 0]".into()]))
        .unwrap();
    assert_eq!(near(in_block), want);
}

#[test]
fn clones_share_one_database_in_memory_and_two_databases_do_not() {
    let a = Database::open_in_memory().unwrap();
    let b = Database::open_in_memory().unwrap();
    assert_eq!(a.path(), None);
    a.clone()
        .execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1)")
        .unwrap();
    assert_eq!(count(&a, "t"), Value::from(1));
    assert!(b.query("SELECT x FROM t", &[]).is_err());
    // the last clone keeps it
    let c = a.clone();
    drop(a);
    assert_eq!(count(&c, "t"), Value::from(1));
}

const SCHEMA: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE knows(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id), PRIMARY KEY (src, dst));
INSERT INTO person VALUES (1, 'Ada'), (2, 'Grace');
INSERT INTO knows VALUES (1, 2);
";

const NAMES: &str = "MATCH (p:person) RETURN p.name AS name ORDER BY name";

fn names(db: &Database) -> Vec<Value> {
    column(db.cypher(NAMES, &[]).unwrap())
}

fn names_in(tx: &Transaction<'_>) -> Vec<Value> {
    column(tx.cypher(NAMES, &[]).unwrap())
}

fn column(rows: humemdb::Rows) -> Vec<Value> {
    rows.to_values().into_iter().map(|r| r[0].clone()).collect()
}

const INDEXES: &str =
    "SELECT count(*) FROM sqlite_schema WHERE type = 'index' AND sql LIKE '%person%'";

#[test]
fn cypher_reads_the_blocks_own_sql_writes_and_rollback_undoes_both() {
    let f = TempFile::new("txn");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();

    let err = db
        .transaction(|tx| {
            tx.execute(
                "INSERT INTO person VALUES (?1, ?2)",
                &[3.into(), "Barbara".into()],
            )?;
            tx.execute("INSERT INTO knows VALUES (2, 3)", &[])?;
            // the Cypher read sees the uncommitted SQL rows, and follows the new relationship
            assert_eq!(
                names_in(tx),
                vec!["Ada".into(), "Barbara".into(), "Grace".into()]
            );
            let friend = tx.cypher(
                "MATCH (a:person {name: $n})-[:knows]->(b:person) RETURN b.name AS b",
                &[("n", "Grace".into())],
            )?;
            assert_eq!(one(&friend), Value::from("Barbara"));
            // a Cypher schema command in the same transaction
            tx.cypher(
                "CREATE INDEX person_name IF NOT EXISTS FOR (p:person) ON (p.name)",
                &[],
            )?;
            assert_eq!(one(&tx.query(INDEXES, &[])?), Value::from(1));
            // a read on the `Database` runs on a reader and sees none of it
            assert_eq!(names(&db), vec!["Ada".into(), "Grace".into()]);
            undo::<()>()
        })
        .unwrap_err();
    // the block's error comes back as it was returned
    assert!(
        matches!(&err, Error::Rollback(r) if &**r == "undo"),
        "{err:?}"
    );
    assert_eq!(names(&db), vec!["Ada".into(), "Grace".into()]);
    assert_eq!(one(&db.query(INDEXES, &[]).unwrap()), Value::from(0));
    assert_eq!(
        one(&db
            .query(
                "SELECT count(*) FROM sqlite_schema WHERE name = 'humemdb_objects'",
                &[]
            )
            .unwrap()),
        Value::from(0)
    );

    // and Ok commits both
    let value = db
        .transaction(|tx| {
            tx.execute("INSERT INTO person VALUES (3, 'Barbara')", &[])?;
            tx.cypher(
                "CREATE INDEX person_name IF NOT EXISTS FOR (p:person) ON (p.name)",
                &[],
            )?;
            Ok(42)
        })
        .unwrap();
    assert_eq!(value, 42);
    let other = db.clone();
    assert_eq!(
        names(&other),
        vec!["Ada".into(), "Barbara".into(), "Grace".into()]
    );
    assert_eq!(one(&other.query(INDEXES, &[]).unwrap()), Value::from(1));
    // DROP reads the record that the committed command wrote
    other.cypher("DROP INDEX person_name", &[]).unwrap();
    assert_eq!(one(&db.query(INDEXES, &[]).unwrap()), Value::from(0));
}

#[test]
fn a_failed_cypher_statement_rolls_back_only_itself() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.transaction(|tx| {
        tx.execute("INSERT INTO person VALUES (3, 'Ada')", &[])?;
        // a uniqueness constraint over repeated names fails as Neo4j's does
        let err = tx
            .cypher(
                "CREATE CONSTRAINT person_name IF NOT EXISTS FOR (p:person) REQUIRE p.name IS UNIQUE",
                &[],
            )
            .unwrap_err();
        match err {
            Error::Statement { code, .. } => {
                assert_eq!(code, "Neo.ClientError.Schema.ConstraintCreationFailed")
            }
            other => panic!("{other:?}"),
        }
        // the transaction and its SQL row are still there
        assert_eq!(names_in(tx), vec!["Ada".into(), "Ada".into(), "Grace".into()]);
        Ok(())
    })
    .unwrap();
    assert_eq!(names(&db), vec!["Ada".into(), "Ada".into(), "Grace".into()]);
}

#[test]
fn a_block_that_errors_rolls_back_sql_and_cypher() {
    let f = TempFile::new("err");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let err = db
        .transaction(|tx| {
            tx.execute("INSERT INTO person VALUES (3, 'Barbara')", &[])?;
            tx.cypher(
                "CREATE FULLTEXT INDEX person_names IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
                &[],
            )?;
            // a failing statement, passed on with `?`
            tx.execute("INSERT INTO person VALUES (1, 'again')", &[])?;
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(err, Error::Sqlite(_)), "{err:?}");
    assert_eq!(count(&db, "person"), Value::from(2));
    assert_eq!(
        one(&db
            .query(
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'person_names%'",
                &[]
            )
            .unwrap()),
        Value::from(0)
    );
    // the writer is free again
    db.execute("INSERT INTO person VALUES (3, 'Barbara')", &[])
        .unwrap();
    assert_eq!(count(&db, "person"), Value::from(3));
}

#[test]
fn a_panic_in_a_block_rolls_back_and_frees_the_writer() {
    let f = TempFile::new("panic");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        db.transaction(|tx| -> humemdb::Result<()> {
            tx.execute("INSERT INTO person VALUES (3, 'Barbara')", &[])?;
            panic!("a bug in the caller's block");
        })
    }));
    assert!(caught.is_err());
    assert_eq!(count(&db, "person"), Value::from(2));
    // the writer works, from this thread and from another
    db.execute("INSERT INTO person VALUES (3, 'Barbara')", &[])
        .unwrap();
    let other = db.clone();
    std::thread::spawn(move || {
        other
            .transaction(|tx| tx.execute("INSERT INTO person VALUES (4, 'Edsger')", &[]))
            .unwrap()
    })
    .join()
    .unwrap();
    assert_eq!(count(&db, "person"), Value::from(4));
}

#[test]
fn misuse_names_the_fix_and_leaves_no_transaction_open() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    // a transaction begun in SQL outside a block is rolled back
    for sql in ["BEGIN", "SAVEPOINT s"] {
        match db.execute(sql, &[]) {
            Err(Error::Misuse(fix)) => assert!(fix.contains("Database::transaction"), "{fix}"),
            other => panic!("{other:?}"),
        }
    }
    match db.execute_batch("BEGIN; INSERT INTO person VALUES (3, 'Barbara')") {
        Err(Error::Misuse(_)) => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(count(&db, "person"), Value::from(2));
    // one that ends in the same text is its own transaction
    db.execute_batch("BEGIN; INSERT INTO person VALUES (3, 'Barbara'); COMMIT")
        .unwrap();
    assert_eq!(count(&db, "person"), Value::from(3));

    let undone: Result<(), Error> = db.transaction(|tx| {
        // the writer is the block's: a write on the `Database` fails instead of waiting
        match db.execute("INSERT INTO person VALUES (4, 'Edsger')", &[]) {
            Err(Error::Misuse(fix)) => assert!(fix.contains("Transaction"), "{fix}"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(db.transaction(|_| Ok(())), Err(Error::Misuse(_))));
        // ending the block's transaction in SQL is refused, and the block goes on (#202)
        assert!(matches!(tx.execute("COMMIT", &[]), Err(Error::Misuse(_))));
        assert!(tx.is_open());
        tx.execute("INSERT INTO person VALUES (5, 'Grace')", &[])?;
        Err(Error::Rollback("undo".into()))
    });
    assert!(matches!(undone, Err(Error::Rollback(_))), "{undone:?}");
    // nothing is held after the block
    db.execute("INSERT INTO person VALUES (4, 'Edsger')", &[])
        .unwrap();
    assert_eq!(count(&db, "person"), Value::from(4));
}

#[test]
fn readers_run_beside_a_writer_that_commits() {
    let f = TempFile::new("readers");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE pair(id INTEGER PRIMARY KEY, half INTEGER NOT NULL);",
    )
    .unwrap();

    // a read is not held up by an open block: it runs on a reader and sees the last commit
    db.transaction(|tx| {
        tx.execute("INSERT INTO person VALUES (1, 'Ada')", &[])?;
        let (send, recv) = mpsc::channel();
        let reader = db.clone();
        std::thread::spawn(move || {
            let _ = send.send((
                count(&reader, "person"),
                column(reader.cypher(NAMES, &[]).unwrap()),
            ));
        });
        let (n, seen) = recv
            .recv_timeout(Duration::from_secs(20))
            .expect("a read waited for the writer");
        assert_eq!(n, Value::from(0));
        assert!(seen.is_empty(), "{seen:?}");
        Ok(())
    })
    .unwrap();

    // readers on several threads while a writer commits pairs of rows: a reader sees whole
    // commits only (an even count), never fewer rows than before
    const COMMITS: i64 = 100;
    std::thread::scope(|s| {
        let writer = db.clone();
        s.spawn(move || {
            for i in 0..COMMITS {
                writer
                    .transaction(|tx| {
                        tx.execute("INSERT INTO pair(half) VALUES (?1)", &[i.into()])?;
                        tx.execute("INSERT INTO pair(half) VALUES (?1)", &[i.into()])
                    })
                    .unwrap();
            }
        });
        for t in 0..4 {
            let reader = db.clone();
            s.spawn(move || {
                let mut last = 0;
                for k in 0..200 {
                    let n = if (t + k) % 2 == 0 {
                        count(&reader, "pair")
                    } else {
                        one(&reader
                            .cypher("MATCH (p:pair) RETURN count(p) AS n", &[])
                            .unwrap())
                    };
                    let Value::Integer(n) = n else {
                        panic!("{n:?}")
                    };
                    assert_eq!(n % 2, 0, "a reader saw half a commit");
                    assert!(n >= last, "{n} after {last}");
                    last = n;
                }
            });
        }
    });
    assert_eq!(count(&db, "pair"), Value::from(2 * COMMITS));
}

#[test]
fn errors_name_the_fix() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    // refused by the compiler: the support matrix row and the fix
    match db.cypher("MATCH (p:person) SET p:Admin", &[]) {
        Err(Error::Refused { feature, .. }) => assert!(!feature.is_empty()),
        other => panic!("{other:?}"),
    }
    match db.cypher("RETURN vector.similarity.dot([1.0], [1.0]) AS s", &[]) {
        Err(Error::Refused { fix, .. }) => {
            assert!(fix.contains("db.index.vector.queryNodes"), "{fix}")
        }
        other => panic!("{other:?}"),
    }
    // an error of meaning names the fix too
    match db.cypher(
        "CALL db.index.vector.queryNodes('nothing', 2, [1.0, 0.0]) YIELD node RETURN node",
        &[],
    ) {
        Err(Error::Cypher(humemdb_cypher::Error::Semantic(e))) => {
            assert_eq!(e.code, "IndexNotFound");
            assert!(e.message.contains("Declare it"), "{}", e.message);
        }
        other => panic!("{other:?}"),
    }
    // refused by a check step, which reads the record: the user's own index stays
    db.execute("CREATE INDEX mine ON person(name)", &[])
        .unwrap();
    match db.cypher("DROP INDEX mine", &[]) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "schema.drop.user");
            assert!(!fix.is_empty());
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(one(&db.query(INDEXES, &[]).unwrap()), Value::from(1));
    // a parameter that was not given
    match db.cypher("MATCH (p:person) WHERE p.id = $id RETURN p.name", &[]) {
        Err(Error::ParameterMissing(name)) => assert_eq!(name, "id"),
        other => panic!("{other:?}"),
    }
    // the parameter check of a LIMIT runs before any step
    match db.cypher(
        "MATCH (p:person) RETURN p.name LIMIT $n",
        &[("n", (-1).into())],
    ) {
        Err(Error::Statement { code, message }) => {
            assert_eq!(code, "Neo.ClientError.Statement.ArgumentError");
            assert!(message.contains("negative"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    let limited = db
        .cypher(
            "MATCH (p:person) RETURN p.name AS n ORDER BY n LIMIT $n",
            &[("n", 1.into())],
        )
        .unwrap();
    assert_eq!(one(&limited), Value::from("Ada"));
    // a label the mapping does not have matches nothing, with a notice
    let none = db.cypher("MATCH (x:nobody) RETURN x", &[]).unwrap();
    assert!(none.is_empty());
    assert_eq!(none.notices.len(), 1, "{none:?}");
}

#[test]
fn values_come_back_typed() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let r = db
        .cypher(
            "MATCH (p:person {id: $id}) RETURN p, p.id = 1 AS yes, [p.id, 2] AS l, {k: 1.5} AS m",
            &[("id", 1.into())],
        )
        .unwrap();
    assert_eq!(&*r.columns, ["p", "yes", "l", "m"]);
    let row = &r.to_values()[0];
    match &row[0] {
        Value::Entity(node) => {
            assert_eq!(node.get("name"), Some(&Value::from("Ada")));
            assert_eq!(node.labels(), ["person".to_owned()]);
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(row[1], Value::Boolean(true));
    assert_eq!(row[2], Value::List(vec![1.into(), 2.into()]));
    assert_eq!(
        row[3],
        Value::Map([("k".to_owned(), Value::from(1.5))].into_iter().collect())
    );
}

#[test]
fn the_program_cache_hits_and_a_schema_change_invalidates_it() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (n:thing) RETURN count(n) AS c";
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(0));
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(0));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.hits), (1, 1), "{s:?}");
    // a clone shares the cache
    let other = db.clone();
    other.cypher(q, &[]).unwrap();
    assert_eq!(db.cache_stats().hits, 2);

    // a new table: the label exists now, so the statement compiles again and finds the rows
    db.execute_batch(
        "CREATE TABLE thing(id INTEGER PRIMARY KEY); INSERT INTO thing VALUES (1), (2);",
    )
    .unwrap();
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.hits), (2, 2), "{s:?}");
    assert_eq!(one(&other.cypher(q, &[]).unwrap()), Value::from(2));
    assert_eq!(db.cache_stats().hits, 3);

    // a schema change inside a transaction is not cached: rollback takes it back
    db.transaction(|tx| {
        tx.execute_batch("DROP TABLE thing")?;
        assert_eq!(one(&tx.cypher(q, &[])?), Value::from(0));
        assert_eq!(db.cache_stats().bypasses, 1);
        undo::<()>()
    })
    .unwrap_err();
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    // before the change the block's statement hits; after it, it compiles uncached
    db.transaction(|tx| {
        assert_eq!(one(&tx.cypher(q, &[])?), Value::from(2));
        tx.execute_batch("CREATE TABLE other(id INTEGER PRIMARY KEY)")?;
        assert_eq!(one(&tx.cypher(q, &[])?), Value::from(2));
        undo::<()>()
    })
    .unwrap_err();
    let s = db.cache_stats();
    assert_eq!((s.bypasses, s.hits), (2, 5), "{s:?}");

    // the record of a schema command is part of the mapping version
    let search = "CALL db.index.fulltext.queryNodes('person_names', 'ada') YIELD node \
                  RETURN node.name AS name";
    assert!(db.cypher(search, &[]).is_err());
    db.cypher(
        "CREATE FULLTEXT INDEX person_names IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
    assert_eq!(one(&db.cypher(search, &[]).unwrap()), Value::from("Ada"));
}

#[test]
fn the_cache_hits_across_clones_threads_and_readers() {
    let f = TempFile::new("cache");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (p:person) RETURN count(p) AS c";
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let clones: Vec<_> = (0..4)
        .map(|_| {
            let db = db.clone();
            std::thread::spawn(move || one(&db.cypher(q, &[]).unwrap()))
        })
        .collect();
    for c in clones {
        assert_eq!(c.join().unwrap(), Value::from(2));
    }
    // and in a block on the writer, whose mapping version is the readers'
    db.transaction(|tx| tx.cypher(q, &[])).unwrap();
    let s = db.cache_stats();
    assert_eq!((s.misses, s.hits, s.bypasses), (1, 5, 0), "{s:?}");
    // a schema command compiled on a reader runs on the writer, compiled once
    db.cypher(
        "CREATE INDEX person_name IF NOT EXISTS FOR (p:person) ON (p.name)",
        &[],
    )
    .unwrap();
    assert_eq!(db.cache_stats().misses, 2);
    assert_eq!(one(&db.query(INDEXES, &[]).unwrap()), Value::from(1));
}

/// The copy sets up its log and triggers on the first read it answers, which moves SQLite's schema
/// version; no mapping depends on them, so the compiled program stays valid and is not compiled
/// again (#780).
#[cfg(feature = "analytics")]
#[test]
fn the_cache_survives_the_setup_of_the_analytical_copy() {
    let f = TempFile::new("cache-setup");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (p:person) RETURN count(p) AS c";
    let version = |db: &Database| one(&db.query("PRAGMA schema_version", &[]).unwrap());
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let before = version(&db);
    assert_eq!(db.cache_stats().misses, 1);
    // the copy answers, which sets it up
    let routed = db.cypher_on(q, &[], humemdb::Engine::DuckDb).unwrap();
    assert_eq!(one(&routed.rows), Value::from(2), "{}", routed.reason);
    assert_ne!(
        version(&db),
        before,
        "the setup is meant to move the schema version"
    );
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.entries), (1, 1), "{s:?}");
    // a schema change of the user's does compile again
    db.execute("CREATE INDEX person_name_idx ON person(name)", &[])
        .unwrap();
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    assert_eq!(db.cache_stats().misses, 2);
}

#[test]
fn the_cache_evicts_the_least_recently_used() {
    let mut options = Options::default();
    options.cache_entries = 2;
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    for q in [
        "MATCH (p:person) RETURN p.id",
        "MATCH (p:person) RETURN p.name",
        "MATCH (p:person) RETURN p.id",
        "MATCH (p:person) RETURN count(p)",
    ] {
        db.cypher(q, &[]).unwrap();
    }
    let s = db.cache_stats();
    assert_eq!(
        (s.misses, s.hits, s.evictions, s.entries),
        (3, 1, 1, 2),
        "{s:?}"
    );
    // `p.name` was the least recently used
    db.cypher("MATCH (p:person) RETURN p.id", &[]).unwrap();
    assert_eq!(db.cache_stats().hits, 2);
}

#[test]
fn an_owned_transaction_commits_rolls_back_and_gives_the_writer_back() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x INTEGER PRIMARY KEY)", &[])
        .unwrap();
    let tx = db.begin().unwrap();
    tx.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    assert_eq!(
        one(&tx.cypher("MATCH (n:t) RETURN count(n) AS c", &[]).unwrap()),
        Value::from(1)
    );
    // the Database from the holding thread fails instead of waiting for itself
    assert!(matches!(
        db.execute("INSERT INTO t VALUES (9)", &[]),
        Err(Error::Misuse(_))
    ));
    tx.commit().unwrap();
    assert_eq!(count(&db, "t"), Value::from(1));
    // rolled back explicitly, by a drop, and by a drop after a refused statement
    let tx = db.begin().unwrap();
    tx.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
    tx.rollback().unwrap();
    let tx = db.begin().unwrap();
    tx.execute("INSERT INTO t VALUES (3)", &[]).unwrap();
    drop(tx);
    let tx = db.begin().unwrap();
    assert!(matches!(tx.execute_batch("COMMIT"), Err(Error::Misuse(_))));
    assert!(tx.is_open());
    drop(tx);
    assert_eq!(count(&db, "t"), Value::from(1));
    db.execute("INSERT INTO t VALUES (4)", &[]).unwrap();
    assert_eq!(count(&db, "t"), Value::from(2));
}

#[test]
fn an_owned_transaction_ends_on_another_thread_while_writers_wait() {
    let file = TempFile::new("owned");
    let db = Database::open(&file.0).unwrap();
    db.execute("CREATE TABLE t(x INTEGER)", &[]).unwrap();
    let tx = db.begin().unwrap();
    tx.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    let (sent, got) = mpsc::channel();
    let other = db.clone();
    let writer = std::thread::spawn(move || {
        other.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
        sent.send(()).unwrap();
    });
    // the other writer waits; a read sees the last commit
    assert!(got.recv_timeout(Duration::from_millis(200)).is_err());
    assert_eq!(count(&db, "t"), Value::from(0));
    std::thread::spawn(move || tx.commit())
        .join()
        .unwrap()
        .unwrap();
    got.recv_timeout(Duration::from_secs(5)).unwrap();
    writer.join().unwrap();
    assert_eq!(count(&db, "t"), Value::from(2));
}

#[test]
fn rows_carry_changes_for_sql_and_column_types_for_cypher() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE ev(id INTEGER PRIMARY KEY, name TEXT, at INTEGER)")
        .unwrap();
    let r = db
        .query("INSERT INTO ev(name, at) VALUES ('a', 1), ('b', 2)", &[])
        .unwrap();
    assert_eq!((r.changes, r.last_insert_rowid), (Some(2), Some(2)));
    let r = db.query("SELECT count(*) FROM ev", &[]).unwrap();
    assert_eq!((r.changes, r.types().len()), (None, 0));
    assert_eq!(
        db.declared_types("SELECT count(*) FROM ev").unwrap(),
        vec![None]
    );
    let text = |s: &str| Some(s.to_owned());
    assert_eq!(
        db.declared_types("SELECT name, at, 1 FROM ev WHERE 0")
            .unwrap(),
        vec![text("TEXT"), text("INTEGER"), None]
    );
    let r = db.query("CREATE TABLE other(x)", &[]).unwrap();
    assert_eq!(r.changes, None);
    let r = db
        .cypher("MATCH (e:ev) RETURN e.name AS name, e.at AS at", &[])
        .unwrap();
    assert_eq!(r.types(), [humemdb::Type::String, humemdb::Type::Integer]);
}

/// A table with row 1, for the blocks that SQLite rolls back by itself (#175).
fn one_row() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
        .unwrap();
    db
}

fn max_id(db: &Database) -> Value {
    one(&db.query("SELECT max(id) FROM t", &[]).unwrap())
}

#[test]
fn a_statement_after_sqlite_rolled_the_block_back_is_not_committed() {
    let db = one_row();
    let out = db.transaction(|tx| {
        tx.execute("INSERT INTO t VALUES (2)", &[])?;
        // the conflict makes SQLite roll back the whole transaction, row 2 with it
        let dup = tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)", &[]);
        assert!(
            matches!(dup, Err(Error::Sqlite(_))),
            "its own error: {dup:?}"
        );
        assert!(!tx.is_open());
        // the block's transaction is gone: this must not run as a transaction of its own
        let after = tx.execute("INSERT INTO t VALUES (3)", &[]);
        assert!(matches!(after, Err(Error::Rollback(_))), "{after:?}");
        after?;
        Ok(())
    });
    assert!(matches!(out, Err(Error::Rollback(_))), "{out:?}");
    // a failed block leaves nothing behind: row 3 is not there
    assert_eq!(max_id(&db), Value::from(1));
}

#[test]
fn an_ended_block_says_rollback_before_a_pgvector_statement_is_read() {
    let db = one_row();
    // `::halfvec` is refused as Misuse in a live block, but in an ended block the block is what
    // the caller must hear about
    let bad = "SELECT id <=> id::halfvec FROM t";
    let out = db.transaction(|tx| {
        assert!(matches!(tx.query(bad, &[]), Err(Error::Misuse(_))));
        assert!(
            tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)", &[])
                .is_err()
        );
        assert!(matches!(tx.execute(bad, &[]), Err(Error::Rollback(_))));
        assert!(matches!(tx.execute_batch(bad), Err(Error::Rollback(_))));
        assert!(matches!(tx.query(bad, &[]), Err(Error::Rollback(_))));
        assert!(matches!(
            tx.query_many(bad, &[vec![]]),
            Err(Error::Rollback(_))
        ));
        assert!(matches!(tx.declared_types(bad), Err(Error::Rollback(_))));
        Ok(())
    });
    assert!(matches!(out, Err(Error::Rollback(_))), "{out:?}");
}

#[test]
fn an_empty_query_many_batch_is_a_no_op_whatever_the_sql() {
    let db = one_row();
    db.transaction(|tx| {
        let none = tx.query_many("UPDATE t SET id = id <=> id::halfvec", &[])?;
        assert_eq!(none, (None, None));
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_block_that_sqlite_rolled_back_does_not_return_ok() {
    let db = one_row();
    let out = db.transaction(|tx| {
        tx.execute("INSERT INTO t VALUES (2)", &[])?;
        // the conflict makes SQLite roll back the whole transaction, row 2 with it
        let dup = tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)", &[]);
        assert!(dup.is_err(), "the conflict is an error");
        // Cypher and queries in the dead block do not run either
        assert!(matches!(tx.query("SELECT 1", &[]), Err(Error::Rollback(_))));
        assert!(matches!(
            tx.cypher("MATCH (n:t) RETURN n.id AS id", &[]),
            Err(Error::Rollback(_))
        ));
        Ok(())
    });
    assert_eq!(count(&db, "t"), Value::from(1));
    match out {
        Err(Error::Rollback(why)) => assert!(why.contains("INSERT OR ROLLBACK"), "{why}"),
        other => panic!("row 2 was not committed, so not Ok: {other:?}"),
    }
    // the writer is free, and the next block works
    db.transaction(|tx| tx.execute("INSERT INTO t VALUES (2)", &[]).map(drop))
        .unwrap();
    assert_eq!(max_id(&db), Value::from(2));
}

#[test]
fn an_owned_transaction_that_sqlite_rolled_back_fails_its_commit() {
    let db = one_row();
    let tx = db.begin().unwrap();
    tx.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
    assert!(tx.is_open());
    assert!(
        tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)", &[])
            .is_err()
    );
    assert!(!tx.is_open());
    let after = tx.execute_batch("INSERT INTO t VALUES (3)");
    assert!(matches!(after, Err(Error::Rollback(_))), "{after:?}");
    let commit = tx.commit();
    assert!(matches!(commit, Err(Error::Rollback(_))), "{commit:?}");
    assert_eq!(max_id(&db), Value::from(1));
    // a rollback of a dead block is Ok
    let tx = db.begin().unwrap();
    assert!(
        tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)", &[])
            .is_err()
    );
    tx.rollback().unwrap();
    db.execute("INSERT INTO t VALUES (4)", &[]).unwrap();
    assert_eq!(max_id(&db), Value::from(4));
}

/// A batch that ends the block's transaction and begins another passed the check that runs
/// after it, so the statements in between committed on their own (#202).
#[test]
fn a_batch_cannot_end_the_block_and_begin_another() {
    for sql in [
        "ROLLBACK; INSERT INTO t VALUES (3); BEGIN",
        "COMMIT; INSERT INTO t VALUES (3); BEGIN IMMEDIATE",
        "END; INSERT INTO t VALUES (3); SAVEPOINT s",
    ] {
        let db = one_row();
        let mut ran = None;
        let out: Result<(), Error> = db.transaction(|tx| {
            tx.execute("INSERT INTO t VALUES (2)", &[])?;
            ran = Some(tx.execute_batch(sql));
            Err(Error::Rollback("undo".into()))
        });
        assert!(out.is_err(), "{sql}: {out:?}");
        assert_eq!(
            max_id(&db),
            Value::from(1),
            "{sql}: committed outside the block"
        );
        assert!(matches!(ran, Some(Err(Error::Misuse(_)))), "{sql}: {ran:?}");
    }
}

#[test]
fn a_block_refuses_transaction_statements_and_goes_on() {
    let db = one_row();
    let count_nodes = "MATCH (n:t) RETURN count(n) AS c";
    let tx = db.begin().unwrap();
    tx.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
    for sql in [
        "BEGIN",
        "BEGIN IMMEDIATE",
        "COMMIT",
        "END",
        "ROLLBACK",
        "SAVEPOINT s",
        "RELEASE s",
        "ROLLBACK TO s",
        // the savepoint that Cypher runs under is not the caller's to end
        "RELEASE humemdb_program",
        "/* a comment */ commit",
    ] {
        for ran in [
            tx.execute(sql, &[]).map(drop),
            tx.execute_batch(sql),
            tx.query(sql, &[]).map(drop),
        ] {
            match ran {
                Err(Error::Misuse(fix)) => {
                    assert!(fix.contains("OwnedTransaction::commit"), "{fix}")
                }
                other => panic!("{sql}: {other:?}"),
            }
        }
        assert!(tx.is_open(), "{sql}");
    }
    // in a batch, what ran before the refused statement stays in the block, uncommitted, and
    // nothing after it runs
    let sql = "INSERT INTO t VALUES (3); COMMIT; INSERT INTO t VALUES (9)";
    let batch = tx.execute_batch(sql);
    assert!(matches!(batch, Err(Error::Misuse(_))), "{batch:?}");
    assert!(tx.is_open());
    let last = tx.query("SELECT max(id) FROM t", &[]).unwrap();
    assert_eq!(one(&last), Value::from(3));
    // the block's own savepoints work after a refusal, for a statement that fails too
    assert!(tx.cypher("MATCH (", &[]).is_err());
    assert_eq!(one(&tx.cypher(count_nodes, &[]).unwrap()), Value::from(3));
    tx.commit().unwrap();
    assert_eq!(max_id(&db), Value::from(3));
    // the block's own rollback works after a refusal
    let tx = db.begin().unwrap();
    tx.execute("INSERT INTO t VALUES (4)", &[]).unwrap();
    assert!(tx.execute("ROLLBACK", &[]).is_err());
    tx.rollback().unwrap();
    assert_eq!(max_id(&db), Value::from(3));
    // outside a block nothing changes
    db.execute_batch("SAVEPOINT s; INSERT INTO t VALUES (4); RELEASE s")
        .unwrap();
    db.execute_batch("BEGIN; INSERT INTO t VALUES (5); ROLLBACK")
        .unwrap();
    assert_eq!(max_id(&db), Value::from(4));
}

#[test]
fn a_statement_humemdb_prepared_for_itself_is_still_refused_from_the_caller() {
    // HumemDB keeps its own BEGIN, COMMIT, ROLLBACK, and savepoint statements prepared (#713), and SQLite asks
    // the authorizer only when it prepares: the caller's same text must not find one of them
    let db = one_row();
    db.transaction(|tx| tx.cypher("MATCH (n:t) RETURN count(n) AS c", &[]))
        .unwrap();
    db.begin().unwrap().rollback().unwrap();
    let tx = db.begin().unwrap();
    tx.cypher("MATCH (n:t) RETURN count(n) AS c", &[]).unwrap();
    for sql in [
        "BEGIN IMMEDIATE",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT humemdb_program",
        "RELEASE humemdb_program",
    ] {
        for ran in [tx.execute(sql, &[]).map(drop), tx.query(sql, &[]).map(drop)] {
            assert!(matches!(ran, Err(Error::Misuse(_))), "{sql}: {ran:?}");
        }
        assert!(tx.is_open(), "{sql}");
    }
    tx.commit().unwrap();
}

#[test]
fn a_statement_run_many_times_is_not_reported_interrupted_after_it_committed() {
    // SQLite adds up the steps of a prepared statement over its runs and asks the check at each multiple of
    // `every`, also after the statement's commit: a kept COMMIT, ROLLBACK, or caller's INSERT must start at zero
    let stop = Arc::new(AtomicBool::new(false));
    let asked = stop.clone();
    let mut options = Options::default();
    options.progress = Some(Progress {
        every: 50,
        check: Arc::new(move || asked.load(Ordering::Relaxed)),
    });
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    // the check says stop during the call alone, which is far shorter than `every` steps
    let stopping = |call: &mut dyn FnMut() -> humemdb::Result<()>| {
        stop.store(true, Ordering::Relaxed);
        let ran = call();
        stop.store(false, Ordering::Relaxed);
        ran
    };
    for i in 0..200 {
        let tx = db.begin().unwrap();
        tx.execute("INSERT INTO t VALUES (?)", &[Value::from(3 * i)])
            .unwrap();
        let mut tx = Some(tx);
        stopping(&mut || tx.take().unwrap().commit()).unwrap_or_else(|e| panic!("commit {i}: {e}"));
        let mut tx = Some(db.begin().unwrap());
        stopping(&mut || tx.take().unwrap().rollback())
            .unwrap_or_else(|e| panic!("rollback {i}: {e}"));
        stopping(&mut || {
            db.execute("INSERT INTO t VALUES (?)", &[Value::from(3 * i + 1)])
                .map(drop)
        })
        .unwrap_or_else(|e| panic!("insert {i}: {e}"));
    }
    assert_eq!(count(&db, "t"), Value::Integer(400));
}

#[test]
fn a_name_that_starts_with_file_is_refused_as_a_uri() {
    let f = TempFile::new("uri");
    let name = format!("file:{}", f.0.display());
    for uri in [
        name.clone(),
        format!("{name}?mode=ro"),
        "file::memory:".into(),
    ] {
        match Database::open(&uri) {
            Err(Error::Open(why)) => assert!(why.contains("plain path"), "{why}"),
            other => panic!("{uri}: {other:?}"),
        }
    }
    // nothing was made at the path the URI names
    assert!(!f.0.exists());
    // a path with `file:` inside, not at the start, is a path (Windows forbids `:` in a name)
    if !cfg!(unix) {
        return;
    }
    let dir = std::env::temp_dir().join(format!("humemdb-test-{}-uri-dir", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let inner = dir.join("file:inner.db");
    let db = Database::open(&inner).unwrap();
    db.execute("CREATE TABLE t(x)", &[]).unwrap();
    assert!(inner.exists());
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_owned_transaction_moved_to_another_thread_takes_the_misuse_check_along() {
    let f = TempFile::new("moved");
    let db = Database::open(&f.0).unwrap();
    db.execute("CREATE TABLE t(x INTEGER)", &[]).unwrap();
    let tx = db.begin().unwrap();
    let (used, used_rx) = mpsc::channel();
    let (done, done_rx) = mpsc::channel();
    let db2 = db.clone();
    std::thread::spawn(move || {
        tx.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
        used.send(()).unwrap();
        // the writer is this thread's, through `tx`: a write on the `Database` must fail here,
        // not wait for itself
        let own = db2.execute("INSERT INTO t VALUES (2)", &[]);
        std::thread::sleep(Duration::from_millis(300));
        tx.commit().unwrap();
        done.send(own).unwrap();
    });
    used_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    // the thread that began it holds nothing now: its write waits for the commit
    let mine = db.execute("INSERT INTO t VALUES (3)", &[]);
    assert!(
        mine.is_ok(),
        "the thread that began the transaction: {mine:?}"
    );
    let own = done_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the thread that holds the transaction waited for itself");
    assert!(matches!(own, Err(Error::Misuse(_))), "{own:?}");
    assert_eq!(count(&db, "t"), Value::from(2));
}

#[test]
fn a_write_that_waits_for_a_block_that_does_not_end_fails_after_the_busy_timeout() {
    let f = TempFile::new("held");
    let db = Database::open(&f.0).unwrap();
    db.execute("CREATE TABLE t(x INTEGER)", &[]).unwrap();
    let tx = db.begin().unwrap();
    let (done, done_rx) = mpsc::channel();
    let db2 = db.clone();
    std::thread::spawn(move || {
        let start = Instant::now();
        let got = db2.execute("INSERT INTO t VALUES (1)", &[]);
        done.send((got, start.elapsed())).unwrap();
    });
    let (got, waited) = done_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the write waited for the block without end");
    match got {
        Err(Error::Busy(fix)) => assert!(fix.contains("end the block"), "{fix}"),
        other => panic!("{other:?}"),
    }
    assert!(waited >= humemdb::BUSY_TIMEOUT, "{waited:?}");
    // the block is still whole, and the writer is free after it
    tx.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
    tx.commit().unwrap();
    db.execute("INSERT INTO t VALUES (3)", &[]).unwrap();
    assert_eq!(count(&db, "t"), Value::from(2));
}

/// The first value of a query, or its error as text.
fn first(db: &Database, sql: &str) -> Result<Value, String> {
    let rows = db.query(sql, &[]).map_err(|e| e.to_string())?;
    Ok(rows.to_values()[0][0].clone())
}

#[test]
fn a_query_reads_a_temp_table_on_a_file_as_in_memory() {
    let file = TempFile::new("soundness-temp");
    for db in [
        Database::open_in_memory().unwrap(),
        Database::open(&file.0).unwrap(),
    ] {
        db.execute("CREATE TEMP TABLE scratch(x INTEGER)", &[])
            .unwrap();
        db.execute("INSERT INTO scratch VALUES (7)", &[]).unwrap();
        let got = first(&db, "SELECT x FROM scratch");
        assert_eq!(got, Ok(Value::from(7)), "file: {:?}", db.path());
    }
}

#[test]
fn a_temp_table_that_shadows_a_table_reads_the_same_on_a_file() {
    let file = TempFile::new("soundness-shadow");
    for db in [
        Database::open_in_memory().unwrap(),
        Database::open(&file.0).unwrap(),
    ] {
        db.execute_batch("CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('main')")
            .unwrap();
        db.execute_batch("CREATE TEMP TABLE t(v TEXT); INSERT INTO t VALUES ('temp')")
            .unwrap();
        // the writer resolves `t` to the temp table, so a read after the write must too
        let got = first(&db, "SELECT v FROM t");
        assert_eq!(got, Ok(Value::from("temp")), "file: {:?}", db.path());
        // once the temp table is dropped, `t` is the table again
        db.execute("DROP TABLE temp.t", &[]).unwrap();
        assert_eq!(first(&db, "SELECT v FROM t"), Ok(Value::from("main")));
    }
}

#[test]
fn a_query_of_last_insert_rowid_answers_for_the_writer_on_a_file() {
    let file = TempFile::new("soundness-rowid");
    for db in [
        Database::open_in_memory().unwrap(),
        Database::open(&file.0).unwrap(),
    ] {
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", &[])
            .unwrap();
        db.execute("INSERT INTO t VALUES (41, 'a')", &[]).unwrap();
        // the rowid of the insert is state of the writer, which a reader does not have
        let got = first(&db, "SELECT last_insert_rowid()");
        assert_eq!(got, Ok(Value::from(41)), "file: {:?}", db.path());
        db.execute("UPDATE t SET v = 'b'", &[]).unwrap();
        assert_eq!(first(&db, "SELECT changes()"), Ok(Value::from(1)));
        assert_eq!(first(&db, "select TOTAL_CHANGES() > 0"), Ok(Value::from(1)));
    }
}

#[test]
fn reads_go_back_to_the_readers_once_the_temp_objects_are_gone() {
    let file = TempFile::new("local-gone");
    let db = Database::open(&file.0).unwrap();
    db.execute("CREATE TEMP TABLE scratch(x INTEGER)", &[])
        .unwrap();
    // a read that needs the writer, from the thread that holds it, fails and names the fix
    let tx = db.begin().unwrap();
    match db.query("SELECT 1", &[]) {
        Err(Error::Misuse(fix)) => assert!(fix.contains("Transaction"), "{fix}"),
        other => panic!("{other:?}"),
    }
    tx.rollback().unwrap();
    db.execute("DROP TABLE scratch", &[]).unwrap();
    // no temp object is left: the read runs on a reader beside the block
    let tx = db.begin().unwrap();
    assert_eq!(first(&db, "SELECT 1"), Ok(Value::from(1)));
    tx.rollback().unwrap();
}

#[test]
fn an_attached_database_reads_the_same_on_a_file() {
    let file = TempFile::new("attach-main");
    let other = TempFile::new("attach-other");
    let db = Database::open(&file.0).unwrap();
    db.execute(
        "ATTACH DATABASE ?1 AS other",
        &[other.0.to_str().unwrap().into()],
    )
    .unwrap();
    db.execute_batch("CREATE TABLE other.t(x INTEGER); INSERT INTO other.t VALUES (5)")
        .unwrap();
    assert_eq!(first(&db, "SELECT x FROM other.t"), Ok(Value::from(5)));
    db.execute("DETACH DATABASE other", &[]).unwrap();
    assert!(first(&db, "SELECT x FROM other.t").is_err());
}

#[test]
fn foreign_keys_set_through_execute_reach_the_readers() {
    let file = TempFile::new("pragma-fk");
    let db = Database::open(&file.0).unwrap();
    let on = || first(&db, "SELECT foreign_keys FROM pragma_foreign_keys");
    assert_eq!(on(), Ok(Value::from(1)));
    db.execute("PRAGMA foreign_keys = OFF", &[]).unwrap();
    // a read on a reader takes the writer's setting
    assert_eq!(on(), Ok(Value::from(0)));
    db.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    assert_eq!(on(), Ok(Value::from(1)));
}

#[test]
fn settings_that_change_an_answer_reach_the_readers() {
    let file = TempFile::new("pragma-read-settings");
    let db = Database::open(&file.0).unwrap();
    db.execute_batch("CREATE TABLE t(label TEXT); INSERT INTO t VALUES ('apple')")
        .unwrap();
    // a second thread's reads run on readers
    let read = |sql: &str| {
        std::thread::scope(|s| {
            let found = s.spawn(|| {
                let by_query = db.query(sql, &[]).unwrap();
                assert_eq!(by_query.to_values(), db.read(sql, &[]).unwrap().to_values());
                by_query
            });
            found.join().unwrap()
        })
    };
    let like = "SELECT count(*) FROM t WHERE label LIKE 'A%'";
    assert_eq!(one(&db.query(like, &[]).unwrap()), Value::from(1));
    for (value, found) in [("ON", 0), ("OFF", 1), ("1", 0), ("no", 1), ("yes", 0)] {
        db.execute(&format!("PRAGMA case_sensitive_like = {value}"), &[])
            .unwrap();
        assert_eq!(one(&read(like)), Value::from(found), "{value}");
        assert_eq!(one(&db.query(like, &[]).unwrap()), Value::from(found));
        let block = db.read_transaction(|tx| tx.query(like, &[])).unwrap();
        assert_eq!(one(&block), Value::from(found), "{value}");
    }
    for (name, value) in [("reverse_unordered_selects", 1), ("trusted_schema", 0)] {
        let ask = format!("SELECT * FROM pragma_{name}");
        db.execute_batch(&format!("PRAGMA {name} = {value}"))
            .unwrap();
        assert_eq!(one(&read(&ask)), Value::from(value), "{name}");
        db.execute_batch(&format!("PRAGMA {name} = {}", 1 - value))
            .unwrap();
        assert_eq!(one(&read(&ask)), Value::from(1 - value), "{name}");
    }
    // the names of a result's columns
    let names = || read("SELECT label FROM t").columns.to_vec();
    assert_eq!(names(), ["label"]);
    db.execute_batch("PRAGMA short_column_names = OFF; PRAGMA full_column_names = ON")
        .unwrap();
    assert_eq!(names(), ["t.label"]);
    db.execute_batch("PRAGMA short_column_names = ON; PRAGMA full_column_names = OFF")
        .unwrap();
    assert_eq!(names(), ["label"]);
}

#[test]
fn pragmas_that_break_the_one_writer_are_refused() {
    let file = TempFile::new("pragma-refused");
    let db = Database::open(&file.0).unwrap();
    db.execute("CREATE TABLE t(x INTEGER)", &[]).unwrap();
    for sql in [
        "PRAGMA query_only = ON",
        "PRAGMA query_only(1)",
        "PRAGMA main.locking_mode = EXCLUSIVE",
        "PRAGMA journal_mode = DELETE",
    ] {
        match db.execute_batch(sql) {
            Err(Error::Misuse(fix)) => assert!(fix.contains("PRAGMA"), "{sql}: {fix}"),
            other => panic!("{sql}: {other:?}"),
        }
    }
    let refused = db.transaction(|tx| tx.execute("PRAGMA query_only = ON", &[]));
    assert!(matches!(refused, Err(Error::Misuse(_))), "{refused:?}");
    // settings that keep the design run, and the writer still writes
    db.execute_batch(
        "PRAGMA query_only = OFF; PRAGMA locking_mode = NORMAL; PRAGMA cache_size = 100",
    )
    .unwrap();
    db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    assert_eq!(first(&db, "PRAGMA journal_mode"), Ok(Value::from("wal")));
    assert_eq!(count(&db, "t"), Value::from(1));
}

// #161: the statements of `query` stay prepared, and the authorizer, which SQLite runs only when it
// prepares, decides what #176 needs. A text that ran before must still follow the rules.
#[test]
fn a_statement_run_again_follows_the_rules_of_its_first_run() {
    let file = TempFile::new("cached-again");
    for db in [
        Database::open_in_memory().unwrap(),
        Database::open(&file.0).unwrap(),
    ] {
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", &[])
            .unwrap();
        // the same text, run three times between writes: the rowid is the writer's each time
        for id in [10, 20, 30] {
            db.execute("INSERT INTO t VALUES (?1, 'x')", &[Value::from(id)])
                .unwrap();
            let got = first(&db, "SELECT last_insert_rowid()");
            assert_eq!(got, Ok(Value::from(id)), "file: {:?}", db.path());
        }
        // a read that ran on a reader before a temp table shadows its table must see the temp table
        db.execute("INSERT INTO t VALUES (1, 'main')", &[]).unwrap();
        let sql = "SELECT v FROM t WHERE id = 1";
        assert_eq!(first(&db, sql), Ok(Value::from("main")));
        assert_eq!(first(&db, sql), Ok(Value::from("main")));
        db.execute_batch("CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO temp.t VALUES (1, 'temp')")
            .unwrap();
        assert_eq!(
            first(&db, sql),
            Ok(Value::from("temp")),
            "file: {:?}",
            db.path()
        );
        db.execute("DROP TABLE temp.t", &[]).unwrap();
        assert_eq!(
            first(&db, sql),
            Ok(Value::from("main")),
            "file: {:?}",
            db.path()
        );
        // a change run again reports its own count
        for _ in 0..3 {
            let r = db
                .query("UPDATE t SET v = 'y' WHERE id < 100", &[])
                .unwrap();
            assert_eq!(r.changes, Some(4), "file: {:?}", db.path());
        }
    }
}

#[test]
fn a_cached_read_runs_as_one_statement_and_never_on_a_stale_mapping() {
    let f = TempFile::new("fast-read");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (p:person) WHERE p.id = $id RETURN p.name AS name";
    let ask = |db: &Database, id: i64| db.cypher(q, &[("id", Value::Integer(id))]).unwrap();
    // the first call compiles; the next ones find the program and run as one statement
    assert_eq!(one(&ask(&db, 1)), Value::from("Ada"));
    assert_eq!(db.cache_stats().fast_hits, 0);
    assert_eq!(one(&ask(&db, 2)), Value::from("Grace"));
    assert_eq!(one(&ask(&db, 1)), Value::from("Ada"));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.hits, s.fast_hits), (1, 2, 2), "{s:?}");
    // a write is not one read: it never takes this path
    let add = "CREATE (:person {id: $id, name: 'Linus'})";
    for id in [3, 4] {
        db.cypher(add, &[("id", Value::Integer(id))]).unwrap();
    }
    assert_eq!(db.cache_stats().fast_hits, 2);

    // another handle changes the schema under this one's cached program: the read that finds
    // the old program must not return what it computed, and compiles the statement again
    let other = Database::open(&f.0).unwrap();
    other
        .execute_batch("ALTER TABLE person RENAME COLUMN name TO full_name")
        .unwrap();
    let hits = db.cache_stats().fast_hits;
    // the mapping follows the renamed column: `name` is no property now, so the read returns
    // null, where the old program would have returned the name or an error from SQLite
    assert_eq!(one(&ask(&db, 1)), Value::Null);
    let s = db.cache_stats();
    assert_eq!(s.fast_hits, hits, "{s:?}");
    assert_eq!(s.misses, 3, "{s:?}");
}

#[test]
fn a_cached_read_that_would_succeed_on_a_stale_mapping_is_run_again() {
    let f = TempFile::new("fast-read-stale");
    let db = Database::open(&f.0).unwrap();
    let q = "MATCH (t:thing) RETURN count(t) AS c";
    for _ in 0..3 {
        assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(0));
    }
    assert_eq!(db.cache_stats().fast_hits, 2);
    // the label has no table when the program is compiled, so the program counts nothing, and
    // it runs without an error on any schema
    Database::open(&f.0)
        .unwrap()
        .execute_batch(
            "CREATE TABLE thing(id INTEGER PRIMARY KEY); INSERT INTO thing VALUES (1), (2);",
        )
        .unwrap();
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.fast_hits), (2, 2), "{s:?}");
    // and the new program is the one that runs as one statement from now on
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    assert_eq!(db.cache_stats().fast_hits, 3);
}

/// The cached read does not read the schema cookie itself: it asks the statement whether SQLite
/// prepared it again (#347). Each way that the schema can change under a cached program, between
/// two calls that run as one statement, must still be seen.
#[test]
fn a_cached_read_sees_a_schema_change_made_through_its_own_handle() {
    let f = TempFile::new("fast-read-own");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (p:person) WHERE p.id = $id RETURN p.name AS name";
    let ask = |id: i64| db.cypher(q, &[("id", Value::Integer(id))]).unwrap();
    for _ in 0..4 {
        assert_eq!(one(&ask(1)), Value::from("Ada"));
    }
    assert_eq!(db.cache_stats().fast_hits, 3);
    db.execute_batch("ALTER TABLE person RENAME COLUMN name TO full_name")
        .unwrap();
    assert_eq!(one(&ask(1)), Value::Null);
    // the change is read once, and the next calls run as one statement again
    let hits = db.cache_stats().fast_hits;
    for _ in 0..3 {
        assert_eq!(one(&ask(1)), Value::Null);
    }
    assert_eq!(db.cache_stats().fast_hits, hits + 3);
    // and a change back is seen too
    db.execute_batch("ALTER TABLE person RENAME COLUMN full_name TO name")
        .unwrap();
    assert_eq!(one(&ask(1)), Value::from("Ada"));
}

#[test]
fn a_cached_read_sees_a_schema_change_made_by_another_handle_on_every_call_in_between() {
    let f = TempFile::new("fast-read-handles");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let other = Database::open(&f.0).unwrap();
    let q = "MATCH (p:person) WHERE p.id = $id RETURN p.name AS name";
    let ask = |id: i64| db.cypher(q, &[("id", Value::Integer(id))]).unwrap();
    for round in 0..4 {
        for _ in 0..3 {
            assert_eq!(one(&ask(1)), Value::from("Ada"), "round {round}");
        }
        // a change that leaves this property in place: the program is stale all the same
        other
            .execute_batch(&format!("CREATE TABLE extra{round}(x INTEGER)"))
            .unwrap();
        assert_eq!(one(&ask(1)), Value::from("Ada"), "round {round}");
    }
    assert!(db.cache_stats().misses >= 5, "{:?}", db.cache_stats());
    other
        .execute_batch("ALTER TABLE person RENAME COLUMN name TO full_name")
        .unwrap();
    assert_eq!(one(&ask(1)), Value::Null);
}

#[test]
fn a_cached_read_sees_a_schema_change_made_by_another_process() {
    // the child half: the same test, run again by the parent with this variable set
    if let Ok(path) = std::env::var("HUMEMDB_CHILD_DDL") {
        let db = Database::open(&path).unwrap();
        db.execute_batch(
            "ALTER TABLE person ADD COLUMN age INTEGER; UPDATE person SET age = 36 WHERE id = 1;",
        )
        .unwrap();
        return;
    }
    let f = TempFile::new("fast-read-process");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (p:person) WHERE p.id = $id RETURN p.age AS age";
    let ask = |id: i64| db.cypher(q, &[("id", Value::Integer(id))]).unwrap();
    for _ in 0..4 {
        assert_eq!(one(&ask(1)), Value::Null);
    }
    assert_eq!(db.cache_stats().fast_hits, 3);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_cached_read_sees_a_schema_change_made_by_another_process",
            "--test-threads=1",
        ])
        .env("HUMEMDB_CHILD_DDL", &f.0)
        .status()
        .unwrap();
    assert!(status.success(), "the child process failed: {status}");
    assert_eq!(one(&ask(1)), Value::from(36));
}

#[test]
fn a_cached_read_over_no_table_follows_the_table_that_appears_and_goes() {
    let f = TempFile::new("fast-read-tableless");
    let db = Database::open(&f.0).unwrap();
    let other = Database::open(&f.0).unwrap();
    let q = "MATCH (t:thing) RETURN count(t) AS c";
    for _ in 0..3 {
        assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(0));
    }
    other
        .execute_batch("CREATE TABLE thing(id INTEGER PRIMARY KEY); INSERT INTO thing VALUES (1);")
        .unwrap();
    for _ in 0..3 {
        assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(1));
    }
    other.execute_batch("DROP TABLE thing").unwrap();
    for _ in 0..3 {
        assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(0));
    }
}

/// A program that still runs on the changed schema, and answers differently from a new one: the
/// property that was not a column when it was compiled is read as null by its SQL.
#[test]
fn a_cached_read_that_still_runs_after_a_column_appears_is_compiled_again() {
    let f = TempFile::new("fast-read-column");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let other = Database::open(&f.0).unwrap();
    let q = "MATCH (p:person) WHERE p.id = $id RETURN p.age AS age";
    let ask = |id: i64| db.cypher(q, &[("id", Value::Integer(id))]).unwrap();
    for _ in 0..4 {
        assert_eq!(one(&ask(1)), Value::Null);
    }
    assert_eq!(db.cache_stats().fast_hits, 3);
    // from another handle
    other
        .execute_batch(
            "ALTER TABLE person ADD COLUMN age INTEGER; UPDATE person SET age = 36 WHERE id = 1;",
        )
        .unwrap();
    assert_eq!(one(&ask(1)), Value::from(36));
    for _ in 0..3 {
        assert_eq!(one(&ask(1)), Value::from(36));
    }
    other
        .execute_batch("ALTER TABLE person DROP COLUMN age")
        .unwrap();
    assert_eq!(one(&ask(1)), Value::Null);
    for _ in 0..3 {
        assert_eq!(one(&ask(1)), Value::Null);
    }
}

/// Giving the capture up is a schema change of HumemDB's own, like its setup: the compiled program stays valid (#783).
#[cfg(feature = "analytics")]
#[test]
fn the_cache_survives_giving_the_capture_up() {
    let f = TempFile::new("cache-give-up");
    let db = Database::open(&f.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (p:person) RETURN count(p) AS c";
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let routed = db.cypher_on(q, &[], humemdb::Engine::DuckDb).unwrap();
    assert_eq!(one(&routed.rows), Value::from(2), "{}", routed.reason);
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let version = |db: &Database| one(&db.query("PRAGMA schema_version", &[]).unwrap());
    let before = version(&db);
    db.give_up_copy_capture().unwrap();
    assert_ne!(
        version(&db),
        before,
        "giving up is meant to move the schema version"
    );
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    // forced, it sets the capture up again, which is no reason to compile
    let again = db.cypher_on(q, &[], humemdb::Engine::DuckDb).unwrap();
    assert_eq!(again.engine, humemdb::Engine::DuckDb, "{}", again.reason);
    assert_eq!(one(&again.rows), Value::from(2), "{}", again.reason);
    assert_eq!(one(&db.cypher(q, &[]).unwrap()), Value::from(2));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.entries), (1, 1), "{s:?}");
}

#[test]
fn a_setting_applied_by_an_interrupted_statement_still_reaches_the_readers() {
    let file = TempFile::new("pragma-interrupted");
    let stop = Arc::new(AtomicBool::new(false));
    let asked = stop.clone();
    let mut options = Options::default();
    options.progress = Some(Progress {
        every: 1,
        check: Arc::new(move || asked.load(Ordering::Relaxed)),
    });
    let db = Database::open_with(&file.0, options).unwrap();
    db.execute_batch("CREATE TABLE t(label TEXT); INSERT INTO t VALUES ('apple')")
        .unwrap();
    // SQLite applies this one while it prepares, so the stop comes after it
    stop.store(true, Ordering::Relaxed);
    let ran = db.execute("PRAGMA case_sensitive_like = ON", &[]);
    stop.store(false, Ordering::Relaxed);
    let like = "SELECT count(*) FROM t WHERE label LIKE 'A%'";
    assert_eq!(
        one(&db.query(like, &[]).unwrap()),
        Value::from(0),
        "{ran:?}"
    );
    std::thread::scope(|s| {
        s.spawn(|| {
            assert_eq!(
                one(&db.query(like, &[]).unwrap()),
                Value::from(0),
                "{ran:?}"
            )
        });
    });
}
