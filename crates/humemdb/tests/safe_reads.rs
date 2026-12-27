//! A read that can never write, and `Options::restricted`, which forbids what reaches other files
//! or changes what other callers see (#997).

use humemdb::{Database, Error, Options, Value};

fn folder(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-safe-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn filled(db: Database) -> Database {
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT); \
         INSERT INTO person VALUES (1, 'Ada')",
    )
    .unwrap();
    db
}

fn restricted() -> Options {
    let mut options = Options::default();
    options.restricted = true;
    options
}

fn people(db: &Database) -> Vec<Vec<Value>> {
    db.query("SELECT id, name FROM person ORDER BY id", &[])
        .unwrap()
        .to_values()
}

const WRITES: [&str; 14] = [
    "INSERT INTO person VALUES (2, 'Alan')",
    "UPDATE person SET name = 'x'",
    "DELETE FROM person",
    "WITH x AS (SELECT 2) INSERT INTO person(id) SELECT * FROM x",
    "DROP TABLE person",
    "CREATE TABLE other(a)",
    "BEGIN",
    "COMMIT",
    "PRAGMA user_version = 7",
    "PRAGMA query_only = OFF",
    "ATTACH 'other.db' AS other",
    "VACUUM",
    "SELECT * FROM pragma_query_only(0)",
    "SELECT * FROM pragma_optimize",
];

#[test]
fn a_read_never_writes() {
    let dir = folder("reads");
    for db in [
        filled(Database::open_in_memory().unwrap()),
        filled(Database::open(dir.join("a.db")).unwrap()),
    ] {
        let before = people(&db);
        let version = db.query("PRAGMA user_version", &[]).unwrap().to_values();
        for sql in WRITES {
            // some are reads that change nothing: what matters is what is left behind
            let out = db.read(sql, &[]);
            if !sql.starts_with("SELECT") {
                assert!(out.is_err(), "{sql}");
            }
        }
        assert_eq!(people(&db), before);
        assert_eq!(
            db.query("PRAGMA user_version", &[]).unwrap().to_values(),
            version
        );
        assert_eq!(
            db.read("DELETE FROM person", &[]).unwrap_err().code(),
            "read_only"
        );
        for cypher in [
            "CREATE (:person {id: 3, name: 'x'})",
            "MATCH (p:person) SET p.name = 'x'",
            "MATCH (p:person) DETACH DELETE p",
            "MERGE (:person {id: 4})",
        ] {
            let e = db.read_cypher(cypher, &[]).unwrap_err();
            assert_eq!(e.code(), "read_only", "{cypher}: {e}");
        }
        assert_eq!(people(&db), before);
        assert_eq!(
            db.read("SELECT name FROM person", &[]).unwrap().to_values(),
            [[Value::Text("Ada".into())]]
        );
        assert_eq!(
            db.read_cypher("MATCH (p:person) RETURN p.name", &[])
                .unwrap()
                .len(),
            1
        );
        // the writer still writes after a read on it
        db.execute("INSERT INTO person VALUES (9, 'after')", &[])
            .unwrap();
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_read_on_the_writer_runs_there_however_large() {
    let dir = folder("large");
    let mut options = Options::default();
    options.readers = 0;
    let db = Database::open_with(dir.join("a.db"), options).unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY); \
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200000) \
         INSERT INTO person SELECT i FROM n",
    )
    .unwrap();
    for _ in 0..3 {
        let rows = db
            .read_cypher("MATCH (p:person) RETURN count(*)", &[])
            .unwrap();
        assert_eq!(rows.to_values(), [[Value::Integer(200_000)]]);
        let rows = db.read("SELECT count(*) FROM person", &[]).unwrap();
        assert_eq!(rows.to_values(), [[Value::Integer(200_000)]]);
    }
    let _ = std::fs::remove_dir_all(&dir);
    // a name that only contains the word is read by a reader, also while a block holds the writer
    let dir = folder("named");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute("CREATE TABLE exchanges(a)", &[]).unwrap();
    let block = db.begin().unwrap();
    db.read("SELECT * FROM exchanges", &[]).unwrap();
    drop(block);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_failed_statement_leaves_no_temporary_objects_behind() {
    let dir = folder("recheck");
    let db = filled(Database::open_with(dir.join("a.db"), restricted()).unwrap());
    db.transaction(|tx| {
        let twice = vec![vec![Value::Integer(5)], vec![Value::Integer(5)]];
        assert!(
            tx.query_many("INSERT INTO person(id) VALUES (?)", &twice)
                .is_err()
        );
        Ok(())
    })
    .unwrap();
    // refused if the handle took the failed look at its temp objects for a yes
    db.read_transaction(|tx| tx.query("SELECT 1", &[]).map(drop))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_restricted_database_reaches_no_other_file() {
    let dir = folder("restricted");
    let other = dir.join("other.db");
    let copy = dir.join("copy.db");
    let db = filled(Database::open_with(dir.join("a.db"), restricted()).unwrap());
    let refused = [
        format!("ATTACH '{}' AS other", other.display()),
        "ATTACH ':memory:' AS other".into(),
        "ATTACH '' AS other".into(),
        "DETACH other".into(),
        format!("VACUUM INTO '{}'", copy.display()),
        "VACUUM".into(),
        "CREATE TEMP TABLE t(a)".into(),
        "CREATE TABLE temp.t(a)".into(),
        "CREATE VIEW temp.v AS SELECT 1".into(),
        "CREATE TABLE temp.t AS SELECT 1 AS a".into(),
        "CREATE TEMP VIEW v AS SELECT 1".into(),
        "CREATE TEMP TRIGGER g AFTER INSERT ON person BEGIN SELECT 1; END".into(),
        "CREATE VIRTUAL TABLE temp.f USING fts5(a)".into(),
        "CREATE TEMP TABLE humemdb_held(a)".into(),
        "PRAGMA foreign_keys = OFF".into(),
        "PRAGMA journal_mode = DELETE".into(),
        "PRAGMA synchronous = OFF".into(),
        "PRAGMA writable_schema = ON".into(),
        "PRAGMA temp_store_directory = '/tmp'".into(),
        "PRAGMA database_list".into(),
        "PRAGMA cache_size = 1".into(),
        "SELECT * FROM pragma_database_list".into(),
    ];
    for sql in &refused {
        let calls: [Error; 3] = [
            db.execute(sql, &[]).expect_err(sql),
            db.query(sql, &[]).expect_err(sql),
            db.execute_batch(sql).expect_err(sql),
        ];
        for e in calls {
            assert_eq!(e.code(), "forbidden", "{sql}: {e}");
        }
        assert!(db.read(sql, &[]).is_err(), "{sql}");
        let inside = db.transaction(|tx| tx.execute(sql, &[])).unwrap_err();
        // SQLite itself refuses VACUUM in a transaction, before the authorizer is asked
        if !sql.starts_with("VACUUM") {
            assert_eq!(inside.code(), "forbidden", "{sql}: {inside}");
        }
        assert!(
            db.read_transaction(|tx| tx.query(sql, &[])).is_err(),
            "{sql}"
        );
    }
    // reading a setting is fine
    for name in ["synchronous", "secure_delete", "cache_size", "busy_timeout"] {
        let read = db.query(&format!("PRAGMA {name}"), &[]).unwrap();
        assert_eq!(read.len(), 1, "{name}");
    }
    // in the middle of a script, the script fails at it, and what ran before it stays
    let script = "INSERT INTO person VALUES (5, 'e'); ATTACH 'x.db' AS x";
    assert!(db.execute_batch(script).is_err());
    let load = db
        .query("SELECT load_extension('anything')", &[])
        .unwrap_err();
    assert_eq!(load.code(), "forbidden", "{load}");
    // the tables that hold a full-text index are written by the index only
    db.execute_batch("CREATE VIRTUAL TABLE f USING fts5(x); INSERT INTO f VALUES ('tea')")
        .unwrap();
    let shadow = db
        .execute("UPDATE f_data SET block = x'00'", &[])
        .unwrap_err();
    assert!(shadow.to_string().contains("f_data"), "{shadow}");
    // one statement does not make a value of a billion bytes
    for sql in [
        "SELECT length(zeroblob(200000000) || 'x')",
        "SELECT length(printf('%200000000d', 1))",
    ] {
        let long = db.query(sql, &[]).unwrap_err();
        assert!(long.to_string().contains("too big"), "{sql}: {long}");
    }
    assert!(!other.exists() && !copy.exists() && !dir.join("x.db").exists());
    // Cypher has no form for any of these
    for cypher in ["ATTACH DATABASE 'x.db' AS x", "PRAGMA user_version"] {
        assert!(db.cypher(cypher, &[]).is_err(), "{cypher}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// The function takes an address, and gives one, where its argument is a parameter.
#[test]
fn no_database_takes_fts3_tokenizer() {
    let name = Value::from("simple");
    for options in [restricted(), Options::default()] {
        let db = Database::open_in_memory_with(options).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE f USING fts3(x, tokenize=porter)")
            .unwrap();
        for (sql, params) in [
            ("SELECT fts3_tokenizer('simple')", vec![]),
            ("SELECT FTS3_Tokenizer(?1)", vec![name.clone()]),
            (
                "SELECT fts3_tokenizer(?1, ?2)",
                vec![name.clone(), Value::Blob(vec![0; 8])],
            ),
            (
                "SELECT 1 FROM f WHERE \"fts3_tokenizer\"(?1) IS NULL",
                vec![name.clone()],
            ),
        ] {
            for error in [
                db.query(sql, &params).unwrap_err(),
                db.read(sql, &params).unwrap_err(),
            ] {
                assert_eq!(error.code(), "forbidden", "{sql}: {error}");
                assert!(error.fix().is_some(), "{sql}");
            }
        }
    }
}

#[test]
fn a_restricted_database_still_works() {
    let dir = folder("works");
    for db in [
        Database::open_in_memory_with(restricted()).unwrap(),
        Database::open_with(dir.join("a.db"), restricted()).unwrap(),
    ] {
        let db = filled(db);
        db.execute_batch(
            "CREATE TABLE knows(a INTEGER REFERENCES person(id), b INTEGER REFERENCES person(id), \
             PRIMARY KEY (a, b)); \
             CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT, v BLOB); \
             CREATE VIRTUAL TABLE words USING fts5(body); \
             CREATE VIEW names AS SELECT name FROM person",
        )
        .unwrap();
        db.cypher("CREATE (:person {id: 2, name: 'Alan'})", &[])
            .unwrap();
        db.cypher(
            "MATCH (a:person {id: 1}), (b:person {id: 2}) MERGE (a)-[:knows]->(b)",
            &[],
        )
        .unwrap();
        db.cypher("MERGE (p:person {id: 3}) SET p.name = 'G'", &[])
            .unwrap();
        db.cypher("MATCH (p:person {id: 3}) DETACH DELETE p", &[])
            .unwrap();
        db.execute("INSERT INTO words VALUES ('likes tea')", &[])
            .unwrap();
        db.query("SELECT * FROM words WHERE words MATCH 'tea'", &[])
            .unwrap();
        db.execute(
            "INSERT INTO note VALUES (1, 'a', vector_from_json('[1, 0]'))",
            &[],
        )
        .unwrap();
        db.execute(
            "CREATE VECTOR INDEX nv ON note(v) WITH (dimensions = 2)",
            &[],
        )
        .unwrap();
        db.query(
            "SELECT id FROM note ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 1",
            &[],
        )
        .unwrap();
        db.cypher("CREATE NODE TABLE city(id INT64 PRIMARY KEY)", &[])
            .unwrap();
        for sql in [
            "PRAGMA table_info(person)",
            "SELECT name FROM pragma_table_info('person')",
            "PRAGMA foreign_keys",
            "PRAGMA journal_mode",
            "PRAGMA integrity_check",
            "PRAGMA user_version = 3",
            "PRAGMA user_version",
        ] {
            db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        // the temporary tables that a Cypher write leaves behind take no other name
        for write in [
            "MATCH (p:person) WITH p SET p.name = p.name RETURN p.id",
            "MATCH (p:person) OPTIONAL MATCH (p)-[r:knows]->(q) SET p.name = p.name RETURN q.id",
        ] {
            db.cypher(write, &[])
                .unwrap_or_else(|e| panic!("{write}: {e}"));
        }
        let mut forbidden = 0;
        for held in ["humemdb_held", "humemdb_gone", "humemdb_carried"] {
            let sql = format!("ALTER TABLE temp.{held} RENAME TO person_too");
            let refused = db.execute(&sql, &[]).expect_err(&sql);
            forbidden += usize::from(refused.code() == "forbidden");
        }
        assert!(forbidden > 0, "no temporary table of a Cypher write to try");
        // and the same harmless reads through the read that never writes
        for sql in [
            "PRAGMA table_info(person)",
            "PRAGMA table_list",
            "SELECT name FROM pragma_table_info('person')",
            "SELECT name FROM pragma_table_list",
            "PRAGMA user_version",
            "PRAGMA journal_mode",
            "PRAGMA foreign_keys",
            "PRAGMA integrity_check",
            "EXPLAIN QUERY PLAN SELECT * FROM person WHERE id = last_insert_rowid()",
            "SELECT changes()",
            "SELECT total_changes()",
            "SELECT last_insert_rowid()",
        ] {
            db.read(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        db.execute("INSERT INTO note(id, body) VALUES (2, 'b')", &[])
            .unwrap();
        // nothing that changes a setting or the file passes as one of them
        for sql in [
            "PRAGMA user_version = 9",
            "PRAGMA foreign_keys = OFF",
            "PRAGMA journal_mode = DELETE",
            "PRAGMA wal_checkpoint",
            "ATTACH 'changes.db' AS changes",
            "WITH changes AS (SELECT 1) DELETE FROM note",
        ] {
            db.read(sql, &[]).expect_err(sql);
        }
        assert_eq!(
            db.query("PRAGMA user_version", &[]).unwrap(),
            db.read("PRAGMA user_version", &[]).unwrap()
        );
        for sql in ["SELECT changes()", "SELECT last_insert_rowid()"] {
            assert_eq!(
                db.read(sql, &[]).unwrap(),
                db.query(sql, &[]).unwrap(),
                "{sql}"
            );
        }
        db.transaction(|tx| tx.execute("DELETE FROM note", &[]))
            .unwrap();
        assert_eq!(people(&db).len(), 2);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(feature = "analytics")]
#[test]
fn a_read_that_duckdb_runs_keeps_the_rules() {
    use humemdb::Engine;
    let dir = folder("duck");
    let db = Database::open_with(dir.join("a.db"), restricted()).unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, g INTEGER); \
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5000) \
         INSERT INTO t SELECT i, i % 7 FROM n",
    )
    .unwrap();
    let grouped = "SELECT g, count(*) FROM t GROUP BY g ORDER BY g";
    let routed = db.query_on(grouped, &[], Engine::DuckDb).unwrap();
    assert_eq!(routed.engine, Engine::DuckDb, "{}", routed.reason);
    assert_eq!(
        db.read(grouped, &[]).unwrap().to_values(),
        routed.rows.to_values()
    );
    let secret = dir.join("secret.csv");
    std::fs::write(&secret, "a\n1\n").unwrap();
    for sql in [
        format!("SELECT * FROM read_csv('{}')", secret.display()),
        format!("SELECT * FROM '{}'", secret.display()),
    ] {
        assert!(db.read(&sql, &[]).is_err(), "{sql}");
        assert!(db.query_on(&sql, &[], Engine::DuckDb).is_err(), "{sql}");
    }
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_table_made_in_temp_by_name_is_read_where_it_is() {
    let dir = folder("temp-by-name");
    let db = filled(Database::open(dir.join("a.db")).unwrap());
    db.execute("CREATE TABLE temp.only_here(a)", &[]).unwrap();
    db.execute("INSERT INTO only_here VALUES (1)", &[]).unwrap();
    assert_eq!(db.query("SELECT a FROM only_here", &[]).unwrap().len(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

/// A vector index with a graph (256 different vectors and more) is written and searched in a
/// restricted database, and by a read that the writer runs with writes switched off.
#[test]
fn a_vector_index_works_restricted_and_in_a_read_on_the_writer() {
    for restricted in [true, false] {
        let dir = std::env::temp_dir().join(format!(
            "humemdb-safe-vector-{restricted}-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut options = humemdb::Options::default();
        options.restricted = restricted;
        let db = Database::open_with(dir.join("v.db"), options).unwrap();
        db.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, v BLOB)", &[])
            .unwrap();
        db.execute(
            "CREATE VECTOR INDEX nv ON note(v) WITH (dimensions = 2)",
            &[],
        )
        .unwrap();
        db.transaction(|tx| {
            for i in 0..300 {
                tx.execute(
                    "INSERT INTO note VALUES (?1, vector_from_json(?2))",
                    &[Value::Integer(i), Value::Text(format!("[{i}, 1]"))],
                )?;
            }
            Ok(())
        })
        .unwrap();
        // a temporary table sends the reads to the writer
        if !restricted {
            db.execute("CREATE TEMP TABLE scratch(x)", &[]).unwrap();
        }
        let sql = "SELECT id FROM note ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 3";
        assert_eq!(db.read(sql, &[]).unwrap().len(), 3, "{restricted}");
        let joined = "SELECT a.id FROM note a JOIN note b ON b.id = a.id \
                      ORDER BY vector_distance(a.v, '[1, 0]', 'cosine') LIMIT 3";
        assert_eq!(db.read(joined, &[]).unwrap().len(), 3, "{restricted}");
        let search = "CALL db.index.vector.queryNodes('nv', 3, [1.0, 0.0]) YIELD node \
                      RETURN node.id AS id";
        assert_eq!(
            db.read_cypher(search, &[]).unwrap().len(),
            3,
            "{restricted}"
        );
        // and the next write still goes into the graph
        db.execute(
            "INSERT INTO note VALUES (900, vector_from_json('[3, 3]'))",
            &[],
        )
        .unwrap();
        db.execute("ALTER TABLE note RENAME TO memo", &[]).unwrap();
        db.cypher("DROP INDEX nv", &[]).unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A statement that a connection keeps is prepared again when a view of it changes, and may then
/// ask for the state of the connection.
#[test]
fn a_view_that_comes_to_ask_for_the_writers_state_is_answered_by_the_writer() {
    let dir = std::env::temp_dir().join(format!("humemdb-safe-view-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("v.db")).unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    db.execute("CREATE VIEW v AS SELECT 0 AS n", &[]).unwrap();
    let sql = "SELECT n FROM v";
    for _ in 0..3 {
        assert_eq!(
            db.read(sql, &[]).unwrap().to_values()[0][0],
            Value::Integer(0)
        );
    }
    db.execute_batch("DROP VIEW v; CREATE VIEW v AS SELECT last_insert_rowid() AS n")
        .unwrap();
    db.execute("INSERT INTO t VALUES (77)", &[]).unwrap();
    for rows in [db.read(sql, &[]), db.query(sql, &[])] {
        assert_eq!(rows.unwrap().to_values()[0][0], Value::Integer(77));
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A setting is each connection's own: a read says the writer's, which `execute` set.
#[test]
fn a_read_of_a_setting_is_the_writers() {
    let dir = std::env::temp_dir().join(format!("humemdb-safe-setting-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("s.db")).unwrap();
    db.execute("PRAGMA cache_size = 100", &[]).unwrap();
    for read in [
        "PRAGMA cache_size",
        "/* table_info */ pragma/* index_list */main . cache_size -- quick_check",
    ] {
        assert_eq!(
            db.read(read, &[]).unwrap().to_values(),
            vec![vec![Value::Integer(100)]],
            "{read}"
        );
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn deferred_foreign_keys_hold_for_one_transaction_only() {
    let dir = std::env::temp_dir().join(format!("humemdb-defer-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut options = Options::default();
    options.restricted = true;
    let db = Database::open_with(dir.join("a.db"), options).unwrap();
    db.execute_batch(
        "CREATE TABLE a(id INTEGER PRIMARY KEY); CREATE TABLE b(a INTEGER REFERENCES a)",
    )
    .unwrap();
    let defer = "PRAGMA defer_foreign_keys = ON";
    let refused = db.query(defer, &[]);
    assert!(matches!(refused, Err(Error::Forbidden(_))), "{refused:?}");
    // the row that the key names comes later in the same transaction
    db.transaction(|tx| {
        tx.query(defer, &[])?;
        tx.query("INSERT INTO b VALUES (1)", &[])?;
        tx.query("INSERT INTO a VALUES (1)", &[])
    })
    .unwrap();
    let late = db.transaction(|tx| {
        tx.query("INSERT INTO b VALUES (2)", &[])?;
        tx.query("INSERT INTO a VALUES (2)", &[])
    });
    assert!(late.is_err());
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
