//! What the schema commands create (#112, #119): the record of HumemDB's own objects, `DROP` of
//! exactly those, full-text and vector indexes that `CREATE FULLTEXT INDEX` and `CREATE VECTOR
//! INDEX` build over the mapped table and keep in sync with triggers, and what those triggers
//! cost on inserts.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::time::Instant;

use humemdb_conformance::cypher::{Compiler, adapt, read_record};
use humemdb_conformance::{Response, Suite};
use rusqlite::Connection;
use serde_json::{Value, json};

fn fixture() -> (Connection, Value) {
    let suite = Suite::load("search").unwrap();
    let f = &suite.fixtures["memory"];
    (f.open().unwrap(), f.mapping.clone())
}

/// Compile and run `q` as a caller does: the record read into the mapping first.
fn run(db: &Connection, m: &Value, q: &str, params: Value) -> Response {
    let mut ad = adapt(m);
    ad.mapping.record(read_record(db).unwrap());
    Compiler.answer(q, &params, &ad, db)
}

fn ok(r: Response) {
    assert!(
        matches!(&r, Response::Rows { rows, .. } if rows.is_empty()),
        "{r:?}"
    );
}

fn rows(r: &Response) -> Vec<Vec<Value>> {
    match r {
        Response::Rows { rows, .. } => rows.clone(),
        other => panic!("{other:?}"),
    }
}

fn ids(r: &Response) -> Vec<i64> {
    rows(r).iter().map(|r| r[0].as_i64().unwrap()).collect()
}

fn objects(db: &Connection, like: &str) -> BTreeSet<String> {
    let mut st = db
        .prepare("SELECT name FROM sqlite_schema WHERE name LIKE ?1 ESCAPE '\\' AND name NOT LIKE '%\\_data' ESCAPE '\\' AND name NOT LIKE '%\\_idx' ESCAPE '\\' AND name NOT LIKE '%\\_docsize' ESCAPE '\\' AND name NOT LIKE '%\\_config' ESCAPE '\\'")
        .unwrap();
    st.query_map([like], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

const CREATE_FT: &str =
    "CREATE FULLTEXT INDEX created_text IF NOT EXISTS FOR (m:Memory) ON EACH [m.text]";
const FT: &str = "CALL db.index.fulltext.queryNodes($i, $q) YIELD node, score RETURN node.id AS id, score ORDER BY score DESC";

/// The hand-made FTS5 table of the fixture, rebuilt from the table: what the created index must
/// hold after any writes.
fn reference_ft(db: &Connection, m: &Value, q: &str) -> Vec<Vec<Value>> {
    db.execute_batch("INSERT INTO memory_text(memory_text) VALUES('rebuild')")
        .unwrap();
    let ft = FT.replace("$i", "'memory_text'");
    rows(&run(db, m, &ft, json!({ "q": q })))
}

#[test]
fn a_created_full_text_index_follows_inserts_updates_and_deletes() {
    let (db, m) = fixture();
    // the reference table takes the tokenizer a created index has by default (#620)
    db.execute_batch(
        "DROP TABLE memory_text;
         CREATE VIRTUAL TABLE memory_text USING fts5(text, content='memory', content_rowid='id', tokenize='porter unicode61');",
    )
    .unwrap();
    ok(run(&db, &m, CREATE_FT, json!({})));
    let ft = FT.replace("$i", "'created_text'");
    for q in ["database", "sqlite", "train"] {
        assert_eq!(
            rows(&run(&db, &m, &ft, json!({ "q": q }))),
            reference_ft(&db, &m, q),
            "{q}"
        );
    }
    db.execute_batch(
        "INSERT INTO memory(id, text, kind, topic_id, embedding) VALUES (40, 'a database of trains', 'fact', 1, vector_from_json('[0, 0, 0, 1]'));
         UPDATE memory SET text = 'nothing here' WHERE id = 1;
         DELETE FROM memory WHERE id = 2;",
    )
    .unwrap();
    for q in ["database", "sqlite", "train"] {
        assert_eq!(
            rows(&run(&db, &m, &ft, json!({ "q": q }))),
            reference_ft(&db, &m, q),
            "{q}"
        );
    }
    assert!(ids(&run(&db, &m, &ft, json!({"q": "trains"}))).contains(&40));
    // a second CREATE changes nothing and does not fill the table again
    ok(run(&db, &m, CREATE_FT, json!({})));
    assert_eq!(
        rows(&run(&db, &m, &ft, json!({"q": "database"}))),
        reference_ft(&db, &m, "database")
    );
    // the CJK analyzer is FTS5's trigram tokenizer
    ok(run(
        &db,
        &m,
        "CREATE FULLTEXT INDEX created_cjk IF NOT EXISTS FOR (m:Memory) ON EACH [m.text, m.kind] OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}",
        json!({}),
    ));
    let cjk =
        "CALL db.index.fulltext.queryNodes('created_cjk', $q) YIELD node RETURN node.id AS id";
    let got: BTreeSet<i64> = ids(&run(&db, &m, cjk, json!({"q": "北京"})))
        .into_iter()
        .collect();
    assert_eq!(got, BTreeSet::from([8, 9]));
}

#[test]
fn a_created_full_text_index_stems_by_default_and_records_its_tokenizer() {
    let (db, m) = fixture();
    db.execute_batch(
        "INSERT INTO memory(id, text, kind, topic_id, embedding) VALUES (50, 'she was running home', 'fact', 1, vector_from_json('[0, 0, 0, 1]'));",
    )
    .unwrap();
    ok(run(&db, &m, CREATE_FT, json!({})));
    let ft = FT.replace("$i", "'created_text'");
    // `run` matches `running` (and `runs`) only when the tokenizer stems
    assert!(ids(&run(&db, &m, &ft, json!({"q": "run"}))).contains(&50));
    // the catalog names the tokenizer in use
    let tokenizer: String = db
        .query_row(
            "SELECT tokenizer FROM humemdb_objects WHERE name = 'created_text' AND type = 'table'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tokenizer, "porter unicode61");
    let sql: String = db
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name = 'humemdb_fts_created_text'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(sql.contains("tokenize='porter unicode61'"), "{sql}");
}

#[test]
fn a_created_vector_index_follows_writes_and_refuses_other_dimensions() {
    let (db, m) = fixture();
    let create = "CREATE VECTOR INDEX created_embedding IF NOT EXISTS FOR (m:Memory) ON m.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}";
    ok(run(&db, &m, create, json!({})));
    let q = "CALL db.index.vector.queryNodes('created_embedding', $k, $e) YIELD node, score RETURN node.id AS id, score ORDER BY score DESC, id";
    let exact = |db: &Connection, e: &str, k: i64| -> Vec<i64> {
        let mut st = db
            .prepare(
                "SELECT id FROM memory WHERE length(embedding) = 16 ORDER BY vector_distance(embedding, ?1, 'cosine'), id LIMIT ?2",
            )
            .unwrap();
        st.query_map(rusqlite::params![e, k], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let e = "[1.0, 0.5, 0.0, 0.25]";
    let e_json: Value = serde_json::from_str(e).unwrap();
    assert_eq!(
        ids(&run(&db, &m, q, json!({"k": 5, "e": e_json}))),
        exact(&db, e, 5)
    );
    db.execute_batch(
        "INSERT INTO memory(id, text, kind, topic_id, embedding) VALUES (40, 'new', 'fact', 1, vector_from_json('[1.0, 0.5, 0.0, 0.26]'));
         UPDATE memory SET embedding = vector_from_json('[-1.0, -0.5, 0.0, -0.25]') WHERE id = 1;
         DELETE FROM memory WHERE id = 2;",
    )
    .unwrap();
    let got = ids(&run(&db, &m, q, json!({"k": 20, "e": e_json})));
    assert_eq!(got, exact(&db, e, 20));
    assert_eq!(got[0], 40);
    assert!(!got.contains(&2));
    // a vector of another length, and a value that is not a blob, are refused
    for bad in [
        "vector_from_json('[1.0, 0.5, 0.0]')",
        "'[1.0, 0.5, 0.0, 0.0]'",
    ] {
        let sql = format!(
            "INSERT INTO memory(id, text, kind, topic_id, embedding) VALUES (41, 'bad', 'fact', 1, {bad})"
        );
        let err = db.execute_batch(&sql).unwrap_err().to_string();
        assert!(err.contains("vector_from_json"), "{err}");
    }
    // euclidean
    ok(run(
        &db,
        &m,
        "CREATE VECTOR INDEX created_l2 IF NOT EXISTS FOR (m:Memory) ON (m.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'euclidean'}}",
        json!({}),
    ));
    let rec = read_record(&db).unwrap();
    let l2 = rec
        .iter()
        .find(|r| r.name == "created_l2" && r.object_type == "table")
        .unwrap();
    assert_eq!(l2.similarity.as_deref(), Some("euclidean"));
    let q2 = "CALL db.index.vector.queryNodes('created_l2', 3, $e) YIELD node, score RETURN node.id AS id ORDER BY score DESC, id";
    let mut st = db
        .prepare("SELECT id FROM memory WHERE length(embedding) = 16 ORDER BY vector_distance(embedding, ?1, 'l2'), id LIMIT 3")
        .unwrap();
    let want: Vec<i64> = st
        .query_map([e], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(ids(&run(&db, &m, q2, json!({"e": e_json}))), want);
}

#[test]
fn a_created_float16_index_is_searched_and_compared_as_a_list() {
    let (db, mut m) = fixture();
    // the fixture has a float32 index on the column, and a column holds vectors of one type
    for s in adapt(&m).mapping.search {
        if s.columns == ["embedding"] {
            humemdb_vector::drop_index(&db, &s.search_table).unwrap();
        }
    }
    m["search"] = json!([]);
    let create = |t: &str| {
        format!(
            "CREATE VECTOR INDEX half IF NOT EXISTS FOR (m:Memory) ON m.embedding OPTIONS {{indexConfig: {{`vector.dimensions`: 4, `vector.type`: '{t}'}}}}"
        )
    };
    let refused = |q: &str| match run(&db, &m, q, json!({})) {
        Response::Refused { fix, .. } => fix,
        other => panic!("{other:?}"),
    };
    assert!(refused(&create("int8")).contains("'float32', the default, or 'float16'"));
    let fix = refused(&create("float16"));
    let convert = "UPDATE \"memory\" SET \"embedding\" = vector16(\"embedding\")";
    assert!(
        fix.contains("float32 vectors") && fix.contains(convert),
        "{fix}"
    );
    db.execute_batch(convert).unwrap();
    ok(run(&db, &m, &create("FLOAT16"), json!({})));
    // the writes of Cypher, which convert by themselves, are in humemdb/tests/vector_float16.rs
    db.execute(
        "UPDATE memory SET embedding = vector16('[0.1, 0, 0, -1]') WHERE id = 1",
        [],
    )
    .unwrap();
    let bytes: Vec<u8> = db
        .query_row("SELECT embedding FROM memory WHERE id = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(bytes, [0x66, 0x2e, 0, 0, 0, 0, 0, 0xbc, 5]);
    let near = "CALL db.index.vector.queryNodes('half', 1, $v) YIELD node RETURN node.id AS id";
    assert_eq!(
        ids(&run(&db, &m, near, json!({"v": [0.1, 0.0, 0.0, -1.0]}))),
        [1]
    );
    // the same list is found equal
    let equal = "MATCH (m:Memory) WHERE m.embedding = $v RETURN m.id AS id";
    assert_eq!(
        ids(&run(&db, &m, equal, json!({"v": [0.1, 0, 0, -1]}))),
        [1]
    );
}

#[test]
fn drop_removes_exactly_what_was_recorded() {
    let (db, m) = fixture();
    ok(run(&db, &m, CREATE_FT, json!({})));
    ok(run(
        &db,
        &m,
        "CREATE VECTOR INDEX created_embedding IF NOT EXISTS FOR (m:Memory) ON m.embedding",
        json!({}),
    ));
    ok(run(
        &db,
        &m,
        "CREATE INDEX memory_kind IF NOT EXISTS FOR (m:Memory) ON (m.kind)",
        json!({}),
    ));
    assert_eq!(
        objects(&db, "humemdb\\_fts\\_created\\_text%"),
        BTreeSet::from([
            "humemdb_fts_created_text".to_owned(),
            "humemdb_fts_created_text_delete".to_owned(),
            "humemdb_fts_created_text_insert".to_owned(),
            "humemdb_fts_created_text_update".to_owned(),
        ])
    );
    assert_eq!(read_record(&db).unwrap().len(), 9);
    ok(run(&db, &m, "DROP INDEX created_text", json!({})));
    assert!(objects(&db, "humemdb\\_fts%").is_empty());
    ok(run(
        &db,
        &m,
        "DROP INDEX created_embedding IF EXISTS",
        json!({}),
    ));
    assert!(objects(&db, "humemdb\\_vector\\_created%").is_empty());
    ok(run(&db, &m, "DROP INDEX memory_kind", json!({})));
    assert!(objects(&db, "memory\\_kind").is_empty());
    assert!(read_record(&db).unwrap().is_empty());
    // writes work without the triggers, and a search of a dropped index fails as in Neo4j
    db.execute_batch("INSERT INTO memory(id, text, kind, topic_id, embedding) VALUES (40, 'x', 'fact', 1, vector_from_json('[0, 0, 0, 1]'))")
        .unwrap();
    let r = run(
        &db,
        &m,
        &FT.replace("$i", "'created_text'"),
        json!({"q": "x"}),
    );
    assert!(
        matches!(&r, Response::Error { class, .. } if class == "ProcedureCallFailed"),
        "{r:?}"
    );
    // missing names: Neo4j's error, or nothing with IF EXISTS
    let r = run(&db, &m, "DROP INDEX created_text", json!({}));
    assert!(
        matches!(&r, Response::Error { class, .. } if class == "IndexDropFailed"),
        "{r:?}"
    );
    let r = run(&db, &m, "DROP CONSTRAINT created_text", json!({}));
    assert!(
        matches!(&r, Response::Error { class, .. } if class == "ConstraintDropFailed"),
        "{r:?}"
    );
    ok(run(
        &db,
        &m,
        "DROP CONSTRAINT created_text IF EXISTS",
        json!({}),
    ));
    // an index and a constraint are dropped by their own command only
    ok(run(
        &db,
        &m,
        "CREATE CONSTRAINT memory_id IF NOT EXISTS FOR (m:Memory) REQUIRE m.id IS UNIQUE",
        json!({}),
    ));
    let r = run(&db, &m, "DROP INDEX memory_id", json!({}));
    assert!(
        matches!(&r, Response::Error { class, .. } if class == "IndexDropFailed"),
        "{r:?}"
    );
    ok(run(&db, &m, "DROP CONSTRAINT memory_id", json!({})));
    assert!(objects(&db, "memory\\_id").is_empty());
}

#[test]
fn the_users_own_indexes_are_never_dropped_or_recorded() {
    let (db, m) = fixture();
    db.execute_batch("CREATE INDEX memory_kind ON memory(kind)")
        .unwrap();
    // the same name in a CREATE: SQLite's IF NOT EXISTS keeps the user's index, unrecorded
    ok(run(
        &db,
        &m,
        "CREATE INDEX memory_kind IF NOT EXISTS FOR (m:Memory) ON (m.kind)",
        json!({}),
    ));
    assert!(read_record(&db).unwrap().is_empty());
    for q in [
        "DROP INDEX memory_kind",
        "DROP INDEX memory_kind IF EXISTS",
        "DROP CONSTRAINT memory_kind",
    ] {
        let r = run(&db, &m, q, json!({}));
        assert!(
            matches!(&r, Response::Refused { feature, fix } if feature == "schema.drop.user" && fix.contains("drop it in SQL")),
            "{q}: {r:?}"
        );
    }
    // the fixture's own FTS5 table is the user's too
    let r = run(&db, &m, "DROP INDEX memory_text", json!({}));
    assert!(
        matches!(&r, Response::Refused { feature, .. } if feature == "schema.drop.user"),
        "{r:?}"
    );
    assert_eq!(objects(&db, "memory\\_kind").len(), 1);
}

#[test]
fn a_vector_index_without_its_functions_names_the_fix() {
    let db = Connection::open_in_memory().unwrap();
    // a connection of HumemDB has the functions that the compiled SQL calls (functions.rs)
    humemdb_conformance::register_functions(&db).unwrap();
    let (_, m) = fixture();
    db.execute_batch(
        "CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE memory(id INTEGER PRIMARY KEY, text TEXT NOT NULL, kind TEXT NOT NULL, topic_id INTEGER NOT NULL REFERENCES topic(id), embedding BLOB NOT NULL);",
    )
    .unwrap();
    let r = run(
        &db,
        &m,
        "CREATE VECTOR INDEX v IF NOT EXISTS FOR (m:Memory) ON m.embedding",
        json!({}),
    );
    assert!(
        matches!(&r, Response::Refused { feature, fix } if feature == "schema.index.vector_fulltext" && fix.contains("humemdb_vector::register")),
        "{r:?}"
    );
    assert!(read_record(&db).unwrap().is_empty());
    // on an empty table both kinds are created, and the first rows are found
    humemdb_vector::register(&db, humemdb_vector::COMPARE_UP_TO).unwrap();
    ok(run(
        &db,
        &m,
        "CREATE VECTOR INDEX v IF NOT EXISTS FOR (m:Memory) ON m.embedding OPTIONS {indexConfig: {`vector.dimensions`: 2}}",
        json!({}),
    ));
    ok(run(
        &db,
        &m,
        "CREATE FULLTEXT INDEX f IF NOT EXISTS FOR (m:Memory) ON EACH [m.text]",
        json!({}),
    ));
    db.execute_batch(
        "INSERT INTO topic VALUES (1, 't');
         INSERT INTO memory VALUES (1, 'first row', 'fact', 1, vector_from_json('[1, 0]')), (2, 'second row', 'fact', 1, vector_from_json('[0, 1]'));",
    )
    .unwrap();
    let r = run(
        &db,
        &m,
        "CALL db.index.vector.queryNodes('v', 1, [0.1, 0.9]) YIELD node RETURN node.id AS id",
        json!({}),
    );
    assert_eq!(ids(&r), [2]);
    let r = run(
        &db,
        &m,
        "CALL db.index.fulltext.queryNodes('f', 'first') YIELD node RETURN node.id AS id",
        json!({}),
    );
    assert_eq!(ids(&r), [1]);
}

/// Inserts per second into a table of 4 columns with no index, a full-text index on one text
/// column, a vector index of 32 dimensions, and both: what the triggers cost. Indicative only:
/// one run, on a file without syncs (a database in memory has no graph), on the machine that runs
/// the test.
#[test]
fn what_the_triggers_cost_on_inserts() {
    const N: i64 = 5_000;
    let mut table = format!(
        "\n### Trigger cost on inserts (#119)\n\n{N} inserts in one transaction into a table of a file, without syncs (`id INTEGER PRIMARY KEY, text, kind, embedding`), text of 12 words, vectors of 32 dimensions as JSON text; one run, indicative.\n\n| indexes | inserts per second | time per insert (µs) | against none |\n|---|---:|---:|---:|\n"
    );
    let mut base = 0.0;
    let dir = std::env::temp_dir().join(format!("humemdb-trigger-cost-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (label, fulltext, vector) in [
        ("none", false, false),
        ("full-text", true, false),
        ("vector", false, true),
        ("full-text and vector", true, true),
    ] {
        let db = Connection::open(dir.join(format!("{label}.db"))).unwrap();
        db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF")
            .unwrap();
        humemdb_vector::register(&db, humemdb_vector::COMPARE_UP_TO).unwrap();
        db.execute_batch(
            "CREATE TABLE doc(id INTEGER PRIMARY KEY, text TEXT, kind TEXT, embedding BLOB)",
        )
        .unwrap();
        let m = json!({"nodes": [{"table": "doc", "labels": ["Doc"], "key": ["id"], "properties": [
            {"name": "id", "column": "id", "type": "integer"},
            {"name": "text", "column": "text", "type": "string"},
            {"name": "kind", "column": "kind", "type": "string"},
            {"name": "embedding", "column": "embedding", "type": "list"}]}], "relationships": []});
        if fulltext {
            ok(run(
                &db,
                &m,
                "CREATE FULLTEXT INDEX t IF NOT EXISTS FOR (d:Doc) ON EACH [d.text]",
                json!({}),
            ));
        }
        if vector {
            ok(run(
                &db,
                &m,
                "CREATE VECTOR INDEX v IF NOT EXISTS FOR (d:Doc) ON d.embedding OPTIONS {indexConfig: {`vector.dimensions`: 32}}",
                json!({}),
            ));
        }
        let words = [
            "agent", "memory", "graph", "sqlite", "vector", "search", "keyword", "index", "table",
            "query", "row", "fact",
        ];
        let rows: Vec<(String, String)> = (0..N)
            .map(|i| {
                let text = (0..12)
                    .map(|j| words[((i * 7 + j * 5) % 12) as usize])
                    .collect::<Vec<_>>()
                    .join(" ");
                let v: Vec<String> = (0..32)
                    .map(|j| format!("{:.4}", (((i * 31 + j * 17) % 97) as f64) / 97.0))
                    .collect();
                (text, format!("[{}]", v.join(", ")))
            })
            .collect();
        let start = Instant::now();
        db.execute_batch("BEGIN").unwrap();
        {
            let mut st = db
                .prepare("INSERT INTO doc(id, text, kind, embedding) VALUES (?1, ?2, 'fact', vector_from_json(?3))")
                .unwrap();
            for (i, (text, e)) in rows.iter().enumerate() {
                st.execute(rusqlite::params![i as i64 + 1, text, e])
                    .unwrap();
            }
        }
        db.execute_batch("COMMIT").unwrap();
        let secs = start.elapsed().as_secs_f64();
        let per = secs * 1e6 / N as f64;
        if label == "none" {
            base = per;
        }
        writeln!(
            table,
            "| {label} | {:.0} | {per:.1} | {:.1}x |",
            N as f64 / secs,
            per / base
        )
        .unwrap();
        let n: i64 = db
            .query_row(
                if vector {
                    "SELECT count(*) FROM humemdb_vector_search('v', (SELECT embedding FROM doc LIMIT 1), 1000000)"
                } else {
                    "SELECT count(*) FROM doc"
                },
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, N, "{label}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
    println!("{table}");
    if let Some(p) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new().append(true).open(p).unwrap();
        f.write_all(table.as_bytes()).unwrap();
    }
}

/// The fixture with an edge table of facts between memories and topics, mapped as the
/// relationship type FACT, whose key is an integer or text.
fn fact_fixture(key_type: &str) -> (Connection, Value) {
    let (db, mut m) = fixture();
    db.execute_batch(&format!(
        "CREATE TABLE fact(id {key_type} PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, kind TEXT, embedding BLOB);
         INSERT INTO fact VALUES ({k1}, 1, 1, 'a', vector_from_json('[1.0, 0.5, 0.0, 0.25]')), ({k2}, 2, 2, 'b', vector_from_json('[0.75, 0.5, 0.25, 0.125]')), ({k3}, 3, 1, 'a', vector_from_json('[0.5, 1.0, 0.25, 0.5]'));",
        k1 = fact_key(key_type, 1),
        k2 = fact_key(key_type, 2),
        k3 = fact_key(key_type, 3)
    ))
    .unwrap();
    let kind = if key_type == "TEXT" {
        "string"
    } else {
        "integer"
    };
    m["relationships"].as_array_mut().unwrap().push(json!({
        "type": "FACT", "kind": "junction", "table": "fact", "key": ["id"],
        "from": {"table": "memory", "columns": ["src"]},
        "to": {"table": "topic", "columns": ["dst"]},
        "properties": [
            {"name": "id", "column": "id", "type": kind},
            {"name": "kind", "column": "kind", "type": "string"},
            {"name": "embedding", "column": "embedding", "type": "list"}
        ]
    }));
    (db, m)
}

fn fact_key(key_type: &str, i: i64) -> String {
    if key_type == "TEXT" {
        format!("'f{i}'")
    } else {
        i.to_string()
    }
}

#[test]
fn a_created_relationship_vector_index_follows_writes() {
    for key_type in ["INTEGER", "TEXT"] {
        let (db, m) = fact_fixture(key_type);
        let create = "CREATE VECTOR INDEX created_facts IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}";
        ok(run(&db, &m, create, json!({})));
        let q = "CALL db.index.vector.queryRelationships('created_facts', $k, $e) YIELD relationship, score RETURN relationship.id AS id, score ORDER BY score DESC, id";
        let exact = |db: &Connection, e: &str, k: i64| -> Vec<(String, f64)> {
            let mut st = db
                .prepare(
                    "SELECT id, 1.0 - vector_distance(embedding, ?1, 'cosine') / 2.0 AS s FROM fact WHERE length(embedding) = 16 ORDER BY s DESC, id LIMIT ?2",
                )
                .unwrap();
            st.query_map(rusqlite::params![e, k], |r| {
                let id: rusqlite::types::Value = r.get(0)?;
                let id = match id {
                    rusqlite::types::Value::Integer(i) => i.to_string(),
                    rusqlite::types::Value::Text(t) => t,
                    other => panic!("{other:?}"),
                };
                Ok((id, r.get::<_, f64>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
        };
        let e = "[1.0, 0.5, 0.0, 0.26]";
        let e_json: Value = serde_json::from_str(e).unwrap();
        let got = |db: &Connection| -> Vec<(String, f64)> {
            rows(&run(db, &m, q, json!({"k": 20, "e": e_json.clone()})))
                .iter()
                .map(|r| {
                    let id = match &r[0] {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    (id, r[1].as_f64().unwrap())
                })
                .collect()
        };
        let same = |a: &[(String, f64)], b: &[(String, f64)]| {
            assert_eq!(
                a.iter().map(|x| &x.0).collect::<Vec<_>>(),
                b.iter().map(|x| &x.0).collect::<Vec<_>>()
            );
            for (x, y) in a.iter().zip(b) {
                assert!((x.1 - y.1).abs() < 1e-6, "{x:?} {y:?}");
            }
        };
        same(&got(&db), &exact(&db, e, 20));
        db.execute_batch(&format!(
            "INSERT INTO fact VALUES ({n}, 1, 1, 'a', vector_from_json('[1.0, 0.5, 0.0, 0.27]'));
             UPDATE fact SET embedding = vector_from_json('[-1.0, -0.5, 0.0, -0.25]') WHERE id = {a};
             DELETE FROM fact WHERE id = {b};",
            n = fact_key(key_type, 40),
            a = fact_key(key_type, 1),
            b = fact_key(key_type, 2)
        ))
        .unwrap();
        let after = got(&db);
        same(&after, &exact(&db, e, 20));
        assert_eq!(after.len(), 3, "{after:?}");
        // the SEARCH clause ranks the relationships that pass its filter
        let s = "MATCH ()-[r:FACT]-() SEARCH r IN (VECTOR INDEX created_facts FOR $e WHERE r.kind = 'a' LIMIT 5) SCORE AS score RETURN r.id AS id, score ORDER BY score DESC, id";
        let by_search: Vec<String> = rows(&run(&db, &m, s, json!({"e": e_json.clone()})))
            .iter()
            .map(|r| r[0].to_string())
            .collect();
        assert_eq!(by_search.len(), 3, "{by_search:?}");
        ok(run(&db, &m, "DROP INDEX created_facts", json!({})));
        assert!(objects(&db, "humemdb\\_vector\\_created%").is_empty());
        assert!(objects(&db, "humemdb\\_key\\_%").is_empty());
    }
}

#[test]
fn a_relationship_vector_index_is_refused_where_the_mapping_has_no_edge_table() {
    let (db, m) = fixture();
    // ABOUT is a foreign key of the memory table
    let r = run(
        &db,
        &m,
        "CREATE VECTOR INDEX created_about IF NOT EXISTS FOR ()-[r:ABOUT]-() ON r.embedding",
        json!({}),
    );
    let Response::Refused { fix, .. } = &r else {
        panic!("{r:?}")
    };
    assert!(fix.contains("foreign key of a node table"), "{fix}");
}
