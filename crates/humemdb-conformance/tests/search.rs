//! The search procedures (#85) beyond the recorded cases: Chinese, Japanese, and Korean text on a
//! `trigram` table with the `LIKE` fallback, a search inside the caller's open transaction, the
//! checks that name the fix when an index cannot be read.

use std::collections::BTreeSet;

use humemdb_conformance::cypher::{Compiler, adapt};
use humemdb_conformance::{Response, Suite};
use rusqlite::Connection;
use serde_json::{Value, json};

fn ids(r: &Response) -> BTreeSet<i64> {
    match r {
        Response::Rows { rows, .. } => rows.iter().map(|r| r[0].as_i64().unwrap()).collect(),
        other => panic!("{other:?}"),
    }
}

fn fixture() -> (Connection, Value) {
    let suite = Suite::load("search").unwrap();
    let f = &suite.fixtures["memory"];
    (f.open().unwrap(), f.mapping.clone())
}

const CJK: &str =
    "CALL db.index.fulltext.queryNodes('memory_cjk', $q) YIELD node RETURN node.id AS id";

#[test]
fn cjk_text_is_found_by_trigram_and_below_three_characters_by_like() {
    let (db, m) = fixture();
    let ad = adapt(&m);
    let cases: [(&str, &[i64]); 10] = [
        ("数据库", &[8, 10]), // Chinese, three characters: the trigram index
        ("北京", &[8, 9]),    // Chinese, two: LIKE
        ("学", &[8]),         // one character
        ("首都", &[9]),
        ("データベース", &[11]), // Japanese
        ("東京", &[11]),
        ("데이터베이스", &[12]), // Korean
        ("서울", &[12, 13]),
        ("수도", &[13]),
        ("%", &[]), // LIKE wildcards in the query are matched as text
    ];
    for (q, want) in cases {
        let got = ids(&Compiler.answer(CJK, &json!({ "q": q }), &ad, &db));
        assert_eq!(got, want.iter().copied().collect(), "{q}");
    }
    // the unicode61 index keeps a run of Han characters as one token, so a word inside it is
    // not found there: the reason for the trigram table
    let q = "CALL db.index.fulltext.queryNodes('memory_text', $q) YIELD node RETURN node.id AS id";
    assert!(ids(&Compiler.answer(q, &json!({"q": "数据库"}), &ad, &db)).is_empty());
}

#[test]
fn a_search_sees_the_rows_of_the_callers_open_transaction() {
    let (db, m) = fixture();
    let ad = adapt(&m);
    db.execute_batch(
        "BEGIN;
         INSERT INTO memory VALUES(20, 'a fresh database memory', 'fact', 1, vector_from_json('[0.5, 0.5, 0.5, 0.5]'));
         INSERT INTO memory_text(rowid, text) VALUES(20, 'a fresh database memory');",
    )
    .unwrap();
    let ft =
        "CALL db.index.fulltext.queryNodes('memory_text', 'fresh') YIELD node RETURN node.id AS id";
    assert_eq!(ids(&Compiler.answer(ft, &json!({}), &ad, &db)), [20].into());
    let v = "CALL db.index.vector.queryNodes('memory_embedding', 1, [0.5, 0.5, 0.5, 0.5]) YIELD node RETURN node.id AS id";
    assert_eq!(ids(&Compiler.answer(v, &json!({}), &ad, &db)), [20].into());
    db.execute_batch("ROLLBACK").unwrap();
    assert!(ids(&Compiler.answer(ft, &json!({}), &ad, &db)).is_empty());
}

#[test]
fn a_missing_extension_or_table_raises_the_error_that_names_the_fix() {
    let (_, m) = fixture();
    let ad = adapt(&m);
    // the caller's connection: the node tables, no FTS5 tables, and no functions of `humemdb-vector`
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE memory(id INTEGER PRIMARY KEY, text TEXT NOT NULL, kind TEXT NOT NULL,
           topic_id INTEGER NOT NULL REFERENCES topic(id), embedding BLOB NOT NULL);",
    )
    .unwrap();
    let error = |q: &str| match Compiler.answer(q, &json!({"e": [1.0, 0.0, 0.0, 0.0]}), &ad, &db) {
        Response::Error { class, message } => (class, message),
        other => panic!("{other:?}"),
    };
    let (class, msg) = error(
        "CALL db.index.vector.queryNodes('memory_embedding', 3, $e) YIELD node RETURN node.id AS id",
    );
    assert_eq!(class, "ProcedureCallFailed");
    assert!(msg.contains("humemdb_vector::register"), "{msg}");
    humemdb_vector::register(&db, humemdb_vector::COMPARE_UP_TO).unwrap();
    let (_, msg) = error(
        "CALL db.index.vector.queryNodes('memory_embedding', 3, $e) YIELD node RETURN node.id AS id",
    );
    assert!(
        msg.contains("CREATE VECTOR INDEX memory_embedding ON memory(embedding)"),
        "{msg}"
    );
    let (class, msg) = error(
        "CALL db.index.fulltext.queryNodes('memory_text', 'x') YIELD node RETURN node.id AS id",
    );
    assert_eq!(class, "ProcedureCallFailed");
    assert!(
        msg.contains("CREATE VIRTUAL TABLE memory_text USING fts5(text"),
        "{msg}"
    );
}
