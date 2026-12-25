//! Plain text as a full-text query: the SQL function `fts_text` and [`humemdb::fts_text`] (#1007).

use humemdb::{Database, Value, fts_text};

const SEARCH: &str = "SELECT rowid FROM f WHERE f MATCH fts_text(?1) ORDER BY bm25(f), rowid";
const CALL: &str =
    "CALL db.index.fulltext.queryNodes('doc_body', $w) YIELD node RETURN node.id AS id";

/// The rows of the tests, each with the words that only it holds.
const ROWS: [&str; 5] = [
    "what is up to date in the memory",
    "a memory of C++ and the date today",
    "NOT OR NEAR are words here",
    "東京都に住んでいます 🚀",
    "nothing alike",
];

fn database(tokenizer: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE VIRTUAL TABLE f USING fts5(body, tokenize = '{tokenizer}')"
    ))
    .unwrap();
    for (i, body) in ROWS.iter().enumerate() {
        db.execute(
            "INSERT INTO f(rowid, body) VALUES (?1, ?2)",
            &[Value::Integer(i as i64 + 1), Value::Text((*body).into())],
        )
        .unwrap();
    }
    db
}

fn ids(db: &Database, sql: &str, text: &str) -> Vec<i64> {
    let rows = db
        .query(sql, &[Value::Text(text.into())])
        .unwrap_or_else(|e| panic!("{text:?}: {e}"));
    rows.to_values()
        .into_iter()
        .map(|row| match row[..] {
            [Value::Integer(i)] => i,
            _ => panic!("{row:?}"),
        })
        .collect()
}

#[test]
fn each_piece_is_a_quoted_phrase_and_the_pieces_are_joined_with_or() {
    assert_eq!(
        fts_text("what's up-to-date?"),
        r#""what's" OR "up-to-date""#
    );
    assert_eq!(fts_text(" say \"hi\"\t\0now "), r#""say" OR "hi" OR "now""#);
    assert_eq!(fts_text("C++ -- 🚀 ?"), r#""C++""#);
    assert_eq!(
        fts_text("「C#」、 (up-to-date)? 5\"4"),
        r#""C#" OR "up-to-date" OR "5""4""#
    );
    assert_eq!(fts_text(""), r#""" OR """#);
    assert_eq!(fts_text(" ?! 🚀 "), r#""" OR """#);
}

#[test]
fn plain_text_is_no_syntax_error_and_finds_rows() {
    for tokenizer in ["porter unicode61", "unicode61", "trigram"] {
        let db = database(tokenizer);
        for (text, found) in [
            ("up-to-date", vec![1]),
            ("C++", vec![2]),
            ("(memory) [NOT] {x}: \"unclosed", vec![1, 2, 3]),
            ("NOT", vec![3]),
            ("NEAR(", vec![3]),
            ("body:nothing ^ * -", vec![]),
            ("nothing*", vec![5]),
            ("東京都に住んでいます", vec![4]),
            ("", vec![]),
            ("  ", vec![]),
            ("?! ... \"\" ++ ---", vec![]),
            ("🚀", vec![]),
            ("\0", vec![]),
        ] {
            let mut got = ids(&db, SEARCH, text);
            got.sort_unstable();
            // a trigram index matches parts of the text, punctuation included
            if tokenizer == "trigram"
                && [
                    "up-to-date",
                    "C++",
                    "NOT",
                    "(memory) [NOT] {x}: \"unclosed",
                    "NEAR(",
                    "nothing*",
                ]
                .contains(&text)
            {
                continue;
            }
            assert_eq!(got, found, "{tokenizer}: {text:?}");
        }
        // the whole table of the issue, and more: none is an error
        for text in [
            "what's up-to-date?",
            "date: today",
            "a AND",
            "AND OR NOT",
            "x.y:z",
            "\\ % _",
        ] {
            ids(&db, SEARCH, text);
        }
        let long = "memory ".repeat(2_000);
        assert_eq!(ids(&db, SEARCH, &long).len(), 2, "{tokenizer}");
    }
}

#[test]
fn punctuation_around_a_word_does_not_hide_it_from_a_trigram_index() {
    let db = database("trigram");
    for text in ["memory?!", "(memory)", "memory?)", "「memory」。"] {
        let mut got = ids(&db, SEARCH, text);
        got.sort_unstable();
        assert_eq!(got, [1, 2], "{text:?}");
    }
    assert_eq!(ids(&db, SEARCH, "東京都に住んでいます？"), [4]);
}

#[test]
fn a_row_with_more_of_the_words_comes_first() {
    let db = database("porter unicode61");
    assert_eq!(ids(&db, SEARCH, "what date is it in the memory?")[0], 1);
    assert_eq!(ids(&db, SEARCH, "the C++ date of today")[0], 2);
}

#[test]
fn null_gives_null_and_only_text_is_taken() {
    let db = database("unicode61");
    let rows = db.query("SELECT fts_text(NULL) IS NULL", &[]).unwrap();
    assert_eq!(rows.to_values(), [[Value::Integer(1)]]);
    for sql in [
        "SELECT fts_text(2026)",
        "SELECT fts_text(2.0)",
        "SELECT fts_text(x'00')",
    ] {
        let error = db.query(sql, &[]).expect_err(sql).to_string();
        assert!(error.contains("CAST(x AS TEXT)"), "{sql}: {error}");
    }
}

#[test]
fn a_cypher_search_of_a_cjk_index_reads_one_short_word_as_the_raw_word() {
    let db = Database::open_in_memory().unwrap();
    db.cypher(
        "CREATE NODE TABLE doc(id INTEGER PRIMARY KEY, body TEXT)",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX doc_body IF NOT EXISTS FOR (d:doc) ON EACH [d.body] \
         OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:doc {id: 1, body: '東京都に住んでいます AI'}), (:doc {id: 2, body: 'a \"\" b % c'})",
        &[],
    )
    .unwrap();
    let found = |query: String| {
        db.cypher(CALL, &[("w", Value::Text(query))])
            .unwrap()
            .to_values()
    };
    for word in ["東京", "AI", "京"] {
        assert_eq!(found(fts_text(word)), found(word.into()), "{word}");
        assert_eq!(found(fts_text(word)), [[Value::Integer(1)]], "{word}");
    }
    // no word at all, and a short word among several (a limit that the docs state)
    assert!(found(fts_text("")).is_empty());
    assert!(found(fts_text("東京 大阪")).is_empty());
}

#[test]
fn a_cypher_search_takes_the_text_as_a_parameter() {
    for options in ["", " OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}"] {
        let db = Database::open_in_memory().unwrap();
        db.cypher(
            "CREATE NODE TABLE doc(id INTEGER PRIMARY KEY, body TEXT)",
            &[],
        )
        .unwrap();
        db.cypher(
            &format!(
                "CREATE FULLTEXT INDEX doc_body IF NOT EXISTS FOR (d:doc) ON EACH [d.body]{options}"
            ),
            &[],
        )
        .unwrap();
        db.cypher(
            "CREATE (:doc {id: 1, body: 'what is up to date in the memory, up-to-date'}), (:doc {id: 2, body: 'a \"\" here'})",
            &[],
        )
        .unwrap();
        let found = |text: &str| {
            db.cypher(CALL, &[("w", Value::Text(fts_text(text)))])
                .unwrap_or_else(|e| panic!("{text:?}: {e}"))
                .len()
        };
        assert_eq!(found("where's the up-to-date memory"), 1, "{options}");
        assert_eq!(found(""), 0, "{options}");
        assert_eq!(found("?!"), 0, "{options}");
    }
}

#[test]
fn a_search_that_fails_for_its_text_names_fts_text() {
    let db = database("unicode61");
    for text in ["what's", "up-to-date", "date: today", "C++", "\"open", "*"] {
        let sql = "SELECT rowid FROM f WHERE f MATCH ?1";
        let error = db
            .query(sql, &[Value::Text(text.into())])
            .expect_err(text)
            .to_string();
        assert!(error.contains("MATCH fts_text(?)"), "{text:?}: {error}");
    }
    db.cypher(
        "CREATE NODE TABLE doc(id INTEGER PRIMARY KEY, body TEXT)",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX doc_body IF NOT EXISTS FOR (d:doc) ON EACH [d.body]",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:doc {id: 1, body: 'x'})", &[]).unwrap();
    let error = db
        .cypher(CALL, &[("w", Value::Text("up-to-date".into()))])
        .expect_err("a hyphen")
        .to_string();
    assert!(error.contains("humemdb.fts_text(text)"), "{error}");
    // an unknown column of a plain statement is not about a search
    for sql in ["SELECT nobody FROM f", "SELECT f.nobody FROM f"] {
        let error = db.query(sql, &[]).expect_err(sql).to_string();
        assert!(!error.contains("fts_text"), "{sql}: {error}");
    }
}
