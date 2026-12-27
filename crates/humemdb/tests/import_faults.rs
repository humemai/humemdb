//! Faults of the import function found by reading it (humemdb#818): a key that a JSON object
//! lacks is not `null`, numbers keep the text of the file, a byte order mark is accepted by every
//! format, and a column named like a keyword is written quoted.

use humemdb::{Database, Format, ImportKind, ImportOptions, OnConflict, Value};
use std::path::PathBuf;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("humemdb-import818-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn put(d: &std::path::Path, name: &str, text: &str) -> PathBuf {
    let p = d.join(name);
    std::fs::write(&p, text).unwrap();
    p
}

fn opts(kind: ImportKind, on_conflict: OnConflict) -> ImportOptions {
    ImportOptions {
        kind,
        format: None,
        on_conflict,
    }
}

fn table(name: &str, key: Option<&str>, on_conflict: OnConflict) -> ImportOptions {
    opts(
        ImportKind::Table {
            name: name.into(),
            key: key.map(Into::into),
        },
        on_conflict,
    )
}

fn documents(name: &str) -> ImportOptions {
    opts(
        ImportKind::Documents { name: name.into() },
        OnConflict::Fail,
    )
}

fn q(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql, &[]).unwrap().to_values()
}

fn int(i: i64) -> Value {
    Value::Integer(i)
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

#[test]
fn replace_leaves_a_stored_value_alone_when_the_object_lacks_the_key_and_null_writes_null() {
    let d = dir("replace");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);
         INSERT INTO t VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30);",
    )
    .unwrap();
    // the example of the issue: `b` of row 1 and `a` of row 2 are not in the objects
    let f = put(
        &d,
        "t.jsonl",
        "{\"id\":1,\"a\":5}\n{\"id\":2,\"b\":6}\n{\"id\":3,\"a\":null}\n",
    );
    let got = db
        .import_file(&f, &table("t", None, OnConflict::Replace))
        .unwrap();
    assert_eq!(got.rows, 3);
    assert_eq!(
        q(&db, "SELECT id, a, b FROM t ORDER BY id"),
        vec![
            vec![int(1), int(5), int(10)],
            vec![int(2), int(2), int(6)],
            vec![int(3), Value::Null, int(30)],
        ]
    );
    // a new row takes NULL for a key it lacks when the column has no default
    let g = put(&d, "g.jsonl", "{\"id\":4,\"a\":4}\n{\"id\":5,\"b\":50}\n");
    db.import_file(&g, &table("t", None, OnConflict::Replace))
        .unwrap();
    assert_eq!(
        q(&db, "SELECT id, a, b FROM t WHERE id > 3 ORDER BY id"),
        vec![
            vec![int(4), int(4), Value::Null],
            vec![int(5), Value::Null, int(50)],
        ]
    );
    // the same file as a JSON array, and a key that every object has is written as before
    let h = put(
        &d,
        "t.json",
        "[{\"id\":1,\"a\":7},{\"id\":2,\"a\":8,\"b\":9}]",
    );
    db.import_file(&h, &table("t", None, OnConflict::Replace))
        .unwrap();
    assert_eq!(
        q(&db, "SELECT id, a, b FROM t WHERE id < 3 ORDER BY id"),
        vec![vec![int(1), int(7), int(10)], vec![int(2), int(8), int(9)],]
    );
    std::fs::remove_dir_all(d).unwrap();
}

#[test]
fn a_missing_key_takes_the_default_of_the_column_and_null_does_not() {
    let d = dir("default");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, c INTEGER DEFAULT 7, d TEXT NOT NULL DEFAULT 'x', \
         e TEXT DEFAULT (upper('y')), v BLOB);",
    )
    .unwrap();
    let f = put(
        &d,
        "t.jsonl",
        "{\"id\":1}\n{\"id\":2,\"c\":null,\"d\":\"given\"}\n{\"id\":3,\"c\":3,\"v\":[1,0]}\n",
    );
    for on_conflict in [OnConflict::Fail, OnConflict::Ignore] {
        db.execute("DELETE FROM t", &[]).unwrap();
        db.import_file(&f, &table("t", None, on_conflict)).unwrap();
        assert_eq!(
            q(&db, "SELECT id, c, d, e, v IS NULL FROM t ORDER BY id"),
            vec![
                vec![int(1), int(7), text("x"), text("Y"), int(1)],
                vec![int(2), Value::Null, text("given"), text("Y"), int(1)],
                vec![int(3), int(3), text("x"), text("Y"), int(0)],
            ],
            "{on_conflict:?}"
        );
    }
    // and with replace: a stored value stays, a new row has the default
    db.execute("DELETE FROM t WHERE id > 1", &[]).unwrap();
    db.execute("UPDATE t SET c = 99, d = 'kept' WHERE id = 1", &[])
        .unwrap();
    let g = put(&d, "g.jsonl", "{\"id\":1}\n{\"id\":2,\"e\":\"z\"}\n");
    db.import_file(&g, &table("t", None, OnConflict::Replace))
        .unwrap();
    assert_eq!(
        q(&db, "SELECT id, c, d, e FROM t ORDER BY id"),
        vec![
            vec![int(1), int(99), text("kept"), text("Y")],
            vec![int(2), int(7), text("x"), text("z")],
        ]
    );
    // a missing key column names the object
    let k = put(&d, "k.jsonl", "{\"id\":9,\"c\":1}\n{\"c\":2}\n");
    let e = db
        .import_file(&k, &table("t", None, OnConflict::Fail))
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 2") && e.contains("no such key"), "{e}");
    std::fs::remove_dir_all(d).unwrap();
}

#[test]
fn numbers_keep_the_text_of_the_file_in_documents_and_in_nested_values() {
    let d = dir("numbers");
    let db = Database::open_in_memory().unwrap();
    let line = "{\"big\":123456789012345678901234567890,\"d\":1.0,\"e\":1e300,\"n\":{\"z\":-12345678901234567890123,\"a\":[1.50,2E3,0.10]}}";
    let want = "{\"big\":123456789012345678901234567890,\"d\":1.0,\"e\":1e300,\"n\":{\"a\":[1.50,2E3,0.10],\"z\":-12345678901234567890123}}";
    let f = put(&d, "d.jsonl", &format!("{line}\n"));
    db.import_file(&f, &documents("dl")).unwrap();
    let a = put(&d, "d.json", &format!("[{line}]"));
    db.import_file(&a, &documents("da")).unwrap();
    for t in ["dl", "da"] {
        assert_eq!(
            q(&db, &format!("SELECT doc FROM {t}")),
            vec![vec![text(want)]]
        );
    }
    // inside a column of a table: an array or object value keeps its numbers the same way
    let r = put(
        &d,
        "r.jsonl",
        "{\"id\":1,\"j\":{\"x\":[10000000000000000000000,1.0]}}\n",
    );
    db.import_file(&r, &table("r", Some("id"), OnConflict::Fail))
        .unwrap();
    assert_eq!(
        q(&db, "SELECT j FROM r"),
        vec![vec![text("{\"x\":[10000000000000000000000,1.0]}")]]
    );
    std::fs::remove_dir_all(d).unwrap();
}

#[test]
fn a_column_that_mixes_numbers_and_text_keeps_every_number_as_written() {
    let d = dir("mixed");
    let db = Database::open_in_memory().unwrap();
    let f = put(
        &d,
        "m.jsonl",
        "{\"id\":1,\"v\":1.0}\n{\"id\":2,\"v\":\"x\"}\n{\"id\":3,\"v\":1e300}\n{\"id\":4,\"v\":12345678901234567890123}\n{\"id\":5,\"v\":2.50}\n",
    );
    let got = db
        .import_file(&f, &table("m", Some("id"), OnConflict::Fail))
        .unwrap();
    assert_eq!(got.columns[1], ("v".to_owned(), "TEXT".to_owned()));
    assert_eq!(
        q(&db, "SELECT v FROM m ORDER BY id"),
        vec![
            vec![text("1.0")],
            vec![text("x")],
            vec![text("1e300")],
            vec![text("12345678901234567890123")],
            vec![text("2.50")],
        ]
    );
    // integers above 2**53 together with decimals: the column is text, and no digit changes
    let g = put(
        &d,
        "g.jsonl",
        "{\"id\":1,\"v\":9007199254740993}\n{\"id\":2,\"v\":0.5}\n",
    );
    let got = db
        .import_file(&g, &table("g", Some("id"), OnConflict::Fail))
        .unwrap();
    assert_eq!(got.columns[1], ("v".to_owned(), "TEXT".to_owned()));
    assert_eq!(
        q(&db, "SELECT v FROM g ORDER BY id"),
        vec![vec![text("9007199254740993")], vec![text("0.5")]]
    );
    // a column of decimals only stays a REAL
    let h = put(
        &d,
        "h.jsonl",
        "{\"id\":1,\"v\":1.0}\n{\"id\":2,\"v\":0.5}\n",
    );
    let got = db
        .import_file(&h, &table("h", Some("id"), OnConflict::Fail))
        .unwrap();
    assert_eq!(got.columns[1], ("v".to_owned(), "REAL".to_owned()));
    std::fs::remove_dir_all(d).unwrap();
}

#[test]
fn a_byte_order_mark_is_accepted_by_every_format() {
    let d = dir("bom");
    let db = Database::open_in_memory().unwrap();
    for (name, body) in [
        ("a.csv", "id,x\n1,5\n"),
        ("b.jsonl", "{\"id\":1,\"x\":5}\n"),
        ("c.json", "[{\"id\":1,\"x\":5}]"),
    ] {
        let f = put(&d, name, &format!("\u{feff}{body}"));
        let stem = name.split('.').next().unwrap();
        let got = db
            .import_file(&f, &table(stem, Some("id"), OnConflict::Fail))
            .unwrap();
        assert_eq!(got.rows, 1, "{name}");
        assert_eq!(
            q(&db, &format!("SELECT id, x FROM {stem}")),
            vec![vec![int(1), int(5)]]
        );
    }
    // documents too, and a format given by name
    let f = put(&d, "e.json", "\u{feff} [{\"k\":1}]");
    db.import_file(&f, &documents("e")).unwrap();
    assert_eq!(q(&db, "SELECT doc FROM e"), vec![vec![text("{\"k\":1}")]]);
    let mut o = table("f", Some("id"), OnConflict::Fail);
    o.format = Some(Format::JsonArray);
    let f = put(&d, "f.txt", "\u{feff}[{\"id\":2}]");
    assert_eq!(db.import_file(&f, &o).unwrap().rows, 1);
    // a second mark is not a byte order mark
    let f = put(&d, "g.json", "\u{feff}\u{feff}[{\"id\":2}]");
    assert!(
        db.import_file(&f, &table("g", Some("id"), OnConflict::Fail))
            .is_err()
    );
    std::fs::remove_dir_all(d).unwrap();
}

#[test]
fn the_error_of_a_row_keeps_its_advice_apart() {
    let d = dir("advice");
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    db.execute(
        "CREATE TABLE c(id INTEGER PRIMARY KEY, p INTEGER REFERENCES p(id))",
        &[],
    )
    .unwrap();
    let f = put(&d, "c.csv", "id,p\n1,7\n");
    let e = db
        .import_file(&f, &table("c", Some("id"), OnConflict::Fail))
        .unwrap_err();
    assert_eq!(e.code(), "data", "{e}");
    let fix = e.fix().unwrap_or_else(|| panic!("no advice: {e}"));
    assert!(fix.contains("Write the referenced row first"), "{fix}");
    assert!(e.to_string().ends_with(fix), "{e}");
    std::fs::remove_dir_all(d).unwrap();
}

#[test]
fn columns_named_like_keywords_are_imported_as_nodes_and_relationships() {
    let d = dir("names");
    let db = Database::open_in_memory().unwrap();
    let n = put(
        &d,
        "n.csv",
        "id,primary,from,to,order\n1,a,b,c,d\n2,e,f,g,h\n",
    );
    db.import_file(
        &n,
        &opts(
            ImportKind::Node {
                label: "city".into(),
                key: Some("id".into()),
            },
            OnConflict::Fail,
        ),
    )
    .unwrap();
    let r = put(&d, "r.csv", "src,dst,from,primary\n1,2,x,y\n");
    db.import_file(
        &r,
        &opts(
            ImportKind::Relationship {
                name: "road".into(),
                source: Some("city".into()),
                target: Some("city".into()),
                source_key: "src".into(),
                target_key: "dst".into(),
            },
            OnConflict::Fail,
        ),
    )
    .unwrap();
    assert_eq!(
        q(
            &db,
            "SELECT \"primary\", \"from\", \"to\", \"order\" FROM city WHERE id = 2"
        ),
        vec![vec![text("e"), text("f"), text("g"), text("h")]]
    );
    let rows = db
        .cypher(
            "MATCH (a:city)-[r:road]->(b:city) RETURN a.`primary` AS p, r.`from` AS f, r.`primary` AS q, b.`order` AS o",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(rows, vec![vec![text("a"), text("x"), text("y"), text("h")]]);
    // a key column named like a keyword
    let k = put(&d, "k.csv", "primary,v\n1,a\n");
    db.import_file(
        &k,
        &opts(
            ImportKind::Node {
                label: "thing".into(),
                key: Some("primary".into()),
            },
            OnConflict::Fail,
        ),
    )
    .unwrap();
    assert_eq!(
        q(&db, "SELECT v FROM thing WHERE \"primary\" = 1"),
        vec![vec![text("a")]]
    );
    std::fs::remove_dir_all(d).unwrap();
}

#[test]
fn the_graph_schema_takes_quoted_names_and_says_how_to_write_a_keyword() {
    let db = Database::open_in_memory().unwrap();
    db.cypher(
        "CREATE NODE TABLE p(id INT64, \"primary\" STRING, \"from\" STRING, PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    db.cypher("CREATE NODE TABLE q(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    db.cypher(
        "CREATE REL TABLE w(FROM p TO q, \"from\" STRING, \"primary\" INT64)",
        &[],
    )
    .unwrap();
    let e = db
        .cypher(
            "CREATE NODE TABLE z(id INT64, primary STRING, PRIMARY KEY (id))",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("\"primary\" STRING"), "{e}");
    let e = db
        .cypher("CREATE REL TABLE y(FROM p TO q, from STRING)", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("\"from\" STRING"), "{e}");
}
