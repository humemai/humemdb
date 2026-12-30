//! `import_file` (#751): a CSV, JSON Lines, or JSON array file into a table, documents, graph
//! nodes, or graph relationships. Every call is all rows or none.

use humemdb::{Database, Format, ImportKind, ImportOptions, OnConflict, Options, Value};
use std::path::PathBuf;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("humemdb-import-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn put(d: &std::path::Path, name: &str, text: &str) -> PathBuf {
    let p = d.join(name);
    std::fs::write(&p, text).unwrap();
    p
}

fn table(name: &str, key: Option<&str>) -> ImportOptions {
    ImportOptions {
        kind: ImportKind::Table {
            name: name.into(),
            key: key.map(Into::into),
        },
        format: None,
        on_conflict: OnConflict::Fail,
    }
}

fn node(label: &str, key: Option<&str>) -> ImportOptions {
    ImportOptions {
        kind: ImportKind::Node {
            label: label.into(),
            key: key.map(Into::into),
        },
        format: None,
        on_conflict: OnConflict::Fail,
    }
}

fn rel(name: &str, source: &str, target: &str, sk: &str, tk: &str) -> ImportOptions {
    ImportOptions {
        kind: ImportKind::Relationship {
            name: name.into(),
            source: Some(source.into()),
            target: Some(target.into()),
            source_key: sk.into(),
            target_key: tk.into(),
        },
        format: None,
        on_conflict: OnConflict::Fail,
    }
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
fn a_new_table_takes_names_from_the_header_and_types_from_every_value() {
    let d = dir("types");
    // a BOM, CRLF, a quoted field with a line break, a quoted empty field, an empty field
    let f = put(
        &d,
        "t.csv",
        "\u{feff}id,zip,score,name,note\r\n1,007,1,Ada,\r\n2,12,2.5,\"Grace\nHopper\",\"\"\r\n3,3,1e5,Linus,x\r\n",
    );
    let db = Database::open_in_memory().unwrap();
    let got = db.import_file(&f, &table("people", None)).unwrap();
    assert_eq!(
        (got.rows, got.created, got.name.as_str()),
        (3, true, "people")
    );
    let cols: Vec<_> = got
        .columns
        .iter()
        .map(|(n, t)| format!("{n} {t}"))
        .collect();
    assert_eq!(
        cols,
        [
            "id INTEGER",
            "zip TEXT",
            "score REAL",
            "name TEXT",
            "note TEXT"
        ]
    );
    assert!(
        got.statement
            .unwrap()
            .starts_with("CREATE TABLE \"people\"")
    );
    assert_eq!(
        q(&db, "SELECT zip, score, name, note FROM people ORDER BY id"),
        vec![
            vec![text("007"), Value::Real(1.0), text("Ada"), Value::Null],
            vec![
                text("12"),
                Value::Real(2.5),
                text("Grace\nHopper"),
                text("")
            ],
            vec![text("3"), Value::Real(1e5), text("Linus"), text("x")],
        ]
    );
}

#[test]
fn nan_inf_and_numbers_too_long_for_64_bits_stay_text() {
    let d = dir("text");
    let f = put(
        &d,
        "t.csv",
        "a,b,c,id\nnan,99999999999999999999,1,1e5\ninf,5,2,2\n",
    );
    let db = Database::open_in_memory().unwrap();
    let got = db.import_file(&f, &table("t", Some("id"))).unwrap();
    let cols: Vec<_> = got.columns.iter().map(|(_, t)| t.as_str()).collect();
    assert_eq!(cols, ["TEXT", "TEXT", "INTEGER", "REAL"]);
    assert_eq!(
        q(&db, "SELECT b FROM t ORDER BY a"),
        vec![vec![text("5")], vec![text("99999999999999999999")]]
    );
}

#[test]
fn an_existing_table_keeps_its_types_and_an_unknown_column_names_the_fix() {
    let d = dir("existing");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, s TEXT)")
        .unwrap();
    let f = put(&d, "t.csv", "id,n,s\n1,5,007\n2,6,x\n");
    let got = db.import_file(&f, &table("t", None)).unwrap();
    assert_eq!((got.rows, got.created, got.statement), (2, false, None));
    assert_eq!(
        q(&db, "SELECT typeof(n), s FROM t WHERE id = 1"),
        vec![vec![text("integer"), text("007")]]
    );
    let bad = put(&d, "bad.csv", "id,n,extra\n3,1,2\n");
    let e = db
        .import_file(&bad, &table("t", None))
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("has no column extra") && e.contains("ALTER TABLE \"t\" ADD COLUMN"),
        "{e}"
    );
    let wrong = put(&d, "wrong.csv", "id,n\n3,abc\n");
    let e = db
        .import_file(&wrong, &table("t", None))
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("line 2") && e.contains("column n") && e.contains("abc"),
        "{e}"
    );
    assert_eq!(q(&db, "SELECT count(*) FROM t"), vec![vec![int(2)]]);
}

#[test]
fn a_bad_row_names_the_line_of_the_file_and_nothing_is_kept() {
    let d = dir("line");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT)")
        .unwrap();
    // line 1 header, 2 row, 3 to 4 one record with a line break, 5 a duplicate key
    let f = put(&d, "t.csv", "id,s\n1,a\n2,\"b\nc\"\n1,dup\n");
    let e = db
        .import_file(&f, &table("t", None))
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 5") && e.contains("UNIQUE"), "{e}");
    assert_eq!(q(&db, "SELECT count(*) FROM t"), vec![vec![int(0)]]);
    // a late row in a file of several chunks
    let mut big = String::from("id,s\n");
    for i in 0..25_000 {
        big.push_str(&format!("{i},x\n"));
    }
    big.push_str("7,again\n");
    let f = put(&d, "big.csv", &big);
    let e = db
        .import_file(&f, &table("t", None))
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 25002"), "{e}");
    assert_eq!(q(&db, "SELECT count(*) FROM t"), vec![vec![int(0)]]);
}

#[test]
fn on_conflict_fail_ignore_and_replace() {
    let d = dir("conflict");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT); \
         INSERT INTO t VALUES (1, 'old', 'keep'), (2, 'two', 'two')",
    )
    .unwrap();
    let f = put(&d, "t.csv", "id,a\n1,new\n3,three\n");
    assert!(db.import_file(&f, &table("t", None)).is_err());
    let mut o = table("t", None);
    o.on_conflict = OnConflict::Ignore;
    let got = db.import_file(&f, &o).unwrap();
    assert_eq!((got.rows, got.skipped), (2, 1));
    assert_eq!(
        q(&db, "SELECT a FROM t WHERE id = 1"),
        vec![vec![text("old")]]
    );
    o.on_conflict = OnConflict::Replace;
    db.import_file(&f, &o).unwrap();
    // an upsert: the column the file lacks keeps its value
    assert_eq!(
        q(&db, "SELECT a, b FROM t WHERE id = 1"),
        vec![vec![text("new"), text("keep")]]
    );
    assert_eq!(q(&db, "SELECT count(*) FROM t"), vec![vec![int(3)]]);
    db.execute_batch("CREATE TABLE nokey(a TEXT)").unwrap();
    o.kind = ImportKind::Table {
        name: "nokey".into(),
        key: None,
    };
    let e = db
        .import_file(put(&d, "n.csv", "a\nx\n"), &o)
        .unwrap_err()
        .to_string();
    assert!(e.contains("needs a key"), "{e}");
}

#[test]
fn nodes_then_relationships_and_a_replaced_node_keeps_its_relationships_and_columns() {
    let d = dir("graph");
    let db = Database::open_in_memory().unwrap();
    let people = put(&d, "people.csv", "id,name\n1,Ada\n2,Grace\n3,Linus\n");
    let got = db
        .import_file(&people, &node("Person", Some("id")))
        .unwrap();
    assert!(
        got.statement
            .unwrap()
            .starts_with("CREATE NODE TABLE Person")
    );
    let knows = put(&d, "knows.csv", "from_id,to_id,since\n1,2,2020\n2,3,2021\n");
    let got = db
        .import_file(
            &knows,
            &rel("KNOWS", "Person", "Person", "from_id", "to_id"),
        )
        .unwrap();
    assert_eq!((got.rows, got.created), (2, true));
    let cypher = |s: &str| db.cypher(s, &[]).unwrap().to_values();
    assert_eq!(
        cypher(
            "MATCH (a:Person)-[k:KNOWS]->(b:Person) RETURN a.name, k.since, b.name ORDER BY k.since"
        ),
        vec![
            vec![text("Ada"), int(2020), text("Grace")],
            vec![text("Grace"), int(2021), text("Linus")]
        ]
    );
    // replace: the node keeps its relationships and the column that the file does not have
    db.cypher("ALTER TABLE Person ADD age INT64", &[]).unwrap();
    db.execute("UPDATE \"Person\" SET age = 36 WHERE id = 1", &[])
        .unwrap();
    let again = put(&d, "again.csv", "id,name\n1,Ada Lovelace\n");
    let mut o = node("Person", None);
    o.on_conflict = OnConflict::Replace;
    db.import_file(&again, &o).unwrap();
    assert_eq!(
        q(&db, "SELECT name, age FROM \"Person\" WHERE id = 1"),
        vec![vec![text("Ada Lovelace"), int(36)]]
    );
    assert_eq!(
        cypher("MATCH (a:Person {id: 1})-[:KNOWS]->(b) RETURN b.name"),
        vec![vec![text("Grace")]]
    );
}

#[test]
fn a_missing_end_names_the_line_and_the_key_and_a_missing_column_shows_the_call() {
    let d = dir("ends");
    let db = Database::open_in_memory().unwrap();
    db.import_file(put(&d, "p.csv", "id\n1\n2\n"), &node("P", Some("id")))
        .unwrap();
    let f = put(&d, "r.csv", "a,b\n1,2\n2,99\n");
    let e = db
        .import_file(&f, &rel("R", "P", "P", "a", "b"))
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("line 3")
            && e.contains("99")
            && e.contains("target")
            && e.contains("import the nodes first"),
        "{e}"
    );
    let e = db
        .import_file(&f, &rel("R", "P", "P", "src", "dst"))
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("columns are a, b") && e.contains("source_key='a', target_key='b'"),
        "{e}"
    );
    let e = db
        .import_file(&f, &rel("R", "Nope", "P", "a", "b"))
        .unwrap_err()
        .to_string();
    assert!(e.contains("import its nodes first"), "{e}");
}

#[test]
fn json_lines_and_a_json_array_into_documents_and_tables() {
    let d = dir("json");
    let db = Database::open_in_memory().unwrap();
    let lines = put(
        &d,
        "e.jsonl",
        "{\"user\": \"u1\", \"n\": 1}\n\n{\"user\": \"u2\", \"tags\": [\"a\"]}\n",
    );
    let o = ImportOptions {
        kind: ImportKind::Documents {
            name: "event".into(),
        },
        format: None,
        on_conflict: OnConflict::Fail,
    };
    assert_eq!(db.import_file(&lines, &o).unwrap().rows, 2);
    assert_eq!(
        q(
            &db,
            "SELECT json_extract(doc, '$.user') FROM event ORDER BY id"
        ),
        vec![vec![text("u1")], vec![text("u2")]]
    );
    let array = put(
        &d,
        "e.json",
        "[{\"a\": 1, \"ok\": true, \"big\": 18446744073709551615}, {\"a\": 2, \"ok\": false, \"nested\": {\"x\": 1}}]",
    );
    let got = db.import_file(&array, &table("rows", None)).unwrap();
    let cols: Vec<_> = got
        .columns
        .iter()
        .map(|(n, t)| format!("{n} {t}"))
        .collect();
    assert_eq!(cols, ["a INTEGER", "ok BOOLEAN", "big TEXT", "nested TEXT"]);
    assert_eq!(
        q(&db, "SELECT ok, big, nested FROM rows ORDER BY a"),
        vec![
            vec![int(1), text("18446744073709551615"), Value::Null],
            vec![int(0), Value::Null, text("{\"x\":1}")]
        ]
    );
    let e = db
        .import_file(
            put(&d, "bad.jsonl", "{\"a\": 1}\n{oops\n"),
            &table("x", None),
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 2"), "{e}");
    let e = db
        .import_file(put(&d, "c.csv", "a\n1\n"), &o)
        .unwrap_err()
        .to_string();
    assert!(e.contains("JSON"), "{e}");
}

#[test]
fn a_json_array_of_numbers_goes_into_an_existing_vector_column() {
    let d = dir("vec");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE m(id INTEGER PRIMARY KEY, embedding BLOB)")
        .unwrap();
    let f = put(
        &d,
        "m.jsonl",
        "{\"id\": 1, \"embedding\": [1, 0, 0]}\n{\"id\": 2, \"embedding\": [0, 1, 0]}\n",
    );
    db.import_file(&f, &table("m", None)).unwrap();
    assert_eq!(
        q(
            &db,
            "SELECT id FROM m ORDER BY vector_distance(embedding, vector_from_json('[0, 1, 0]'), 'cosine') LIMIT 1"
        ),
        vec![vec![int(2)]]
    );
    let c = put(&d, "m.csv", "id,embedding\n3,\"[0, 0, 1]\"\n");
    db.import_file(&c, &table("m", None)).unwrap();
    // without a vector index, other text is bytes, and a number is still refused
    let t = put(&d, "t.csv", "id,embedding\n4,oops\n5,\"[1, x]\"\n");
    db.import_file(&t, &table("m", None)).unwrap();
    assert_eq!(
        q(&db, "SELECT embedding FROM m WHERE id > 3 ORDER BY id"),
        vec![vec![blob("oops")], vec![blob("[1, x]")]]
    );
    // `[]` is text, and an array over several lines is a vector
    let w = put(&d, "w.csv", "id,embedding\n7,[]\n8,\"[1,\n0,\n0]\"\n");
    db.import_file(&w, &table("m", None)).unwrap();
    assert_eq!(
        q(
            &db,
            "SELECT length(embedding) FROM m WHERE id > 6 ORDER BY id"
        ),
        vec![vec![int(2)], vec![int(12)]]
    );
    let n = put(&d, "n.jsonl", "{\"id\": 6, \"embedding\": 7}\n");
    let e = db
        .import_file(&n, &table("m", None))
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 1") && e.contains("text, bytes"), "{e}");

    // with one, the column takes vectors only
    db.execute_batch("DELETE FROM m WHERE id > 3").unwrap();
    db.execute("CREATE VECTOR INDEX m_e ON m(embedding)", &[])
        .unwrap();
    let x = put(&d, "x.csv", "id,embedding\n4,oops\n");
    let e = db
        .import_file(&x, &table("m", None))
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 2") && e.contains("stores vectors"), "{e}");
    let ok = put(&d, "ok.csv", "id,embedding\n4,\"[1, 1, 0]\"\n");
    db.import_file(&ok, &table("m", None)).unwrap();
    assert_eq!(
        q(
            &db,
            "SELECT typeof(embedding), length(embedding) FROM m WHERE id = 4"
        ),
        vec![vec![text("blob"), int(12)]]
    );
}

fn blob(s: &str) -> Value {
    Value::Blob(s.as_bytes().to_vec())
}

#[test]
fn the_documented_key_value_table_loads_from_csv_and_json_lines() {
    let d = dir("kv");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE kv(ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, \
         PRIMARY KEY (ns, k)) WITHOUT ROWID",
    )
    .unwrap();
    let c = put(&d, "kv.csv", "ns,k,v\napp,user:7,Ada\napp,7,\"\"\n");
    db.import_file(&c, &table("kv", None)).unwrap();
    let j = put(
        &d,
        "kv.jsonl",
        "{\"ns\": \"app\", \"k\": \"user:9\", \"v\": {\"a\": 1}}\n",
    );
    db.import_file(&j, &table("kv", None)).unwrap();
    assert_eq!(
        q(&db, "SELECT k, v FROM kv ORDER BY k"),
        vec![
            vec![blob("7"), blob("")],
            vec![blob("user:7"), blob("Ada")],
            vec![blob("user:9"), blob("{\"a\":1}")],
        ]
    );
}

#[test]
fn a_file_that_is_not_regular_is_refused_and_a_failed_import_in_a_transaction_undoes_only_itself() {
    let d = dir("tx");
    let db = Database::open_in_memory().unwrap();
    let mut o = table("t", None);
    o.format = Some(Format::Csv);
    #[cfg(unix)]
    {
        let e = db.import_file("/dev/null", &o).unwrap_err().to_string();
        assert!(e.contains("not a regular file"), "{e}");
    }
    let e = db.import_file(&d, &o).unwrap_err().to_string();
    assert!(e.contains("not a regular file"), "{e}");
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let good = put(&d, "good.csv", "id\n1\n2\n");
    let bad = put(&d, "bad.csv", "id\n3\n1\n");
    db.transaction(|tx| {
        tx.import_file(&good, &table("t", None))?;
        assert!(tx.import_file(&bad, &table("t", None)).is_err());
        tx.execute("INSERT INTO t VALUES (10)", &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        q(&db, "SELECT id FROM t ORDER BY id"),
        vec![vec![int(1)], vec![int(2)], vec![int(10)]]
    );
}

#[test]
fn an_undeclared_label_of_an_open_graph_becomes_a_table_unless_open_nodes_hold_it() {
    let d = dir("open");
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.cypher("CREATE (:Old {id: 1})", &[]).unwrap();
    let f = put(&d, "c.csv", "id,name\n1,Seoul\n");
    let e = db
        .import_file(&f, &node("Old", Some("id")))
        .unwrap_err()
        .to_string();
    assert!(e.contains("open graph") && e.contains("Old"), "{e}");
    let got = db.import_file(&f, &node("City", Some("id"))).unwrap();
    assert!(got.created);
    assert_eq!(
        q(
            &db,
            "SELECT count(*) FROM humemdb_open_node WHERE kind = 'City'"
        ),
        vec![vec![int(0)]]
    );
    assert_eq!(
        db.cypher("MATCH (c:City) RETURN c.name", &[])
            .unwrap()
            .to_values(),
        vec![vec![text("Seoul")]]
    );
}

#[test]
fn load_csv_stays_refused_and_names_the_function() {
    let db = Database::open_in_memory().unwrap();
    let e = db
        .cypher("LOAD CSV FROM 'x.csv' AS row RETURN row", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("import_file"), "{e}");
}

#[test]
fn the_format_comes_from_the_extension() {
    let d = dir("ext");
    let db = Database::open_in_memory().unwrap();
    let e = db
        .import_file(put(&d, "x.txt", "a\n1\n"), &table("t", None))
        .unwrap_err()
        .to_string();
    assert!(e.contains("format="), "{e}");
}

#[test]
fn ignore_skips_a_duplicate_key_but_not_a_row_that_breaks_another_rule() {
    let d = dir("ignore");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT NOT NULL); INSERT INTO t VALUES (1, 'a')",
    )
    .unwrap();
    let mut o = table("t", None);
    o.on_conflict = OnConflict::Ignore;
    let got = db
        .import_file(put(&d, "ok.csv", "id,name\n1,dup\n2,b\n"), &o)
        .unwrap();
    assert_eq!((got.rows, got.skipped), (2, 1));
    let e = db
        .import_file(put(&d, "bad.csv", "id,name\n3,c\n4,\n"), &o)
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 3") && e.contains("NOT NULL"), "{e}");
    assert_eq!(q(&db, "SELECT count(*) FROM t"), vec![vec![int(2)]]);
}

#[test]
fn a_table_that_rolls_back_on_conflict_cannot_end_the_callers_transaction() {
    let d = dir("rollback");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY ON CONFLICT ROLLBACK)")
        .unwrap();
    db.transaction(|tx| {
        tx.execute("INSERT INTO t VALUES (1)", &[])?;
        assert!(
            tx.import_file(put(&d, "t.csv", "id\n2\n1\n"), &table("t", None))
                .is_err()
        );
        tx.execute("INSERT INTO t VALUES (3)", &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        q(&db, "SELECT id FROM t ORDER BY id"),
        vec![vec![int(1)], vec![int(3)]]
    );
}

#[test]
fn the_two_ends_of_a_relationship_are_two_columns_that_match_the_table() {
    let d = dir("labels");
    let db = Database::open_in_memory().unwrap();
    db.import_file(put(&d, "p.csv", "id\n1\n"), &node("Person", Some("id")))
        .unwrap();
    db.import_file(put(&d, "c.csv", "id\n1\n"), &node("Company", Some("id")))
        .unwrap();
    let f = put(&d, "r.csv", "a,b\n1,1\n");
    db.import_file(&f, &rel("KNOWS", "Person", "Person", "a", "b"))
        .unwrap();
    let e = db
        .import_file(&f, &rel("KNOWS", "Company", "Person", "a", "b"))
        .unwrap_err()
        .to_string();
    assert!(e.contains("source of KNOWS is Person, not Company"), "{e}");
    let same = put(&d, "s.csv", "a\n1\n");
    let e = db
        .import_file(&same, &rel("KNOWS", "Person", "Person", "a", "a"))
        .unwrap_err()
        .to_string();
    assert!(e.contains("both a"), "{e}");
}

#[test]
fn an_integer_a_real_cannot_hold_keeps_the_column_text_when_mixed_with_decimals() {
    let d = dir("big");
    let db = Database::open_in_memory().unwrap();
    let f = put(&d, "t.csv", "a,b\n9007199254740993,1\n0.5,2\n");
    let got = db.import_file(&f, &table("t", None)).unwrap();
    assert_eq!(got.columns[0].1, "TEXT");
    let f = put(&d, "u.csv", "a\n9007199254740993\n5\n");
    assert_eq!(
        db.import_file(&f, &table("u", None)).unwrap().columns[0].1,
        "INTEGER"
    );
    assert_eq!(
        q(&db, "SELECT a FROM t ORDER BY b"),
        vec![vec![text("9007199254740993")], vec![text("0.5")]]
    );
}

#[test]
fn a_table_of_the_temp_schema_with_the_same_name_does_not_take_the_rows() {
    let d = dir("temp");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE orders(id INTEGER PRIMARY KEY)")
        .unwrap();
    db.import_file(put(&d, "o.csv", "id\n1\n2\n"), &table("orders", None))
        .unwrap();
    assert_eq!(
        q(&db, "SELECT count(*) FROM main.orders"),
        vec![vec![int(2)]]
    );
}

#[test]
fn keys_must_be_the_tables_keys_and_present_when_the_file_has_them() {
    let d = dir("keys");
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, n INTEGER)")
        .unwrap();
    let mut replace = table("items", None);
    replace.on_conflict = OnConflict::Replace;
    let e = db
        .import_file(put(&d, "a.csv", "name\nx\n"), &replace)
        .unwrap_err()
        .to_string();
    assert!(e.contains("needs the column id"), "{e}");
    let e = db
        .import_file(
            put(&d, "b.csv", "id,name\n1,x\n"),
            &table("items", Some("name")),
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("is not the key of items"), "{e}");
    let e = db
        .import_file(
            put(&d, "c.csv", "id,name\n1,Ada\n,Grace\n"),
            &table("items", None),
        )
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("line 3") && e.contains("key cannot be empty"),
        "{e}"
    );
    let e = db
        .import_file(
            put(&d, "d.jsonl", "{\"id\": 1, \"n\": [1]}\n"),
            &table("items", None),
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 1") && e.contains("column n"), "{e}");
    assert_eq!(q(&db, "SELECT count(*) FROM items"), vec![vec![int(0)]]);
}

#[test]
fn a_table_without_foreign_keys_on_src_and_dst_is_not_a_relationship_table() {
    let d = dir("nofk");
    let db = Database::open_in_memory().unwrap();
    db.import_file(put(&d, "p.csv", "id\n1\n"), &node("P", Some("id")))
        .unwrap();
    db.execute_batch("CREATE TABLE knows(src INTEGER, dst INTEGER)")
        .unwrap();
    let e = db
        .import_file(
            put(&d, "k.csv", "src,dst\n1,1\n"),
            &rel("knows", "P", "P", "src", "dst"),
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("no foreign keys on src and dst"), "{e}");
}

#[test]
fn json_columns_follow_the_order_of_the_file() {
    let d = dir("order");
    let f = put(
        &d,
        "o.jsonl",
        "{\"zeta\":1,\"alpha\":2,\"id\":1}\n{\"mid\":3,\"id\":2}\n",
    );
    let db = Database::open_in_memory().unwrap();
    let got = db.import_file(&f, &table("o", Some("id"))).unwrap();
    let names: Vec<_> = got.columns.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["zeta", "alpha", "id", "mid"]);
    let a = put(&d, "o.json", "[{\"b\":1,\"a\":2,\"id\":1}]");
    let got = db.import_file(&a, &table("oa", Some("id"))).unwrap();
    let names: Vec<_> = got.columns.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["b", "a", "id"]);
}

#[test]
fn a_negative_json_integer_beyond_64_bits_stays_text_like_a_positive_one() {
    let d = dir("negbig");
    let f = put(
        &d,
        "n.jsonl",
        "{\"id\":1,\"n\":-9223372036854775809,\"p\":18446744073709551616}\n{\"id\":2,\"n\":5,\"p\":6}\n",
    );
    let db = Database::open_in_memory().unwrap();
    let got = db.import_file(&f, &table("n", Some("id"))).unwrap();
    let cols: Vec<_> = got.columns.iter().map(|(_, t)| t.as_str()).collect();
    assert_eq!(cols, ["INTEGER", "TEXT", "TEXT"]);
    assert_eq!(
        q(&db, "SELECT n, p FROM n ORDER BY id"),
        vec![
            vec![text("-9223372036854775809"), text("18446744073709551616")],
            vec![text("5"), text("6")]
        ]
    );
}

#[test]
fn one_huge_element_of_a_json_array_is_refused_without_reading_it_whole() {
    let d = dir("huge");
    let mut body = String::from("[{\"id\":1,\"s\":\"");
    body.push_str(&"x".repeat(65 << 20));
    body.push_str("\"}]");
    let f = put(&d, "h.json", &body);
    let db = Database::open_in_memory().unwrap();
    let err = db
        .import_file(&f, &table("h", Some("id")))
        .unwrap_err()
        .to_string();
    assert!(err.contains("element 1: longer than 64 MiB"), "{err}");
    let n = q(&db, "SELECT count(*) FROM sqlite_master WHERE name = 'h'");
    assert_eq!(n, vec![vec![int(0)]]);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_node_label_with_a_space_is_imported_and_found_in_cypher() {
    let d = dir("spaced");
    let f = put(&d, "c.csv", "id,name\n1,Ada\n2,Grace\n");
    let db = Database::open_in_memory().unwrap();
    let got = db.import_file(&f, &node("my label", Some("id"))).unwrap();
    assert_eq!(got.name, "my label");
    assert!(got.created);
    assert_eq!(
        q(&db, "SELECT name FROM \"my label\" ORDER BY id"),
        vec![vec![text("Ada")], vec![text("Grace")]]
    );
    let r = db
        .cypher("MATCH (n:`my label`) RETURN n.name ORDER BY n.name", &[])
        .unwrap();
    assert_eq!(r.to_values(), vec![vec![text("Ada")], vec![text("Grace")]]);
    let t = put(&d, "t.csv", "a,b\n1,2\n");
    let rel = db
        .import_file(&t, &rel("knows", "my label", "my label", "a", "b"))
        .unwrap();
    assert!(
        rel.statement
            .unwrap()
            .contains("FROM `my label` TO `my label`")
    );
}

#[test]
fn a_key_that_looks_like_serde_jsons_raw_value_marker_is_kept() {
    let d = dir("marker");
    let f = put(
        &d,
        "m.jsonl",
        "{\"payload\":{\"$serde_json::private::RawValue\":\"0\"}}\n",
    );
    let db = Database::open_in_memory().unwrap();
    db.import_file(
        &f,
        &ImportOptions {
            kind: ImportKind::Documents { name: "m".into() },
            format: None,
            on_conflict: OnConflict::Fail,
        },
    )
    .unwrap();
    assert_eq!(
        q(&db, "SELECT doc FROM m"),
        vec![vec![text(
            "{\"payload\":{\"$serde_json::private::RawValue\":\"0\"}}"
        )]]
    );
    let a = put(
        &d,
        "m.json",
        "[{\"id\":1,\"p\":{\"$serde_json::private::RawValue\":\"0\"}}]",
    );
    // a table row captures values with RawValue, which cannot hold that key: a clear error
    let err = db
        .import_file(&a, &table("t", Some("id")))
        .unwrap_err()
        .to_string();
    assert!(err.contains("import the file as documents"), "{err}");
}

#[test]
fn a_repeated_key_takes_its_type_from_the_last_value_at_the_first_place() {
    let d = dir("dupkey");
    let f = put(&d, "d.jsonl", "{\"id\":\"discarded\",\"x\":1,\"id\":1}\n");
    let db = Database::open_in_memory().unwrap();
    let got = db.import_file(&f, &table("d", Some("id"))).unwrap();
    assert_eq!(
        got.columns,
        vec![
            ("id".to_owned(), "INTEGER".to_owned()),
            ("x".to_owned(), "INTEGER".to_owned())
        ]
    );
    assert_eq!(q(&db, "SELECT id, x FROM d"), vec![vec![int(1), int(1)]]);
}

#[test]
fn a_json_array_element_of_exactly_the_record_limit_after_a_comma_is_accepted() {
    let d = dir("exact");
    let (head, tail) = ("{\"id\":2,\"s\":\"", "\"}");
    let fill = "x".repeat((64 << 20) - head.len() - tail.len());
    let body = format!("[{{\"id\":1,\"s\":\"a\"}},\n  {head}{fill}{tail}]");
    let f = put(&d, "e.json", &body);
    let db = Database::open_in_memory().unwrap();
    assert_eq!(db.import_file(&f, &table("e", Some("id"))).unwrap().rows, 2);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_csv_row_over_several_lines_is_counted_as_a_whole() {
    let d = dir("longrow");
    // no line and no field is too long, the row is
    let half = "x".repeat(34 << 20);
    let f = put(&d, "r.csv", &format!("a,b\n\"{half}\n\",\"{half}\"\n"));
    let db = Database::open_in_memory().unwrap();
    let err = db
        .import_file(&f, &table("r", None))
        .unwrap_err()
        .to_string();
    assert!(err.contains("a record longer than 64 MiB"), "{err}");
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_label_with_a_backtick_is_imported_joined_and_found() {
    let d = dir("tick");
    let f = put(&d, "c.csv", "id,name\n1,Ada\n");
    let db = Database::open_in_memory().unwrap();
    db.import_file(&f, &node("a`b", Some("id"))).unwrap();
    let t = put(&d, "t.csv", "a,b\n1,1\n");
    db.import_file(&t, &rel("knows", "a`b", "a`b", "a", "b"))
        .unwrap();
    let r = db
        .cypher("MATCH (n:`a``b`)-[:knows]->(m) RETURN m.name", &[])
        .unwrap();
    assert_eq!(r.to_values(), vec![vec![text("Ada")]]);
}

#[test]
fn existing_json_table_validates_each_value_and_counts_repeated_keys_once() {
    let dir = dir("existing-discovery");
    for name in ["t.json", "t.jsonl"] {
        let file = |rows: &[&str]| {
            let input = if name == "t.json" {
                format!("[{}]", rows.join(","))
            } else {
                rows.join("\n")
            };
            put(&dir, name, &input)
        };
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT DEFAULT 'new', n TEXT);
             INSERT INTO t VALUES (1,'kept','before');",
        )
        .unwrap();
        let mut options = table("t", Some("id"));
        options.on_conflict = OnConflict::Replace;
        let path = file(&[
            r#"{"id":1,"n":1.20e-7}"#,
            r#"{"id":2,"n":123456789012345678901234567890}"#,
            r#"{"id":3,"label":"old","lab\u0065l":null}"#,
            r#"{"id":4,"label":"caf\u00e9"}"#,
        ]);
        db.import_file(path, &options).unwrap();
        let rows = || q(&db, "SELECT id,label,n FROM t ORDER BY id");
        let before = rows();
        assert_eq!(
            before,
            vec![
                vec![int(1), text("kept"), text("1.20e-7")],
                vec![int(2), text("new"), text("123456789012345678901234567890")],
                vec![int(3), Value::Null, Value::Null],
                vec![int(4), text("café"), Value::Null],
            ]
        );
        for bad in [
            r#"{"id":6,"n":1e999,"n":1}"#,
            r#"{"id":6,"label":"\uD800","label":"ok"}"#,
            r#"{"id":6,"late":true}"#,
            r#"{"id":6,"n":[1,]}"#,
            r#"{"id":6} false"#,
        ] {
            let path = file(&[r#"{"id":1,"label":"changed"}"#, bad]);
            assert!(db.import_file(path, &options).is_err(), "{name}: {bad}");
            assert_eq!(rows(), before);
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}
