//! The rows of a result are one flat buffer of cells, with every text in one string (#331). These
//! cases read results back through the public accessors and compare them with the owned values,
//! so a wrong offset, a cell of another kind, or a text that crossed into its neighbour's range
//! fails them; the layout of the old `Vec<Vec<Value>>` had none of those faults to find.

use humemdb::{CellRef, Database, Error, Value};

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE m (id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT, x BLOB)",
        &[],
    )
    .unwrap();
    db
}

#[test]
fn every_sqlite_type_round_trips_through_the_cells() {
    let db = database();
    db.execute(
        "INSERT INTO m VALUES (1, 7, 1.5, 'hello', x'00ff01'), (2, NULL, NULL, NULL, NULL), \
         (3, -9223372036854775808, -0.0, '', x''), (4, 9223372036854775807, 1e300, 'wörld ✓', x'61')",
        &[],
    )
    .unwrap();
    let rows = db
        .query("SELECT id, a, b, s, x FROM m ORDER BY id", &[])
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(&*rows.columns, ["id", "a", "b", "s", "x"]);
    assert_eq!(
        rows.to_values(),
        vec![
            vec![
                1.into(),
                7.into(),
                Value::Real(1.5),
                "hello".into(),
                Value::Blob(vec![0, 255, 1])
            ],
            vec![2.into(), Value::Null, Value::Null, Value::Null, Value::Null],
            vec![
                3.into(),
                i64::MIN.into(),
                Value::Real(-0.0),
                "".into(),
                Value::Blob(vec![])
            ],
            vec![
                4.into(),
                i64::MAX.into(),
                Value::Real(1e300),
                "wörld ✓".into(),
                Value::Blob(vec![b'a'])
            ],
        ]
    );
    // the same through the borrowed accessors: a text is a slice of the one string
    assert_eq!(rows.row(0).get(3), CellRef::Text("hello"));
    assert_eq!(rows.row(1).get(3), CellRef::Null);
    assert_eq!(rows.row(2).get(3), CellRef::Text(""));
    assert_eq!(rows.row(3).get(3), CellRef::Text("wörld ✓"));
    assert_eq!(rows.row(0).get(4), CellRef::Blob(&[0, 255, 1]));
    assert_eq!(rows.row(2).get(4), CellRef::Blob(&[]));
    assert_eq!(rows.row(3).get(4), CellRef::Blob(b"a"));
    assert_eq!(rows.row(0).get(2), CellRef::Real(1.5));
    assert_eq!(rows.row(2).get(1), CellRef::Integer(i64::MIN));
}

#[test]
fn texts_of_many_rows_do_not_run_into_each_other() {
    let db = database();
    db.execute_batch(
        "WITH RECURSIVE c(n) AS (VALUES(0) UNION ALL SELECT n + 1 FROM c WHERE n < 999) \
         INSERT INTO m (id, s, x) SELECT n, substr('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 1, n % 37) || n, \
         CAST(substr('bbbb', 1, n % 5) AS BLOB) FROM c",
    )
    .unwrap();
    let rows = db.query("SELECT s, x, id FROM m ORDER BY id", &[]).unwrap();
    assert_eq!(rows.len(), 1000);
    for (n, row) in rows.iter().enumerate() {
        let want = format!("{}{n}", "a".repeat(n % 37));
        assert_eq!(row.get(0), CellRef::Text(&want), "row {n}");
        assert_eq!(row.get(1), CellRef::Blob("b".repeat(n % 5).as_bytes()));
        assert_eq!(row.get(2), CellRef::Integer(n as i64));
    }
    // the column iterator starts where it is told
    let ids: Vec<_> = rows.column(2, 997).collect();
    assert_eq!(
        ids,
        [
            CellRef::Integer(997),
            CellRef::Integer(998),
            CellRef::Integer(999)
        ]
    );
    assert_eq!(rows.column(0, 5000).count(), 0);
}

#[test]
fn text_that_is_not_utf8_reads_with_replacement_characters_as_before() {
    let db = database();
    // SQLite keeps the bytes of a CAST to TEXT as they are
    let rows = db
        .query("SELECT CAST(x'61ff62' AS TEXT), 'after'", &[])
        .unwrap();
    assert_eq!(rows.row(0).get(0), CellRef::Text("a\u{fffd}b"));
    assert_eq!(rows.row(0).get(1), CellRef::Text("after"));
    assert_eq!(rows.to_values()[0][0], Value::Text("a\u{fffd}b".into()));
}

#[test]
fn a_result_without_rows_has_its_columns_and_no_cells() {
    let db = database();
    let rows = db.query("SELECT id, s FROM m", &[]).unwrap();
    assert!(rows.is_empty());
    assert_eq!(&*rows.columns, ["id", "s"]);
    assert!(rows.get(0).is_none());
    assert_eq!(rows.iter().count(), 0);
    assert_eq!(rows.to_values(), Vec::<Vec<Value>>::new());
}

#[test]
fn cypher_values_keep_their_kinds() {
    let db = Database::open_in_memory().unwrap();
    let rows = db
        .cypher(
            "RETURN 1 AS i, 2.5 AS f, 'x' AS s, true AS b, null AS n, [1, 'a'] AS l, \
             {k: 'v'} AS m, date('2026-01-31') AS d",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    let row = rows.row(0);
    assert_eq!(row.len(), 8);
    assert_eq!(row.get(0), CellRef::Integer(1));
    assert_eq!(row.get(1), CellRef::Real(2.5));
    assert_eq!(row.get(2), CellRef::Text("x"));
    assert_eq!(row.get(3), CellRef::Boolean(true));
    assert_eq!(row.get(4), CellRef::Null);
    // lists and maps are the values themselves
    assert_eq!(
        row.get(5),
        CellRef::Other(&Value::List(vec![1.into(), "a".into()]))
    );
    assert!(matches!(row.get(6), CellRef::Other(Value::Map(m)) if m.len() == 1));
    // a date comes as ISO-8601 text, with the column's type in `types`
    assert_eq!(row.get(7), CellRef::Text("2026-01-31"));
    assert_eq!(rows.types().len(), 8);
}

#[test]
fn rows_compare_by_value() {
    let db = database();
    db.execute("INSERT INTO m (id, s) VALUES (1, 'a'), (2, 'b')", &[])
        .unwrap();
    let a = db.query("SELECT id, s FROM m ORDER BY id", &[]).unwrap();
    let b = db.query("SELECT id, s FROM m ORDER BY id", &[]).unwrap();
    let c = db
        .query("SELECT id, s FROM m ORDER BY id DESC", &[])
        .unwrap();
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_eq!(a.clone(), a);
    assert_eq!(a.row(1), vec![Value::from(2), Value::from("b")]);
}

/// More than 4 GiB of text in one result is an error that names the fix, not a wrapped offset.
/// It reads 6 rows of 800 MB and holds about 8 GB while it does, so it runs only when asked:
/// `cargo test -p humemdb --test row_cells -- --ignored`.
#[test]
#[ignore = "holds about 8 GB of memory"]
fn more_than_4_gib_of_text_is_refused_with_the_fix() {
    let db = Database::open_in_memory().unwrap();
    let r = db.query(
        "WITH RECURSIVE c(n) AS (VALUES(1) UNION ALL SELECT n + 1 FROM c WHERE n < 6) \
         SELECT hex(zeroblob(400000000)) FROM c",
        &[],
    );
    match r {
        Err(Error::ResultTooLarge(m)) => assert!(m.contains("add LIMIT"), "{m}"),
        other => panic!("expected ResultTooLarge, got {:?}", other.map(|r| r.len())),
    }
}
