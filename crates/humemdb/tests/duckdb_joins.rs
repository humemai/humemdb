//! DuckDB's `ANTI`, `SEMI`, `ASOF` and `POSITIONAL` joins (#696): SQLite reads the word as the
//! alias of the table before it, so the statement would run as a plain join and return wrong rows.
//! It is refused with the SQLite form; a real name `anti` keeps working.

use humemdb::{Database, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE trade (t INTEGER, sym TEXT, qty INTEGER);
         CREATE TABLE price (pt INTEGER, s TEXT, p REAL);
         INSERT INTO trade VALUES (5, 'a', 1), (9, 'a', 2);
         INSERT INTO price VALUES (1, 'a', 10.0), (6, 'a', 11.0);",
    )
    .unwrap();
    db
}

/// Every path that takes SQL gives the same refusal.
fn refused(db: &Database, sql: &str, form: &str) {
    let mut errors = vec![
        db.query(sql, &[]).err(),
        db.execute(sql, &[]).err(),
        db.execute_batch(sql).err(),
    ];
    let inside = db
        .transaction(|tx| {
            Ok(vec![
                tx.query(sql, &[]).err(),
                tx.execute(sql, &[]).err(),
                tx.execute_batch(sql).err(),
            ])
        })
        .unwrap();
    errors.extend(inside);
    let owned = db.begin().unwrap();
    errors.push(owned.query(sql, &[]).err());
    errors.push(owned.execute(sql, &[]).err());
    drop(owned);
    for e in errors {
        let e = e.unwrap_or_else(|| panic!("ran: {sql}")).to_string();
        assert!(e.contains("DuckDB's join"), "{sql}: {e}");
        assert!(e.contains(form), "{sql}: {e}");
    }
}

#[test]
fn the_four_joins_are_refused_with_the_sqlite_form() {
    let db = db();
    for (sql, form) in [
        (
            "SELECT t FROM trade ANTI JOIN price ON sym = s",
            "NOT EXISTS",
        ),
        (
            "SELECT t FROM trade SEMI JOIN price ON sym = s",
            "WHERE EXISTS",
        ),
        (
            "SELECT t, p FROM trade ASOF JOIN price ON sym = s AND t >= pt",
            "DESC LIMIT 1",
        ),
        (
            "SELECT t, p FROM trade POSITIONAL JOIN price",
            "row_number()",
        ),
    ] {
        refused(&db, sql, form);
    }
}

#[test]
fn other_spellings_of_the_table_and_the_join_are_refused_too() {
    let db = db();
    for (sql, form) in [
        (
            "SELECT t FROM trade ANTI LEFT JOIN price ON sym = s",
            "NOT EXISTS",
        ),
        (
            "SELECT t FROM trade anti left outer join price ON sym = s",
            "NOT EXISTS",
        ),
        (
            "SELECT t FROM trade ANTI INNER JOIN price ON sym = s",
            "NOT EXISTS",
        ),
        (
            "SELECT t FROM main.trade SEMI JOIN price ON sym = s",
            "WHERE EXISTS",
        ),
        (
            "SELECT t FROM \"trade\" SEMI JOIN price ON sym = s",
            "WHERE EXISTS",
        ),
        (
            "SELECT t FROM (SELECT * FROM trade) ANTI JOIN price ON sym = s",
            "NOT EXISTS",
        ),
        (
            "SELECT t FROM trade x ANTI JOIN price y ON sym = s",
            "NOT EXISTS",
        ),
        (
            "SELECT t FROM trade ASOF LEFT JOIN price ON sym = s AND t >= pt",
            "DESC LIMIT 1",
        ),
        (
            "SELECT t FROM json_each('[1]') ANTI JOIN price ON 1",
            "NOT EXISTS",
        ),
        (
            "SELECT t FROM trade POSITIONAL LEFT JOIN price",
            "row_number()",
        ),
    ] {
        refused(&db, sql, form);
    }
}

#[test]
fn a_real_name_keeps_working() {
    let db = db();
    for word in ["anti", "semi", "asof", "positional", "ANTI", "Semi"] {
        db.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {word}(sym TEXT, x INTEGER); DELETE FROM {word}; INSERT INTO {word} VALUES ('a', 7);"
        ))
        .unwrap_or_else(|e| panic!("{word}: {e}"));
        let q = |sql: String| db.query(&sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
        // with AS
        let r = q(format!(
            "SELECT {word}.t FROM trade AS {word} JOIN price ON {word}.sym = s"
        ));
        assert_eq!(r.len(), 4, "{word} AS");
        // with the table of that name, joined on either side
        let r = q(format!(
            "SELECT x FROM trade JOIN {word} ON trade.sym = {word}.sym"
        ));
        assert_eq!(r.len(), 2, "{word} table");
        let r = q(format!(
            "SELECT price.p FROM {word} JOIN price ON {word}.sym = price.s"
        ));
        assert_eq!(r.len(), 2, "{word} first table");
        // quoted, in each way SQLite quotes
        for quoted in [
            format!("\"{word}\""),
            format!("`{word}`"),
            format!("[{word}]"),
        ] {
            let r = q(format!("SELECT * FROM trade {quoted} JOIN price ON 1"));
            assert_eq!(r.len(), 4, "{quoted}");
        }
        // an alias that the statement refers to, and a star of it
        let r = q(format!(
            "SELECT {word}.* FROM trade {word} JOIN price ON {word}.sym = s"
        ));
        assert_eq!(r.len(), 4, "{word} alias");
        // a column of that name
        let r = q(format!(
            "SELECT {word} FROM (SELECT 1 AS {word}) JOIN price ON 1"
        ));
        assert_eq!(r.len(), 2, "{word} column");
    }
}

#[test]
fn the_word_in_a_string_a_comment_or_a_parameter_runs_as_before() {
    let db = db();
    let r = db
        .query(
            "SELECT t FROM trade /* ANTI JOIN */ JOIN price ON sym = s -- SEMI JOIN\n WHERE 'ASOF JOIN' <> 'x'",
            &[],
        )
        .unwrap();
    assert_eq!(r.len(), 4);
    let r = db
        .query(
            "SELECT ?, t FROM trade JOIN price ON 1 WHERE 'anti join' <> ?2",
            &[Value::Integer(1), Value::Text("x".into())],
        )
        .unwrap();
    assert_eq!(r.len(), 4);
}

#[test]
fn a_trigger_and_a_view_body_with_a_real_name_are_created() {
    let db = db();
    db.execute_batch(
        "CREATE TABLE log(n INTEGER);
         CREATE VIEW v AS SELECT anti.t FROM trade AS anti JOIN price x ON 1;
         CREATE TRIGGER g AFTER INSERT ON trade BEGIN
             INSERT INTO log SELECT count(*) FROM trade AS semi JOIN price ON semi.sym = s;
         END;
         INSERT INTO trade VALUES (11, 'a', 3);",
    )
    .unwrap();
    assert_eq!(db.query("SELECT * FROM v", &[]).unwrap().len(), 6);
    assert_eq!(db.query("SELECT * FROM log", &[]).unwrap().len(), 1);
}
