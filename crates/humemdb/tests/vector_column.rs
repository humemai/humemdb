//! Sized vector declarations on ordinary SQLite tables, without a vector index.

use humemdb::{Database, Value};
use humemdb_vector_form::{float16, float32};

#[test]
fn values_are_packed_before_returning_and_triggers() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        r#"CREATE TABLE t(id INTEGER PRIMARY KEY, "v x" VECTOR ( 2 ), h HalfVec(2),
                          note TEXT, size AS (length(h)));
           CREATE TABLE seen(v, h);
           CREATE TRIGGER capture AFTER INSERT ON t BEGIN
             INSERT INTO seen VALUES (new."v x", new.h);
           END;"#,
    )
    .unwrap();
    let rows = db
        .query(
            r#"INSERT INTO t VALUES (1, vector_from_json(?1), vector16(json_array(1, 2)), ?1)
           RETURNING "v x", h, note, size"#,
            &[Value::from("[3,4]")],
        )
        .unwrap()
        .to_values();
    let v = Value::Blob(float32(&[3., 4.]));
    let h = Value::Blob(float16(&[1., 2.]).unwrap());
    assert_eq!(
        rows,
        vec![vec![
            v.clone(),
            h.clone(),
            Value::from("[3,4]"),
            Value::from(5i64)
        ]]
    );
    assert_eq!(
        db.query("SELECT * FROM seen", &[]).unwrap().to_values(),
        vec![vec![v, h]]
    );
    db.execute_batch(
        r#"INSERT INTO t (h, id, "v x") VALUES
                     (vector16('[2,3]'), 2, NULL), (vector16('[4,5]'), 3, vector_from_json('[1,2]'));"#,
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT count(*) FROM t WHERE typeof(h) = 'blob'", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::from(3i64)]]
    );
}

#[test]
fn constraints_apply_without_an_index_and_to_writes_inside_triggers() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(v vector(2), h halfvec(2));
         CREATE TABLE src(v);
         CREATE TRIGGER push AFTER INSERT ON src BEGIN INSERT INTO t(v) VALUES (new.v); END;
         INSERT INTO t VALUES (NULL, NULL);",
    )
    .unwrap();
    for sql in [
        "INSERT INTO t(v) VALUES ('[1]')",
        "INSERT INTO t(v) VALUES ('[1,2,3]')",
        "INSERT INTO t(v) VALUES ('[1,true]')",
        "INSERT INTO t(v) VALUES ('[1,1e99]')",
        "INSERT INTO t(h) VALUES ('[1,70000]')",
        "INSERT INTO t(v) VALUES (vector16('[1,2]'))",
        "INSERT INTO t(h) VALUES (vector_from_json('[1,2]'))",
        "INSERT INTO t(v) VALUES (X'0000807f00000000')",
        "INSERT INTO t(h) VALUES (X'007c000005')",
        "INSERT INTO t(h) VALUES (X'0000000000')",
        "INSERT INTO src VALUES (X'01020304')",
        "UPDATE t SET v = '[0, 1, 2]'",
        "UPDATE t SET h = 3",
    ] {
        assert!(db.execute(sql, &[]).is_err(), "{sql}");
    }
    assert_eq!(
        db.query("SELECT * FROM t", &[]).unwrap().to_values(),
        vec![vec![Value::Null, Value::Null]]
    );
    assert_eq!(
        db.query("SELECT count(*) FROM src", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::from(0i64)]]
    );
}

#[test]
fn updates_and_upserts_preserve_nonvector_values_and_parameter_order() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v vector(2), note TEXT);
                      INSERT INTO t VALUES (1, vector_from_json('[1,2]'), 'original');",
    )
    .unwrap();
    db.execute(
        "UPDATE t SET note = ?, v = CASE WHEN id = ? THEN vector_from_json(?) ELSE v END WHERE id = ?",
        &[
            Value::from("[5,6]"),
            Value::from(1i64),
            Value::from("[3,4]"),
            Value::from(1i64),
        ],
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT v, note FROM t", &[]).unwrap().to_values(),
        vec![vec![Value::Blob(float32(&[3., 4.])), Value::from("[5,6]")]]
    );
    db.execute(
        "INSERT INTO t(id, v) VALUES (1, vector_from_json('[2,3]'))
                ON CONFLICT(id) DO UPDATE SET v = vector_from_json(json_array(8, 9))",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT v FROM t", &[]).unwrap().to_values(),
        vec![vec![Value::Blob(float32(&[8., 9.]))]]
    );
}

#[test]
fn malformed_script_parts_still_reach_sqlite_and_undo_the_batch() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t(v vector(2))").unwrap();
    for sql in [
        "123",
        "(SELECT 1)",
        "INSERT INTO t VALUES (vector_from_json('[1,2]')); )",
    ] {
        assert!(db.execute_batch(sql).is_err(), "{sql}");
    }
    assert!(
        db.query("SELECT * FROM t", &[])
            .unwrap()
            .to_values()
            .is_empty()
    );
}

#[test]
fn cached_insert_uses_the_current_column_constraint_after_rollback() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t(v vector(2))").unwrap();
    let insert = "INSERT INTO t VALUES (?1)";
    let value = [Value::from("[1,2]")];
    let tx = db.begin().unwrap();
    tx.execute_batch("DROP TABLE t; CREATE TABLE t(v TEXT)")
        .unwrap();
    tx.execute(insert, &value).unwrap();
    tx.rollback().unwrap();
    assert!(db.execute(insert, &value).is_err());
    db.execute(insert, &[Value::Blob(float32(&[1., 2.]))])
        .unwrap();
    db.execute_batch("DROP TABLE t; CREATE TABLE t(v TEXT)")
        .unwrap();
    db.execute(insert, &value).unwrap();
    assert_eq!(
        db.query("SELECT v FROM t", &[]).unwrap().to_values(),
        vec![value.to_vec()]
    );
}

#[test]
fn add_column_and_invalid_declarations() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER); INSERT INTO t VALUES (1);
                      ALTER TABLE t ADD COLUMN v halfvec(2) DEFAULT '[1,2]'",
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT v FROM t", &[]).unwrap().to_values(),
        vec![vec![Value::Blob(float16(&[1., 2.]).unwrap())]]
    );
    for ty in ["vector(0)", "vector(-1)", "halfvec(4097)", "vector(1,2)"] {
        let sql = format!("CREATE TABLE bad(v {ty})");
        assert!(db.execute(&sql, &[]).is_err(), "{sql}");
    }
    for (ty, says) in [
        ("vector(8)", "must have 8 dimensions"),
        ("halfvec(8)", "must have 8 dimensions"),
        ("i8vec(8)", "must have 8 dimensions"),
        ("u8vec(8)", "must have 8 dimensions"),
        ("bitvec(8)", "must have 8 dimensions"),
        ("sq8vec(8)", "this one has 0"),
    ] {
        let sql = format!("CREATE TABLE bad(v {ty} DEFAULT '[]')");
        let e = db.execute(&sql, &[]).unwrap_err().to_string();
        assert!(e.contains(says), "{sql}: {e}");
    }
    db.execute_batch(
        "CREATE TABLE ordinary(v vector, h halfvec, note TEXT);
                      INSERT INTO ordinary VALUES ('[1,2]', '[3]', 'vector(2)');",
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT v FROM ordinary", &[]).unwrap().to_values(),
        vec![vec![Value::from("[1,2]")]]
    );
}
