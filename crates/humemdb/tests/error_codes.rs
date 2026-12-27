//! Every error has a code from one list, which the docs name, and the advice apart (#999).

use humemdb::{Database, ERROR_CODES, Error, Value};

fn fails(db: &Database, sql: &str) -> Error {
    db.query(sql, &[]).unwrap_err()
}

#[test]
fn every_kind_of_error_has_a_listed_code() {
    let kinds = [
        Error::Sqlite(rusqlite::Error::InvalidQuery),
        Error::Cypher(humemdb_cypher::Error::Mapping(
            humemdb_cypher::mapping::MappingError::NoLabel("t".into()),
        )),
        Error::Refused {
            feature: "x".into(),
            fix: String::new(),
        },
        Error::Statement {
            code: "Neo.ClientError.Statement.ArithmeticError".into(),
            message: "x".into(),
        },
        Error::ParameterMissing("x".into()),
        Error::SqliteTooOld {
            version: "3".into(),
        },
        Error::Open("x".into()),
        Error::Program("x".into()),
        Error::Misuse("x".into()),
        Error::Busy("x".into()),
        Error::Corrupt("x".into()),
        Error::Rollback("x".into()),
        Error::ResultTooLarge("x".into()),
        Error::Data("x".into()),
    ];
    for e in kinds {
        assert!(ERROR_CODES.contains(&e.code()), "{e:?}: {}", e.code());
        assert_eq!(e.fix(), None, "{e:?}");
    }
}

#[test]
fn the_docs_list_the_codes() {
    let page = include_str!("../../../docs/errors.md");
    let listed: Vec<&str> = page
        .split("## Codes")
        .nth(1)
        .unwrap()
        .lines()
        .filter_map(|l| l.strip_prefix("| `")?.split('`').next())
        .collect();
    assert_eq!(listed, ERROR_CODES);
}

#[test]
fn errors_of_real_calls() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n TEXT)", &[])
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'a')", &[]).unwrap();
    assert_eq!(fails(&db, "SELEC 1").code(), "syntax");
    assert_eq!(fails(&db, "SELECT * FROM missing").code(), "invalid");
    // a name in the message is not a syntax error
    assert_eq!(
        fails(&db, "SELECT * FROM \"near \"\"x\"\": syntax error\"").code(),
        "invalid"
    );
    assert_eq!(fails(&db, "SELECT 'a").code(), "syntax");
    db.execute("CREATE VIRTUAL TABLE f USING fts5(x)", &[])
        .unwrap();
    for text in ["\"open", "a AND"] {
        let e = db
            .query("SELECT x FROM f WHERE f MATCH ?", &[text.into()])
            .unwrap_err();
        assert_eq!(e.code(), "syntax", "{e}");
    }
    assert_eq!(
        fails(&db, "INSERT INTO t VALUES (1, 'b')").code(),
        "constraint"
    );
    assert_eq!(
        db.query("SELECT ?", &[Value::Integer(1), Value::Integer(2)])
            .unwrap_err()
            .code(),
        "parameter"
    );
    let cypher = |q: &str| db.cypher(q, &[]).unwrap_err();
    assert_eq!(cypher("MATCH (").code(), "syntax");
    assert_eq!(cypher("MATCH (n:t) RETURN $missing").code(), "parameter");
    let refused = cypher("MATCH (n:t) SET n:other");
    assert_eq!(refused.code(), "refused");
    assert!(refused.to_string().ends_with(refused.fix().unwrap()));
}

#[test]
fn the_advice_is_apart_and_still_in_the_message() {
    let db = Database::open_in_memory().unwrap();
    for (sql, advice) in [
        ("PRAGMA query_only = ON", "leave it off"),
        ("SELECT '1'::int", "CAST("),
        ("SELECT 1\0", "remove it"),
    ] {
        let e = fails(&db, sql);
        assert_eq!(e.code(), "misuse", "{e}");
        let fix = e.fix().unwrap_or_else(|| panic!("no advice: {e}"));
        assert!(fix.contains(advice), "{fix}");
        assert!(e.to_string().contains(fix), "{e}");
    }
}

#[test]
fn a_value_the_vector_index_refuses_gives_its_advice_apart() {
    let dir = std::env::temp_dir().join(format!("humemdb-codes-vector-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("v.db")).unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, e BLOB)", &[])
        .unwrap();
    db.execute("CREATE VECTOR INDEX ix ON t(e) WITH (dimensions = 2)", &[])
        .unwrap();
    db.execute("CREATE TABLE half(id INTEGER PRIMARY KEY, e BLOB)", &[])
        .unwrap();
    db.execute(
        "CREATE VECTOR INDEX hx ON half(e) WITH (dimensions = 2, type = 'float16')",
        &[],
    )
    .unwrap();
    for (write, advice) in [
        (
            "INSERT INTO t VALUES (1, 'abc')",
            "write it with vector_from_json",
        ),
        (
            "INSERT INTO half VALUES (1, vector_from_json('[1, 2]'))",
            "write it with vector16(?)",
        ),
        (
            "INSERT INTO t VALUES (1, vector16('[1, 2]'))",
            "write the float32 vector, or vector_from_json(",
        ),
    ] {
        let e = db.execute(write, &[]).unwrap_err();
        assert_eq!(e.code(), "invalid", "{e}");
        let fix = e.fix().unwrap_or_else(|| panic!("no advice: {e}"));
        assert!(fix.starts_with(advice), "{fix}");
        assert!(e.to_string().ends_with(fix), "{e}");
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The advice that stood only in the message before (#1134).
#[test]
fn every_advice_after_a_colon_is_in_fix() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n TEXT)", &[])
        .unwrap();
    db.execute("CREATE TABLE nokey(a INTEGER)", &[]).unwrap();
    db.execute("CREATE TABLE person(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    db.execute(
        "CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), \
         dst INTEGER NOT NULL REFERENCES person(id))",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO person VALUES (1), (2)", &[])
        .unwrap();
    db.execute("INSERT INTO knows VALUES (1, 1, 2)", &[])
        .unwrap();
    let check = |e: Error, advice: &str| {
        assert_eq!(e.fix(), Some(advice), "{e}");
        assert!(e.to_string().ends_with(advice), "{e}");
    };
    let cypher = |q: &str| db.cypher(q, &[]).unwrap_err();
    check(
        cypher("RETURN abs('x')"),
        "convert it, as in abs(toInteger(x))",
    );
    check(
        db.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (nokey)", &[])
            .unwrap_err(),
        "add KEY (column, ...) to say which columns identify a row",
    );
    check(
        db.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (gone)", &[])
            .unwrap_err(),
        "create it first, or fix the name (tables: t, nokey, person, knows)",
    );
    check(
        db.cypher("MATCH (p:person {id: 1}) DELETE p", &[])
            .unwrap_err(),
        "delete them in the statement, or use DETACH DELETE",
    );
    check(
        fails(&db, "SELECT vector_distance('[1]', '[1]', 'bad')"),
        "use 'cosine', 'l2' or 'ip'",
    );
    // a value with the words of another advice is not taken for it
    check(
        fails(&db, "SELECT vector_distance('[1]', '[1]', 'a: pass bytes')"),
        "use 'cosine', 'l2' or 'ip'",
    );
    // and neither is a name of the user's
    db.execute(
        "CREATE TABLE c(a, CONSTRAINT \"update item\" CHECK (a > 0))",
        &[],
    )
    .unwrap();
    assert_eq!(fails(&db, "INSERT INTO c VALUES (0)").fix(), None);
    assert_eq!(fails(&db, "SELECT * FROM \"update items\"").fix(), None);
}
