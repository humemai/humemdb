//! `DEFAULT current_timestamp()` in `CREATE NODE TABLE`, `CREATE REL TABLE`, and `ALTER TABLE ...
//! ADD` (#1366): the row gets the time it is inserted at, in the standard form of its type, from
//! Cypher, SQL, and an import.

use humemdb::{Database, Format, ImportKind, ImportOptions, OnConflict, Value};

const NOW: &str = "DEFAULT current_timestamp()";

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE NODE TABLE note(id SERIAL PRIMARY KEY, body STRING, created TIMESTAMPTZ {NOW}, \
         wall TIMESTAMP {NOW}); \
         CREATE REL TABLE follows(FROM note TO note, at TIMESTAMPTZ {NOW})"
    ))
    .unwrap();
    db
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql, &[]).unwrap().to_values()
}

fn text(v: &Value) -> &str {
    match v {
        Value::Text(t) => t,
        other => panic!("not text: {other:?}"),
    }
}

/// `YYYY-MM-DDThh:mm:ss`, then `.ffffff` only when the fraction is not zero, then `offset`.
fn standard(s: &str, offset: &str) -> bool {
    let Some(s) = s.strip_suffix(offset) else {
        return false;
    };
    let shape: String = s
        .chars()
        .map(|c| if c.is_ascii_digit() { '0' } else { c })
        .collect();
    shape == "0000-00-00T00:00:00"
        || (shape == "0000-00-00T00:00:00.000000" && !s.ends_with(".000000"))
}

/// Every default of the tables is in the standard form, and the two of a node are one time.
fn check(db: &Database, nodes: usize, relationships: usize) {
    let notes = rows(db, "SELECT created, wall FROM note");
    assert_eq!(notes.len(), nodes);
    for n in &notes {
        assert!(standard(text(&n[0]), "+00:00"), "{n:?}");
        assert!(standard(text(&n[1]), ""), "{n:?}");
        assert_eq!(text(&n[0]).strip_suffix("+00:00"), Some(text(&n[1])));
    }
    let edges = rows(db, "SELECT at FROM follows");
    assert_eq!(edges.len(), relationships);
    for e in &edges {
        assert!(standard(text(&e[0]), "+00:00"), "{e:?}");
    }
}

#[test]
fn cypher_and_sql_rows_get_the_time_in_the_standard_form() {
    let db = db();
    let made = db
        .cypher(
            "CREATE (a:note {body: 'a'})-[:follows]->(b:note {body: 'b'})",
            &[],
        )
        .unwrap();
    assert!(
        made.notices
            .iter()
            .any(|n| n.contains("takes its default current_timestamp(),")),
        "{:?}",
        made.notices
    );
    db.cypher("UNWIND [1, 2, 3] AS i CREATE (:note {body: 'u'})", &[])
        .unwrap();
    db.cypher("MERGE (n:note {id: 100}) ON CREATE SET n.body = 'm'", &[])
        .unwrap();
    db.execute("INSERT INTO note(body) VALUES ('sql')", &[])
        .unwrap();
    db.execute("INSERT INTO note DEFAULT VALUES", &[]).unwrap();
    check(&db, 8, 1);

    // the clock of the default and the clock of a statement are one, so a range finds the rows
    for column in ["created >= datetime()", "wall >= localdatetime()"] {
        let query = format!("MATCH (n:note) WHERE n.{column} - duration('PT1H') RETURN count(*)");
        let found = loop {
            match db.cypher(&query, &[]) {
                Ok(found) => break found.to_values(),
                Err(error) => {
                    let error = error.to_string();
                    let (_, sql) = error.split_once("run: ").expect(&error);
                    // the standard form needs no UPDATE: only the index
                    assert!(sql.starts_with("CREATE INDEX"), "{error}");
                    db.execute_batch(sql).unwrap();
                }
            }
        };
        assert_eq!(found, vec![vec![Value::Integer(8)]]);
    }
}

#[test]
fn an_imported_row_that_leaves_the_property_out_gets_the_time() {
    let db = db();
    let path = std::env::temp_dir().join(format!("humemdb-now-{}.jsonl", std::process::id()));
    // the second object has `created`, so the column is imported and the first lacks it
    std::fs::write(
        &path,
        "{\"body\": \"x\"}\n{\"body\": \"y\", \"created\": \"2020-01-02T03:04:05+00:00\"}\n",
    )
    .unwrap();
    let options = ImportOptions {
        kind: ImportKind::Node {
            label: "note".into(),
            key: None,
        },
        format: Some(Format::JsonLines),
        on_conflict: OnConflict::Fail,
    };
    db.import_file(&path, &options).unwrap();
    std::fs::remove_file(&path).unwrap();
    let got = rows(&db, "SELECT created, wall FROM note ORDER BY body");
    assert!(standard(text(&got[0][0]), "+00:00"), "{got:?}");
    assert!(standard(text(&got[0][1]), ""), "{got:?}");
    assert_eq!(text(&got[1][0]), "2020-01-02T03:04:05+00:00");
}

/// A fraction of zero is left out, as Python's `isoformat()` does.
#[test]
fn a_whole_second_has_no_fraction() {
    let db = db();
    for sql in rows(
        &db,
        "SELECT dflt_value FROM pragma_table_info('note') WHERE name IN ('created', 'wall')",
    ) {
        let default = text(&sql[0]);
        for (at, want) in [
            ("2026-01-02 03:04:05", "2026-01-02T03:04:05"),
            ("2026-01-02 03:04:05.007", "2026-01-02T03:04:05.007000"),
            ("2026-01-02 03:04:00.000", "2026-01-02T03:04:00"),
        ] {
            let value = rows(
                &db,
                &format!("SELECT {}", default.replace("'now'", &format!("'{at}'"))),
            );
            assert_eq!(
                text(&value[0][0])
                    .strip_suffix("+00:00")
                    .unwrap_or(text(&value[0][0])),
                want
            );
        }
    }
}

#[test]
fn alter_table_adds_it_to_a_table_without_rows_only() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE NODE TABLE note(id SERIAL PRIMARY KEY, body STRING)")
        .unwrap();
    db.cypher(
        &format!("ALTER TABLE note ADD created TIMESTAMPTZ {NOW}"),
        &[],
    )
    .unwrap();
    db.execute(
        &format!("ALTER TABLE note ADD wall TIMESTAMP {NOW} NOT NULL"),
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:note {body: 'a'})", &[]).unwrap();
    assert!(standard(
        text(&rows(&db, "SELECT created FROM note")[0][0]),
        "+00:00"
    ));

    let error = db
        .cypher(
            &format!("ALTER TABLE note ADD later TIMESTAMPTZ {NOW}"),
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("holds rows") && error.contains("without DEFAULT"),
        "{error}"
    );
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) FROM pragma_table_info('note') WHERE name = 'later'"
        ),
        vec![vec![Value::Integer(0)]]
    );
    // there already: nothing to add, whatever the table holds
    db.cypher(
        &format!("ALTER TABLE note ADD IF NOT EXISTS created TIMESTAMPTZ {NOW}"),
        &[],
    )
    .unwrap();
}

#[test]
fn a_table_that_is_made_again_keeps_the_default() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT body FOR (n:note) REQUIRE n.body IS NOT NULL",
        &[],
    )
    .unwrap_or_else(|e| panic!("{e}"));
    db.cypher("CREATE (:note {body: 'a'})", &[]).unwrap();
    check(&db, 1, 0);

    // a table that a constraint made, which the declaration completes
    let db = Database::open_in_memory().unwrap();
    db.cypher(
        "CREATE CONSTRAINT k FOR (n:tag) REQUIRE n.name IS UNIQUE",
        &[],
    )
    .unwrap();
    db.execute_batch(&format!(
        "CREATE NODE TABLE tag(id SERIAL, name STRING, created TIMESTAMPTZ {NOW}, PRIMARY KEY (id))"
    ))
    .unwrap();
    db.cypher("CREATE (:tag {name: 'x'})", &[]).unwrap();
    assert!(standard(
        text(&rows(&db, "SELECT created FROM tag")[0][0]),
        "+00:00"
    ));
}

#[test]
fn other_functions_and_types_are_refused() {
    let db = Database::open_in_memory().unwrap();
    for (column, want) in [
        (
            "d DATE DEFAULT current_timestamp()",
            "TIMESTAMP or TIMESTAMPTZ property, not DATE",
        ),
        ("d STRING DEFAULT current_timestamp()", "not STRING"),
        (
            "d TIMESTAMP DEFAULT now()",
            "the one function after DEFAULT is current_timestamp()",
        ),
        (
            "d STRING DEFAULT gen_random_uuid()",
            "the one function after DEFAULT",
        ),
        (
            "d TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
            "with its parentheses",
        ),
        ("d TIMESTAMP DEFAULT current_timestamp(3)", "no argument"),
    ] {
        let error = db
            .cypher(
                &format!("CREATE NODE TABLE t(id SERIAL PRIMARY KEY, {column})"),
                &[],
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains(want), "{column}: {error}");
    }
}
