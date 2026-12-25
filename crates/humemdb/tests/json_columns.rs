//! A column that `CREATE TABLE` declares `JSON` is a JSON property (#1026), and what SQL wrote
//! into it reads with a clear answer or a clear error.

use humemdb::{Database, Value};

fn memory() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE memory(id INTEGER PRIMARY KEY, tags json)")
        .unwrap();
    db
}

fn rows(db: &Database, cypher: &str) -> Vec<Vec<Value>> {
    db.cypher(cypher, &[])
        .unwrap_or_else(|e| panic!("{cypher}: {e}"))
        .to_values()
}

fn texts(items: &[&str]) -> Value {
    Value::List(items.iter().map(|s| Value::Text((*s).into())).collect())
}

#[test]
fn a_list_goes_in_and_reads_back_as_a_list() {
    let db = memory();
    db.cypher("CREATE (:memory {id: 1, tags: ['a', 'b']})", &[])
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (m:memory) RETURN m.tags, size(m.tags), 'a' IN m.tags"
        ),
        [[texts(&["a", "b"]), Value::Integer(2), Value::Boolean(true)]]
    );
    assert_eq!(
        rows(&db, "MATCH (m:memory) UNWIND m.tags AS t RETURN t"),
        [[Value::Text("a".into())], [Value::Text("b".into())]]
    );
    db.cypher("MATCH (m:memory) SET m.tags = $t", &[("t", texts(&["c"]))])
        .unwrap();
    assert_eq!(
        rows(&db, "MATCH (m:memory) RETURN m.tags"),
        [[texts(&["c"])]]
    );
    for value in ["'s'", "true", "1.5", "1"] {
        let query = format!("MATCH (m:memory) SET m.tags = {value}");
        let error = db.cypher(&query, &[]).expect_err(value).to_string();
        assert!(error.contains("takes a list"), "{value}: {error}");
    }
}

#[test]
fn what_sql_wrote_reads_as_the_json_value_it_is_or_as_its_text() {
    let db = memory();
    db.execute_batch(
        "INSERT INTO memory VALUES (1, '12'), (2, '1.5'), (3, NULL), (4, 'null'), (5, '\"s\"'), \
         (6, 'true'), (7, '{\"k\": 1}'), (8, 'not json'), (9, '[1')",
    )
    .unwrap();
    let got: Vec<Value> = rows(&db, "MATCH (m:memory) RETURN m.tags ORDER BY m.id")
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect();
    let text = |s: &str| Value::Text(s.into());
    assert_eq!(got[0], Value::Integer(12));
    assert_eq!(got[1], Value::Real(1.5));
    assert_eq!(got[2], Value::Null);
    assert_eq!(got[3], Value::Null);
    assert_eq!(got[4], text("s"));
    assert_eq!(got[5], Value::Boolean(true));
    assert!(matches!(got[6], Value::Map(_)), "{:?}", got[6]);
    assert_eq!(got[7], text("not json"));
    assert_eq!(got[8], text("[1"));
    // a statement that does not read the column, or only hands it over, is not broken
    assert_eq!(rows(&db, "MATCH (m:memory) RETURN m.id").len(), 9);
    assert_eq!(rows(&db, "MATCH (m:memory) RETURN m").len(), 9);
    // nor is one that compares it with its text
    assert_eq!(
        rows(
            &db,
            "MATCH (m:memory) WHERE m.tags = 'not json' RETURN m.id"
        ),
        [[Value::Integer(8)]]
    );
    // one that looks inside says what is wrong and how to find the row
    for read in ["size(m.tags)", "'a' IN m.tags", "m.tags[0]", "collect(m)"] {
        let query = format!("MATCH (m:memory {{id: 8}}) RETURN {read}");
        let error = db.cypher(&query, &[]).expect_err(read).to_string();
        assert!(error.contains("json_valid(<column>)"), "{read}: {error}");
    }
}

#[test]
fn the_types_that_stay_numbers_are_named_in_the_refusal() {
    for declared in ["JSONB", "DATE", "DATETIME", "TIMESTAMP"] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, tags {declared})"
        ))
        .unwrap();
        db.cypher("CREATE (:memory {id: 1})", &[]).unwrap();
        for (query, params) in [
            ("CREATE (:memory {id: 2, tags: ['a']})", Value::Null),
            ("MATCH (m:memory) SET m.tags = 'x'", Value::Null),
            (
                "UNWIND $rows AS row CREATE (:memory {id: row.id, tags: row.tags})",
                Value::List(vec![Value::Map(
                    [
                        ("id".to_owned(), Value::Integer(3)),
                        ("tags".to_owned(), Value::Text("x".into())),
                    ]
                    .into_iter()
                    .collect(),
                )]),
            ),
        ] {
            let error = db
                .cypher(query, &[("rows", params)])
                .expect_err(query)
                .to_string();
            assert!(
                error.contains(&format!("declared {declared}"))
                    && !error.contains("declared float"),
                "{declared} {query}: {error}"
            );
            assert_eq!(
                error.contains("declare the column JSON"),
                declared == "JSONB",
                "{error}"
            );
        }
    }
}

#[test]
fn an_import_and_a_full_text_index_work_on_a_json_column() {
    let db = memory();
    let dir = std::env::temp_dir().join(format!("humemdb-json-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("memory.jsonl");
    std::fs::write(&file, "{\"id\": 1, \"tags\": [\"apple\", \"pear\"]}\n").unwrap();
    db.import_file(
        &file,
        &humemdb::ImportOptions {
            kind: humemdb::ImportKind::Table {
                name: "memory".into(),
                key: None,
            },
            format: None,
            on_conflict: Default::default(),
        },
    )
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX tags IF NOT EXISTS FOR (m:memory) ON EACH [m.tags]",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "CALL db.index.fulltext.queryNodes('tags', 'pear') YIELD node RETURN node.tags"
        ),
        [[texts(&["apple", "pear"])]]
    );
}

#[test]
fn a_value_that_is_no_list_is_unequal_to_a_list_and_no_error() {
    let db = memory();
    db.execute_batch(
        "INSERT INTO memory VALUES (1, '[\"a\"]'), (2, '12'), (3, '1.5'), (4, 'not json'), \
         (5, NULL), (6, '{\"k\": 1}')",
    )
    .unwrap();
    let ids = |filter: &str| -> Vec<Value> {
        rows(
            &db,
            &format!("MATCH (m:memory) {filter} RETURN m.id ORDER BY m.id"),
        )
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect()
    };
    let n = |ids: &[i64]| ids.iter().map(|i| Value::Integer(*i)).collect::<Vec<_>>();
    assert_eq!(ids("WHERE m.tags = ['a']"), n(&[1]));
    assert_eq!(ids("WHERE m.tags <> ['a']"), n(&[2, 3, 4, 6]));
    assert_eq!(ids("WHERE m.tags = {k: 1}"), n(&[6]));
    assert_eq!(
        rows(&db, "MATCH (m:memory {tags: ['a']}) RETURN m.id"),
        [[Value::Integer(1)]]
    );
    // two columns: each value equals itself, whatever it is
    assert_eq!(ids("WHERE m.tags = m.tags"), n(&[1, 2, 3, 4, 6]));
}

#[test]
fn sum_and_avg_refuse_a_value_that_is_no_number() {
    for stored in ["'[\"a\"]'", "'{}'", "'abc'"] {
        let db = memory();
        db.execute_batch(&format!(
            "INSERT INTO memory VALUES (1, '5'), (2, {stored})"
        ))
        .unwrap();
        for query in [
            "MATCH (m:memory) RETURN sum(m.tags)",
            "MATCH (m:memory) RETURN avg(m.tags)",
            "MATCH (m:memory) WITH m.tags AS t RETURN sum(t)",
        ] {
            let error = db.cypher(query, &[]).expect_err(query).to_string();
            assert!(error.contains("take numbers"), "{stored} {query}: {error}");
        }
    }
    let db = memory();
    db.execute_batch("INSERT INTO memory VALUES (1, '5'), (2, '1.5'), (3, NULL)")
        .unwrap();
    assert_eq!(
        rows(&db, "MATCH (m:memory) RETURN sum(m.tags), avg(m.tags)"),
        [[Value::Real(6.5), Value::Real(3.25)]]
    );
}

#[test]
fn arithmetic_and_merge_are_refused_and_in_and_unwind_take_a_single_value() {
    let db = memory();
    db.execute_batch("INSERT INTO memory VALUES (1, '12'), (2, '{\"k\": \"x\"}')")
        .unwrap();
    for op in ["+", "-", "*", "/", "%"] {
        let query = format!("MATCH (m:memory) RETURN m.tags {op} 1");
        let error = db.cypher(&query, &[]).expect_err(&query).to_string();
        assert!(error.contains("REAL or INTEGER"), "{query}: {error}");
    }
    let query = "MERGE (m:memory {id: 3, tags: 1.5})";
    let error = db.cypher(query, &[]).expect_err(query).to_string();
    assert!(error.contains("the property tags takes a list"), "{error}");
    // a map is one value to IN, as to UNWIND (#1034)
    assert_eq!(
        rows(
            &db,
            "MATCH (m:memory) WHERE 12 IN m.tags OR 'x' IN m.tags RETURN m.id ORDER BY m.id"
        ),
        [[Value::Integer(1)]]
    );
    // UNWIND takes each as the one value it is
    let got = rows(
        &db,
        "MATCH (m:memory) UNWIND m.tags AS t RETURN t ORDER BY m.id",
    );
    assert_eq!(got[0], [Value::Integer(12)]);
    assert!(matches!(got[1][0], Value::Map(_)), "{got:?}");
    assert_eq!(got.len(), 2);
}
