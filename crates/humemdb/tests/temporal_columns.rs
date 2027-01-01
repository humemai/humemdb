//! Comparisons of mapped date and datetime columns (#211): the standard stored form, the index
//! that finds other forms, the SQL a refusal names, and Cypher's order of datetimes. The expected
//! rows are Neo4j 2026.10.2's answers for the same values.

use humemdb::{Database, Error, Mapping, Options, Value};
use humemdb_cypher::mapping::{NodeSource, Property, ValueType};

fn database(value_type: ValueType, values: &[&str]) -> Database {
    let mut mapping = Mapping::default();
    mapping.nodes.push(NodeSource {
        labels: vec!["E".into()],
        table: "E".into(),
        key: vec!["id".into()],
        properties: vec![
            Property {
                name: "id".into(),
                column: "id".into(),
                value_type: ValueType::Integer,
            },
            Property {
                name: "at".into(),
                column: "at".into(),
                value_type,
            },
        ],
    });
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute("CREATE TABLE E(id INTEGER PRIMARY KEY, at TEXT)", &[])
        .unwrap();
    for v in values {
        db.execute("INSERT INTO E(at) VALUES (?)", &[Value::from(*v)])
            .unwrap();
    }
    db
}

/// The rows of a statement, after running the SQL that each of its refusals names; the first word
/// of each statement that ran.
fn answer(db: &Database, query: &str, params: &[(&str, Value)]) -> (Vec<Vec<Value>>, Vec<String>) {
    let mut ran: Vec<String> = Vec::new();
    for _ in 0..8 {
        match db.cypher(query, params) {
            Ok(rows) => {
                let words = ran
                    .iter()
                    .map(|s| s.split(' ').next().unwrap().to_owned())
                    .collect();
                return (rows.to_values(), words);
            }
            Err(Error::Refused { feature, fix }) => {
                assert_eq!(feature, "read.temporal", "{fix}");
                let (_, sql) = fix.split_once("run: ").unwrap_or_else(|| panic!("{fix}"));
                assert!(!ran.iter().any(|s| s == sql), "the SQL did not help: {sql}");
                db.execute_batch(sql)
                    .unwrap_or_else(|e| panic!("{e}: {sql}"));
                ran.push(sql.to_owned());
            }
            Err(e) => panic!("{query}: {e}"),
        }
    }
    panic!("{query}: still refused after {ran:?}");
}

fn refusal(db: &Database, query: &str, params: &[(&str, Value)]) -> String {
    match db.cypher(query, params) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "read.temporal", "{fix}");
            fix
        }
        other => panic!("{query}: {other:?}"),
    }
}

fn stored(db: &Database) -> Vec<String> {
    db.query("SELECT at FROM E ORDER BY id", &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|r| match &r[0] {
            Value::Text(s) => s.clone(),
            v => format!("{v:?}"),
        })
        .collect()
}

fn ids(ids: &[i64]) -> Vec<Vec<Value>> {
    ids.iter().map(|i| vec![Value::Integer(*i)]).collect()
}

fn datetime(s: &str) -> Value {
    Value::DateTime(s.to_owned())
}

/// Half a second before 09:30 UTC, then 09:30, half a second after, and an hour after.
const STANDARD: [&str; 4] = [
    "2026-01-01T09:29:59.500000+00:00",
    "2026-01-01T09:30:00+00:00",
    "2026-01-01T09:30:00.500000+00:00",
    "2026-01-01T10:30:00+00:00",
];

const BY_ID: &str = "MATCH (e:E) WHERE e.at <= $t RETURN e.id AS id ORDER BY id";

#[test]
fn a_standard_column_asks_for_its_index_once() {
    let db = database(ValueType::DateTime, &STANDARD);
    let t = [("t", datetime("2026-01-01T09:30:00+00:00"))];
    let fix = refusal(&db, BY_ID, &t);
    assert!(
        fix.contains("run: CREATE INDEX \"humemdb_form_E.at\" ON \"E\"(\"at\") WHERE"),
        "{fix}"
    );
    assert_eq!(
        answer(&db, BY_ID, &t),
        (ids(&[1, 2]), vec!["CREATE".into()])
    );
    assert_eq!(answer(&db, BY_ID, &t).1, Vec::<String>::new());
    // nothing was rewritten
    assert_eq!(stored(&db), STANDARD);
}

#[test]
fn every_form_with_an_offset_is_rewritten_by_the_named_update() {
    let forms: [[&str; 4]; 8] = [
        [
            "2026-01-01T09:29:59.500000Z",
            "2026-01-01T09:30:00Z",
            "2026-01-01T09:30:00.500000Z",
            "2026-01-01T10:30:00Z",
        ],
        [
            "2026-01-01T09:29:59.500000+00:00",
            "2026-01-01T09:30:00.000000+00:00",
            "2026-01-01T09:30:00.500000+00:00",
            "2026-01-01T10:30:00.000000+00:00",
        ],
        [
            "2026-01-01T09:29:59.500000000+00:00",
            "2026-01-01T09:30:00.000000000+00:00",
            "2026-01-01T09:30:00.500000000+00:00",
            "2026-01-01T10:30:00.000000000+00:00",
        ],
        [
            "2026-01-01T09:29:59.500Z",
            "2026-01-01T09:30:00.000Z",
            "2026-01-01T09:30:00.500Z",
            "2026-01-01T10:30:00.000Z",
        ],
        [
            "2026-01-01T10:29:59.5+01:00",
            "2026-01-01T10:30:00+01:00",
            "2025-12-31T23:30:00.500000-10:00",
            "2026-01-01T11:30:00+01:00",
        ],
        [
            "2026-01-01T09:29:59.500000-00:00",
            "2026-01-01T09:30:00-00:00",
            "2026-01-01T09:30:00.500000-00:00",
            "2026-01-01T10:30:00-00:00",
        ],
        [
            "2026-01-01 09:29:59.500000+00:00",
            "2026-01-01 09:30:00+00:00",
            "2026-01-01 09:30:00.500000+00:00",
            "2026-01-01 10:30:00+00:00",
        ],
        [
            "2026-01-01T09:29:59.500000Z",
            "2026-01-01T09:30Z",
            "2026-01-01T09:30:00.500000Z",
            "2026-01-01T10:30Z",
        ],
    ];
    for form in forms {
        let db = database(ValueType::DateTime, &form);
        let t = [("t", datetime("2026-01-01T09:30:00+00:00"))];
        let (rows, ran) = answer(&db, BY_ID, &t);
        assert_eq!(ran, ["CREATE", "UPDATE"], "{form:?}");
        assert_eq!(rows, ids(&[1, 2]), "{form:?}");
        assert_eq!(stored(&db), STANDARD, "{form:?}");
    }
}

#[test]
fn a_value_without_offset_in_a_datetime_column_names_the_assumption() {
    let db = database(
        ValueType::DateTime,
        &["2026-01-01 09:30:00", "2026-01-01T10:30:00Z"],
    );
    let t = [("t", datetime("2026-01-01T09:30:00+00:00"))];
    // the offsets first or the naive values first, as the first value found
    let (rows, ran) = answer(&db, BY_ID, &t);
    assert_eq!(ran, ["CREATE", "UPDATE", "UPDATE"]);
    assert_eq!(rows, ids(&[1]));
    assert_eq!(
        stored(&db),
        ["2026-01-01T09:30:00+00:00", "2026-01-01T10:30:00+00:00"]
    );
    let db = database(ValueType::DateTime, &["2026-01-01 09:30:00"]);
    db.execute_batch(refusal(&db, BY_ID, &t).split_once("run: ").unwrap().1)
        .unwrap();
    let fix = refusal(&db, BY_ID, &t);
    assert!(fix.contains("if they are UTC times"), "{fix}");
    assert!(fix.contains("localdatetime"), "{fix}");
}

#[test]
fn what_no_statement_can_rewrite_is_left_and_refused() {
    for bad in [
        "soon",
        "now",
        "2026-01-01",
        "2026-02-30T09:30:00Z",
        "2026-01-01T24:00:00+00:00",
        "2026-01-01T09:30:00.0000001+00:00",
        "2026-01-01T09:30:00+15:00",
        "2026-01-01T09:30:00+00:00 ",
    ] {
        // the write itself is never stopped, with the index in place too
        let db = database(ValueType::DateTime, &STANDARD);
        let t = [("t", datetime("2026-01-01T09:30:00+00:00"))];
        answer(&db, BY_ID, &t);
        db.execute("INSERT INTO E(at) VALUES (?)", &[Value::from(bad)])
            .unwrap();
        let fix = refusal(&db, BY_ID, &t);
        assert!(fix.contains(&format!("'{bad}'")), "{bad}: {fix}");
        assert!(fix.contains("correct them"), "{bad}: {fix}");
        assert!(!fix.contains("run: "), "{bad}: {fix}");
        assert_eq!(stored(&db)[4], bad);
    }
    // a number, and a text with a NUL byte that GLOB would not see past
    for sql in [
        "INSERT INTO E(at) VALUES (1767259800)",
        "INSERT INTO E(at) VALUES ('2026-01-01T09:30:00+00:00' || char(0) || 'x')",
    ] {
        let db = database(ValueType::DateTime, &[]);
        let t = [("t", datetime("2026-01-01T09:30:00+00:00"))];
        answer(&db, BY_ID, &t);
        db.execute(sql, &[]).unwrap();
        assert!(refusal(&db, BY_ID, &t).contains("correct them"), "{sql}");
    }
}

#[test]
fn another_index_of_the_name_is_dropped_and_made_again() {
    let db = database(ValueType::DateTime, &STANDARD);
    db.execute(
        "CREATE INDEX \"humemdb_form_E.at\" ON E(at) WHERE at IS NULL",
        &[],
    )
    .unwrap();
    let t = [("t", datetime("2026-01-01T09:30:00+00:00"))];
    assert!(refusal(&db, BY_ID, &t).contains("run: DROP INDEX"));
    assert_eq!(answer(&db, BY_ID, &t), (ids(&[1, 2]), vec!["DROP".into()]));
}

#[test]
fn only_a_comparison_asks_for_the_standard_form() {
    let db = database(ValueType::DateTime, &["2026-01-01T09:30:00Z"]);
    for q in [
        "MATCH (e:E) RETURN e.at AS at",
        "MATCH (e:E) WHERE e.id = 1 RETURN e",
        "MATCH (e:E) RETURN count(e.at) AS n",
        "MATCH (e:E) RETURN collect(e.at) AS l",
        "MATCH (e:E) WHERE e.at IS NOT NULL RETURN e.id AS id",
    ] {
        db.cypher(q, &[]).unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    for q in [
        "MATCH (e:E) WHERE e.at = $t RETURN e.id",
        "MATCH (e:E) WHERE e.at IN [$t] RETURN e.id",
        "MATCH (e:E {at: $t}) RETURN e.id",
        "MATCH (a:E), (b:E) WHERE a.at < b.at RETURN a.id",
        "MATCH (e:E) RETURN e.id ORDER BY e.at",
        "MATCH (e:E) WITH e.at AS x ORDER BY x RETURN x",
        "MATCH (e:E) WITH collect(e.at) AS l UNWIND l AS x WITH x WHERE x < $t RETURN x",
        "MATCH (e:E) RETURN DISTINCT e.at",
        "MATCH (e:E) RETURN e.at, count(*)",
        "MATCH (e:E) RETURN count(DISTINCT e.at)",
        "MATCH (e:E) RETURN min(e.at)",
        "MATCH (e:E) RETURN max(e.at)",
        "MATCH (e:E) RETURN CASE e.at WHEN $t THEN 1 ELSE 0 END",
    ] {
        let fix = refusal(&db, q, &[("t", datetime("2026-01-01T09:30:00Z"))]);
        assert!(fix.contains("E.at"), "{q}: {fix}");
    }
}

#[test]
fn datetimes_order_by_instant_then_offset_and_keep_their_offset() {
    let db = database(ValueType::DateTime, &STANDARD);
    for (t, below, equal) in [
        ("2026-01-01T09:30:00Z", vec![1], vec![2]),
        ("2026-01-01T10:30:00+01:00", vec![1, 2], vec![]),
        ("2026-01-01T04:30:00-05:00", vec![1], vec![]),
    ] {
        let p = [("t", datetime(t))];
        let q = "MATCH (e:E) WHERE e.at < $t RETURN e.id AS id ORDER BY id";
        assert_eq!(answer(&db, q, &p).0, ids(&below), "{t}");
        let q = "MATCH (e:E) WHERE e.at = $t RETURN e.id AS id ORDER BY id";
        assert_eq!(answer(&db, q, &p).0, ids(&equal), "{t}");
    }
    let given = [
        "2026-01-01T10:30:00+01:00",
        "2026-01-01T09:30:00+00:00",
        "2026-01-01T04:30:00-05:00",
        "2026-01-01T09:49:32+00:19:32",
    ];
    let list = Value::List(given.iter().map(|t| datetime(t)).collect());
    let (rows, _) = answer(
        &db,
        "UNWIND $ts AS t RETURN t ORDER BY t",
        &[("ts", list.clone())],
    );
    let want: Vec<Vec<Value>> = [given[2], given[1], given[3], given[0]]
        .iter()
        .map(|t| vec![Value::from(*t)])
        .collect();
    assert_eq!(rows, want);
    let (rows, _) = answer(
        &db,
        "UNWIND $ts AS t RETURN min(t) AS a, max(t) AS b, collect(t) AS l",
        &[("ts", list)],
    );
    assert_eq!(rows[0][0], Value::from(given[2]));
    assert_eq!(rows[0][1], Value::from(given[0]));
    assert_eq!(
        rows[0][2],
        Value::List(given.iter().map(|t| Value::from(*t)).collect())
    );
}

#[test]
fn a_localdatetime_column_and_a_date_column() {
    let db = database(
        ValueType::LocalDateTime,
        &["2026-01-01 09:30", "2026-01-01T10:00:00.5"],
    );
    let t = [("t", datetime("2026-01-01T09:30:00"))];
    assert_eq!(
        answer(&db, BY_ID, &t),
        (ids(&[1]), vec!["CREATE".into(), "UPDATE".into()])
    );
    assert_eq!(
        stored(&db),
        ["2026-01-01T09:30:00", "2026-01-01T10:00:00.500000"]
    );
    // a datetime with an offset is never ordered against a local one
    let zoned = [("t", datetime("2026-01-01T09:30:00Z"))];
    match db.cypher(BY_ID, &zoned) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "read.where");
            assert!(fix.contains("localdatetime"), "{fix}");
        }
        other => panic!("{other:?}"),
    }

    let db = database(
        ValueType::Date,
        &["20251231", "2026-01-01 00:00:00", "2026-01-02"],
    );
    let d = [("t", Value::Date("2026-01-01".to_owned()))];
    assert_eq!(
        answer(&db, BY_ID, &d),
        (ids(&[1, 2]), vec!["CREATE".into(), "UPDATE".into()])
    );
    assert_eq!(stored(&db), ["2025-12-31", "2026-01-01", "2026-01-02"]);
    // a time of day would be lost: left to the user
    db.execute("INSERT INTO E(at) VALUES ('2026-01-03 08:00:00')", &[])
        .unwrap();
    assert!(refusal(&db, BY_ID, &d).contains("correct them"));
}

#[test]
fn a_view_cannot_have_the_index() {
    let db = database(ValueType::DateTime, &[]);
    db.execute_batch("ALTER TABLE E RENAME TO base; CREATE VIEW E AS SELECT * FROM base")
        .unwrap();
    let t = [("t", datetime("2026-01-01T09:30:00Z"))];
    assert!(refusal(&db, BY_ID, &t).contains("view"));
}

#[test]
fn a_value_of_two_temporal_types_is_not_compared() {
    let property = |name: &str, value_type| Property {
        name: name.into(),
        column: name.into(),
        value_type,
    };
    let mut mapping = Mapping::default();
    mapping.nodes.push(NodeSource {
        labels: vec!["E".into()],
        table: "E".into(),
        key: vec!["id".into()],
        properties: vec![
            property("at", ValueType::DateTime),
            property("local", ValueType::LocalDateTime),
        ],
    });
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute(
        "CREATE TABLE E(id INTEGER PRIMARY KEY, at TEXT, local TEXT)",
        &[],
    )
    .unwrap();
    let t = [("t", datetime("2026-01-01T09:30:00Z"))];
    for q in [
        "MATCH (e:E) WHERE coalesce(e.at, e.local) < $t RETURN e",
        "MATCH (e:E) RETURN coalesce(e.at, e.local) AS x ORDER BY x",
        "MATCH (e:E) UNWIND [e.at, e.local] AS x RETURN max(x)",
    ] {
        let fix = refusal(&db, q, &t);
        assert!(fix.contains("one temporal type"), "{q}: {fix}");
    }
}

/// A value that is a date or datetime on one row and something else on another is not compared,
/// ordered, or grouped by: SQL would compare the two as text (#227).
#[test]
fn a_value_that_mixes_a_datetime_with_another_type_is_not_compared() {
    let property = |name: &str, value_type| Property {
        name: name.into(),
        column: name.into(),
        value_type,
    };
    let mut mapping = Mapping::default();
    mapping.nodes.push(NodeSource {
        labels: vec!["E".into()],
        table: "E".into(),
        key: vec!["id".into()],
        properties: vec![
            property("id", ValueType::Integer),
            property("at", ValueType::DateTime),
            property("name", ValueType::String),
        ],
    });
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute_batch(
        "CREATE TABLE E(id INTEGER PRIMARY KEY, at TEXT, name TEXT);
         INSERT INTO E VALUES (1, '2026-01-01T08:30:00+00:00', 'a'), (2, NULL, 'b');",
    )
    .unwrap();
    let params = [
        ("n", Value::DateTime("2026-01-01T09:30:00".into())),
        ("a", Value::DateTime("2026-01-01T09:30:00+00:00".into())),
        ("d", Value::Date("2026-01-01".into())),
    ];
    for query in [
        "MATCH (e:E) WHERE coalesce(e.at, $n) < $a RETURN e.id",
        "MATCH (e:E) RETURN e.id ORDER BY coalesce(e.at, $n)",
        "MATCH (e:E) RETURN e.id ORDER BY coalesce($d, e.at)",
        "MATCH (e:E) RETURN max(coalesce(e.at, $n))",
        "MATCH (e:E) WHERE coalesce(e.at, 'never') >= $a RETURN e.id",
        "MATCH (e:E) WHERE coalesce(e.at, 0) < $a RETURN e.id",
        "MATCH (e:E) RETURN min(coalesce(e.at, e.name))",
        "MATCH (e:E) RETURN e.id ORDER BY CASE WHEN e.at IS NULL THEN $n ELSE e.at END",
        "MATCH (e:E) UNWIND [e.at, $n] AS v RETURN max(v)",
        "MATCH (e:E) WITH coalesce(e.at, $n) AS v RETURN v ORDER BY v",
        "MATCH (e:E) WITH collect(coalesce(e.at, $n)) AS l UNWIND l AS v RETURN v ORDER BY v",
        "MATCH (e:E) RETURN e.id ORDER BY head([coalesce(e.at, $n)])",
        "MATCH (e:E) RETURN count(DISTINCT coalesce(e.at, $n))",
    ] {
        let fix = refusal(&db, query, &params);
        assert!(fix.starts_with("compare values of one"), "{query}: {fix}");
    }
    // returned as it is, or of one type, such a value is taken
    for query in [
        "MATCH (e:E) RETURN e.id, coalesce(e.at, $n) AS v",
        "MATCH (e:E) RETURN coalesce(e.name, 'x') AS v ORDER BY v",
        "RETURN $n = $a AS v",
    ] {
        db.cypher(query, &params)
            .unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    let (rows, _) = answer(
        &db,
        "MATCH (e:E) WHERE coalesce(e.at, $a) <= $a RETURN e.id ORDER BY e.id",
        &params,
    );
    assert_eq!(rows, vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]);
}

#[test]
fn a_call_union_compares_strings_derived_from_datetime_columns() {
    let db = database(
        ValueType::DateTime,
        &["2026-01-31T09:30:00+00:00", "2026-01-31 09:30:00Z"],
    );
    let branch = "MATCH (e:E) RETURN toString(coalesce(e.at, 'none')) AS s";
    let q = format!("CALL () {{ {branch} UNION {branch} }} RETURN s");
    let plain = format!("{branch} UNION {branch}");
    let all = format!("CALL () {{ {branch} UNION ALL {branch} }} RETURN s");
    assert_eq!(db.cypher(&all, &[]).unwrap().to_values().len(), 4);
    let expected = refusal(&db, &plain, &[]);
    assert_eq!(refusal(&db, &q, &[]), expected);
    let second = format!("CALL () {{ RETURN 'none' AS s UNION {branch} }} RETURN s");
    assert_eq!(refusal(&db, &second, &[]), expected);
    let rows = answer(&db, &q, &[]).0;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows, answer(&db, &plain, &[]).0);
}

/// Tables that Cypher declares, with a date or datetime that is `NOT NULL`: a plain property, a
/// relationship property, and a part of a key, beside one that may be null.
fn declared(db: &Database, ty: &str, value: &str) {
    for ddl in [
        format!("CREATE NODE TABLE note(id INT64 PRIMARY KEY, at {ty} NOT NULL, may {ty})"),
        format!("CREATE NODE TABLE event(name STRING, at {ty}, PRIMARY KEY (name, at))"),
        format!("CREATE REL TABLE saw(FROM note TO note, at {ty} NOT NULL)"),
        format!(
            "CREATE (:note {{id: 1, at: {value}}})-[:saw {{at: {value}}}]->(:note {{id: 2, at: {value}}})"
        ),
        format!("CREATE (:event {{name: 'a', at: {value}}})"),
    ] {
        db.cypher(&ddl, &[])
            .unwrap_or_else(|e| panic!("{ddl}: {e}"));
    }
}

/// Every comparison asks for the index and then answers. `SQLite` reads `at IS NOT NULL` of a `NOT NULL` column as true in a `WHERE` of a query, but
/// not in that of a partial index, so the index cannot be asked for in those words (#1391).
#[test]
fn a_not_null_date_or_datetime_is_compared() {
    for (ty, value, earlier) in [
        ("DATE", "date('2026-01-01')", "date('2025-01-01')"),
        (
            "TIMESTAMP",
            "localdatetime('2026-01-01T09:30:00')",
            "localdatetime('2025-01-01T00:00:00')",
        ),
        (
            "TIMESTAMPTZ",
            "datetime('2026-01-01T09:30:00Z')",
            "datetime('2025-01-01T00:00:00Z')",
        ),
    ] {
        let dir =
            std::env::temp_dir().join(format!("humemdb-not-null-{ty}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("a.db")).unwrap();
        declared(&db, ty, value);
        for (q, rows) in [
            (
                format!("MATCH (n:note) WHERE n.at > {earlier} RETURN n.id AS id ORDER BY id"),
                2,
            ),
            (
                format!("MATCH (n:note) WHERE n.at = {value} RETURN n.id AS id"),
                2,
            ),
            (
                format!("MATCH (n:note) WHERE n.at IN [{value}] RETURN n.id AS id"),
                2,
            ),
            (
                format!("MATCH (n:note {{at: {value}}}) RETURN n.id AS id"),
                2,
            ),
            (
                "MATCH (n:note) RETURN n.id AS id ORDER BY n.at, id".to_owned(),
                2,
            ),
            (
                format!(
                    "MATCH (n:note) WHERE n.at > {earlier} AND n.at <= {value} RETURN n.id AS id ORDER BY n.at DESC"
                ),
                2,
            ),
            (
                format!("MATCH (n:note) WHERE n.may > {earlier} RETURN n.id AS id"),
                0,
            ),
            (
                format!("MATCH ()-[r:saw]->() WHERE r.at > {earlier} RETURN r.at AS at"),
                1,
            ),
            (
                "MATCH ()-[r:saw]->() RETURN r.at AS at ORDER BY at".to_owned(),
                1,
            ),
            (
                format!("MATCH (e:event) WHERE e.at > {earlier} RETURN e.name AS name"),
                1,
            ),
            (
                format!("MATCH (e:event {{name: 'a', at: {value}}}) RETURN e.name AS name"),
                1,
            ),
        ] {
            let (got, _) = answer(&db, &q, &[]);
            assert_eq!(got.len(), rows, "{ty}: {q}");
            assert_eq!(answer(&db, &q, &[]).1, Vec::<String>::new(), "{ty}: {q}");
            #[cfg(feature = "analytics")]
            {
                let copy = db
                    .cypher_on(&q, &[], humemdb::Engine::DuckDb)
                    .unwrap_or_else(|e| panic!("{ty}: {q}: {e}"));
                // the checks make it more than one query, so it does not go to the copy
                assert_eq!(copy.engine, humemdb::Engine::Sqlite, "{ty}: {q}");
                assert_eq!(copy.rows.to_values(), got, "{ty}: {q}");
            }
        }
        // MERGE compares too
        let q = format!(
            "MATCH (a:note {{id: 1}}), (b:note {{id: 2}}) MERGE (a)-[r:saw {{at: {value}}}]->(b) RETURN r.at AS at"
        );
        assert_eq!(answer(&db, &q, &[]).0.len(), 1, "{ty}");
        // the index finds a value in another form: the check reads it with `INDEXED BY`
        db.execute("UPDATE note SET at = 'soon' WHERE id = 2", &[])
            .unwrap();
        let fix = refusal(&db, "MATCH (n:note) RETURN n.id ORDER BY n.at", &[]);
        assert!(fix.contains("note.at holds 'soon'"), "{ty}: {fix}");
        drop(db);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The index that 0.12.0 named did not serve a `NOT NULL` column; it is replaced for every column.
#[test]
fn the_index_of_an_older_version_is_replaced() {
    let db = database(ValueType::DateTime, &STANDARD);
    let t = [("t", datetime("2026-01-01T09:30:00+00:00"))];
    let fix = refusal(&db, BY_ID, &t);
    let new = fix.split_once("run: ").unwrap().1;
    let old = new.replace("typeof(\"at\") <> 'null'", "\"at\" IS NOT NULL");
    assert_ne!(old, new);
    db.execute(&old, &[]).unwrap();
    assert!(refusal(&db, BY_ID, &t).contains("run: DROP INDEX"));
    assert_eq!(answer(&db, BY_ID, &t), (ids(&[1, 2]), vec!["DROP".into()]));
}
