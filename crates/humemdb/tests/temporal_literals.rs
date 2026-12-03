//! `date('...')`, `datetime('...')`, and `localdatetime('...')` with a string literal: the value
//! of a mapped column of that type, in a read and in a write (docs/dates.md).

use humemdb::{Database, Error, Mapping, Options, Value};
use humemdb_cypher::mapping::{NodeSource, Property, ValueType};
use humemdb_cypher::temporal::{Form, index_ddl};

fn database() -> Database {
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
            property("day", ValueType::Date),
        ],
    });
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute(
        "CREATE TABLE E(id INTEGER PRIMARY KEY, at TEXT, day TEXT)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO E VALUES (1, '2026-01-10T09:00:00+00:00', '2026-01-10'), \
         (2, '2026-03-02T08:15:00+00:00', '2026-03-02'), (3, '2026-04-11T11:45:00+00:00', '2026-04-11')",
        &[],
    )
    .unwrap();
    // the check of a temporal column (docs/dates.md): the index that finds other forms
    for (column, form) in [("at", Form::DateTime), ("day", Form::Date)] {
        db.execute(&index_ddl("E", column, form), &[]).unwrap();
    }
    db
}

fn ids(db: &Database, query: &str) -> Vec<i64> {
    db.cypher(query, &[])
        .unwrap()
        .to_values()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(n) => *n,
            other => panic!("{query}: {other:?}"),
        })
        .collect()
}

#[test]
fn a_datetime_literal_compares_with_a_datetime_column() {
    let db = database();
    assert_eq!(
        ids(
            &db,
            "MATCH (e:E) WHERE e.at >= datetime('2026-03-01T00:00:00Z') RETURN e.id AS id ORDER BY id"
        ),
        [2, 3]
    );
    // as in Neo4j, datetimes order by instant and then by offset: 09:15:00+01:00 is the instant
    // of row 2 and sorts after its +00:00
    assert_eq!(
        ids(
            &db,
            "MATCH (e:E) WHERE e.at = datetime('2026-03-02T08:15:00Z') RETURN e.id AS id"
        ),
        [2]
    );
    assert_eq!(
        ids(
            &db,
            "MATCH (e:E) WHERE e.at < datetime('2026-03-02T09:15:00+01:00') RETURN e.id AS id ORDER BY id"
        ),
        [1, 2]
    );
    // no offset: UTC, the default zone of Neo4j
    assert_eq!(
        ids(
            &db,
            "MATCH (e:E) WHERE e.at < datetime('2026-02-01T00:00:00') RETURN e.id AS id"
        ),
        [1]
    );
}

#[test]
fn a_date_literal_compares_with_a_date_column() {
    let db = database();
    assert_eq!(
        ids(
            &db,
            "MATCH (e:E) WHERE e.day >= date('2026-03-01') AND e.day < date('2026-04-01') RETURN e.id AS id"
        ),
        [2]
    );
}

#[test]
fn a_literal_is_a_written_value() {
    let db = database();
    db.cypher(
        "CREATE (:E {id: 4, at: datetime('2026-05-03T09:00:00Z'), day: date('2026-05-03')})",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (e:E {id: 1}) SET e.at = datetime('2026-06-01T08:00:00Z')",
        &[],
    )
    .unwrap();
    let text = |id: i64, column: &str| match &db
        .query(&format!("SELECT {column} FROM E WHERE id = {id}"), &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Text(s) => s.clone(),
        other => panic!("{other:?}"),
    };
    assert_eq!(text(4, "at"), "2026-05-03T09:00:00+00:00");
    assert_eq!(text(4, "day"), "2026-05-03");
    // the stored form of a datetime column
    assert_eq!(text(1, "at"), "2026-06-01T08:00:00+00:00");
    // as for a parameter, a write takes a datetime in UTC only
    match db.cypher(
        "MATCH (e:E {id: 1}) SET e.at = datetime('2026-06-01T10:00:00+02:00')",
        &[],
    ) {
        Err(Error::Refused { feature, .. }) => assert_eq!(feature, "write.set.property"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_literal_that_is_no_date_is_refused_with_the_fix() {
    let db = database();
    for query in [
        "MATCH (e:E) WHERE e.at > datetime('yesterday') RETURN e.id",
        "MATCH (e:E) WHERE e.at > datetime('2026-01-01') RETURN e.id",
        "MATCH (e:E) WHERE e.day > date('2026-13-45') RETURN e.id",
        "MATCH (e:E) WHERE e.day > date('2026-01-01T00:00:00') RETURN e.id",
        "MATCH (e:E) RETURN localdatetime('2026-01-01T00:00:00Z') AS x",
    ] {
        match db.cypher(query, &[]) {
            Err(Error::Refused { feature, fix }) => {
                assert_eq!(feature, "read.temporal", "{query}");
                assert!(fix.contains("write the text of"), "{query}: {fix}");
            }
            other => panic!("{query}: {other:?}"),
        }
    }
}
