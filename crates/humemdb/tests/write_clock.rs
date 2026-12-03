//! `datetime()` and `timestamp()` as the value that a write puts into a property (#48): one clock
//! reading for the statement, in the standard stored form of a datetime column (docs/dates.md),
//! and refused anywhere else.

use humemdb::{Database, Error, Mapping, Options, Value};
use humemdb_cypher::mapping::{NodeSource, Property, ValueType};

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
            property("ms", ValueType::Integer),
            property("name", ValueType::String),
            property("loose", ValueType::Any),
        ],
    });
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute(
        "CREATE TABLE E(id INTEGER PRIMARY KEY, at TEXT, ms INTEGER, name TEXT, loose)",
        &[],
    )
    .unwrap();
    db
}

fn count(db: &Database, condition: &str) -> i64 {
    match &db
        .query(&format!("SELECT count(*) FROM E WHERE {condition}"), &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    }
}

/// Within 5 seconds of the clock of SQLite, which is where the runner reads it.
const NOW: &str = "abs(julianday(at) - julianday('now')) < 5.0 / 86400";

#[test]
fn one_clock_reading_for_a_whole_statement() {
    let db = database();
    let rows = db
        .cypher(
            "UNWIND [1, 2, 3] AS i CREATE (:E {id: i, at: datetime(), ms: timestamp()})",
            &[],
        )
        .unwrap();
    let counters = rows.counters.unwrap();
    assert_eq!((counters.nodes_created, counters.properties_set), (3, 9));
    let distinct = |column: &str| {
        db.query(&format!("SELECT count(DISTINCT {column}) FROM E"), &[])
            .unwrap()
            .to_values()[0][0]
            .clone()
    };
    assert_eq!(distinct("at"), Value::Integer(1));
    assert_eq!(distinct("ms"), Value::Integer(1));
    assert_eq!(count(&db, NOW), 3);
    // the same instant, in milliseconds
    assert_eq!(
        count(
            &db,
            "abs(ms - CAST(round((julianday(at) - 2440587.5) * 86400000) AS INTEGER)) <= 2"
        ),
        3
    );
    // the standard form: UTC, an offset of zero, and a fraction only when it is not zero
    assert_eq!(count(&db, "at GLOB '????-??-??T??:??:??*+00:00'"), 3);
    assert_eq!(count(&db, "at LIKE '%.000000+00:00'"), 0);
}

#[test]
fn each_statement_reads_the_clock_again() {
    let db = database();
    db.cypher("CREATE (:E {id: 1, at: datetime()})", &[])
        .unwrap();
    db.execute("UPDATE E SET at = '2020-01-01T00:00:00+00:00'", &[])
        .unwrap();
    db.cypher(
        "MATCH (e:E {id: 1}) SET e.at = datetime(), e.ms = timestamp()",
        &[],
    )
    .unwrap();
    assert_eq!(count(&db, NOW), 1);
    assert_eq!(count(&db, "ms IS NOT NULL"), 1);
    // inside a block, too
    db.transaction(|tx| {
        tx.cypher("MATCH (e:E {id: 1}) SET e.at = datetime()", &[])?;
        tx.cypher("CREATE (:E {id: 2, at: datetime()})", &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(count(&db, NOW), 2);
}

#[test]
fn merge_writes_it_when_it_creates_and_when_it_matches() {
    let db = database();
    let upsert =
        "MERGE (e:E {id: $id}) ON CREATE SET e.at = datetime() ON MATCH SET e.ms = timestamp()";
    db.cypher(upsert, &[("id", Value::Integer(7))]).unwrap();
    assert_eq!(count(&db, &format!("id = 7 AND {NOW} AND ms IS NULL")), 1);
    db.cypher(upsert, &[("id", Value::Integer(7))]).unwrap();
    assert_eq!(count(&db, "id = 7 AND ms IS NOT NULL"), 1);
}

fn refused(db: &Database, query: &str) -> (String, String) {
    match db.cypher(query, &[]) {
        Err(Error::Refused { feature, fix }) => (feature, fix),
        other => panic!("{query}: {other:?}"),
    }
}

#[test]
fn it_is_refused_anywhere_but_in_a_written_value() {
    let db = database();
    for query in [
        "MATCH (e:E) RETURN datetime() AS now",
        "MATCH (e:E) WHERE e.at < datetime() RETURN e.id AS id",
        "MATCH (e:E) RETURN timestamp() AS now",
        "MATCH (e:E) WHERE e.ms < timestamp() RETURN e.id AS id",
    ] {
        assert_eq!(refused(&db, query).0, "read.temporal", "{query}");
    }
    // the other forms of the functions stay refused where they are written, too
    for query in [
        "CREATE (:E {id: 1, at: datetime({epochMillis: 0})})",
        "CREATE (:E {id: 1, at: datetime.realtime()})",
        "CREATE (:E {id: 1, at: localdatetime()})",
        "CREATE (:E {id: 1, at: date()})",
    ] {
        assert_eq!(refused(&db, query).0, "read.temporal", "{query}");
    }
    assert_eq!(count(&db, "1"), 0);
}

#[test]
fn a_column_of_another_type_is_refused_with_the_fix() {
    let db = database();
    // an integer where a datetime is declared, and the other way round
    let (feature, fix) = refused(&db, "CREATE (:E {id: 1, at: timestamp()})");
    assert_eq!(feature, "write.create.node");
    assert!(fix.contains("declared datetime"), "{fix}");
    let (feature, fix) = refused(&db, "CREATE (:E {id: 1, ms: datetime()})");
    assert_eq!(feature, "write.create.node");
    assert!(fix.contains("declared integer"), "{fix}");
    // a string column, which toString() cannot fill from a datetime: the fix says to declare it
    let (_, fix) = refused(&db, "CREATE (:E {id: 1, name: datetime()})");
    assert!(fix.contains("declare the column"), "{fix}");
    // no declared type reads a datetime back as text
    let (_, fix) = refused(&db, "CREATE (:E {id: 1, loose: datetime()})");
    assert!(fix.contains("declare the column's type"), "{fix}");
    assert_eq!(count(&db, "1"), 0);
}
