//! Two reads that the random check of `CALL` found (#939): an ordering over `coalesce()` or
//! `CASE` of a null column, and a parameter whose column nothing reads.

use humemdb::{Database, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, age INTEGER);
         CREATE INDEX person_age ON person(age);
         INSERT INTO person VALUES (1, 4), (2, NULL), (3, 1);",
    )
    .unwrap();
    db
}

fn ids(db: &Database, query: &str, params: &[(&str, Value)]) -> Vec<Vec<Value>> {
    db.cypher(query, params)
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
}

/// The guard that keeps a text in a column of numbers from being ordered made the whole
/// comparison null where the column was null, whatever the expression made of that null.
#[test]
fn an_ordering_sees_what_coalesce_and_case_make_of_a_null() {
    let db = db();
    let rows =
        |ids: &[i64]| -> Vec<Vec<Value>> { ids.iter().map(|i| vec![Value::Integer(*i)]).collect() };
    for (filter, want) in [
        ("coalesce(p.age, -1) <= 2", &[2, 3][..]),
        ("2 > coalesce(p.age, -1)", &[2, 3]),
        ("coalesce(p.age, 9) > 2", &[1, 2]),
        ("CASE WHEN p.age IS NULL THEN 0 ELSE p.age END < 2", &[2, 3]),
        ("NOT coalesce(p.age, -1) > 2", &[2, 3]),
        ("p.age <= 2", &[3]),
    ] {
        let q = format!("MATCH (p:person) WHERE {filter} RETURN p.id AS id ORDER BY id");
        assert_eq!(ids(&db, &q, &[]), rows(want), "{q}");
    }
    let q = "MATCH (p:person) WITH p.id AS id, p.age AS a WHERE coalesce(a, -1) <= 2 \
             RETURN id ORDER BY id";
    assert_eq!(ids(&db, q, &[]), rows(&[2, 3]), "{q}");
}

/// The column was dropped with its parameter, and the value was still bound: SQLite reported
/// a wrong number of parameters.
#[test]
fn a_parameter_that_nothing_reads_is_not_bound() {
    let db = db();
    let params = [("x", Value::Integer(7)), ("y", Value::Integer(2))];
    let three = Value::Integer(3);
    for (q, want) in [
        (
            "MATCH (p:person) WITH p, $x AS unread RETURN count(p) AS n",
            &three,
        ),
        ("WITH $x AS unread, $y AS y RETURN y", &Value::Integer(2)),
        (
            "MATCH (p:person) CALL (p) { RETURN $x AS unread } RETURN count(p) AS n",
            &three,
        ),
    ] {
        assert_eq!(ids(&db, q, &params), vec![vec![want.clone()]], "{q}");
    }
}

/// Only the value that is picked has to be a number: a null in another branch is no reason to drop the row.
#[test]
fn a_null_in_a_branch_that_is_not_picked_drops_no_row() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE event(id INTEGER PRIMARY KEY, day TEXT, n INTEGER);
         CREATE PROPERTY GRAPH g VERTEX TABLES (event LABEL event PROPERTIES (id, n, CAST(day AS DATE) AS day));
         INSERT INTO event VALUES (1, '2026-03-01', NULL), (2, NULL, 2030), (3, NULL, NULL), (4, '1999-01-01', 2030);",
    )
    .unwrap();
    for (filter, want) in [
        ("coalesce(e.day.year, e.n) > 2000", &[1, 2][..]),
        (
            "CASE WHEN e.id = 1 THEN 2026 ELSE e.n END > 2000",
            &[1, 2, 4],
        ),
    ] {
        let q = format!("MATCH (e:event) WHERE {filter} RETURN e.id AS id ORDER BY id");
        let want: Vec<Vec<Value>> = want.iter().map(|i| vec![Value::Integer(*i)]).collect();
        assert_eq!(ids(&db, &q, &[]), want, "{q}");
    }
}
