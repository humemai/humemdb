//! CI checks the work of a fixed date lookup as the table grows (#1167).
//! The clock and the plan text alone cannot tell whether it reads both bounds.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use humemdb::{Database, Options, Progress, Value};
use humemdb_cypher::temporal::{Form, index_ddl};

#[test]
fn an_indexed_day_ignores_rows_outside_both_ends_of_the_range() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut options = Options::default();
    options.duckdb = false;
    options.readers = 0;
    options.progress = Some(Progress {
        every: 10,
        check: Arc::new(move || {
            counter.fetch_add(1, Ordering::Relaxed);
            false
        }),
    });
    let db = Database::open_in_memory_with(options).unwrap();
    for sql in [
        "CREATE TABLE event(id INTEGER PRIMARY KEY, at TEXT)",
        "CREATE PROPERTY GRAPH g VERTEX TABLES (event LABEL Event PROPERTIES (id, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at))",
        "CREATE INDEX event_at ON event(at)",
        &index_ddl("event", "at", Form::DateTime),
        "INSERT INTO event VALUES (1, '2026-03-01T10:00:00+00:00')",
    ] {
        db.execute(sql, &[]).unwrap();
    }
    let measure = |query: &str| {
        let run = || {
            db.cypher(query, &[("day", Value::Date("2026-03-01".into()))])
                .unwrap()
                .to_values()
        };
        // Keep compilation and schema checks out of the comparison.
        run();
        calls.store(0, Ordering::Relaxed);
        assert_eq!(run(), [[Value::Integer(1)]], "{query}");
        let work = calls.load(Ordering::Relaxed);
        assert!(work > 0, "missing SQLite progress callbacks");
        work
    };
    let grow = |n: i64| {
        db.execute(
            "WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i < ?1)
             INSERT INTO event(at) SELECT CASE i%2 WHEN 0 THEN '2026-02-28T23:59:59+00:00'
             ELSE '2026-03-02T00:00:00+00:00' END FROM seq",
            &[Value::Integer(n)],
        )
        .unwrap();
    };
    let queries = [
        "MATCH (e:Event) WHERE date(e.at) = $day RETURN e.id",
        "WITH $day AS d MATCH (e:Event) WHERE date(e.at) = d RETURN e.id",
        "WITH $day + duration('P0D') AS d MATCH (e:Event) WHERE date(e.at) = d RETURN e.id",
        "WITH $day AS d MATCH (e:Event) WHERE date(e.at) = d - duration({days: 0}) RETURN e.id",
        "WITH $day AS d WITH d + duration({days: 1 - 1}) AS s MATCH (e:Event) \
         WHERE date(e.at) = s RETURN e.id",
    ];
    grow(128);
    let small = queries.map(measure);
    grow(8192 - 128);
    for (query, before) in queries.into_iter().zip(small) {
        let after = measure(query);
        // Allow a deeper index and plan changes, but not a scan of either side.
        assert!(
            after <= 4 * before,
            "{query}: {before} to {after} progress calls"
        );
    }
}
