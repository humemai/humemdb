//! Unconnected node patterns that nothing reads (#389): a `MATCH` that has them is not run as a
//! product of their tables. Under `DISTINCT` each is a test that its table has a row; otherwise
//! the rows they would multiply are counted first, and a product over the limit is refused with
//! a typed error that names the limit and the fix.

use humemdb::{Database, Error, Value};
use humemdb_cypher::plan::MAX_UNREAD_PRODUCT;

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE \"Genre\"(id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO \"Genre\"(name) VALUES ('Action'), ('Drama'), ('Comedy');
         CREATE TABLE \"Movie\"(id INTEGER PRIMARY KEY, title TEXT);
         INSERT INTO \"Movie\"(title) VALUES ('A'), ('B');
         CREATE TABLE \"Nobody\"(id INTEGER PRIMARY KEY, name TEXT);",
    )
    .unwrap();
    db
}

fn patterns(label: &str, n: usize) -> String {
    format!(", (:{label})").repeat(n)
}

fn names(db: &Database, query: &str) -> Vec<String> {
    let mut rows: Vec<String> = db
        .cypher(query, &[])
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
        .into_iter()
        .map(|r| match &r[0] {
            Value::Text(t) => t.clone(),
            other => format!("{other:?}"),
        })
        .collect();
    rows.sort();
    rows
}

fn sql(db: &Database, query: &str) -> String {
    db.explain(query, &[])
        .unwrap()
        .steps
        .iter()
        .filter_map(|s| s.sql.clone())
        .collect::<Vec<_>>()
        .join("\n")
}

fn refusal(db: &Database, query: &str) -> (String, String) {
    match db.cypher(query, &[]) {
        Err(Error::Refused { feature, fix }) => (feature, fix),
        other => panic!("{query}: {other:?}"),
    }
}

#[test]
fn under_distinct_the_patterns_are_tests_for_a_row_and_no_product_is_built() {
    let db = database();
    let q = format!(
        "MATCH (g:Genre){} RETURN DISTINCT g.name AS name",
        patterns("Genre", 19)
    );
    // 19 patterns over 3 rows were 3^19 rows, about two minutes
    assert_eq!(names(&db, &q), ["Action", "Comedy", "Drama"]);
    let text = sql(&db, &q);
    // one test of the table, and the table that is read
    assert_eq!(text.matches("EXISTS").count(), 1, "{text}");
    assert_eq!(text.matches("\"Genre\"").count(), 2, "{text}");
    // the same under WITH DISTINCT, with another MATCH between, and over several tables
    let q = format!(
        "MATCH (g:Genre){}, (:Movie) WITH DISTINCT g MATCH (m:Movie) RETURN DISTINCT g.name AS name, m.title AS title",
        patterns("Genre", 8)
    );
    assert_eq!(db.cypher(&q, &[]).unwrap().to_values().len(), 6);
}

#[test]
fn a_write_can_read_anonymous_nodes_through_paths() {
    let db = database();
    let q = "MATCH p = (:Genre), q = (:Genre)
             CREATE (:Nobody {name: CASE WHEN nodes(p)[0].name = nodes(q)[0].name THEN 'same' ELSE 'other' END})";
    let plan = sql(&db, q);
    assert!(!plan.contains("MAX_UNREAD_PRODUCT"), "{plan}");
    db.cypher(q, &[]).unwrap();
    assert_eq!(
        names(&db, "MATCH (n:Nobody) RETURN n.name AS name").len(),
        9
    );
}

#[test]
fn naming_an_unread_node_keeps_the_product_guard() {
    let db = database();
    let q = "MATCH (g:Genre), p = (:Genre), q = (:Genre) RETURN DISTINCT g.name AS name, size(nodes(p)) AS n";
    assert_eq!(sql(&db, q).matches("EXISTS").count(), 1);
    let names = (0..13)
        .map(|i| format!("p{i} = (:Genre)"))
        .collect::<Vec<_>>();
    let q = format!("MATCH {} RETURN count(*)", names.join(", "));
    assert_eq!(refusal(&db, &q).0, "read.match.unread_product");
}

#[test]
fn a_pattern_over_an_empty_table_leaves_no_row_as_before() {
    let db = database();
    for q in [
        "MATCH (g:Genre), (:Nobody) RETURN DISTINCT g.name AS name",
        "MATCH (g:Genre), (:Movie), (:Nobody) RETURN DISTINCT g.name AS name",
        "MATCH (g:Genre), (:Nobody) RETURN g.name AS name",
        "MATCH (g:Genre), (:Genre {name: 'Nobody'}) RETURN DISTINCT g.name AS name",
    ] {
        assert!(names(&db, q).is_empty(), "{q}");
    }
}

#[test]
fn rows_that_are_counted_or_written_keep_their_multiplicity() {
    let db = database();
    // no DISTINCT: every combination is a row
    assert_eq!(
        names(
            &db,
            "MATCH (g:Genre), (:Genre), (:Movie) RETURN g.name AS name"
        )
        .len(),
        18
    );
    // an aggregate counts them, even under DISTINCT
    let count = |q: &str| match &db.cypher(q, &[]).unwrap().to_values()[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        count("MATCH (:Genre), (:Genre), (:Movie) RETURN count(*) AS n"),
        18
    );
    assert_eq!(
        count("MATCH (:Genre), (:Genre), (:Movie) RETURN DISTINCT count(*) AS n"),
        18
    );
    // a write runs once for each row
    db.cypher("MATCH (:Genre), (:Movie) CREATE (:Nobody {name: 'x'})", &[])
        .unwrap();
    assert_eq!(count("MATCH (n:Nobody) RETURN count(n) AS n"), 6);
}

#[test]
fn a_product_over_the_limit_is_refused_before_it_runs_with_the_limit_and_the_fix() {
    let db = database();
    let q = format!(
        "MATCH (g:Genre){} RETURN g.name AS name",
        patterns("Genre", 19)
    );
    let (feature, fix) = refusal(&db, &q);
    assert_eq!(feature, "read.match.unread_product");
    for part in [
        "19 node patterns",
        "1162261467 times in all",
        &format!("limit of {MAX_UNREAD_PRODUCT}"),
        "MAX_UNREAD_PRODUCT",
        "RETURN DISTINCT",
    ] {
        assert!(fix.contains(part), "{part}: {fix}");
    }
    // under the limit it runs, 3 rows times 3^6
    let ok = format!(
        "MATCH (g:Genre){} RETURN g.name AS name",
        patterns("Genre", 6)
    );
    assert_eq!(names(&db, &ok).len(), 3usize.pow(7));
    // 3^13 is over the limit of a million, 3^12 is under it
    let over = format!(
        "MATCH (g:Genre){} RETURN g.name AS name",
        patterns("Genre", 13)
    );
    assert!(matches!(db.cypher(&over, &[]), Err(Error::Refused { .. })));
    let under = format!(
        "MATCH (g:Genre){} RETURN count(*) AS n",
        patterns("Genre", 11)
    );
    assert_eq!(
        db.cypher(&under, &[]).unwrap().to_values()[0][0],
        Value::Integer(3i64.pow(12))
    );
}

#[test]
fn two_patterns_that_are_read_or_connected_are_not_counted() {
    let db = database();
    // named patterns are the user's product, and a WHERE that reads one makes it a join
    let q = format!(
        "MATCH (g:Genre), (h:Genre), (i:Genre){} WHERE h.name = 'Drama' AND i.name = 'Comedy' RETURN g.name AS name",
        patterns("Movie", 2)
    );
    assert_eq!(names(&db, &q).len(), 12);
}

#[test]
fn the_fuzz_statement_of_the_issue_runs_at_once() {
    // `langchain.module.15-20` with its `(:Genre)` repeated 19 times: 19 patterns that nothing
    // reads between two paths that share `a`
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE movie(id INTEGER PRIMARY KEY, title TEXT);
         CREATE TABLE genre(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE acted_in(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES movie(id),
             PRIMARY KEY (src, dst));
         CREATE TABLE in_genre(src INTEGER REFERENCES movie(id), dst INTEGER REFERENCES genre(id),
             PRIMARY KEY (src, dst));
         INSERT INTO person VALUES (1, 'Ann'), (2, 'Bo');
         INSERT INTO movie VALUES (1, 'M1'), (2, 'M2');
         INSERT INTO genre VALUES (1, 'Comedy'), (2, 'Action'), (3, 'Drama');
         INSERT INTO acted_in VALUES (1, 1), (1, 2), (2, 1);
         INSERT INTO in_genre VALUES (1, 1), (2, 2), (1, 3);",
    )
    .unwrap();
    let q = format!(
        "MATCH (a:person)-[:acted_in]->(:movie)-[:in_genre]->(g1:genre){}, (a)-[:acted_in]->(:movie)-[:in_genre]->(g2:genre) WHERE g1.name = 'Comedy' AND g2.name = 'Action' RETURN DISTINCT a.name",
        patterns("genre", 19)
    );
    assert_eq!(names(&db, &q), ["Ann"]);
}

#[test]
fn the_patterns_of_several_match_clauses_are_counted_together() {
    // each clause on its own multiplied the rows by 3 and was under the limit (#404)
    let db = database();
    let clauses = |n: usize| "MATCH (:Genre) ".repeat(n);
    let q = format!("MATCH (g:Genre) {}RETURN g.name AS name", clauses(13));
    let (feature, fix) = refusal(&db, &q);
    assert_eq!(feature, "read.match.unread_product");
    for part in [
        "13 node patterns of this statement",
        "1594323 times in all",
        "MAX_UNREAD_PRODUCT",
        "RETURN DISTINCT",
    ] {
        assert!(fix.contains(part), "{part}: {fix}");
    }
    // clauses and the patterns of one MATCH are counted together
    let mixed = format!(
        "MATCH (g:Genre){} {}RETURN g.name AS name",
        patterns("Genre", 7),
        clauses(6)
    );
    assert!(matches!(db.cypher(&mixed, &[]), Err(Error::Refused { .. })));
    // under the limit it runs: 3 rows times 3^6
    let ok = format!("MATCH (g:Genre) {}RETURN g.name AS name", clauses(6));
    assert_eq!(names(&db, &ok).len(), 3usize.pow(7));
    // under DISTINCT each clause is a test for a row, however many there are
    let distinct = format!(
        "MATCH (g:Genre) {}RETURN DISTINCT g.name AS name",
        clauses(40)
    );
    assert_eq!(names(&db, &distinct), ["Action", "Comedy", "Drama"]);
    let empty = format!(
        "MATCH (g:Genre) {}MATCH (:Nobody) RETURN DISTINCT g.name AS name",
        clauses(5)
    );
    assert!(names(&db, &empty).is_empty());
}

#[test]
fn a_call_checks_each_union_branch_with_the_outer_patterns() {
    let db = database();
    let q = "CALL () { MATCH (:Genre), (:Genre) RETURN 1 AS x
             UNION ALL MATCH (:Movie) RETURN 2 AS x }
             MATCH (:Genre), (:Movie) RETURN count(*) AS n";
    // Inspect only the checks. The product here is (9 + 2) * 6.
    let plan = db.explain(q, &[]).unwrap();
    let checks: Vec<_> = plan
        .steps
        .iter()
        .filter_map(|s| s.sql.as_deref())
        .filter(|s| s.contains("MAX_UNREAD_PRODUCT"))
        .collect();
    assert_eq!(checks.len(), 4, "{checks:?}");
    assert!(
        checks.iter().any(|s| s.contains("4 node patterns")),
        "{checks:?}"
    );
    assert!(
        checks.iter().any(|s| s.contains("3 node patterns")),
        "{checks:?}"
    );
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values()[0][0],
        Value::Integer(66)
    );

    // Each side is below the limit, but 3^13 is over. Run only the check
    // statements, which read the three-row table by count, never the product.
    let q = format!(
        "CALL () {{ MATCH (:Genre){} RETURN 1 AS x UNION ALL RETURN 2 AS x }}
         MATCH (:Genre){} RETURN count(*) AS n",
        patterns("Genre", 6),
        patterns("Genre", 5)
    );
    assert_guard_count(&db, &q, "1594323");
}

/// Execute only the count checks, never the large query they guard.
fn assert_guard_count(db: &Database, q: &str, expected: &str) {
    let plan = db.explain(q, &[]).unwrap();
    let failures: Vec<_> = plan
        .steps
        .iter()
        .filter(|s| s.kind == "check")
        .flat_map(|s| {
            db.query(s.sql.as_deref().unwrap(), &[])
                .unwrap()
                .to_values()
        })
        .collect();
    assert_eq!(failures.len(), 1, "{q}: {failures:?}");
    assert!(
        matches!(&failures[0][1], Value::Text(message) if message.contains(&format!("{expected} times in all"))),
        "{q}: {failures:?}"
    );
}

#[test]
fn a_call_bounds_the_product_after_a_branch_collapses_its_rows() {
    let db = database();
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(4) UNION ALL SELECT i+1 FROM n WHERE i<1001)
        INSERT INTO Genre(id) SELECT i FROM n",
    )
    .unwrap();
    for (body, expected) in [
        (
            "MATCH (:Genre) RETURN count(*) AS n UNION ALL MATCH (:Movie) RETURN count(*) AS n",
            2002,
        ),
        ("MATCH (:Genre) RETURN count(*) AS n", 1001),
        ("MATCH (:Genre) RETURN 1 AS n LIMIT 2", 2002),
        ("MATCH (:Genre) RETURN 1 AS n UNION RETURN 1 AS n", 1001),
    ] {
        let q = format!("CALL () {{ {body} }} MATCH (:Genre) RETURN count(*) AS c");
        assert_eq!(
            db.cypher(&q, &[]).unwrap().to_values()[0][0],
            Value::Integer(expected),
            "{q}"
        );
    }

    // Only run the generated guard queries, never the large products.
    for (body, expected) in [
        ("MATCH (:Genre), (:Genre) RETURN count(*) AS n", "1002001"),
        ("MATCH (:Genre) RETURN 1 AS n LIMIT 1000", "1001000"),
        (
            "MATCH (:Genre), (m:Movie) RETURN m.id AS id, count(*) AS n",
            "1002001",
        ),
        (
            "MATCH (:Genre) RETURN 1 AS n UNION ALL RETURN 1 AS n",
            "1002001",
        ),
    ] {
        let q = format!("CALL () {{ {body} }} MATCH (:Genre) RETURN count(*) AS c");
        assert_guard_count(&db, &q, expected);
    }
}
