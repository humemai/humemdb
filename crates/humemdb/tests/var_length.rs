//! The refusals of variable-length paths (#222): each names a fix that works.

use humemdb::{Database, Error, Value};
use humemdb_cypher::plan::MAX_ALTERNATIVES;

fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id),
             PRIMARY KEY (src, dst));
         CREATE TABLE likes(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id),
             PRIMARY KEY (src, dst));
         INSERT INTO person VALUES (1, 'a'), (2, 'b'), (3, 'c');
         INSERT INTO knows VALUES (1, 2), (2, 3);",
    )
    .unwrap();
    db
}

fn refusal(db: &Database, pattern: &str) -> (String, String) {
    let query = format!("MATCH (a:person {{id: 1}}){pattern}(b:person) RETURN b.name");
    match db.cypher(&query, &[]) {
        Err(Error::Refused { feature, fix }) => (feature, fix),
        other => panic!("{query}: {other:?}"),
    }
}

#[test]
fn an_unbounded_pattern_names_the_branch_limit_and_a_bound_that_runs() {
    let db = graph();
    let limit = format!("at most {MAX_ALTERNATIVES} branches");
    for pattern in ["-[:knows*]->", "-[:knows*2..]-"] {
        let (feature, fix) = refusal(&db, pattern);
        assert_eq!(feature, "read.var_length.unbounded");
        assert!(fix.contains(&limit) && fix.contains("*1..5"), "{fix}");
    }
    // the bound the fix gives runs, without a direction too
    for pattern in ["-[:knows*1..5]->", "-[:knows*1..5]-", "-[:knows*1..10]->"] {
        let query = format!("MATCH (a:person {{id: 1}}){pattern}(b:person) RETURN b.name");
        db.cypher(&query, &[])
            .unwrap_or_else(|e| panic!("{query}: {e}"));
    }
}

#[test]
fn a_bound_past_the_branch_limit_has_its_own_rule() {
    let db = graph();
    let limit = format!("at most {MAX_ALTERNATIVES} branches");
    for pattern in [
        "-[:knows*1..100]->",
        "-[:knows*1..6]-",
        "-[:knows|likes*1..6]->",
        "-[:knows*30..30]-",
        "-[:knows*1000000..1000000]->",
        "-[:knows*1..4000000000]->",
    ] {
        let (feature, fix) = refusal(&db, pattern);
        assert_eq!(
            feature, "read.var_length.too_many_branches",
            "{pattern}: {fix}"
        );
        assert!(
            fix.starts_with("lower the upper bound") && fix.contains(&limit),
            "{fix}"
        );
    }
}

#[test]
fn too_many_tables_keep_their_own_rule() {
    let db = graph();
    // two types and two directions at each of four hops: 256 ways, whatever the lengths
    let (feature, fix) = refusal(&db, "-[]-()-[]-()-[]-()-[]-");
    assert_eq!(feature, "read.match.untyped_rel", "{fix}");
}

/// A chain of 70 persons, 1 to 70, over `knows`.
fn chain() -> Database {
    let db = graph();
    db.execute_batch(
        "DELETE FROM knows; DELETE FROM person;
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 70)
         INSERT INTO person SELECT i, 'p' || i FROM n;
         INSERT INTO knows SELECT id, id + 1 FROM person WHERE id < 70;",
    )
    .unwrap();
    db
}

/// #231: the tests that keep a path's relationships apart grow with the square of its length.
#[test]
fn long_paths_run_up_to_the_tables_sqlite_joins() {
    let db = chain();
    for hops in [31, 41, 50, 63] {
        let query =
            format!("MATCH (a:person {{id: 1}})-[:knows*{hops}..{hops}]->(b:person) RETURN b.id");
        let rows = db
            .cypher(&query, &[])
            .unwrap_or_else(|e| panic!("{query}: {e}"))
            .to_values();
        assert_eq!(rows, vec![vec![Value::from(hops + 1)]], "{query}");
    }
    let query = "MATCH (a:person {id: 1})-[:knows*1..50]->(b:person) RETURN count(b)";
    assert_eq!(
        db.cypher(query, &[]).unwrap().to_values(),
        vec![vec![Value::from(50)]]
    );
    for pattern in ["-[:knows*64..64]->", "-[:knows*1..64]->"] {
        let (feature, fix) = refusal(&db, pattern);
        assert_eq!(feature, "read.match.too_many_tables", "{pattern}: {fix}");
        assert!(fix.contains("*1..31"), "{fix}");
    }
}
