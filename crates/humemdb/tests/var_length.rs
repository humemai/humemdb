//! The refusals of variable-length paths (#222): each names a fix that works.

use humemdb::{Database, Error};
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
