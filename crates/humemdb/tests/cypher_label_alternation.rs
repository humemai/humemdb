//! `(n:A|B)`: a node that has one of several labels (#1382), in the shapes that the LDBC SNB
//! queries write it: a post or a comment is a message.

use humemdb::{Database, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY (id));
         CREATE NODE TABLE Forum(id INT64, PRIMARY KEY (id));
         CREATE NODE TABLE Post(id INT64, content STRING, image STRING, PRIMARY KEY (id));
         CREATE NODE TABLE Comment(id INT64, content STRING, PRIMARY KEY (id));
         CREATE REL TABLE HAS_CREATOR(FROM Post TO Person, FROM Comment TO Person);
         CREATE REL TABLE LIKES(FROM Person TO Post, FROM Person TO Comment);
         CREATE REL TABLE REPLY_OF(FROM Comment TO Post, FROM Comment TO Comment);
         CREATE REL TABLE holds(FROM Forum TO Post);
         INSERT INTO Person VALUES (1, 'Ann'), (2, 'Bob'), (3, 'Cid');
         INSERT INTO Forum VALUES (1);
         INSERT INTO Post VALUES (1, 'p1', 'a.png'), (2, NULL, 'b.png');
         INSERT INTO Comment VALUES (1, 'c1'), (3, 'c3'), (4, 'c4');
         INSERT INTO HAS_CREATOR_Post_Person(src, dst) VALUES (1, 1), (2, 2);
         INSERT INTO HAS_CREATOR_Comment_Person(src, dst) VALUES (1, 2), (3, 1), (4, 1);
         INSERT INTO LIKES_Person_Post(src, dst) VALUES (3, 1);
         INSERT INTO LIKES_Person_Comment(src, dst) VALUES (3, 3);
         INSERT INTO REPLY_OF_Comment_Post(src, dst) VALUES (1, 1);
         INSERT INTO REPLY_OF_Comment_Comment(src, dst) VALUES (3, 1), (4, 3);
         INSERT INTO holds(src, dst) VALUES (1, 1), (1, 2);",
    )
    .unwrap();
    db
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Text(t) => t.clone(),
        Value::List(xs) => format!("[{}]", xs.iter().map(cell).collect::<Vec<_>>().join(",")),
        other => format!("{other:?}"),
    }
}

/// Each query with its rows. Without an `ORDER BY` the order is not fixed, so they are sorted.
#[track_caller]
fn check(cases: &[(&str, &str)]) {
    let db = db();
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(q, want)| {
            let got = match db.cypher(q, &[]) {
                Ok(rows) => {
                    let mut rows: Vec<String> = rows
                        .to_values()
                        .iter()
                        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(","))
                        .collect();
                    if !q.contains("ORDER BY") {
                        rows.sort();
                    }
                    rows.join("; ")
                }
                Err(e) => e.to_string(),
            };
            (got != *want).then(|| format!("{q}\n    got  {got}\n    want {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

#[test]
fn a_node_pattern_reads_the_rows_of_every_named_table() {
    check(&[
        ("MATCH (m:Post|Comment) RETURN count(*)", "5"),
        ("MATCH (m:Post|Post) RETURN count(*)", "2"),
        ("MATCH (m:(Post|Comment)) RETURN count(*)", "5"),
        ("MATCH (m:Post|Nope) RETURN count(*)", "2"),
        (
            "MATCH (m:Post|Comment) RETURN labels(m), m.id, m.content, m.image \
             ORDER BY m.id, labels(m)[0]",
            "[Comment],1,c1,null; [Post],1,p1,a.png; [Post],2,null,b.png; \
             [Comment],3,c3,null; [Comment],4,c4,null",
        ),
        (
            "MATCH (m:Post|Comment {id: 1}) RETURN coalesce(m.image, m.content) AS t ORDER BY t",
            "a.png; c1",
        ),
        (
            "MATCH (m:Post|Comment) WHERE m.image IS NULL AND m.id > 1 RETURN m.content",
            "c3; c4",
        ),
        (
            "MATCH (m:Post|Comment) RETURN min(m.id), max(m.content), count(m.image), \
             count(DISTINCT m)",
            "1,p1,2,5",
        ),
    ]);
}

#[test]
fn hops_optional_match_and_predicates_reach_both_tables() {
    check(&[
        (
            "MATCH (m:Post|Comment)-[:HAS_CREATOR]->(p:Person {id: 1}) \
             RETURN labels(m)[0], m.id ORDER BY m.id, labels(m)[0]",
            "Post,1; Comment,3; Comment,4",
        ),
        (
            "MATCH (p:Person {id: 3})-[:LIKES]->(m:Post|Comment) \
             RETURN labels(m)[0], m.content",
            "Comment,c3; Post,p1",
        ),
        (
            "MATCH (p:Person)<-[:HAS_CREATOR]-(m:Post|Comment) \
             RETURN p.name, count(m) ORDER BY p.name",
            "Ann,3; Bob,2",
        ),
        (
            "MATCH (p:Person) OPTIONAL MATCH (p)<-[:HAS_CREATOR]-(m:Post|Comment) \
             RETURN p.name, count(m) ORDER BY p.name",
            "Ann,3; Bob,2; Cid,0",
        ),
        (
            "MATCH (p:Person) WHERE NOT (p)<-[:HAS_CREATOR]-(:Post|Comment) RETURN p.name",
            "Cid",
        ),
        (
            "MATCH (p:Person) \
             WHERE EXISTS { (p)-[:LIKES]->(m:Post|Comment) WHERE m.id = 3 } \
             RETURN p.name",
            "Cid",
        ),
        (
            "MATCH (m:Post|Comment {id: 1}) \
             OPTIONAL MATCH (m)<-[:REPLY_OF]-(c:Comment) RETURN labels(m)[0], c.id",
            "Comment,3; Post,1",
        ),
    ]);
}

#[test]
fn variable_length_paths_start_and_end_on_either_table() {
    check(&[
        (
            "MATCH (m:Post|Comment {id: 1})<-[:REPLY_OF*0..]-(c:Post|Comment) \
             RETURN labels(m)[0], labels(c)[0], c.id",
            "Comment,Comment,1; Comment,Comment,3; Comment,Comment,4; \
             Post,Comment,1; Post,Comment,3; Post,Comment,4; Post,Post,1",
        ),
        (
            "MATCH (c:Comment {id: 4})-[:REPLY_OF*0..]->(m:Post|Comment) \
             RETURN labels(m)[0], m.id",
            "Comment,1; Comment,3; Comment,4; Post,1",
        ),
        (
            "MATCH (m:Post|Comment {id: 4})-[:REPLY_OF*0..]->(root:Post)\
             <-[:holds]-(f:Forum) RETURN labels(m)[0], root.id, f.id",
            "Comment,1,1",
        ),
    ]);
}

#[test]
fn a_hop_searches_the_named_tables_by_their_indexes() {
    let db = db();
    for query in [
        "MATCH (p:Person {id: 1})<-[:HAS_CREATOR]-(m:Post|Comment) RETURN m.id",
        "MATCH (p:Person {id: 3})-[:LIKES]->(m:Post|Comment) RETURN m.id",
    ] {
        let found = db.explain(query, &[]).unwrap();
        let sql = found.steps[0].sql.as_deref().unwrap();
        let plan = db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[]).unwrap();
        let plan = format!("{:?}", plan.to_values());
        assert!(plan.contains("SEARCH"), "{query}: {plan}");
        assert!(!plan.contains("SCAN"), "{query}: {plan}");
        assert!(!sql.contains("Forum"), "{query}: {sql}");
    }
}

#[test]
fn a_write_and_the_other_label_expressions_are_refused() {
    let db = db();
    for query in [
        "CREATE (:Post|Comment {id: 9})",
        "MERGE (m:Post|Comment {id: 9})",
        "MATCH (p:Person) CREATE (p)<-[:HAS_CREATOR]-(:Post|Comment {id: 9})",
        "MATCH (m:Post&Comment) RETURN m.id",
        "MATCH (m:!Post) RETURN m.id",
        "MATCH (m:%) RETURN m.id",
        "MATCH (m:Post|Comment:Person) RETURN m.id",
        "MATCH (m:Person:Post|Comment) RETURN m.id",
    ] {
        let error = db.cypher(query, &[]).unwrap_err();
        assert!(
            error.to_string().contains("read.match.multi_label"),
            "{query}: {error}"
        );
    }
}

#[test]
fn after_the_match_a_node_is_deleted_but_not_set_or_linked() {
    let db = db();
    for (query, id) in [
        (
            "MATCH (m:Post|Comment {id: 3}) SET m.content = 'z'",
            "write.set.property",
        ),
        (
            "MATCH (p:Person {id: 1}), (m:Post|Comment {id: 3}) CREATE (p)-[:LIKES]->(m)",
            "write.create.rel",
        ),
    ] {
        let error = db.cypher(query, &[]).unwrap_err();
        assert!(error.to_string().contains(id), "{query}: {error}");
    }
    db.cypher("MATCH (m:Post|Comment {id: 1}) DETACH DELETE m", &[])
        .unwrap();
    let left = db
        .cypher("MATCH (m:Post|Comment) RETURN count(*)", &[])
        .unwrap();
    assert_eq!(left.to_values(), [[Value::Integer(3)]]);
}

#[test]
fn a_variable_named_twice_in_one_match_meets_both_labels() {
    check(&[
        ("MATCH (m:Post), (m:Comment|Person) RETURN count(*)", "0"),
        ("MATCH (m:Post|Comment), (m:Comment) RETURN count(*)", "3"),
        ("MATCH (m), (m:Post|Comment) RETURN count(*)", "5"),
        (
            "MATCH (m:Post|Comment)-[:HAS_CREATOR]->(p), (m:Comment) RETURN p.name",
            "Ann; Ann; Bob",
        ),
        (
            "MATCH (m)-[:HAS_CREATOR]->(:Person {id: 1}), (m:Post) RETURN m.id",
            "1",
        ),
    ]);
    let db = db();
    db.cypher("MATCH (m:Post), (m:Comment|Person) DETACH DELETE m", &[])
        .unwrap();
    let left = db.cypher("MATCH (m:Post) RETURN count(*)", &[]).unwrap();
    assert_eq!(left.to_values(), [[Value::Integer(2)]]);
}
