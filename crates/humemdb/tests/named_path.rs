//! `length(path)`, `size(relationships(path))` and `shortestPath()` (#668).

use humemdb::{Database, Value};
use humemdb_cypher::mapping::{
    End, Mapping, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};

fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY (id));
         CREATE REL TABLE KNOWS(FROM Person TO Person, w INT64);
         INSERT INTO Person(id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');
         INSERT INTO KNOWS(src, dst, w) VALUES (1, 2, 1), (2, 3, 1), (1, 3, 1), (3, 4, 1);",
    )
    .unwrap();
    db
}

fn ints(db: &Database, q: &str) -> Vec<Vec<i64>> {
    db.cypher(q, &[])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
        .into_iter()
        .map(|r| {
            r.into_iter()
                .map(|v| match v {
                    Value::Integer(i) => i,
                    other => panic!("{q}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

/// `(label, table, key, properties)`.
type Node<'a> = (&'a str, &'a str, &'a [&'a str], &'a [(&'a str, ValueType)]);

/// `(type, table, key, [columns of the start, of the end], [what each references], enforced)`.
type Rel<'a> = (
    &'a str,
    &'a str,
    &'a [&'a str],
    [&'a [&'a str]; 2],
    [&'a [&'a str]; 2],
    bool,
);

/// A database opened with a mapping that says what no key of its tables does: one node table, and
/// a table of relationships from one of its nodes to another.
fn open_mapped(node: Node, rel: Rel, setup: &str) -> Database {
    let owned = |v: &[&str]| v.iter().map(|c| (*c).to_owned()).collect::<Vec<_>>();
    let (label, table, key, properties) = node;
    let (rel_type, edges, edge_key, columns, referenced, enforced) = rel;
    let end = |i: usize| End {
        table: table.into(),
        columns: owned(columns[i]),
        referenced: owned(referenced[i]),
    };
    let mapping = Mapping {
        nodes: vec![NodeSource {
            labels: vec![label.into()],
            table: table.into(),
            key: owned(key),
            properties: properties
                .iter()
                .map(|(name, value_type)| Property {
                    name: (*name).into(),
                    column: (*name).into(),
                    value_type: *value_type,
                })
                .collect(),
        }],
        relationships: vec![RelationshipSource {
            rel_type: rel_type.into(),
            origin: RelationshipOrigin::Table {
                table: edges.into(),
                key: owned(edge_key),
            },
            from: end(0),
            to: end(1),
            properties: vec![],
            enforced,
        }],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(humemdb::Options::with_mapping(mapping)).unwrap();
    db.execute_batch(setup).unwrap();
    db
}

fn refusal(db: &Database, q: &str) -> String {
    db.cypher(q, &[]).expect_err(q).to_string()
}

#[test]
fn whole_path_sort_cannot_bypass_the_json_order_guard() {
    let db = graph();
    let q = "MATCH p = (a:Person)-[:KNOWS*1..2]->(b)
             RETURN p
             ORDER BY CASE WHEN p IS NOT NULL
                      THEN {nodes: nodes(p), relationships: relationships(p)} END
             LIMIT 1";
    assert!(refusal(&db, q).contains("read.order"));
}

#[test]
fn explicit_case_is_not_a_path_list_and_properties_are_still_comparable() {
    let db = graph();
    let q = "MATCH (a:Person) OPTIONAL MATCH p = (a)-[:KNOWS]->(b)
             RETURN CASE WHEN p IS NOT NULL THEN [a,b] END = [a,b] ORDER BY a.id";
    let rows = db.cypher(q, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[4], vec![Value::Null]);
    let q = "MATCH p = (:Person)-[:KNOWS]->()-[:KNOWS]->(:Person)
             WHERE relationships(p)[0].w = last(relationships(p)).w
             RETURN count(*)";
    assert_eq!(ints(&db, q), vec![vec![3]]);
}

#[test]
fn returned_paths_match_the_ordered_lists() {
    let db = graph();
    db.execute("UPDATE KNOWS SET w = 10*src + dst", &[])
        .unwrap();
    db.execute("INSERT INTO KNOWS(src, dst, w) VALUES (2,1,21)", &[])
        .unwrap();
    for pattern in [
        "(a:Person {id: 4})<-[:KNOWS]-()<-[:KNOWS]-(b)",
        "(a:Person {id: 4})<-[:KNOWS*0..2]-(b)",
        "(a:Person {id: 1})-[:KNOWS*2]->(a)",
        "(a:Person {id: 1})",
    ] {
        let q =
            format!("MATCH p = {pattern} RETURN p, nodes(p), relationships(p) ORDER BY length(p)");
        let rows = db.cypher(&q, &[]).unwrap().to_values();
        assert!(!rows.is_empty(), "{q}");
        for row in rows {
            let Value::Map(path) = &row[0] else {
                panic!("{q}: {:?}", row[0]);
            };
            assert_eq!(path.len(), 2);
            assert_eq!(path["nodes"], row[1]);
            assert_eq!(path["relationships"], row[2]);
        }
    }
}

#[test]
fn whole_paths_distinguish_zero_hops_from_a_missing_optional_match() {
    let db = graph();
    for steps in ["-[:KNOWS]->", "-[:KNOWS*1..2]->"] {
        let q = format!(
            "MATCH (a:Person {{id: 4}}) OPTIONAL MATCH p = (a){steps}(b) RETURN p AS route"
        );
        assert_eq!(
            db.cypher(&q, &[]).unwrap().to_values(),
            vec![vec![Value::Null]]
        );
    }
    let q = "MATCH p = (a:Person {id: 4})-[:KNOWS*0..2]->(b)
             RETURN p AS route, [a] ORDER BY length(route)";
    let rows = db.cypher(q, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 1);
    let Value::Map(path) = &rows[0][0] else {
        panic!("{rows:?}");
    };
    assert_eq!(path["nodes"], rows[0][1]);
    assert_eq!(path["relationships"], Value::List(vec![]));
}

#[test]
fn star_and_union_all_keep_whole_paths_without_collapsing_duplicates() {
    let db = graph();
    let q = "MATCH p = (:Person {id: 1})-[:KNOWS*1..2]->(:Person) RETURN * ORDER BY length(p)";
    let rows = db.cypher(q, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 4);
    for (row, hops) in rows.iter().zip([1, 1, 2, 2]) {
        let [Value::Map(path)] = row.as_slice() else {
            panic!("{row:?}");
        };
        assert!(matches!(&path["relationships"], Value::List(rs) if rs.len() == hops));
    }
    let branch = "MATCH p = (:Person {id: 1})-[:KNOWS]->(:Person {id: 2}) RETURN p";
    let q = format!("{branch} UNION ALL {branch}");
    let rows = db.cypher(&q, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], rows[1]);
    let q = format!("{branch} UNION {branch}");
    assert!(refusal(&db, &q).contains("read.union"));
    let q = format!("{branch} UNION ALL RETURN null AS p");
    let rows = db.cypher(&q, &[]).unwrap();
    assert_eq!(rows.types(), [humemdb_cypher::resolve::Type::Path]);
    assert_eq!(rows.to_values()[1], vec![Value::Null]);
    let q = format!("{branch} UNION ALL RETURN {{nodes: [], relationships: []}} AS p");
    assert!(refusal(&db, &q).contains("read.union"));
}

#[test]
fn whole_path_projection_does_not_compare_or_carry_entities() {
    let db = graph();
    for suffix in [
        "RETURN DISTINCT p",
        "RETURN p, count(*)",
        "RETURN p = p",
        "RETURN collect(p)",
        "WITH p RETURN p",
        "SET a.name = 'x' RETURN p",
    ] {
        let q = format!("MATCH p = (a:Person)-[:KNOWS]->(b) {suffix}");
        let error = refusal(&db, &q);
        assert!(error.contains("read.named_path"), "{q}: {error}");
    }
}

#[test]
fn fixed_path_lists_follow_the_written_order() {
    let db = graph();
    let direct = "MATCH p = (a:Person)-[:KNOWS]->(b:Person) RETURN nodes(p), relationships(p)";
    let rows = db.cypher(direct, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 4);
    for row in rows {
        assert!(matches!(&row[0], Value::List(nodes) if nodes.len() == 2));
        assert!(matches!(&row[1], Value::List(rels) if rels.len() == 1));
    }
    let query = "MATCH p = (a:Person {id: 4})<-[r:KNOWS]-(b)<-[s:KNOWS]-(c)
                 RETURN nodes(p), relationships(p), [a,b,c], [r,s], c.id ORDER BY c.id";
    let rows = db.cypher(query, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row[0], row[2]);
        assert_eq!(row[1], row[3]);
    }
}

#[test]
fn anonymous_steps_survive_with_and_repeated_nodes_keep_their_positions() {
    let db = graph();
    db.execute("INSERT INTO KNOWS(src, dst, w) VALUES (2,1,7)", &[])
        .unwrap();
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS]->()-[:KNOWS]->(a)
             WITH nodes(p) AS ns, relationships(p) AS rs
             RETURN ns[0].id, ns[1].id, ns[2].id, rs[0].w, rs[1].w";
    assert_eq!(ints(&db, q), vec![vec![1, 2, 1, 1, 7]]);
}

#[test]
fn bounded_lists_match_the_written_steps_including_reversed_hops() {
    let db = graph();
    db.execute("UPDATE KNOWS SET w = 10*src + dst", &[])
        .unwrap();
    let run = |steps: &str| {
        let q = format!(
            "MATCH p = (a:Person {{id: 4}}){steps}(b:Person)
            RETURN nodes(p), relationships(p), length(p), b.id ORDER BY b.id"
        );
        db.cypher(&q, &[]).unwrap().to_values()
    };
    let written = run("<-[:KNOWS]-()<-[:KNOWS]-");
    assert_eq!(written.len(), 2);
    assert_eq!(run("<-[:KNOWS*2]-"), written);
    assert_eq!(run("<-[:KNOWS]-()<-[:KNOWS*1..1]-"), written);
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS*0..2]->(b)
             WITH nodes(p) AS ns, relationships(p) AS rs
             RETURN ns[0].id, last(ns).id, size(rs) ORDER BY size(rs), last(ns).id";
    assert_eq!(
        ints(&db, q),
        vec![
            vec![1, 1, 0],
            vec![1, 2, 1],
            vec![1, 3, 1],
            vec![1, 3, 2],
            vec![1, 4, 2]
        ]
    );
}

#[test]
fn a_zero_hop_has_one_node_and_a_missing_path_has_no_lists() {
    let db = graph();
    let q = "MATCH p = (a:Person {id: 4})-[:KNOWS*0..2]->(b)
             RETURN nodes(p), [a], relationships(p)";
    let rows = db.cypher(q, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], rows[0][1]);
    assert_eq!(rows[0][2], Value::List(vec![]));
    let q = "MATCH (a:Person {id: 4}) OPTIONAL MATCH p = (a)-[:KNOWS*1..2]->(b)
             RETURN nodes(p), relationships(p)";
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values(),
        vec![vec![Value::Null, Value::Null]]
    );
}

#[test]
fn bounded_lists_preserve_repeated_visits_and_refuse_identity_or_write_guesses() {
    let db = graph();
    db.execute("INSERT INTO KNOWS(src, dst, w) VALUES (2,1,7)", &[])
        .unwrap();
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS*2]->(a)
             RETURN nodes(p)[0].id, nodes(p)[1].id, nodes(p)[2].id, relationships(p)[1].w";
    assert_eq!(ints(&db, q), vec![vec![1, 2, 1, 7]]);
    for q in [
        "MATCH (a:Person) WHERE EXISTS { MATCH p = (a)-[:KNOWS*1..2]->(b) WHERE nodes(p)[0].id = 1 } RETURN a.id",
        "MATCH (a:Person) RETURN COUNT { MATCH p = (a)-[:KNOWS*1..2]->(b) WHERE relationships(p)[0].w = 1 }",
        "MATCH p = (a:Person)-[:KNOWS*1..2]->(b) RETURN a IN nodes(p)",
        "MATCH p = (a:Person)-[:KNOWS*1..2]->(b) SET a.name = 'x' RETURN nodes(p)",
        "MATCH p = (a:Person)-[:KNOWS*1..2]->(b) WITH nodes(p) AS ns RETURN ns[0] = ns[1]",
    ] {
        let err = refusal(&db, q);
        assert!(err.contains("read.named_path"), "{q}: {err}");
    }
}

#[test]
fn bounded_hops_use_the_property_types_of_the_table_actually_visited() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Person(id INT64, PRIMARY KEY (id));
         CREATE NODE TABLE City(id INT64, flag INT64, PRIMARY KEY (id));
         CREATE REL TABLE KNOWS(FROM Person TO Person, flag BOOL);
         CREATE REL TABLE ROAD(FROM City TO City, flag INT64);
         INSERT INTO Person(id) VALUES (1), (2);
         INSERT INTO KNOWS(src, dst, flag) VALUES (1, 2, true);",
    )
    .unwrap();
    let run = |step: &str| {
        let q = format!("MATCH p = (:Person)-[{step}]->(:Person) RETURN relationships(p)");
        db.cypher(&q, &[]).unwrap().to_values()
    };
    let written = run(":KNOWS");
    assert_eq!(written.len(), 1);
    assert_eq!(run("*1..2"), written);
}

#[test]
fn optional_bounded_lists_do_not_encode_unrelated_blobs() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Doc(id INT64, photo BLOB, PRIMARY KEY (id));
         CREATE REL TABLE K(FROM Doc TO Doc, data BLOB);
         INSERT INTO Doc(id, photo) VALUES (1, NULL), (2, NULL), (10, x'FF'), (11, NULL);
         INSERT INTO K(src, dst, data) VALUES (1, 2, NULL), (10, 11, x'FE');",
    )
    .unwrap();
    for list in ["nodes(p)", "relationships(p)"] {
        let q = format!(
            "MATCH (a:Doc) WHERE a.id < 3 OPTIONAL MATCH p = (a)-[:K*1..2]->(b)
                         RETURN {list} ORDER BY a.id"
        );
        let rows = db.cypher(&q, &[]).unwrap().to_values();
        assert_eq!(rows.len(), 2);
        assert!(matches!(rows[0][0], Value::List(_)));
        assert_eq!(rows[1], vec![Value::Null]);
        let error = refusal(&db, &q.replace("a.id < 3", "a.id = 10"));
        assert!(error.contains("binary property"), "{error}");
    }
}

#[test]
fn bounded_lists_only_report_unencodable_properties_on_joined_rows() {
    for (ty, value) in [("TEXT", "x'FF'"), ("JSON", "'oops'"), ("BLOB", "x'FE'")] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE Doc(id INTEGER PRIMARY KEY, data {ty});
             CREATE TABLE K(src REFERENCES Doc(id), dst REFERENCES Doc(id), PRIMARY KEY (src, dst));
             INSERT INTO Doc(id, data) VALUES (1, NULL), (2, NULL), (10, {value}), (11, NULL);
             INSERT INTO K(src, dst) VALUES (1, 2), (10, 11);"
        ))
        .unwrap();
        let q = "MATCH (a:Doc) WHERE a.id < 3 OPTIONAL MATCH p = (a)-[:K*1..2]->(b)
                 RETURN nodes(p) ORDER BY a.id";
        let rows = db
            .cypher(q, &[])
            .unwrap_or_else(|e| panic!("{ty}: {e}"))
            .to_values();
        assert_eq!(rows.len(), 2);
        assert!(matches!(rows[0][0], Value::List(_)));
        assert_eq!(rows[1], vec![Value::Null]);
        let q = "MATCH (a:Doc) WHERE a.id < 3 OPTIONAL MATCH p = (a)-[:K*1..2]->(b)
                 WHERE nodes(p)[0].id = 1 RETURN a.id, b.id ORDER BY a.id";
        let rows = db
            .cypher(q, &[])
            .unwrap_or_else(|e| panic!("{ty}: {e}"))
            .to_values();
        assert_eq!(
            rows,
            vec![
                vec![Value::Integer(1), Value::Integer(2)],
                vec![Value::Integer(2), Value::Null]
            ]
        );
        for (q, expected) in [
            (
                "MATCH p = (a:Doc)-[:K*1..2]->(b) WHERE a.id + b.id < 5
                 WITH nodes(p) AS ns WHERE size(ns) = 2 RETURN ns",
                1,
            ),
            (
                "MATCH (x:Doc) WHERE x.id < 3 MATCH p = (a:Doc)-[:K*1..2]->(b)
                 WHERE a.id = x.id WITH nodes(p) AS ns WHERE size(ns) = 2 RETURN ns",
                1,
            ),
            (
                "MATCH (x:Doc) WHERE x.id < 3 OPTIONAL MATCH p = (a:Doc)-[:K*1..2]->(b)
              WHERE a.id = x.id AND nodes(p)[0].id = 1 RETURN x.id, b.id ORDER BY x.id",
                2,
            ),
            (
                "MATCH (a:Doc) WHERE a.id < 3 MATCH p = (a)-[:K*1..2]->(b)
              WITH nodes(p) AS ns WHERE size(ns) = 2 RETURN ns",
                1,
            ),
            (
                "MATCH p = (a:Doc)-[:K*1..2]->(b)
              WHERE a.id + b.id < 5 AND nodes(p)[0].id = 1 RETURN a.id",
                1,
            ),
        ] {
            let rows = db
                .cypher(q, &[])
                .unwrap_or_else(|e| panic!("{ty}: {q}: {e}"))
                .to_values();
            assert_eq!(rows.len(), expected, "{ty}: {q}");
        }
        let q = "MATCH p = (a:Doc {id: 10})-[:K*1..2]->(b) RETURN nodes(p)";
        let error = refusal(&db, q);
        assert!(error.contains("a path list cannot hold"), "{ty}: {error}");
        db.execute("DELETE FROM K WHERE src = 10", &[]).unwrap();
        for q in [
            "MATCH p = (a:Doc {id: 10})-[:K*1..2]->(b:Doc {id: 11})
             WHERE nodes(p)[0].id = 10 RETURN b.id",
            "MATCH p = (a:Doc {id: 10})-[:K*1..2]->(b:Doc {id: 11})
             WITH nodes(p) AS ns WHERE size(ns) = 2 RETURN ns",
        ] {
            assert!(
                db.cypher(q, &[]).unwrap().to_values().is_empty(),
                "{ty}: {q}"
            );
        }
    }
}

#[test]
fn filtering_a_bounded_list_keeps_the_start_lookup_indexable() {
    let db = graph();
    db.execute_batch(
        "CREATE INDEX person_start_name ON Person(name);
                       CREATE INDEX knows_start ON KNOWS(src);",
    )
    .unwrap();
    let q = "MATCH p = (a:Person {name: 'a'})-[:KNOWS*1..2]->(b)
             WHERE nodes(p)[1].name = 'b' RETURN b.id ORDER BY b.id";
    assert_eq!(ints(&db, q), vec![vec![2], vec![3]]);
    let e = db.explain(q, &[]).unwrap();
    let sql = e.steps.iter().find_map(|s| s.sql.as_deref()).unwrap();
    let plan = db
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
        .unwrap()
        .to_values();
    assert!(plan.iter().any(|r| matches!(&r[3], Value::Text(detail) if detail.contains("SEARCH") && detail.contains("person_start_name"))), "{plan:?} {sql}");
}

#[test]
fn bounded_lists_check_mapped_vector_bytes_before_decoding() {
    use humemdb_cypher::mapping::{
        End, Mapping, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
    };
    let end = |column: &str| End {
        table: "doc".into(),
        columns: vec![column.into()],
        referenced: vec!["id".into()],
    };
    let mapping = Mapping {
        nodes: vec![NodeSource {
            labels: vec!["Doc".into()],
            table: "doc".into(),
            key: vec!["id".into()],
            properties: vec![
                Property {
                    name: "id".into(),
                    column: "id".into(),
                    value_type: ValueType::Integer,
                },
                Property {
                    name: "data".into(),
                    column: "data".into(),
                    value_type: ValueType::Vector,
                },
            ],
        }],
        relationships: vec![RelationshipSource {
            rel_type: "K".into(),
            origin: RelationshipOrigin::Table {
                table: "link".into(),
                key: vec!["id".into()],
            },
            from: end("src"),
            to: end("dst"),
            properties: vec![],
            enforced: false,
        }],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(humemdb::Options::with_mapping(mapping)).unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, data BLOB);
        CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER);
        INSERT INTO doc VALUES (1, x'0000803F'), (2, NULL), (10, x'010203'), (11, '[1,2]');
        INSERT INTO link(src,dst) VALUES (1,2), (10,2), (11,2);",
    )
    .unwrap();
    let q = "MATCH (a:Doc) WHERE a.id = 1 OPTIONAL MATCH p = (a)-[:K*1..2]->(b) RETURN nodes(p)";
    assert_eq!(db.cypher(q, &[]).unwrap().to_values().len(), 1);
    for id in [10, 11] {
        let q = format!("MATCH p = (a:Doc {{id: {id}}})-[:K*1..2]->(b) RETURN nodes(p)");
        let err = refusal(&db, &q);
        assert!(err.contains("a path list cannot hold"), "{err}");
    }
}

#[test]
fn named_paths_survive_writes() {
    let db = graph();
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS]->(b) SET a.name = 'x'
             RETURN nodes(p), relationships(p), size(nodes(p))";
    let rows = db.cypher(q, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert!(matches!(&row[0], Value::List(ns) if ns.len() == 2));
        assert!(matches!(&row[1], Value::List(rs) if rs.len() == 1));
        assert_eq!(row[2], Value::Integer(2));
    }
}

#[test]
fn distinct_keeps_anonymous_nodes_read_through_the_path() {
    let db = graph();
    let q = "MATCH p = (:Person) UNWIND nodes(p) AS n RETURN DISTINCT n.id ORDER BY n.id";
    assert_eq!(ints(&db, q), vec![vec![1], vec![2], vec![3], vec![4]]);
}

#[test]
fn a_projected_path_list_can_be_sorted_by_its_size() {
    let db = graph();
    db.execute("UPDATE KNOWS SET w = rowid", &[]).unwrap();
    for f in ["nodes", "relationships"] {
        let q = format!(
            "MATCH p = (a:Person)-[:KNOWS]->(b) RETURN DISTINCT {f}(p) ORDER BY size({f}(p))"
        );
        assert_eq!(db.cypher(&q, &[]).unwrap().to_values().len(), 4, "{q}");
    }
}

#[test]
fn grouping_by_length_does_not_group_the_anonymous_steps() {
    let db = graph();
    for property in ["nodes(p)[1].id", "relationships(p)[0].w"] {
        let q = format!(
            "MATCH p = (:Person)-[:KNOWS]->(:Person)
             RETURN length(p) AS l,
             COUNT {{ MATCH (x:Person) WHERE x.id < {property} }} + count(*) AS n"
        );
        let error = refusal(&db, &q);
        assert!(error.contains("AmbiguousAggregationExpression"), "{error}");
    }
}

#[test]
fn path_membership_compares_entities_and_preserves_a_missing_list() {
    let db = graph();
    let empty = "MATCH p = (a:Person {id: 1}) MATCH ()-[r:KNOWS]->()
                 WHERE NOT r IN relationships(p) RETURN count(*)";
    assert_eq!(ints(&db, empty), vec![vec![4]]);
    let found = "MATCH p = (a:Person)-[r:KNOWS]->(b)-[:KNOWS]->(c)
                 WHERE r IN relationships(p) AND c IN nodes(p) RETURN count(*)";
    assert_eq!(ints(&db, found), vec![vec![3]]);
    let miss = "MATCH (a:Person {id: 4}) OPTIONAL MATCH p = (a)-[:KNOWS]->(b)
                RETURN a IN nodes(p)";
    assert_eq!(
        db.cypher(miss, &[]).unwrap().to_values(),
        vec![vec![Value::Null]]
    );
}

#[test]
fn path_membership_distinguishes_tables_with_the_same_key() {
    let db = graph();
    db.execute_batch(
        "CREATE NODE TABLE City(id INT64, PRIMARY KEY (id));
         CREATE REL TABLE LIKES(FROM Person TO Person);
         INSERT INTO City(id) VALUES (1);
         INSERT INTO LIKES(src, dst) VALUES (1, 2);",
    )
    .unwrap();
    let nodes = "MATCH p = (a:Person {id: 1}) MATCH (x:City)
                 WHERE x IN nodes(p) RETURN count(*)";
    assert_eq!(ints(&db, nodes), vec![vec![0]]);
    let rels = "MATCH p = (a:Person {id: 1})-[:KNOWS]->(b:Person {id: 2})
                MATCH (a)-[r]->(b) WHERE NOT r IN relationships(p) RETURN count(*)";
    assert_eq!(ints(&db, rels), vec![vec![1]]);
    let typed = "MATCH p = (a:Person {id: 1})-[r]->(b:Person {id: 2})
                 MATCH (a)-[k:KNOWS]->(b) WHERE k IN relationships(p) RETURN count(*)";
    assert_eq!(ints(&db, typed), vec![vec![1]]);
    let missing = "MATCH (a:Person {id: 1}) OPTIONAL MATCH (x:City {id: 8})
                   RETURN a IN [x], x IN [a], a IN [x, a]";
    assert_eq!(
        db.cypher(missing, &[]).unwrap().to_values(),
        vec![vec![Value::Null, Value::Null, Value::Boolean(true)]]
    );
}

#[test]
fn path_membership_refuses_to_identify_distinct_edges_by_equal_properties() {
    let db = graph();
    for expr in [
        "RETURN any(r IN relationships(p) WHERE r IN relationships(q))",
        "UNWIND relationships(p) AS r RETURN r IN relationships(q)",
        "RETURN relationships(p) = relationships(q)",
        "RETURN relationships(p)[0] = relationships(q)[0]",
        "RETURN head(relationships(p)) <> last(relationships(q))",
        "RETURN relationships(p) IN [relationships(q)]",
        "RETURN CASE relationships(p) WHEN relationships(q) THEN 1 ELSE 0 END",
        "WITH relationships(p) AS rs, relationships(q) AS ss RETURN rs = ss",
        "WITH relationships(p) AS rs, relationships(q) AS ss UNWIND rs AS r RETURN r IN ss",
        "RETURN [r IN relationships(p) | r] = relationships(q)",
        "RETURN {path: relationships(p)} = {path: relationships(q)}",
        "MATCH (x:Person {name: relationships(p)}) RETURN x",
    ] {
        let query = format!(
            "MATCH p = (:Person {{id: 1}})-[:KNOWS]->(:Person {{id: 2}}),
                   q = (:Person {{id: 3}})-[:KNOWS]->(:Person {{id: 4}}) {expr}"
        );
        let err = refusal(&db, &query);
        assert!(err.contains("read.named_path"), "{err}");
    }
}

#[test]
fn path_membership_compares_binary_keys_across_bindings() {
    let db = graph();
    db.execute_batch(
        "CREATE NODE TABLE Doc(hash BLOB, PRIMARY KEY (hash));
         CREATE REL TABLE HAS(FROM Person TO Doc);
         INSERT INTO Doc(hash) VALUES (x'FF00');",
    )
    .unwrap();
    let mixed = "MATCH p = (a:Person)-[]->(m) MATCH (d:Doc)
                 WHERE d IN nodes(p) RETURN count(*)";
    assert_eq!(ints(&db, mixed), vec![vec![0]]);
    db.execute_batch("INSERT INTO HAS(src, dst) VALUES (1, x'FF00');")
        .unwrap();
    for q in [mixed.to_owned(), mixed.replace("nodes(p)", "[a, m]")] {
        assert_eq!(ints(&db, &q), vec![vec![1]]);
    }
    for list in ["[a, d]", "nodes(p)"] {
        let q = format!("MATCH p = (a:Person)-[:HAS]->(d:Doc) WHERE d IN {list} RETURN count(*)");
        assert_eq!(ints(&db, &q), vec![vec![1]]);
    }
}

#[test]
fn fixed_path_can_have_only_a_node() {
    let db = graph();
    let q = "MATCH p = (a:Person {id: 1}) RETURN nodes(p), [a], relationships(p)";
    let rows = db.cypher(q, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], rows[0][1]);
    assert_eq!(rows[0][2], Value::List(vec![]));
}

#[test]
fn fixed_path_optional_miss_has_null_lists() {
    let db = graph();
    let q = "MATCH (a:Person {id: 4}) OPTIONAL MATCH p = (a)-[:KNOWS]->(b)
             RETURN nodes(p), relationships(p), size(nodes(p))";
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values(),
        vec![vec![Value::Null; 3]]
    );
}

#[test]
fn optional_path_defaults_can_be_ordered() {
    let db = graph();
    let q = "MATCH (a:Person {id: 4}) OPTIONAL MATCH p = (a)-[:KNOWS]->(b)
             RETURN coalesce(nodes(p)[0].id, 0) < 5,
                    coalesce(size(nodes(p)), 0) < 1,
                    coalesce(length(p), 0) < 1,
                    size([r IN coalesce(relationships(p), []) | r]) < 1";
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values(),
        vec![vec![Value::Boolean(true); 4]]
    );
}

#[test]
fn a_node_count_needs_only_the_length() {
    let db = graph();
    let shortest = "MATCH p = shortestPath((a:Person {id: 1})-[:KNOWS*]->(b:Person {id: 4}))
                    RETURN size(nodes(p))";
    assert_eq!(ints(&db, shortest), vec![vec![3]]);
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS*0..2]->(b)
             RETURN size(nodes(p)) AS n ORDER BY n";
    assert_eq!(
        ints(&db, q),
        vec![vec![1], vec![2], vec![2], vec![3], vec![3]]
    );
}

#[test]
fn untyped_edge_values_keep_the_node_keys_affinity_on_long_paths() {
    // an edge table with a key of its own, which only a mapping given at open makes a
    // relationship
    let db = open_mapped(
        ("Person", "person", &["id"], &[("name", ValueType::String)]),
        (
            "KNOWS",
            "knows",
            &["id"],
            [&["src"], &["dst"]],
            [&["id"], &["id"]],
            true,
        ),
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src REFERENCES person(id), dst REFERENCES person(id));
         INSERT INTO person VALUES (1,'a'),(2,'b'),(3,'c');
         INSERT INTO knows VALUES (1,'01','2'),(2,'02','3');",
    );
    let query = "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) RETURN a.name, b.name, length(p)";
    let rows = db.cypher(query, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 3);
}

#[test]
fn a_binary_index_on_a_nocase_node_key_does_not_multiply_trails() {
    // no foreign key can name `code`: the mapping is given at open
    let db = open_mapped(
        (
            "Person",
            "person",
            &["code"],
            &[("code", ValueType::String)],
        ),
        (
            "KNOWS",
            "knows",
            &["id"],
            [&["src"], &["dst"]],
            [&["code"], &["code"]],
            false,
        ),
        "CREATE TABLE person(code TEXT COLLATE NOCASE, PRIMARY KEY(code COLLATE BINARY));
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src TEXT, dst TEXT);
         INSERT INTO person VALUES ('a'), ('A'), ('b');
         INSERT INTO knows VALUES (1, 'a', 'b');",
    );
    let query = "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) RETURN a.code, b.code, length(p)";
    // The short expansion joins both 'a' and 'A'. A lookup through the column
    // cannot identify which one supplied the key, so keep the old join limit.
    let rows = db
        .cypher(&query.replace("..32", "..31"), &[])
        .unwrap()
        .to_values();
    assert_eq!(rows.len(), 2);
    assert!(refusal(&db, query).contains("read.match.too_many_tables"));
}

#[test]
fn an_enforced_alternate_key_still_lets_a_long_path_drop_node_joins() {
    // the nodes are keyed by `uid`, not by the primary key: the mapping is given at open
    let db = open_mapped(
        ("Person", "person", &["uid"], &[("uid", ValueType::Integer)]),
        (
            "KNOWS",
            "knows",
            &["id"],
            [&["src"], &["dst"]],
            [&["uid"], &["uid"]],
            true,
        ),
        "CREATE TABLE person(id INTEGER PRIMARY KEY, uid INTEGER NOT NULL UNIQUE);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(uid),
                            dst INTEGER NOT NULL REFERENCES person(uid));",
    );
    let q = "MATCH (a:Person)-[:KNOWS*62..62]->(b:Person)-[:KNOWS]-(c:Person) RETURN count(*)";
    assert_eq!(ints(&db, q), vec![vec![0]]);
}

#[test]
fn a_shared_source_value_does_not_make_an_undirected_edge_a_loop() {
    // `team` is no key, so no foreign key can name it: the mapping is given at open
    let db = open_mapped(
        ("Person", "person", &["id"], &[("id", ValueType::Integer)]),
        (
            "R",
            "e",
            &["id"],
            [&["src"], &["dst"]],
            [&["team"], &["id"]],
            false,
        ),
        "CREATE TABLE person(id INTEGER PRIMARY KEY, team TEXT);
         CREATE TABLE e(id INTEGER PRIMARY KEY, src TEXT, dst INTEGER);
         INSERT INTO person VALUES (1,'x'),(2,'x');
         INSERT INTO e VALUES (1,'x',2);",
    );
    let mut both = ints(&db, "MATCH (a:Person)-[:R]-(b:Person) RETURN a.id, b.id");
    both.sort();
    assert_eq!(both, vec![vec![1, 2], vec![2, 1], vec![2, 2]]);
}

#[test]
fn a_reference_to_an_alternate_key_cannot_walk_via_nullable_primary_keys() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE Person(code TEXT PRIMARY KEY, uid INTEGER NOT NULL UNIQUE);
         CREATE TABLE KNOWS(
             src INTEGER NOT NULL REFERENCES Person(uid),
             dst INTEGER NOT NULL REFERENCES Person(uid), PRIMARY KEY (src, dst));
         INSERT INTO Person VALUES ('a', 1), (NULL, 2), ('c', 3);
         INSERT INTO KNOWS VALUES (1, 2), (2, 3);",
    )
    .unwrap();
    for len in ["", "*1..1"] {
        let query = format!("MATCH (a:Person)-[:KNOWS{len}]-(b:Person) RETURN a.uid, b.uid");
        let mut both = ints(&db, &query);
        both.sort();
        assert_eq!(both, vec![vec![1, 2], vec![2, 1], vec![2, 3], vec![3, 2]]);
    }
    let query = "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) RETURN a.uid, b.uid, length(p)";
    // Alternate references need the intermediate node joins. The 32-hop branch
    // would need 65 tables, so it must still be refused instead of losing rows.
    assert!(refusal(&db, query).contains("read.match.too_many_tables"));
    let mut actual = ints(&db, &query.replace("..32", "..31"));
    actual.sort();
    assert_eq!(actual, vec![vec![1, 2, 1], vec![1, 3, 2], vec![2, 3, 1]]);
}

#[test]
fn long_named_ranges_stop_at_the_bound_and_keep_distinct_trails() {
    let db = graph();
    db.execute_batch(
        "DELETE FROM KNOWS;
         WITH RECURSIVE n(i) AS (SELECT 5 UNION ALL SELECT i+1 FROM n WHERE i < 36)
         INSERT INTO Person(id) SELECT i FROM n;
         INSERT INTO KNOWS(src,dst) SELECT id,id+1 FROM Person WHERE id < 36;
         INSERT INTO KNOWS(src,dst) VALUES (1,2);",
    )
    .unwrap();
    let q = "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person)
             RETURN a.id, b.id, length(p) AS n";
    let mut actual: Vec<_> = ints(&db, q).into_iter().filter(|r| r[0] == 1).collect();
    actual.sort();
    let expected: Vec<_> = (1..=32)
        .flat_map(|n| [vec![1, n + 1, n], vec![1, n + 1, n]])
        .collect();
    assert_eq!(actual, expected);
}

#[test]
fn the_length_of_each_trail_is_listed() {
    let db = graph();
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id, length(path) AS n ORDER BY b.id, n";
    let want = vec![vec![2, 1], vec![3, 1], vec![3, 2], vec![4, 2], vec![4, 3]];
    assert_eq!(ints(&db, q), want);
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id, size(relationships(path)) AS n ORDER BY b.id, n";
    assert_eq!(ints(&db, q), want);
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) WITH b, length(path) AS n WHERE n > 1 RETURN b.id, n ORDER BY n DESC, b.id";
    assert_eq!(ints(&db, q), vec![vec![4, 3], vec![3, 2], vec![4, 2]]);
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id ORDER BY length(path) DESC, b.id LIMIT 1";
    assert_eq!(ints(&db, q), vec![vec![4]]);
}

#[test]
fn the_shortest_length_by_end_node_uses_the_search() {
    let db = graph();
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..8]->(b:Person) RETURN b.id, min(length(path)) AS n ORDER BY b.id";
    assert_eq!(ints(&db, q), vec![vec![2, 1], vec![3, 1], vec![4, 2]]);
    let steps = db.explain(q, &[]).unwrap().steps;
    assert!(
        steps.iter().any(|s| s
            .sql
            .as_deref()
            .is_some_and(|t| t.contains("WITH RECURSIVE"))),
        "the length-only minimum is a breadth first search"
    );
}

#[test]
fn shortest_path_finds_the_least_length() {
    let db = graph();
    let q = |a: i64, b: i64, arrow: &str| {
        format!(
            "MATCH path = shortestPath((a:Person {{id: {a}}}){arrow}(b:Person {{id: {b}}})) RETURN length(path)"
        )
    };
    assert_eq!(ints(&db, &q(1, 4, "-[:KNOWS*..8]->")), vec![vec![2]]);
    assert!(ints(&db, &q(4, 1, "-[:KNOWS*..8]->")).is_empty());
    assert_eq!(ints(&db, &q(4, 1, "-[:KNOWS*..8]-")), vec![vec![2]]);
    assert_eq!(ints(&db, &q(4, 1, "<-[:KNOWS*..8]-")), vec![vec![2]]);
    assert!(ints(&db, &q(1, 4, "-[:KNOWS*..1]->")).is_empty());
    assert_eq!(ints(&db, &q(1, 2, "-[:KNOWS]->")), vec![vec![1]]);
    let q = "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]-(b:Person)) WHERE b.id > 1 RETURN b.id, length(path) ORDER BY b.id";
    assert_eq!(ints(&db, q), vec![vec![2, 1], vec![3, 1], vec![4, 2]]);
}

#[test]
fn a_start_that_is_the_end_is_as_in_neo4j() {
    let db = graph();
    let same = |lo: &str| {
        format!(
            "MATCH path = shortestPath((a:Person {{id: 1}})-[:KNOWS*{lo}8]->(b:Person {{id: 1}})) RETURN length(path)"
        )
    };
    let e = refusal(&db, &same(".."));
    assert!(
        e.contains("ExecutionFailed") || e.contains("start and end nodes are the same"),
        "{e}"
    );
    assert_eq!(ints(&db, &same("0..")), vec![vec![0]]);
}

#[test]
fn what_is_not_built_is_refused_with_the_fix() {
    let db = graph();
    for (q, feature) in [
        (
            "MATCH path = (a:Person)-[:KNOWS*]->(b:Person) RETURN path",
            "read.named_path",
        ),
        (
            "MATCH path = shortestPath((a:Person)-[:KNOWS*..3]->(b:Person)) RETURN path",
            "read.named_path",
        ),
        (
            "MATCH path = (a:Person)-[:KNOWS*]->(b:Person) RETURN nodes(path)",
            "read.named_path",
        ),
        (
            "MATCH path = (a:Person)-[:KNOWS*..3]->(b:Person) WITH path RETURN 1",
            "read.named_path",
        ),
        (
            "MATCH path = allShortestPaths((a:Person)-[:KNOWS*..3]->(b:Person)) RETURN 1",
            "read.all_shortest",
        ),
        (
            "MATCH path = shortestPath((a:Person)-[:KNOWS*2..4]->(b:Person)) RETURN length(path)",
            "read.shortest_path",
        ),
    ] {
        let e = refusal(&db, q);
        assert!(e.contains(feature), "{q}: {e}");
    }
}

#[test]
fn a_shortest_path_that_would_filter_after_the_search_is_refused() {
    let db = graph();
    for q in [
        "MATCH path = shortestPath((a:Person)-[:KNOWS*..8]->(b:Person)) WHERE length(path) > 1 RETURN length(path)",
        "MATCH path = shortestPath((a:Person)-[:KNOWS*..8]->(b:Person)) WHERE a.id <> b.id RETURN length(path)",
        "MATCH path = shortestPath((a:Person {id: 1})-[r:KNOWS]->(b:Person {id: 2})) RETURN r.w",
    ] {
        let e = refusal(&db, q);
        assert!(e.contains("read.shortest_path"), "{q}: {e}");
    }
}

#[test]
fn a_count_beside_the_length_keeps_every_trail() {
    // two trails to node 3: 1-3 and 1-2-3, so count(*) is 2 and min(length) is 1
    let db = graph();
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person {id: 3}) RETURN min(length(path)) AS n, count(*) AS c";
    assert_eq!(ints(&db, q), vec![vec![1, 2]]);
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.id AS id, min(length(path)) AS n ORDER BY count(*) DESC, id LIMIT 1";
    assert_eq!(ints(&db, q), vec![vec![3, 1]]);
    // node 4 has two trails and node 2 one: the count decides, so a search that dropped
    // the multiplicity would pick node 2
    let q = "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) WHERE b.id <> 3 RETURN b.id AS id, min(length(path)) AS n ORDER BY count(*) DESC, id LIMIT 1";
    assert_eq!(ints(&db, q), vec![vec![4, 2]]);
}

#[test]
fn a_test_the_search_cannot_apply_is_refused_or_listed() {
    let db = graph();
    // shortestPath() does not apply a property of the relationship, a variable of an earlier
    // clause, or a pattern before it chooses: each is refused with the fix
    for q in [
        "MATCH path = shortestPath((a:Person {id: 4})-[:KNOWS {w: 1}]->(b:Person)) RETURN length(path)",
        "UNWIND [2] AS target MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person)) WHERE b.id = target RETURN length(path)",
        "UNWIND [1] AS s MATCH path = shortestPath((a:Person)-[:KNOWS*..8]->(b:Person {id: 4})) WHERE a.id = s RETURN length(path)",
        "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person)) WHERE (b)-[:KNOWS]->(:Person {id: 4}) RETURN length(path)",
    ] {
        let e = refusal(&db, q);
        assert!(e.contains("read.shortest_path"), "{q}: {e}");
    }
    // a filter on one end with a value is pushed into the search, so the end that is the start
    // does not raise
    let q = "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person)) WHERE b.id = 2 RETURN length(path)";
    assert_eq!(ints(&db, q), vec![vec![1]]);
}

#[test]
fn a_table_with_the_name_of_the_search_is_not_mapped() {
    let db = graph();
    db.execute_batch("CREATE TABLE humemdb_reach(id INTEGER PRIMARY KEY, x INTEGER)")
        .unwrap();
    let q = "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 4})) RETURN length(path)";
    assert_eq!(ints(&db, q), vec![vec![2]]);
}

#[test]
fn a_property_map_on_a_variable_length_relationship_is_refused() {
    let db = graph();
    for q in [
        "MATCH (a:Person {id: 1})-[:KNOWS*1..3 {w: 1}]->(b:Person) RETURN b.id",
        "MATCH path = (a:Person {id: 1})-[:KNOWS*1..3 {w: 1}]->(b:Person) RETURN length(path)",
        "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8 {w: 1}]->(b:Person {id: 4})) RETURN length(path)",
    ] {
        let e = refusal(&db, q);
        assert!(e.contains("read.var_length.properties"), "{q}: {e}");
        assert!(e.contains("a fixed number of hops"), "{q}: {e}");
    }
    // the map on each relationship of a fixed number of hops is built
    let q = "MATCH (a:Person {id: 1})-[:KNOWS {w: 1}]->()-[:KNOWS {w: 1}]->(b:Person) RETURN b.id ORDER BY b.id";
    assert_eq!(ints(&db, q), vec![vec![3], vec![4]]);
}

#[test]
fn comparing_a_key_in_a_map_does_not_compare_the_path_list() {
    let db = graph();
    for clause in [
        "WITH {id: a.id, ns: nodes(p)} AS m WHERE m.id = 1",
        "WHERE {id: a.id, ns: nodes(p)}.id = 1",
        "WITH {first: nodes(p)[0]} AS m WHERE m.first.id = 1",
        "WITH {id: a.id, ns: nodes(p)} AS m WITH m AS x WHERE x.id = 1",
        "WITH {ns: nodes(p)} AS m WHERE m.ns[0].id = 1",
        "WITH {inner: {id: a.id, ns: nodes(p)}} AS m WHERE m.inner.id = 1",
        "UNWIND [{id: a.id, ns: nodes(p)}] AS m WITH m WHERE m.id = 1",
        "WITH collect({id: a.id, ns: nodes(p)}) AS ms UNWIND ms AS m WITH m WHERE m.id = 1",
        "WITH {ns: nodes(p)} AS m WHERE any(n IN m.ns WHERE n.id = 1)",
        "WITH coalesce(nodes(p), []) AS ns WHERE any(n IN ns WHERE n.id = 1)",
        "WITH [head(nodes(p)),last(nodes(p))] AS ends WHERE ends[0].id = 1",
        "WITH CASE WHEN a.id > 0 THEN nodes(p) ELSE [] END AS ns WHERE ns[0].id = 1",
        "UNWIND [{id: a.id, ns: nodes(p)}, {id: 0, ns: nodes(p)}] AS m WITH m WHERE m.id = 1",
    ] {
        let q = format!("MATCH p = (a:Person)-[:KNOWS]->(b) {clause} RETURN count(*)");
        assert_eq!(ints(&db, &q), vec![vec![2]]);
    }
    let q = "MATCH p = (a:Person)-[:KNOWS]->(b)
             WITH {id:a.id, ns:nodes(p)} AS m WHERE m.ns = [] RETURN m.id";
    assert!(refusal(&db, q).contains("read.named_path"));
    let q = "MATCH p = (a:Person)-[:KNOWS]->(b)
             WITH {inner: {ns: nodes(p)}} AS m WHERE m.inner.ns[0] = m.inner.ns[1] RETURN 1";
    assert!(refusal(&db, q).contains("read.named_path"));
}

#[test]
fn binary_node_keys_keep_their_identity_between_bindings() {
    let db = graph();
    db.execute_batch(
        "CREATE NODE TABLE Doc(hash BLOB, PRIMARY KEY (hash));
         CREATE REL TABLE HAS(FROM Person TO Doc);
         INSERT INTO Doc VALUES ('FF00'), (77);
         INSERT INTO HAS(src, dst) VALUES (1, 'FF00'), (1, 77);",
    )
    .unwrap();
    let mixed = "MATCH (a:Person)-[]->(m) MATCH (d:Doc) WHERE d IN [a, m] RETURN count(*)";
    assert_eq!(ints(&db, mixed), vec![vec![2]]);
    db.execute_batch(
        r#"INSERT INTO Doc VALUES (x'FF00'), (x''), ('{"blob":"FF00"}');
         INSERT INTO HAS(src, dst) VALUES (1, x'FF00'), (1, x''), (1, '{"blob":"FF00"}');"#,
    )
    .unwrap();
    assert_eq!(ints(&db, mixed), vec![vec![5]]);
    let by_name = "MATCH (d:Doc) RETURN id(d), elementId(d) ORDER BY id(d)";
    let any = "MATCH (:Person)-[]->(d) WHERE 'Doc' IN labels(d) RETURN id(d), elementId(d) ORDER BY id(d)";
    let expected = db.cypher(by_name, &[]).unwrap().to_values();
    assert_eq!(expected.len(), 5);
    assert!(expected.windows(2).all(|pair| pair[0] != pair[1]));
    assert_eq!(db.cypher(any, &[]).unwrap().to_values(), expected);
    let joined = "MATCH (a:Person)-[]->(m) WITH m MATCH (m)<-[:HAS]-(x) RETURN count(*)";
    assert_eq!(ints(&db, joined), vec![vec![5]]);
    db.cypher(
        "MATCH (:Person)-[]->(m) WHERE 'Doc' IN labels(m) DETACH DELETE m",
        &[],
    )
    .unwrap();
    assert_eq!(ints(&db, "MATCH (d:Doc) RETURN count(*)"), vec![vec![0]]);
    assert_eq!(ints(&db, "MATCH (p:Person) RETURN count(*)"), vec![vec![4]]);
}

#[test]
fn binary_node_keys_in_composite_keys_and_edge_ids() {
    // an edge table with a key of its own, which only a mapping given at open makes a
    // relationship
    let db = open_mapped(
        (
            "Doc",
            "doc",
            &["bucket", "hash"],
            &[
                ("bucket", ValueType::String),
                ("hash", ValueType::Bytes),
                ("name", ValueType::String),
            ],
        ),
        (
            "LINK",
            "link",
            &["id"],
            [&["bucket", "src"], &["bucket", "dst"]],
            [&["bucket", "hash"], &["bucket", "hash"]],
            true,
        ),
        "CREATE TABLE doc(bucket TEXT, hash BLOB, name TEXT, PRIMARY KEY(bucket, hash));
         CREATE TABLE link(id BLOB PRIMARY KEY, bucket TEXT, src BLOB, dst BLOB,
            FOREIGN KEY(bucket, src) REFERENCES doc(bucket, hash),
            FOREIGN KEY(bucket, dst) REFERENCES doc(bucket, hash));
         INSERT INTO doc VALUES ('a', x'00', 'x'), ('a', '00', 'y');
         INSERT INTO link VALUES (x'FF', 'a', x'00', '00'), ('FF', 'a', '00', x'00');",
    );
    for query in [
        "MATCH (n:Doc) RETURN count(DISTINCT id(n))",
        "MATCH ()-[e:LINK]->() RETURN count(DISTINCT elementId(e))",
        "MATCH (n:Doc) WITH n MATCH (n)-[:LINK]->() RETURN count(*)",
    ] {
        assert_eq!(ints(&db, query), vec![vec![2]], "{query}");
    }
    let path = "MATCH (a:Doc {name:'x'}), (b:Doc {name:'y'})
                MATCH p = shortestPath((a)-[:LINK*]->(b)) RETURN length(p)";
    assert_eq!(ints(&db, path), vec![vec![1]]);
    db.cypher("MATCH (n:Doc) DETACH DELETE n", &[]).unwrap();
    assert_eq!(ints(&db, "MATCH (n:Doc) RETURN count(*)"), vec![vec![0]]);
}

#[test]
fn binary_node_keys_do_not_change_computed_json_text() {
    let m = Mapping {
        nodes: vec![NodeSource {
            labels: vec!["Doc".into()],
            table: "docs".into(),
            key: vec!["k1".into(), "k2".into()],
            properties: vec![],
        }],
        ..Mapping::default()
    };
    for setup in [
        "CREATE TABLE items(a INTEGER, b INTEGER);
         INSERT INTO items VALUES (1, 0), (2, 0);
         CREATE VIEW docs AS SELECT json_object('k', a) AS k1, b AS k2 FROM items;",
        "CREATE TABLE docs(a INTEGER, k2 INTEGER, k1 TEXT AS (json_object('k', a)) VIRTUAL);
         INSERT INTO docs(a,k2) VALUES (1, 0), (2, 0);",
    ] {
        let db = Database::open_in_memory_with(humemdb::Options::with_mapping(m.clone())).unwrap();
        db.execute_batch(setup).unwrap();
        let q = "MATCH (n:Doc) WITH n RETURN count(DISTINCT id(n))";
        assert_eq!(ints(&db, q), vec![vec![2]], "{setup}");
    }
}

#[test]
fn guarded_path_lists_keep_join_pruning_inside_exists() {
    let db = graph();
    // Without pruning, the longest arm joins 32 edges and 33 nodes.
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS*1..32]->(b:Person)
             WHERE EXISTS { (b)-[:KNOWS]->(:Person) } RETURN relationships(p)";
    let rows = db.cypher(q, &[]).unwrap().to_values();
    let short = q.replace("1..32", "1..3");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows, db.cypher(&short, &[]).unwrap().to_values());
}
