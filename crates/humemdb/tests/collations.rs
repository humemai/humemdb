//! Columns declared `COLLATE NOCASE` or `RTRIM` (#235): Cypher compares their strings exactly,
//! as Neo4j does, a relationship still joins as the foreign key does, and an index of such a
//! column still serves an equality. The literal answers are Neo4j 2026.10.2's.

use std::collections::BTreeMap;

use humemdb::{Database, Options, Value};
use humemdb_cypher::mapping::{Catalog, Column, Mapping, NodeSource, Property, Table, ValueType};
use humemdb_cypher::{Dialect, Step};

const DATA: &str = "
INSERT INTO P VALUES (1, 'alice', 'alice', 'alice'), (2, 'Alice', 'alice ', 'Alice'),
  (3, 'ALICE', 'Alice', 'ALICE'), (4, 'bob', 'bob  ', 'bob'), (5, 'Bob', 'bob', 'Bob'),
  (6, 'Carl', 'carl', 'Carl'), (7, NULL, NULL, NULL);
CREATE TABLE knows(src INTEGER REFERENCES P(id), dst INTEGER REFERENCES P(id), PRIMARY KEY (src, dst));
INSERT INTO knows VALUES (1, 2);
";

/// `P` with `nc` and `rt` under their collations, or, as the reference, all columns exact.
fn people(collated: bool) -> Database {
    let (nc, rt) = if collated {
        ("COLLATE NOCASE", "COLLATE RTRIM")
    } else {
        ("", "")
    };
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE P(id INTEGER PRIMARY KEY, nc TEXT {nc}, rt TEXT {rt}, plain TEXT); {DATA}"
    ))
    .unwrap();
    db
}

fn answer(db: &Database, query: &str, column: &str) -> Vec<Vec<Value>> {
    let value = Value::from("alice");
    let list = Value::List(vec![value.clone(), Value::from("bob")]);
    let params: Vec<(&str, Value)> = [("v", value), ("l", list)]
        .into_iter()
        .filter(|(name, _)| query.contains(&format!("${name}")))
        .collect();
    let query = query.replace("{c}", column);
    db.cypher(&query, &params)
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|r| r.iter().map(|&i| Value::from(i)).collect())
        .collect()
}

#[test]
fn the_answers_of_neo4j_over_collated_columns() {
    let db = people(true);
    let check = |query: &str, column: &str, want: &[&[i64]]| {
        assert_eq!(answer(&db, query, column), ints(want), "{column}: {query}");
    };
    check(
        "MATCH (p:P) WHERE p.{c} = $v RETURN p.id ORDER BY p.id",
        "nc",
        &[&[1]],
    );
    check(
        "MATCH (p:P) WHERE p.{c} IN $l RETURN p.id ORDER BY p.id",
        "nc",
        &[&[1], &[4]],
    );
    check(
        "MATCH (p:P) RETURN p.id ORDER BY p.{c}, p.id",
        "nc",
        &[&[3], &[2], &[5], &[6], &[1], &[4], &[7]],
    );
    check("MATCH (p:P) RETURN count(DISTINCT p.{c})", "nc", &[&[6]]);
    check(
        "MATCH (a:P), (b:P) WHERE b.{c} = a.plain RETURN a.id, b.id ORDER BY a.id, b.id",
        "nc",
        &[&[1, 1], &[2, 2], &[3, 3], &[4, 4], &[5, 5], &[6, 6]],
    );
    check(
        "MATCH (p:P) WHERE p.{c} = $v RETURN p.id ORDER BY p.id",
        "rt",
        &[&[1]],
    );
    check("MATCH (p:P) RETURN count(DISTINCT p.{c})", "rt", &[&[6]]);
    assert_eq!(
        answer(&db, "MATCH (p:P) RETURN min(p.{c}), max(p.{c})", "nc"),
        vec![vec![Value::from("ALICE"), Value::from("bob")]]
    );
}

/// Every statement over a collated column gives what it gives over the same values in a column
/// without a collation, which the conformance cases hold to Neo4j; with and without an index.
#[test]
fn a_collated_column_answers_as_an_exact_one() {
    const WHERE: [&str; 18] = [
        "p.{c} = 'alice'",
        "p.{c} = $v",
        "$v = p.{c}",
        "p.{c} <> $v",
        "NOT p.{c} = $v",
        "p.{c} < 'b'",
        "p.{c} >= 'Bob'",
        "p.{c} IN ['alice', 'bob']",
        "NOT p.{c} IN ['alice', null]",
        "p.{c} IN $l",
        "NOT p.{c} IN $l",
        "'alice' IN [p.{c}]",
        "p.{c} STARTS WITH 'al'",
        "p.{c} ENDS WITH 'ce'",
        "p.{c} CONTAINS 'lic'",
        "coalesce(p.{c}, 'x') = $v",
        "EXISTS { (p)-[:knows]->(:P {{c}: $v}) }",
        "(p)-[:knows]->(:P {{c}: 'Alice'})",
    ];
    const WHOLE: [&str; 22] = [
        "MATCH (p:P {{c}: $v}) RETURN p.id ORDER BY p.id",
        "MATCH (p:P) RETURN p.id, p.{c} = $v ORDER BY p.id",
        "MATCH (p:P) RETURN p.id, p.{c} IN $l ORDER BY p.id",
        "MATCH (p:P) RETURN p.id, CASE p.{c} WHEN 'alice' THEN 1 ELSE 0 END ORDER BY p.id",
        "MATCH (p:P) RETURN p.id ORDER BY p.{c}, p.id",
        "MATCH (p:P) RETURN p.id ORDER BY p.{c} DESC, p.id",
        "MATCH (p:P) WITH p.{c} AS v, p.id AS id RETURN id ORDER BY v, id",
        "MATCH (p:P) RETURN DISTINCT p.{c} AS v ORDER BY v",
        "MATCH (p:P) RETURN count(DISTINCT p.{c})",
        "MATCH (p:P) RETURN p.{c} AS v, count(*) AS n ORDER BY v, n",
        "MATCH (p:P) WITH DISTINCT p.{c} AS v RETURN count(*)",
        "MATCH (p:P) WITH p.{c} AS v, count(*) AS n RETURN count(*), max(n)",
        "MATCH (p:P) WITH collect(p.{c}) AS l UNWIND l AS v RETURN DISTINCT v ORDER BY v",
        "MATCH (p:P) RETURN min(p.{c}), max(p.{c})",
        "MATCH (p:P) WITH p.{c} AS v WHERE v = $v RETURN count(*)",
        "MATCH (a:P), (b:P) WHERE a.{c} = b.{c} AND a.id < b.id RETURN a.id, b.id ORDER BY a.id, b.id",
        "MATCH (a:P), (b:P) WHERE a.{c} < b.{c} RETURN count(*)",
        "MATCH (a:P), (b:P) WHERE a.plain = b.{c} RETURN a.id, b.id ORDER BY a.id, b.id",
        "MATCH (a:P), (b:P) WHERE b.{c} = a.plain RETURN a.id, b.id ORDER BY a.id, b.id",
        "MATCH (a:P {id: 1}) MATCH (b:P {{c}: a.{c}}) RETURN b.id ORDER BY b.id",
        "MATCH (p:P)-[:knows*1..2]->(q:P {{c}: 'Alice'}) RETURN p.id, q.id",
        "MATCH (p:P) RETURN p.id, p.{c} + '' = $v ORDER BY p.id",
    ];
    let queries: Vec<String> = WHERE
        .iter()
        .map(|w| format!("MATCH (p:P) WHERE {w} RETURN p.id ORDER BY p.id"))
        .chain(WHOLE.iter().map(|q| (*q).to_owned()))
        .collect();
    let (collated, exact) = (people(true), people(false));
    for indexed in [false, true] {
        if indexed {
            for db in [&collated, &exact] {
                db.execute_batch("CREATE INDEX P_nc ON P(nc); CREATE INDEX P_rt ON P(rt);")
                    .unwrap();
            }
        }
        for column in ["nc", "rt"] {
            for q in &queries {
                assert_eq!(
                    answer(&collated, q, column),
                    answer(&exact, q, column),
                    "indexed {indexed}, {column}: {q}"
                );
            }
        }
    }
}

#[test]
fn a_relationship_joins_by_the_collation_of_the_referenced_key() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE tag(name TEXT PRIMARY KEY COLLATE NOCASE);
         CREATE TABLE note(id INTEGER PRIMARY KEY, tag_name TEXT REFERENCES tag(name));
         INSERT INTO tag VALUES ('Work');
         INSERT INTO note VALUES (1, 'work'), (2, 'WORK');
         CREATE TABLE city(name TEXT PRIMARY KEY);
         CREATE TABLE trip(id INTEGER PRIMARY KEY, city_name TEXT COLLATE NOCASE REFERENCES city(name));
         INSERT INTO city VALUES ('Ede'), ('EDE');
         INSERT INTO trip VALUES (1, 'Ede'), (2, 'EDE');",
    )
    .unwrap();
    let rows = |q: &str| {
        db.cypher(q, &[])
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .rows
    };
    let pairs = |p: &[(i64, &str)]| -> Vec<Vec<Value>> {
        p.iter()
            .map(|&(i, s)| vec![Value::from(i), Value::from(s)])
            .collect()
    };
    // the key as its own table spells it, though the join to it could be left out
    assert_eq!(
        rows("MATCH (n:note)-[:tag_name]->(t:tag) RETURN n.id, t.name ORDER BY n.id"),
        pairs(&[(1, "Work"), (2, "Work")])
    );
    assert_eq!(
        rows("MATCH (:note)-[:tag_name]->(t:tag) RETURN count(DISTINCT t), count(DISTINCT t.name)"),
        ints(&[&[1, 1]])
    );
    assert_eq!(
        rows("MATCH (n:note)-[:tag_name]->(t:tag {name: 'work'}) RETURN n.id"),
        ints(&[])
    );
    assert_eq!(
        rows("MATCH (t:tag {name: 'Work'})<-[:tag_name]-(n:note) RETURN n.id ORDER BY n.id"),
        ints(&[&[1], &[2]])
    );
    // an exact key: the reference's own collation joins nothing more
    assert_eq!(
        rows("MATCH (n:trip)-[:city_name]->(c:city) RETURN n.id, c.name ORDER BY n.id, c.name"),
        pairs(&[(1, "Ede"), (2, "EDE")])
    );
    assert_eq!(
        rows("MATCH (c:city {name: 'Ede'})<-[:city_name]-(n:trip) RETURN n.id"),
        ints(&[&[1]])
    );
}

#[test]
fn a_column_of_a_view_is_compared_exactly() {
    let node = NodeSource {
        labels: vec!["V".into()],
        table: "v".into(),
        key: vec!["id".into()],
        properties: [("id", ValueType::Integer), ("nc", ValueType::String)]
            .into_iter()
            .map(|(name, value_type)| Property {
                name: name.into(),
                column: name.into(),
                value_type,
            })
            .collect(),
    };
    let mapping = Mapping {
        nodes: vec![node],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE P(id INTEGER PRIMARY KEY, nc TEXT COLLATE NOCASE, rt TEXT, plain TEXT); {DATA}
         CREATE VIEW v AS SELECT id, nc FROM P;"
    ))
    .unwrap();
    assert_eq!(
        answer(&db, "MATCH (p:V) WHERE p.{c} = $v RETURN p.id", "nc"),
        ints(&[&[1]])
    );
    assert_eq!(
        answer(&db, "MATCH (p:V) RETURN count(DISTINCT p.{c})", "nc"),
        ints(&[&[6]])
    );
}

#[test]
fn a_uniqueness_constraint_on_a_collated_column_compares_exactly() {
    let db = people(true);
    // 'alice', 'Alice', and 'ALICE' are three values, as in Neo4j
    db.cypher(
        "CREATE CONSTRAINT p_nc FOR (p:P) REQUIRE p.nc IS UNIQUE",
        &[],
    )
    .unwrap();
    assert!(
        db.execute("INSERT INTO P(id, nc) VALUES (8, 'Alice')", &[])
            .is_err()
    );
    db.execute("INSERT INTO P(id, nc) VALUES (9, 'aLice')", &[])
        .unwrap();
}

/// The plan SQLite makes for a statement, over `P` with an index on each text column.
fn plan(query: &str) -> (String, String) {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    humemdb_conformance::register_functions(&db).unwrap();
    db.execute_batch(
        "CREATE TABLE P(id INTEGER PRIMARY KEY, nc TEXT COLLATE NOCASE, rt TEXT COLLATE RTRIM, plain TEXT, other TEXT);
         CREATE INDEX P_nc ON P(nc); CREATE INDEX P_rt ON P(rt); CREATE INDEX P_plain ON P(plain);",
    )
    .unwrap();
    let column = |name: &str, declared: &str| Column {
        name: name.into(),
        declared_type: declared.into(),
    };
    let catalog = Catalog {
        tables: vec![Table {
            name: "P".into(),
            columns: vec![
                column("id", "INTEGER"),
                column("nc", "TEXT"),
                column("rt", "TEXT"),
                column("plain", "TEXT"),
                column("other", "TEXT"),
            ],
            primary_key: vec!["id".into()],
            ..Table::default()
        }],
    };
    let mut mapping = Mapping::infer(&catalog).unwrap().mapping;
    let mut collations = BTreeMap::new();
    for (table, name) in mapping.compared_columns() {
        let found = db
            .column_metadata(None, table.as_str(), name.as_str())
            .unwrap()
            .1
            .map(|c| c.to_string_lossy().into_owned());
        mapping.collate(&table, &name, found.as_deref());
        collations.insert(name, found);
    }
    assert_eq!(collations["nc"].as_deref(), Some("NOCASE"));
    let program = humemdb_cypher::compile(
        query,
        &mapping,
        Dialect::Sqlite,
        &humemdb_cypher::Options::default(),
    )
    .unwrap();
    let Some(Step::Query { sql, .. }) = program.steps.last() else {
        panic!("{query}: no query")
    };
    let mut statement = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let parameters = statement.parameter_count();
    let rows: Vec<String> = statement
        .query_map(
            rusqlite::params_from_iter(std::iter::repeat_n("[]", parameters)),
            |r| r.get(3),
        )
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    (sql.clone(), rows.join("; "))
}

#[test]
fn an_index_still_serves_an_equality() {
    for column in ["nc", "rt", "plain"] {
        for filter in ["= $v", "IN $l", "IN ['a', 'b']"] {
            let (sql, plan) = plan(&format!(
                "MATCH (p:P) WHERE p.{column} {filter} RETURN p.id"
            ));
            assert!(
                plan.contains(&format!("({column}=?)")),
                "{column} {filter}: {plan}\n{sql}"
            );
        }
        let (sql, plan) = plan(&format!("MATCH (p:P {{{column}: $v}}) RETURN p.other"));
        assert!(
            plan.contains(&format!("({column}=?)")),
            "{column}: {plan}\n{sql}"
        );
    }
    // an exact column keeps its SQL
    let (sql, _) = plan("MATCH (p:P) WHERE p.plain = $v RETURN p.plain ORDER BY p.plain");
    assert!(!sql.contains("COLLATE"), "{sql}");
}
