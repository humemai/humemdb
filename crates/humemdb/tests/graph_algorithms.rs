//! `CALL page_rank('T') YIELD node, rank` and `CALL weakly_connected_components('T') YIELD node,
//! group_id` (#1369). The expected values of the large case are networkx's
//! (`graph_reference/make.py`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use humemdb::{Database, Limits, Options, Progress, Value};

const EDGES: &str = include_str!("graph_reference/edges.csv");
const EXPECTED: &str = include_str!("graph_reference/expected.csv");

const SCHEMA: &str = "CREATE NODE TABLE person(id INT64, PRIMARY KEY (id));
    CREATE NODE TABLE post(id INT64, PRIMARY KEY (id));
    CREATE NODE TABLE tag(id INT64, PRIMARY KEY (id));
    CREATE REL TABLE link(FROM person TO person, FROM person TO post, FROM post TO person);
    CREATE REL TABLE tagged(FROM post TO tag);";

const RANK: &str = "CALL page_rank('link') YIELD node, rank \
     RETURN labels(node)[0] AS label, node.id AS id, rank";
const GROUPS: &str = "CALL weakly_connected_components('link') YIELD node, group_id \
     RETURN labels(node)[0] AS label, node.id AS id, group_id";

fn values(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.cypher(q, &[])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
}

fn fixture(db: &Database) {
    db.execute_batch(SCHEMA).unwrap();
    let mut data = String::new();
    for (table, count) in [("person", 60), ("post", 30), ("tag", 2)] {
        for i in 0..count {
            data.push_str(&format!("INSERT INTO {table} VALUES ({i});"));
        }
    }
    for line in EDGES.lines() {
        let [a, i, b, j] = line.split(',').collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        data.push_str(&format!(
            "INSERT INTO link_{a}_{b}(src, dst) VALUES ({i}, {j});"
        ));
    }
    db.execute_batch(&data).unwrap();
}

#[test]
fn both_give_what_networkx_gives_over_several_pairs_of_labels() {
    let db = Database::open_in_memory().unwrap();
    fixture(&db);
    let (ranks, groups) = (values(&db, RANK), values(&db, GROUPS));
    // `tag` is at no end of `link`: its nodes are not in the graph
    assert_eq!((ranks.len(), groups.len()), (90, 90));
    let text = |v: &Value| match v {
        Value::Text(t) => t.to_string(),
        other => panic!("{other:?}"),
    };
    for line in EXPECTED.lines() {
        let [label, id, rank, group] = line.split(',').collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        let id = Value::Integer(id.parse().unwrap());
        let of = |rows: &[Vec<Value>]| {
            rows.iter()
                .find(|r| text(&r[0]) == label && r[1] == id)
                .unwrap_or_else(|| panic!("no row for {line}"))[2]
                .clone()
        };
        let Value::Real(found) = of(&ranks) else {
            panic!("{line}");
        };
        let want: f64 = rank.parse().unwrap();
        assert!((found - want).abs() < 1e-8, "{line}: {found}");
        assert_eq!(
            of(&groups),
            Value::Integer(group.parse().unwrap()),
            "{line}"
        );
    }
    let sum: f64 = ranks
        .iter()
        .map(|r| match r[2] {
            Value::Real(x) => x,
            _ => panic!("{r:?}"),
        })
        .sum();
    assert!((sum - 1.0).abs() < 1e-9, "{sum}");
    // the same rows, bit for bit, in the same order
    assert_eq!(values(&db, RANK), ranks);
    assert_eq!(values(&db, GROUPS), groups);
}

#[test]
fn the_rows_compose_with_the_statement_and_can_be_stored() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE person(id INT64, score DOUBLE, PRIMARY KEY (id));
         CREATE REL TABLE knows(FROM person TO person);
         INSERT INTO person(id) VALUES (1), (2), (3), (4);
         INSERT INTO knows(src, dst) VALUES (1, 2), (3, 2);",
    )
    .unwrap();
    let int = Value::Integer;
    let q = "CALL page_rank('knows') YIELD node, rank \
             RETURN node.id ORDER BY rank DESC, node.id LIMIT 2";
    assert_eq!(values(&db, q), [[int(2)], [int(1)]]);
    let q = "CALL weakly_connected_components('knows') YIELD group_id AS g, node AS n \
             WHERE g = 0 MATCH (n)-[:knows]->(m) RETURN n.id, m.id ORDER BY n.id";
    assert_eq!(values(&db, q), [[int(1), int(2)], [int(3), int(2)]]);
    let q = "CALL weakly_connected_components('knows') YIELD group_id \
             RETURN group_id, count(*) ORDER BY group_id";
    assert_eq!(values(&db, q), [[int(0), int(3)], [int(1), int(1)]]);
    // after a MATCH, each of its rows with each node
    let q = "MATCH (a:person) CALL page_rank('knows') YIELD node \
             RETURN count(*)";
    assert_eq!(values(&db, q), [[int(16)]]);
    db.cypher(
        "CALL page_rank('knows') YIELD node, rank SET node.score = rank",
        &[],
    )
    .unwrap();
    db.execute_batch("ALTER TABLE person ADD component INTEGER")
        .unwrap();
    db.cypher(
        "CALL weakly_connected_components('knows') YIELD node, group_id SET node.component = group_id",
        &[],
    )
    .unwrap();
    let q = "MATCH (p:person) RETURN p.component ORDER BY p.id";
    assert_eq!(values(&db, q), [[int(0)], [int(0)], [int(0)], [int(1)]]);
    let q = "MATCH (p:person) WHERE p.score > 0.3 RETURN p.id";
    assert_eq!(values(&db, q), [[int(2)]]);
    // a relationship whose end does not exist is not in the graph
    db.execute_batch(
        "PRAGMA foreign_keys = OFF;
         INSERT INTO knows(src, dst) VALUES (4, 99), (99, 1);
         PRAGMA foreign_keys = ON",
    )
    .unwrap();
    let q = "CALL weakly_connected_components('knows') YIELD node, group_id \
             WHERE node.id = 4 RETURN group_id";
    assert_eq!(values(&db, q), [[int(1)]]);
}

#[test]
fn it_reads_the_open_transaction_and_a_restricted_database_and_an_empty_one() {
    let mut options = Options::default();
    options.restricted = true;
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute_batch(
        "CREATE NODE TABLE city(country STRING, name STRING, PRIMARY KEY (country, name));
         CREATE REL TABLE road(FROM city TO city);",
    )
    .unwrap();
    let q = "CALL page_rank('road') YIELD node, rank RETURN node.name, rank ORDER BY node.name";
    assert!(values(&db, q).is_empty());
    db.transaction(|t| {
        t.execute("INSERT INTO city VALUES ('nl', 'a'), ('be', 'b')", &[])?;
        t.execute(
            "INSERT INTO road(src_country, src_name, dst_country, dst_name) \
             VALUES ('nl', 'a', 'be', 'b')",
            &[],
        )?;
        let rows = t.cypher(q, &[])?.to_values();
        assert_eq!(rows.len(), 2);
        assert!(
            matches!((&rows[0][1], &rows[1][1]), (Value::Real(a), Value::Real(b)) if b > a),
            "{rows:?}"
        );
        Ok::<_, humemdb::Error>(())
    })
    .unwrap();
}

#[test]
fn a_null_in_a_key_or_a_reference_and_the_order_of_the_groups() {
    let db = Database::open_in_memory().unwrap();
    // `zz` is declared first: the groups are numbered by label all the same
    db.execute_batch(
        "CREATE TABLE zz(a TEXT, b TEXT, PRIMARY KEY (a, b));
         CREATE TABLE aa(id INTEGER PRIMARY KEY);
         CREATE TABLE r(
             za TEXT, zb TEXT, aa INTEGER REFERENCES aa(id),
             FOREIGN KEY (za, zb) REFERENCES zz(a, b), PRIMARY KEY (za, zb, aa));
         INSERT INTO zz VALUES ('x', 'y');
         INSERT INTO aa VALUES (1);",
    )
    .unwrap();
    db.execute_batch(
        "CREATE REL TABLE z(FROM zz TO aa);
         CREATE REL TABLE w(FROM zz TO zz);",
    )
    .unwrap();
    let q = "CALL weakly_connected_components('w|z') YIELD node, group_id \
             RETURN labels(node)[0], group_id ORDER BY group_id";
    let text = |t: &str| Value::Text(t.into());
    assert_eq!(
        values(&db, q),
        [
            [text("aa"), Value::Integer(0)],
            [text("zz"), Value::Integer(1)]
        ]
    );
    // a reference with a NULL in one column refers to nothing, until a node has that key, which
    // fails the call
    db.execute_batch("INSERT INTO r VALUES ('x', NULL, 1)")
        .unwrap();
    assert_eq!(values(&db, q).len(), 2);
    db.execute_batch("INSERT INTO zz VALUES ('x', NULL)")
        .unwrap();
    let e = db.cypher(q, &[]).unwrap_err();
    assert!(
        e.to_string().contains("table zz has NULL in its key"),
        "{e}"
    );
}

#[test]
fn a_time_limit_and_the_callers_check_stop_it() {
    // large enough that the rounds take far longer than the limit
    let data = "CREATE NODE TABLE n(id INT64, PRIMARY KEY (id));
        CREATE REL TABLE e(FROM n TO n);
        INSERT INTO n WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM c WHERE i < 30000) SELECT i FROM c;
        INSERT INTO e(src, dst) SELECT id, id % 30000 + 1 FROM n;
        INSERT INTO e(src, dst) SELECT id, id * 7 % 30000 + 1 FROM n;";
    let q = "CALL page_rank('e') YIELD node, rank RETURN max(rank)";
    let stop = Arc::new(AtomicBool::new(false));
    let seen = stop.clone();
    let mut options = Options::default();
    options.progress = Some(Progress {
        every: 1_000,
        check: Arc::new(move || seen.load(Ordering::Relaxed)),
    });
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute_batch(data).unwrap();
    assert_eq!(values(&db, q).len(), 1);
    let mut limits = Limits::default();
    limits.time = Some(Duration::from_millis(1));
    let e = limits.run(|| db.cypher(q, &[])).unwrap_err();
    assert_eq!(e.code(), "timeout", "{e}");
    stop.store(true, Ordering::Relaxed);
    let e = db.cypher(q, &[]).unwrap_err();
    assert_eq!(e.code(), "interrupted", "{e}");
}

#[test]
fn what_is_refused_says_what_to_write() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    for (q, want) in [
        (
            "CALL page_rank('link', 0.9) YIELD node RETURN node",
            "no options",
        ),
        (
            "CALL page_rank() YIELD node RETURN node",
            "the relationship types alone",
        ),
        (
            "CALL page_rank($t) YIELD node RETURN node",
            "string literal",
        ),
        (
            "CALL page_rank('link>') YIELD node RETURN node",
            "directions are not taken",
        ),
        (
            "CALL page_rank('link|') YIELD node RETURN node",
            "string literal",
        ),
        (
            "CALL weakly_connected_components('likes') YIELD node RETURN node",
            "no relationship type likes: name one of link, tagged",
        ),
        (
            "CALL page_rank('link') YIELD node, score RETURN node",
            "Unknown procedure output",
        ),
        (
            "CALL weakly_connected_components('link') YIELD rank RETURN rank",
            "Unknown procedure output",
        ),
        (
            "MATCH (node:person) CALL page_rank('link') YIELD node RETURN node",
            "already declared",
        ),
        (
            "CALL gds.pageRank.stream('link') YIELD nodeId RETURN nodeId",
            "page_rank('KNOWS')",
        ),
    ] {
        let e = db.cypher(q, &[]).expect_err(q);
        let text = format!("{e} {}", e.fix().unwrap_or_default());
        assert!(text.contains(want), "{q}: {text}");
    }
}

#[test]
fn a_key_with_a_vector_index_is_refused() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE d(e BLOB PRIMARY KEY);
         CREATE TABLE near(a BLOB REFERENCES d(e), b BLOB REFERENCES d(e), PRIMARY KEY (a, b));",
    )
    .unwrap();
    db.execute_batch("CREATE REL TABLE near_to(FROM d TO d)")
        .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX i IF NOT EXISTS FOR (n:d) ON n.e \
         OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    let e = db
        .cypher("CALL page_rank('near_to') YIELD node RETURN node", &[])
        .unwrap_err();
    assert!(
        e.fix().unwrap_or_default().contains("vector index"),
        "{e} {:?}",
        e.fix()
    );
}

#[test]
fn several_node_tables_are_computed_once() {
    let db = Database::open_in_memory().unwrap();
    fixture(&db);
    for q in [
        "CALL page_rank('link') YIELD node, rank RETURN node.id, rank",
        "MATCH (t:tag) CALL page_rank('link') YIELD rank RETURN t.id, rank",
        // the union of another pattern, before the call and after it
        "MATCH (n:person|post) CALL page_rank('link') YIELD rank RETURN n.id, rank LIMIT 5",
        "MATCH (n:person|post) CALL page_rank('tagged') YIELD rank RETURN n.id, rank LIMIT 5",
        "CALL page_rank('tagged') YIELD rank MATCH (n:person|post) RETURN n.id, rank LIMIT 5",
    ] {
        // a union of the node tables that SQLite flattens into the statement would show the
        // table function once for each of them
        let sql = db
            .explain(q, &[])
            .unwrap()
            .steps
            .pop()
            .unwrap()
            .sql
            .unwrap();
        let plan = db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[]).unwrap();
        let scans = format!("{:?}", plan.to_values())
            .matches("VIRTUAL TABLE")
            .count();
        assert_eq!(scans, 1, "{q}: {sql}");
        assert!(!db.cypher(q, &[]).unwrap().is_empty(), "{q}");
    }
}

#[test]
fn a_call_on_its_own_and_one_that_yields_no_node() {
    let db = Database::open_in_memory().unwrap();
    fixture(&db);
    for (call, value) in [
        ("page_rank", "rank"),
        ("weakly_connected_components", "group_id"),
    ] {
        let full = values(
            &db,
            &format!("CALL {call}('link') YIELD node, {value} RETURN node, {value}"),
        );
        assert_eq!(values(&db, &format!("CALL {call}('link')")), full);
        assert_eq!(values(&db, &format!("CALL {call}('link') YIELD *")), full);
    }
    // a MATCH without a variable before it: the node of the call is not one more of its kind
    let q = "MATCH (:person) MATCH (:post) CALL page_rank('link') YIELD rank RETURN rank LIMIT 1";
    assert_eq!(values(&db, q).len(), 1);
}

#[test]
fn the_relationships_that_plain_sql_tables_give_are_followed() {
    let db = Database::open_in_memory().unwrap();
    // `boss_id` is a foreign key of one column, `friendship` a join table with an `id` and a
    // unique pair, and `team_id` one type from two node tables
    db.execute_batch(
        "CREATE TABLE team(id INTEGER PRIMARY KEY);
         CREATE TABLE person(
             id INTEGER PRIMARY KEY, boss_id INTEGER REFERENCES person(id),
             team_id INTEGER REFERENCES team(id));
         CREATE TABLE robot(id INTEGER PRIMARY KEY, team_id INTEGER REFERENCES team(id));
         CREATE TABLE friendship(
             id INTEGER PRIMARY KEY,
             a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id),
             UNIQUE (a, b));
         INSERT INTO team VALUES (1), (2);
         INSERT INTO person VALUES (1, NULL, 1), (2, 1, NULL), (3, NULL, 2), (4, NULL, NULL);
         INSERT INTO robot VALUES (7, 2), (8, NULL);
         INSERT INTO friendship(a, b) VALUES (3, 4);",
    )
    .unwrap();
    for (types, want) in [
        ("boss_id", vec![vec![1, 2], vec![3], vec![4]]),
        ("friendship", vec![vec![1], vec![2], vec![3, 4]]),
        ("boss_id|friendship", vec![vec![1, 2], vec![3, 4]]),
        // person 1 and team 1; person 3, robot 7, and team 2; the ids of the tables overlap
        (
            "team_id",
            vec![vec![1, 1], vec![2], vec![2, 3, 7], vec![4], vec![8]],
        ),
    ] {
        let q = format!(
            "CALL weakly_connected_components('{types}') YIELD node, group_id \
             RETURN group_id, node.id"
        );
        let mut groups = std::collections::BTreeMap::<i64, Vec<i64>>::new();
        for r in values(&db, &q) {
            let [Value::Integer(group), Value::Integer(id)] = r[..] else {
                panic!("{r:?}");
            };
            groups.entry(group).or_default().push(id);
        }
        let mut found: Vec<Vec<i64>> = groups.into_values().collect();
        let mut want = want;
        for g in found.iter_mut().chain(want.iter_mut()) {
            g.sort_unstable();
        }
        found.sort();
        want.sort();
        assert_eq!(found, want, "{types}");
        // the score flows along the same relationships: the end of one gets more than its start
        let q = format!("CALL page_rank('{types}') YIELD rank RETURN max(rank), min(rank)");
        let rows = values(&db, &q);
        assert!(
            matches!(rows[0][..], [Value::Real(a), Value::Real(b)] if a > b),
            "{types}: {rows:?}"
        );
    }
}

#[test]
fn a_call_leaves_the_search_from_the_rows_before_a_pattern() {
    let db = Database::open_in_memory().unwrap();
    fixture(&db);
    // one row before `OPTIONAL MATCH`: each of the three tables of `link` is searched from it, and
    // a call elsewhere in the statement must not turn that off
    let q = "MATCH (a:person) WITH a LIMIT 1 \
             OPTIONAL MATCH (a)-[:link]->(b) \
             CALL page_rank('tagged') YIELD rank RETURN b.id, rank";
    let sql = db
        .explain(q, &[])
        .unwrap()
        .steps
        .pop()
        .unwrap()
        .sql
        .unwrap();
    assert!(sql.contains("humemdb_rows"), "{sql}");
    assert!(!db.cypher(q, &[]).unwrap().is_empty());
}
