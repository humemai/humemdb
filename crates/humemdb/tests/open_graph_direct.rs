//! A `CREATE` of a node with an open label takes the program's steps, not the direct insert
//! (#752 with #575): the node needs its `kind` and `props` columns.
#![cfg(feature = "failpoints")]

use std::sync::Mutex;

use humemdb::{Database, Options, Value, failpoints};

/// The switch and the count of direct runs are for the whole process: one test at a time.
static ONE: Mutex<()> = Mutex::new(());

#[test]
fn a_create_of_an_open_label_takes_the_steps_not_the_direct_insert() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    failpoints::set_direct(true);
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.cypher(
        "CREATE NODE TABLE Plain(id INT64, a INT64, PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    // the control: a declared label does run direct, so the counter means something
    let control = failpoints::direct_runs();
    db.cypher("CREATE (:Plain {id: 1, a: 2})", &[]).unwrap();
    assert!(
        failpoints::direct_runs() > control,
        "the control did not run direct"
    );
    let before = failpoints::direct_runs();
    db.cypher("CREATE (:City {name: 'Seoul'})", &[]).unwrap();
    db.cypher(
        "CREATE (:City {name: $n})",
        &[("n", Value::Text("Oslo".into()))],
    )
    .unwrap();
    assert_eq!(
        failpoints::direct_runs(),
        before,
        "an open label ran direct"
    );
    let r = db
        .cypher("MATCH (c:City) RETURN count(c)", &[])
        .unwrap()
        .to_values();
    assert_eq!(r[0][0], Value::Integer(2));
    failpoints::set_direct(false);
}

/// A `MERGE` or a `MATCH ... SET` of a declared label runs direct in an open graph, and the same
/// of a label nobody declared takes the steps (#575 with #752): the open label's rows live in a
/// table of HumemDB's own, with the `kind` and `props` columns.
#[test]
fn a_merge_or_set_of_an_open_label_takes_the_steps_not_the_direct_path() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    failpoints::set_direct(true);
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.cypher(
        "CREATE NODE TABLE Plain(id INT64, a INT64, PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:Plain {id: 1, a: 1})", &[]).unwrap();
    // the controls: declared labels run direct, found and made, by MERGE and by MATCH ... SET
    for (q, direct) in [
        ("MERGE (n:Plain {id: 1}) SET n.a = 2", 1),
        ("MERGE (n:Plain {id: 2}) SET n.a = 3", 1),
        ("MATCH (n:Plain {id: 2}) SET n.a = 4", 1),
        // an open label: a pattern, a property that nobody declared, and a label with rows only
        ("MERGE (n:City {name: 'Seoul'}) SET n.pop = 9", 0),
        ("MERGE (n:City {name: $n}) ON CREATE SET n.pop = 1", 0),
        ("MATCH (n:City {name: 'Seoul'}) SET n.pop = 10", 0),
        ("MATCH (n:City) SET n.pop = 11", 0),
    ] {
        let before = failpoints::direct_runs();
        db.cypher(q, &[("n", Value::Text("Oslo".into()))]).unwrap();
        assert_eq!(
            failpoints::direct_runs() - before,
            direct,
            "{q}: direct runs"
        );
    }
    // what the steps wrote is read back as it was written
    let r = db
        .cypher("MATCH (c:City) RETURN c.name, c.pop ORDER BY c.name", &[])
        .unwrap()
        .to_values();
    assert_eq!(r.len(), 2, "{r:?}");
    let p = db
        .cypher("MATCH (p:Plain) RETURN p.id, p.a ORDER BY p.id", &[])
        .unwrap()
        .to_values();
    assert_eq!(
        p,
        vec![
            vec![Value::Integer(1), Value::Integer(2)],
            vec![Value::Integer(2), Value::Integer(4)],
        ]
    );
    failpoints::set_direct(false);
}

/// What a statement gives, and what the declared table and the open nodes hold afterwards.
fn outcome(db: &Database, q: &str, p: &[(&str, Value)]) -> String {
    let r = match db.cypher(q, p) {
        Ok(r) => format!("{:?} {:?}", r.counters, r.notices),
        Err(e) => format!("error {e}"),
    };
    let table = db
        .query("SELECT id, a FROM Thing ORDER BY id", &[])
        .map(|r| format!("{:?}", r.to_values()))
        .unwrap_or_else(|e| e.to_string());
    let open = db
        .query(
            "SELECT kind, props FROM humemdb_open_node ORDER BY nid",
            &[],
        )
        .map(|r| format!("{:?}", r.to_values()))
        .unwrap_or_else(|e| e.to_string());
    format!("{r} | {table} | {open}")
}

/// A label that the open graph holds nodes of and a declared table carries: a MERGE is refused
/// by a guard step that a direct plan would skip (#575), alone and under `UNWIND`.
#[test]
fn a_merge_of_a_label_that_the_open_graph_holds_is_guarded_on_both_paths() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let rows = |ids: &[i64]| {
        Value::List(
            ids.iter()
                .map(|i| {
                    Value::Map(std::collections::BTreeMap::from([
                        ("id".to_owned(), Value::Integer(*i)),
                        ("a".to_owned(), Value::Integer(*i * 10)),
                    ]))
                })
                .collect(),
        )
    };
    let mut seen = Vec::new();
    for direct in [true, false] {
        failpoints::set_direct(direct);
        let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
        // open nodes of the label first, then a table that carries it
        db.cypher("CREATE (:Thing {id: 1, a: 1})", &[]).unwrap();
        db.cypher(
            "CREATE NODE TABLE Thing(id INT64, a INT64, PRIMARY KEY (id))",
            &[],
        )
        .unwrap();
        db.cypher("CREATE (:Thing {id: 2, a: 2})", &[])
            .unwrap_or_else(|e| {
                panic!("{e}");
            });
        let mut out = Vec::new();
        let before = failpoints::direct_runs();
        for (q, p) in [
            ("MERGE (n:Thing {id: 5}) SET n.a = 1", vec![]),
            (
                "MERGE (n:Thing {id: $id}) SET n.a = 2",
                vec![("id", Value::Integer(2))],
            ),
            (
                "UNWIND $rows AS r MERGE (n:Thing {id: r.id}) SET n.a = r.a",
                vec![("rows", rows(&[7, 8]))],
            ),
            (
                "MATCH (n:Thing {id: $id}) SET n.a = 3",
                vec![("id", Value::Integer(2))],
            ),
            (
                "UNWIND $rows AS r MATCH (n:Thing {id: r.id}) SET n.a = r.a",
                vec![("rows", rows(&[2]))],
            ),
        ] {
            out.push(outcome(&db, q, &p));
        }
        seen.push((out, failpoints::direct_runs() - before));
    }
    failpoints::set_direct(false);
    assert_eq!(seen[0].0, seen[1].0, "direct and steps agree");
    for (i, o) in seen[0].0.iter().take(3).enumerate() {
        assert!(
            o.contains("error"),
            "the guard refuses MERGE {i}: {:?}",
            seen[0].0
        );
    }
    // the MERGEs are refused by the guard, so only the MATCH ... SET statements may run direct
    assert!(seen[0].1 <= 2, "{} direct runs", seen[0].1);
}

/// A `DELETE` by key in an open graph takes the steps, declared label or open: the open graph's
/// edge table may name any node, so the direct path leaves it to them (#575).
#[test]
fn a_delete_in_an_open_graph_takes_the_steps() {
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let build = |direct: bool| {
        failpoints::set_direct(direct);
        let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
        db.cypher(
            "CREATE NODE TABLE Plain(id INT64, a INT64, PRIMARY KEY (id))",
            &[],
        )
        .unwrap();
        for q in [
            "CREATE (:Plain {id: 1, a: 1})",
            "CREATE (:Plain {id: 2, a: 2})",
            "CREATE (:City {name: 'Seoul'})",
            "MATCH (a:Plain {id: 1}), (c:City {name: 'Seoul'}) CREATE (a)-[:IN]->(c)",
        ] {
            db.cypher(q, &[]).unwrap();
        }
        db
    };
    let (direct, steps) = (build(true), build(false));
    for (q, expected) in [
        // the refusals and the removals are the steps'
        ("MATCH (n:Plain {id: 1}) DELETE n", 0),
        ("MATCH (n:Plain {id: 2}) DELETE n", 0),
        ("MATCH (n:Plain {id: 2}) DETACH DELETE n", 0),
        ("MATCH (n:City {name: 'Seoul'}) DETACH DELETE n", 0),
        ("MATCH (n:Plain {id: 1}) DETACH DELETE n", 0),
    ] {
        failpoints::set_direct(true);
        let before = failpoints::direct_runs();
        let a = direct
            .cypher(q, &[])
            .map(|r| format!("{:?}", r.counters))
            .map_err(|e| e.to_string());
        let ran = failpoints::direct_runs() - before;
        failpoints::set_direct(false);
        let b = steps
            .cypher(q, &[])
            .map(|r| format!("{:?}", r.counters))
            .map_err(|e| e.to_string());
        assert_eq!(a, b, "{q}");
        assert_eq!(ran, expected, "{q}: direct runs, {a:?}");
    }
    let left = |db: &Database| {
        db.cypher("MATCH (n:Plain) RETURN count(n)", &[])
            .unwrap()
            .to_values()
    };
    assert_eq!(left(&direct), left(&steps));
    failpoints::set_direct(false);
}
