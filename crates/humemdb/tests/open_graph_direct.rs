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
