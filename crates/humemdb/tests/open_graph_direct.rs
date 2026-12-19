//! A `CREATE` of a node with an open label takes the program's steps, not the direct insert
//! (#752 with #575): the node needs its `kind` and `props` columns.
#![cfg(feature = "failpoints")]

use humemdb::{Database, Options, Value, failpoints};

#[test]
fn a_create_of_an_open_label_takes_the_steps_not_the_direct_insert() {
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
