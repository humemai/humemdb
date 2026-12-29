//! A pattern that SQLite cannot join is refused before any SELECT of it is built (#796), and
//! a pattern that fits once the planner has dropped the joins to nodes it does not need stays
//! accepted, up to the exact limit of 64 tables.

use humemdb_cypher::graph_ddl::{self, Statement};
use humemdb_cypher::mapping::*;
use humemdb_cypher::{Dialect, Error, Options, compile, plan};

fn column(name: &str, declared_type: &str) -> Column {
    Column {
        name: name.into(),
        declared_type: declared_type.into(),
    }
}

/// `person(id, name)` and `knows(id, a, b)`, the two ends of `knows` enforced references.
fn mapping() -> Mapping {
    let person = Table {
        name: "person".into(),
        columns: vec![column("id", "INTEGER"), column("name", "TEXT")],
        primary_key: vec!["id".into()],
        unique: vec![],
        foreign_keys: vec![],
    };
    let reference = |c: &str| ForeignKey {
        columns: vec![c.into()],
        table: "person".into(),
        referenced: vec!["id".into()],
        enforced: true,
    };
    let knows = Table {
        name: "knows".into(),
        columns: vec![
            column("id", "INTEGER"),
            column("a", "INTEGER"),
            column("b", "INTEGER"),
        ],
        primary_key: vec!["id".into()],
        unique: vec![],
        foreign_keys: vec![reference("a"), reference("b")],
    };
    let catalog = Catalog {
        tables: vec![person, knows],
    };
    let inferred = Mapping::infer(&catalog).unwrap().mapping;
    let ddl = "CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person) \
        EDGE TABLES (knows SOURCE KEY (a) REFERENCES person (id) \
        DESTINATION KEY (b) REFERENCES person (id) LABEL KNOWS)";
    let Statement::Create { graph, .. } = graph_ddl::parse(ddl).unwrap() else {
        panic!("not a CREATE PROPERTY GRAPH");
    };
    graph_ddl::resolve(&graph, &catalog, &inferred).unwrap()
}

fn run(m: &Mapping, query: &str) -> Result<(), Error> {
    compile(query, m, Dialect::Sqlite, &Options::default()).map(|_| ())
}

/// The code and the text of a refusal.
fn refusal(m: &Mapping, query: &str) -> String {
    match run(m, query) {
        Err(e) => e.to_string(),
        Ok(()) => panic!("{query}: compiled"),
    }
}

/// How many SELECTs of a pattern the compile of `query` built.
fn built(m: &Mapping, query: &str) -> usize {
    let before = plan::selects_built();
    let _ = run(m, query);
    plan::selects_built() - before
}

fn names(hops: u32) -> String {
    format!("MATCH (a:Person)-[:KNOWS*{hops}..{hops}]->(b:Person) RETURN b.name")
}

#[test]
fn a_named_range_shares_one_recursive_step_across_lengths() {
    let mut m = mapping();
    m.tables.entry("knows".into()).or_default().rowid = Some("id".into());
    m.declare("person", "id", Some("INTEGER"));
    m.declare("knows", "a", Some("INTEGER"));
    m.declare("knows", "b", Some("INTEGER"));
    let query = "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) RETURN b.id";
    // The mapping alone doesn't prove that a node lookup returns just one row.
    assert_eq!(built(&m, query), 32);
    let person = m.tables.entry("person".into()).or_default();
    person.unique.push(vec!["id".into()]);
    person.collations.push(vec!["BINARY".into()]);
    let size = |max| {
        let query =
            format!("MATCH p = (a:Person)-[:KNOWS*..{max}]->(b:Person) RETURN a.id, length(p)");
        let program = compile(&query, &m, Dialect::Sqlite, &Options::default()).unwrap();
        let humemdb_cypher::Step::Query { sql, .. } = &program.steps[0] else {
            panic!("expected a query")
        };
        sql.len()
    };
    // Both bounds have two digits. Raising the bound must not expand the SQL (#832).
    assert_eq!(size(32), size(64));
    assert_eq!(
        built(
            &m,
            "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) RETURN b.id"
        ),
        1
    );
    for query in [
        "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) WHERE length(p) <= 3 RETURN b.id",
        "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) RETURN b.id ORDER BY length(p) LIMIT 1",
        "MATCH (b:Person {id: 5}) MATCH p = (a:Person)-[:KNOWS*..32]->(b) RETURN a.id",
    ] {
        run(&m, query).unwrap();
        assert!(built(&m, query) >= 32);
    }
    // Without a known rowid the key might store arbitrary reals.
    m.tables.remove("knows");
    assert_eq!(
        built(
            &m,
            "MATCH p = (a:Person)-[:KNOWS*..32]->(b:Person) RETURN b.id"
        ),
        32
    );
    assert!(
        refusal(
            &m,
            "MATCH p = (a:Person)-[:KNOWS*..65]->(b:Person) RETURN a.id"
        )
        .contains("read.var_length.too_many_branches")
    );
}

#[test]
fn the_limit_is_exact_for_a_node_that_is_read() {
    let m = mapping();
    // 63 links and the node `b` that is read: 64 tables
    run(&m, &names(63)).unwrap();
    assert!(refusal(&m, &names(64)).contains("read.match.too_many_tables"));
}

#[test]
fn nodes_whose_key_is_all_that_is_read_stay_out_of_the_count() {
    let m = mapping();
    // the relationship rows hold the keys, so the joins to the nodes are dropped: 64 tables
    for query in [
        "MATCH (a:Person)-[:KNOWS*64..64]->(b:Person) RETURN b.id",
        "MATCH (a:Person)-[:KNOWS*..64]->(b:Person) RETURN count(*)",
    ] {
        run(&m, query).unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    // 65 links are over the limit of branches, a rule of its own
    assert!(
        refusal(&m, "MATCH (a:Person)-[:KNOWS*..65]->(b:Person) RETURN b.id")
            .contains("read.var_length.too_many_branches")
    );
}

#[test]
fn another_clause_leaves_the_decision_to_the_joins_that_remain() {
    let m = mapping();
    // `a.name` is read by a `WITH` that the `RETURN` does not use: the join to `a` may go
    let query = "MATCH (a:Person)-[:KNOWS*64..64]->(b:Person) WITH a.name AS n, b.id AS i RETURN i";
    run(&m, query).unwrap_or_else(|e| panic!("{query}: {e}"));
}

#[test]
fn the_early_refusal_has_the_code_and_message_of_the_late_one() {
    let m = mapping();
    let early = names(64);
    // three clauses: the check before the SELECTs does not apply, the one after the planner does
    let late = "MATCH (a:Person)-[:KNOWS*64..64]->(b:Person) WITH b.name AS n RETURN n";
    let (e, l) = (refusal(&m, &early), refusal(&m, late));
    assert!(e.contains("read.match.too_many_tables"), "{e}");
    assert_eq!(e, l);
    // the same for the bound of the issue, `*..64`
    let up_to = "MATCH (a:Person)-[:KNOWS*..64]->(b:Person) RETURN a.name, b.name";
    assert_eq!(refusal(&m, up_to), e);
}

/// A structural check, with no clock: the early refusal builds no SELECT, the late one builds
/// them all.
#[test]
fn the_early_refusal_builds_no_select() {
    let m = mapping();
    assert_eq!(built(&m, &names(64)), 0);
    assert_eq!(
        built(
            &m,
            "MATCH (a:Person)-[:KNOWS*..64]->(b:Person) RETURN a.name, b.name"
        ),
        0
    );
    let late = "MATCH (a:Person)-[:KNOWS*64..64]->(b:Person) WITH b.name AS n RETURN n";
    assert!(built(&m, late) > 0);
    assert!(built(&m, &names(63)) > 0);
}

/// Three tables of nodes with the label `Item`, of which only `a` has a name, and two tables of
/// links: `bb` goes from `b` to `b`, `ca` from `c` to `a`.
fn items() -> Mapping {
    let table = |name: &str, columns: Vec<Column>, fks: Vec<ForeignKey>| Table {
        name: name.into(),
        columns,
        primary_key: vec!["id".into()],
        unique: vec![],
        foreign_keys: fks,
    };
    let r = |c: &str, t: &str| ForeignKey {
        columns: vec![c.into()],
        table: t.into(),
        referenced: vec!["id".into()],
        enforced: true,
    };
    let ends = || {
        vec![
            column("id", "INTEGER"),
            column("x", "INTEGER"),
            column("y", "INTEGER"),
        ]
    };
    let catalog = Catalog {
        tables: vec![
            table(
                "a",
                vec![column("id", "INTEGER"), column("name", "TEXT")],
                vec![],
            ),
            table("b", vec![column("id", "INTEGER")], vec![]),
            table("c", vec![column("id", "INTEGER")], vec![]),
            table("bb", ends(), vec![r("x", "b"), r("y", "b")]),
            table("ca", ends(), vec![r("x", "c"), r("y", "a")]),
        ],
    };
    let inferred = Mapping::infer(&catalog).unwrap().mapping;
    let ddl = "CREATE PROPERTY GRAPH g VERTEX TABLES (a LABEL Item, b LABEL Item, c LABEL Item) \
        EDGE TABLES (bb SOURCE KEY (x) REFERENCES b (id) DESTINATION KEY (y) REFERENCES b (id) LABEL LINK, \
        ca SOURCE KEY (x) REFERENCES c (id) DESTINATION KEY (y) REFERENCES a (id) LABEL LINK)";
    let Statement::Create { graph, .. } = graph_ddl::parse(ddl).unwrap() else {
        panic!("not a CREATE PROPERTY GRAPH")
    };
    graph_ddl::resolve(&graph, &catalog, &inferred).unwrap()
}

/// `b.name` keeps the table of `b` only where `b` is a row of `a`: the 64 links that end in a row
/// of `b`, whose name is null, join 64 tables and fit.
#[test]
fn a_property_counts_only_for_the_table_that_maps_it() {
    let m = items();
    let query = "MATCH (s:Item)-[:LINK*1..63]->(b:Item), (s)-[:LINK]->(t:Item) RETURN b.name";
    run(&m, query).unwrap_or_else(|e| panic!("{query}: {e}"));
}

/// SQLite puts the text of a column in each place that names it, so a rule that names its value twice, laid over itself by every
/// `ORDER BY`, doubled the statement each time (found by the fuzzer).
#[test]
fn the_type_of_a_json_value_is_looked_at_once_however_far_it_is_carried() {
    let rules = |orders: usize| {
        let query = format!(
            "MATCH (p:Person) WITH p.p.name AS name, count(*) AS c {} RETURN name, c",
            "ORDER BY c ".repeat(orders)
        );
        let program = compile(&query, &mapping(), Dialect::Sqlite, &Options::default()).unwrap();
        format!("{program:?}")
            .matches("WHEN 'integer' THEN 'real'")
            .count()
    };
    assert!(rules(1) > 0);
    assert_eq!(rules(1), rules(20));
}
