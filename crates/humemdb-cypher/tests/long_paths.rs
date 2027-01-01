//! A pattern that SQLite cannot join is refused before any SELECT of it is built (#796), and
//! a pattern that fits once the planner has dropped the joins to nodes it does not need stays
//! accepted, up to the exact limit of 64 tables.

use humemdb_cypher::element;
use humemdb_cypher::mapping::*;
use humemdb_cypher::{Dialect, Error, Options, Step, compile, plan};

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
        unique_indexes: Vec::new(),
        indexed_primary_key: false,
        not_null: Vec::new(),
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
        unique_indexes: Vec::new(),
        indexed_primary_key: false,
        not_null: Vec::new(),
        foreign_keys: vec![reference("a"), reference("b")],
    };
    let catalog = Catalog {
        tables: vec![person, knows],
    };
    let inferred = Mapping::infer(&catalog).unwrap().mapping;
    let knows = element::parse(
        "knows KEY (id) SOURCE KEY (a) REFERENCES person (id) \
         DESTINATION KEY (b) REFERENCES person (id) PROPERTIES (id, a, b)",
    )
    .unwrap();
    let mut m = element::resolve(&[], &[knows], &catalog, &inferred).unwrap();
    m.nodes[0].labels = vec!["Person".into()];
    m.relationships[0].rel_type = "KNOWS".into();
    m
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
        unique_indexes: Vec::new(),
        indexed_primary_key: false,
        not_null: Vec::new(),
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
    let link = |table: &str, from: &str, to: &str| {
        element::parse(&format!(
            "{table} KEY (id) SOURCE KEY (x) REFERENCES {from} (id) \
             DESTINATION KEY (y) REFERENCES {to} (id) PROPERTIES (id, x, y)"
        ))
        .unwrap()
    };
    let links = [link("bb", "b", "b"), link("ca", "c", "a")];
    let mut m = element::resolve(&[], &links, &catalog, &inferred).unwrap();
    for node in &mut m.nodes {
        node.labels = vec!["Item".into()];
    }
    for relationship in &mut m.relationships {
        relationship.rel_type = "LINK".into();
    }
    m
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

/// The bytes of SQL of `query`, or its refusal.
fn sql_len(m: &Mapping, query: &str) -> Result<usize, Error> {
    let program = compile(query, m, Dialect::Sqlite, &Options::default())?;
    Ok(program
        .steps
        .iter()
        .map(|step| match step {
            Step::Query { sql, .. } => sql.len(),
            _ => 0,
        })
        .sum())
}

/// `levels` times `form` around `seed`, each time in the place of `@`.
fn nest(form: &str, seed: &str, levels: usize) -> String {
    (0..levels).fold(seed.to_owned(), |e, _| form.replace('@', &e))
}

/// A key read from a map is a JSON value of any kind. SQL that names it once for its type and
/// again for its value doubled or more at each level of nesting, until it took all memory (#1287).
#[test]
fn nested_keys_cost_as_much_as_their_text() {
    // a debug build takes more stack for sixteen levels than a test thread has
    let thread = std::thread::Builder::new().stack_size(32 << 20);
    thread.spawn(nested_keys).unwrap().join().unwrap();
}

fn nested_keys() {
    let m = mapping();
    for form in [
        "{a: {a: @}.a.b}.a.b",
        "{a: {a: @}['a']['b']}['a']['b']",
        "[[@, 1][0], 'x'][0]",
        "head([last([@])])",
        "{a: CASE WHEN true THEN @ END}.a.b",
        "{a: coalesce(@, null)}.a.b",
        "coalesce(@, null)",
        "coalesce(@, 1)",
        "CASE WHEN true THEN @ ELSE 1 END",
        "{a: {b: toString(@) + 'x'}}.a.b",
        "{a: {b: size([@])}}.a.b",
        "{a: @} = {a: 1}",
    ] {
        for wrap in ["RETURN @ AS r", "WITH @ AS v RETURN v AS r"] {
            let len = |levels| {
                let query = wrap.replace('@', &nest(form, "{a: null}.a.b", levels));
                sql_len(&m, &query).unwrap_or_else(|e| panic!("{query}: {e}"))
            };
            let (four, eight, sixteen) = (len(4), len(8), len(16));
            // linear: eight more levels add twice what four more add (and some longer aliases)
            assert!(
                sixteen - eight <= 2 * (eight - four) + (eight - four) / 4,
                "{form}: {four}, {eight}, {sixteen}"
            );
        }
    }
}

/// SQL names a compared or computed operand several times, so these forms multiply at each
/// level. They are refused before they take much memory, and a few levels still compile.
#[test]
fn forms_that_multiply_are_refused_with_a_code() {
    let m = mapping();
    for form in [
        "{a: {b: @ = 1}}.a.b",
        "{a: {b: @ < 1}}.a.b",
        "{a: {b: @ + 1}}.a.b",
        "{a: {b: @ IN [1, 'x']}}.a.b",
        "{a: {b: size(@)}}.a.b",
        "{a: {b: any(x IN [@] WHERE x = 1)}}.a.b",
        "CASE @ WHEN 1 THEN 2 ELSE @ END",
    ] {
        let query = |levels| format!("RETURN {} AS r", nest(form, "{a: null}.a.b", levels));
        sql_len(&m, &query(2)).unwrap_or_else(|e| panic!("{form}: {e}"));
        let error = sql_len(&m, &query(9)).expect_err(form);
        assert!(
            matches!(&error, Error::Unsupported(u) if u.feature == "read.expression_size"),
            "{form}: {error}"
        );
    }
    // the text of a long string counts, and so does what a subquery writes several times
    let long = format!("'{}'", "1".repeat(60_000));
    let floats = |e: String| (0..5).fold(e, |e, _| format!("round({e})"));
    for query in [
        format!("RETURN {} AS r", floats(format!("toFloat({long})"))),
        format!(
            "MATCH (p:Person) WHERE {} > 0 RETURN p.name",
            floats(
                "toFloat(COUNT { (q:Person) WHERE floor(floor(floor(floor(q.id * 1.5)))) > 0 })"
                    .into()
            )
        ),
    ] {
        let error = sql_len(&m, &query).expect_err("a large SQL text");
        assert!(
            matches!(&error, Error::Unsupported(u) if u.feature == "read.expression_size"),
            "{error}"
        );
    }
    // an operand that is written once does not multiply
    let once = nest("toString(@ STARTS WITH 't')", "'t'", 20);
    sql_len(&m, &format!("RETURN {once} AS r")).unwrap();
    // a long query that names each value a few times is not refused
    let items: Vec<String> = (0..500)
        .map(|i| format!("{{a: {i}}}.a = {i} AS c{i}"))
        .collect();
    sql_len(&m, &format!("RETURN {}", items.join(", "))).unwrap();
}

/// `coalesce()` of a key and a whole column of JSON, nested: the type of the inner one is
/// picked from its arguments, not written from its value and its type again.
#[test]
fn nested_coalesce_with_a_column_of_json_grows_linearly() {
    let column = |name: &str, declared_type: &str| Column {
        name: name.into(),
        declared_type: declared_type.into(),
    };
    let doc = Table {
        name: "doc".into(),
        columns: vec![column("id", "INTEGER"), column("meta", "JSON")],
        primary_key: vec!["id".into()],
        unique: vec![],
        unique_indexes: Vec::new(),
        indexed_primary_key: false,
        not_null: Vec::new(),
        foreign_keys: vec![],
    };
    let m = Mapping::infer(&Catalog { tables: vec![doc] })
        .unwrap()
        .mapping;
    let len = |levels| {
        let e = nest("coalesce(@, d.meta)", "properties(d).meta", levels);
        sql_len(&m, &format!("MATCH (d:doc) RETURN {e} AS r")).unwrap()
    };
    let (four, eight, sixteen) = (len(4), len(8), len(16));
    assert!(
        sixteen - eight <= 2 * (eight - four) + (eight - four) / 4,
        "{four}, {eight}, {sixteen}"
    );
}
