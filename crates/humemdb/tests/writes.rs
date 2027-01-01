//! Cypher writes through the Database API: every write case of the conformance suite must end as
//! `crates/humemdb-conformance/tests/writes-outcomes.tsv` records it for the compiler, with
//! Neo4j's rows, counters, errors, and graph, and what only a runner can show: the transaction,
//! rollback, the readers, and the search tables.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use humemdb::{Counters, Database, Error, Mapping, Options, Rows, Transaction, Value};
use humemdb_conformance::cypher::adapt;
use humemdb_conformance::writes::{Clock, GeneratedKeys, WriteCase, WriteSuite, dump, export};
use humemdb_conformance::{Expected, Fixture, Response, judge};
use humemdb_cypher::mapping::{
    End, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};
use serde_json::{Value as Json, json};

/// A node table of a mapping given at open, with its properties under the names of the columns.
fn node(table: &str, label: &str, key: &str, columns: &[(&str, ValueType)]) -> NodeSource {
    NodeSource {
        labels: vec![label.into()],
        table: table.into(),
        key: vec![key.into()],
        properties: properties(columns),
    }
}

fn properties(columns: &[(&str, ValueType)]) -> Vec<Property> {
    columns
        .iter()
        .map(|&(name, value_type)| Property {
            name: name.into(),
            column: name.into(),
            value_type,
        })
        .collect()
}

/// A database with the mapping of `entity` and of `fact`, whose ends have no foreign keys.
fn entity_fact_database(id: ValueType, end: ValueType) -> Database {
    let edge_end = |column: &str| End {
        table: "entity".into(),
        columns: vec![column.into()],
        referenced: vec!["id".into()],
    };
    let mapping = Mapping {
        nodes: vec![node(
            "entity",
            "Entity",
            "id",
            &[("id", id), ("name", ValueType::String)],
        )],
        relationships: vec![RelationshipSource {
            rel_type: "FACT".into(),
            origin: RelationshipOrigin::Table {
                table: "fact".into(),
                key: vec!["id".into()],
            },
            from: edge_end("src"),
            to: edge_end("dst"),
            properties: properties(&[("id", ValueType::Integer), ("src", end), ("dst", end)]),
            enforced: false,
        }],
        ..Mapping::default()
    };
    Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap()
}

/// A database file of its own, removed when dropped.
struct TempFile(PathBuf);

impl TempFile {
    fn new() -> TempFile {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        TempFile(std::env::temp_dir().join(format!("humemdb-writes-{}-{n}.db", std::process::id())))
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut p = self.0.clone().into_os_string();
            p.push(suffix);
            let _ = std::fs::remove_file(p);
        }
    }
}

/// A parameter in the README's tagged form as a value.
fn param(v: &Json) -> Value {
    match v {
        Json::Object(o) if o.len() == 1 && o.contains_key("$date") => {
            Value::Date(o["$date"].as_str().expect("ISO text").to_owned())
        }
        Json::Object(o)
            if o.len() == 1
                && (o.contains_key("$datetime") || o.contains_key("$localdatetime")) =>
        {
            let text = o.values().next().and_then(Json::as_str);
            Value::DateTime(text.expect("ISO text").to_owned())
        }
        Json::Array(a) => Value::List(a.iter().map(param).collect()),
        Json::Object(o) => Value::Map(o.iter().map(|(k, x)| (k.clone(), param(x))).collect()),
        v => Value::from_json(v.clone()),
    }
}

/// A result value in the tagged form: nodes and relationships wrapped.
fn tag(v: Json) -> Json {
    match v {
        Json::Array(a) => Json::Array(a.into_iter().map(tag).collect()),
        Json::Object(mut o) => {
            let labels = o.remove("_labels");
            let rel_type = o.remove("_type");
            let props: serde_json::Map<String, Json> =
                o.into_iter().map(|(k, x)| (k, tag(x))).collect();
            match (labels, rel_type) {
                (Some(labels), _) => {
                    json!({"$node": {"labels": labels, "properties": props}})
                }
                (_, Some(t)) => json!({"$relationship": {"type": t, "properties": props}}),
                _ => Json::Object(props),
            }
        }
        v => v,
    }
}

fn response(r: &Result<Rows, Error>) -> Response {
    match r {
        Ok(rows) => Response::Rows {
            columns: rows.columns.to_vec(),
            rows: rows
                .to_values()
                .iter()
                .map(|r| r.iter().map(|v| tag(v.to_json())).collect())
                .collect(),
        },
        Err(Error::Refused { feature, fix }) => Response::Refused {
            feature: feature.clone(),
            fix: fix.clone(),
        },
        Err(Error::Statement { code, message }) => Response::Error {
            class: code.rsplit('.').next().unwrap_or_default().into(),
            message: message.clone(),
        },
        Err(Error::Cypher(humemdb_cypher::Error::Syntax(e))) => Response::Error {
            class: "SyntaxError".into(),
            message: e.to_string(),
        },
        Err(Error::Cypher(humemdb_cypher::Error::Semantic(e))) => Response::Error {
            class: e.code.into(),
            message: e.message.to_string(),
        },
        Err(e) => Response::Error {
            class: "Other".into(),
            message: e.to_string(),
        },
    }
}

/// Run a case on `db`; the results of the statements that ran, and the error of a block's
/// commit. A block stops where the judge of the harness stops it.
fn run(db: &Database, case: &WriteCase) -> (Vec<Result<Rows, Error>>, bool) {
    let statement = |tx: Option<&Transaction<'_>>, i: usize| {
        let s = &case.statements[i];
        let params: Vec<(String, Value)> = s
            .params
            .as_object()
            .map(|o| o.iter().map(|(k, v)| (k.clone(), param(v))).collect())
            .unwrap_or_default();
        let params: Vec<(&str, Value)> = params
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();
        match tx {
            Some(tx) => tx.cypher(&s.statement, &params),
            None => db.cypher(&s.statement, &params),
        }
    };
    if !case.block {
        return (vec![statement(None, 0)], false);
    }
    let mut results = Vec::new();
    let committed = db.transaction(|tx| {
        for (i, answer) in case.answers.iter().enumerate() {
            let r = statement(Some(tx), i);
            let stop = matches!(r, Err(Error::Refused { .. }))
                || matches!(answer.expected, Expected::Error { .. });
            results.push(r);
            if stop {
                break;
            }
        }
        Ok(())
    });
    (results, committed.is_err())
}

fn plain(path: &PathBuf) -> rusqlite::Connection {
    let db = rusqlite::Connection::open(path).unwrap();
    humemdb_conformance::register_functions(&db).unwrap();
    db
}

/// `2026-01-01T00:00:00.000000000+00:00` as a column stores it: a fraction of zeros is not kept.
fn without_zero_fraction(text: &str) -> String {
    let Some((head, rest)) = text.split_once('.') else {
        return text.to_owned();
    };
    let digits = rest.chars().take_while(char::is_ascii_digit).count();
    let (fraction, tail) = rest.split_at(digits);
    match fraction.trim_end_matches('0') {
        "" => format!("{head}{tail}"),
        kept => format!("{head}.{kept}{tail}"),
    }
}

/// The dates of the properties of a node or a relationship in Neo4j's answer, as the text that
/// the database gives.
fn entity_times_as_text(v: &mut Json, inside: bool) {
    match v {
        Json::Array(items) => items
            .iter_mut()
            .for_each(|x| entity_times_as_text(x, inside)),
        Json::Object(o)
            if inside
                && o.len() == 1
                && o.keys()
                    .all(|k| k.starts_with("$date") || k == "$localdatetime") =>
        {
            if let Some(Json::String(text)) = o.values().next() {
                *v = Json::String(without_zero_fraction(text));
            }
        }
        Json::Object(o) => {
            let entity = o.contains_key("$node") || o.contains_key("$relationship");
            o.values_mut()
                .for_each(|x| entity_times_as_text(x, inside || entity));
        }
        _ => {}
    }
}

/// A clock marker of Neo4j's answer as the database gives the time: a datetime as text.
fn now_as_text(v: &mut Json) {
    match v {
        Json::Array(items) => items.iter_mut().for_each(now_as_text),
        Json::Object(o) if o.len() == 1 && o.contains_key("$now") => {
            if matches!(o["$now"].as_str(), Some("datetime" | "localdatetime")) {
                o.insert("$now".into(), json!("text"));
            }
        }
        Json::Object(o) => o.values_mut().for_each(now_as_text),
        _ => {}
    }
}

fn check(case: &WriteCase, fixture: &Fixture, outcome: &str) -> Result<(), String> {
    let file = TempFile::new();
    let options = Options::with_mapping(adapt(&fixture.mapping).mapping);
    let db = Database::open_with(&file.0, options).unwrap();
    db.execute_batch(&fixture.schema).unwrap();
    db.execute_batch(&fixture.data).unwrap();
    db.execute_batch(&humemdb_conformance::cypher::temporal_indexes(
        &fixture.mapping,
    ))
    .unwrap();
    let before = dump(&plain(&file.0)).unwrap();
    let generated = GeneratedKeys::of(&plain(&file.0), &fixture.mapping)?;
    let mut clock = Clock::start(&generated, &case.statements);
    let (results, commit_failed) = run(&db, case);
    clock.stop();
    drop(db);
    let after = plain(&file.0);
    let wrote = results.iter().zip(&case.statements).any(
        |(r, _)| matches!(r, Ok(rows) if rows.counters.is_some_and(|c| c != Counters::default())),
    );
    if !wrote && dump(&after).unwrap() != before {
        return Err("nothing was written, and the database changed".into());
    }
    let judged: Vec<(String, String)> = case
        .statements
        .iter()
        .zip(&case.answers)
        .zip(&results)
        .map(|((s, a), r)| {
            let mut response = response(r);
            if let Response::Rows { rows, .. } = &mut response {
                rows.iter_mut()
                    .flatten()
                    .for_each(|v| generated.value(v, &case.graph));
                rows.iter_mut().flatten().for_each(|v| clock.mark(v));
            }
            // a node comes back from the database with its dates as text
            let mut expected = a.expected.clone();
            if let Expected::Rows { rows, .. } = &mut expected {
                rows.iter_mut().flatten().for_each(|v| {
                    entity_times_as_text(v, false);
                    now_as_text(v);
                });
            }
            let (o, why) = judge(&expected, &response, s.ordered);
            (o.name().to_owned(), why)
        })
        .collect();
    let refused = judged.iter().any(|(o, _)| o == "refused with a named fix");
    match outcome {
        "refused with a named fix" if refused => Ok(()),
        "same answer" | "same error" => {
            if let Some((o, why)) = judged
                .iter()
                .find(|(o, _)| o != "same answer" && o != "same error")
            {
                return Err(format!("{o}: {why}"));
            }
            for (answer, r) in case.answers.iter().zip(&results) {
                let got = match r {
                    Ok(rows) => rows.counters.unwrap_or_default(),
                    Err(_) => continue,
                };
                if got != answer.counters {
                    return Err(format!("counted {got:?}, Neo4j {:?}", answer.counters));
                }
            }
            // the graph of a block in which Neo4j failed a statement is the documented
            // difference
            let failed = case
                .answers
                .iter()
                .any(|a| matches!(a.expected, Expected::Error { .. }));
            if case.block && failed {
                return Ok(());
            }
            if commit_failed != case.commit.is_some() {
                return Err("the commit ended otherwise".into());
            }
            let mut graph = export(&after, &fixture.mapping)?;
            generated.graph(&mut graph, &case.graph);
            clock.graph(&mut graph);
            let got = graph.signature()?;
            let want = case.graph.signature()?;
            if got != want {
                return Err(format!("the graph differs: {got:?} against {want:?}"));
            }
            Ok(())
        }
        _ => Err(format!("recorded {outcome}, got {judged:?}")),
    }
}

#[test]
fn every_write_case_keeps_its_outcome_through_the_database() {
    let suite = WriteSuite::load().unwrap();
    let recorded: BTreeMap<String, String> = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../humemdb-conformance/tests/writes-outcomes.tsv"
    ))
    .unwrap()
    .lines()
    .filter_map(|l| {
        let mut f = l.split('\t');
        Some((f.next()?.to_owned(), f.next()?.to_owned()))
    })
    .collect();
    let mut differ = Vec::new();
    let mut answered = 0;
    for case in &suite.cases {
        let outcome = &recorded[&case.id];
        answered += usize::from(outcome == "same answer");
        if let Err(why) = check(case, &suite.fixtures[&case.fixture], outcome) {
            differ.push(format!("{}: {why}", case.id));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
    assert!(answered > 0);
}

const SCHEMA: &str = "
CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, score REAL, city_id INTEGER REFERENCES city(id));
CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT, made TEXT DEFAULT 'today', loose);
";

fn database() -> (TempFile, Database) {
    let file = TempFile::new();
    let db = Database::open(&file.0).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    (file, db)
}

fn count(db: &Database, table: &str) -> Value {
    db.query(&format!("SELECT count(*) FROM {table}"), &[])
        .unwrap()
        .to_values()[0][0]
        .clone()
}

fn refused(db: &Database, query: &str, params: &[(&str, Value)]) -> String {
    match db.cypher(query, params) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.create.node", "{query}: {fix}");
            fix
        }
        other => panic!("{query}: expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_write_returns_its_counters_notices_and_generated_keys() {
    let (_file, db) = database();
    db.execute(
        "CREATE TRIGGER note_made AFTER INSERT ON note BEGIN SELECT 1; END",
        &[],
    )
    .unwrap();
    let rows = db
        .cypher(
            "UNWIND $bodies AS body CREATE (n:note {body: body}) RETURN n.id AS id, n.made AS made, body",
            &[("bodies", Value::List(vec!["a".into(), "b".into()]))],
        )
        .unwrap();
    assert_eq!(
        rows.to_values(),
        vec![
            vec![1.into(), "today".into(), "a".into()],
            vec![2.into(), "today".into(), "b".into()],
        ]
    );
    assert_eq!(
        rows.counters,
        Some(Counters {
            nodes_created: 2,
            properties_set: 2,
            ..Counters::default()
        })
    );
    let notices = rows.notices.join("\n");
    assert!(
        notices.contains("made") && notices.contains("note_made"),
        "{notices}"
    );
    // a value that is null is not written, so the default applies
    let rows = db
        .cypher(
            "CREATE (n:note {body: $body, made: $made}) RETURN n.made AS made",
            &[("body", "c".into()), ("made", Value::Null)],
        )
        .unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::from("today")]]);
    assert_eq!(rows.counters.unwrap().properties_set, 1);
    // an empty reading part writes nothing, and a read counts nothing
    let rows = db
        .cypher("MATCH (c:city {id: 9}) CREATE (:note {body: c.name})", &[])
        .unwrap();
    assert_eq!(rows.counters, Some(Counters::default()));
    let read = db.cypher("MATCH (n:note) RETURN count(n)", &[]).unwrap();
    assert_eq!(read.counters, None);
}

#[test]
fn a_write_reads_before_it_writes_and_keeps_values_exactly() {
    let (_file, db) = database();
    // a reading clause after a write, without WITH, never runs before it
    assert!(
        db.cypher(
            "CREATE (:note {body: 'x'}) MATCH (n:note) CREATE (:note {body: n.body})",
            &[],
        )
        .is_err()
    );
    assert_eq!(count(&db, "note"), Value::from(0));
    // a float computed in SQL keeps its value
    let rows = db
        .cypher(
            "WITH $a + $b AS x CREATE (p:person {id: 1, name: 'f', score: x}) RETURN p.score AS s",
            &[("a", 0.1.into()), ("b", 0.2.into())],
        )
        .unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::from(0.1 + 0.2)]]);
    // an empty batch writes nothing, and a batch of mixed types is checked row by row
    let batch = "UNWIND $items AS x CREATE (:note {body: x})";
    let rows = db
        .cypher(batch, &[("items", Value::List(Vec::new()))])
        .unwrap();
    assert_eq!(rows.counters, Some(Counters::default()));
    refused(
        &db,
        batch,
        &[("items", Value::List(vec!["a".into(), 1.into()]))],
    );
    // bytes among other values would come out of a list as text
    let mixed = Value::List(vec![Value::Blob(vec![1, 2]), "a".into()]);
    assert!(db.cypher(batch, &[("items", mixed)]).is_err());
    assert_eq!(count(&db, "note"), Value::from(0));
    // the reading part is complete before the first write
    db.execute("INSERT INTO note(body) VALUES ('seed')", &[])
        .unwrap();
    db.cypher("MATCH (n:note) CREATE (:note {body: n.body})", &[])
        .unwrap();
    assert_eq!(count(&db, "note"), Value::from(2));
}

#[test]
fn a_failed_write_changes_nothing_and_a_block_keeps_its_earlier_writes() {
    let (_file, db) = database();
    db.execute_batch(
        "CREATE TRIGGER third BEFORE INSERT ON note WHEN new.body = '3' \
         BEGIN SELECT RAISE(ABORT, 'no third'); END",
    )
    .unwrap();
    let write = "UNWIND [1, 2, 3] AS i CREATE (:note {body: toString(i)})";
    match db.cypher(write, &[]) {
        Err(Error::Statement { code, message }) => {
            assert!(code.ends_with("ConstraintValidationFailed"), "{code}");
            assert!(
                message.contains("CREATE (:note)") && message.contains("no third"),
                "{message}"
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(count(&db, "note"), Value::from(0));
    db.transaction(|tx| {
        tx.execute("INSERT INTO note(body) VALUES ('kept')", &[])?;
        assert!(tx.cypher(write, &[]).is_err());
        tx.cypher("CREATE (:note {body: 'after'})", &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(count(&db, "note"), Value::from(2));
    // a block that rolls back takes its Cypher writes along
    let undone: Result<(), Error> = db.transaction(|tx| {
        tx.cypher("CREATE (:note {body: 'gone'})", &[])?;
        Err(Error::Rollback("give up".into()))
    });
    assert!(undone.is_err());
    assert_eq!(count(&db, "note"), Value::from(2));
    // the table of held rows is kept, empty, and reads still run beside the writer
    let block = db.begin().unwrap();
    db.cypher("MATCH (n:note) RETURN count(n)", &[]).unwrap();
    db.query("SELECT count(*) FROM note", &[]).unwrap();
    assert_eq!(
        block
            .query("SELECT count(*) FROM temp.humemdb_held", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::from(0)]]
    );
    block.rollback().unwrap();
}

#[test]
fn a_statement_that_goes_on_after_a_write_is_all_or_nothing() {
    let (_file, db) = database();
    db.execute_batch(
        "CREATE TRIGGER third BEFORE INSERT ON note WHEN new.body = '3' \
         BEGIN SELECT RAISE(ABORT, 'no third'); END",
    )
    .unwrap();
    let failing = "CREATE (n:note {body: '1'}) WITH n CREATE (:note {body: '3'})";
    assert!(db.cypher(failing, &[]).is_err());
    assert_eq!(count(&db, "note"), Value::from(0));
    db.transaction(|tx| {
        tx.execute("INSERT INTO note(body) VALUES ('kept')", &[])?;
        assert!(tx.cypher(failing, &[]).is_err());
        Ok(())
    })
    .unwrap();
    assert_eq!(count(&db, "note"), Value::from(1));
    // the carried rows are gone after each run, so a second run passes on only its own
    for _ in 0..2 {
        let rows = db
            .cypher(
                "CREATE (a:note {body: 'a'}) WITH a CREATE (:note {body: a.body + 'b'}) \
                 WITH a RETURN a.body AS body",
                &[],
            )
            .unwrap();
        assert_eq!(rows.to_values(), vec![vec![Value::from("a")]]);
        assert_eq!(rows.counters.unwrap().nodes_created, 2);
    }
    assert_eq!(count(&db, "note"), Value::from(5));
}

/// A `WITH` between writes refuses what the next part would read wrong.
#[test]
fn a_with_between_writes_refuses_what_it_cannot_pass_on() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE p(id INTEGER PRIMARY KEY, born DATE);
         CREATE TABLE knows(a INTEGER REFERENCES p(id), b INTEGER REFERENCES p(id), \
         since INTEGER, PRIMARY KEY (a, b))",
    )
    .unwrap();
    for query in [
        // a date inside a map that the statement built
        "MATCH (a:p) SET a.id = a.id WITH a, {at: a.born} AS m \
         MATCH (q:p) WHERE q.born = m.at CREATE (:p)",
        "MATCH (a:p) SET a.id = a.id WITH properties(a) AS m CREATE (:p {born: m.born})",
        "MATCH (a:p) SET a.id = a.id WITH [[{at: a.born}]] AS x CREATE (:p {born: x[0][0].at})",
        // the ends of a relationship, under another name
        "MATCH (:p)-[r:knows]->() SET r.since = 1 WITH r WITH r AS s \
         CREATE (:p {id: startNode(s).id})",
        "MATCH (a:p) DELETE a WITH a CREATE (:p) WITH a CREATE (:p)",
        // a date in a list of mixed types, and a value of unknown type
        "MATCH (a:p) SET a.id = a.id WITH [a.born, 1] AS x \
         MATCH (q:p) WHERE q.born = x[0] CREATE (:p)",
        "MATCH (a:p) SET a.id = a.id WITH [[a.born, 1]] AS x CREATE (:p {born: x[0][0]})",
        "MATCH (a:p) SET a.id = a.id WITH $born AS born CREATE (:p {born: born})",
        "MATCH (a:p) SET a.id = a.id WITH [[1, 2]] AS m CREATE (:p) RETURN m",
    ] {
        match db.cypher(query, &[]) {
            Err(Error::Refused { feature, .. }) => {
                assert_eq!(feature, "write.multipart", "{query}")
            }
            other => panic!("{query}: {other:?}"),
        }
    }
}

/// A node whose table has a key of several columns passes on by all of them.
#[test]
fn a_with_after_a_write_passes_on_a_node_with_a_key_of_several_columns() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE c(k1 TEXT, k2 INTEGER, name TEXT, PRIMARY KEY (k1, k2));
         INSERT INTO c VALUES ('a', 1, 'one'), ('a', 2, 'two')",
    )
    .unwrap();
    // created by the statement, as 0.6.0 ran it
    let rows = db
        .cypher(
            "CREATE (n:c {k1: 'new', k2: 3, name: 'three'}) WITH n \
             CREATE (:c {k1: 'copy', k2: n.k2, name: n.name}) RETURN n.name AS name",
            &[],
        )
        .unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::from("three")]]);
    // matched by the statement, renamed, and passed on twice
    let rows = db
        .cypher(
            "MATCH (n:c {k1: 'a'}) CREATE (:c {k1: 'x', k2: n.k2}) WITH n AS m \
             CREATE (:c {k1: 'y', k2: m.k2, name: m.name}) WITH m \
             CREATE (:c {k1: 'z', k2: m.k2, name: m.name}) \
             RETURN m.k2 AS k2, m.name AS name ORDER BY k2",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows.to_values(),
        vec![
            vec![Value::from(1), Value::from("one")],
            vec![Value::from(2), Value::from("two")],
        ]
    );
    let copies = db
        .query(
            "SELECT k1 || k2 || ':' || name FROM c WHERE k1 IN ('copy', 'y', 'z') ORDER BY 1",
            &[],
        )
        .unwrap()
        .to_values();
    let copies: Vec<Value> = copies.into_iter().map(|mut r| r.remove(0)).collect();
    assert_eq!(
        copies,
        ["copy3:three", "y1:one", "y2:two", "z1:one", "z2:two"].map(Value::from)
    );
}

/// A row with a null in its key refuses a statement that would pass it on or return it, not
/// one that passes on only what it made.
#[test]
fn a_null_in_a_key_refuses_only_what_would_read_it() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE c(k1 TEXT, k2 INTEGER, PRIMARY KEY (k1, k2));
         INSERT INTO c VALUES (NULL, 1)",
    )
    .unwrap();
    db.cypher(
        "CREATE (n:c {k1: 'new', k2: 3}) WITH n CREATE (:c {k1: 'copy', k2: n.k2})",
        &[],
    )
    .unwrap();
    // what an earlier part made is still what the statement made, under another name too
    db.cypher(
        "CREATE (n:c {k1: 'm', k2: 4}) WITH n AS m CREATE (:c {k1: 'n', k2: m.k2}) \
         WITH m AS o CREATE (:c {k1: 'o', k2: o.k2}) RETURN o.k2",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (n:c {k1: 'p', k2: 6}) WITH n RETURN n.k2", &[])
        .unwrap();
    for query in [
        "MATCH (n:c {k2: 1}) CREATE (:c {k1: 'a', k2: 1}) WITH n CREATE (:c {k1: 'b', k2: n.k2})",
        "CREATE (:c {k1: 'a', k2: 5}) WITH 1 AS one MATCH (n:c {k2: 1}) \
         CREATE (:c {k1: 'b', k2: one}) RETURN n.k2",
    ] {
        match db.cypher(query, &[]) {
            Err(Error::Refused { fix, .. }) => assert!(fix.contains("is null"), "{fix}"),
            other => panic!("{query}: {other:?}"),
        }
    }
}

/// A node is read again by its key in the part after a `WITH`: a key that nothing keeps
/// unique would give a row for each node that shares it, and so write too often.
#[test]
fn a_node_whose_key_nothing_keeps_unique_does_not_pass_a_with_after_a_write() {
    let declared = Mapping {
        nodes: vec![
            node(
                "t",
                "t",
                "k",
                &[("k", ValueType::String), ("x", ValueType::Integer)],
            ),
            node(
                "log",
                "log",
                "id",
                &[("id", ValueType::Integer), ("x", ValueType::Integer)],
            ),
        ],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(declared)).unwrap();
    db.execute_batch(
        "CREATE TABLE t(k TEXT, x INTEGER);
         CREATE TABLE log(id INTEGER PRIMARY KEY, x INTEGER);
         INSERT INTO t VALUES ('a', 1), ('a', 2)",
    )
    .unwrap();
    let query = "MATCH (n:t) CREATE (:log) WITH n CREATE (:log {x: n.x})";
    match db.cypher(query, &[]) {
        Err(Error::Refused { fix, .. }) => assert!(fix.contains("unique"), "{fix}"),
        other => panic!("{query}: {other:?}, {:?}", count(&db, "log")),
    }
    assert_eq!(count(&db, "log"), Value::from(0));
}

/// What an OPTIONAL MATCH did not find is still null after a write, also where its key has
/// several columns, and it has no type.
#[test]
fn a_node_or_relationship_that_was_not_found_passes_on_as_null() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE p(id INT64 PRIMARY KEY, x INT64);
         CREATE NODE TABLE c(k1 STRING, k2 INT64, PRIMARY KEY (k1, k2));
         CREATE REL TABLE knows(FROM p TO p);
         INSERT INTO p VALUES (1, 0)",
    )
    .unwrap();
    let null = vec![Value::Null, Value::from(true), Value::Null, Value::Null];
    for query in [
        "MATCH (a:p) OPTIONAL MATCH (n:c {k1: 'none'}) SET a.x = 1 WITH n \
         RETURN n, n IS NULL AS missing, labels(n) AS l, n.k2 AS k",
        "MATCH (a:p) SET a.x = 1 WITH a OPTIONAL MATCH (n:c {k1: 'none'}) SET a.x = 2 \
         RETURN n, n IS NULL AS missing, labels(n) AS l, n.k2 AS k",
        "MATCH (a:p) OPTIONAL MATCH (a)-[r:knows]->() SET a.x = 1 WITH r \
         RETURN r, r IS NULL AS missing, type(r) AS t, r.id AS k",
    ] {
        let rows = db.cypher(query, &[]).unwrap();
        assert_eq!(rows.to_values(), vec![null.clone()], "{query}");
    }
}

/// The temporary tables of a statement that goes on after a write keep one set of columns, so
/// that running it again changes no schema.
#[test]
fn a_second_run_of_a_statement_that_goes_on_after_a_write_changes_no_schema() {
    let (_file, db) = database();
    let version = |db: &Database| {
        let block = db.begin().unwrap();
        let seen = block
            .query("PRAGMA temp.schema_version", &[])
            .unwrap()
            .to_values();
        block.rollback().unwrap();
        seen
    };
    let query = "CREATE (a:note {body: 'a'}) WITH a CREATE (b:note {body: a.body + 'b'}) \
                 WITH a, b CREATE (:note {body: b.body + 'c'}) RETURN a.body AS a, b.body AS b";
    db.cypher(query, &[]).unwrap();
    let first = version(&db);
    let rows = db.cypher(query, &[]).unwrap();
    assert_eq!(
        rows.to_values(),
        vec![vec![Value::from("a"), Value::from("ab")]]
    );
    assert_eq!(version(&db), first);
}

/// A parameter passes a `WITH` after a write as the type of its value allows.
#[test]
fn a_parameter_passes_a_with_after_a_write_by_the_type_of_its_value() {
    let (_file, db) = database();
    let query = "CREATE (:note {body: 'a'}) WITH $name AS name CREATE (:note {body: name})";
    db.cypher(query, &[("name", Value::from("x"))]).unwrap();
    assert_eq!(count(&db, "note"), Value::from(2));
    let map = Value::Map([("a".to_owned(), Value::from(1))].into());
    match db.cypher(query, &[("name", map)]) {
        Err(Error::Refused { feature, .. }) => assert_eq!(feature, "write.multipart"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_held_table_is_kept_between_calls_and_made_again_when_it_has_to_be() {
    let (_file, db) = database();
    // the writer's own temp schema, which a block reads
    let held = |db: &Database, sql: &str| {
        let block = db.begin().unwrap();
        let seen = block.query(sql, &[]).unwrap().to_values();
        block.rollback().unwrap();
        seen
    };
    let tables = "SELECT count(*) FROM temp.sqlite_schema WHERE name = 'humemdb_held'";
    let one = vec![vec![Value::from(1)]];
    // a call that a rollback takes back, creation of the table included
    let undone: Result<(), Error> = db.transaction(|tx| {
        tx.cypher("CREATE (:note {body: 'gone'})", &[])?;
        Err(Error::Rollback("give up".into()))
    });
    assert!(undone.is_err());
    assert_eq!(count(&db, "note"), Value::from(0));
    // statements of two shapes take turns on the one table, which stays one
    for body in ["a", "b", "c"] {
        db.cypher("CREATE (:note {body: $body})", &[("body", body.into())])
            .unwrap();
        db.cypher(
            "CREATE (n:note {body: $body}) RETURN count(*) AS c",
            &[("body", format!("{body}2").into())],
        )
        .unwrap();
    }
    assert_eq!(count(&db, "note"), Value::from(6));
    assert_eq!(held(&db, tables), one);
    // a failure in the middle of a statement leaves the table empty for the next call
    db.execute_batch("CREATE UNIQUE INDEX note_body ON note(body)")
        .unwrap();
    assert!(db.cypher("CREATE (:note {body: 'a'})", &[]).is_err());
    db.cypher("CREATE (:note {body: 'fresh'})", &[]).unwrap();
    assert_eq!(
        held(&db, "SELECT count(*) FROM temp.humemdb_held"),
        vec![vec![Value::from(0)]]
    );
    assert_eq!(held(&db, tables), one);
    // a trigger of the caller's on the kept table would skip its delete: the table is made again
    db.execute_batch(
        "CREATE TEMP TRIGGER keep_rows BEFORE DELETE ON humemdb_held BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    db.cypher("CREATE (:note {body: 'after trigger'})", &[])
        .unwrap();
    assert_eq!(
        held(
            &db,
            "SELECT count(*) FROM temp.sqlite_schema WHERE type = 'trigger'"
        ),
        vec![vec![Value::from(0)]]
    );
    assert_eq!(
        held(&db, "SELECT count(*) FROM temp.humemdb_held"),
        vec![vec![Value::from(0)]]
    );
    // SQLite keeps the name as the caller spelled it in `ON`: an upper-case one is found too
    db.execute_batch(
        "CREATE TEMP TRIGGER keep_rows BEFORE DELETE ON HUMEMDB_HELD BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    db.cypher("CREATE (:note {body: 'after upper-case trigger'})", &[])
        .unwrap();
    assert_eq!(
        held(
            &db,
            "SELECT count(*) FROM temp.sqlite_schema WHERE type = 'trigger'"
        ),
        vec![vec![Value::from(0)]]
    );
    assert_eq!(
        held(&db, "SELECT count(*) FROM temp.humemdb_held"),
        vec![vec![Value::from(0)]]
    );
}

#[test]
fn a_deferred_foreign_key_and_a_rollback_of_the_table_end_the_transaction() {
    let (_file, db) = database();
    db.execute_batch(
        "CREATE TABLE log(id INTEGER PRIMARY KEY, city INTEGER REFERENCES city(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER logged AFTER INSERT ON note WHEN new.body = 'late' BEGIN INSERT INTO log(city) VALUES (99); END;
         CREATE TRIGGER stop AFTER INSERT ON note WHEN new.body = 'stop' BEGIN SELECT RAISE(ROLLBACK, 'stopped'); END;",
    )
    .unwrap();
    match db.cypher("CREATE (:note {body: 'late'})", &[]) {
        Err(Error::Statement { code, .. }) => {
            assert!(code.ends_with("ConstraintValidationFailed"), "{code}")
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(count(&db, "note"), Value::from(0));
    assert!(db.cypher("CREATE (:note {body: 'stop'})", &[]).is_err());
    let ended: Result<(), Error> = db.transaction(|tx| {
        tx.cypher("CREATE (:note {body: 'first'})", &[])?;
        assert!(tx.cypher("CREATE (:note {body: 'stop'})", &[]).is_err());
        assert!(!tx.is_open());
        Ok(())
    });
    assert!(matches!(ended, Err(Error::Rollback(_))), "{ended:?}");
    assert_eq!(count(&db, "note"), Value::from(0));
    db.cypher("CREATE (:note {body: 'works'})", &[]).unwrap();
    assert_eq!(count(&db, "note"), Value::from(1));
}

#[test]
fn a_write_waits_for_another_writer_of_the_file_and_changes_nothing() {
    let (file, db) = database();
    let other = rusqlite::Connection::open(&file.0).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    match db.cypher("CREATE (:note {body: 'busy'})", &[]) {
        Err(Error::Sqlite(e)) => assert!(e.to_string().contains("locked"), "{e}"),
        other => panic!("{other:?}"),
    }
    other.execute_batch("ROLLBACK").unwrap();
    assert_eq!(count(&db, "note"), Value::from(0));
}

#[test]
fn what_a_table_cannot_hold_as_neo4j_would_is_refused() {
    let (_file, db) = database();
    // known when the statement compiles
    for (query, names) in [
        ("CREATE ({body: 'x'})", "(:note)"),
        ("CREATE (:nothing {id: 1})", "CREATE NODE TABLE"),
        ("CREATE (:note {colour: 'red'})", "ALTER TABLE"),
        ("CREATE (:person {score: 1})", "toFloat()"),
        ("CREATE (:note {loose: true})", "declare"),
        (
            "CREATE (a:note {body: 'x'}) CREATE (:note {id: a.id + 1})",
            "same statement",
        ),
        ("UNWIND [true, 1] AS x CREATE (:person {age: x})", ""),
        (
            "UNWIND [{b: true}] AS row CREATE (:note {body: row.b})",
            "type",
        ),
        (
            "MATCH (n:note) CREATE (:note {body: toUpper(n.loose)})",
            "type",
        ),
    ] {
        match db.cypher(query, &[]) {
            Err(Error::Refused { fix, .. }) => assert!(fix.contains(names), "{query}: {fix}"),
            Ok(rows) => panic!("{query}: wrote {rows:?}"),
            Err(e) => assert!(names.is_empty(), "{query}: {e}"),
        }
    }
    // checked while it runs: a column may hold another type than it declares
    db.execute(
        "INSERT INTO note(id, body, loose) VALUES (7, 'x', 'text')",
        &[],
    )
    .unwrap();
    let fix = refused(
        &db,
        "MATCH (n:note) CREATE (:person {id: 1, name: n.body, age: n.loose})",
        &[],
    );
    assert!(fix.contains("integer"), "{fix}");
    db.cypher(
        "MATCH (n:note) CREATE (:person {id: 1, name: n.loose}) ",
        &[],
    )
    .unwrap();
    // a value that the column would convert is read back, and refused
    db.execute("CREATE TABLE odd(id INTEGER PRIMARY KEY, code STRING)", &[])
        .unwrap();
    let declared = Mapping {
        nodes: vec![NodeSource {
            labels: vec!["odd".into()],
            table: "odd".into(),
            key: vec!["id".into()],
            properties: vec![Property {
                name: "code".into(),
                column: "code".into(),
                value_type: ValueType::String,
            }],
        }],
        ..Mapping::default()
    };
    let odd = Database::open_in_memory_with(Options::with_mapping(declared)).unwrap();
    odd.execute("CREATE TABLE odd(id INTEGER PRIMARY KEY, code STRING)", &[])
        .unwrap();
    refused(&odd, "CREATE (:odd {code: '007'})", &[]);
    assert_eq!(count(&odd, "odd"), Value::from(0));
    odd.cypher("CREATE (:odd {code: 'x007'})", &[]).unwrap();
}

#[test]
fn a_write_that_would_make_a_relationship_or_lose_a_node_is_refused() {
    let (_file, db) = database();
    // a row that already refers to the key, written while foreign keys were off
    db.execute("PRAGMA foreign_keys = OFF", &[]).unwrap();
    db.execute(
        "INSERT INTO person(id, name, city_id) VALUES (1, 'Ada', 9)",
        &[],
    )
    .unwrap();
    let fix = refused(&db, "CREATE (:city {id: 9, name: 'Delft'})", &[]);
    assert!(fix.contains("already refers"), "{fix}");
    assert_eq!(count(&db, "city"), Value::from(0));
    db.execute("PRAGMA foreign_keys = ON", &[]).unwrap();
    // a default of a relationship column
    db.execute_batch(
        "CREATE TABLE pet(id INTEGER PRIMARY KEY, city_id INTEGER DEFAULT 1 REFERENCES city(id))",
    )
    .unwrap();
    let fix = refused(&db, "CREATE (:pet {id: 1})", &[]);
    assert!(fix.contains("relationship"), "{fix}");
    // a trigger that fills a relationship column
    db.execute_batch(
        "CREATE TRIGGER homed AFTER INSERT ON person WHEN new.name = 'Bo' \
         BEGIN UPDATE person SET city_id = 1 WHERE id = new.id; END;
         INSERT INTO city(id, name) VALUES (1, 'Leiden')",
    )
    .unwrap();
    refused(&db, "CREATE (:person {id: 2, name: 'Bo'})", &[]);
    assert_eq!(count(&db, "person"), Value::from(1));
    // a trigger that removes the row before, whose rowid the next insert takes again
    db.execute_batch("CREATE TRIGGER last_only BEFORE INSERT ON note BEGIN DELETE FROM note; END")
        .unwrap();
    refused(&db, "UNWIND [1, 2] AS i CREATE (:note {body: 'same'})", &[]);
    assert_eq!(count(&db, "note"), Value::from(0));
    // a temporary table that would take the reads
    db.execute(
        "CREATE TEMP TABLE city(id INTEGER PRIMARY KEY, name TEXT)",
        &[],
    )
    .unwrap();
    let fix = refused(&db, "CREATE (:city {id: 2, name: 'Gouda'})", &[]);
    assert!(fix.contains("temporary"), "{fix}");
}

#[test]
fn a_float_in_a_list_that_sql_builds_keeps_its_value() {
    let property = |name: &str, value_type| Property {
        name: name.into(),
        column: name.into(),
        value_type,
    };
    let declared = Mapping {
        nodes: vec![NodeSource {
            labels: vec!["Doc".into()],
            table: "doc".into(),
            key: vec!["id".into()],
            properties: vec![
                property("id", ValueType::Integer),
                property("v", ValueType::Json),
            ],
        }],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(declared)).unwrap();
    db.execute("CREATE TABLE doc(id INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    let values = [("a", 0.1.into()), ("b", 0.2.into())];
    let rows = db
        .cypher(
            "WITH $a + $b AS x CREATE (d:Doc {id: 1, v: [x, 1.0e300, $a]}) RETURN d.v AS v",
            &values,
        )
        .unwrap();
    assert_eq!(
        rows.to_values(),
        vec![vec![Value::List(vec![
            (0.1 + 0.2).into(),
            1.0e300.into(),
            0.1.into()
        ])]]
    );
}

#[test]
fn a_rolled_back_write_leaves_the_vector_index_as_it_was() {
    let property = |name: &str, value_type| Property {
        name: name.into(),
        column: name.into(),
        value_type,
    };
    let declared = Mapping {
        nodes: vec![NodeSource {
            labels: vec!["Doc".into()],
            table: "doc".into(),
            key: vec!["id".into()],
            properties: vec![
                property("id", ValueType::Integer),
                property("v", ValueType::Json),
            ],
        }],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(declared)).unwrap();
    db.execute("CREATE TABLE doc(id INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX doc_v IF NOT EXISTS FOR (d:Doc) ON d.v \
         OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    let vector = [("v", Value::List(vec![1.0.into(), 0.0.into()]))];
    let found = || {
        db.cypher(
            "CALL db.index.vector.queryNodes('doc_v', 5, $v) YIELD node RETURN node.id",
            &vector,
        )
        .unwrap()
        .to_values()
        .len()
    };
    assert!(
        db.cypher("UNWIND [1, 1] AS i CREATE (:Doc {id: i, v: $v})", &vector)
            .is_err()
    );
    assert_eq!(found(), 0);
    let rows = db
        .cypher("CREATE (d:Doc {id: 2, v: $v}) RETURN d.v AS v", &vector)
        .unwrap();
    assert_eq!(rows.to_values(), vec![vec![vector[0].1.clone()]]);
    // HumemDB's own triggers are not named
    assert!(rows.notices.is_empty(), "{:?}", rows.notices);
    assert_eq!(found(), 1);
    refused(&db, "CREATE (:Doc {id: 3, v: [1, 'a']})", &[]);
}

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

#[test]
fn a_value_read_under_a_key_of_a_map_arrives_as_it_was_passed() {
    let (_file, db) = database();
    // floats of any bit pattern, which SQLite reads from JSON text
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut floats = vec![0.1 + 0.2, f64::MAX, f64::MIN_POSITIVE, 5e-324, 1e23, 2.0];
    while floats.len() < 20_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let f = f64::from_bits(state);
        if f.is_finite() {
            floats.push(f);
        }
    }
    let rows = Value::List(
        floats
            .iter()
            .enumerate()
            .map(|(i, f)| map(&[("id", (i as i64).into()), ("score", (*f).into())]))
            .collect(),
    );
    db.cypher(
        "UNWIND $rows AS row CREATE (:person {id: row.id, score: row.score})",
        &[("rows", rows)],
    )
    .unwrap();
    let stored = db
        .query("SELECT score FROM person ORDER BY id", &[])
        .unwrap()
        .to_values();
    assert_eq!(stored.len(), floats.len());
    let changed: Vec<(f64, &Value)> = floats
        .iter()
        .zip(&stored)
        .filter(|(f, row)| !matches!(&row[0], Value::Real(s) if s == *f))
        .map(|(f, row)| (*f, &row[0]))
        .collect();
    assert!(
        changed.is_empty(),
        "{} changed: {:?}",
        changed.len(),
        &changed[..changed.len().min(5)]
    );
    // text with a NUL and with characters that JSON escapes, and the ends of the integers
    let text = "a\u{0}b \"c\" \\ \n \u{1} é 😀 [1]";
    let row = map(&[
        ("id", i64::MIN.into()),
        ("name", text.into()),
        ("age", i64::MAX.into()),
    ]);
    let query = "WITH $row AS m CREATE (p:person {id: m.id, name: m['name'], age: m.age}) \
                 RETURN p.name AS name";
    let rows = db.cypher(query, &[("row", row)]).unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::from(text)]]);
    let got = db
        .query(
            &format!("SELECT name, age FROM person WHERE id = {}", i64::MIN),
            &[],
        )
        .unwrap();
    assert_eq!(got.to_values(), vec![vec![text.into(), i64::MAX.into()]]);
    // a missing key and a null set nothing, so the default applies; an untyped column keeps
    // the type
    let rows = Value::List(vec![
        map(&[("loose", 2.0.into())]),
        map(&[("loose", 2.into()), ("made", Value::Null)]),
        map(&[("loose", "2".into()), ("made", "then".into())]),
        Value::Null,
    ]);
    let done = db
        .cypher(
            "UNWIND $rows AS row CREATE (n:note {loose: row.loose, made: row.made}) \
             RETURN n.loose AS loose, n.made AS made",
            &[("rows", rows)],
        )
        .unwrap();
    assert_eq!(
        done.to_values(),
        vec![
            vec![2.0.into(), "today".into()],
            vec![2.into(), "today".into()],
            vec!["2".into(), "then".into()],
            vec![Value::Null, "today".into()],
        ]
    );
    assert_eq!(done.counters.unwrap().properties_set, 4);
    // an empty batch writes nothing
    let none = db
        .cypher(
            "UNWIND $rows AS row CREATE (:note {body: row.body})",
            &[("rows", Value::List(Vec::new()))],
        )
        .unwrap();
    assert_eq!(none.counters, Some(Counters::default()));
}

#[test]
fn a_value_under_a_key_that_a_column_would_change_is_refused() {
    // declared, since a column's SQL type names no list and no date
    let table = |name: &str, columns: &[(&str, ValueType)]| NodeSource {
        labels: vec![name.into()],
        table: name.into(),
        key: vec!["id".into()],
        properties: columns
            .iter()
            .map(|(column, value_type)| Property {
                name: (*column).into(),
                column: (*column).into(),
                value_type: *value_type,
            })
            .collect(),
    };
    let declared = Mapping {
        nodes: vec![
            table(
                "person",
                &[
                    ("name", ValueType::String),
                    ("age", ValueType::Integer),
                    ("score", ValueType::Float),
                ],
            ),
            table(
                "note",
                &[("body", ValueType::String), ("loose", ValueType::Any)],
            ),
            table(
                "flag",
                &[
                    ("raised", ValueType::Boolean),
                    ("tags", ValueType::Json),
                    ("day", ValueType::Date),
                ],
            ),
        ],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(declared)).unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, score REAL);
         CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT, loose);
         CREATE TABLE flag(id INTEGER PRIMARY KEY, raised BOOLEAN, tags TEXT, day TEXT)",
    )
    .unwrap();
    let batch = |label: &str, property: &str| {
        format!("UNWIND $rows AS row CREATE (:{label} {{{property}: row.v}})")
    };
    let rows = |v: Value| [("rows", Value::List(vec![map(&[("v", v)])]))];
    let date = || Value::Date("2026-01-31".into());
    let when = || Value::DateTime("2026-01-31T09:30:00+01:00".into());
    let list = |items: Vec<Value>| Value::List(items);
    for (label, property, value) in [
        ("person", "age", Value::from(true)),
        ("person", "age", "30".into()),
        ("person", "age", 30.0.into()),
        ("person", "age", list(vec![30.into()])),
        ("person", "score", 1.into()),
        ("person", "name", 1.into()),
        ("person", "name", false.into()),
        ("person", "name", list(vec!["a".into()])),
        ("person", "name", date()),
        ("person", "name", when()),
        ("note", "loose", true.into()),
        ("note", "loose", list(vec![1.into()])),
        ("note", "loose", Value::Blob(vec![1])),
        ("note", "loose", date()),
        ("flag", "raised", 1.into()),
        ("flag", "raised", "true".into()),
        ("flag", "tags", "[1]".into()),
        ("flag", "tags", Value::Blob(vec![1])),
        ("flag", "tags", list(vec![date()])),
        ("flag", "tags", list(vec![1.into(), "a".into()])),
        ("flag", "tags", list(vec![Value::Null])),
        ("flag", "day", date()),
        ("flag", "day", "2026-01-31".into()),
    ] {
        let fix = refused(&db, &batch(label, property), &rows(value.clone()));
        assert!(!fix.is_empty(), "{label}.{property}: {value:?}");
    }
    // a map is Neo4j's TypeError
    match db.cypher(&batch("person", "name"), &rows(map(&[("a", 1.into())]))) {
        Err(Error::Statement { code, .. }) => assert!(code.ends_with("TypeError"), "{code}"),
        other => panic!("{other:?}"),
    }
    // a parameter that is not what the statement reads, and keys that a path may not find
    for (query, value) in [
        (
            batch("note", "body"),
            list(vec![map(&[("v", "x".into())]), 1.into()]),
        ),
        (
            batch("note", "body"),
            list(vec![map(&[("v", "x".into())]), r#"{"v": "x"}"#.into()]),
        ),
        (
            "CREATE (:note {body: $rows.v.w})".to_owned(),
            map(&[("v", r#"{"w": "x"}"#.into())]),
        ),
        (
            "CREATE (:note {body: $rows.`a\\b`})".to_owned(),
            map(&[("a\\b", "x".into())]),
        ),
        (
            "UNWIND $rows AS row WITH row.v AS v CREATE (:note {body: v})".to_owned(),
            list(vec![map(&[("v", "x".into())])]),
        ),
    ] {
        match db.cypher(&query, &[("rows", value)]) {
            Err(Error::Refused { .. }) => {}
            other => panic!("{query}: {other:?}"),
        }
    }
    // one bad row, and no row is written
    let two = list(vec![map(&[("v", "x".into())]), map(&[("v", 2.into())])]);
    refused(&db, &batch("note", "body"), &[("rows", two)]);
    for table in ["person", "note", "flag"] {
        assert_eq!(count(&db, table), Value::from(0), "{table}");
    }
    // what the columns do take
    db.cypher(
        "UNWIND $rows AS row CREATE (:flag {raised: row.raised, tags: row.tags})",
        &[(
            "rows",
            list(vec![map(&[
                ("raised", true.into()),
                ("tags", list(vec!["a".into(), "b".into()])),
                ("unread", date()),
            ])]),
        )],
    )
    .unwrap();
    let got = db.query("SELECT raised, tags FROM flag", &[]).unwrap();
    assert_eq!(got.to_values(), vec![vec![1.into(), r#"["a","b"]"#.into()]]);
}

fn people() -> (TempFile, Database) {
    let (file, db) = database();
    db.execute_batch(
        "INSERT INTO city VALUES (1, 'Delft'), (2, 'Gouda');
         INSERT INTO person(id, name, age, score, city_id) VALUES (1, 'a', 1, 1.5, 1), (2, 'b', 2, 2.5, 2), (3, 'c', NULL, NULL, NULL)",
    )
    .unwrap();
    (file, db)
}

fn everyone(db: &Database) -> Vec<Vec<Value>> {
    db.query("SELECT * FROM person ORDER BY id", &[])
        .unwrap()
        .to_values()
}

#[test]
fn a_set_reads_the_values_of_its_moment_and_counts_as_neo4j_does() {
    let (_file, db) = people();
    let rows = db
        .cypher(
            "MATCH (p:person) WHERE p.id < 3 SET p.age = p.age + 10, p.score = toFloat(p.age) \
             REMOVE p.name RETURN p.age AS age, p.score AS score, p.name AS name ORDER BY age",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows.to_values(),
        vec![
            vec![11.into(), 11.0.into(), Value::Null],
            vec![12.into(), 12.0.into(), Value::Null],
        ]
    );
    assert_eq!(rows.counters.unwrap().properties_set, 6);
    // a map is read in full before it is written; what is absent and null is not counted
    let done = db
        .cypher(
            "MATCH (p:person {id: 3}) SET p += {age: coalesce(p.age, 7), score: null, name: null} \
             RETURN p.age AS age",
            &[],
        )
        .unwrap();
    assert_eq!(done.to_values(), vec![vec![Value::from(7)]]);
    // Neo4j counts each key of a map, a null for an absent property too
    assert_eq!(done.counters.unwrap().properties_set, 3);
    // an OPTIONAL MATCH without a match changes nothing
    let none = db
        .cypher(
            "OPTIONAL MATCH (p:person {id: 9}) SET p.age = 1 / $zero",
            &[("zero", 0.into())],
        )
        .unwrap();
    assert_eq!(none.counters, Some(Counters::default()));
}

#[test]
fn a_set_that_could_leave_another_graph_than_neo4j_is_refused_and_changes_nothing() {
    let (_file, db) = people();
    let before = everyone(&db);
    let one = |entries: &[(&str, Value)]| [("m", map(entries))];
    for (query, params) in [
        // a key, a relationship column, a column that is no property
        ("MATCH (p:person {id: 1}) SET p.id = 5", vec![]),
        ("MATCH (p:person {id: 1}) SET p.colour = 'red'", vec![]),
        ("MATCH (c:city {id: 1}) REMOVE c.name", vec![]),
        ("MATCH (p:person {id: 1}) SET p = {name: 'x'}", vec![]),
        (
            "MATCH (p:person {id: 1}) SET p += $m",
            one(&[("id", 5.into())]).to_vec(),
        ),
        (
            "MATCH (p:person {id: 1}) SET p += $m",
            one(&[("id", true.into())]).to_vec(),
        ),
        (
            "MATCH (p:person {id: 1}) SET p += $m",
            one(&[("colour", "red".into())]).to_vec(),
        ),
        (
            "MATCH (p:person {id: 1}) SET p += $m",
            one(&[("score", 1.into())]).to_vec(),
        ),
        (
            "MATCH (p:person {id: 1}) SET p += $m",
            one(&[("name", Value::Date("2026-01-31".into()))]).to_vec(),
        ),
        (
            "MATCH (p:person {id: 1}) SET p += $m.inner",
            one(&[("inner", "{\"age\": 5}".into())]).to_vec(),
        ),
        (
            "MATCH (p:person {id: 1}) SET p += $m.inner",
            one(&[]).to_vec(),
        ),
        // the order of the rows would decide
        (
            "MATCH (p:person), (c:city) WHERE p.id = 1 SET p.age = c.id",
            vec![],
        ),
        (
            "MATCH (a:person), (b:person) WHERE b.id = a.id + 1 SET a.age = b.age",
            vec![],
        ),
        (
            "UNWIND [1, 2] AS x MATCH (p:person {id: 1}) SET p.age = p.age + x",
            vec![],
        ),
    ] {
        match db.cypher(query, &params) {
            Err(Error::Refused { .. }) => {}
            other => panic!("{query}: {other:?}"),
        }
        assert_eq!(everyone(&db), before, "{query}");
    }
    // a failure on the last row undoes the rows before it
    assert!(
        db.cypher(
            "MATCH (p:person) WITH p ORDER BY p.id SET p.age = 10 / (p.id - 3)",
            &[]
        )
        .is_err()
    );
    assert_eq!(everyone(&db), before);
    // a column that a foreign key references, also from a table that is not matched
    db.execute_batch("CREATE TABLE fan(idol TEXT REFERENCES city(name) ON UPDATE CASCADE)")
        .unwrap();
    match db.cypher("MATCH (c:city {id: 1}) SET c.name = 'x'", &[]) {
        Err(Error::Refused { fix, .. }) => assert!(fix.contains("foreign key"), "{fix}"),
        other => panic!("{other:?}"),
    }
    // a trigger that skips the update, and one that changes a row written before
    db.execute_batch(
        "CREATE TRIGGER skip BEFORE UPDATE OF score ON person BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    assert!(
        db.cypher("MATCH (p:person {id: 1}) SET p.score = 9.0", &[])
            .is_err()
    );
    db.execute_batch(
        "DROP TRIGGER skip;
         CREATE TRIGGER undo AFTER UPDATE OF age ON person WHEN NEW.id = 2 \
         BEGIN UPDATE person SET age = 0 WHERE id = 1; END",
    )
    .unwrap();
    assert!(
        db.cypher("MATCH (p:person) WITH p ORDER BY p.id SET p.age = 50", &[])
            .is_err()
    );
    assert_eq!(everyone(&db), before);
}

/// Two people who know one another and live in cities, and a pet that must have an owner.
fn town() -> (TempFile, Database) {
    let (file, db) = database();
    db.execute_batch(
        "CREATE TABLE town(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE folk(id INTEGER PRIMARY KEY, name TEXT, home INTEGER REFERENCES town(id));
         CREATE TABLE pals(a INTEGER NOT NULL REFERENCES folk(id), b INTEGER NOT NULL REFERENCES folk(id), PRIMARY KEY (a, b));
         CREATE TABLE pet(id INTEGER PRIMARY KEY, owner INTEGER NOT NULL REFERENCES folk(id));
         INSERT INTO town VALUES (1, 'Delft'), (2, 'Gouda');
         INSERT INTO folk VALUES (1, 'Ada', 1), (2, 'Bo', 1), (3, 'Cy', NULL);
         INSERT INTO pals VALUES (1, 2), (2, 1), (3, 3);
         INSERT INTO pet VALUES (1, 2)",
    )
    .unwrap();
    (file, db)
}

fn contents(db: &Database) -> Vec<Vec<Vec<Value>>> {
    ["town", "folk", "pals", "pet"]
        .iter()
        .map(|t| {
            db.query(&format!("SELECT * FROM {t} ORDER BY 1, 2"), &[])
                .unwrap()
                .to_values()
        })
        .collect()
}

/// The fix of a refused delete.
fn kept(db: &Database, query: &str) -> String {
    match db.cypher(query, &[]) {
        Err(Error::Refused { fix, .. }) => fix,
        other => panic!("{query}: expected a refusal, got {other:?}"),
    }
}

fn deleted(rows: &Rows) -> (u64, u64) {
    let c = rows.counters.unwrap();
    (c.nodes_deleted, c.relationships_deleted)
}

#[test]
fn a_delete_counts_each_node_and_relationship_once() {
    let (_file, db) = town();
    // both directions of an undirected match, and the relationship of a node to itself
    let done = db
        .cypher("MATCH (:folk)-[r:pals]-(:folk) DELETE r, r", &[])
        .unwrap();
    assert_eq!(deleted(&done), (0, 3));
    // the relationships of a foreign key become null, and the node column that shows them is named
    let done = db
        .cypher(
            "MATCH (f:folk)-[:home]->(t:town {id: 1}) DETACH DELETE t RETURN count(t) AS towns, count(f) AS folk",
            &[],
        )
        .unwrap();
    assert_eq!(done.to_values(), vec![vec![Value::from(2), Value::from(2)]]);
    assert_eq!(deleted(&done), (1, 2));
    assert!(
        done.notices.iter().any(|n| n.contains("column home")),
        "{:?}",
        done.notices
    );
    assert_eq!(
        db.query("SELECT count(home) FROM folk", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::from(0)]]
    );
    // a row that goes keeps the column it requires: the pet and its owner leave together
    let done = db
        .cypher("MATCH (p:pet)-[o:owner]->(f:folk) DELETE o, p, f", &[])
        .unwrap();
    assert_eq!(deleted(&done), (2, 1));
    // nothing to delete
    let none = db
        .cypher("OPTIONAL MATCH (f:folk {id: 9}) DETACH DELETE f", &[])
        .unwrap();
    assert_eq!(none.counters, Some(Counters::default()));
}

#[test]
fn a_node_that_keeps_a_relationship_is_not_deleted() {
    let (_file, db) = town();
    let before = contents(&db);
    for query in [
        "MATCH (f:folk {id: 1}) DELETE f",
        // its own foreign key is a relationship too
        "MATCH (f:folk {id: 1})-[r:pals]-() DELETE r, f",
        "MATCH (t:town {id: 1}) DELETE t",
        "MATCH (a:folk {id: 1})-[r:pals]->(:folk {id: 2}) DELETE a, r",
    ] {
        match db.cypher(query, &[]) {
            Err(Error::Statement { code, .. }) => {
                assert!(code.ends_with("ConstraintValidationFailed"), "{code}")
            }
            other => panic!("{query}: {other:?}"),
        }
        assert_eq!(contents(&db), before, "{query}");
    }
    // relationships first or after, in one statement
    db.cypher("MATCH (f:folk {id: 3})-[r:pals]->() DELETE f DELETE r", &[])
        .unwrap();
    // in a block the statement is refused, since Neo4j would wait for the commit
    let block: Result<(), Error> = db.transaction(|tx| {
        match tx.cypher("MATCH (t:town {id: 1}) DELETE t", &[]) {
            Err(Error::Refused { feature, fix }) => {
                assert_eq!(feature, "write.delete");
                assert!(fix.contains("commit"), "{fix}");
            }
            other => panic!("{other:?}"),
        }
        tx.cypher("MATCH (t:town {id: 2}) DELETE t", &[])?;
        Ok(())
    });
    block.unwrap();
    assert_eq!(count(&db, "town"), Value::from(1));
}

#[test]
fn a_delete_that_the_schema_would_change_is_refused_and_changes_nothing() {
    let (_file, db) = town();
    let unchanged = |query: &str, part: &str| {
        let before = contents(&db);
        let fix = kept(&db, query);
        assert!(fix.contains(part), "{query}: {fix}");
        assert_eq!(contents(&db), before, "{query}");
    };
    // the pet must keep an owner
    unchanged("MATCH (f:folk {id: 2}) DETACH DELETE f", "NOT NULL");
    // a trigger that skips the delete
    db.execute_batch(
        "CREATE TRIGGER stay BEFORE DELETE ON town WHEN old.id = 2 BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    unchanged("MATCH (t:town {id: 2}) DELETE t", "trigger");
    // a trigger that makes a relationship to the node that goes
    db.execute("DROP TRIGGER stay", &[]).unwrap();
    db.execute("PRAGMA foreign_keys = OFF", &[]).unwrap();
    db.execute_batch(
        "CREATE TRIGGER back AFTER DELETE ON town BEGIN UPDATE folk SET home = old.id WHERE id = 3; END",
    )
    .unwrap();
    unchanged("MATCH (t:town {id: 2}) DELETE t", "refers to a node");
    // a row that refers to the node without being a relationship, since its other end is gone
    db.execute("DROP TRIGGER back", &[]).unwrap();
    db.execute("INSERT INTO pals VALUES (1, 99)", &[]).unwrap();
    unchanged("MATCH (f:folk {id: 1}) DETACH DELETE f", "still refers");
    db.execute("DELETE FROM pals WHERE b = 99", &[]).unwrap();
    db.execute("PRAGMA foreign_keys = ON", &[]).unwrap();
    // a variable that was deleted is read inside count() only
    for query in [
        "MATCH (f:folk {id: 3}) DETACH DELETE f RETURN f.name AS name",
        "MATCH (f:folk {id: 3}) DETACH DELETE f RETURN f",
        "MATCH ()-[r:pals]->() DELETE r RETURN endNode(r) AS e",
        "MATCH (f:folk {id: 3}) DETACH DELETE f SET f.name = 'x'",
        "MATCH (f:folk {id: 3}) SET f.name = 'x' DETACH DELETE f",
        "MATCH (a:folk {id: 3}), (b:folk {id: 3}) DETACH DELETE a RETURN b.name AS name",
    ] {
        let before = contents(&db);
        kept(&db, query);
        assert_eq!(contents(&db), before, "{query}");
    }
    // an action on a table outside the graph (this one has no key) runs, and a notice names it
    db.execute_batch(
        "CREATE TABLE log(town INTEGER REFERENCES town(id) ON DELETE CASCADE);
         INSERT INTO log VALUES (2)",
    )
    .unwrap();
    let done = db.cypher("MATCH (t:town {id: 2}) DELETE t", &[]).unwrap();
    assert_eq!(deleted(&done), (1, 0));
    assert!(
        done.notices.iter().any(|n| n.contains("ON DELETE CASCADE")),
        "{:?}",
        done.notices
    );
    assert_eq!(count(&db, "log"), Value::from(0));
}

#[test]
fn an_action_on_a_table_of_the_graph_that_is_no_relationship_is_refused() {
    let node = |table: &str| NodeSource {
        labels: vec![table.into()],
        table: table.into(),
        key: vec!["id".into()],
        properties: vec![Property {
            name: "id".into(),
            column: "id".into(),
            value_type: ValueType::Integer,
        }],
    };
    // the mapping leaves the foreign key of `shop` out
    let declared = Mapping {
        nodes: vec![node("town"), node("shop")],
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(declared)).unwrap();
    db.execute_batch(
        "CREATE TABLE town(id INTEGER PRIMARY KEY);
         CREATE TABLE shop(id INTEGER PRIMARY KEY, town INTEGER REFERENCES town(id) ON DELETE CASCADE);
         INSERT INTO town VALUES (1);
         INSERT INTO shop VALUES (1, 1)",
    )
    .unwrap();
    match db.cypher("MATCH (t:town) DETACH DELETE t", &[]) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.detach_delete");
            assert!(fix.contains("shop"), "{fix}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(count(&db, "town"), Value::from(1));
    assert_eq!(count(&db, "shop"), Value::from(1));
}

#[test]
fn a_delete_works_on_keys_of_two_columns() {
    let (_file, db) = database();
    db.execute_batch(
        "CREATE TABLE word(lang TEXT, text TEXT, PRIMARY KEY (lang, text));
         CREATE TABLE tag(id INTEGER PRIMARY KEY);
         CREATE TABLE marks(tag INTEGER NOT NULL REFERENCES tag(id), lang TEXT NOT NULL, text TEXT NOT NULL, PRIMARY KEY (tag, lang, text), FOREIGN KEY (lang, text) REFERENCES word(lang, text));
         INSERT INTO word VALUES ('en', 'a'), ('nl', 'a'), ('en', 'b');
         INSERT INTO tag VALUES (1), (2);
         INSERT INTO marks VALUES (1, 'en', 'a'), (2, 'en', 'a'), (1, 'nl', 'a')",
    )
    .unwrap();
    let done = db
        .cypher(
            "MATCH (w:word {lang: 'en', text: 'a'}) DETACH DELETE w",
            &[],
        )
        .unwrap();
    assert_eq!(deleted(&done), (1, 2));
    assert_eq!(count(&db, "word"), Value::from(2));
    assert_eq!(count(&db, "marks"), Value::from(1));
}

#[test]
fn a_column_that_a_relationship_refers_to_is_not_changed() {
    let (_file, declared) = declared_by_name();
    declared
        .execute_batch(
            "CREATE TABLE shop(id INTEGER PRIMARY KEY, code TEXT UNIQUE);
             CREATE TABLE sale(id INTEGER PRIMARY KEY, code TEXT);
             INSERT INTO shop VALUES (1, 'a');
             INSERT INTO sale VALUES (1, 'a')",
        )
        .unwrap();
    match declared.cypher("MATCH (s:Shop {id: 1}) SET s.code = 'b'", &[]) {
        Err(Error::Refused { fix, .. }) => assert!(fix.contains("refers to"), "{fix}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        declared
            .query("SELECT code FROM shop", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::from("a")]]
    );
}

/// Shops and sales that name their shop by its code, with no foreign key.
fn declared_by_name() -> (TempFile, Database) {
    let node = |label: &str, table: &str| NodeSource {
        labels: vec![label.into()],
        table: table.into(),
        key: vec!["id".into()],
        properties: [("id", ValueType::Integer), ("code", ValueType::String)]
            .into_iter()
            .map(|(name, value_type)| Property {
                name: name.into(),
                column: name.into(),
                value_type,
            })
            .collect(),
    };
    let end = |table: &str, column: &str, referenced: &str| End {
        table: table.into(),
        columns: vec![column.into()],
        referenced: vec![referenced.into()],
    };
    let declared = Mapping {
        nodes: vec![node("Shop", "shop"), node("Sale", "sale")],
        relationships: vec![RelationshipSource {
            rel_type: "AT".into(),
            origin: RelationshipOrigin::ForeignKey {
                table: "sale".into(),
            },
            from: end("sale", "id", "id"),
            to: end("shop", "code", "code"),
            properties: Vec::new(),
            enforced: false,
        }],
        ..Mapping::default()
    };
    let file = TempFile::new();
    let db = Database::open_with(&file.0, Options::with_mapping(declared)).unwrap();
    (file, db)
}

fn created(rows: &Rows) -> (u64, u64) {
    let c = rows.counters.unwrap();
    (c.nodes_created, c.relationships_created)
}

#[test]
fn a_create_writes_relationships_of_both_kinds() {
    let (_file, db) = town();
    // a NOT NULL foreign key of a new node goes into its insert, whichever clause names it
    let done = db
        .cypher(
            "MATCH (f:folk {id: 3}) CREATE (p:pet {id: 7}) CREATE (p)-[:owner]->(f) RETURN p.owner AS owner",
            &[],
        )
        .unwrap();
    assert_eq!(done.to_values(), vec![vec![Value::from(3)]]);
    assert!(
        done.notices.iter().any(|n| n.contains("column owner")),
        "{:?}",
        done.notices
    );
    assert_eq!(created(&done), (1, 1));
    assert_eq!(done.counters.unwrap().properties_set, 1);
    // the node at the end is inserted first, wherever the pattern names it
    let done = db
        .cypher(
            "CREATE (:folk {id: 8, name: 'Di'})-[:home]->(:town {id: 9, name: 'Leiden'})",
            &[],
        )
        .unwrap();
    assert_eq!(created(&done), (2, 1));
    // a row of an edge table for each row, between matched and new nodes, one to itself too
    let done = db
        .cypher(
            "MATCH (a:folk) WHERE a.id < 3 CREATE (n:folk {id: 10 + a.id}), (a)-[:pals]->(n), (n)-[:pals]->(n)",
            &[],
        )
        .unwrap();
    assert_eq!(created(&done), (2, 4));
    // a foreign key of a row that is there
    let done = db
        .cypher(
            "MATCH (f:folk {id: 3}), (t:town {id: 2}) CREATE (f)-[:home]->(t)",
            &[],
        )
        .unwrap();
    assert_eq!(created(&done), (0, 1));
    assert_eq!(
        db.query(
            "SELECT id, home FROM folk WHERE id IN (3, 8) ORDER BY id",
            &[]
        )
        .unwrap()
        .to_values(),
        vec![
            vec![Value::from(3), Value::from(2)],
            vec![Value::from(8), Value::from(9)]
        ]
    );
}

#[test]
fn a_create_of_a_relationship_that_the_tables_cannot_hold_changes_nothing() {
    let (_file, db) = town();
    let before = contents(&db);
    for (query, part) in [
        // a second relationship where the foreign key holds one
        (
            "MATCH (f:folk {id: 1}), (t:town {id: 2}) CREATE (f)-[:home]->(t)",
            "already holds",
        ),
        (
            "MATCH (f:folk {id: 3}), (t:town) CREATE (f)-[:home]->(t)",
            "already holds",
        ),
        (
            "CREATE (f:folk {id: 8}) CREATE (f)-[:home]->(:town {id: 9}), (f)-[:home]->(:town {id: 10})",
            "already holds",
        ),
        // a second relationship between two nodes where the table holds one for each pair
        (
            "MATCH (a:folk {id: 1}), (b:folk {id: 2}) CREATE (a)-[:pals]->(b)",
            "one relationship for each",
        ),
        (
            "MATCH (a:folk {id: 1}), (b:folk {id: 3}) CREATE (a)-[:pals]->(b), (a)-[:pals]->(b)",
            "one relationship for each",
        ),
        // a required relationship that the statement does not give, or gives too late
        ("CREATE (:pet {id: 7})", "NOT NULL"),
        (
            "CREATE (p:pet {id: 7}) CREATE (f:folk {id: 8}) CREATE (p)-[:owner]->(f)",
            "NOT NULL",
        ),
        (
            "MATCH (f:folk {id: 1}), (t:town {id: 2}) CREATE (f)-[:home {since: 1}]->(t)",
            "since",
        ),
        (
            "MATCH (f:folk {id: 1}), (t:town {id: 2}) CREATE (t)-[:home]->(f)",
            "write the arrow the other way",
        ),
    ] {
        let fix = kept(&db, query);
        assert!(fix.contains(part), "{query}: {fix}");
        assert_eq!(contents(&db), before, "{query}");
    }
    // a null end is Neo4j's error, and undoes the rows before it
    match db.cypher(
        "UNWIND [2, 99] AS i MATCH (f:folk {id: 3}) OPTIONAL MATCH (t:town {id: i}) CREATE (f)-[:home]->(t)",
        &[],
    ) {
        Err(Error::Statement { code, .. }) => assert!(code.ends_with("ArgumentError"), "{code}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(contents(&db), before);
    // a row that refers to a new key already, but for the relationships that are created
    db.execute("PRAGMA foreign_keys = OFF", &[]).unwrap();
    db.execute("INSERT INTO pals VALUES (20, 1)", &[]).unwrap();
    let before = contents(&db);
    let fix = kept(
        &db,
        "MATCH (a:folk {id: 3}) CREATE (a)-[:pals]->(:folk {id: 20})",
    );
    assert!(fix.contains("already refers"), "{fix}");
    assert_eq!(contents(&db), before);
    db.execute("DELETE FROM pals WHERE a = 20", &[]).unwrap();
    // a trigger that adds a relationship to a new node, or moves a created one
    for trigger in [
        "CREATE TRIGGER more AFTER INSERT ON pals WHEN new.a = 3 AND new.b = 21 BEGIN INSERT INTO pals VALUES (1, 21); END",
        "CREATE TRIGGER more AFTER INSERT ON pals WHEN new.b = 21 BEGIN UPDATE pals SET b = 1 WHERE a = new.a AND b = new.b; END",
    ] {
        db.execute_batch(trigger).unwrap();
        let before = contents(&db);
        kept(
            &db,
            "MATCH (a:folk {id: 3}) CREATE (a)-[:pals]->(:folk {id: 21})",
        );
        assert_eq!(contents(&db), before, "{trigger}");
        db.execute("DROP TRIGGER more", &[]).unwrap();
    }
}

/// `query` is a `MERGE` of a node that is refused; the fix.
fn merge_refused(db: &Database, query: &str, params: &[(&str, Value)]) -> String {
    match db.cypher(query, params) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.merge.node", "{query}: {fix}");
            fix
        }
        other => panic!("{query}: expected a refusal, got {other:?}"),
    }
}

const UPSERT: &str = "MERGE (c:city {name: $name}) ON CREATE SET c.visits = 1 \
                      ON MATCH SET c.visits = c.visits + 1";

const CITIES: &str = "CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT UNIQUE, visits INTEGER)";

fn cities() -> (TempFile, Database) {
    let file = TempFile::new();
    let db = Database::open(&file.0).unwrap();
    db.execute(CITIES, &[]).unwrap();
    (file, db)
}

fn visits(db: &Database) -> Vec<Vec<Value>> {
    db.query("SELECT name, visits FROM city ORDER BY name", &[])
        .unwrap()
        .to_values()
}

#[test]
fn a_merge_creates_once_and_then_matches() {
    let (_file, db) = cities();
    let name = [("name", Value::from("Delft"))];
    let first = db.cypher(UPSERT, &name).unwrap().counters.unwrap();
    assert_eq!((first.nodes_created, first.properties_set), (1, 2));
    let second = db.cypher(UPSERT, &name).unwrap().counters.unwrap();
    assert_eq!((second.nodes_created, second.properties_set), (0, 1));
    db.transaction(|tx| {
        tx.cypher(UPSERT, &[("name", Value::from("Gouda"))])?;
        tx.cypher(UPSERT, &[("name", Value::from("Gouda"))])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        visits(&db),
        vec![
            vec![Value::from("Delft"), Value::from(2)],
            vec![Value::from("Gouda"), Value::from(2)],
        ]
    );
}

/// Two writers of one file merge the same keys at once: each key stays one row, which one
/// writer created and every other call matched.
#[test]
fn two_writers_that_merge_one_key_make_one_node() {
    const ROUNDS: i64 = 100;
    let (file, db) = cities();
    let other = Database::open(&file.0).unwrap();
    let start = std::sync::Barrier::new(2);
    let created: u64 = std::thread::scope(|s| {
        let writers: Vec<_> = [&db, &other]
            .into_iter()
            .map(|db| {
                let start = &start;
                s.spawn(move || {
                    start.wait();
                    (0..ROUNDS)
                        .map(|i| {
                            let name = [("name", Value::from(format!("city {i}")))];
                            let rows = db.cypher(UPSERT, &name).unwrap();
                            rows.counters.unwrap().nodes_created
                        })
                        .sum::<u64>()
                })
            })
            .collect();
        writers.into_iter().map(|w| w.join().unwrap()).sum()
    });
    assert_eq!(created, ROUNDS as u64);
    assert_eq!(count(&db, "city"), Value::from(ROUNDS));
    let twice = db
        .query("SELECT count(*) FROM city WHERE visits = 2", &[])
        .unwrap();
    assert_eq!(twice.to_values()[0][0], Value::from(ROUNDS));
}

/// A `MERGE` that starts while another writer holds the lock, and has added the node but not
/// committed it, waits and then matches that node.
#[test]
fn a_merge_that_waits_for_a_writer_matches_what_it_committed() {
    let (file, db) = cities();
    let other = rusqlite::Connection::open(&file.0).unwrap();
    other
        .execute_batch("BEGIN IMMEDIATE; INSERT INTO city(name, visits) VALUES ('Delft', 10)")
        .unwrap();
    let rows = std::thread::scope(|s| {
        let merge = s.spawn(|| db.cypher(UPSERT, &[("name", Value::from("Delft"))]));
        std::thread::sleep(std::time::Duration::from_millis(300));
        other.execute_batch("COMMIT").unwrap();
        merge.join().unwrap().unwrap()
    });
    assert_eq!(rows.counters.unwrap().nodes_created, 0);
    assert_eq!(
        visits(&db),
        vec![vec![Value::from("Delft"), Value::from(11)]]
    );
}

#[test]
fn a_merge_without_a_unique_constraint_is_refused_with_the_command_that_makes_one() {
    let (file, db) = database();
    db.execute("CREATE TABLE tag(id INTEGER PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    let merge = "MERGE (t:tag {name: 'tea'})";
    let fix = merge_refused(&db, merge, &[]);
    let command = "CREATE CONSTRAINT tag_name IF NOT EXISTS FOR (n:tag) REQUIRE n.name IS UNIQUE";
    assert!(fix.ends_with(command), "{fix}");
    db.cypher(command, &[]).unwrap();
    db.cypher(merge, &[]).unwrap();
    db.cypher(merge, &[]).unwrap();
    assert_eq!(count(&db, "tag"), Value::from(1));
    // another connection drops the constraint: the program that was compiled with it does not
    // run again
    let other = rusqlite::Connection::open(&file.0).unwrap();
    let index: String = other
        .query_row(
            "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'tag'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    other
        .execute_batch(&format!("DROP INDEX \"{index}\""))
        .unwrap();
    merge_refused(&db, merge, &[]);
    assert_eq!(count(&db, "tag"), Value::from(1));

    for (query, names) in [
        ("MERGE (c:city)", "needs the properties"),
        (
            "MERGE (c:city {id: 1, name: 'a'})",
            "more properties than the unique key",
        ),
        (
            "MERGE (c:city {name: 'a'}) ON CREATE SET c.name = 'b'",
            "write each property once",
        ),
        (
            "MERGE (c:city {name: 'a'}) ON MATCH SET c.id = 7",
            "holds the key",
        ),
        (
            "MATCH (p:person) MERGE (c:city {name: 'a'}) ON CREATE SET p.name = 'b'",
            "changes what its MERGE writes",
        ),
        (
            "MERGE (c:city {name: 'a'}) CREATE (:note {body: c.name})",
            "MERGE",
        ),
    ] {
        match db.cypher(query, &[]) {
            Err(Error::Refused { fix, .. }) => assert!(fix.contains(names), "{query}: {fix}"),
            other => panic!("{query}: {other:?}"),
        }
    }
    assert_eq!(count(&db, "city"), Value::from(0));
}

#[test]
fn a_merge_that_the_constraint_and_cypher_would_answer_otherwise_is_refused() {
    let (_file, db) = database();
    db.execute_batch(
        "CREATE TABLE word(name TEXT PRIMARY KEY COLLATE NOCASE);
         CREATE TABLE exact(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE);
         CREATE UNIQUE INDEX exact_name ON exact(name COLLATE BINARY);
         CREATE TABLE folded(id INTEGER PRIMARY KEY, name TEXT);
         CREATE UNIQUE INDEX folded_name ON folded(name COLLATE NOCASE);
         CREATE TABLE padded(id INTEGER PRIMARY KEY, name TEXT);
         CREATE UNIQUE INDEX padded_name ON padded(name COLLATE RTRIM);
         INSERT INTO word VALUES ('Ada');
         INSERT INTO exact(name) VALUES ('Ada');
         INSERT INTO folded(name) VALUES ('Ada');
         INSERT INTO padded(name) VALUES ('Ada');",
    )
    .unwrap();
    for (table, name) in [("word", "ada"), ("folded", "ADA"), ("padded", "Ada ")] {
        let query = format!("MERGE (n:{table} {{name: $name}})");
        let fix = merge_refused(&db, &query, &[("name", Value::from(name))]);
        assert!(fix.contains("second node"), "{fix}");
        // the stored spelling is found
        let rows = db.cypher(&query, &[("name", Value::from("Ada"))]).unwrap();
        assert_eq!(rows.counters.unwrap().nodes_created, 0, "{table}");
        assert_eq!(count(&db, table), Value::from(1), "{table}");
    }
    // the constraint tells the spellings apart, so Neo4j's second node fits, and a match by
    // the column's own collation would be wrong
    let rows = db.cypher("MERGE (n:exact {name: 'ada'})", &[]).unwrap();
    assert_eq!(rows.counters.unwrap().nodes_created, 1);
    assert_eq!(count(&db, "exact"), Value::from(2));
}

#[test]
fn a_merge_takes_what_the_table_can_hold_or_changes_nothing() {
    let (_file, db) = database();
    db.execute_batch(
        "CREATE TABLE doc(id TEXT PRIMARY KEY, title TEXT NOT NULL, made TEXT DEFAULT 'today');",
    )
    .unwrap();
    // a row that would be created has no value for a NOT NULL column
    for query in [
        "MERGE (d:doc {id: 'a'})",
        "MERGE (d:doc {id: 'a'}) SET d.title = 'later'",
        "MERGE (d:doc {id: 'a'}) ON CREATE SET d.title = null",
    ] {
        let fix = merge_refused(&db, query, &[]);
        assert!(fix.contains("NOT NULL"), "{query}: {fix}");
    }
    assert_eq!(count(&db, "doc"), Value::from(0));
    let write = "MERGE (d:doc {id: 'a'}) ON CREATE SET d.title = 'first' RETURN d.made AS made";
    let rows = db.cypher(write, &[]).unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::from("today")]]);
    assert!(rows.notices.iter().any(|n| n.contains("made")), "{rows:?}");
    // a matched row takes no default, and says so
    let rows = db.cypher(write, &[]).unwrap();
    assert!(rows.notices.is_empty(), "{:?}", rows.notices);
    // a row that matches needs none of what a created one would
    db.cypher("MERGE (d:doc {id: 'a'})", &[])
        .unwrap_or_else(|e| panic!("{e}"));
    // a failure on a later row undoes the earlier ones
    let rows = "UNWIND $ids AS i MERGE (d:doc {id: i}) ON CREATE SET d.title = 'x'";
    let ids = Value::List(vec![Value::from("b"), Value::Null]);
    match db.cypher(rows, &[("ids", ids)]) {
        Err(Error::Statement { code, .. }) => assert!(code.ends_with("SemanticError"), "{code}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(count(&db, "doc"), Value::from(1));
}

const GRAPH: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, city_id INTEGER REFERENCES city(id));
CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id), since INTEGER);
INSERT INTO city VALUES (1, 'Delft'), (2, 'Utrecht');
INSERT INTO person VALUES (1, 'Ada', NULL), (2, 'Alan', NULL), (3, 'Grace', 1);
";

/// The mapping of [`GRAPH`]: two kinds of node, a relationship that an edge table with a key of
/// its own holds, and one that a foreign key holds.
fn graph_mapping() -> Mapping {
    let property = |name: &str, value_type| Property {
        name: name.into(),
        column: name.into(),
        value_type,
    };
    let node = |label: &str, table: &str| NodeSource {
        labels: vec![label.into()],
        table: table.into(),
        key: vec!["id".into()],
        properties: vec![
            property("id", ValueType::Integer),
            property("name", ValueType::String),
        ],
    };
    let end = |table: &str, column: &str| End {
        table: table.into(),
        columns: vec![column.into()],
        referenced: vec!["id".into()],
    };
    Mapping {
        nodes: vec![node("person", "person"), node("city", "city")],
        relationships: vec![
            RelationshipSource {
                rel_type: "knows".into(),
                origin: RelationshipOrigin::Table {
                    table: "knows".into(),
                    key: vec!["id".into()],
                },
                from: end("person", "a"),
                to: end("person", "b"),
                properties: vec![property("since", ValueType::Integer)],
                enforced: true,
            },
            RelationshipSource {
                rel_type: "city".into(),
                origin: RelationshipOrigin::ForeignKey {
                    table: "person".into(),
                },
                from: end("person", "id"),
                to: end("city", "city_id"),
                properties: Vec::new(),
                enforced: true,
            },
        ],
        ..Mapping::default()
    }
}

fn graph() -> (TempFile, Database) {
    let file = TempFile::new();
    let db = Database::open_with(&file.0, Options::with_mapping(graph_mapping())).unwrap();
    db.execute_batch(GRAPH).unwrap();
    (file, db)
}

fn merge_rel_refused(db: &Database, query: &str) -> String {
    match db.cypher(query, &[]) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.merge.rel", "{query}: {fix}");
            fix
        }
        other => panic!("{query}: expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_merge_of_a_relationship_finds_it_or_makes_it_as_create_would() {
    let (_file, db) = graph();
    let knows = "MATCH (a:person {id: $a}), (b:person {id: $b}) \
                 MERGE (a)-[r:knows {since: $since}]->(b) \
                 ON MATCH SET r.since = r.since + 100 \
                 RETURN r.since AS since";
    let pair = |a, b, since| {
        [
            ("a", Value::from(a)),
            ("b", Value::from(b)),
            ("since", Value::from(since)),
        ]
    };
    let made = db.cypher(knows, &pair(1, 2, 2020)).unwrap();
    assert_eq!(made.to_values(), vec![vec![Value::from(2020)]]);
    let counters = made.counters.unwrap();
    assert_eq!(
        (counters.relationships_created, counters.properties_set),
        (1, 1)
    );
    // the same relationship is found, and ON MATCH SET runs
    let found = db.cypher(knows, &pair(1, 2, 2020)).unwrap();
    assert_eq!(found.to_values(), vec![vec![Value::from(2120)]]);
    let counters = found.counters.unwrap();
    assert_eq!(
        (counters.relationships_created, counters.properties_set),
        (0, 1)
    );
    // another value, another direction, another pair: a new relationship each
    db.cypher(knows, &pair(1, 2, 1999)).unwrap();
    db.cypher(knows, &pair(2, 1, 2020)).unwrap();
    assert_eq!(count(&db, "knows"), Value::from(3));
    // rows that repeat a pair make it once
    let rows = Value::List(vec![Value::from(3), Value::from(3), Value::from(3)]);
    let repeated = db
        .cypher(
            "UNWIND $ids AS i MATCH (a:person {id: 3}), (b:person {id: 1}) \
             MERGE (a)-[r:knows]->(b) RETURN count(r) AS n",
            &[("ids", rows)],
        )
        .unwrap();
    assert_eq!(repeated.to_values(), vec![vec![Value::from(3)]]);
    assert_eq!(count(&db, "knows"), Value::from(4));
    // a foreign key relationship is filled, found, and not added twice
    let lives = |person, city| {
        db.cypher(
            "MATCH (p:person {id: $p}), (c:city {id: $c}) MERGE (p)-[:city]->(c)",
            &[("p", Value::from(person)), ("c", Value::from(city))],
        )
    };
    assert_eq!(
        lives(1, 2).unwrap().counters.unwrap().relationships_created,
        1
    );
    assert_eq!(
        lives(1, 2).unwrap().counters.unwrap().relationships_created,
        0
    );
    let second = match lives(1, 1) {
        Err(Error::Refused { fix, .. }) => fix,
        other => panic!("{other:?}"),
    };
    assert!(
        second.contains("already holds a city relationship"),
        "{second}"
    );
    assert_eq!(
        db.query("SELECT city_id FROM person WHERE id = 1", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::from(2)]]
    );
}

#[test]
fn a_merge_of_a_relationship_between_nodes_that_are_not_bound_is_refused_or_raises() {
    let (_file, db) = graph();
    for (query, names) in [
        (
            "MATCH (a:person {id: 1}) MERGE (a)-[:knows]-(b:person {id: 2})",
            "bound before",
        ),
        (
            "MATCH (a:person {id: 1}), (b:person {id: 2}) MERGE (a)-[:knows]-(b)",
            "without a direction",
        ),
        (
            "MATCH (a:person {id: 1}), (b:person {id: 2}) MERGE (a:person)-[:knows]->(b)",
            "bound before",
        ),
        (
            "MATCH (a:person {id: 1}), (b:person {id: 2}) MERGE (a)-[:knows]->(b)-[:knows]->(a)",
            "one relationship between two nodes",
        ),
        (
            "MATCH (a:person {id: 1}), (c:city {id: 1}) MERGE (a)-[r:city]->(c) ON MATCH SET r.since = 1",
            "holds no property",
        ),
    ] {
        let fix = merge_rel_refused(&db, query);
        assert!(fix.contains(names), "{query}: {fix}");
    }
    // a missing end raises as Neo4j does, and a null in the pattern too
    match db.cypher(
        "MATCH (a:person {id: 1}) OPTIONAL MATCH (b:person {id: 99}) MERGE (a)-[:knows]->(b)",
        &[],
    ) {
        Err(Error::Statement { code, .. }) => assert!(code.ends_with("ArgumentError"), "{code}"),
        other => panic!("{other:?}"),
    }
    match db.cypher(
        "MATCH (a:person {id: 1}), (b:person {id: 2}) MERGE (a)-[:knows {since: null}]->(b)",
        &[],
    ) {
        Err(Error::Statement { code, .. }) => assert!(code.ends_with("SemanticError"), "{code}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(count(&db, "knows"), Value::from(0));
}

#[test]
fn two_writers_that_merge_one_relationship_make_it_once() {
    const ROUNDS: i64 = 60;
    let (file, db) = graph();
    let other = Database::open_with(&file.0, Options::with_mapping(graph_mapping())).unwrap();
    let start = std::sync::Barrier::new(2);
    let made: u64 = std::thread::scope(|s| {
        let writers: Vec<_> = [&db, &other]
            .into_iter()
            .map(|db| {
                let start = &start;
                s.spawn(move || {
                    start.wait();
                    (0..ROUNDS)
                        .map(|i| {
                            let rows = db
                                .cypher(
                                    "MATCH (a:person {id: 1}), (b:person {id: 2}) \
                                     MERGE (a)-[r:knows {since: $i}]->(b)",
                                    &[("i", Value::from(i))],
                                )
                                .unwrap();
                            rows.counters.unwrap().relationships_created
                        })
                        .sum::<u64>()
                })
            })
            .collect();
        writers.into_iter().map(|w| w.join().unwrap()).sum()
    });
    assert_eq!(made, ROUNDS as u64);
    assert_eq!(count(&db, "knows"), Value::from(ROUNDS));
    let distinct = db
        .query("SELECT count(DISTINCT since) FROM knows", &[])
        .unwrap();
    assert_eq!(distinct.to_values()[0][0], Value::from(ROUNDS));
}

#[test]
fn a_merge_that_would_add_a_second_relationship_to_a_table_that_holds_one_is_refused() {
    let (_file, db) = graph();
    db.execute_batch("CREATE UNIQUE INDEX knows_pair ON knows(a, b)")
        .unwrap();
    let merge = |since: i64| {
        db.cypher(
            "MATCH (a:person {id: 1}), (b:person {id: 2}) MERGE (a)-[:knows {since: $since}]->(b)",
            &[("since", Value::from(since))],
        )
    };
    assert_eq!(merge(1).unwrap().counters.unwrap().relationships_created, 1);
    assert_eq!(merge(1).unwrap().counters.unwrap().relationships_created, 0);
    match merge(2) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.merge.rel");
            assert!(fix.contains("one relationship for each value of"), "{fix}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(count(&db, "knows"), Value::from(1));
}

#[test]
fn delete_keeps_the_node_type_when_checking_remaining_references() {
    for verb in ["DELETE", "DETACH DELETE"] {
        let db = entity_fact_database(ValueType::String, ValueType::Integer);
        db.execute_batch(
            "CREATE TABLE entity(id TEXT PRIMARY KEY, name TEXT);
             CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER);
             INSERT INTO entity VALUES ('1','a'), ('01','x'), ('2','b');
             INSERT INTO fact VALUES (1, 1, 2);",
        )
        .unwrap();
        db.cypher(&format!("MATCH (n:Entity {{name:'x'}}) {verb} n"), &[])
            .unwrap();
        assert_eq!(
            db.query("SELECT src, dst FROM fact", &[])
                .unwrap()
                .to_values(),
            vec![vec![Value::Integer(1), Value::Integer(2)]]
        );
    }
}

#[test]
fn delete_distinguishes_text_and_integer_keys_in_a_strict_any_column() {
    let db = entity_fact_database(ValueType::Any, ValueType::String);
    db.execute_batch(
        "CREATE TABLE entity(id ANY PRIMARY KEY, name TEXT) STRICT;
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src TEXT, dst TEXT);
         INSERT INTO entity VALUES (1,'x'),('1','a'),('2','b');
         INSERT INTO fact VALUES (1,'1','2');",
    )
    .unwrap();
    db.cypher("MATCH (n:Entity {name:'x'}) DELETE n", &[])
        .unwrap();
    assert_eq!(count(&db, "entity"), Value::from(2));
    assert_eq!(count(&db, "fact"), Value::from(1));
}

#[test]
fn a_trigger_cannot_restore_an_edge_by_spelling_a_deleted_key_differently() {
    for (key, reference, value, spelling) in [
        ("INTEGER", "TEXT", "1", "'01'"),
        ("TEXT", "", "'1'", "1"),
        ("TEXT COLLATE NOCASE", "TEXT", "'One'", "'one'"),
    ] {
        let db = entity_fact_database(
            ValueType::from_declared(key),
            ValueType::from_declared(reference),
        );
        db.execute_batch(&format!(
            "CREATE TABLE entity(id {key} PRIMARY KEY, name TEXT);
             CREATE TABLE fact(id INTEGER PRIMARY KEY, src {reference}, dst {reference});
             INSERT INTO entity VALUES ({value}, 'x'), (2, 'b');
             CREATE TRIGGER restore AFTER DELETE ON entity BEGIN
                 INSERT INTO fact VALUES (1, {spelling}, 2);
             END;"
        ))
        .unwrap();
        let err = db
            .cypher("MATCH (n:Entity {name:'x'}) DELETE n", &[])
            .unwrap_err();
        assert!(err.to_string().contains("refers to a node"), "{key}: {err}");
        assert_eq!(count(&db, "entity"), Value::from(2));
        assert_eq!(count(&db, "fact"), Value::from(0));
    }
}
