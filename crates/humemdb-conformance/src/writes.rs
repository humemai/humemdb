//! The write cases: statements that change a fixture, with Neo4j's columns, rows, counters, errors,
//! and the whole graph after each, recorded by `tools/record_writes.py`.
//!
//! A [`WriteSubject`] runs one statement on a fresh copy of the fixture. The runner opens the
//! transaction of a block, dumps every table before and after, exports the graph through the
//! mapping, and gives each case one [`Outcome`]. A case that was refused or failed must leave every
//! row of every table as it was, and the database must pass `foreign_key_check` and
//! `integrity_check`. See `README.md`, "Write cases".

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;
use rusqlite::types::ValueRef;
use serde_json::{Map, Value, json};

use humemdb_cypher::Access;

use crate::cypher::{self, Compiler, adapt, prepare};
use crate::{
    CaseResult, Expected, Fixture, Outcome, Response, canonical, fixtures_dir, judge, label_sets,
    read, rows, sort_label_lists, strings, text,
};

/// The folder of the suite under `fixtures/`.
pub const SUITE: &str = "writes";

/// What a statement changed, as Neo4j counts it.
pub use humemdb_cypher::write::Counters;

/// A graph: nodes, and relationships that name their ends by position in `nodes`. Each node is
/// `{"labels": [...], "properties": {...}}` and each relationship `{"type": T, "properties":
/// {...}, "start": n, "end": n}`, values in the tagged form of the README.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Graph {
    pub nodes: Vec<Value>,
    pub relationships: Vec<Value>,
}

impl Graph {
    pub fn parse(v: &Value) -> Result<Graph, String> {
        let list = |k: &str| {
            v[k].as_array()
                .cloned()
                .ok_or(format!("a graph without `{k}`"))
        };
        Ok(Graph {
            nodes: list("nodes")?,
            relationships: list("relationships")?,
        })
    }

    /// One line per node and relationship, sorted, that does not depend on the order of the
    /// nodes: each node is colored by its labels and properties and then, three times, by the
    /// relationships around it and the colors of their other ends.
    pub fn signature(&self) -> Result<Vec<String>, String> {
        let hash = |t: &str| {
            let mut h = DefaultHasher::new();
            t.hash(&mut h);
            h.finish()
        };
        let nodes: Vec<String> = self.nodes.iter().map(canonical).collect();
        let mut edges = Vec::new();
        for r in &self.relationships {
            let end = |k: &str| {
                r[k].as_u64()
                    .map(|i| i as usize)
                    .filter(|i| *i < nodes.len())
                    .ok_or(format!("a relationship without the end `{k}`: {r}"))
            };
            let what = canonical(&json!([r["type"], r["properties"]]));
            edges.push((what, end("start")?, end("end")?));
        }
        let mut colors: Vec<u64> = nodes.iter().map(|n| hash(n)).collect();
        for _ in 0..3 {
            let mut around: Vec<Vec<String>> = vec![Vec::new(); nodes.len()];
            for (what, a, b) in &edges {
                around[*a].push(format!("out {what} {}", colors[*b]));
                around[*b].push(format!("in {what} {}", colors[*a]));
            }
            colors = around
                .into_iter()
                .zip(&colors)
                .map(|(mut a, c)| {
                    a.sort();
                    hash(&format!("{c} {a:?}"))
                })
                .collect();
        }
        let mut lines: Vec<String> = nodes
            .iter()
            .zip(&colors)
            .map(|(n, c)| format!("node {n} {c:016x}"))
            .collect();
        lines.extend(edges.iter().map(|(what, a, b)| {
            format!(
                "relationship {what} {:016x} {:016x}",
                colors[*a], colors[*b]
            )
        }));
        lines.sort();
        Ok(lines)
    }
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A stored value as the property of the declared type, in the tagged form of the README.
fn property(v: ValueRef<'_>, declared: &str) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) if declared == "boolean" && (i == 0 || i == 1) => Value::Bool(i == 1),
        ValueRef::Integer(i) => Value::from(i),
        ValueRef::Real(f) => Value::from(f),
        ValueRef::Text(t) => {
            let s = String::from_utf8_lossy(t).into_owned();
            let parsed = || serde_json::from_str::<Value>(&s).ok();
            match declared {
                "date" | "datetime" | "localdatetime" => json!({ format!("${declared}"): s }),
                "list" | "map" => parsed().unwrap_or(Value::String(s)),
                "point" => parsed().map_or(Value::String(s), |p| json!({ "$point": p })),
                _ => Value::String(s),
            }
        }
        ValueRef::Blob(b) => Value::String(b.iter().map(|x| format!("{x:02x}")).collect()),
    }
}

/// The key columns of a row, each as text (empty when null), and its properties.
type MappedRow = (Vec<String>, Map<String, Value>);

/// The rows of one mapped table: the values of `columns` as keys, and the properties that are
/// not null.
fn mapped_rows(
    db: &Connection,
    item: &Value,
    columns: &[String],
) -> Result<Vec<MappedRow>, String> {
    let table = text(item, "table")?;
    let declared: Vec<(String, String, String)> = item["properties"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| Ok((text(p, "name")?, text(p, "column")?, text(p, "type")?)))
        .collect::<Result<_, String>>()?;
    let select: Vec<String> = columns
        .iter()
        .chain(declared.iter().map(|(_, c, _)| c))
        .map(|c| quoted(c))
        .collect();
    let sql = format!("SELECT {} FROM {}", select.join(", "), quoted(&table));
    let run = || -> rusqlite::Result<Vec<MappedRow>> {
        let mut st = db.prepare(&sql)?;
        let mut found = st.query([])?;
        let mut out = Vec::new();
        while let Some(row) = found.next()? {
            let mut key = Vec::new();
            for i in 0..columns.len() {
                key.push(match row.get_ref(i)? {
                    ValueRef::Null => String::new(),
                    v => format!("{v:?}"),
                });
            }
            let mut properties = Map::new();
            for (i, (name, _, kind)) in declared.iter().enumerate() {
                let v = property(row.get_ref(columns.len() + i)?, kind);
                if !v.is_null() {
                    properties.insert(name.clone(), v);
                }
            }
            out.push((key, properties));
        }
        Ok(out)
    };
    run().map_err(|e| format!("{e} in {sql}"))
}

/// The graph that the mapped tables of `db` hold, read through the harness's `mapping.json`. A
/// relationship whose end has no node is an error.
pub fn export(db: &Connection, mapping: &Value) -> Result<Graph, String> {
    let mut graph = Graph::default();
    let mut node_of: BTreeMap<(String, Vec<String>), usize> = BTreeMap::new();
    for n in mapping["nodes"].as_array().into_iter().flatten() {
        let table = text(n, "table")?;
        let mut labels = strings(&n["labels"])?;
        labels.sort();
        for (key, properties) in mapped_rows(db, n, &strings(&n["key"])?)? {
            node_of.insert((table.clone(), key), graph.nodes.len());
            graph
                .nodes
                .push(json!({"labels": labels, "properties": properties}));
        }
    }
    for r in mapping["relationships"].as_array().into_iter().flatten() {
        let rel_type = text(r, "type")?;
        let from = strings(&r["from"]["columns"])?;
        let to = strings(&r["to"]["columns"])?;
        let columns: Vec<String> = from.iter().chain(&to).cloned().collect();
        for (key, properties) in mapped_rows(db, r, &columns)? {
            // an empty foreign key column holds no relationship
            if key.iter().any(String::is_empty) {
                continue;
            }
            let (a, b) = key.split_at(from.len());
            let end = |side: &str, key: &[String]| {
                let table = text(&r[side], "table")?;
                node_of
                    .get(&(table.clone(), key.to_vec()))
                    .copied()
                    .ok_or(format!(
                        "{rel_type}: no node of {table} with the key {key:?}"
                    ))
            };
            let (start, end) = (end("from", a)?, end("to", b)?);
            graph.relationships.push(
                json!({"type": rel_type, "properties": properties, "start": start, "end": end}),
            );
        }
    }
    Ok(graph)
}

/// Every object of the main schema with its SQL, and every row of every table, mapped or not.
pub fn dump(db: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut st = db.prepare("SELECT type, name, sql FROM sqlite_schema ORDER BY type, name")?;
    let objects = st
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut out = Vec::new();
    for (kind, name, sql) in objects {
        out.push(format!("{kind} {name} {sql:?}"));
        if kind != "table" {
            continue;
        }
        let mut st = db.prepare(&format!("SELECT * FROM {}", quoted(&name)))?;
        let width = st.column_count();
        let mut found = st.query([])?;
        let mut table = Vec::new();
        while let Some(row) = found.next()? {
            let values: rusqlite::Result<Vec<String>> = (0..width)
                .map(|i| Ok(format!("{:?}", row.get_ref(i)?)))
                .collect();
            table.push(format!("{name}: {}", values?.join(", ")));
        }
        table.sort();
        out.extend(table);
    }
    Ok(out)
}

/// What is broken in the database, if anything.
fn broken(db: &Connection) -> rusqlite::Result<Option<String>> {
    let integrity: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    if integrity != "ok" {
        return Ok(Some(format!("integrity_check: {integrity}")));
    }
    let dangling = db.prepare("PRAGMA foreign_key_check")?.exists([])?;
    Ok(dangling.then(|| "foreign_key_check finds a violation".to_owned()))
}

/// One statement of a case. `params` holds values in the tagged form of the README.
#[derive(Debug, Clone)]
pub struct Statement {
    pub statement: String,
    pub params: Value,
    /// The statement ends with `ORDER BY`, so rows are compared in order.
    pub ordered: bool,
}

/// What Neo4j answered to one statement.
#[derive(Debug, Clone)]
pub struct Answer {
    pub expected: Expected,
    /// Zero for a statement that failed.
    pub counters: Counters,
}

#[derive(Debug, Clone)]
pub struct WriteCase {
    pub id: String,
    pub group: String,
    pub fixture: String,
    /// The statements run in one transaction that the runner begins and commits, and go on after
    /// a failed one. Without it there is one statement, and the subject runs it on its own.
    pub block: bool,
    pub statements: Vec<Statement>,
    /// One per statement.
    pub answers: Vec<Answer>,
    /// The error class of the commit of a block, when Neo4j's commit raised.
    pub commit: Option<String>,
    /// A `collect()` with no `ORDER BY` gives lists in no defined order: lists compare sorted.
    pub unordered_lists: bool,
    /// The graph after the case.
    pub graph: Graph,
}

/// What a subject returns for one statement.
#[derive(Debug, Clone, PartialEq)]
pub enum WriteResponse {
    Done {
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
        counters: Counters,
    },
    Error {
        class: String,
        message: String,
    },
    Refused {
        feature: String,
        fix: String,
    },
}

/// A write path under test.
pub trait WriteSubject {
    /// Run one statement on `db`, which holds the fixture, and the open transaction of a block.
    fn write(&mut self, statement: &Statement, fixture: &Fixture, db: &Connection)
    -> WriteResponse;
}

/// The program of a write, run on the connection as a runner runs it; a read in a block counts
/// no change.
impl WriteSubject for Compiler {
    fn write(
        &mut self,
        statement: &Statement,
        fixture: &Fixture,
        db: &Connection,
    ) -> WriteResponse {
        let mut ad = adapt(&fixture.mapping);
        if let Err(response) = prepare(&mut ad, db) {
            return response.into();
        }
        let (program, id_columns) =
            match self.compiled(&statement.statement, &statement.params, &ad) {
                Ok(compiled) => compiled,
                Err(response) => return response.into(),
            };
        if program.access != Access::Write {
            return self
                .answer(&statement.statement, &statement.params, &ad, db)
                .into();
        }
        match cypher::write(&program, &statement.params, &ad, db, &id_columns) {
            Ok((columns, rows, counters)) => WriteResponse::Done {
                columns,
                rows,
                counters,
            },
            Err(response) => response.into(),
        }
    }
}

/// A response that counted no change.
impl From<Response> for WriteResponse {
    fn from(response: Response) -> Self {
        match response {
            Response::Rows { columns, rows } => WriteResponse::Done {
                columns,
                rows,
                counters: Counters::default(),
            },
            Response::Error { class, message } => WriteResponse::Error { class, message },
            Response::Refused { feature, fix } => WriteResponse::Refused { feature, fix },
        }
    }
}

/// The cases of `fixtures/writes`, their fixtures, and the graph Neo4j held for each fixture.
#[derive(Debug, Clone)]
pub struct WriteSuite {
    pub fixtures: BTreeMap<String, Fixture>,
    pub graphs: BTreeMap<String, Graph>,
    pub cases: Vec<WriteCase>,
}

fn counters(v: &Value) -> Result<Counters, String> {
    let get = |k: &str| v[k].as_u64().ok_or(format!("missing counter `{k}`"));
    Ok(Counters {
        nodes_created: get("nodes_created")?,
        nodes_deleted: get("nodes_deleted")?,
        relationships_created: get("relationships_created")?,
        relationships_deleted: get("relationships_deleted")?,
        properties_set: get("properties_set")?,
    })
}

fn answer(v: &Value) -> Result<Answer, String> {
    if v["ok"] == Value::Bool(true) {
        Ok(Answer {
            expected: Expected::Rows {
                columns: strings(&v["columns"])?,
                rows: rows(&v["rows"])?,
            },
            counters: counters(&v["counters"])?,
        })
    } else {
        Ok(Answer {
            expected: Expected::Error {
                code: text(v, "code")?,
                class: text(v, "class")?,
                message: text(v, "message")?,
            },
            counters: Counters::default(),
        })
    }
}

fn parse_case(line: &str, graphs: &BTreeMap<String, Graph>) -> Result<WriteCase, String> {
    let v: Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
    let fixture = text(&v, "fixture")?;
    let statements = v["statements"]
        .as_array()
        .ok_or("missing `statements`")?
        .iter()
        .map(|s| {
            Ok(Statement {
                statement: text(s, "statement")?,
                params: s["params"].clone(),
                ordered: s["ordered"] == Value::Bool(true),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let e = &v["expected"];
    let answers = e["answers"]
        .as_array()
        .ok_or("missing `answers`")?
        .iter()
        .map(answer)
        .collect::<Result<Vec<_>, String>>()?;
    if answers.len() != statements.len() {
        return Err("not one answer per statement".into());
    }
    let graph = match &e["graph"] {
        // unchanged
        Value::Null => graphs
            .get(&fixture)
            .cloned()
            .ok_or(format!("no graph of the fixture {fixture}"))?,
        g => Graph::parse(g)?,
    };
    Ok(WriteCase {
        id: text(&v, "id")?,
        group: text(&v, "group")?,
        block: v["block"] == Value::Bool(true),
        unordered_lists: v["unordered_lists"] == Value::Bool(true),
        commit: match &e["commit"] {
            Value::Null => None,
            c => Some(text(c, "class")?),
        },
        fixture,
        statements,
        answers,
        graph,
    })
}

impl WriteSuite {
    pub fn load() -> Result<WriteSuite, String> {
        let dir = fixtures_dir().join(SUITE);
        let json = |path: &std::path::Path| -> Result<Value, String> {
            serde_json::from_str(&read(path)?).map_err(|e| format!("{}: {e}", path.display()))
        };
        let mut graphs = BTreeMap::new();
        let mut fixtures = BTreeMap::new();
        let recorded = json(&dir.join("graphs.json"))?;
        for (name, graph) in recorded.as_object().ok_or("graphs.json: not an object")? {
            graphs.insert(name.clone(), Graph::parse(graph)?);
            let f = dir.join(name);
            fixtures.insert(
                name.clone(),
                Fixture {
                    name: name.clone(),
                    schema: read(&f.join("schema.sql"))?,
                    data: read(&f.join("data.sql"))?,
                    mapping: json(&f.join("mapping.json"))?,
                },
            );
        }
        let mut cases = Vec::new();
        for (n, line) in read(&dir.join("cases.jsonl"))?.lines().enumerate() {
            cases.push(
                parse_case(line, &graphs)
                    .map_err(|e| format!("writes cases.jsonl line {}: {e}", n + 1))?,
            );
        }
        Ok(WriteSuite {
            fixtures,
            graphs,
            cases,
        })
    }
}

/// The keys that a table generates and that are also a property, with the graph before a case.
///
/// A node or relationship that a write creates without its key gets one from its table, which
/// shows as a property that Neo4j's does not have: a documented difference
/// (docs/cypher.md, "MERGE"). The judge leaves such a property out, and only there: on an
/// entity that was not in the graph before, with a key that no entity of Neo4j's answer with the
/// same labels or type has. A key that the statement had to write, and wrote otherwise, still
/// differs, since Neo4j's entity then holds a key that HumemDB's lacks.
pub struct GeneratedKeys {
    /// For each node table with such a key: its sorted labels and the property.
    nodes: Vec<(Value, String)>,
    /// For each edge table with such a key: its type and the property.
    relationships: Vec<(Value, String)>,
    before: Graph,
}

impl GeneratedKeys {
    /// Read from `db` as it is before the case runs.
    pub fn of(db: &Connection, mapping: &Value) -> Result<GeneratedKeys, String> {
        // the property of the one key column of a mapped table that the table fills
        let generated = |item: &Value| -> Result<Option<String>, String> {
            let Ok(key) = strings(&item["key"]) else {
                return Ok(None);
            };
            let [column] = key.as_slice() else {
                return Ok(None);
            };
            let filled: bool = db
                .query_row(
                    "SELECT count(*) FROM pragma_table_xinfo(?1) AS c WHERE c.name = ?2 COLLATE NOCASE \
                     AND (c.dflt_value IS NOT NULL OR (c.pk = 1 AND upper(c.type) = 'INTEGER' \
                     AND (SELECT count(*) FROM pragma_table_xinfo(?1) WHERE pk > 0) = 1))",
                    [&text(item, "table")?, column],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            if !filled {
                return Ok(None);
            }
            Ok(item["properties"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|p| p["column"] == Value::String(column.clone()))
                .and_then(|p| p["name"].as_str())
                .map(str::to_owned))
        };
        let mut nodes = Vec::new();
        for n in mapping["nodes"].as_array().into_iter().flatten() {
            if let Some(property) = generated(n)? {
                let mut labels = strings(&n["labels"])?;
                labels.sort();
                nodes.push((json!(labels), property));
            }
        }
        let mut relationships = Vec::new();
        for r in mapping["relationships"].as_array().into_iter().flatten() {
            if r["kind"] != "foreign_key"
                && let Some(property) = generated(r)?
            {
                relationships.push((r["type"].clone(), property));
            }
        }
        Ok(GeneratedKeys {
            nodes,
            relationships,
            before: export(db, mapping)?,
        })
    }

    /// Leave a generated key out of the entity `v`, where Neo4j's graph `want` lacks it. `kind`
    /// is `labels` for a node and `type` for a relationship.
    fn forgive(&self, v: &mut Value, kind: &str, want: &Graph) {
        let (keys, before, expected) = if kind == "labels" {
            (&self.nodes, &self.before.nodes, &want.nodes)
        } else {
            (
                &self.relationships,
                &self.before.relationships,
                &want.relationships,
            )
        };
        let what = |x: &Value| {
            let mut what = x[kind].clone();
            if let Some(labels) = what.as_array_mut() {
                labels.sort_by_key(canonical);
            }
            what
        };
        let mine = what(v);
        for (of, property) in keys {
            if *of != mine {
                continue;
            }
            let value = v["properties"][property].clone();
            let held = |graph: &[Value]| {
                graph
                    .iter()
                    .any(|x| what(x) == mine && x["properties"][property] == value)
            };
            if !value.is_null()
                && !held(before)
                && !held(expected)
                && let Some(properties) = v["properties"].as_object_mut()
            {
                properties.remove(property);
            }
        }
    }

    /// Leave the generated keys out of the graph that a case left.
    pub fn graph(&self, got: &mut Graph, want: &Graph) {
        for n in &mut got.nodes {
            self.forgive(n, "labels", want);
        }
        for r in &mut got.relationships {
            self.forgive(r, "type", want);
        }
    }

    /// Leave the generated keys out of the nodes and relationships of a returned value.
    pub fn value(&self, v: &mut Value, want: &Graph) {
        match v {
            Value::Array(items) => items.iter_mut().for_each(|x| self.value(x, want)),
            Value::Object(map) => {
                if let Some(n) = map.get_mut("$node") {
                    self.forgive(n, "labels", want);
                } else if let Some(r) = map.get_mut("$relationship") {
                    self.forgive(r, "type", want);
                } else {
                    map.values_mut().for_each(|x| self.value(x, want));
                }
            }
            _ => {}
        }
    }
}

/// The clock readings of one case. The recorder wrote a value that was the time of the case as
/// `{"$now": kind}` (`stable` in `tools/record_writes.py`): a datetime, a local datetime, or a
/// timestamp in milliseconds within 5 seconds of the case, or a text that reads as one, unless
/// the fixture or a parameter held that very value. The judge applies the same rule to what a
/// subject wrote and returned, so that `datetime()` and `timestamp()` compare equal to Neo4j's
/// whatever the time was. The marker does not say that the readings of one statement are one
/// value: a test of the database does (`one_clock_reading_for_a_whole_statement`).
pub struct Clock {
    /// Microseconds since 1970-01-01T00:00:00 UTC, when the case started and when it ended.
    start: i64,
    end: i64,
    /// Strings of the graph before the case and of the parameters: no clock readings.
    known: BTreeSet<String>,
}

/// The seconds, in microseconds, between the clock of the subject and the one of Neo4j.
const SLACK: i64 = 5_000_000;

fn unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn collect_strings(v: &Value, into: &mut BTreeSet<String>) {
    match v {
        Value::String(s) => {
            into.insert(s.clone());
        }
        Value::Array(items) => items.iter().for_each(|x| collect_strings(x, into)),
        Value::Object(map) => map.values().for_each(|x| collect_strings(x, into)),
        _ => {}
    }
}

impl Clock {
    /// A clock that starts now, for a case that starts from the graph that `generated` holds.
    pub fn start(generated: &GeneratedKeys, statements: &[Statement]) -> Clock {
        let mut known = BTreeSet::new();
        generated
            .before
            .nodes
            .iter()
            .chain(&generated.before.relationships)
            .for_each(|x| collect_strings(x, &mut known));
        statements
            .iter()
            .for_each(|s| collect_strings(&s.params, &mut known));
        let now = unix_micros();
        Clock {
            start: now,
            end: now,
            known,
        }
    }

    /// The case is over.
    pub fn stop(&mut self) {
        self.end = unix_micros();
    }

    fn within(&self, micros: i64) -> bool {
        self.start - SLACK <= micros && micros <= self.end + SLACK
    }

    fn is_now(&self, text: &str) -> bool {
        !self.known.contains(text)
            && humemdb_cypher::temporal::epoch_micros(text).is_some_and(|m| self.within(m))
    }

    /// `v` with each clock reading in it replaced by its marker.
    pub fn mark(&self, v: &mut Value) {
        let kind = match &*v {
            Value::Object(map) if map.len() == 1 => match map.iter().next() {
                Some((tag, Value::String(text)))
                    if matches!(tag.as_str(), "$datetime" | "$localdatetime")
                        && self.is_now(text) =>
                {
                    Some(tag[1..].to_owned())
                }
                _ => None,
            },
            Value::Number(n) => n
                .as_i64()
                .filter(|i| self.within(i.saturating_mul(1000)))
                .map(|_| "timestamp".to_owned()),
            Value::String(text) => {
                let b = text.as_bytes();
                let dated = b.len() > 10
                    && b[..4].iter().all(u8::is_ascii_digit)
                    && b[4] == b'-'
                    && b[10] == b'T';
                (dated && self.is_now(text)).then(|| "text".to_owned())
            }
            _ => None,
        };
        if let Some(kind) = kind {
            *v = json!({ "$now": kind });
            return;
        }
        match v {
            Value::Array(items) => items.iter_mut().for_each(|x| self.mark(x)),
            Value::Object(map) => map.values_mut().for_each(|x| self.mark(x)),
            _ => {}
        }
    }

    /// The nodes and relationships of `graph` with each clock reading replaced by its marker.
    pub fn graph(&self, graph: &mut Graph) {
        graph
            .nodes
            .iter_mut()
            .chain(&mut graph.relationships)
            .for_each(|x| self.mark(x));
    }
}

/// `id()` of an entity that the statement created is a number Neo4j chose: where the recorded
/// rows hold such an id, every id of both sides compares as an id and nothing more.
fn mask_ids(v: &mut Value) {
    match v {
        Value::Object(map) if map.contains_key("$id") => {
            map.insert("$id".into(), "unknown".into());
        }
        Value::Object(map) => map.values_mut().for_each(mask_ids),
        Value::Array(items) => items.iter_mut().for_each(mask_ids),
        _ => {}
    }
}

/// Every list in `v` in the order of its items' canonical texts.
fn sort_lists(v: &mut Value) {
    match v {
        Value::Array(items) => {
            items.iter_mut().for_each(sort_lists);
            items.sort_by_cached_key(canonical);
        }
        Value::Object(map) => map.values_mut().for_each(sort_lists),
        _ => {}
    }
}

/// A wrong answer that is a known fault of the parser and not of a case: it answers
/// `CALL (x) { ... }` with a syntax error where it should refuse it (#246).
pub fn known_wrong(case: &WriteCase, detail: &str) -> bool {
    detail.contains("raised SyntaxError")
        && case
            .statements
            .iter()
            .any(|s| s.statement.contains("CALL ("))
}

fn judge_statement(
    case: &WriteCase,
    statement: &Statement,
    answer: &Answer,
    response: &WriteResponse,
    fixture: &Fixture,
    generated: &GeneratedKeys,
    clock: &Clock,
) -> (Outcome, String) {
    let mut expected = answer.expected.clone();
    let response = match response.clone() {
        WriteResponse::Done {
            columns,
            mut rows,
            counters,
        } => {
            if matches!(expected, Expected::Rows { .. }) && counters != answer.counters {
                return (
                    Outcome::Wrong,
                    format!("counted {counters:?}, Neo4j {:?}", answer.counters),
                );
            }
            rows.iter_mut()
                .flatten()
                .for_each(|v| generated.value(v, &case.graph));
            rows.iter_mut().flatten().for_each(|v| clock.mark(v));
            let sets = label_sets(&fixture.mapping);
            rows.iter_mut()
                .flatten()
                .for_each(|v| sort_label_lists(v, &sets));
            if let Expected::Rows { rows: want, .. } = &mut expected
                && format!("{want:?}").contains("unknown")
            {
                want.iter_mut().flatten().for_each(mask_ids);
                rows.iter_mut().flatten().for_each(mask_ids);
            }
            if case.unordered_lists {
                if let Expected::Rows { rows: want, .. } = &mut expected {
                    want.iter_mut().flatten().for_each(sort_lists);
                }
                rows.iter_mut().flatten().for_each(sort_lists);
            }
            Response::Rows { columns, rows }
        }
        WriteResponse::Error { class, message } => Response::Error { class, message },
        WriteResponse::Refused { feature, fix } => Response::Refused { feature, fix },
    };
    judge(&expected, &response, statement.ordered)
}

/// The outcome of one case on a fresh copy of its fixture. `Err` is a fault of the harness.
pub fn run_case(
    case: &WriteCase,
    fixture: &Fixture,
    subject: &mut dyn WriteSubject,
) -> Result<(Outcome, String), String> {
    let fail = |e: rusqlite::Error| format!("{}: {e}", case.id);
    let db = fixture.open().map_err(fail)?;
    let before = dump(&db).map_err(fail)?;
    let generated = GeneratedKeys::of(&db, &fixture.mapping)?;
    let mut clock = Clock::start(&generated, &case.statements);
    if case.block {
        db.execute_batch("BEGIN IMMEDIATE").map_err(fail)?;
    }
    // A block stops after a refused statement, since the later ones would read a graph without its
    // write, and after the first one Neo4j failed: Neo4j then fails the whole transaction, where
    // HumemDB undoes that statement only (docs/transactions.md).
    let mut responses = Vec::new();
    for (statement, answer) in case.statements.iter().zip(&case.answers) {
        let Ok(response) =
            catch_unwind(AssertUnwindSafe(|| subject.write(statement, fixture, &db)))
        else {
            return Ok((Outcome::Wrong, "the subject panicked".into()));
        };
        let stop = matches!(response, WriteResponse::Refused { .. })
            || matches!(answer.expected, Expected::Error { .. });
        responses.push(response);
        if stop {
            break;
        }
    }
    clock.stop();
    let mut commit_failed = None;
    if case.block
        && let Err(e) = db.execute_batch("COMMIT")
    {
        commit_failed = Some(e.to_string());
        let _ = db.execute_batch("ROLLBACK");
    }
    if !db.is_autocommit() {
        return Ok((Outcome::Wrong, "a transaction is left open".into()));
    }
    if let Some(what) = broken(&db).map_err(fail)? {
        return Ok((Outcome::Wrong, what));
    }
    let judged: Vec<(Outcome, String)> = case
        .statements
        .iter()
        .zip(&case.answers)
        .zip(&responses)
        .map(|((s, a), r)| judge_statement(case, s, a, r, fixture, &generated, &clock))
        .collect();
    if let Some((i, (_, why))) = judged
        .iter()
        .enumerate()
        .find(|(_, (o, _))| *o == Outcome::Wrong)
    {
        return Ok((Outcome::Wrong, format!("statement {}: {why}", i + 1)));
    }
    // nothing was done: every row of every table is as it was
    let done = responses
        .iter()
        .any(|r| matches!(r, WriteResponse::Done { .. }));
    if !done && dump(&db).map_err(fail)? != before {
        return Ok((
            Outcome::Wrong,
            "a refused or failed case changed the database".into(),
        ));
    }
    if let Some(refused) = judged.iter().find(|(o, _)| *o == Outcome::Refused) {
        return Ok(refused.clone());
    }
    let error = judged.iter().find(|(o, _)| *o == Outcome::SameError);
    // the commit and the graph of such a block are the documented difference
    if case.block
        && let Some(error) = error
    {
        return Ok(error.clone());
    }
    if case.commit.is_some() != commit_failed.is_some() {
        return Ok((
            Outcome::Wrong,
            format!("commit: {commit_failed:?}, Neo4j {:?}", case.commit),
        ));
    }
    let mut graph = export(&db, &fixture.mapping)?;
    generated.graph(&mut graph, &case.graph);
    clock.graph(&mut graph);
    let got = graph.signature()?;
    let want = case.graph.signature()?;
    if got != want {
        let only = |a: &[String], b: &[String]| {
            a.iter()
                .find(|x| !b.contains(x))
                .cloned()
                .unwrap_or_else(|| "(none)".into())
        };
        return Ok((
            Outcome::Wrong,
            format!(
                "the graph differs: only here {}, only in Neo4j {}",
                only(&got, &want),
                only(&want, &got)
            ),
        ));
    }
    Ok(error.unwrap_or(&judged[0]).clone())
}

/// Run every write case on the subject.
pub fn run(suite: &WriteSuite, subject: &mut dyn WriteSubject) -> Result<Vec<CaseResult>, String> {
    suite
        .cases
        .iter()
        .map(|case| {
            let fixture = &suite.fixtures[&case.fixture];
            let (outcome, detail) = run_case(case, fixture, subject)?;
            Ok(CaseResult {
                suite: SUITE.to_owned(),
                group: case.group.clone(),
                id: case.id.clone(),
                outcome,
                detail,
            })
        })
        .collect()
}
