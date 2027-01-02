//! The adapter for `humemdb-cypher`: the harness's `mapping.json` to the compiler's mapping, then
//! `compile`, run, and decode into the tagged values of the README.
//!
//! Every node table comes along with all its labels, and a label or relationship type may be on
//! several tables (the model of `docs/research/cypher-mapping.md`). A table with a property of a
//! type the compiler has no value type for is left out, and so is every relationship type with
//! an end there. A statement that names one of them, or that has an untyped relationship where
//! something was left out, is refused here with the fix, since the compiler would see a smaller
//! graph than Neo4j did. Point properties come along as `ValueType::Point`, and the compiler
//! refuses a statement that reads one.

use std::collections::{BTreeMap, BTreeSet};

use humemdb_cypher::mapping::{
    End, FACTS_READ, FactRow, Mapping, NodeSource, Property, RECORD_READ, RECORD_TABLE, Recorded,
    RelationshipOrigin, RelationshipSource, SearchIndex, SearchKind, Similarity, ValueType,
};
use humemdb_cypher::plan::Bind;
use humemdb_cypher::resolve::Type;
use humemdb_cypher::syntax::ast;
use humemdb_cypher::write::Stopped;
use humemdb_cypher::{
    Access, CheckedValue, Dialect, Error, LABELS_KEY, Options, ParameterCheck, Program,
    REFUSAL_PREFIX, Step, TYPE_KEY, Unkept, compile_with_types,
};
use rusqlite::Connection;
use rusqlite::types::{Value as Sql, ValueRef};
use serde_json::{Map, Value};

use crate::writes::Counters;
use crate::{Case, Fixture, Response, Subject};

/// The compiler of `humemdb-cypher`, on SQLite.
#[derive(Debug, Default, Clone, Copy)]
pub struct Compiler;

const LEFT_OUT_FEATURE: &str = "read.match.multi_label";
const LEFT_OUT_FIX: &str = "the mapping model has no value type for a property of this table \
     (docs/research/cypher-mapping.md); map the column with a type it has";

/// A harness mapping in the compiler's form, and what could not come along.
#[derive(Debug, Clone, Default)]
pub struct Adapted {
    pub mapping: Mapping,
    pub left_out_labels: BTreeSet<String>,
    pub left_out_types: BTreeSet<String>,
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn value_type(t: &str) -> Option<ValueType> {
    Some(match t {
        "string" => ValueType::String,
        "integer" => ValueType::Integer,
        "float" => ValueType::Float,
        "boolean" => ValueType::Boolean,
        "list" | "map" => ValueType::Json,
        "vector" => ValueType::Vector,
        "date" => ValueType::Date,
        "datetime" => ValueType::DateTime,
        "localdatetime" => ValueType::LocalDateTime,
        "point" => ValueType::Point,
        _ => return None,
    })
}

fn properties(item: &Value) -> Option<Vec<Property>> {
    item["properties"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| {
            Some(Property {
                name: p["name"].as_str()?.to_owned(),
                column: p["column"].as_str()?.to_owned(),
                value_type: value_type(p["type"].as_str()?)?,
            })
        })
        .collect()
}

/// Turn the harness's `mapping.json` into the compiler's mapping.
pub fn adapt(m: &Value) -> Adapted {
    let nodes = m["nodes"].as_array().cloned().unwrap_or_default();
    let mut out = Adapted::default();
    let mut key_of: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for n in &nodes {
        let labels = strings(&n["labels"]);
        let table = n["table"].as_str().unwrap_or_default().to_owned();
        match properties(n) {
            Some(props) if !labels.is_empty() => {
                let key = strings(&n["key"]);
                key_of.insert(table.clone(), key.clone());
                out.mapping.nodes.push(NodeSource {
                    labels,
                    table,
                    key,
                    properties: props,
                });
            }
            _ => out.left_out_labels.extend(labels),
        }
    }
    // a statement that names a left-out label is refused below, so a table that carries it
    // and was kept never answers for it alone
    let rels = m["relationships"].as_array().cloned().unwrap_or_default();
    let mut sources = Vec::new();
    for r in &rels {
        let rel_type = r["type"].as_str().unwrap_or_default().to_owned();
        let table = r["table"].as_str().unwrap_or_default().to_owned();
        let end = |e: &Value| -> Option<End> {
            let table = e["table"].as_str()?;
            let key = key_of.get(table)?;
            Some(End {
                table: table.to_owned(),
                columns: strings(&e["columns"]),
                referenced: key.clone(),
            })
        };
        let (Some(from), Some(to), Some(props)) = (end(&r["from"]), end(&r["to"]), properties(r))
        else {
            out.left_out_types.insert(rel_type);
            continue;
        };
        let origin = if r["kind"] == "foreign_key" {
            RelationshipOrigin::ForeignKey { table }
        } else {
            RelationshipOrigin::Table {
                table,
                key: strings(&r["key"]),
            }
        };
        sources.push(RelationshipSource {
            rel_type,
            origin,
            from,
            to,
            properties: props,
            enforced: true,
        });
    }
    sources.retain(|s| !out.left_out_types.contains(&s.rel_type));
    out.mapping.relationships = sources;
    for s in m["search"].as_array().into_iter().flatten() {
        let text = |k: &str| s[k].as_str().unwrap_or_default().to_owned();
        let kind = match (s["kind"].as_str(), s["similarity"].as_str()) {
            (Some("fulltext"), _) => SearchKind::FullText,
            (Some("vector"), Some("euclidean")) => SearchKind::Vector(Similarity::Euclidean),
            (Some("vector"), _) => SearchKind::Vector(Similarity::Cosine),
            _ => continue,
        };
        out.mapping.search.push(SearchIndex {
            name: text("name"),
            kind,
            table: text("table"),
            search_table: text("search_table"),
            key_table: s["key_table"].as_str().map(str::to_owned),
            columns: strings(&s["columns"]),
            tokenizer: s["tokenizer"].as_str().map(str::to_owned),
            graph: matches!(kind, SearchKind::Vector(_)).then(Default::default),
        });
    }
    out
}

/// Labels and relationship types a statement names, and whether a relationship has no type.
#[derive(Debug, Default)]
struct Uses {
    labels: BTreeSet<String>,
    types: BTreeSet<String>,
    untyped: bool,
}

impl Uses {
    fn path(&mut self, p: &ast::PathPattern) {
        self.node(&p.start);
        for (r, n) in &p.steps {
            if r.types.is_empty() {
                self.untyped = true;
            }
            self.types.extend(r.types.iter().map(|t| t.text.clone()));
            if let Some(ast::Properties::Map(es)) = &r.properties {
                es.iter().for_each(|(_, e)| self.expr(e));
            }
            self.node(n);
        }
    }

    fn node(&mut self, n: &ast::NodePattern) {
        self.labels.extend(n.labels.iter().map(|l| l.text.clone()));
        if let Some(ast::Properties::Map(es)) = &n.properties {
            es.iter().for_each(|(_, e)| self.expr(e));
        }
    }

    fn expr(&mut self, e: &ast::Expr) {
        use ast::ExprKind as K;
        match &e.kind {
            K::List(xs) => xs.iter().for_each(|x| self.expr(x)),
            K::Map(es) => es.iter().for_each(|(_, x)| self.expr(x)),
            K::Property(b, _) | K::Unary(_, b) => self.expr(b),
            K::IsNull { operand, .. } => self.expr(operand),
            K::Index(a, b) | K::Binary(_, a, b) => {
                self.expr(a);
                self.expr(b);
            }
            K::Function { arguments, .. } => arguments.iter().for_each(|x| self.expr(x)),
            K::Case {
                subject,
                branches,
                otherwise,
            } => {
                subject.iter().for_each(|x| self.expr(x));
                for (a, b) in branches {
                    self.expr(a);
                    self.expr(b);
                }
                otherwise.iter().for_each(|x| self.expr(x));
            }
            K::Pattern(p) => self.path(p),
            K::Subquery {
                patterns,
                where_clause,
                ..
            } => {
                patterns.iter().for_each(|p| self.path(p));
                where_clause.iter().for_each(|x| self.expr(x));
            }
            K::MapProjection { items, .. } => {
                for it in items {
                    if let ast::MapProjectionItem::Entry(_, x) = it {
                        self.expr(x);
                    }
                }
            }
            _ => {}
        }
    }

    fn query(q: &ast::Query) -> Uses {
        let mut u = Uses::default();
        for c in q.read_clauses() {
            match c {
                ast::Clause::Match(m) => {
                    m.patterns.iter().for_each(|p| u.path(p));
                    m.where_clause.iter().for_each(|w| u.expr(w));
                }
                ast::Clause::Unwind(w) => u.expr(&w.expression),
                ast::Clause::Create(c) => c.patterns.iter().for_each(|p| u.path(p)),
                ast::Clause::Merge(m) => {
                    u.path(&m.pattern);
                    for item in m.on_create.iter().chain(&m.on_match) {
                        match item {
                            ast::SetItem::Property { value, .. } => {
                                value.iter().for_each(|v| u.expr(v));
                            }
                            ast::SetItem::Map { value, .. } => u.expr(value),
                        }
                    }
                }
                ast::Clause::Set(s) => s.items.iter().for_each(|item| match item {
                    ast::SetItem::Property { value, .. } => {
                        value.iter().for_each(|v| u.expr(v));
                    }
                    ast::SetItem::Map { value, .. } => u.expr(value),
                }),
                ast::Clause::Delete(d) => d.targets.iter().for_each(|t| u.expr(t)),
                ast::Clause::Union { .. } | ast::Clause::Subquery { .. } => {}
                ast::Clause::Call(c) => {
                    c.arguments.iter().for_each(|a| u.expr(a));
                    c.where_clause.iter().for_each(|w| u.expr(w));
                }
                ast::Clause::With(p) | ast::Clause::Return(p) => {
                    p.items.iter().for_each(|i| u.expr(&i.expression));
                    p.order_by.iter().for_each(|s| u.expr(&s.expression));
                    p.where_clause.iter().for_each(|w| u.expr(w));
                }
            }
        }
        u
    }
}

/// The types of a case's parameter values, which the statement is compiled for.
pub fn parameter_types(params: &Value) -> BTreeMap<String, humemdb_cypher::resolve::Type> {
    params
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| (k.clone(), json_type(v)))
        .collect()
}

/// The Cypher type of a value in the README's tagged JSON.
fn json_type(v: &Value) -> humemdb_cypher::resolve::Type {
    use humemdb_cypher::resolve::Type;
    match v {
        Value::Null => Type::Null,
        Value::Bool(_) => Type::Boolean,
        Value::Number(n) if n.is_i64() => Type::Integer,
        Value::Number(_) => Type::Float,
        Value::String(_) => Type::String,
        Value::Array(items) => Type::list_of(items.iter().map(json_type)),
        Value::Object(o) => match o.iter().next() {
            Some((k, x)) if o.len() == 1 && k.starts_with('$') => match k.as_str() {
                "$date" => Type::Date,
                "$datetime" => Type::DateTime,
                "$localdatetime" => Type::LocalDateTime,
                _ => json_type(x),
            },
            _ => Type::Map,
        },
    }
}

/// The statements that create, for each mapped temporal column, the index that finds values in
/// another form than the standard one (`humemdb_cypher::temporal`).
pub fn temporal_indexes(mapping: &Value) -> String {
    use humemdb_cypher::temporal::{Form, index_ddl};
    let m = adapt(mapping).mapping;
    let nodes = m.nodes.iter().map(|n| (&n.table, &n.properties));
    let relationships = m.relationships.iter().map(|r| {
        let (RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table }) =
            &r.origin;
        (table, &r.properties)
    });
    let mut out = std::collections::BTreeSet::new();
    for (table, properties) in nodes.chain(relationships) {
        for p in properties {
            let form = match p.value_type {
                ValueType::Date => Form::Date,
                ValueType::DateTime => Form::DateTime,
                ValueType::LocalDateTime => Form::LocalDateTime,
                _ => continue,
            };
            out.insert(format!("{};\n", index_ddl(table, &p.column, form)));
        }
    }
    out.into_iter().collect()
}

/// A parameter without its tags: a temporal value as its ISO text, a datetime as HumemDB binds it.
fn plain(v: &Value) -> Value {
    match v {
        Value::Object(o)
            if o.len() == 1 && o.keys().all(|k| k == "$datetime" || k == "$localdatetime") =>
        {
            match o.values().next() {
                Some(Value::String(s)) => Value::String(
                    humemdb_cypher::temporal::parameter_text(s).unwrap_or_else(|| s.clone()),
                ),
                x => x.cloned().unwrap_or(Value::Null),
            }
        }
        Value::Object(o) if o.len() == 1 && o.keys().all(|k| k.starts_with('$')) => {
            o.values().next().cloned().unwrap_or(Value::Null)
        }
        Value::Array(a) => Value::Array(a.iter().map(plain).collect()),
        Value::Object(o) => Value::Object(o.iter().map(|(k, x)| (k.clone(), plain(x))).collect()),
        v => v.clone(),
    }
}

/// What `ParameterCheck::MapEntries` asks of a parameter in the README's tagged JSON: whether it
/// is null, or a map (with `list`, a list of maps and nulls), and whether a value under one of
/// `keys` holds a date or a datetime. JSON has no bytes, so a key of `bytes` takes null alone.
fn checked_maps(v: &Value, list: bool, keys: &[String], bytes: &[String]) -> CheckedValue {
    fn tagged(o: &serde_json::Map<String, Value>) -> bool {
        o.len() == 1 && o.keys().all(|k| k.starts_with('$'))
    }
    fn temporal(v: &Value) -> bool {
        match v {
            Value::Array(a) => a.iter().any(temporal),
            Value::Object(o) => tagged(o) || o.values().any(temporal),
            _ => false,
        }
    }
    let maps = match v {
        Value::Null => return CheckedValue::Null,
        Value::Array(items) if list => items.as_slice(),
        Value::Object(_) if !list => std::slice::from_ref(v),
        _ => return CheckedValue::Other,
    };
    let mut found = None;
    for map in maps {
        match map {
            Value::Null => {}
            Value::Object(o) if !tagged(o) => {
                if keys.iter().filter_map(|k| o.get(k)).any(temporal) {
                    found = Some(Unkept::Temporal);
                }
                if bytes.iter().filter_map(|k| o.get(k)).any(|v| !v.is_null()) {
                    found = Some(Unkept::NotBytes);
                }
            }
            _ => return CheckedValue::Other,
        }
    }
    CheckedValue::Maps(found)
}

/// A parameter as SQLite takes it: temporal values as their ISO text, lists and maps as JSON.
fn bind(v: &Value, json: bool) -> Sql {
    let v = plain(v);
    if json {
        return Sql::Text(v.to_string());
    }
    match v {
        Value::Null => Sql::Null,
        Value::Bool(b) => Sql::Integer(b as i64),
        Value::Number(n) => match n.as_i64() {
            Some(i) => Sql::Integer(i),
            None => Sql::Real(n.as_f64().unwrap_or(f64::NAN)),
        },
        Value::String(s) => Sql::Text(s),
        v => Sql::Text(v.to_string()),
    }
}

impl Adapted {
    /// The value types of the properties of a node with these labels, or of a relationship of
    /// this type.
    fn property_types(&self, owner: &[String], node: bool) -> BTreeMap<String, ValueType> {
        let props: Vec<&Property> = if node {
            let mut want = owner.to_vec();
            want.sort();
            self.mapping
                .nodes
                .iter()
                .filter(|n| {
                    let mut have = n.labels.clone();
                    have.sort();
                    have == want
                })
                .flat_map(|n| &n.properties)
                .collect()
        } else {
            self.mapping
                .relationships
                .iter()
                .filter(|r| owner.first() == Some(&r.rel_type))
                .flat_map(|r| &r.properties)
                .collect()
        };
        props
            .into_iter()
            .map(|p| (p.name.clone(), p.value_type))
            .collect()
    }

    /// An `id()` of the compiler (`["table", key...]`, or `["TYPE", "table", key...]` for a
    /// relationship) as the README's `{"$id": "<table>:<key>"}`.
    fn fixture_id(&self, v: Value) -> Value {
        let Some(Value::Array(parts)) = v.as_str().and_then(|s| serde_json::from_str(s).ok())
        else {
            return v;
        };
        let text = |x: &Value| match x {
            Value::String(s) => s.clone(),
            x => x.to_string(),
        };
        let is_node = parts
            .first()
            .and_then(Value::as_str)
            .is_some_and(|t| self.mapping.node_of(t).is_some());
        let skip = if is_node { 0 } else { 1 };
        let id: Vec<String> = parts.iter().skip(skip).map(text).collect();
        serde_json::json!({ "$id": id.join(":") })
    }

    /// A value parsed from the compiler's JSON, with nodes, relationships, and their dates in
    /// the tagged form.
    fn tag(&self, v: Value) -> Value {
        match v {
            Value::Array(a) => Value::Array(a.into_iter().map(|x| self.tag(x)).collect()),
            Value::Object(mut o) => {
                let labels = o.remove(LABELS_KEY);
                let rel_type = o.remove(TYPE_KEY);
                let (owner, node) = match (&labels, &rel_type) {
                    (Some(Value::Array(l)), _) => (
                        Some(
                            l.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect(),
                        ),
                        true,
                    ),
                    (_, Some(Value::String(t))) => (Some(vec![t.clone()]), false),
                    _ => (None, false),
                };
                let Some(owner) = owner else {
                    return Value::Object(o.into_iter().map(|(k, x)| (k, self.tag(x))).collect());
                };
                let types = self.property_types(&owner, node);
                let props: Map<String, Value> = o
                    .into_iter()
                    .map(|(k, x)| {
                        let x = match (types.get(&k), x) {
                            (Some(ValueType::DateTime), Value::String(s)) => {
                                serde_json::json!({ "$datetime": s })
                            }
                            (Some(ValueType::LocalDateTime), Value::String(s)) => {
                                serde_json::json!({ "$localdatetime": s })
                            }
                            (Some(ValueType::Date), Value::String(s)) => {
                                serde_json::json!({ "$date": s })
                            }
                            (_, x) => x,
                        };
                        (k, x)
                    })
                    .collect();
                if node {
                    serde_json::json!({"$node": {"labels": labels, "properties": props}})
                } else {
                    serde_json::json!({"$relationship": {"type": owner[0], "properties": props}})
                }
            }
            v => v,
        }
    }

    fn decode(&self, v: ValueRef<'_>, ty: &Type) -> Value {
        let value = restore(self.decode_stored(v, ty));
        if *ty == Type::Path && !value.is_null() {
            serde_json::json!({"$path": value})
        } else {
            value
        }
    }

    fn decode_stored(&self, v: ValueRef<'_>, ty: &Type) -> Value {
        match v {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(i) if *ty == Type::Boolean => Value::Bool(i != 0),
            ValueRef::Integer(i) => Value::from(i),
            ValueRef::Real(f) => Value::from(f),
            ValueRef::Text(t) => {
                let s = String::from_utf8_lossy(t).into_owned();
                match ty {
                    Type::Date => serde_json::json!({ "$date": s }),
                    Type::DateTime => serde_json::json!({ "$datetime": s }),
                    Type::LocalDateTime => serde_json::json!({ "$localdatetime": s }),
                    t if t.is_json() => match serde_json::from_str::<Value>(&s) {
                        Ok(v) => {
                            let v = self.tag(v);
                            match t.element() {
                                Type::DateTime => tag_list(v, "$datetime"),
                                Type::LocalDateTime => tag_list(v, "$localdatetime"),
                                Type::Date => tag_list(v, "$date"),
                                _ => v,
                            }
                        }
                        Err(_) => Value::String(s),
                    },
                    _ => Value::String(s),
                }
            }
            ValueRef::Blob(b) => Value::String(b.iter().map(|x| format!("{x:02x}")).collect()),
        }
    }
}

/// Each key of a datetime parameter in a result back as the datetime.
fn restore(v: Value) -> Value {
    match v {
        Value::String(s) => Value::String(humemdb_cypher::temporal::restore(&s).unwrap_or(s)),
        Value::Array(a) => Value::Array(a.into_iter().map(restore).collect()),
        Value::Object(o) => Value::Object(o.into_iter().map(|(k, x)| (k, restore(x))).collect()),
        v => v,
    }
}

fn tag_list(v: Value, tag: &str) -> Value {
    match v {
        Value::Array(a) => Value::Array(
            a.into_iter()
                .map(|x| match x {
                    Value::String(s) => serde_json::json!({ tag: s }),
                    x => x,
                })
                .collect(),
        ),
        v => v,
    }
}

/// The record of what HumemDB's schema commands created in `db`, as a caller reads it before it
/// compiles: empty when the record table does not exist yet.
pub fn read_record(db: &Connection) -> rusqlite::Result<Vec<Recorded>> {
    let exists: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        [RECORD_TABLE],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    let mut st = db.prepare(RECORD_READ)?;
    st.query_map([], |r| {
        let name: String = r.get(0)?;
        let index = humemdb_cypher::vector_index_name(&name);
        Ok(Recorded {
            graph: if r.get_ref(1)?.as_str()? == "VECTOR" {
                Some(humemdb_vector::graph_settings(db, &index)?)
            } else {
                None
            },
            vector_type: humemdb_vector::vector_type(db, &index)?,
            name,
            kind: r.get(1)?,
            entity: r.get(2)?,
            table: r.get(3)?,
            columns: r.get(4)?,
            similarity: r.get(5)?,
            dimensions: r.get(6)?,
            tokenizer: r.get(7)?,
            object_type: r.get(8)?,
            object: r.get(9)?,
            sql: r.get(10)?,
        })
    })?
    .collect()
}

/// The response for an error SQLite raised: Neo4j's error when a function of
/// `humemdb_cypher::functions` raised it.
fn sqlite_error(e: &rusqlite::Error, sql: &str) -> Response {
    if let rusqlite::Error::SqliteFailure(_, Some(m)) = e
        && let Some((code, message)) = humemdb_cypher::functions::raised(m)
    {
        return stopped_by(code.into(), message.into());
    }
    Response::Error {
        class: "SQLite".into(),
        message: format!("{e} in {sql}"),
    }
}

/// The response for the row a check returned: Neo4j's error, or a refusal when the code starts
/// with `REFUSAL_PREFIX`.
fn stopped_by(code: String, message: String) -> Response {
    match code.strip_prefix(REFUSAL_PREFIX) {
        Some(feature) => Response::Refused {
            feature: feature.into(),
            fix: message,
        },
        None => Response::Error {
            class: code.rsplit('.').next().unwrap_or_default().into(),
            message,
        },
    }
}

/// Make a vector index as [`Step::CreateVectorIndex`] asks.
pub fn make_vector_index(
    db: &Connection,
    new: &humemdb_cypher::NewVectorIndex,
) -> rusqlite::Result<()> {
    if humemdb_vector::has_index(db, &new.index)? {
        return Ok(());
    }
    let metric = match new.similarity {
        Similarity::Cosine => humemdb_vector::Metric::Cosine,
        Similarity::Euclidean => humemdb_vector::Metric::L2,
    };
    let vectors = humemdb_vector::Vectors {
        dimensions: new.dimensions.and_then(|d| usize::try_from(d).ok()),
        vector_type: new.vector_type,
    };
    match &new.keys {
        None => humemdb_vector::create_index_with(
            db,
            &new.index,
            &new.table,
            &new.column,
            vectors,
            metric,
            new.graph,
        ),
        Some((table, column)) => humemdb_vector::create_index_over_keys_with(
            db,
            &new.index,
            &new.table,
            humemdb_vector::Keys { table, column },
            &new.column,
            vectors,
            metric,
            new.graph,
        ),
    }
}

/// Run the steps of a schema command inside one savepoint, as a runner does: a check that
/// returns a row stops it with the Neo4j code and message of that row (or the refusal), and a
/// unique index over values that repeat is where Neo4j raises `ConstraintCreationFailed`.
fn execute(db: &Connection, steps: &[Step]) -> Response {
    let mut stopped: Option<(String, String)> = None;
    let mut run = || -> rusqlite::Result<()> {
        db.execute_batch("SAVEPOINT humemdb_program")?;
        for s in steps {
            match s {
                Step::Check { sql, binds } if binds.is_empty() => {
                    let row = db
                        .prepare(sql)?
                        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                        .next()
                        .transpose()?;
                    if let Some(row) = row {
                        stopped = Some(row);
                        return Err(rusqlite::Error::QueryReturnedNoRows);
                    }
                }
                Step::Execute { sql, binds } if binds.is_empty() => db.execute_batch(sql)?,
                Step::CreateVectorIndex(new) => make_vector_index(db, new)?,
                Step::DropVectorIndex { index } => humemdb_vector::drop_index(db, index)?,
                Step::CheckLegacyAlter { message, .. } => {
                    if db.pragma_query_value(None, "legacy_alter_table", |r| r.get::<_, bool>(0))? {
                        return Err(rusqlite::Error::InvalidParameterName(message.clone()));
                    }
                }
                Step::RenameVectorIndex { index, to } => {
                    humemdb_vector::table_renamed(db, index, to)?
                }
                other => {
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "a schema program with another step: {other:?}"
                    )));
                }
            }
        }
        db.execute_batch("RELEASE humemdb_program")
    };
    match run() {
        Ok(()) => Response::Rows {
            columns: Vec::new(),
            rows: Vec::new(),
        },
        Err(e) => {
            let _ = db.execute_batch("ROLLBACK TO humemdb_program; RELEASE humemdb_program");
            if let Some((code, message)) = stopped {
                return stopped_by(code, message);
            }
            let unique = matches!(&e, rusqlite::Error::SqliteFailure(f, _)
                if f.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE);
            Response::Error {
                class: if unique {
                    "ConstraintCreationFailed"
                } else {
                    "SQLite"
                }
                .into(),
                message: e.to_string(),
            }
        }
    }
}

impl Compiler {
    pub fn answer(
        &self,
        statement: &str,
        params: &Value,
        ad: &Adapted,
        db: &Connection,
    ) -> Response {
        let (program, id_columns) = match self.compiled(statement, params, ad) {
            Ok(compiled) => compiled,
            Err(response) => return response,
        };
        match program.access {
            Access::Schema => execute(db, &program.steps),
            Access::Write => match write(&program, params, ad, db, &id_columns) {
                Ok((columns, rows, _)) => Response::Rows { columns, rows },
                Err(response) => response,
            },
            _ => self.read(&program, params, ad, db, &id_columns),
        }
    }

    /// The program of a statement, with its parameters checked, and which columns of its
    /// result are ids; else the response that ends it here.
    pub(crate) fn compiled(
        &self,
        statement: &str,
        params: &Value,
        ad: &Adapted,
    ) -> Result<(Program, Vec<usize>), Response> {
        let mut id_columns = Vec::new();
        if let Ok(tree) = humemdb_cypher::syntax::parse(statement) {
            // the columns of a UNION have the order of its first part
            let first = tree
                .clauses
                .split(|c| matches!(c, ast::Clause::Union { .. }))
                .next();
            if let Some(ast::Clause::Return(p)) = first.and_then(<[_]>::last) {
                for (i, it) in p.items.iter().enumerate() {
                    if let ast::ExprKind::Function { name, .. } = &it.expression.kind {
                        let n = name.text.to_ascii_lowercase();
                        if n == "id" || n == "elementid" {
                            id_columns.push(i);
                        }
                    }
                }
            }
            let u = Uses::query(&tree);
            let named = u
                .labels
                .iter()
                .chain(&u.types)
                .find(|x| ad.left_out_labels.contains(*x) || ad.left_out_types.contains(*x));
            let open = u.untyped && !ad.left_out_types.is_empty();
            if named.is_some() || open {
                return Err(Response::Refused {
                    feature: LEFT_OUT_FEATURE.into(),
                    fix: LEFT_OUT_FIX.into(),
                });
            }
        }
        let types = parameter_types(params);
        let program = match compile_with_types(
            statement,
            &ad.mapping,
            Dialect::Sqlite,
            &Options::default(),
            &types,
        ) {
            Ok(p) => p,
            Err(Error::Unsupported(u)) => {
                return Err(Response::Refused {
                    feature: u.feature.into(),
                    fix: u.fix.unwrap_or_default().into(),
                });
            }
            Err(Error::Syntax(e)) => {
                return Err(Response::Error {
                    class: "SyntaxError".into(),
                    message: e.to_string(),
                });
            }
            Err(Error::Semantic(e)) => {
                return Err(Response::Error {
                    class: e.code.into(),
                    message: e.message.to_string(),
                });
            }
            Err(e) => {
                return Err(Response::Error {
                    class: "Mapping".into(),
                    message: e.to_string(),
                });
            }
        };
        for p in &program.parameters {
            if params.get(&p.name).is_none() && !humemdb_cypher::temporal::is_runner_filled(&p.name)
            {
                return Err(Response::Error {
                    class: "ParameterMissing".into(),
                    message: format!("expected parameter(s): {}", p.name),
                });
            }
        }
        // the checks of the parameters come before any step, as the crate docs ask of a runner
        for p in &program.parameters {
            let Some(check) = &p.check else { continue };
            let v = plain(&params[&p.name]);
            let value = match check {
                ParameterCheck::NonNegativeInteger => match v.as_i64() {
                    Some(n) => CheckedValue::Integer(n),
                    None if v.is_null() => CheckedValue::Null,
                    None => CheckedValue::Other,
                },
                ParameterCheck::MapEntries {
                    list, keys, bytes, ..
                } => checked_maps(&params[&p.name], *list, keys, bytes),
                other => {
                    return Err(Response::Error {
                        class: "Program".into(),
                        message: format!("a parameter check this runner does not know: {other:?}"),
                    });
                }
            };
            if let Some((code, message)) = check.violation(&p.name, value) {
                return Err(stopped_by(code, message));
            }
        }
        Ok((program, id_columns))
    }

    fn read(
        &self,
        program: &Program,
        params: &Value,
        ad: &Adapted,
        db: &Connection,
        id_columns: &[usize],
    ) -> Response {
        let filled = with_literals(program, params);
        let filled = match with_clock(program, &filled, db) {
            Ok(Ok(filled)) => filled,
            Ok(Err(response)) => return response,
            Err(e) => return sqlite_error(&e, "the clock"),
        };
        let params = &filled;
        // a search starts with checks, run inside the savepoint a runner opens (which also makes
        // a vector search see the rows its own transaction wrote)
        let _ = db.execute_batch("SAVEPOINT humemdb_program");
        let release = || {
            let _ = db.execute_batch("RELEASE humemdb_program");
        };
        for s in &program.steps {
            let Step::Check { sql, binds } = s else {
                continue;
            };
            let values: Vec<Sql> = binds
                .iter()
                .map(|b| bind(&params[&b.parameter], b.json))
                .collect();
            let row = db.prepare(sql).and_then(|mut st| {
                st.query_map(rusqlite::params_from_iter(values.iter()), |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .next()
                .transpose()
            });
            match row {
                Ok(None) => {}
                Ok(Some((code, message))) => {
                    release();
                    return stopped_by(code, message);
                }
                Err(e) => {
                    release();
                    return Response::Error {
                        class: "SQLite".into(),
                        message: format!("{e} in {sql}"),
                    };
                }
            }
        }
        let response = self.query(program, params, ad, db, id_columns);
        release();
        response
    }

    fn query(
        &self,
        program: &humemdb_cypher::Program,
        params: &Value,
        ad: &Adapted,
        db: &Connection,
        id_columns: &[usize],
    ) -> Response {
        let Some((sql, binds)) = program.steps.iter().find_map(|s| match s {
            Step::Query { sql, binds } => Some((sql, binds)),
            _ => None,
        }) else {
            return Response::Error {
                class: "Program".into(),
                message: "no step".into(),
            };
        };
        let values: Vec<Sql> = binds
            .iter()
            .map(|b| bind(&params[&b.parameter], b.json))
            .collect();
        let run = || -> rusqlite::Result<Vec<Vec<Value>>> {
            let mut st = db.prepare(sql)?;
            let mut rows = st.query(rusqlite::params_from_iter(values.iter()))?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let mut r = Vec::new();
                for (i, c) in program.columns.iter().enumerate() {
                    r.push(ad.decode(row.get_ref(i)?, &c.ty));
                }
                out.push(r);
            }
            Ok(out)
        };
        match run() {
            Ok(mut rows) => {
                for r in &mut rows {
                    for &i in id_columns {
                        r[i] = ad.fixture_id(std::mem::take(&mut r[i]));
                    }
                }
                Response::Rows {
                    columns: program.columns.iter().map(|c| c.name.clone()).collect(),
                    rows,
                }
            }
            Err(e) => sqlite_error(&e, sql),
        }
    }
}

/// Tell the mapping the type that the database declares each compared column with, as HumemDB
/// does: a search of a path needs to know that a reference column has its key's affinity.
pub fn declare_types(ad: &mut Adapted, db: &Connection) {
    for (table, column) in ad.mapping.compared_columns() {
        if let Ok((Some(d), ..)) = db.column_metadata(None, table.as_str(), column.as_str()) {
            ad.mapping
                .declare(&table, &column, Some(&d.to_string_lossy()));
        }
    }
}

/// Make a mapping ready for the database it is used on, as HumemDB does: the record of the
/// schema commands, the collation of each compared column, and the facts of each table of nodes
/// and of relationships.
pub fn prepare(ad: &mut Adapted, db: &Connection) -> Result<(), Response> {
    let failed = |e: rusqlite::Error, sql: &str| Response::Error {
        class: "SQLite".into(),
        message: format!("{e} in {sql}"),
    };
    ad.mapping
        .record(read_record(db).map_err(|e| failed(e, RECORD_READ))?);
    for (table, column) in ad.mapping.compared_columns() {
        let name = db
            .column_metadata(None, table.as_str(), column.as_str())
            .ok()
            .and_then(|(_, collation, ..)| collation)
            .map(|c| c.to_string_lossy().into_owned());
        ad.mapping.collate(&table, &column, name.as_deref());
    }
    declare_types(ad, db);
    let tables: BTreeSet<String> =
        ad.mapping
            .nodes
            .iter()
            .map(|n| n.table.clone())
            .chain(ad.mapping.relationships.iter().map(|r| match &r.origin {
                RelationshipOrigin::Table { table, .. }
                | RelationshipOrigin::ForeignKey { table } => table.clone(),
            }))
            .collect();
    for table in tables {
        let rows = || -> rusqlite::Result<Vec<FactRow>> {
            db.prepare(FACTS_READ)?
                .query_map([&table], |r| {
                    Ok(FactRow {
                        what: r.get(0)?,
                        name: r.get(1)?,
                        first: r.get(2)?,
                        second: r.get(3)?,
                        third: r.get(4)?,
                        text: r.get(5)?,
                    })
                })?
                .collect()
        };
        let rows = rows().map_err(|e| failed(e, FACTS_READ))?;
        ad.mapping.describe(&table, rows);
    }
    Ok(())
}

/// What a write returned: its columns, rows, and counters.
pub(crate) type Written = (Vec<String>, Vec<Vec<Value>>, Counters);

/// Run the program of a write as a runner does: in a transaction of its own that takes the
/// write lock first, unless one is open, and in a savepoint that a failure rolls back.
pub(crate) fn write(
    program: &Program,
    params: &Value,
    ad: &Adapted,
    db: &Connection,
    id_columns: &[usize],
) -> Result<Written, Response> {
    let failed = |e: rusqlite::Error| write_error(&e, "the transaction");
    let filled = with_literals(program, params);
    let params = &filled;
    let with_clock = with_clock(program, params, db).map_err(failed)??;
    let params = &with_clock;
    let own = db.is_autocommit();
    if own {
        db.execute_batch("BEGIN IMMEDIATE").map_err(failed)?;
    }
    db.execute_batch("SAVEPOINT humemdb_program")
        .map_err(failed)?;
    let out = write_steps(program, params, ad, db, id_columns, own).and_then(|written| {
        db.execute_batch("RELEASE humemdb_program")
            .map_err(failed)?;
        if own {
            db.execute_batch("COMMIT").map_err(failed)?;
        }
        Ok(written)
    });
    if out.is_err() {
        // each fails where there is nothing left to undo
        let _ = db.execute_batch("ROLLBACK TO humemdb_program; RELEASE humemdb_program");
        if own && !db.is_autocommit() {
            db.execute_batch("ROLLBACK").map_err(failed)?;
        }
    }
    out
}

/// A table's constraint is Neo4j's `ConstraintValidationFailed`.
fn write_error(e: &rusqlite::Error, sql: &str) -> Response {
    match e {
        rusqlite::Error::SqliteFailure(f, _)
            if f.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            Response::Error {
                class: "ConstraintValidationFailed".into(),
                message: e.to_string(),
            }
        }
        e => sqlite_error(e, sql),
    }
}

fn write_steps(
    program: &Program,
    params: &Value,
    ad: &Adapted,
    db: &Connection,
    id_columns: &[usize],
    own: bool,
) -> Result<Written, Response> {
    let values = |binds: &[Bind]| -> Vec<Sql> {
        binds
            .iter()
            .map(|b| bind(&params[&b.parameter], b.json))
            .collect()
    };
    let mut rows = Vec::new();
    let mut counters = Counters::default();
    for step in &program.steps {
        match step {
            Step::Check { sql, binds } => {
                let row = db
                    .prepare(sql)
                    .and_then(|mut st| {
                        st.query_map(rusqlite::params_from_iter(values(binds)), |r| {
                            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                        })?
                        .next()
                        .transpose()
                    })
                    .map_err(|e| sqlite_error(&e, sql))?;
                if let Some((code, message)) = row {
                    return Err(stopped_by(code, message));
                }
            }
            Step::Execute { sql, binds } => {
                db.execute(sql, rusqlite::params_from_iter(values(binds)))
                    .map_err(|e| write_error(&e, sql))?;
            }
            Step::Hold { columns } => {
                humemdb_cypher::write::hold(&mut Host(db), columns)
                    .map_err(|e| write_error(&e, "hold"))?;
            }
            Step::Carry { columns } => {
                humemdb_cypher::write::hold_carried(&mut Host(db), columns)
                    .map_err(|e| write_error(&e, "hold"))?;
            }
            Step::Gone { columns } => {
                humemdb_cypher::write::hold_gone(&mut Host(db), columns)
                    .map_err(|e| write_error(&e, "hold"))?;
            }
            Step::Create(create) => {
                let done = humemdb_cypher::write::create(&mut Host(db), create)
                    .map_err(|e| write_stopped(e, "CREATE"))?;
                counters.nodes_created += done.counters.nodes_created;
                counters.relationships_created += done.counters.relationships_created;
                counters.properties_set += done.counters.properties_set;
            }
            Step::Merge(merge) => {
                let done = humemdb_cypher::write::merge(&mut Host(db), merge, &values)
                    .map_err(|e| write_stopped(e, "MERGE"))?;
                counters.nodes_created += done.counters.nodes_created;
                counters.relationships_created += done.counters.relationships_created;
                counters.properties_set += done.counters.properties_set;
            }
            Step::Set(set) => {
                let done = humemdb_cypher::write::set(&mut Host(db), set, &values)
                    .map_err(|e| write_stopped(e, "SET"))?;
                counters.properties_set += done.properties_set;
            }
            Step::Delete(delete) => {
                let done = humemdb_cypher::write::delete(&mut Host(db), delete)
                    .map_err(|e| write_stopped(e, "DELETE"))?;
                counters.nodes_deleted += done.nodes_deleted;
                counters.relationships_deleted += done.relationships_deleted;
            }
            Step::Guard { sql, feature, fix } => {
                let row = db
                    .prepare(sql)
                    .and_then(|mut st| {
                        st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                            .next()
                            .transpose()
                    })
                    .map_err(|e| sqlite_error(&e, sql))?;
                if let Some((code, message)) = row {
                    return Err(if own {
                        stopped_by(code, message)
                    } else {
                        Response::Refused {
                            feature: (*feature).into(),
                            fix: fix.clone(),
                        }
                    });
                }
            }
            Step::Notice { sql } => {
                db.prepare(sql)
                    .and_then(|mut st| st.exists([]))
                    .map_err(|e| sqlite_error(&e, sql))?;
            }
            Step::Query { sql, binds } => {
                let mut run = || -> rusqlite::Result<()> {
                    let mut st = db.prepare(sql)?;
                    let mut found = st.query(rusqlite::params_from_iter(values(binds)))?;
                    while let Some(row) = found.next()? {
                        let mut r = Vec::new();
                        for (i, c) in program.columns.iter().enumerate() {
                            r.push(ad.decode(row.get_ref(i)?, &c.ty));
                        }
                        for &i in id_columns {
                            r[i] = ad.fixture_id(std::mem::take(&mut r[i]));
                        }
                        rows.push(r);
                    }
                    Ok(())
                };
                run().map_err(|e| sqlite_error(&e, sql))?;
            }
            other => {
                return Err(Response::Error {
                    class: "Program".into(),
                    message: format!("a step this runner does not know: {other:?}"),
                });
            }
        }
    }
    let columns = program.columns.iter().map(|c| c.name.clone()).collect();
    Ok((columns, rows, counters))
}

/// The response for a write that stopped.
fn write_stopped(e: Stopped<rusqlite::Error>, clause: &str) -> Response {
    match e {
        Stopped::Write { error, .. } | Stopped::Failed(error) => write_error(&error, clause),
        Stopped::Check { code, message } => stopped_by(code, message),
        Stopped::Refused { feature, fix } => Response::Refused {
            feature: feature.into(),
            fix,
        },
    }
}

/// The connection that a write goes through.
struct Host<'a>(&'a Connection);

impl humemdb_cypher::write::Host for Host<'_> {
    type Value = Sql;
    type Error = rusqlite::Error;

    fn rows(&mut self, sql: &str, binds: &[Sql]) -> rusqlite::Result<Vec<Vec<Sql>>> {
        let mut st = self.0.prepare(sql)?;
        let width = st.column_count();
        let mut found = st.query(rusqlite::params_from_iter(binds.iter()))?;
        let mut out = Vec::new();
        while let Some(r) = found.next()? {
            out.push(
                (0..width)
                    .map(|i| r.get(i))
                    .collect::<rusqlite::Result<_>>()?,
            );
        }
        Ok(out)
    }

    fn changes(&mut self) -> u64 {
        self.0.changes()
    }

    fn integer(value: i64) -> Sql {
        Sql::Integer(value)
    }

    fn as_integer(value: &Sql) -> Option<i64> {
        match value {
            Sql::Integer(i) => Some(*i),
            _ => None,
        }
    }

    fn is_null(value: &Sql) -> bool {
        *value == Sql::Null
    }
}

impl Subject for Compiler {
    fn name(&self) -> &str {
        "humemdb-cypher"
    }

    fn run(&mut self, case: &Case, fixture: &Fixture, db: &Connection) -> Response {
        let mut ad = adapt(&fixture.mapping);
        if let Err(response) = prepare(&mut ad, db) {
            return response;
        }
        self.answer(&case.statement, &case.params, &ad, db)
    }
}

/// The parameters with the clock of the statement, as `humemdb` fills them: one reading for
/// `date()`, `datetime()`, `localdatetime()`, and `timestamp()`.
fn with_clock(
    program: &Program,
    params: &Value,
    db: &Connection,
) -> rusqlite::Result<Result<Value, Response>> {
    if !program
        .parameters
        .iter()
        .any(|p| humemdb_cypher::temporal::is_clock(&p.name))
    {
        return Ok(Ok(params.clone()));
    }
    let millis: i64 = db.query_row(humemdb_cypher::temporal::CLOCK_SQL, [], |r| r.get(0))?;
    let Some(text) = humemdb_cypher::temporal::now_text(millis * 1000) else {
        return Ok(Err(Response::Error {
            class: "Clock".into(),
            message: "the clock of SQLite is outside the years 0000 to 9999".into(),
        }));
    };
    let mut map = params.as_object().cloned().unwrap_or_default();
    // the day and the time of the same reading in UTC
    map.insert(
        humemdb_cypher::temporal::NOW_DATE.into(),
        serde_json::json!(&text[..10]),
    );
    map.insert(
        humemdb_cypher::temporal::NOW_LOCALDATETIME.into(),
        serde_json::json!({ "$localdatetime": text.trim_end_matches("+00:00") }),
    );
    map.insert(
        humemdb_cypher::temporal::NOW_DATETIME.into(),
        serde_json::json!({ "$datetime": text }),
    );
    map.insert(
        humemdb_cypher::temporal::NOW_TIMESTAMP.into(),
        serde_json::json!(millis),
    );
    Ok(Ok(Value::Object(map)))
}

/// The parameters of a program with those that stand for `datetime('...')` and the like bound to
/// their values, as the runner of the engine binds them.
fn with_literals(program: &Program, params: &Value) -> Value {
    let mut map = params.as_object().cloned().unwrap_or_default();
    for p in &program.parameters {
        if let Some((kind, text)) = humemdb_cypher::temporal::literal(&p.name) {
            let tag = match kind {
                "date" => "$date",
                "localdatetime" => "$localdatetime",
                _ => "$datetime",
            };
            map.insert(p.name.clone(), serde_json::json!({ tag: text }));
        }
    }
    Value::Object(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_and_a_map_of_its_lists_keep_distinct_tags() {
        let suite = crate::Suite::load("paths").unwrap();
        let fixture = &suite.fixtures["cyc"];
        let db = fixture.open().unwrap();
        let ad = adapt(&fixture.mapping);
        let q = "MATCH p = (:Person {id: 1})-[:KNOWS]->(:Person)
                 RETURN p AS route, {nodes: nodes(p), relationships: relationships(p)} AS m";
        let Response::Rows { rows, .. } = Compiler.answer(q, &serde_json::json!({}), &ad, &db)
        else {
            panic!("expected paths and maps");
        };
        assert_eq!(rows.len(), 3);
        for row in rows {
            assert_eq!(row[0], serde_json::json!({"$path": row[1]}));
            assert!(row[1]["nodes"].is_array());
            assert!(row[1]["relationships"].is_array());
        }
    }

    /// The fixtures of the read suites record no ids, so no case can show this.
    #[test]
    fn the_id_columns_of_a_union_have_the_places_of_its_first_part() {
        let q = "MATCH (a:Person) RETURN id(a) AS i, a.name AS n UNION ALL MATCH (b:Person) RETURN b.name AS n, id(b) AS i";
        let ad = adapt(&serde_json::json!({
            "nodes": [{"table": "person", "labels": ["Person"], "key": ["id"],
                       "properties": [{"name": "name", "column": "name", "type": "string"}]}],
            "relationships": []
        }));
        let (_, id_columns) = Compiler
            .compiled(q, &Value::Object(Map::new()), &ad)
            .unwrap_or_else(|r| panic!("{q}: {r:?}"));
        assert_eq!(id_columns, [0]);
    }
}
