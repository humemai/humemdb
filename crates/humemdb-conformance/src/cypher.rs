//! The adapter for `humemdb-cypher`: the harness's `mapping.json` to the compiler's mapping, then
//! `compile`, run, and decode into the tagged values of the README.
//!
//! The compiler's mapping has one label per node table and one table per label (the model of
//! `docs/research/cypher-mapping.md`). A node table with several labels, a label on several
//! tables, and a table with a point property are left out, and so is every relationship type
//! with an end among them. A statement that names one of them, or that has an untyped
//! relationship where something was left out, is refused here with the fix, since the compiler
//! would see a smaller graph than Neo4j did.

use std::collections::{BTreeMap, BTreeSet};

use humemdb_cypher::mapping::{
    End, Mapping, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};
use humemdb_cypher::resolve::Type;
use humemdb_cypher::syntax::ast;
use humemdb_cypher::{Dialect, Error, Options, Step, compile};
use rusqlite::Connection;
use rusqlite::types::{Value as Sql, ValueRef};
use serde_json::{Map, Value};

use crate::{Case, Fixture, Response, Subject};

/// The compiler of `humemdb-cypher`, on SQLite.
#[derive(Debug, Default, Clone, Copy)]
pub struct Compiler;

const LEFT_OUT_FEATURE: &str = "read.match.multi_label";
const LEFT_OUT_FIX: &str = "several labels on one table, and one label or relationship type over \
     several tables, are later in the mapping model (docs/research/cypher-mapping.md); map each \
     label to one table of its own";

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
        "date" => ValueType::Date,
        "datetime" => ValueType::DateTime,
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
    let mut tables_of: BTreeMap<String, usize> = BTreeMap::new();
    for n in &nodes {
        for l in strings(&n["labels"]) {
            *tables_of.entry(l).or_default() += 1;
        }
    }
    let mut out = Adapted::default();
    let mut label_of: BTreeMap<String, (String, Vec<String>)> = BTreeMap::new();
    for n in &nodes {
        let labels = strings(&n["labels"]);
        let table = n["table"].as_str().unwrap_or_default().to_owned();
        let props = properties(n);
        match (labels.as_slice(), props) {
            ([l], Some(props)) if tables_of[l] == 1 => {
                let key = strings(&n["key"]);
                label_of.insert(table.clone(), (l.clone(), key.clone()));
                out.mapping.nodes.push(NodeSource {
                    label: l.clone(),
                    table,
                    key,
                    properties: props,
                });
            }
            _ => out.left_out_labels.extend(labels),
        }
    }
    let rels = m["relationships"].as_array().cloned().unwrap_or_default();
    let mut sources = Vec::new();
    for r in &rels {
        let rel_type = r["type"].as_str().unwrap_or_default().to_owned();
        let table = r["table"].as_str().unwrap_or_default().to_owned();
        let end = |e: &Value| -> Option<End> {
            let (label, key) = label_of.get(e["table"].as_str()?)?;
            Some(End {
                label: label.clone(),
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
        self.labels.extend(n.label.iter().map(|l| l.text.clone()));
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
        for c in &q.clauses {
            match c {
                ast::Clause::Match(m) => {
                    m.patterns.iter().for_each(|p| u.path(p));
                    m.where_clause.iter().for_each(|w| u.expr(w));
                }
                ast::Clause::Unwind(w) => u.expr(&w.expression),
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

/// A parameter as SQLite takes it: temporal values as their ISO text, lists and maps as JSON.
fn plain(v: &Value) -> Value {
    match v {
        Value::Object(o) if o.len() == 1 && o.keys().all(|k| k.starts_with('$')) => {
            o.values().next().cloned().unwrap_or(Value::Null)
        }
        Value::Array(a) => Value::Array(a.iter().map(plain).collect()),
        Value::Object(o) => Value::Object(o.iter().map(|(k, x)| (k.clone(), plain(x))).collect()),
        v => v.clone(),
    }
}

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
    fn property_types(&self, owner: &str, node: bool) -> BTreeMap<String, ValueType> {
        let props: Vec<&Property> = if node {
            self.mapping
                .nodes
                .iter()
                .filter(|n| n.label == owner)
                .flat_map(|n| &n.properties)
                .collect()
        } else {
            self.mapping
                .relationships
                .iter()
                .filter(|r| r.rel_type == owner)
                .flat_map(|r| &r.properties)
                .collect()
        };
        props
            .into_iter()
            .map(|p| (p.name.clone(), p.value_type))
            .collect()
    }

    /// A value parsed from the compiler's JSON, with nodes, relationships, and their dates in
    /// the tagged form.
    fn tag(&self, v: Value) -> Value {
        match v {
            Value::Array(a) => Value::Array(a.into_iter().map(|x| self.tag(x)).collect()),
            Value::Object(mut o) => {
                let labels = o.remove("_labels");
                let rel_type = o.remove("_type");
                let (owner, node) = match (&labels, &rel_type) {
                    (Some(Value::Array(l)), _) => {
                        (l.first().and_then(Value::as_str).map(str::to_owned), true)
                    }
                    (_, Some(Value::String(t))) => (Some(t.clone()), false),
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
                    serde_json::json!({"$relationship": {"type": owner, "properties": props}})
                }
            }
            v => v,
        }
    }

    fn decode(&self, v: ValueRef<'_>, ty: &Type) -> Value {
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
                    t if t.is_json() => match serde_json::from_str::<Value>(&s) {
                        Ok(v) => {
                            let v = self.tag(v);
                            match t.element() {
                                Type::DateTime => tag_list(v, "$datetime"),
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

impl Compiler {
    pub fn answer(
        &self,
        statement: &str,
        params: &Value,
        ad: &Adapted,
        db: &Connection,
    ) -> Response {
        if let Ok(tree) = humemdb_cypher::syntax::parse(statement) {
            let u = Uses::query(&tree);
            let named = u
                .labels
                .iter()
                .chain(&u.types)
                .find(|x| ad.left_out_labels.contains(*x) || ad.left_out_types.contains(*x));
            let open = u.untyped && !ad.left_out_types.is_empty();
            if named.is_some() || open {
                return Response::Refused {
                    feature: LEFT_OUT_FEATURE.into(),
                    fix: LEFT_OUT_FIX.into(),
                };
            }
        }
        let program = match compile(statement, &ad.mapping, Dialect::Sqlite, &Options::default()) {
            Ok(p) => p,
            Err(Error::Unsupported(u)) => {
                return Response::Refused {
                    feature: u.feature.into(),
                    fix: u.fix.unwrap_or_default().into(),
                };
            }
            Err(Error::Syntax(e)) => {
                return Response::Error {
                    class: "SyntaxError".into(),
                    message: e.to_string(),
                };
            }
            Err(Error::Semantic(e)) => {
                return Response::Error {
                    class: e.code.into(),
                    message: e.message,
                };
            }
            Err(e) => {
                return Response::Error {
                    class: "Mapping".into(),
                    message: e.to_string(),
                };
            }
        };
        for p in &program.parameters {
            if params.get(&p.name).is_none() {
                return Response::Error {
                    class: "ParameterMissing".into(),
                    message: format!("expected parameter(s): {}", p.name),
                };
            }
        }
        let Some(Step::Query { sql, binds }) = program.steps.first() else {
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
            Ok(rows) => Response::Rows {
                columns: program.columns.iter().map(|c| c.name.clone()).collect(),
                rows,
            },
            Err(e) => Response::Error {
                class: "SQLite".into(),
                message: format!("{e} in {sql}"),
            },
        }
    }
}

impl Subject for Compiler {
    fn name(&self) -> &str {
        "humemdb-cypher"
    }

    fn run(&mut self, case: &Case, fixture: &Fixture, db: &Connection) -> Response {
        let ad = adapt(&fixture.mapping);
        self.answer(&case.statement, &case.params, &ad, db)
    }
}
