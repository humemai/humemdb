//! `CALL apoc.meta.data([config]) YIELD label, other, elementType, type, property` (#1285,
//! `docs/research/apoc-writes.md`). Its rows come from the mapping and the column types, so no
//! table is read. Where a table keeps names in a column, the call is refused: the list would be
//! short of names without saying so.
//!
//! The rows are ordered by `elementType`, `label`, and `property`, each in byte order. A
//! property of a node comes before a relationship type of the same name.

use std::collections::{BTreeMap, BTreeSet};

use super::{Clause, Expr, Resolver, Type, VarId, VarKind};
use crate::Error;
use crate::mapping::{Property, ValueType, json_strings};
use crate::render::quote;
use crate::syntax::ast;

/// The rows of the procedure, and the variables that `YIELD` binds to their columns.
#[derive(Debug, Clone, PartialEq)]
pub struct MetaData {
    /// A JSON array of rows, each an array of the values of [`COLUMNS`].
    pub rows: String,
    /// Each variable with its column in a row.
    pub yields: Vec<(VarId, usize)>,
    /// The parameter given as the config, whose keys are checked when the statement runs.
    pub config: Option<String>,
    /// The `WHERE` after `YIELD`.
    pub filter: Option<Expr>,
}

/// The columns that are built, by APOC's names.
const COLUMNS: [&str; 5] = ["label", "property", "type", "elementType", "other"];
/// APOC's other columns: counts and constraints of the data, which are not built.
const OTHER_COLUMNS: [&str; 9] = [
    "count",
    "unique",
    "index",
    "existence",
    "array",
    "sample",
    "left",
    "right",
    "otherLabels",
];

const FEATURE: &str = "read.call.apoc";
const COLUMN_FIX: &str = "apoc.meta.data yields label, other, elementType, type, and property: \
count the rows or read the SQLite catalog for the rest";
const CONFIG_FIX: &str = "leave out the config, or give it the keys sample and maxRels only, \
with a number or a parameter: nothing is sampled, since the rows come from the mapping";
const YIELD_FIX: &str =
    "write CALL apoc.meta.data() YIELD label, other, elementType, type, property";

/// The check of a config that is a parameter: a row is the error, as `crate::Step::Check` asks.
pub(crate) fn config_check() -> String {
    format!(
        "SELECT '{}{FEATURE}', '{CONFIG_FIX}' WHERE json_type(?1) <> 'null' AND (json_type(?1) <> 'object' \
         OR EXISTS (SELECT 1 FROM json_each(?1) WHERE key NOT IN ('sample', 'maxRels')))",
        crate::REFUSAL_PREFIX
    )
}

/// APOC's name of the type of a property.
fn type_name(t: ValueType) -> &'static str {
    match t {
        ValueType::Integer => "INTEGER",
        ValueType::Float => "FLOAT",
        ValueType::String => "STRING",
        ValueType::Boolean => "BOOLEAN",
        ValueType::Date => "DATE",
        ValueType::DateTime => "DATE_TIME",
        ValueType::LocalDateTime => "LOCAL_DATE_TIME",
        // Java's byte[] is a list to APOC
        ValueType::Vector | ValueType::Bytes => "LIST",
        ValueType::Point => "POINT",
        ValueType::Json | ValueType::Any => "ANY",
    }
}

/// What makes a row one row: the element type, the label, the name, and whether the name is a
/// relationship type from the label. The rows are in this order.
type RowKey<'a> = (&'static str, &'a str, &'a str, bool);
/// The type of a row, and the labels at the other end of a relationship.
type RowValue<'a> = (&'static str, BTreeSet<&'a str>);

#[derive(Default)]
struct Rows<'a>(BTreeMap<RowKey<'a>, RowValue<'a>>);

impl<'a> Rows<'a> {
    fn add(
        &mut self,
        element: &'static str,
        label: &'a str,
        name: &'a str,
        relationship: bool,
        ty: &'static str,
    ) -> &mut BTreeSet<&'a str> {
        let (held, other) = self
            .0
            .entry((element, label, name, relationship))
            .or_insert((ty, BTreeSet::new()));
        if *held != ty {
            *held = "ANY";
        }
        other
    }

    fn properties(&mut self, element: &'static str, label: &'a str, properties: &'a [Property]) {
        for p in properties {
            self.add(element, label, &p.name, false, type_name(p.value_type));
        }
    }

    fn json(&self) -> String {
        let rows: Vec<String> = self
            .0
            .iter()
            .map(|(&(element, label, name, _), (ty, other))| {
                let mut row = json_strings(&[label, name, ty, element].map(str::to_owned));
                let other: Vec<String> = other.iter().map(|&l| l.to_owned()).collect();
                row.pop();
                row.push(',');
                row.push_str(&json_strings(&other));
                row.push(']');
                row
            })
            .collect();
        format!("[{}]", rows.join(","))
    }
}

impl Resolver<'_> {
    pub(super) fn meta_data_clause(&mut self, c: &ast::Call) -> Result<Clause, Error> {
        if c.arguments.len() > 1 {
            return Err(self.semantic(
                "SyntaxError",
                format!(
                    "Procedure call does not provide the required number of arguments: apoc.meta.data takes 0 to 1, given {}",
                    c.arguments.len()
                ),
                c.span,
            ));
        }
        let config = match c.arguments.first() {
            Some(a) => self.meta_config(a)?,
            None => None,
        };
        self.names_in_the_mapping(c)?;
        if c.yields.is_empty() {
            return Err(self.refuse(FEATURE, c.span, YIELD_FIX));
        }
        let mut yields: Vec<(VarId, usize)> = Vec::new();
        for (field, v) in &c.yields {
            let name = field.text.as_str();
            let Some(column) = COLUMNS.iter().position(|&n| n == name) else {
                if OTHER_COLUMNS.contains(&name) {
                    return Err(self.refuse(FEATURE, field.span, COLUMN_FIX));
                }
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Unknown procedure output: `{name}`"),
                    field.span,
                ));
            };
            if self.scope.contains_key(&v.text) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Variable `{}` already declared", v.text),
                    v.span,
                ));
            }
            let ty = if name == "other" {
                Type::List(Box::new(Type::String))
            } else {
                Type::String
            };
            let id = self.push(&v.text, VarKind::Value(ty), false);
            self.scope.insert(v.text.clone(), id);
            yields.push((id, column));
        }
        let filter = match &c.where_clause {
            Some(w) => {
                let f = self.expr(w, false)?;
                self.predicate(&f, w.span)?;
                Some(f)
            }
            None => None,
        };
        Ok(Clause::MetaData(MetaData {
            rows: self.meta_rows(),
            yields,
            config,
            filter,
        }))
    }

    /// The parameter that gives the config, `None` for a config that is checked here.
    fn meta_config(&mut self, e: &ast::Expr) -> Result<Option<String>, Error> {
        match &e.kind {
            ast::ExprKind::Null => Ok(None),
            ast::ExprKind::Parameter(_) => match self.expr(e, false)? {
                Expr::Param(name, _) => Ok(Some(name)),
                _ => Err(self.refuse(FEATURE, e.span, CONFIG_FIX)),
            },
            // the values are not read, since nothing is sampled: so each is a number or a
            // parameter, which has no error of its own to raise
            ast::ExprKind::Map(entries) => {
                for (k, v) in entries {
                    let number = match &v.kind {
                        ast::ExprKind::Unary(ast::UnaryOp::Negate, x) => &x.kind,
                        kind => kind,
                    };
                    let ignorable = matches!(
                        number,
                        ast::ExprKind::Integer(_) | ast::ExprKind::Parameter(_)
                    );
                    if !matches!(k.text.as_str(), "sample" | "maxRels") || !ignorable {
                        return Err(self.refuse(FEATURE, k.span, CONFIG_FIX));
                    }
                    self.expr(v, false)?;
                }
                Ok(None)
            }
            _ => Err(self.refuse(FEATURE, e.span, CONFIG_FIX)),
        }
    }

    /// Refuses a graph that keeps labels, types, or property names in its rows.
    fn names_in_the_mapping(&self, c: &ast::Call) -> Result<(), Error> {
        if self.m.open.is_some() {
            return Err(self.refuse_with(
                FEATURE,
                c.span,
                "apoc.meta.data lists names from the mapping, and the open graph keeps them in its rows (the columns kind and props of humemdb_open_node and humemdb_open_edge): read them with SELECT DISTINCT kind FROM humemdb_open_node, or declare the graph's tables in a database without the open graph".to_owned(),
            ));
        }
        let Some((table, columns)) = self
            .m
            .dynamic
            .iter()
            .find(|(_, d)| d.label.is_some() || d.properties.is_some())
        else {
            return Ok(());
        };
        let (clause, column, read) = match (&columns.label, &columns.properties) {
            (Some(column), _) => (
                "DYNAMIC LABEL",
                column,
                format!("SELECT DISTINCT {} FROM {}", quote(column), quote(table)),
            ),
            (None, Some(column)) => (
                "DYNAMIC PROPERTIES",
                column,
                format!(
                    "SELECT DISTINCT j.key FROM {} AS t, json_each(t.{}) AS j",
                    quote(table),
                    quote(column)
                ),
            ),
            (None, None) => return Ok(()),
        };
        Err(self.refuse_with(
            FEATURE,
            c.span,
            format!(
                "apoc.meta.data lists names from the mapping, and the table {table} keeps names in its column {column} ({clause}): read them with {read}"
            ),
        ))
    }

    fn meta_rows(&self) -> String {
        let m = self.m;
        let mut rows = Rows::default();
        let labels = |table: &str| {
            m.nodes
                .iter()
                .filter(|n| n.table == table)
                .flat_map(|n| n.labels.iter().map(String::as_str))
                .collect::<BTreeSet<&str>>()
        };
        for n in &m.nodes {
            for label in &n.labels {
                rows.properties("node", label, &n.properties);
            }
        }
        for r in &m.relationships {
            let ends = labels(&r.to.table);
            for label in labels(&r.from.table) {
                rows.add("node", label, &r.rel_type, true, "RELATIONSHIP")
                    .extend(&ends);
            }
            rows.properties("relationship", &r.rel_type, &r.properties);
        }
        rows.json()
    }
}
