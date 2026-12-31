//! The binding stage, between the syntax tree and the plan.
//!
//! Every name is resolved once, against the mapping and the clause it is written in: labels to
//! node sources, relationship types to relationship sources, variables to the scope of their
//! clause, and properties to mapped columns with their types. What version 0 does not do is
//! refused here, by its support matrix id and with the fix. Nothing is rendered here.
//!
//! As in Neo4j, a label, relationship type, or property that the mapping does not have matches
//! nothing or reads null, with a [`Notice`]; a node with neither a label nor a relationship that
//! fixes its table is refused, because it would scan every table.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::mapping::{Mapping, Property, RelationshipOrigin, SearchIndex, SearchKind, ValueType};
use crate::render::quote;
use crate::syntax::{self, Span, ast};
use crate::temporal::Form;
use crate::{Error, Message, Semantic, VectorType};

pub use crate::syntax::ast::{BinaryOp, Length, UnaryOp};

mod dijkstra;
pub use dijkstra::Dijkstra;
pub(crate) use dijkstra::types as procedure_types;
mod meta_data;
pub use meta_data::MetaData;
pub(crate) use meta_data::config_check;

/// An index into [`Bound::vars`].
pub type VarId = usize;

/// The Cypher type of a value, as far as the mapping and the query tell it.
#[derive(Debug, Clone, PartialEq)]
pub enum Type {
    Null,
    Boolean,
    Integer,
    Float,
    String,
    Bytes,
    Date,
    /// A date and time with an offset.
    DateTime,
    /// A date and time without one: Cypher never finds it equal to, or orders it against, a
    /// [`Type::DateTime`].
    LocalDateTime,
    /// A parameter containing more than one temporal form, apart from nulls.
    /// Only UNWIND can consume it. Its elements have no single column type.
    MixedTemporalList,
    /// A list or a map whose shape the mapping does not give.
    Json,
    List(Box<Type>),
    Map,
    Node,
    Relationship,
    /// A whole path result column, stored as a JSON map of ordered nodes and relationships.
    /// As with Vector, this type describes the result, not an expression inside the query.
    Path,
    /// A result column that is a vector property (`RETURN d.embedding`), read as the list of its
    /// numbers, as a [`Type::Json`] column is; only a result column has this type, so that a
    /// binding can hand the column over as a typed vector (#539).
    Vector,
    /// Not known before the query runs (a parameter, a column without a declared type).
    Any,
}

impl Type {
    pub fn of(v: ValueType) -> Type {
        match v {
            ValueType::Integer => Type::Integer,
            ValueType::Float => Type::Float,
            ValueType::String => Type::String,
            ValueType::Boolean => Type::Boolean,
            ValueType::Bytes => Type::Bytes,
            ValueType::Any => Type::Any,
            ValueType::Json | ValueType::Vector => Type::Json,
            ValueType::Date => Type::Date,
            ValueType::DateTime => Type::DateTime,
            ValueType::LocalDateTime => Type::LocalDateTime,
            // read only through a refusal (the planner's `no_point`)
            ValueType::Point => Type::Any,
        }
    }

    /// Carried in SQL as JSON text.
    pub fn is_json(&self) -> bool {
        matches!(
            self,
            Type::Json
                | Type::List(_)
                | Type::Map
                | Type::Node
                | Type::Relationship
                | Type::Path
                | Type::Vector
        )
    }

    /// The type of a list value from the types of its elements, nulls aside: their one type,
    /// `Any` when they differ, and `Json` when booleans, bytes, lists, or maps are among types
    /// that differ (SQL would read those booleans as 0 and 1 and those bytes as a list, and
    /// `UNWIND` refuses the list). A list that holds no value, empty or of nulls, is a list of
    /// nulls: a write takes it, where it refuses one whose values differ in type.
    /// A mix of temporal forms has a distinct type so a cached plan can safely take date(x).
    pub fn list_of(items: impl IntoIterator<Item = Type>) -> Type {
        let odd = |t: &Type| {
            matches!(
                t,
                Type::Boolean | Type::Bytes | Type::List(_) | Type::Map | Type::Json
            ) || t.is_temporal()
        };
        let mut items: Vec<Type> = items.into_iter().filter(|t| *t != Type::Null).collect();
        drop_empty_lists(&mut items, |t| Some(t));
        let mut items = items.into_iter();
        let Some(first) = items.next() else {
            return Type::List(Box::new(Type::Null));
        };
        let (mut same, mut any_odd) = (true, odd(&first));
        let mut temporal = first.is_temporal();
        for t in items {
            temporal &= t.is_temporal();
            same &= t == first;
            any_odd |= odd(&t);
        }
        if !same && temporal {
            return Type::MixedTemporalList;
        }
        Type::List(Box::new(match (same, any_odd) {
            (true, _) => first,
            (false, true) => Type::Json,
            (false, false) => Type::Any,
        }))
    }

    pub fn element(&self) -> Type {
        match self {
            Type::List(t) => (**t).clone(),
            _ => Type::Any,
        }
    }

    pub(crate) fn is_temporal(&self) -> bool {
        matches!(self, Type::Date | Type::DateTime | Type::LocalDateTime)
    }

    fn is_number(&self) -> bool {
        matches!(self, Type::Integer | Type::Float)
    }

    /// Two known types that no comparison in Cypher can find equal or ordered.
    pub fn disjoint(&self, other: &Type) -> bool {
        let known = |t: &Type| !matches!(t, Type::Null | Type::Any | Type::Json);
        if !known(self) || !known(other) {
            return false;
        }
        if self.is_number() && other.is_number() {
            return false;
        }
        std::mem::discriminant(self) != std::mem::discriminant(other)
    }
}

/// One way a relationship pattern can match: a relationship source of the mapping, read forwards
/// (the pattern's left node is the source's `from` end) or backwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RelChoice {
    pub source: usize,
    pub forward: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum VarKind {
    /// The node sources (indexes into `Mapping::nodes`) the variable can stand for.
    Node {
        labels: Vec<usize>,
    },
    /// The relationship sources the variable can stand for, and the hidden node variables that
    /// `startNode()` and `endNode()` read.
    Relationship {
        sources: Vec<usize>,
        start: Option<VarId>,
        end: Option<VarId>,
    },
    Value(Type),
}

/// A vector property either has a single storage type or takes its type from the matched row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorRead {
    Fixed(VectorType),
    Mixed,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Var {
    pub name: String,
    pub kind: VarKind,
    /// Not written in the query (an anonymous node, or the ends of a relationship).
    pub hidden: bool,
    /// A vector column projected unchanged (`WITH d.embedding AS e`): it reads as floats, as
    /// the property does.
    pub vector: Option<VectorType>,
    /// A key of a JSON column projected unchanged (`WITH n.flag AS f`), or such a value passed on:
    /// the planner carries its `json_type` beside it, so that true stays true.
    pub open_key: bool,
    /// Holds what a table or an open graph stored, itself or in a list or a map: `size()` of a
    /// number or a boolean out of it is 0, where one that is not stored raises.
    pub stored: bool,
    /// A named path (`MATCH path = ...`). The variable holds the number of relationships of
    /// the path, as an integer. A missing optional path has a null length.
    pub path: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub rel: VarId,
    pub choices: Vec<RelChoice>,
    /// `Some` for `*m..n`; every hop may take any of `choices`.
    pub length: Option<Length>,
    pub node: VarId,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Path {
    pub start: VarId,
    pub steps: Vec<Step>,
    /// The variable of a named path: an integer, the number of relationships of the path.
    pub var: Option<VarId>,
    /// `shortestPath(...)`: one step with a bound, and the length of the shortest path.
    pub shortest: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Clause {
    /// A `CALL { }` read with its own scope, exporting the first part's columns. With
    /// `per_row` it runs once for each row before it; else it starts the statement.
    Subquery {
        clauses: Vec<Clause>,
        per_row: bool,
    },
    /// `UNION` (`all` false) or `UNION ALL` between the clauses of two parts of a read. Every one
    /// of a statement has the same `all`.
    Union {
        all: bool,
    },
    Match {
        optional: bool,
        paths: Vec<Path>,
        /// The `WHERE`, and the property maps of the patterns, as one predicate.
        filter: Option<Expr>,
    },
    Unwind {
        list: Expr,
        var: VarId,
    },
    /// `WITH`, or the final `RETURN`.
    Project(Projection),
    /// `CALL db.index.fulltext.queryNodes(..)` or `CALL db.index.vector.queryNodes(..)`.
    Search(Search),
    /// `CALL apoc.algo.dijkstra`: see [`Dijkstra`].
    Dijkstra(Dijkstra),
    /// `CALL apoc.meta.data`: see [`MetaData`].
    MetaData(MetaData),
    /// One `CREATE` clause: its new nodes and relationships, each in the order written.
    Create {
        nodes: Vec<NewNode>,
        relationships: Vec<NewRel>,
    },
    /// One `MERGE` of a node: the node as it is created where no row has the values of its
    /// pattern, and the items that change the node where one has.
    Merge {
        /// Its properties are the first `pattern` ones, of the pattern, and then those of
        /// `ON CREATE SET`, in which a read of the new node's own property is replaced by the
        /// value that the property has by then. A literal null stays in the list.
        node: NewNode,
        pattern: usize,
        /// The items of `ON MATCH SET`, in the order written; each changes `node.var`.
        on_match: Vec<SetOp>,
        span: Span,
    },
    /// One `MERGE` of a relationship between two nodes that are bound: the relationship as it is
    /// created where none has the values of its pattern between them. Its properties are
    /// listed as those of [`Clause::Merge`] are, and `on_match` changes the relationship.
    MergeRelationship {
        rel: NewRel,
        pattern: usize,
        on_match: Vec<SetOp>,
        /// For `apoc.merge.relationship`.
        call: Option<Box<ByCall>>,
        span: Span,
    },
    /// One `SET` or `REMOVE` clause: its items, in the order written.
    Set(Vec<SetOp>),
    /// One `DELETE` or `DETACH DELETE` clause: the variables it removes. A target that is the
    /// literal null is left out.
    Delete {
        detach: bool,
        targets: Vec<DeleteTarget>,
        span: Span,
    },
}

/// A node or relationship variable that a `DELETE` removes.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteTarget {
    pub var: VarId,
    pub span: Span,
}

/// One item of a `SET` or a `REMOVE`, on a node or relationship variable.
#[derive(Debug, Clone, PartialEq)]
pub struct SetOp {
    pub target: VarId,
    pub change: Change,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    /// One property takes a value; `REMOVE` gives the literal null.
    Property { name: String, value: Expr },
    /// The properties of a map: with `replace`, every other property is removed.
    Map { replace: bool, value: Expr },
}

/// What a [`Clause::MergeRelationship`] of `apoc.merge.relationship` has beside a `MERGE`.
/// A statement carries one such clause for each type that a row may name.
#[derive(Debug, Clone, PartialEq)]
pub struct ByCall {
    /// How many of the `open` properties of the relationship are `identProps`.
    pub pattern_open: usize,
    /// The rows that this clause writes, where the type is a value.
    pub only: Option<Only>,
    /// `onCreateProps` where it is a map of each row.
    pub create_map: Option<SetOp>,
}

/// The rows of one type.
#[derive(Debug, Clone, PartialEq)]
pub struct Only {
    pub value: Expr,
    /// The type of this clause; `None` for the open graph, which takes every type that is not
    /// one of `declared`.
    pub kind: Option<String>,
    pub declared: Vec<String>,
    /// On the first clause of the call: what refuses a row that no clause writes.
    pub guard: Option<Guard>,
}

/// The types that a call of `apoc.merge.relationship` writes.
#[derive(Debug, Clone, PartialEq)]
pub struct Guard {
    pub written: Vec<String>,
    /// Whether the open graph takes a type that no table declares.
    pub open: bool,
    /// Declared types that the call does not write, each with why.
    pub blocked: Vec<(String, String)>,
    /// The labels of the two nodes.
    pub ends: (String, String),
}

/// A node that a `CREATE` makes: one row of the table of `source` for each row of the reading
/// part.
#[derive(Debug, Clone, PartialEq)]
pub struct NewNode {
    pub var: VarId,
    /// The node source (an index into `Mapping::nodes`) with exactly the labels written.
    pub source: usize,
    /// The properties written, each an index into the source's properties, with its value.
    /// A property that is written as the literal null, or that the mapping does not have and
    /// is written as null, is left out: Neo4j sets neither.
    pub properties: Vec<(usize, Expr)>,
    /// On a table with `DYNAMIC PROPERTIES`: the properties written that the mapping does not
    /// list, each with its value. They go into the JSON column, as one key each.
    pub open: Vec<(String, Expr)>,
    /// The first `pattern_open` of `open` are of the pattern of a `MERGE`, which finds a row by
    /// them; the rest are of its `ON CREATE SET`, written only into a new row.
    pub pattern_open: usize,
    /// On a table with `DYNAMIC LABEL`: the label written that the mapping does not list. It
    /// goes into the label column.
    pub kind: Option<String>,
    pub span: Span,
}

/// A relationship that a `CREATE` makes, one for each row of the reading part: a row of the
/// edge table of `source`, or the filled columns of its foreign key.
#[derive(Debug, Clone, PartialEq)]
pub struct NewRel {
    pub var: VarId,
    /// The relationship source (an index into `Mapping::relationships`).
    pub source: usize,
    /// The node variables at the source's `from` and `to` ends, bound before or created.
    pub from: VarId,
    pub to: VarId,
    /// The properties written, as in [`NewNode::properties`].
    pub properties: Vec<(usize, Expr)>,
    /// On an edge table with `DYNAMIC PROPERTIES` (the open graph): the properties written that
    /// the mapping does not list, each with its value, as in [`NewNode::open`].
    pub open: Vec<(String, Expr)>,
    pub span: Span,
}

/// A search procedure: the index of `Mapping::search`, its arguments, and the variables it binds
/// (hidden ones for the fields that the statement does not yield).
#[derive(Debug, Clone, PartialEq)]
pub struct Search {
    pub index: usize,
    /// The query text of a full-text search, or the query vector of a vector search.
    pub query: Expr,
    /// `k` of a vector search, or the `limit` option of a full-text search.
    pub limit: Option<Expr>,
    pub node: VarId,
    pub score: VarId,
    /// The `WHERE` after `YIELD`, or after the `SEARCH` subclause: it filters the hits.
    pub filter: Option<Expr>,
    /// The `WHERE` inside a `SEARCH` subclause: it selects the rows that the search ranks, so
    /// that the hits are the `limit` nearest of them. Only a vector search has one.
    pub prefilter: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Item {
    pub expr: Expr,
    /// The column name: the alias, or the expression as written.
    pub name: String,
    /// The variable this item defines for the next clause.
    pub var: VarId,
    pub aggregate: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    pub items: Vec<Item>,
    /// The entity emitted directly for an immediately unwound collect().
    pub unwound_entity: Option<VarId>,
    pub distinct: bool,
    pub aggregating: bool,
    /// Sort keys may name the new variables or, without aggregation, the old ones.
    pub order_by: Vec<(Expr, bool)>,
    pub skip: Option<Expr>,
    pub limit: Option<Expr>,
    /// `WITH ... WHERE`, over the new variables.
    pub filter: Option<Expr>,
    /// The final `RETURN`.
    pub last: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    List(Vec<Expr>),
    Map(Vec<(String, Expr)>),
    /// A parameter and the type of its value, when the caller gave it ([`crate::compile_with_types`]),
    /// else `Any`.
    Param(String, Type),
    Var(VarId),
    /// A mapped property of a node or relationship variable.
    Prop(VarId, String),
    /// A key of a map value.
    Field(Box<Expr>, String),
    Index(Box<Expr>, Box<Expr>),
    Unary(UnaryOp, Box<Expr>),
    Binary(BinaryOp, Box<Expr>, Box<Expr>),
    IsNull(bool, Box<Expr>),
    Call(Func, Vec<Expr>),
    /// The aggregate, `DISTINCT`, and its argument (`None` for `count(*)`).
    Agg(Agg, bool, Option<Box<Expr>>),
    Case(Option<Box<Expr>>, Vec<(Expr, Expr)>, Option<Box<Expr>>),
    /// A pattern as a predicate, with the property maps of its patterns.
    Exists(Vec<Path>, Option<Box<Expr>>),
    /// `v {.*, .key, key: expr}`: the variable, whether `.*` is written, and the entries.
    MapProjection(VarId, bool, Vec<(String, Expr)>),
    /// `any`, `all`, `none`, or `single` of a list: the element variable (a hidden value
    /// variable), the list, and the predicate that reads the variable.
    Quant(ast::QuantKind, VarId, Box<Expr>, Box<Expr>),
    /// `[x IN list WHERE predicate | projection]`: the element variable as in `Quant`, the list,
    /// the predicate, and the projection (the variable itself where none is written).
    Comprehension(VarId, Box<Expr>, Option<Box<Expr>>, Box<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Func {
    /// `(n:Label)` on a table whose label is a column: a test of that column, written by the
    /// resolver, never by a statement.
    HasLabel,
    /// `COUNT { }`: the matches of its one argument, an [`Expr::Exists`].
    CountMatches,
    /// Internal only. The optional path's presence predicate and its ordered bindings.
    PathList,
    Coalesce,
    ToLower,
    ToUpper,
    Trim,
    LTrim,
    RTrim,
    Size,
    Head,
    Last,
    ToString,
    ToInteger,
    ToFloat,
    Abs,
    VectorCosine,
    VectorEuclidean,
    /// `vector(value, dimension, FLOAT32)`: the float32 blob that a vector property holds (#488).
    Vector,
    /// `date(x)`, `datetime(x)`, or `localdatetime(x)` of a date or datetime, on its own wall
    /// clock (#966).
    To(Form),
    /// A date or datetime plus or minus a duration: the value, 1 or -1, and each of
    /// [`crate::temporal::UNITS`] or null (#938).
    Shift,
    /// `duration.between(a, b).days` and its kin: the function, `a`, `b`, and the part.
    DurationPart,
    /// The year, month, or day of a date or datetime: the value and the part.
    DatePart,
    /// `datetime({epochMillis: n})` and `datetime({epochSeconds: n})`: the integer and the
    /// microseconds that one of it counts.
    FromEpoch,
    Floor,
    Round,
    Substring,
    Replace,
    Split,
    Keys,
    Labels,
    Type,
    Id,
    Properties,
    /// A function of APOC Core (#1285).
    Apoc(Apoc),
}

/// The functions of APOC Core that are built. The resolver gives each all of its arguments,
/// with the ones that a statement leaves out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Apoc {
    RemoveKeys,
    Clean,
    ToSet,
    Flatten,
}

impl Apoc {
    /// The name in Cypher, which Neo4j reads in this case only.
    fn of(name: &str) -> Option<Self> {
        match name {
            "apoc.map.removeKeys" => Some(Self::RemoveKeys),
            "apoc.map.clean" => Some(Self::Clean),
            "apoc.coll.toSet" => Some(Self::ToSet),
            "apoc.coll.flatten" => Some(Self::Flatten),
            _ => None,
        }
    }

    /// The registered SQL function.
    pub(crate) fn sql_name(self) -> &'static str {
        use crate::functions as f;
        match self {
            Self::RemoveKeys => f::REMOVE_KEYS,
            Self::Clean => f::MAP_CLEAN,
            Self::ToSet => f::TO_SET,
            Self::Flatten => f::FLATTEN,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Agg {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    Collect,
}

/// What Neo4j would report as a notification: the query runs, and this part matches nothing or
/// reads null.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    /// A label that no node table has, and the label of the mapping that differs from it only in
    /// case, when there is one (labels are case-sensitive, so the statement matches nothing).
    UnknownLabel(String, Option<String>),
    UnknownRelationshipType(String),
    /// A relationship type that is the label of a node table (#797): the table is a node here, so the type matches
    /// nothing. The table, for the `CREATE PROPERTY GRAPH` that makes it a relationship.
    NodeLabelAsType {
        name: String,
        table: String,
    },
    /// A label that is the type of a relationship (#797): written on a node it matches nothing.
    TypeAsLabel(String),
    UnknownProperty {
        variable: String,
        property: String,
    },
    /// A column that a `CREATE` does not write takes its default, which shows as a property
    /// that Neo4j would not have.
    ColumnDefault {
        table: String,
        column: String,
        default: String,
    },
}

/// Hidden list columns produced by the finite alternatives of a named path.
/// A count alone needs neither column.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PathLists {
    pub nodes: Option<VarId>,
    pub relationships: Option<VarId>,
    /// Decode properties using the table chosen for this hop. The same property
    /// on another possible node or relationship can have a different type.
    pub by_label: BTreeMap<usize, VarId>,
    pub by_source: BTreeMap<usize, VarId>,
}

/// A query with every name resolved.
#[derive(Debug, Clone, PartialEq)]
pub struct Bound {
    pub path_lists: BTreeMap<VarId, PathLists>,
    pub clauses: Vec<Clause>,
    pub vars: Vec<Var>,
    /// Parameter names, sorted.
    pub parameters: Vec<String>,
    /// The parameters that are the whole of a `SKIP` or `LIMIT`, sorted: a runner checks that
    /// each is an integer of 0 or more ([`crate::ParameterCheck::NonNegativeInteger`]).
    pub count_parameters: Vec<String>,
    pub notices: Vec<Notice>,
    /// The labels that only the open graph reads (#752): a runner tells when none was written.
    pub open_labels: Vec<String>,
}

impl Clause {
    fn reads(&self) -> &[Clause] {
        match self {
            Clause::Subquery { clauses, .. } => clauses,
            _ => std::slice::from_ref(self),
        }
    }
}

impl Bound {
    /// Clauses in reading order, including all branches of each CALL.
    pub(crate) fn read_clauses(&self) -> impl Iterator<Item = &Clause> {
        self.clauses.iter().flat_map(Clause::reads)
    }

    /// The clauses of each part of a `UNION`; a statement without one is one part.
    pub fn parts(&self) -> impl Iterator<Item = &[Clause]> {
        self.clauses.split(|c| matches!(c, Clause::Union { .. }))
    }

    /// `all` of the `UNION` of the statement, `None` without one.
    pub fn union_all(&self) -> Option<bool> {
        self.clauses.iter().find_map(|c| match c {
            Clause::Union { all } => Some(*all),
            _ => None,
        })
    }

    /// The result columns: names and types. Those of a `UNION` are the names of its first
    /// part, each with a type that holds the values of every part.
    pub fn columns(&self, m: &Mapping) -> Vec<(String, Type)> {
        self.union_columns(m)
            .into_iter()
            // the resolver refused the statement when a column has no type
            .map(|(name, types)| (name, union_type(&types).unwrap_or(Type::Any)))
            .collect()
    }

    /// The names of the result columns, each with the type that every part gives it.
    fn union_columns(&self, m: &Mapping) -> Vec<(String, Vec<Type>)> {
        let mut parts = self.parts().map(|p| self.part_columns(m, p));
        let mut out: Vec<(String, Vec<Type>)> = parts
            .next()
            .unwrap_or_default()
            .into_iter()
            .map(|(name, ty)| (name, vec![ty]))
            .collect();
        for part in parts {
            for ((_, types), (_, ty)) in out.iter_mut().zip(part) {
                types.push(ty);
            }
        }
        out
    }

    pub(crate) fn part_columns(&self, m: &Mapping, clauses: &[Clause]) -> Vec<(String, Type)> {
        match clauses.last() {
            Some(Clause::Project(p)) => p
                .items
                .iter()
                .map(|i| {
                    let ty = if matches!(self.vars[i.var].kind, VarKind::Value(Type::Path)) {
                        Type::Path
                    } else if self.vector_of(m, &i.expr).is_some() {
                        Type::Vector
                    } else if self.is_open_key(m, &i.expr) {
                        // read as JSON text, so that a stored true comes back as one
                        Type::Json
                    } else {
                        self.type_of(m, &i.expr)
                    };
                    (i.name.clone(), ty)
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// The properties a node or relationship variable can have, in mapping order, with a type
    /// (`Any` where its sources disagree).
    pub fn properties(&self, m: &Mapping, v: VarId) -> Vec<(String, Type)> {
        properties(m, &self.vars, v)
    }

    pub fn type_of(&self, m: &Mapping, e: &Expr) -> Type {
        type_of(m, &self.vars, e)
    }

    /// Whether the property `name` of `v` is read from a column that cannot hold text, in every
    /// table the variable may stand for (`Mapping::numbers_only`).
    pub fn holds_only_numbers(&self, m: &Mapping, v: VarId, name: &str) -> bool {
        every_column(&self.vars, m, v, name, |table, column| {
            m.numbers_only(table, column)
        })
    }

    /// Whether the property `name` of `v` is the whole key of its node table in every table the
    /// variable may stand for.
    pub fn holds_key(&self, m: &Mapping, v: VarId, name: &str) -> bool {
        every_column(&self.vars, m, v, name, |table, column| {
            m.nodes
                .iter()
                .any(|n| n.table == table && n.key.len() == 1 && n.key[0] == column)
        })
    }

    /// Whether `e` reads a property that no source of its variable lists and a JSON column of
    /// properties holds: its value is read as JSON text, so that a boolean stays one.
    pub fn is_open_key(&self, m: &Mapping, e: &Expr) -> bool {
        open_key(&self.vars, m, e)
    }

    pub fn is_stored(&self, m: &Mapping, e: &Expr) -> bool {
        stored(m, &self.vars, e)
    }

    /// The type of the vectors that `e` reads, where it is a vector column or a variable that a `WITH` carried one in.
    pub fn vector_of(&self, m: &Mapping, e: &Expr) -> Option<VectorType> {
        vector(&self.vars, m, e)
    }

    pub(crate) fn vector_read(&self, m: &Mapping, e: &Expr) -> Option<VectorRead> {
        vector_read(&self.vars, m, e)
    }
}

const NO_AGGREGATE: &str = "aggregation is not allowed here";

/// The type of a column of a `UNION` whose parts give `types`, all taken at once so that the
/// order of the parts does not matter: one that reads the SQL values of every part as they are,
/// and under which SQL finds two of them equal only when Cypher does. `None` when there is none:
/// a boolean is 0 or 1 to SQL, a date or a datetime is text, and a node, a map, or a list is JSON
/// text, which a plain string is not.
fn union_type(types: &[Type]) -> Option<Type> {
    use Type as T;
    let json = |t: &Type| matches!(t, T::Json | T::List(_) | T::Map);
    let plain = |t: &Type| matches!(t, T::Integer | T::Float | T::String | T::Bytes | T::Any);
    // a value that JSON text holds as it is: the plan writes it so beside a JSON column
    let quoted = |t: &Type| matches!(t, T::Integer | T::Float | T::String);
    // a list of dates is read as dates only under its own type
    fn dates(t: &Type) -> bool {
        match t {
            Type::List(t) => t.is_temporal() || dates(t),
            _ => false,
        }
    }
    let known: Vec<&Type> = types.iter().filter(|t| **t != T::Null).collect();
    let Some(&first) = known.first() else {
        return Some(T::Null);
    };
    if known.iter().all(|t| *t == first) {
        Some(first.clone())
    } else if known.iter().any(|t| dates(t)) {
        None
    } else if known.iter().any(|t| json(t)) {
        known
            .iter()
            .all(|t| json(t) || quoted(t))
            .then_some(T::Json)
    } else {
        known.iter().all(|t| plain(t)).then_some(T::Any)
    }
}

const UNION_TYPES_FIX: &str = "give a column of a UNION one kind of value in every part (numbers and strings mix; a boolean, a date, a datetime, a node, a relationship, and a list of dates each go with their own kind or null): use two columns, or convert with toString()";
const UNION_ENTITY_FIX: &str = "UNION cannot tell two nodes or two relationships apart by what it returns: return their keys or properties, as in RETURN n.id AS id, or use UNION ALL, which keeps every row";

/// Whether `e` gives a stored value: a property of a node or relationship, or what a list, a
/// map, a variable, or a function that hands values on takes from one.
fn stored(m: &Mapping, vars: &[Var], e: &Expr) -> bool {
    let entity = |v: VarId| !matches!(vars[v].kind, VarKind::Value(_));
    carries(m, vars, e, &|x| match x {
        Expr::Prop(v, _) => entity(*v) || vars[*v].stored,
        Expr::Var(v) => vars[*v].stored,
        Expr::Call(Func::Properties, args) => {
            matches!(args.as_slice(), [Expr::Var(v)] if entity(*v))
        }
        Expr::MapProjection(v, true, _) => entity(*v),
        _ => false,
    })
}

/// Trace the values an expression can return, excluding conditions and other inputs.
fn carries(m: &Mapping, vars: &[Var], e: &Expr, source: &impl Fn(&Expr) -> bool) -> bool {
    let from = |x: &Expr| carries(m, vars, x, source);
    match e {
        // A property elsewhere in the list does not turn a literal map entry
        // into a stored value (which can compare as a vector).
        Expr::Field(base, key)
            if literal_list_end(base).is_some() && key_type(m, vars, base, key) != Type::Any =>
        {
            false
        }
        Expr::Field(base, _) | Expr::Index(base, _) => from(base),
        Expr::Call(Func::PathList, args) => from(&args[1]),
        Expr::Call(Func::Head | Func::Last | Func::Coalesce | Func::Apoc(_), args)
        | Expr::List(args) => args.iter().any(from),
        Expr::Map(es) => es.iter().any(|(_, x)| from(x)),
        Expr::MapProjection(_, _, es) => source(e) || es.iter().any(|(_, x)| from(x)),
        Expr::Case(_, branches, otherwise) => {
            branches.iter().any(|(_, x)| from(x)) || otherwise.as_deref().is_some_and(from)
        }
        Expr::Agg(Agg::Collect | Agg::Min | Agg::Max, _, Some(x)) => from(x),
        Expr::Comprehension(_, _, _, item) => from(item),
        _ => source(e),
    }
}

/// What a `CASE` or a `coalesce()` picks from, nulls aside; nothing for another expression.
pub(crate) fn picked(e: &Expr) -> Vec<&Expr> {
    let mut from: Vec<&Expr> = match e {
        Expr::Case(_, bs, o) => bs.iter().map(|(_, v)| v).chain(o.as_deref()).collect(),
        Expr::Call(Func::Coalesce, args) => args.iter().collect(),
        _ => Vec::new(),
    };
    from.retain(|x| **x != Expr::Null);
    from
}

/// Whether `e` is a whole vector, which is a blob and not the JSON text of its type: a property that is a vector column in every
/// table the variable may stand for (`Mapping::is_vector`), or a variable that holds one.
fn vector(vars: &[Var], m: &Mapping, e: &Expr) -> Option<VectorType> {
    vector_read(vars, m, e).map(|read| match read {
        VectorRead::Fixed(t) => t,
        VectorRead::Mixed => VectorType::Float32,
    })
}

fn vector_read(vars: &[Var], m: &Mapping, e: &Expr) -> Option<VectorRead> {
    match e {
        Expr::Prop(v, name) => {
            let every = |test: &dyn Fn(&str, &str) -> bool| every_column(vars, m, *v, name, test);
            let float16 = |table: &str, column: &str| {
                m.packed(table, column)
                    .is_some_and(|p| p.vector_type == VectorType::Float16)
            };
            every(&|table, column| m.is_vector(table, column)).then(|| {
                if every(&float16) {
                    VectorRead::Fixed(VectorType::Float16)
                } else if every(&|table, column| !float16(table, column)) {
                    VectorRead::Fixed(VectorType::Float32)
                } else {
                    VectorRead::Mixed
                }
            })
        }
        Expr::Var(v) => vars[*v].vector.map(VectorRead::Fixed),
        _ => None,
    }
}

/// Whether `e` reads a key of a JSON column of properties, or a value made from one.
fn open_key(vars: &[Var], m: &Mapping, e: &Expr) -> bool {
    let (v, name) = match e {
        Expr::Var(v) => return vars[*v].open_key,
        Expr::Prop(v, name) => (v, name),
        // a value out of a map, a list, or a parameter that the query gives no type for, and a
        // value of a JSON column out of one: its JSON type travels with it, as a key of a JSON
        // column's does (#820, #1034)
        Expr::Field(..) | Expr::Index(..) | Expr::Call(Func::Head | Func::Last, _) => {
            return matches!(type_of(m, vars, e), Type::Any | Type::Json);
        }
        // branches of several types: each branch tells its own type
        Expr::Case(..) | Expr::Call(Func::Coalesce, _) => {
            let whole = type_of(m, vars, e);
            if !matches!(whole, Type::Any | Type::Json) {
                return false;
            }
            let branches: Vec<&Expr> = match e {
                Expr::Case(_, bs, o) => bs.iter().map(|(_, v)| v).chain(o.as_deref()).collect(),
                Expr::Call(_, args) => args.iter().collect(),
                _ => Vec::new(),
            };
            // (a whole column of JSON keeps the text it is stored as, unless another branch
            // is something else)
            // (asked once for each branch: nested calls would take `2^n` steps)
            let open: Vec<bool> = branches.iter().map(|b| open_key(vars, m, b)).collect();
            if whole == Type::Json && !open.contains(&true) {
                return false;
            }
            return branches.iter().zip(open).all(|(b, open)| {
                open || match type_of(m, vars, b) {
                    Type::Null | Type::Boolean | Type::Integer | Type::Float => true,
                    Type::String | Type::List(_) | Type::Map => true,
                    Type::Json => vector(vars, m, b).is_none(),
                    _ => false,
                }
            });
        }
        _ => return false,
    };
    match &vars[*v].kind {
        VarKind::Node { labels } => {
            labels
                .iter()
                .any(|&i| m.dynamic_of(i).is_some_and(|d| d.properties.is_some()))
                && !labels
                    .iter()
                    .any(|&i| m.nodes[i].properties.iter().any(|p| &p.name == name))
        }
        VarKind::Relationship { sources, .. } => {
            sources.iter().any(|&i| opens_properties(m, i))
                && !sources.iter().any(|&i| {
                    m.relationships[i]
                        .properties
                        .iter()
                        .any(|p| &p.name == name)
                })
        }
        VarKind::Value(_) => false,
    }
}

/// Whether `test` holds for the column of the property `name` in every table the variable
/// may stand for, and there is at least one.
fn every_column(
    vars: &[Var],
    m: &Mapping,
    v: VarId,
    name: &str,
    test: impl Fn(&str, &str) -> bool,
) -> bool {
    let mut found = false;
    let mut check = |table: &str, properties: &[Property]| {
        properties.iter().filter(|p| p.name == name).all(|p| {
            found = true;
            test(table, &p.column)
        })
    };
    let all = match &vars[v].kind {
        VarKind::Node { labels } => labels.iter().all(|&i| {
            let n = &m.nodes[i];
            check(&n.table, &n.properties)
        }),
        VarKind::Relationship { sources, .. } => sources.iter().all(|&i| {
            let r = &m.relationships[i];
            let table = match &r.origin {
                RelationshipOrigin::Table { table, .. }
                | RelationshipOrigin::ForeignKey { table } => table,
            };
            check(table, &r.properties)
        }),
        VarKind::Value(_) => false,
    };
    all && found
}

/// Whether a node variable may stand for a table with a `DYNAMIC PROPERTIES` column.
fn open_node(m: &Mapping, vars: &[Var], v: VarId) -> bool {
    match &vars[v].kind {
        VarKind::Node { labels } => labels
            .iter()
            .any(|&i| m.dynamic_of(i).is_some_and(|d| d.properties.is_some())),
        VarKind::Relationship { sources, .. } => sources.iter().any(|&i| opens_properties(m, i)),
        _ => false,
    }
}

/// Whether the rows of this relationship source keep the properties the mapping does not list
/// in a JSON column.
fn opens_properties(m: &Mapping, source: usize) -> bool {
    match &m.relationships[source].origin {
        RelationshipOrigin::Table { table, .. } => {
            m.dynamic.get(table).is_some_and(|d| d.properties.is_some())
        }
        RelationshipOrigin::ForeignKey { .. } => false,
    }
}

fn properties(m: &Mapping, vars: &[Var], v: VarId) -> Vec<(String, Type)> {
    let lists: Vec<&Vec<crate::mapping::Property>> = match &vars[v].kind {
        VarKind::Node { labels } => labels.iter().map(|&i| &m.nodes[i].properties).collect(),
        VarKind::Relationship { sources, .. } => sources
            .iter()
            .map(|&i| &m.relationships[i].properties)
            .collect(),
        VarKind::Value(_) => Vec::new(),
    };
    let mut out: Vec<(String, Type)> = Vec::new();
    for ps in lists {
        for p in ps {
            let t = Type::of(p.value_type);
            match out.iter_mut().find(|(n, _)| *n == p.name) {
                Some((_, have)) if *have != t => *have = Type::Any,
                Some(_) => {}
                None => out.push((p.name.clone(), t)),
            }
        }
    }
    out
}

/// Which expression supplies the value, without skipping evaluation of the rest.
fn literal_list_end(e: &Expr) -> Option<(&Expr, &[Expr])> {
    let Expr::Call(f, args) = e else { return None };
    match (f, args.as_slice()) {
        (Func::Head, [Expr::List(xs)]) => Some((xs.first()?, xs)),
        (Func::Last, [Expr::List(xs)]) => Some((xs.last()?, xs)),
        _ => None,
    }
}

/// A value that the statement writes as it is.
fn is_literal(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Null | Expr::Bool(_) | Expr::Int(_) | Expr::Float(_) | Expr::Str(_)
    )
}

/// What is known of the entries of a map that the statement writes out. Shared, and made once
/// for each map, so that a query that projects one many times stays linear.
type Shape = Rc<BTreeMap<String, Entry>>;

/// One entry of a [`Shape`]: what `dated()` says of it, and its own entries where it is a map.
#[derive(Debug, Clone, Default)]
struct Entry {
    dated: (bool, bool),
    map: Option<Shape>,
}

/// The type of `base.key` when the query itself gives the keys of the map: `properties(v)`, a
/// map projection, or a map literal (`Null` for a key the map does not have). `Any` otherwise.
fn key_type(m: &Mapping, vars: &[Var], base: &Expr, key: &str) -> Type {
    let prop = |v: VarId| {
        properties(m, vars, v)
            .into_iter()
            .find(|(n, _)| n == key)
            .map_or(Type::Null, |(_, t)| t)
    };
    let entry = |es: &[(String, Expr)]| {
        es.iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, x)| type_of(m, vars, x))
    };
    match base {
        Expr::Call(Func::Properties, args) => match args.as_slice() {
            [Expr::Var(v)] => prop(*v),
            _ => Type::Any,
        },
        Expr::Map(es) => entry(es).unwrap_or(Type::Null),
        Expr::Call(Func::Head | Func::Last, _) if crate::temporal::DATE_PARTS.contains(&key) => {
            // Only refine the previously ambiguous case. Keep nested and untyped
            // values out: the JSON list may erase a date inside them.
            if let Some((Expr::Map(es), xs)) = literal_list_end(base)
                && es.iter().all(|(_, v)| is_literal(v))
                && es.iter().filter(|(k, _)| k == key).count() <= 1
                && xs.iter().any(|x| type_of(m, vars, x).is_temporal())
            {
                entry(es).unwrap_or(Type::Null)
            } else {
                Type::Any
            }
        }
        Expr::MapProjection(v, all, es) => match entry(es) {
            Some(t) => t,
            None if *all => prop(*v),
            None => Type::Null,
        },
        _ => Type::Any,
    }
}

/// The microseconds in one of the key `name` of `datetime({name: n})`, when `name` counts from
/// 1970. Neo4j takes the key in any case.
fn epoch_unit(name: &str) -> Option<i64> {
    [("epochMillis", 1_000), ("epochSeconds", 1_000_000)]
        .into_iter()
        .find_map(|(unit, micros)| name.eq_ignore_ascii_case(unit).then_some(micros))
}

/// The argument of `duration(x)`.
fn duration_of(e: &ast::Expr) -> Option<&ast::Expr> {
    match &e.kind {
        ast::ExprKind::Function {
            name,
            distinct: false,
            arguments,
        } if name.text.eq_ignore_ascii_case("duration") && arguments.len() == 1 => {
            Some(&arguments[0])
        }
        _ => None,
    }
}

/// The name in lower case and the two arguments of `duration.between(a, b)` and its kin.
fn measure_of(e: &ast::Expr) -> Option<(&'static str, &ast::Expr, &ast::Expr)> {
    let ast::ExprKind::Function {
        name,
        distinct: false,
        arguments,
    } = &e.kind
    else {
        return None;
    };
    let lower = name.text.to_ascii_lowercase();
    let (_, measure) = crate::temporal::Measure::ALL
        .into_iter()
        .find(|(_, n)| *n == lower)?;
    match arguments.as_slice() {
        [a, b] => Some((measure, a, b)),
        _ => None,
    }
}

fn type_of(m: &Mapping, vars: &[Var], e: &Expr) -> Type {
    let t = |x: &Expr| type_of(m, vars, x);
    match e {
        Expr::Null => Type::Null,
        Expr::Bool(_) => Type::Boolean,
        Expr::Int(_) => Type::Integer,
        Expr::Float(_) => Type::Float,
        Expr::Str(_) => Type::String,
        Expr::List(items) => {
            // the elements' one type; a list that mixes types says nothing of an element
            Type::List(Box::new(
                common(items.iter().map(t).collect()).unwrap_or(Type::Any),
            ))
        }
        Expr::Map(_) | Expr::MapProjection(..) => Type::Map,
        Expr::Param(_, t) => t.clone(),
        Expr::Field(base, key) => key_type(m, vars, base, key),
        Expr::Var(v) => match &vars[*v].kind {
            VarKind::Node { .. } => Type::Node,
            VarKind::Relationship { .. } => Type::Relationship,
            VarKind::Value(t) => t.clone(),
        },
        // A foreign-key edge can read a node's indexed BLOB as a vector.
        Expr::Prop(v, _)
            if matches!(vars[*v].kind, VarKind::Relationship { .. })
                && vector(vars, m, e).is_some() =>
        {
            Type::Json
        }
        Expr::Prop(v, name) => properties(m, vars, *v)
            .into_iter()
            .find(|(n, _)| n == name)
            .map_or_else(
                // a property the mapping does not list, in a JSON column: any value
                || {
                    if open_node(m, vars, *v) {
                        Type::Any
                    } else {
                        Type::Null
                    }
                },
                |(_, t)| t,
            ),
        // the type of the base once: asking for it in the guard and again in the arm made a chain
        // of n subscripts cost 2^n (#406)
        Expr::Index(base, key) => {
            let tb = t(base);
            match key.as_ref() {
                Expr::Str(k) if tb == Type::Map => key_type(m, vars, base, k),
                _ => tb.element(),
            }
        }
        Expr::Unary(UnaryOp::Not, _) => Type::Boolean,
        Expr::Unary(_, x) => t(x),
        Expr::Binary(op, a, b) => {
            use BinaryOp as B;
            let (ta, tb) = (t(a), t(b));
            match op {
                B::Add if ta == Type::String || tb == Type::String => Type::String,
                B::Add | B::Subtract | B::Multiply | B::Divide | B::Modulo => {
                    if ta == Type::Float || tb == Type::Float {
                        Type::Float
                    } else if ta == Type::Integer && tb == Type::Integer {
                        Type::Integer
                    } else {
                        Type::Any
                    }
                }
                B::Power => Type::Float,
                _ => Type::Boolean,
            }
        }
        Expr::IsNull(..) | Expr::Exists(..) | Expr::Quant(..) => Type::Boolean,
        Expr::Comprehension(_, _, _, item) => Type::List(Box::new(t(item))),
        Expr::Call(f, args) => match f {
            // arguments of two types give a value of either type
            Func::Coalesce => {
                let ts: Vec<Type> = args.iter().map(t).filter(|x| *x != Type::Null).collect();
                common(ts).unwrap_or(Type::Null)
            }
            Func::ToLower
            | Func::ToUpper
            | Func::Trim
            | Func::LTrim
            | Func::RTrim
            | Func::ToString
            | Func::Type => Type::String,
            Func::Size | Func::ToInteger | Func::CountMatches => Type::Integer,
            Func::ToFloat => Type::Float,
            Func::Head | Func::Last => t(&args[0]).element(),
            Func::Abs => t(&args[0]),
            Func::Floor | Func::Round | Func::VectorCosine | Func::VectorEuclidean => Type::Float,
            Func::Vector => Type::Bytes,
            Func::To(Form::Date) => Type::Date,
            Func::To(Form::DateTime) => Type::DateTime,
            Func::To(Form::LocalDateTime) => Type::LocalDateTime,
            Func::Shift => t(&args[0]),
            Func::DurationPart | Func::DatePart => Type::Integer,
            Func::FromEpoch => Type::DateTime,
            Func::Substring | Func::Replace => Type::String,
            Func::Split | Func::Keys => Type::List(Box::new(Type::String)),
            Func::Labels => Type::List(Box::new(Type::String)),
            Func::PathList => t(&args[1]),
            Func::HasLabel => Type::Boolean,
            Func::Id => Type::Any,
            Func::Properties => Type::Map,
            Func::Apoc(Apoc::RemoveKeys | Apoc::Clean) => Type::Map,
            Func::Apoc(Apoc::ToSet) => match t(&args[0]) {
                list @ (Type::List(_) | Type::Null) => list,
                _ => Type::List(Box::new(Type::Any)),
            },
            Func::Apoc(Apoc::Flatten) => match t(&args[0]) {
                list @ Type::List(_) if args[1] == Expr::Bool(true) => {
                    Type::List(Box::new(element_of(list)))
                }
                Type::List(of) if matches!(*of, Type::List(_)) => *of,
                Type::List(of) => Type::List(of),
                _ => Type::List(Box::new(Type::Any)),
            },
        },
        Expr::Agg(a, _, arg) => match (a, arg) {
            (Agg::Count, _) | (_, None) => Type::Integer,
            (Agg::Avg, _) => Type::Float,
            (Agg::Collect, Some(x)) => Type::List(Box::new(t(x))),
            // the sum of no values is 0
            (Agg::Sum, Some(x)) if t(x) == Type::Null => Type::Integer,
            (_, Some(x)) => t(x),
        },
        // the common type of every branch, as for `coalesce`: branches of two types give `Any`
        Expr::Case(_, branches, otherwise) => {
            let ts: Vec<Type> = branches
                .iter()
                .map(|(_, v)| t(v))
                .chain(otherwise.iter().map(|x| t(x)))
                .filter(|x| *x != Type::Null)
                .collect();
            common(ts).unwrap_or(Type::Null)
        }
    }
}

/// An empty list goes with any list. It is typed as a list of nulls, and where another list is
/// among `items`, those are left out of what decides their one type.
pub(crate) fn drop_empty_lists<T>(items: &mut Vec<T>, type_of: impl Fn(&T) -> Option<&Type>) {
    let empty = |t: &Type| matches!(t, Type::List(e) if **e == Type::Null);
    let other = |t: &Type| matches!(t, Type::List(_)) && !empty(t);
    if items.iter().filter_map(&type_of).any(other) {
        items.retain(|i| !type_of(i).is_some_and(empty));
    }
}

/// The `MERGE` of a call, for the relationships of the type `kind`, which it names `name`.
fn of_type(c: &ast::Merge, name: &str, kind: &str) -> ast::Merge {
    let mut arm = c.clone();
    let (rp, _) = &mut arm.pattern.steps[0];
    let span = rp.variable.as_ref().map_or(rp.span, |v| v.span);
    let name = ast::Name {
        text: name.to_owned(),
        span,
    };
    rp.variable = Some(name.clone());
    rp.types = vec![ast::Name {
        text: kind.to_owned(),
        span: rp.span,
    }];
    for item in arm.on_create.iter_mut().chain(&mut arm.on_match) {
        let (ast::SetItem::Property { variable, .. } | ast::SetItem::Map { variable, .. }) = item;
        *variable = name.clone();
    }
    arm
}

/// The one type of several values, nulls aside, and `Any` when they differ.
fn common(mut types: Vec<Type>) -> Option<Type> {
    types.retain(|x| *x != Type::Null);
    drop_empty_lists(&mut types, |t| Some(t));
    let first = types.first()?.clone();
    Some(if types.iter().all(|x| *x == first) {
        first
    } else {
        Type::Any
    })
}

/// Resolve `query` (parsed from `text`) against `mapping`.
/// A type that no arithmetic here takes (a string, a boolean, a date, or a datetime), as far as
/// the mapping, the query, or a parameter's value says.
fn not_number(t: &Type) -> bool {
    matches!(
        t,
        Type::String | Type::Boolean | Type::Node | Type::Relationship | Type::Map
    ) || t.is_temporal()
}

pub fn resolve(text: &str, query: &ast::Query, mapping: &Mapping) -> Result<Bound, Error> {
    resolve_with(text, query, mapping, &BTreeMap::new())
}

/// [`resolve`], with the types of the parameters' values: a parameter is then typed like a
/// literal of that type, so the rules that compare, add, and convert across types apply to it.
pub fn resolve_with(
    text: &str,
    query: &ast::Query,
    mapping: &Mapping,
    param_types: &BTreeMap<String, Type>,
) -> Result<Bound, Error> {
    // what runs with the elements of a list as values keeps its answer, and the order of its list
    let mut bound = resolve_clauses(text, query, mapping, param_types, 0);
    for (i, c) in query
        .read_clauses()
        .zip(query.read_clauses().skip(1))
        .enumerate()
    {
        if bound.is_ok() {
            break;
        }
        if matches!(c, (ast::Clause::With(_), ast::Clause::Unwind(_))) {
            bound = resolve_clauses(text, query, mapping, param_types, i + 1);
        }
    }
    bound
}

/// `unwound`: among how many of the first clauses an `UNWIND` right after its `collect()` gives nodes and
/// relationships (see [`Resolver::unwound_collect`]) instead of values.
fn resolve_clauses(
    text: &str,
    query: &ast::Query,
    mapping: &Mapping,
    param_types: &BTreeMap<String, Type>,
    unwound: usize,
) -> Result<Bound, Error> {
    let mut r = Resolver {
        text,
        m: mapping,
        vars: Vec::new(),
        fixed_paths: BTreeMap::new(),
        bounded_paths: BTreeMap::new(),
        search_paths: Vec::new(),
        mixed_dates: Vec::new(),
        scope: BTreeMap::new(),
        params: BTreeSet::new(),
        param_types,
        count_params: BTreeSet::new(),
        notices: Vec::new(),
        open_labels: BTreeSet::new(),
        unknown: Vec::new(),
        in_aggregate: false,
        presence: false,
        mixed_vars: BTreeSet::new(),
        dated_vars: BTreeSet::new(),
        dynamic_vars: BTreeSet::new(),
        entity_vars: BTreeSet::new(),
        bare_vars: BTreeSet::new(),
        path_values: BTreeMap::new(),
        shapes: BTreeMap::new(),
        created: BTreeSet::new(),
        merged: BTreeSet::new(),
        several: Vec::new(),
        enclosing: None,
        imports: BTreeMap::new(),
    };
    let (mut clauses, union_at) = r.bind(&query.clauses, unwound, None)?;
    if let Some(span) = union_at {
        r.same_columns(&mut clauses, span)?;
        // UNION would compare the JSON text of a node, which two nodes may share
        let entities = clauses.iter().any(|c| match c {
            Clause::Project(p) if p.last => p.items.iter().any(|i| r.carries_entity(&i.expr)),
            _ => false,
        });
        if entities
            && clauses
                .iter()
                .any(|c| matches!(c, Clause::Union { all: false }))
        {
            return Err(syntax::refuse(text, "read.union", span, Some(UNION_ENTITY_FIX)).into());
        }
    }
    // JSON gives the row no temporal tag. Only a calendar extraction may consume the
    // raw element. Otherwise its comparison key could escape into text operations,
    // a map, a wildcard projection or a write. Check the resolved IDs, including CALL.
    for &(v, span) in &r.several {
        if clauses.iter().any(|c| clause_uses(c, v, mentions)) {
            return Err(r.refuse(
                MERGE_REL,
                span,
                "rel may be a relationship of several tables here, which a later clause does not read yet: leave it out, or MATCH the relationship in a statement of its own",
            ));
        }
    }
    for &(v, span) in &r.mixed_dates {
        if clauses.iter().any(|c| clause_uses(c, v, raw_date)) {
            return Err(r.refuse(
                "read.temporal",
                span,
                "take date(x), x.year, x.month or x.day before using a mixed list element",
            ));
        }
    }
    // SEARCH yields a ranked entity and score, but no path length. An
    // unused path name is harmless and was accepted before path lists.
    for &(v, span) in &r.search_paths {
        if clauses.iter().any(|c| clause_reads(c, v)) {
            return Err(r.refuse("read.search_clause", span, "remove the path name before the SEARCH pattern and return the ranked node directly"));
        }
    }
    let mut path_lists = std::mem::take(&mut r.bounded_paths);
    path_lists.retain(|_, lists| lists.nodes.is_some() || lists.relationships.is_some());
    if !path_lists.is_empty() {
        // Lists are computed at MATCH time. A later write could change their properties.
        if clauses.iter().any(writes_graph) {
            return Err(r.refuse(
                "read.named_path",
                query.span,
                "read bounded path lists in a separate query from graph writes",
            ));
        }
        for clause in clauses.iter().flat_map(Clause::reads) {
            let Clause::Match { paths, .. } = clause else {
                continue;
            };
            for path in paths {
                let Some(lists) = path.var.and_then(|v| path_lists.get_mut(&v)) else {
                    continue;
                };
                if lists.nodes.is_some() {
                    for v in std::iter::once(path.start).chain(path.steps.iter().map(|s| s.node)) {
                        if let VarKind::Node { labels } = &r.vars[v].kind {
                            for label in labels.clone() {
                                lists.by_label.entry(label).or_insert_with(|| {
                                    r.push(
                                        "",
                                        VarKind::Node {
                                            labels: vec![label],
                                        },
                                        true,
                                    )
                                });
                            }
                        }
                    }
                }
                for step in &path.steps {
                    for choice in &step.choices {
                        if lists.nodes.is_some()
                            && let Some(label) = r.end_labels(choice).1
                        {
                            lists.by_label.entry(label).or_insert_with(|| {
                                r.push(
                                    "",
                                    VarKind::Node {
                                        labels: vec![label],
                                    },
                                    true,
                                )
                            });
                        }
                        if lists.relationships.is_some() {
                            lists.by_source.entry(choice.source).or_insert_with(|| {
                                r.push(
                                    "",
                                    VarKind::Relationship {
                                        sources: vec![choice.source],
                                        start: None,
                                        end: None,
                                    },
                                    true,
                                )
                            });
                        }
                    }
                }
            }
        }
    }
    let bound = Bound {
        path_lists,
        clauses,
        vars: r.vars,
        parameters: r.params.into_iter().collect(),
        count_parameters: r.count_params.into_iter().collect(),
        notices: r.notices,
        open_labels: r.open_labels.into_iter().collect(),
    };
    if let Some(span) = union_at {
        for (name, types) in bound.union_columns(mapping) {
            if union_type(&types).is_none() {
                let mut told: Vec<String> = types.iter().map(|t| format!("{t:?}")).collect();
                told.sort();
                told.dedup();
                return Err(syntax::refuse_with(
                    text,
                    "read.union",
                    span,
                    format!(
                        "the column `{name}` is {} in different parts: {UNION_TYPES_FIX}",
                        told.join(" and ")
                    ),
                )
                .into());
            }
        }
    }
    Ok(bound)
}

/// The support matrix ids of `CREATE` of a node and of a relationship.
pub(crate) const CREATE_NODE: &str = "write.create.node";
pub(crate) const CREATE_REL: &str = "write.create.rel";
/// The support matrix ids of `MERGE` of a node and of a relationship.
pub(crate) const MERGE_NODE: &str = "write.merge.node";
pub(crate) const MERGE_REL: &str = "write.merge.rel";
/// The support matrix ids of `SET` and `REMOVE` of a property, and of `SET x = map`.
pub(crate) const SET_PROPERTY: &str = "write.set.property";
pub(crate) const SET_REPLACE: &str = "write.set.replace";
pub(crate) const REMOVE_PROPERTY: &str = "write.remove.property";
/// The support matrix ids of `DELETE` and `DETACH DELETE`.
pub(crate) const DELETE: &str = "write.delete";
pub(crate) const DETACH_DELETE: &str = "write.detach_delete";
const CHOICE_FIX: &str = "coalesce() and CASE do not give a node here: read the property in each branch, as in CASE WHEN c THEN a.name ELSE b.name END, or use OPTIONAL MATCH";
const DELETE_FIX: &str = "DELETE takes variables that a MATCH binds to nodes or relationships: match what to delete, as in MATCH (n:Label {key: $key}) DELETE n, or UNWIND the list and match each";

fn writes_graph(c: &Clause) -> bool {
    matches!(
        c,
        Clause::Create { .. }
            | Clause::Merge { .. }
            | Clause::MergeRelationship { .. }
            | Clause::Set(_)
            | Clause::Delete { .. }
    )
}

/// Whether `text` may read the variable `name`: it holds the name other than as a parameter, or
/// after the `.` of a property. A string, a comment, or a label that holds it counts too, which only leaves a
/// list as it is. A name that needs backticks always counts.
fn names(text: &str, name: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_';
    !name.chars().all(word)
        || text.match_indices(name).any(|(at, _)| {
            let before = &text[..at];
            !before.ends_with(word)
                && !before.ends_with('$')
                && !text[at + name.len()..].starts_with(word)
                && (!before.ends_with('.') || before.ends_with(".."))
        })
}

/// The labels of a node source.
fn labels_of(m: &Mapping, i: usize) -> BTreeSet<&str> {
    m.nodes[i].labels.iter().map(String::as_str).collect()
}

/// Whether an expression matches a pattern, and so reads the graph.
fn reads_graph(e: &Expr) -> bool {
    matches!(e, Expr::Exists(..)) || children(e).into_iter().any(reads_graph)
}

/// Whether `e` has brackets over a list, which bind a variable of their own each time written.
fn binds_element(e: &Expr) -> bool {
    matches!(e, Expr::Quant(..) | Expr::Comprehension(..))
        || children(e).into_iter().any(binds_element)
}

const MERGE_READS_FIX: &str = "a value of a new row cannot read what a MERGE of the same statement binds yet: bind the value with WITH before the writes, SET it after the MERGE, or send separate statements in one transaction block";

/// The fix of a property that the table has no column for.
pub(crate) fn no_column(m: &Mapping, table: &str, name: &str) -> String {
    if let Some(column) = m.dynamic.get(table).and_then(|d| d.properties.as_ref()) {
        return format!(
            "the table {table} keeps a property it does not list in its JSON column {column}, and this write does not set one there yet (CREATE, and SET n.{name} = value, do): write {name} with CREATE or SET n.{name} = value, list it in the mapping (PROPERTIES), or write it in SQL, as in UPDATE {} SET {} = json_set({}, '$.{name}', value)",
            quote(table),
            quote(column),
            quote(column),
        );
    }
    format!(
        "the table {table} has no property {name}: add the column, as in ALTER TABLE {} ADD COLUMN {} (and to the mapping when you declare one), or leave the property out",
        quote(table),
        quote(name),
    )
}

/// Replace each read of a property of `v` in `e` by what `holds` has for it, or null. `false`
/// where `e` reads `v` in another way.
fn substitute(e: &mut Expr, v: VarId, holds: &BTreeMap<String, Expr>) -> bool {
    match e {
        Expr::Prop(x, name) if *x == v => {
            *e = holds.get(name).cloned().unwrap_or(Expr::Null);
            true
        }
        Expr::Var(x) => *x != v,
        Expr::MapProjection(x, ..) if *x == v => false,
        Expr::Exists(..) => !mentions(e, v),
        e => children_mut(e).into_iter().all(|x| substitute(x, v, holds)),
    }
}

fn children_mut(e: &mut Expr) -> Vec<&mut Expr> {
    match e {
        Expr::List(xs) | Expr::Call(_, xs) => xs.iter_mut().collect(),
        Expr::Map(es) | Expr::MapProjection(_, _, es) => es.iter_mut().map(|(_, x)| x).collect(),
        Expr::Field(x, _) | Expr::Unary(_, x) | Expr::IsNull(_, x) => vec![&mut **x],
        Expr::Agg(_, _, x) | Expr::Exists(_, x) => x.as_deref_mut().into_iter().collect(),
        Expr::Index(a, b) | Expr::Binary(_, a, b) | Expr::Quant(_, _, a, b) => {
            vec![&mut **a, &mut **b]
        }
        Expr::Comprehension(_, list, p, item) => {
            [Some(&mut **list), p.as_deref_mut(), Some(&mut **item)]
                .into_iter()
                .flatten()
                .collect()
        }
        Expr::Case(s, bs, o) => s
            .as_deref_mut()
            .into_iter()
            .chain(bs.iter_mut().flat_map(|(a, b)| [a, b]))
            .chain(o.as_deref_mut())
            .collect(),
        _ => Vec::new(),
    }
}

const UNLABELED_FIX: &str = "add the label of the node's table to the pattern, as in (n:Label)";
const TEMPORAL_FIX: &str = "read the time with date(), datetime(), localdatetime(), or timestamp() with no argument, or date('2026-01-31') or datetime('2026-01-31T09:30:00Z') with one string literal; take date(x), datetime(x), or localdatetime(x) of one date or datetime, as in date(e.at), or datetime({epochMillis: n}) or datetime({epochSeconds: n}) of an integer; add or take away a duration, as in datetime() - duration('P7D'); or read a part of duration.between(a, b), as in duration.between(a, b).days: a duration is no value of its own here";
const VECTOR_FIX: &str = "only vector.similarity.cosine and vector.similarity.euclidean are built: for a nearest-neighbour search use CALL db.index.vector.queryNodes, the search procedure";
const FUNCTION_FIX: &str = "write the expression in Cypher or in the host";
const RELATIONSHIP_SEARCH_FIX: &str = "db.index.fulltext.queryRelationships is not built yet: search the node table with db.index.fulltext.queryNodes, or a relationship vector index with db.index.vector.queryRelationships";
const INDEX_NAME_FIX: &str = "write the index name as a string literal, as in db.index.vector.queryNodes('memory_embedding', $k, $vector); the mapping's search list names the indexes";
const CORRELATED_FIX: &str = "pass the query, the number of results, and the vector as parameters or literals; a search that reads a variable of an earlier clause is not built yet";
const SEARCH_SHAPE_FIX: &str = "write a MATCH of one node pattern with one label and no properties, or of one relationship between two bare nodes, then the subclause for the same variable: MATCH (n:Label) SEARCH n IN (VECTOR INDEX name FOR $vector LIMIT k), or MATCH ()-[r:TYPE]-() SEARCH r IN (...); a search over a pattern with more in it is not built";
const SEARCH_FULLTEXT_FIX: &str =
    "only the vector form is built: use CALL db.index.fulltext.queryNodes for a full-text search";
const SEARCH_SKIP_FIX: &str =
    "take the first rows with LIMIT and skip in the host: SKIP inside SEARCH is not built";
const SEARCH_LABEL_FIX: &str = "give the label of the table that the index covers: the mapping's search list says which table that is";
const SEARCH_FILTER_FIX: &str = "the filter inside SEARCH reads the searched node, parameters, and literals only: compare its properties as in WHERE n.tenant = $tenant, and put anything else in the WHERE after the subclause";
const SEARCH_OPTIONS_FIX: &str =
    "write the options as a map literal with limit only, as in {limit: $limit}";
const SKIP_LIMIT_FIX: &str =
    "compute the value in your code and pass it as one parameter, as in LIMIT $limit";

/// Whether an expression reads a variable (and so would need a search per row).
/// Whether `e` reads a variable other than `own`.
fn reads_other_variable(e: &ast::Expr, own: &str) -> bool {
    use ast::ExprKind as K;
    let any = |xs: &[ast::Expr]| xs.iter().any(|x| reads_other_variable(x, own));
    match &e.kind {
        K::Variable(v) => v != own,
        K::Pattern(_) | K::Subquery { .. } | K::MapProjection { .. } => true,
        K::Property(b, _) | K::Unary(_, b) | K::IsNull { operand: b, .. } => {
            reads_other_variable(b, own)
        }
        K::Index(a, b) | K::Binary(_, a, b) => {
            reads_other_variable(a, own) || reads_other_variable(b, own)
        }
        K::List(xs) | K::Function { arguments: xs, .. } => any(xs),
        K::Map(es) => es.iter().any(|(_, x)| reads_other_variable(x, own)),
        K::Case {
            subject,
            branches,
            otherwise,
        } => {
            subject
                .as_deref()
                .is_some_and(|x| reads_other_variable(x, own))
                || branches
                    .iter()
                    .any(|(a, b)| reads_other_variable(a, own) || reads_other_variable(b, own))
                || otherwise
                    .as_deref()
                    .is_some_and(|x| reads_other_variable(x, own))
        }
        _ => false,
    }
}

fn reads_variable(e: &ast::Expr) -> bool {
    use ast::ExprKind as K;
    match &e.kind {
        K::Variable(_) | K::Pattern(_) | K::Subquery { .. } | K::MapProjection { .. } => true,
        K::Property(b, _) | K::Unary(_, b) | K::IsNull { operand: b, .. } => reads_variable(b),
        K::Index(a, b) | K::Binary(_, a, b) => reads_variable(a) || reads_variable(b),
        K::List(xs) | K::Function { arguments: xs, .. } => xs.iter().any(reads_variable),
        K::Map(es) => es.iter().any(|(_, x)| reads_variable(x)),
        K::Case {
            subject,
            branches,
            otherwise,
        } => {
            subject.as_deref().is_some_and(reads_variable)
                || branches
                    .iter()
                    .any(|(a, b)| reads_variable(a) || reads_variable(b))
                || otherwise.as_deref().is_some_and(reads_variable)
        }
        _ => false,
    }
}
const ROUND_FIX: &str =
    "round to a whole number with round(x), or round to a precision in the host";
const NUMBER_FIX: &str = "pass a number: a numeric property, a literal, or toFloat() of the value";
/// The fix for path uses that cannot return the ordered lists.
const PATH_FIX: &str = "read the length of the path in the same clause, as in length(path) or size(relationships(path)); to return the nodes and relationships, name them by their own variables";

const SUBSTRING_FIX: &str = "pass a string, and the start and length as literal integers of 0 or more, as in substring(n.text, 0, 100); convert other values with toString()";
const REPLACE_FIX: &str = "pass strings, and the text to replace as a literal that is not empty, as in replace(n.name, ' ', '_')";
const SPLIT_FIX: &str =
    "pass a string, and the delimiter as a literal that is not empty, as in split(n.tags, ',')";
const KEYS_FIX: &str = "pass a node, a relationship, or a map";

/// Where a value can contain a materialized node or edge from a named path.
/// Shared children keep projected aliases cheap. A scalar has no entry.
#[derive(Clone)]
enum PathValue {
    Entity,
    List(std::rc::Rc<PathValue>),
    Map(std::rc::Rc<BTreeMap<String, PathValue>>),
    Mixed,
}

impl PathValue {
    fn select(self, key: Option<&str>) -> Option<Self> {
        match self {
            Self::Entity => None, // A property of an entity is a value.
            Self::List(item) => Some((*item).clone()),
            Self::Map(fields) if key.is_some() => fields.get(key?).cloned(),
            Self::Map(_) | Self::Mixed => Some(Self::Mixed),
        }
    }

    fn list(self) -> Self {
        Self::List(std::rc::Rc::new(self))
    }

    /// Keep a common shape across alternatives, including nested projected maps.
    fn merge(self, other: Self) -> Self {
        use std::rc::Rc;
        match (self, other) {
            (Self::Entity, Self::Entity) => Self::Entity,
            (Self::List(a), Self::List(b)) if Rc::ptr_eq(&a, &b) => Self::List(a),
            (Self::List(a), Self::List(b)) => {
                Rc::unwrap_or_clone(a).merge(Rc::unwrap_or_clone(b)).list()
            }
            (Self::Map(a), Self::Map(b)) => {
                if Rc::ptr_eq(&a, &b) {
                    return Self::Map(a);
                }
                let mut fields = Rc::unwrap_or_clone(a);
                for (key, v) in Rc::unwrap_or_clone(b) {
                    let joined = match fields.remove(&key) {
                        Some(prev) => prev.merge(v),
                        None => v,
                    };
                    fields.insert(key, joined);
                }
                Self::Map(Rc::new(fields))
            }
            _ => Self::Mixed,
        }
    }
}

/// A CALL exports bindings, while a final read returns their written column names.
enum ProjectionSite {
    With,
    Read,
    Write,
    Call,
}

struct Resolver<'a> {
    text: &'a str,
    m: &'a Mapping,
    /// The scope around the `CALL { }` being bound.
    enclosing: Option<BTreeMap<String, VarId>>,
    /// What its scope clause imports: visible in the whole body.
    imports: BTreeMap<String, VarId>,
    vars: Vec<Var>,
    /// Node and relationship bindings in traversal order, including anonymous steps.
    fixed_paths: BTreeMap<VarId, (Vec<VarId>, Vec<VarId>)>,
    bounded_paths: BTreeMap<VarId, PathLists>,
    search_paths: Vec<(VarId, Span)>,
    mixed_dates: Vec<(VarId, Span)>,
    scope: BTreeMap<String, VarId>,
    params: BTreeSet<String>,
    /// The types of the parameters' values, when the caller knows them.
    param_types: &'a BTreeMap<String, Type>,
    /// Parameters that are the whole of a `SKIP` or `LIMIT`.
    count_params: BTreeSet<String>,
    notices: Vec<Notice>,
    open_labels: BTreeSet<String>,
    /// Variables whose unknown property (read as null) an expression reads outside aggregates,
    /// for the grouping-key check, which cannot see them in the null.
    unknown: Vec<(VarId, String)>,
    in_aggregate: bool,
    /// The next expression is asked only whether it is null (see [`Resolver::choice`]).
    presence: bool,
    /// Variables that hold a list whose elements mix types (see `mixed`).
    mixed_vars: BTreeSet<VarId>,
    /// Variables whose value is a date on some rows and a datetime on others (or their
    /// elements are), which their type `Any` does not say (#966).
    dated_vars: BTreeSet<VarId>,
    /// Values passed through a binding from a dynamic property.
    dynamic_vars: BTreeSet<VarId>,
    /// The value variables that hold a node or a relationship, in a list or a map.
    entity_vars: BTreeSet<VarId>,
    /// The value variables that hold a date or datetime in a list beside other values, which
    /// the list does not tell from its text.
    bare_vars: BTreeSet<VarId>,
    /// Variables whose values may contain materialized path entities.
    path_values: BTreeMap<VarId, PathValue>,
    /// The variables that were given a map written in the statement: whether an entry is a
    /// date or datetime is known from that alone (#974).
    shapes: BTreeMap<VarId, Shape>,
    /// The nodes that the statement creates.
    created: BTreeSet<VarId>,
    /// The nodes that a `MERGE` of the statement binds.
    merged: BTreeSet<VarId>,
    /// What `YIELD rel` of `apoc.merge.relationship` named where the relationship may be of
    /// several tables: no clause reads it.
    several: Vec<(VarId, Span)>,
}

/// Node label sets while a pattern is narrowed: `None` is any label.
type Labels = BTreeMap<VarId, Option<BTreeSet<usize>>>;

impl Resolver<'_> {
    fn semantic(&self, code: &'static str, message: impl Into<Message>, span: Span) -> Error {
        let (line, column) = span.line_column(self.text);
        Error::Semantic(Semantic {
            code,
            message: message.into(),
            span,
            line,
            column,
        })
    }

    fn refuse(&self, feature: &'static str, span: Span, fix: &'static str) -> Error {
        syntax::refuse(self.text, feature, span, Some(fix)).into()
    }

    fn refuse_with(&self, feature: &'static str, span: Span, fix: String) -> Error {
        syntax::refuse_with(self.text, feature, span, fix).into()
    }

    /// One `MERGE`: of a node, or of one relationship between two nodes that are bound.
    fn merge_clause(&mut self, c: &ast::Merge) -> Result<Clause, Error> {
        match c.pattern.steps.len() {
            0 => self.merge_node(c),
            1 => self.merge_relationship(c),
            _ => Err(self.refuse(
                MERGE_REL,
                c.span,
                "MERGE writes one relationship between two nodes that are bound: split a longer pattern into MERGE of each node, then MERGE of each relationship",
            )),
        }
    }

    /// One `MERGE` of a node. Its pattern takes the node table with exactly the labels written,
    /// and its values and those of `ON CREATE SET` are read from what the reading part bound,
    /// as the values of a `CREATE` are.
    fn merge_node(&mut self, c: &ast::Merge) -> Result<Clause, Error> {
        let np = &c.pattern.start;
        if let Some(n) = &np.variable
            && self.scope.contains_key(&n.text)
        {
            return Err(self.semantic(
                "SyntaxError",
                format!("variable `{}` already declared", n.text),
                n.span,
            ));
        }
        let (source, kind) = self.written_source(np, MERGE_NODE)?;
        let entries = match &np.properties {
            None => &[][..],
            Some(ast::Properties::Map(entries)) => entries.as_slice(),
            Some(ast::Properties::Parameter(p)) => {
                return Err(self.refuse(
                    MERGE_NODE,
                    p.span,
                    "write the properties in the pattern, as in {key: $value}",
                ));
            }
        };
        let m: &Mapping = self.m;
        let node = &m.nodes[source];
        let mut properties: Vec<(usize, Expr)> = Vec::new();
        let mut open: Vec<(String, Expr)> = Vec::new();
        let mut seen = BTreeSet::new();
        for (key, written) in entries {
            if !seen.insert(key.text.as_str()) {
                return Err(self.refuse(MERGE_NODE, key.span, "write each property once"));
            }
            let value = self.created_value(MERGE_NODE, written, &[])?;
            let Some(i) = node.properties.iter().position(|p| p.name == key.text) else {
                // a property that the table keeps in its JSON column is matched there
                if m.dynamic_of(source).is_some_and(|d| d.properties.is_some()) {
                    open.push((key.text.clone(), value));
                    continue;
                }
                return Err(self.refuse_with(
                    MERGE_NODE,
                    key.span,
                    no_column(m, &node.table, &key.text),
                ));
            };
            properties.push((i, value));
        }
        let pattern = properties.len();
        let pattern_open = open.len();
        let name = np.variable.as_ref().map_or("", |n| n.text.as_str());
        let var = self.push(
            name,
            VarKind::Node {
                labels: vec![source],
            },
            np.variable.is_none(),
        );
        if np.variable.is_some() {
            self.scope.insert(name.to_string(), var);
        }
        self.merge_on_create(
            MERGE_NODE,
            c,
            var,
            (&node.properties, &node.table),
            &mut properties,
            (
                &mut open,
                m.dynamic_of(source).is_some_and(|d| d.properties.is_some()),
            ),
            &mut seen,
        )?;
        let new = NewNode {
            var,
            source,
            properties,
            open,
            pattern_open,
            kind,
            span: np.span,
        };
        let on_match = self.merge_on_match(MERGE_NODE, c, var)?;
        self.merged.insert(var);
        Ok(Clause::Merge {
            node: new,
            pattern,
            on_match,
            span: c.span,
        })
    }

    /// One `MERGE` of a relationship between two nodes that are bound before, as the pattern
    /// names them (a variable each, with no label and no property).
    fn merge_relationship(&mut self, c: &ast::Merge) -> Result<Clause, Error> {
        let (rp, end) = &c.pattern.steps[0];
        let bound = |this: &Self, np: &ast::NodePattern| -> Result<VarId, Error> {
            let var = np
                .variable
                .as_ref()
                .filter(|_| np.labels.is_empty() && np.properties.is_none())
                .and_then(|n| this.scope.get(&n.text).copied())
                .filter(|&v| matches!(this.vars[v].kind, VarKind::Node { .. }));
            var.ok_or_else(|| {
                this.refuse(
                    MERGE_REL,
                    np.span,
                    "MERGE of a relationship takes two nodes that are bound before, written as their variables: MERGE each node first, then the relationship",
                )
            })
        };
        let (left, right) = (bound(self, &c.pattern.start)?, bound(self, end)?);
        if rp.direction == ast::Direction::Either {
            return Err(self.refuse(
                MERGE_REL,
                rp.span,
                "MERGE of a relationship without a direction matches both directions, and creates one from left to right: write the direction",
            ));
        }
        let mut rel = self.create_rel(rp, left, right, &[], &[], true)?;
        let m: &Mapping = self.m;
        let source = &m.relationships[rel.source];
        let (RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table }) =
            &source.origin;
        if matches!(source.origin, RelationshipOrigin::ForeignKey { .. })
            && !(c.on_create.is_empty() && c.on_match.is_empty())
        {
            return Err(self.refuse(
                MERGE_REL,
                c.span,
                "a foreign key relationship holds no property, so ON CREATE SET and ON MATCH SET have nothing to write: use an edge table, or leave them out",
            ));
        }
        if !rel.open.is_empty() && c.call.is_none() {
            return Err(self.refuse(
                MERGE_REL,
                rp.span,
                "MERGE of an open relationship finds it by its ends and its type: write its properties in ON CREATE SET, as in MERGE (a)-[r:KNOWS]->(b) ON CREATE SET r.since = $since",
            ));
        }
        let pattern = rel.properties.len();
        let pattern_open = rel.open.len();
        let mut seen: BTreeSet<&str> = rp
            .properties
            .iter()
            .flat_map(|p| match p {
                ast::Properties::Map(entries) => entries.as_slice(),
                ast::Properties::Parameter(_) => &[],
            })
            .map(|(k, _)| k.text.as_str())
            .collect();
        self.merge_on_create(
            MERGE_REL,
            c,
            rel.var,
            (&source.properties, table),
            &mut rel.properties,
            (&mut rel.open, opens_properties(m, rel.source)),
            &mut seen,
        )?;
        let on_match = self.merge_on_match(MERGE_REL, c, rel.var)?;
        self.merged.insert(rel.var);
        let call = c.call.as_ref().map(|_| {
            Box::new(ByCall {
                pattern_open,
                only: None,
                create_map: None,
            })
        });
        Ok(Clause::MergeRelationship {
            rel,
            pattern,
            on_match,
            call,
            span: c.span,
        })
    }

    /// `CALL apoc.merge.relationship`: the `MERGE` of its type where that is written out, else
    /// one for each type that may go between the two nodes, each for the rows that name it. All
    /// but the last are added to `out`.
    fn merge_call(&mut self, c: &ast::Merge, out: &mut Vec<Clause>) -> Result<Clause, Error> {
        let Some(call) = c.call.as_deref() else {
            return self.merge_clause(c);
        };
        let (rp, end) = &c.pattern.steps[0];
        let Some(yielded) = &rp.variable else {
            return self.merge_clause(c);
        };
        if self.scope.contains_key(&yielded.text) {
            return Err(self.semantic(
                "SyntaxError",
                format!("variable `{}` already declared", yielded.text),
                yielded.span,
            ));
        }
        let m: &Mapping = self.m;
        let mut tables = [0; 2];
        for (slot, np) in tables.iter_mut().zip([&c.pattern.start, end]) {
            let var = np
                .variable
                .as_ref()
                .and_then(|n| self.scope.get(&n.text).copied());
            *slot = match var.map(|v| &self.vars[v].kind) {
                Some(VarKind::Node { labels }) if labels.len() == 1 => labels[0],
                _ => {
                    return Err(self.refuse(
                        MERGE_REL,
                        np.span,
                        "apoc.merge.relationship takes two nodes of one table each that are bound before: MATCH them with the labels of their tables, or MERGE them first",
                    ));
                }
            };
        }
        let [from, to] = tables.map(|n| &m.nodes[n]);
        let writes_properties =
            call.create_map.is_some() || !c.on_create.is_empty() || !c.on_match.is_empty();
        // the types, each with whether the open graph takes what no table declares
        let mut kinds: Vec<Option<String>> = Vec::new();
        let mut blocked: Vec<(String, String)> = Vec::new();
        let mut declared: BTreeSet<&str> = BTreeSet::new();
        if call.type_value.is_some() {
            let between: Vec<(usize, &crate::mapping::RelationshipSource)> = m
                .relationships
                .iter()
                .enumerate()
                .filter(|(_, r)| {
                    r.from.table.eq_ignore_ascii_case(&from.table)
                        && r.to.table.eq_ignore_ascii_case(&to.table)
                })
                .collect();
            declared = m
                .relationships
                .iter()
                .enumerate()
                .filter(|(i, r)| m.open_kind(*i).is_none() && !r.rel_type.is_empty())
                .map(|(_, r)| r.rel_type.as_str())
                .collect();
            for &name in &declared {
                let here: Vec<&(usize, &crate::mapping::RelationshipSource)> =
                    between.iter().filter(|(_, r)| r.rel_type == name).collect();
                let why = match here.as_slice() {
                    [] => continue,
                    _ if m.open.as_ref().is_some_and(|o| o.held.contains(name)) => {
                        "the open graph still holds relationships of this type: move them into the declared table, or delete them"
                    }
                    [(_, r)]
                        if writes_properties
                            && matches!(r.origin, RelationshipOrigin::ForeignKey { .. }) =>
                    {
                        "a foreign key relationship holds no property: use an edge table, or pass empty maps"
                    }
                    [_] => {
                        kinds.push(Some(name.to_owned()));
                        continue;
                    }
                    _ => {
                        "more than one table or foreign key holds this type between the two nodes: write the one you mean in SQL"
                    }
                };
                blocked.push((name.to_owned(), why.to_owned()));
            }
            if m.open.as_ref().is_some_and(|o| o.writable)
                && between
                    .iter()
                    .any(|(i, r)| r.rel_type.is_empty() && m.open_kind(*i).is_some())
            {
                kinds.push(None);
            }
        }
        let labels = |n: &crate::mapping::NodeSource| n.labels.join(":");
        if call.type_value.is_some() && kinds.is_empty() {
            let why = blocked
                .first()
                .map_or_else(String::new, |(t, why)| format!(" ({t}: {why})"));
            return Err(self.refuse_with(
                MERGE_REL,
                c.span,
                format!(
                    "no relationship table from {} to {} can take what this call writes{why}: create one with CREATE REL TABLE \"<type>\"(FROM {} TO {}), or {}",
                    labels(from),
                    labels(to),
                    labels(from),
                    labels(to),
                    crate::open_graph::SWITCH_ON
                ),
            ));
        }
        let value = match &call.type_value {
            Some(written) => Some(self.created_value(MERGE_REL, written, &[])?),
            None => {
                kinds.push(rp.types.first().map(|t| t.text.clone()));
                None
            }
        };
        if value.is_some() {
            let mut failed = None;
            kinds.retain(|kind| {
                let Some(name) = kind else {
                    return true;
                };
                let notices = self.notices.len();
                let trial = self.merge_relationship(&of_type(c, " try", name));
                self.scope.remove(" try");
                self.notices.truncate(notices);
                match trial {
                    Ok(_) => true,
                    Err(e) => {
                        blocked.push((name.clone(), e.to_string()));
                        failed.get_or_insert(e);
                        false
                    }
                }
            });
            if let Some(e) = failed.filter(|_| kinds.is_empty()) {
                return Err(e);
            }
        }
        let guard = Guard {
            written: kinds.iter().flatten().cloned().collect(),
            open: kinds.contains(&None),
            blocked,
            ends: (labels(from), labels(to)),
        };
        let single = kinds.len() == 1;
        let mut clauses = Vec::new();
        let mut sources = Vec::new();
        for (k, kind) in kinds.iter().enumerate() {
            // one relationship that later clauses may read, else a name nothing can write
            let name = ast::Name {
                text: if single {
                    yielded.text.clone()
                } else {
                    format!(" rel{k}")
                },
                span: yielded.span,
            };
            let arm = of_type(c, &name.text, kind.as_deref().unwrap_or_default());
            let mut clause = self.merge_relationship(&arm)?;
            let create_map = match &call.create_map {
                None => None,
                Some(map) => {
                    let item = ast::SetItem::Map {
                        variable: name.clone(),
                        value: map.clone(),
                        replace: false,
                        span: map.span,
                    };
                    self.set_items(std::slice::from_ref(&item))?.pop()
                }
            };
            if let Clause::MergeRelationship {
                rel,
                call: Some(by),
                ..
            } = &mut clause
            {
                if create_map.is_some()
                    && matches!(
                        m.relationships[rel.source].origin,
                        RelationshipOrigin::ForeignKey { .. }
                    )
                {
                    return Err(self.refuse(
                        MERGE_REL,
                        c.span,
                        "a foreign key relationship holds no property: use an edge table, or pass {} as onCreateProps",
                    ));
                }
                by.create_map = create_map;
                by.only = value.as_ref().map(|value| Only {
                    value: value.clone(),
                    kind: kind.clone(),
                    declared: declared.iter().map(|d| (*d).to_owned()).collect(),
                    guard: (k == 0).then(|| guard.clone()),
                });
                sources.push(rel.source);
            }
            if !single {
                self.scope.remove(&name.text);
            }
            clauses.push(clause);
        }
        if !single {
            let var = self.push(
                &yielded.text,
                VarKind::Relationship {
                    sources,
                    start: None,
                    end: None,
                },
                false,
            );
            self.scope.insert(yielded.text.clone(), var);
            self.merged.insert(var);
            self.several.push((var, yielded.span));
        }
        let last = clauses.pop().expect("a call writes one type at least");
        out.extend(clauses);
        Ok(last)
    }

    /// The items of `ON CREATE SET` of `c`: each a property of the new node or relationship
    /// `var`, which goes after the `properties` of the pattern, with a value that reads the
    /// property of `var` as it is by then. `table` and its `mapped` properties are those of the
    /// new row; `seen` holds the names that are written already.
    #[allow(clippy::too_many_arguments)] // the parts of one write
    fn merge_on_create<'x>(
        &mut self,
        feature: &'static str,
        c: &'x ast::Merge,
        var: VarId,
        (mapped, table): (&[Property], &str),
        properties: &mut Vec<(usize, Expr)>,
        (open, dynamic): (&mut Vec<(String, Expr)>, bool),
        seen: &mut BTreeSet<&'x str>,
    ) -> Result<(), Error> {
        // what the new row holds, property by property, as `ON CREATE SET` reads it
        let mut holds: BTreeMap<String, Expr> = properties
            .iter()
            .map(|(i, value)| (mapped[*i].name.clone(), value.clone()))
            .chain(open.iter().cloned())
            .collect();
        for item in &c.on_create {
            let ast::SetItem::Property {
                variable,
                key,
                value: Some(written),
                span,
            } = item
            else {
                return Err(self.refuse(
                    feature,
                    c.span,
                    "write ON CREATE SET property by property, as in ON CREATE SET n.name = $name, or SET the map after the MERGE",
                ));
            };
            if self.lookup(&variable.text, variable.span)? != var {
                return Err(self.refuse(
                    feature,
                    *span,
                    "ON CREATE SET changes what its MERGE writes: write another change as a SET after the MERGE",
                ));
            }
            let mut value = self.expr(written, false)?;
            if reads_graph(&value) {
                return Err(self.refuse(
                    feature,
                    *span,
                    "match the pattern before the MERGE and write the value that WITH gives it",
                ));
            }
            if !substitute(&mut value, var, &holds) {
                return Err(self.refuse(
                    feature,
                    *span,
                    "ON CREATE SET reads single properties of what it creates, as in n.name: write the value without the variable itself",
                ));
            }
            if self
                .created
                .iter()
                .chain(&self.merged)
                .any(|&v| mentions(&value, v))
            {
                return Err(self.refuse(feature, *span, MERGE_READS_FIX));
            }
            let Some(i) = mapped.iter().position(|p| p.name == key.text) else {
                // a property that the table keeps in its JSON column goes there, as in the pattern
                if dynamic && !seen.insert(key.text.as_str()) {
                    return Err(self.refuse(
                        feature,
                        key.span,
                        "ON CREATE SET writes a property that the pattern or an earlier item gives: write each property once",
                    ));
                }
                if dynamic && value != Expr::Null {
                    holds.insert(key.text.clone(), value.clone());
                    open.push((key.text.clone(), value));
                    continue;
                }
                if value != Expr::Null {
                    return Err(self.refuse_with(
                        feature,
                        key.span,
                        no_column(self.m, table, &key.text),
                    ));
                }
                self.notices.push(Notice::UnknownProperty {
                    variable: variable.text.clone(),
                    property: key.text.clone(),
                });
                continue;
            };
            if !seen.insert(key.text.as_str()) {
                return Err(self.refuse(
                    feature,
                    key.span,
                    "ON CREATE SET writes a property that the pattern or an earlier item gives: write each property once",
                ));
            }
            holds.insert(key.text.clone(), value.clone());
            properties.push((i, value));
        }
        Ok(())
    }

    /// The items of `ON MATCH SET` of `c`, each on `var`.
    fn merge_on_match(
        &mut self,
        feature: &'static str,
        c: &ast::Merge,
        var: VarId,
    ) -> Result<Vec<SetOp>, Error> {
        for item in &c.on_match {
            let (ast::SetItem::Property { variable, span, .. }
            | ast::SetItem::Map { variable, span, .. }) = item;
            if self.lookup(&variable.text, variable.span)? != var {
                return Err(self.refuse(
                    feature,
                    *span,
                    "ON MATCH SET changes what its MERGE matches: write another change as a SET after the MERGE",
                ));
            }
        }
        self.set_items(&c.on_match)
    }

    /// A value that a `CREATE` or a `MERGE` writes into a new row: not one that reads what the
    /// statement itself creates or merges (`new` holds what the clause created before), nor a
    /// pattern of the graph.
    fn created_value(
        &mut self,
        feature: &'static str,
        written: &ast::Expr,
        new: &[VarId],
    ) -> Result<Expr, Error> {
        let value = self.expr(written, false)?;
        if self.created.iter().chain(new).any(|&v| mentions(&value, v)) {
            return Err(self.refuse(
                feature,
                written.span,
                "a CREATE cannot read what the same statement creates yet: bind the value with WITH before the CREATE, or send separate statements in one transaction block",
            ));
        }
        if self.merged.iter().any(|&v| mentions(&value, v)) {
            return Err(self.refuse(feature, written.span, MERGE_READS_FIX));
        }
        if reads_graph(&value) {
            return Err(self.refuse(
                feature,
                written.span,
                "match the pattern before the CREATE and write the value that WITH gives it",
            ));
        }
        Ok(value)
    }

    /// One `CREATE`. Each new node takes the node table with exactly the labels written, and
    /// each relationship the one relationship source of its type between the tables of its
    /// ends. Their properties are columns of those tables. A value is read from what the
    /// reading part bound: what the statement creates cannot be read yet.
    fn create_clause(&mut self, c: &ast::Create) -> Result<Clause, Error> {
        let mut nodes: Vec<NewNode> = Vec::new();
        let mut relationships: Vec<NewRel> = Vec::new();
        for pattern in &c.patterns {
            let alone = pattern.steps.is_empty();
            let mut left = self.create_node(&pattern.start, alone, &mut nodes, &relationships)?;
            for (rp, np) in &pattern.steps {
                let right = self.create_node(np, false, &mut nodes, &relationships)?;
                let rel = self.create_rel(rp, left, right, &nodes, &relationships, false)?;
                relationships.push(rel);
                left = right;
            }
        }
        self.created.extend(nodes.iter().map(|n| n.var));
        self.created.extend(relationships.iter().map(|r| r.var));
        Ok(Clause::Create {
            nodes,
            relationships,
        })
    }

    /// A node of a `CREATE` pattern: the variable that is bound already, as an end of a
    /// relationship, or a new node, which is added to `nodes`.
    fn create_node(
        &mut self,
        np: &ast::NodePattern,
        alone: bool,
        nodes: &mut Vec<NewNode>,
        relationships: &[NewRel],
    ) -> Result<VarId, Error> {
        if let Some(n) = &np.variable
            && let Some(&var) = self.scope.get(&n.text)
        {
            if alone || !np.labels.is_empty() || np.properties.is_some() {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("variable `{}` already declared", n.text),
                    n.span,
                ));
            }
            return match self.vars[var].kind {
                VarKind::Node { .. } => Ok(var),
                VarKind::Relationship { .. } => Err(self.semantic(
                    "SyntaxError",
                    format!("variable `{}` is not a node", n.text),
                    n.span,
                )),
                VarKind::Value(_) => Err(self.refuse(
                    CREATE_REL,
                    n.span,
                    "bind both ends of the relationship with MATCH, and carry the nodes on with WITH",
                )),
            };
        }
        let (source, kind) = self.written_source(np, CREATE_NODE)?;
        let entries = match &np.properties {
            None => &[][..],
            Some(ast::Properties::Map(entries)) => entries.as_slice(),
            Some(ast::Properties::Parameter(p)) => {
                return Err(self.refuse(
                    CREATE_NODE,
                    p.span,
                    "write the properties in the pattern, as in {key: $value}",
                ));
            }
        };
        let m: &Mapping = self.m;
        let node = &m.nodes[source];
        let mut open = Vec::new();
        let opens = m.dynamic_of(source).is_some_and(|d| d.properties.is_some());
        let properties = self.created_properties(
            CREATE_NODE,
            entries,
            &node.properties,
            &node.table,
            np.variable.as_ref(),
            (nodes, relationships),
            false,
            opens.then_some(&mut open),
        )?;
        let name = np.variable.as_ref().map_or("", |n| n.text.as_str());
        let var = self.push(
            name,
            VarKind::Node {
                labels: vec![source],
            },
            np.variable.is_none(),
        );
        if np.variable.is_some() {
            self.scope.insert(name.to_string(), var);
        }
        nodes.push(NewNode {
            var,
            source,
            properties,
            pattern_open: open.len(),
            open,
            kind,
            span: np.span,
        });
        Ok(var)
    }

    /// A relationship of a `CREATE` pattern, or with `merging` of a `MERGE`, between the nodes
    /// `left` and `right`.
    fn create_rel(
        &mut self,
        rp: &ast::RelationshipPattern,
        left: VarId,
        right: VarId,
        nodes: &[NewNode],
        relationships: &[NewRel],
        merging: bool,
    ) -> Result<NewRel, Error> {
        let (feature, verb) = if merging {
            (MERGE_REL, "MERGE")
        } else {
            (CREATE_REL, "CREATE")
        };
        let wrong = |message: &str| self.semantic("SyntaxError", message.to_owned(), rp.span);
        if rp.length.is_some() {
            return Err(wrong(&format!(
                "Variable length relationships cannot be used in {verb}"
            )));
        }
        let [rel_type] = rp.types.as_slice() else {
            return Err(wrong(&format!(
                "Exactly one relationship type must be specified for {verb}"
            )));
        };
        let (from, to) = match rp.direction {
            ast::Direction::Out => (left, right),
            ast::Direction::In => (right, left),
            ast::Direction::Either => {
                return Err(wrong(&format!(
                    "Only directed relationships are supported in {verb}"
                )));
            }
        };
        if let Some(n) = &rp.variable
            && self.scope.contains_key(&n.text)
        {
            return Err(self.semantic(
                "SyntaxError",
                format!("variable `{}` already declared", n.text),
                n.span,
            ));
        }
        let m: &Mapping = self.m;
        let table_of = |v: VarId| match &self.vars[v].kind {
            VarKind::Node { labels } => match labels.as_slice() {
                [one] => Some(*one),
                _ => None,
            },
            _ => None,
        };
        let (Some(a), Some(b)) = (table_of(from), table_of(to)) else {
            return Err(self.refuse(
                feature,
                rp.span,
                "a relationship is created between nodes of one table each: match each end with the labels of its table",
            ));
        };
        let (start, end) = (&m.nodes[a].table, &m.nodes[b].table);
        let between = |a: &str, b: &str| -> Vec<usize> {
            m.relationships
                .iter()
                .enumerate()
                .filter(|(_, r)| {
                    r.from.table.eq_ignore_ascii_case(a) && r.to.table.eq_ignore_ascii_case(b)
                })
                .map(|(i, _)| i)
                .collect()
        };
        let fitting: Vec<usize> = between(start, end)
            .into_iter()
            .filter(|&i| m.relationships[i].rel_type == rel_type.text)
            .collect();
        let source = match fitting.as_slice() {
            [one] => *one,
            found => {
                let pattern = |i: usize| {
                    labels_of(m, i)
                        .iter()
                        .fold("(".to_string(), |s, l| s + ":" + l)
                        + ")"
                };
                let types = |sources: Vec<usize>| {
                    let all: BTreeSet<&str> = sources
                        .iter()
                        .map(|&i| m.relationships[i].rel_type.as_str())
                        .collect();
                    if all.is_empty() {
                        "none".to_owned()
                    } else {
                        all.into_iter().collect::<Vec<_>>().join(", ")
                    }
                };
                let mixed = m.open.is_some()
                    && (m.is_open_table(start) != m.is_open_table(end)
                        || (!m.is_open_table(start) && !m.is_open_table(end)));
                let why = if found.is_empty() && mixed {
                    format!(
                        "the mapping has no relationship of the type {} from {} to {}, and the open graph joins a row of a declared table only when its key is one column: create the type with CREATE REL TABLE {}(FROM {} TO {}), or create the node of the open graph as a declared table first",
                        rel_type.text,
                        pattern(a),
                        pattern(b),
                        rel_type.text,
                        m.nodes[a].labels.first().map_or("<label>", String::as_str),
                        m.nodes[b].labels.first().map_or("<label>", String::as_str),
                    )
                } else if found.is_empty() {
                    format!(
                        "the mapping has no relationship of the type {} from {} to {}; the types from the first to the second are: {}; from the second to the first: {}; to create it, run CREATE REL TABLE {}(FROM {} TO {}) (add its properties after the two ends, for example `, since INT64`){}",
                        rel_type.text,
                        pattern(a),
                        pattern(b),
                        types(between(start, end)),
                        types(between(end, start)),
                        rel_type.text,
                        m.nodes[a].labels.first().map_or("<label>", String::as_str),
                        m.nodes[b].labels.first().map_or("<label>", String::as_str),
                        if m.open.is_none() {
                            format!(
                                "; or keep types that nobody declared: {}",
                                crate::open_graph::SWITCH_ON
                            )
                        } else {
                            String::new()
                        },
                    )
                } else {
                    format!(
                        "more than one table or foreign key holds the type {} from {} to {}: write the one you mean in SQL",
                        rel_type.text,
                        pattern(a),
                        pattern(b)
                    )
                };
                return Err(syntax::refuse_with(self.text, feature, rp.span, why).into());
            }
        };
        let entries = match &rp.properties {
            None => &[][..],
            Some(ast::Properties::Map(entries)) => entries.as_slice(),
            Some(ast::Properties::Parameter(p)) => {
                return Err(self.refuse(
                    feature,
                    p.span,
                    "write the properties in the pattern, as in {key: $value}",
                ));
            }
        };
        let r = &m.relationships[source];
        let (RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table }) =
            &r.origin;
        let mut open: Vec<(String, Expr)> = Vec::new();
        let dynamic = opens_properties(m, source);
        let properties = self.created_properties(
            feature,
            entries,
            &r.properties,
            table,
            rp.variable.as_ref(),
            (nodes, relationships),
            merging,
            dynamic.then_some(&mut open),
        )?;
        if matches!(r.origin, RelationshipOrigin::ForeignKey { .. }) && !properties.is_empty() {
            return Err(self.refuse(
                feature,
                rp.span,
                "a foreign key relationship holds no property: use an edge table, or leave the properties out",
            ));
        }
        let name = rp.variable.as_ref().map_or("", |n| n.text.as_str());
        let var = self.push(
            name,
            VarKind::Relationship {
                sources: vec![source],
                start: None,
                end: None,
            },
            rp.variable.is_none(),
        );
        if rp.variable.is_some() {
            self.scope.insert(name.to_string(), var);
        }
        Ok(NewRel {
            var,
            source,
            from,
            to,
            properties,
            open,
            span: rp.span,
        })
    }

    /// The properties that a `CREATE` writes in `table`, which has the mapped properties
    /// `mapped`: each with its index there. `clause` holds what the clause created before.
    #[allow(clippy::too_many_arguments)] // the parts of one write
    fn created_properties(
        &mut self,
        feature: &'static str,
        entries: &[(ast::Name, ast::Expr)],
        mapped: &[Property],
        table: &str,
        variable: Option<&ast::Name>,
        clause: (&[NewNode], &[NewRel]),
        merging: bool,
        mut open: Option<&mut Vec<(String, Expr)>>,
    ) -> Result<Vec<(usize, Expr)>, Error> {
        let mut properties = Vec::new();
        let mut seen = BTreeSet::new();
        for (key, written) in entries {
            if !seen.insert(key.text.as_str()) {
                return Err(self.refuse(feature, key.span, "write each property once"));
            }
            let new: Vec<VarId> = clause
                .0
                .iter()
                .map(|n| n.var)
                .chain(clause.1.iter().map(|r| r.var))
                .collect();
            let value = self.created_value(feature, written, &new)?;
            match mapped.iter().position(|p| p.name == key.text) {
                // a `MERGE` keeps a null of its pattern, which raises where it runs
                _ if value == Expr::Null && !merging => {
                    if !mapped.iter().any(|p| p.name == key.text) {
                        self.notices.push(Notice::UnknownProperty {
                            variable: variable.map_or_else(String::new, |v| v.text.clone()),
                            property: key.text.clone(),
                        });
                    }
                }
                Some(i) => properties.push((i, value)),
                None => match open.as_deref_mut() {
                    Some(open) => open.push((key.text.clone(), value)),
                    None => {
                        return Err(self.refuse_with(
                            feature,
                            key.span,
                            no_column(self.m, table, &key.text),
                        ));
                    }
                },
            }
        }
        Ok(properties)
    }

    /// One `DELETE`. Its targets are node and relationship variables of the reading part, or
    /// the literal null, which removes nothing.
    fn delete_clause(&mut self, c: &ast::Delete) -> Result<Clause, Error> {
        let feature = if c.detach { DETACH_DELETE } else { DELETE };
        let mut targets = Vec::new();
        for written in &c.targets {
            match self.expr(written, false)? {
                Expr::Null => {}
                Expr::Var(var) if !matches!(self.vars[var].kind, VarKind::Value(_)) => {
                    if self.created.contains(&var) {
                        return Err(self.refuse(
                            feature,
                            written.span,
                            "DELETE does not remove what the same statement creates yet: send separate statements in one transaction block",
                        ));
                    }
                    targets.push(DeleteTarget {
                        var,
                        span: written.span,
                    });
                }
                _ => return Err(self.refuse(feature, written.span, DELETE_FIX)),
            }
        }
        Ok(Clause::Delete {
            detach: c.detach,
            targets,
            span: c.span,
        })
    }

    fn set_clause(&mut self, c: &ast::Set) -> Result<Clause, Error> {
        Ok(Clause::Set(self.set_items(&c.items)?))
    }

    /// The items of a `SET`, a `REMOVE`, or an `ON MATCH SET`.
    fn set_items(&mut self, items: &[ast::SetItem]) -> Result<Vec<SetOp>, Error> {
        let mut ops = Vec::new();
        for item in items {
            let (variable, written, span, feature) = match item {
                ast::SetItem::Property {
                    variable,
                    value,
                    span,
                    ..
                } => (
                    variable,
                    value.as_ref(),
                    *span,
                    if value.is_some() {
                        SET_PROPERTY
                    } else {
                        REMOVE_PROPERTY
                    },
                ),
                ast::SetItem::Map {
                    variable,
                    value,
                    span,
                    replace,
                } => (
                    variable,
                    Some(value),
                    *span,
                    if *replace { SET_REPLACE } else { SET_PROPERTY },
                ),
            };
            let target = self.lookup(&variable.text, variable.span)?;
            if matches!(self.vars[target].kind, VarKind::Value(_)) {
                return Err(self.refuse(
                    feature,
                    variable.span,
                    "SET and REMOVE change a node or a relationship that a MATCH binds",
                ));
            }
            let value = match written {
                Some(written) => self.expr(written, false)?,
                None => Expr::Null,
            };
            if self.created.contains(&target) || self.created.iter().any(|&v| mentions(&value, v)) {
                return Err(self.refuse(
                    feature,
                    span,
                    "SET does not change or read a node that the same statement creates yet: write the value in the CREATE, or send separate statements in one transaction block",
                ));
            }
            if reads_graph(&value) {
                return Err(self.refuse(
                    feature,
                    span,
                    "match the pattern before the SET and write the value that WITH gives it",
                ));
            }
            let change = match item {
                ast::SetItem::Property { key, .. } => {
                    // a property that no table of the variable has is null already
                    if value == Expr::Null
                        && !properties(self.m, &self.vars, target)
                            .iter()
                            .any(|(n, _)| *n == key.text)
                    {
                        self.notices.push(Notice::UnknownProperty {
                            variable: variable.text.clone(),
                            property: key.text.clone(),
                        });
                    }
                    Change::Property {
                        name: key.text.clone(),
                        value,
                    }
                }
                ast::SetItem::Map { replace, .. } => Change::Map {
                    replace: *replace,
                    value,
                },
            };
            ops.push(SetOp {
                target,
                change,
                span,
            });
        }
        Ok(ops)
    }

    /// The one node source whose labels are exactly the labels written, for the write
    /// `feature`.
    fn written_source(
        &self,
        np: &ast::NodePattern,
        feature: &'static str,
    ) -> Result<(usize, Option<String>), Error> {
        let written: BTreeSet<&str> = np.labels.iter().map(|l| l.text.as_str()).collect();
        let m: &Mapping = self.m;
        let set = |i: usize| labels_of(m, i);
        let pattern =
            |labels: &BTreeSet<&str>| labels.iter().fold("(".to_string(), |s, l| s + ":" + l) + ")";
        let listed = |sources: &[usize]| {
            let all: BTreeSet<String> = sources.iter().map(|&i| pattern(&set(i))).collect();
            let more = all.len().saturating_sub(8);
            let mut s = all.into_iter().take(8).collect::<Vec<_>>().join(", ");
            if more > 0 {
                s.push_str(&format!(", and {more} more"));
            }
            s
        };
        let every: Vec<usize> = (0..self.m.nodes.len()).collect();
        let exact: Vec<usize> = every
            .iter()
            .copied()
            .filter(|&i| set(i) == written)
            .collect();
        let fix = match exact.as_slice() {
            [one] if !written.is_empty() => return Ok((*one, None)),
            [_, _, ..] => format!(
                "the tables {} all have the labels {}: insert into the one you mean in SQL",
                exact
                    .iter()
                    .map(|&i| self.m.nodes[i].table.as_str())
                    .collect::<Vec<_>>()
                    .join(" and "),
                pattern(&written)
            ),
            _ if written.is_empty() => format!(
                "the label is the table: write the labels of one node table, as in {}",
                listed(&every)
            ),
            _ => {
                let wider: Vec<usize> = every
                    .iter()
                    .copied()
                    .filter(|&i| written.is_subset(&set(i)))
                    .collect();
                let open: Vec<usize> = every
                    .iter()
                    .copied()
                    .filter(|&i| self.m.dynamic_of(i).is_some_and(|d| d.label.is_some()))
                    .collect();
                // the open graph takes a name only when no table of the user's would
                let open = if open
                    .iter()
                    .any(|&i| !self.m.is_open_table(&self.m.nodes[i].table))
                {
                    open.into_iter()
                        .filter(|&i| !self.m.is_open_table(&self.m.nodes[i].table))
                        .collect()
                } else {
                    open
                };
                if wider.is_empty() && !open.is_empty() {
                    // a label the mapping does not list goes into the label column of the
                    // table that has one: the listed labels written are the table's, and one
                    // more is the row's kind
                    let kinds: Vec<(usize, Vec<&str>)> = open
                        .iter()
                        .map(|&i| {
                            let have = set(i);
                            (i, written.difference(&have).copied().collect())
                        })
                        .collect();
                    match kinds.as_slice() {
                        [(i, extra)] if extra.len() == 1 => {
                            return Ok((*i, Some(extra[0].to_owned())));
                        }
                        [(i, extra)] => {
                            let t = &self.m.nodes[*i].table;
                            format!(
                                "the table {t} keeps one label in a column, and the pattern writes {} labels the mapping does not list ({}): write one of them, with the labels of the mapping ({})",
                                extra.len(),
                                extra.join(", "),
                                listed(&[*i])
                            )
                        }
                        _ => format!(
                            "more than one table takes its label from a column ({}), so the table for the label cannot be told: insert the row in SQL",
                            kinds
                                .iter()
                                .map(|(i, _)| self.m.nodes[*i].table.as_str())
                                .collect::<Vec<_>>()
                                .join(" and ")
                        ),
                    }
                } else if wider.is_empty() {
                    let name = written.iter().copied().collect::<Vec<_>>().join("_");
                    format!(
                        "no node table has the labels {}: create it, as in CREATE TABLE {}(id INTEGER PRIMARY KEY) with a column for each property, or write the labels of one of {}; or keep names that nobody declared: {}",
                        pattern(&written),
                        quote(&name),
                        listed(&every),
                        crate::open_graph::SWITCH_ON
                    )
                } else {
                    format!("write every label of the node's table: {}", listed(&wider))
                }
            }
        };
        Err(self.refuse_with(feature, np.span, fix))
    }

    fn push(&mut self, name: &str, kind: VarKind, hidden: bool) -> VarId {
        self.vars.push(Var {
            name: name.to_string(),
            kind,
            hidden,
            vector: None,
            open_key: false,
            stored: false,
            path: false,
        });
        self.vars.len() - 1
    }

    fn lookup(&self, name: &str, span: Span) -> Result<VarId, Error> {
        self.scope.get(name).copied().ok_or_else(|| {
            self.semantic(
                "SyntaxError",
                format!("variable `{name}` not defined"),
                span,
            )
        })
    }

    /// The node sources that carry every one of `labels`, with a notice for a label that no
    /// table carries.
    fn label_sources(&mut self, labels: &[ast::Name]) -> BTreeSet<usize> {
        let mut out: Option<BTreeSet<usize>> = None;
        for l in labels {
            let set: BTreeSet<usize> = self.m.sources_reading(&l.text).collect();
            if set.is_empty() {
                let hint = self
                    .m
                    .nodes
                    .iter()
                    .flat_map(|n| n.labels.iter())
                    .find(|known| known.eq_ignore_ascii_case(&l.text))
                    .cloned();
                self.notices.push(
                    if self.m.relationships.iter().any(|r| r.rel_type == l.text) {
                        Notice::TypeAsLabel(l.text.clone())
                    } else {
                        Notice::UnknownLabel(l.text.clone(), hint)
                    },
                );
            }
            if !set.is_empty()
                && set
                    .iter()
                    .all(|&i| self.m.is_open_table(&self.m.nodes[i].table))
            {
                self.open_labels.insert(l.text.clone());
            }
            out = Some(match out {
                None => set,
                Some(have) => have.intersection(&set).copied().collect(),
            });
        }
        out.unwrap_or_default()
    }

    /// Whether a search index ranks the rows of an edge table: relationships, not nodes.
    fn ranks_relationships(&self, index: &SearchIndex) -> bool {
        self.m.node_of(&index.table).is_none() && self.m.edge_of(&index.table).is_some()
    }

    /// What a search index yields: the node variable of its table, or the relationship
    /// variable of its edge table.
    ///
    /// An index that does not fit its table is refused with the statements that make it again
    /// (#817), and so is one whose table the mapping does not have: no source is ever a made-up
    /// position.
    fn ranked(&self, index: usize, span: Span) -> Result<VarKind, Error> {
        let search = &self.m.search[index];
        if let Some(fix) = self.m.broken_index(&search.name) {
            return Err(self.refuse_with("read.call.search", span, fix.to_owned()));
        }
        let table = &search.table;
        match (self.m.node_of(table), self.m.edge_of(table)) {
            (None, Some(source)) => Ok(VarKind::Relationship {
                sources: vec![source],
                start: None,
                end: None,
            }),
            (Some(label), _) => Ok(VarKind::Node {
                labels: vec![label],
            }),
            (None, None) => Err(self.refuse_with(
                "read.call.search",
                span,
                format!(
                    "the index {} ranks the table {table}, which the mapping does not have (it was \
                     renamed or dropped outside HumemDB): run DROP INDEX {}, and create it again \
                     on the table",
                    search.name, search.name
                ),
            )),
        }
    }

    fn node_index(&self, table: &str) -> Option<usize> {
        self.m.node_of(table)
    }

    /// The node source at each end of a relationship choice; `None` for an end that is no node
    /// table of the mapping, which no label matches.
    fn end_labels(&self, c: &RelChoice) -> (Option<usize>, Option<usize>) {
        let s = &self.m.relationships[c.source];
        let (l, r) = if c.forward {
            (&s.from.table, &s.to.table)
        } else {
            (&s.to.table, &s.from.table)
        };
        (self.node_index(l), self.node_index(r))
    }

    /// A search procedure over an index of the mapping: the node it yields is a row of the
    /// index's node table, and the score a float.
    fn call_clause(&mut self, c: &ast::Call) -> Result<Clause, Error> {
        let p = c.procedure.text.as_str();
        if p == "apoc.algo.dijkstra" {
            return self.dijkstra_clause(c);
        }
        if p == "apoc.meta.data" {
            return self.meta_data_clause(c);
        }
        let fulltext = p == "db.index.fulltext.queryNodes";
        let rel = p == "db.index.vector.queryRelationships";
        if !fulltext && !rel && p != "db.index.vector.queryNodes" {
            return Err(self.refuse(
                "read.call.search",
                c.procedure.span,
                RELATIONSHIP_SEARCH_FIX,
            ));
        }
        let (least, most) = if fulltext { (2, 3) } else { (3, 3) };
        if c.arguments.len() < least || c.arguments.len() > most {
            return Err(self.semantic(
                "SyntaxError",
                format!(
                    "Procedure call does not provide the required number of arguments: {p} takes {least} to {most}, given {}",
                    c.arguments.len()
                ),
                c.span,
            ));
        }
        if let Some(a) = c.arguments.iter().find(|a| reads_variable(a)) {
            return Err(self.refuse("read.call.search", a.span, CORRELATED_FIX));
        }
        let ast::ExprKind::String(name) = &c.arguments[0].kind else {
            return Err(self.refuse("read.call.search", c.arguments[0].span, INDEX_NAME_FIX));
        };
        let kind_ok = |k: SearchKind| matches!(k, SearchKind::FullText) == fulltext;
        let Some(index) = self.m.search_index(name).filter(|&i| {
            kind_ok(self.m.search[i].kind) && self.ranks_relationships(&self.m.search[i]) == rel
        }) else {
            // Neo4j's two procedures raise different errors for a missing index
            let (code, message) = if fulltext {
                (
                    "ProcedureCallFailed",
                    format!("There is no such fulltext schema index: {name}"),
                )
            } else {
                ("IndexNotFound", format!("No such index '{name}'"))
            };
            return Err(self.semantic(
                code,
                Message::with_fix(format!("{message}. "), "Declare it in the mapping's search list, with the FTS5 table or the vector index that holds it"),
                c.arguments[0].span,
            ));
        };
        let (query, limit) = if fulltext {
            let limit = match c.arguments.get(2).map(|o| &o.kind) {
                None => None,
                Some(ast::ExprKind::Map(es)) => {
                    let mut limit = None;
                    for (k, v) in es {
                        if k.text != "limit" {
                            return Err(self.refuse(
                                "read.call.search",
                                k.span,
                                SEARCH_OPTIONS_FIX,
                            ));
                        }
                        limit = Some(self.expr(v, false)?);
                    }
                    limit
                }
                Some(_) => {
                    return Err(self.refuse(
                        "read.call.search",
                        c.arguments[2].span,
                        SEARCH_OPTIONS_FIX,
                    ));
                }
            };
            (self.expr(&c.arguments[1], false)?, limit)
        } else {
            let k = self.expr(&c.arguments[1], false)?;
            (self.expr(&c.arguments[2], false)?, Some(k))
        };
        if c.yields.is_empty() {
            return Err(self.semantic(
                "SyntaxError",
                "Procedure call inside a query does not support naming results implicitly (name explicitly using `YIELD` instead)",
                c.span,
            ));
        }
        let ranked = self.ranked(index, c.arguments[0].span)?;
        let mut node = None;
        let mut score = None;
        for (field, v) in &c.yields {
            let kind = match field.text.as_str() {
                "node" if node.is_none() && !rel => ranked.clone(),
                "relationship" if node.is_none() && rel => ranked.clone(),
                "score" if score.is_none() => VarKind::Value(Type::Float),
                other => {
                    return Err(self.semantic(
                        "SyntaxError",
                        format!("Unknown procedure output: `{other}`"),
                        field.span,
                    ));
                }
            };
            if self.scope.contains_key(&v.text) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Variable `{}` already declared", v.text),
                    v.span,
                ));
            }
            let id = self.push(&v.text, kind, false);
            self.scope.insert(v.text.clone(), id);
            if field.text != "score" {
                node = Some(id);
            } else {
                score = Some(id);
            }
        }
        let node = match node {
            Some(n) => n,
            None => self.push(" node", ranked, true),
        };
        let score = match score {
            Some(s) => s,
            None => self.push(" score", VarKind::Value(Type::Float), true),
        };
        let filter = c
            .where_clause
            .as_ref()
            .map(|w| self.expr(w, false))
            .transpose()?;
        Ok(Clause::Search(Search {
            index,
            query,
            limit,
            node,
            score,
            filter,
            prefilter: None,
        }))
    }

    /// `MATCH (n:Label) SEARCH n IN (VECTOR INDEX name FOR query [WHERE filter] LIMIT k)
    /// [SCORE AS s] [WHERE hits]`: the nodes of the label that pass `filter`, the `k` nearest to
    /// the query, then those that pass `hits`. A search clause that binds `n`, as the procedure
    /// does.
    fn search_subclause(
        &mut self,
        mc: &ast::Match,
        s: &ast::SearchSubclause,
    ) -> Result<Clause, Error> {
        let refuse = |this: &Self, span, fix| this.refuse("read.search_clause", span, fix);
        if mc.optional {
            return Err(refuse(self, s.span, SEARCH_SHAPE_FIX));
        }
        let [pattern] = mc.patterns.as_slice() else {
            return Err(refuse(self, s.span, SEARCH_SHAPE_FIX));
        };
        let start = &pattern.start;
        // one node with one label, or one relationship between two bare nodes
        let bare = |n: &ast::NodePattern| {
            n.variable.is_none() && n.labels.is_empty() && n.properties.is_none()
        };
        let shape = match pattern.steps.as_slice() {
            [] => {
                start.properties.is_none()
                    && start.labels.len() == 1
                    && start.variable.as_ref().map(|v| &v.text) == Some(&s.variable.text)
            }
            [(rp, end)] => {
                bare(start)
                    && bare(end)
                    && rp.variable.as_ref().map(|v| &v.text) == Some(&s.variable.text)
            }
            _ => false,
        };
        if !shape {
            return Err(refuse(self, pattern.span, SEARCH_SHAPE_FIX));
        }
        if !s.vector {
            return Err(refuse(self, s.span, SEARCH_FULLTEXT_FIX));
        }
        if let Some(skip) = &s.skip {
            return Err(refuse(self, skip.span, SEARCH_SKIP_FIX));
        }
        let Some(name) = &s.index else {
            return Err(refuse(self, s.query.span, INDEX_NAME_FIX));
        };
        for e in [&s.query, &s.limit] {
            if reads_variable(e) {
                return Err(self.refuse("read.call.search", e.span, CORRELATED_FIX));
            }
        }
        let Some(index) = self.m.search_index(&name.text).filter(|&i| {
            matches!(self.m.search[i].kind, SearchKind::Vector(_))
                && self.ranks_relationships(&self.m.search[i]) == !pattern.steps.is_empty()
        }) else {
            return Err(self.semantic(
                "IndexNotFound",
                Message::with_fix(
                    format!("No such index '{}'. ", name.text),
                    "Declare it in the mapping's search list, with the vector index that holds it",
                ),
                name.span,
            ));
        };
        let ranked = self.ranked(index, name.span)?;
        let node = if self.ranks_relationships(&self.m.search[index]) {
            // `()-[r:TYPE]-()`: the relationship stands alone, with no ends bound
            let [(rp, _)] = pattern.steps.as_slice() else {
                return Err(refuse(self, pattern.span, SEARCH_SHAPE_FIX));
            };
            let VarKind::Relationship { sources, .. } = &ranked else {
                unreachable!("an index of an edge table ranks a relationship")
            };
            let wanted = &self.m.relationships[sources[0]].rel_type;
            if rp.variable.as_ref().map(|v| &v.text) != Some(&s.variable.text)
                || rp.properties.is_some()
                || rp.length.is_some()
                || rp.types.len() != 1
                || rp.types[0].text != *wanted
            {
                return Err(self.refuse_with(
                    "read.search_clause",
                    rp.span,
                    format!("write the relationship as [r:{wanted}], the type of the edge table that the index covers, with no length and no properties"),
                ));
            }
            if self.scope.contains_key(&s.variable.text) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Variable `{}` already declared", s.variable.text),
                    s.variable.span,
                ));
            }
            let id = self.push(&s.variable.text, ranked, false);
            self.scope.insert(s.variable.text.clone(), id);
            id
        } else {
            let (paths, _) = self.bind_paths(&mc.patterns, false, true)?;
            if let Some(v) = paths[0].var {
                self.search_paths.push((v, pattern.span));
            }
            let node = paths[0].start;
            if self.vars[node].kind != ranked {
                return Err(refuse(self, start.span, SEARCH_LABEL_FIX));
            }
            node
        };
        let query = self.expr(&s.query, false)?;
        let limit = self.expr(&s.limit, false)?;
        // the filter of the search reads the node, and nothing else of the statement
        let prefilter = match &s.filter {
            Some(f) => {
                if reads_other_variable(f, &s.variable.text) {
                    return Err(refuse(self, f.span, SEARCH_FILTER_FIX));
                }
                let e = self.expr(f, false)?;
                self.predicate(&e, f.span)?;
                Some(e)
            }
            None => None,
        };
        let score = match &s.score {
            Some(v) => {
                if self.scope.contains_key(&v.text) {
                    return Err(self.semantic(
                        "SyntaxError",
                        format!("Variable `{}` already declared", v.text),
                        v.span,
                    ));
                }
                let id = self.push(&v.text, VarKind::Value(Type::Float), false);
                self.scope.insert(v.text.clone(), id);
                id
            }
            None => self.push(" score", VarKind::Value(Type::Float), true),
        };
        let filter = match &mc.where_clause {
            Some(w) => {
                let f = self.expr(w, false)?;
                self.predicate(&f, w.span)?;
                Some(f)
            }
            None => None,
        };
        Ok(Clause::Search(Search {
            index,
            query,
            limit: Some(limit),
            node,
            score,
            filter,
            prefilter,
        }))
    }

    /// The clauses of a `MATCH`: one, unless it holds a `shortestPath()` that starts from nodes
    /// it also matches ([`ends_before_search`]).
    fn match_clause(&mut self, mc: &ast::Match) -> Result<Vec<Clause>, Error> {
        if let Some(s) = &mc.search {
            return Ok(vec![self.search_subclause(mc, s)?]);
        }
        let known = self.vars.len();
        let (paths, mut filter) = self.bind_paths(&mc.patterns, false, true)?;
        if let Some(w) = &mc.where_clause {
            let f = self.expr(w, false)?;
            self.predicate(&f, w.span)?;
            filter.push(f);
        }
        if !mc.optional && paths.iter().any(|p| p.shortest) {
            return Ok(ends_before_search(paths, filter, known));
        }
        Ok(vec![Clause::Match {
            optional: mc.optional,
            paths,
            filter: conjunction(filter),
        }])
    }

    /// Bind the variables of `patterns`, narrow the labels and relationship sources, and return
    /// the paths and the predicates of their property maps. In a pattern predicate no variable
    /// may be introduced by name.
    fn bind_paths(
        &mut self,
        patterns: &[ast::PathPattern],
        predicate: bool,
        top_level: bool,
    ) -> Result<(Vec<Path>, Vec<Expr>), Error> {
        let mut labels: Labels = BTreeMap::new();
        let mut fresh: Vec<(VarId, Span)> = Vec::new();
        let mut maps: Vec<(VarId, &ast::Properties)> = Vec::new();
        let mut written: Vec<(VarId, Vec<String>)> = Vec::new();
        let mut paths = Vec::new();
        for p in patterns {
            let start = self.node(&p.start, predicate, &mut labels, &mut fresh);
            let start = match start {
                // a named path that starts on a value that is no node (a null from WITH) is
                // not matched by a node pattern: refuse it rather than raise a different error
                Err(Error::Semantic(e))
                    if p.variable.is_some() && e.message.ends_with("is not a node") =>
                {
                    return Err(self.refuse(
                        "read.named_path",
                        p.start.span,
                        "start a named path on a node variable that a MATCH bound, not on a value such as null",
                    ));
                }
                other => other?,
            };
            written.push((
                start,
                p.start.labels.iter().map(|l| l.text.clone()).collect(),
            ));
            if let Some(props) = &p.start.properties {
                maps.push((start, props));
            }
            let mut steps = Vec::new();
            for (rp, np) in &p.steps {
                let rel = self.rel(rp, predicate)?;
                if let Some(props) = &rp.properties {
                    if rp.length.is_some() {
                        return Err(self.refuse(
                            "read.var_length.properties",
                            rp.span,
                            "test the relationships of a variable-length path by their ends, or match a fixed number of hops with the map on each relationship, as in (a)-[:KNOWS {w: 1}]->()-[:KNOWS {w: 1}]->(b)",
                        ));
                    }
                    maps.push((rel, props));
                }
                let choices = self.choices(rp)?;
                let node = self.node(np, predicate, &mut labels, &mut fresh)?;
                written.push((node, np.labels.iter().map(|l| l.text.clone()).collect()));
                if let Some(props) = &np.properties {
                    maps.push((node, props));
                }
                steps.push(Step {
                    rel,
                    choices,
                    length: rp.length,
                    node,
                });
            }
            let var = match &p.variable {
                Some(n) => Some(self.path_var(n, p, predicate, &steps)?),
                // an unnamed shortestPath() still searches: its length is a hidden variable
                None if p.shortest => {
                    let hidden = ast::Name {
                        text: " path".into(),
                        span: Span { start: 0, end: 0 },
                    };
                    let v = self.path_var(&hidden, p, predicate, &steps)?;
                    self.scope.remove(" path");
                    Some(v)
                }
                None => None,
            };
            if let Some(v) = var
                && !p.shortest
                && steps.iter().all(|s| s.length.is_none())
            {
                let nodes = std::iter::once(start).chain(steps.iter().map(|s| s.node));
                let rels = steps.iter().map(|s| s.rel);
                self.fixed_paths
                    .insert(v, (nodes.collect(), rels.collect()));
            } else if let Some(v) = var
                && top_level
                && !p.shortest
                && steps
                    .iter()
                    .all(|s| !s.length.is_some_and(|len| len.unbounded()))
            {
                self.bounded_paths.insert(v, PathLists::default());
            }
            paths.push(Path {
                start,
                steps,
                var,
                shortest: p.shortest,
            });
        }
        self.narrow(&mut paths, &mut labels);
        for (v, span) in fresh {
            match labels.get(&v).cloned().flatten() {
                Some(set) => {
                    self.vars[v].kind = VarKind::Node {
                        labels: set.into_iter().collect(),
                    }
                }
                None => return Err(self.refuse("read.match.unlabeled", span, UNLABELED_FIX)),
            }
        }
        for path in &paths {
            for s in &path.steps {
                let mut sources: Vec<usize> = s.choices.iter().map(|c| c.source).collect();
                sources.sort_unstable();
                sources.dedup();
                if let VarKind::Relationship {
                    sources: have,
                    start,
                    end,
                } = &mut self.vars[s.rel].kind
                {
                    *have = sources.clone();
                    let (start, end) = (*start, *end);
                    let ends = |from: bool| -> Vec<usize> {
                        let mut v: Vec<usize> = sources
                            .iter()
                            .filter_map(|&i| {
                                let r = &self.m.relationships[i];
                                self.node_index(if from { &r.from.table } else { &r.to.table })
                            })
                            .collect();
                        v.sort_unstable();
                        v.dedup();
                        v
                    };
                    let (sl, el) = (ends(true), ends(false));
                    if let Some(sv) = start {
                        self.vars[sv].kind = VarKind::Node { labels: sl };
                    }
                    if let Some(ev) = end {
                        self.vars[ev].kind = VarKind::Node { labels: el };
                    }
                }
            }
        }
        let mut filter = Vec::new();
        // a label that a table gives in a column is a test of that column
        for (v, names) in written {
            let VarKind::Node { labels: sources } = &self.vars[v].kind else {
                continue;
            };
            for name in names {
                let open = sources.iter().any(|&i| {
                    self.m.dynamic_of(i).is_some_and(|d| d.label.is_some())
                        && !self.m.nodes[i].labels.contains(&name)
                });
                let fixed = sources.iter().any(|&i| {
                    self.m.dynamic_of(i).is_some_and(|d| d.label.is_some())
                        && self.m.nodes[i].labels.contains(&name)
                });
                if open && fixed {
                    return Err(self.refuse_with(
                        "read.match.multi_label",
                        Span::default(),
                        format!("the label {name} is a fixed label of one table and a dynamic label of another: match the tables in separate statements, or give them different fixed labels"),
                    ));
                }
                if open {
                    filter.push(Expr::Call(
                        Func::HasLabel,
                        vec![Expr::Var(v), Expr::Str(name)],
                    ));
                }
            }
        }
        for (v, props) in maps {
            match props {
                ast::Properties::Parameter(p) => {
                    return Err(self.refuse(
                        "read.params",
                        p.span,
                        "write the properties in the pattern, as in {key: $value}",
                    ));
                }
                ast::Properties::Map(entries) => {
                    for (k, e) in entries {
                        let value = self.expr(e, false)?;
                        let prop = self.property(v, &k.text);
                        self.path_comparison(BinaryOp::Eq, &prop, &value, k.span)?;
                        filter.push(Expr::Binary(BinaryOp::Eq, Box::new(prop), Box::new(value)));
                    }
                }
            }
        }
        Ok((paths, filter))
    }

    /// The variable of a named path, which holds its length. A `shortestPath()` has one step
    /// whose lower bound is 0 or 1 (a shortest path longer than that is a different search), and
    /// no start and end that are the same node variable.
    fn path_var(
        &mut self,
        n: &ast::Name,
        p: &ast::PathPattern,
        predicate: bool,
        steps: &[Step],
    ) -> Result<VarId, Error> {
        if predicate {
            return Err(self.semantic(
                "SyntaxError",
                "a pattern predicate cannot introduce a variable",
                n.span,
            ));
        }
        if self.scope.contains_key(&n.text) {
            return Err(self.semantic(
                "SyntaxError",
                format!("variable `{}` already declared", n.text),
                n.span,
            ));
        }
        if p.shortest {
            let one = steps.len() == 1;
            if !one {
                return Err(self.refuse(
                    "read.shortest_path",
                    n.span,
                    "shortestPath() takes one relationship pattern between two nodes, as in shortestPath((a)-[:KNOWS*..8]->(b))",
                ));
            }
            if steps[0].length.is_some_and(|l| l.min > 1) {
                return Err(self.refuse(
                    "read.shortest_path",
                    n.span,
                    "start the bound at 0 or 1, as in *..8: the search finds the shortest path, and a lower bound above 1 asks for the shortest of the paths that are long enough",
                ));
            }
        }
        let v = self.push(&n.text, VarKind::Value(Type::Integer), false);
        self.vars[v].path = true;
        self.scope.insert(n.text.clone(), v);
        Ok(v)
    }

    fn node(
        &mut self,
        np: &ast::NodePattern,
        predicate: bool,
        labels: &mut Labels,
        fresh: &mut Vec<(VarId, Span)>,
    ) -> Result<VarId, Error> {
        let v = match np.variable.as_ref().and_then(|n| self.scope.get(&n.text)) {
            Some(&v) => {
                let VarKind::Node { labels: have } = &self.vars[v].kind else {
                    if matches!(self.vars[v].kind, VarKind::Value(Type::Node | Type::Any)) {
                        return Err(self.refuse(
                            "read.with",
                            np.span,
                            "carry the node itself through WITH, not an expression that gives a node such as coalesce(b, c). An element of a list is not matched either, unless it comes from WITH collect(n) AS ns UNWIND ns AS n, with only grouping keys beside the collect(), no ORDER BY, LIMIT, or WHERE on that WITH, no write before it, and nothing later reading ns: otherwise match it again by its key, as in MATCH (m:Label {id: n.id})",
                        ));
                    }
                    return Err(self.semantic(
                        "SyntaxError",
                        format!("variable `{}` is not a node", self.vars[v].name),
                        np.span,
                    ));
                };
                if let Some(l) = np.labels.first() {
                    // a label on a bound variable only checks what it already is
                    let have = have.clone();
                    let want = self.label_sources(&np.labels);
                    if !have.iter().all(|i| want.contains(i)) {
                        return Err(self.refuse(
                            "read.match.multi_label",
                            l.span,
                            "write the label where the variable is first matched",
                        ));
                    }
                }
                v
            }
            None => {
                if predicate && np.variable.is_some() {
                    return Err(self.semantic(
                        "SyntaxError",
                        "a pattern predicate cannot introduce a variable",
                        np.span,
                    ));
                }
                let name = np.variable.as_ref().map_or("", |n| n.text.as_str());
                let hidden = np.variable.is_none();
                let v = self.push(name, VarKind::Node { labels: Vec::new() }, hidden);
                if !hidden {
                    self.scope.insert(name.to_string(), v);
                }
                let set = if np.labels.is_empty() {
                    None
                } else {
                    Some(self.label_sources(&np.labels))
                };
                labels.insert(v, set);
                fresh.push((v, np.span));
                v
            }
        };
        Ok(v)
    }

    fn rel(&mut self, rp: &ast::RelationshipPattern, predicate: bool) -> Result<VarId, Error> {
        let Some(n) = &rp.variable else {
            return Ok(self.push(
                "",
                VarKind::Relationship {
                    sources: Vec::new(),
                    start: None,
                    end: None,
                },
                true,
            ));
        };
        if self.scope.contains_key(&n.text) {
            return Err(self.refuse(
                "read.match.rel",
                n.span,
                "match the relationship once and carry it on with WITH",
            ));
        }
        if predicate {
            return Err(self.semantic(
                "SyntaxError",
                "a pattern predicate cannot introduce a variable",
                n.span,
            ));
        }
        if rp.length.is_some() {
            return Err(self.refuse(
                "read.var_length.bounded",
                n.span,
                "leave the relationship of a variable-length pattern unnamed",
            ));
        }
        let start = self.push("", VarKind::Node { labels: Vec::new() }, true);
        let end = self.push("", VarKind::Node { labels: Vec::new() }, true);
        let v = self.push(
            &n.text,
            VarKind::Relationship {
                sources: Vec::new(),
                start: Some(start),
                end: Some(end),
            },
            false,
        );
        self.scope.insert(n.text.clone(), v);
        Ok(v)
    }

    fn choices(&mut self, rp: &ast::RelationshipPattern) -> Result<Vec<RelChoice>, Error> {
        for t in &rp.types {
            if !self.m.relationships.iter().any(|r| r.rel_type == t.text) {
                let table = self
                    .m
                    .nodes
                    .iter()
                    .find(|n| n.labels.contains(&t.text))
                    .map(|n| n.table.clone());
                self.notices.push(match table {
                    Some(table) => Notice::NodeLabelAsType {
                        name: t.text.clone(),
                        table,
                    },
                    None => Notice::UnknownRelationshipType(t.text.clone()),
                });
            }
        }
        let mut out = Vec::new();
        for (i, s) in self.m.relationships.iter().enumerate() {
            if !rp.types.is_empty() && !rp.types.iter().any(|t| t.text == s.rel_type) {
                continue;
            }
            // a pattern with no type reads the open graph through its source with no type, not
            // through the source that another pattern of the statement names a type for
            if rp.types.is_empty() && self.m.open_kind(i).is_some() && !s.rel_type.is_empty() {
                continue;
            }
            match rp.direction {
                ast::Direction::Out => out.push(RelChoice {
                    source: i,
                    forward: true,
                }),
                ast::Direction::In => out.push(RelChoice {
                    source: i,
                    forward: false,
                }),
                ast::Direction::Either => {
                    out.push(RelChoice {
                        source: i,
                        forward: true,
                    });
                    out.push(RelChoice {
                        source: i,
                        forward: false,
                    });
                }
            }
        }
        Ok(out)
    }

    /// Keep the relationship sources whose ends fit the labels of the nodes, and the labels that
    /// some relationship of the pattern reaches, until nothing changes.
    fn narrow(&self, paths: &mut [Path], labels: &mut Labels) {
        let fixed = |v: VarId, labels: &Labels, vars: &[Var]| -> Option<BTreeSet<usize>> {
            match labels.get(&v) {
                Some(s) => s.clone(),
                None => match &vars[v].kind {
                    VarKind::Node { labels } => Some(labels.iter().copied().collect()),
                    _ => None,
                },
            }
        };
        loop {
            let mut changed = false;
            let mut reach: BTreeMap<VarId, BTreeSet<usize>> = BTreeMap::new();
            for path in paths.iter_mut() {
                let mut left = path.start;
                for s in path.steps.iter_mut() {
                    let (ll, rl) = (
                        fixed(left, labels, &self.vars),
                        fixed(s.node, labels, &self.vars),
                    );
                    // a hop of a variable-length step may sit inside the chain, so only the
                    // planner, which builds the chains, checks its ends; with zero hops either
                    // end may also be the other
                    if let Some(len) = s.length {
                        let mut ls = BTreeSet::new();
                        let mut rs = BTreeSet::new();
                        for c in &s.choices {
                            let (a, b) = self.end_labels(c);
                            ls.extend(a);
                            rs.extend(b);
                        }
                        let ends = if len.min > 0 {
                            [(left, Some(ls)), (s.node, Some(rs))]
                        } else {
                            [(left, rl.map(|x| &ls | &x)), (s.node, ll.map(|x| &rs | &x))]
                        };
                        for (v, set) in ends {
                            if let Some(set) = set {
                                let e = reach.entry(v).or_insert_with(|| set.clone());
                                *e = e.intersection(&set).copied().collect();
                            }
                        }
                        left = s.node;
                        continue;
                    }
                    let before = s.choices.len();
                    s.choices.retain(|c| {
                        let (a, b) = self.end_labels(c);
                        ll.as_ref()
                            .is_none_or(|x| a.is_some_and(|a| x.contains(&a)))
                            && rl
                                .as_ref()
                                .is_none_or(|x| b.is_some_and(|b| x.contains(&b)))
                    });
                    changed |= before != s.choices.len();
                    let mut ls = BTreeSet::new();
                    let mut rs = BTreeSet::new();
                    for c in &s.choices {
                        let (a, b) = self.end_labels(c);
                        ls.extend(a);
                        rs.extend(b);
                    }
                    for (v, set) in [(left, ls), (s.node, rs)] {
                        let e = reach.entry(v).or_insert_with(|| set.clone());
                        *e = e.intersection(&set).copied().collect();
                    }
                    left = s.node;
                }
            }
            for (v, set) in reach {
                if let Some(slot) = labels.get_mut(&v) {
                    let next = match slot {
                        None => set,
                        Some(have) => have.intersection(&set).copied().collect(),
                    };
                    if slot.as_ref() != Some(&next) {
                        *slot = Some(next);
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
        }
    }

    /// Whether a node variable may stand for a table with a `DYNAMIC PROPERTIES` column, which
    /// holds the properties that the mapping does not list.
    fn reads_open(&self, v: VarId) -> bool {
        open_node(self.m, &self.vars, v)
    }

    /// A property of a node or relationship variable, or null with a notice when its sources
    /// have no such property.
    fn property(&mut self, v: VarId, name: &str) -> Expr {
        if properties(self.m, &self.vars, v)
            .iter()
            .any(|(n, _)| n == name)
            || self.reads_open(v)
        {
            Expr::Prop(v, name.to_string())
        } else {
            if !self.in_aggregate {
                self.unknown.push((v, name.to_string()));
            }
            self.notices.push(Notice::UnknownProperty {
                variable: self.vars[v].name.clone(),
                property: name.to_string(),
            });
            Expr::Null
        }
    }

    /// A pattern as a predicate, or the inside of `EXISTS { }` and `COUNT { }`, where the
    /// patterns may name new variables, which end with the braces.
    #[inline(never)]
    fn braces(
        &mut self,
        patterns: &[ast::PathPattern],
        where_clause: Option<&ast::Expr>,
        predicate: bool,
    ) -> Result<Expr, Error> {
        let first = self.vars.len();
        let scope = self.scope.clone();
        // Only a top-level MATCH has columns for materialized bounded lists.
        let (paths, mut filter) = self.bind_paths(patterns, predicate, false)?;
        if let Some(w) = where_clause {
            let f = self.expr(w, false)?;
            self.predicate(&f, w.span)?;
            filter.push(f);
        }
        self.scope = scope;
        // a property that no table has, read on a variable of the braces, is null there and
        // asks nothing of the grouping keys or the projected columns
        self.unknown.retain(|(v, _)| *v < first);
        Ok(Expr::Exists(paths, conjunction(filter).map(Box::new)))
    }

    /// The hidden start and end of a relationship variable.
    fn ends(&self, v: VarId) -> impl Iterator<Item = VarId> + use<> {
        let ends = match self.vars[v].kind {
            VarKind::Relationship { start, end, .. } => [start, end],
            _ => [None, None],
        };
        ends.into_iter().flatten()
    }

    /// Whether two expressions with patterns differ at most in the ids of the variables that are
    /// not in `outer`, which each binding of the braces makes anew.
    fn same_pattern(&self, a: &Expr, b: &Expr, outer: &BTreeSet<VarId>) -> bool {
        let canonical = |e: &Expr| {
            let mut e = e.clone();
            let mut local = Vec::new();
            number(&mut e, outer, &mut local);
            // what each stands for: a label is kept here and not in the expression
            let mut kinds = Vec::new();
            let mut at = 0;
            while at < local.len() {
                let mut kind = self.vars[local[at]].kind.clone();
                if let VarKind::Relationship { start, end, .. } = &mut kind {
                    for v in [start, end].into_iter().flatten() {
                        renumber(v, outer, &mut local);
                    }
                }
                kinds.push(kind);
                at += 1;
            }
            (e, kinds)
        };
        (reads_graph(a) || binds_element(a)) && canonical(a) == canonical(b)
    }

    fn bind(
        &mut self,
        input: &[ast::Clause],
        unwound: usize,
        call_end: Option<usize>,
    ) -> Result<(Vec<Clause>, Option<Span>), Error> {
        let mut clauses = Vec::new();
        let n = input.len();
        let mut offset = 0;
        let mut union_at = None;
        // the `UNWIND` that the `WITH` before it has taken in
        let mut taken = false;
        for (i, c) in input.iter().enumerate() {
            if std::mem::take(&mut taken) {
                continue;
            }
            // `CALL { WITH a, b ...`: the outer variables that this part reads
            if let ast::Clause::With(p) = c
                && (i == 0 || matches!(input[i - 1], ast::Clause::Union { .. }))
                && let Some(imported) = self.importing_with(p, p.span)?
            {
                self.scope = imported;
                continue;
            }
            let clause = match c {
                ast::Clause::Subquery {
                    clauses: body,
                    imports,
                    span,
                } => {
                    if input.iter().any(|c| {
                        !matches!(
                            c,
                            ast::Clause::Match(_)
                                | ast::Clause::With(_)
                                | ast::Clause::Unwind(_)
                                | ast::Clause::Return(_)
                                | ast::Clause::Subquery { .. }
                        )
                    }) || body.iter().any(|c| {
                        !matches!(
                            c,
                            ast::Clause::Match(_)
                                | ast::Clause::With(_)
                                | ast::Clause::Unwind(_)
                                | ast::Clause::Return(_)
                                | ast::Clause::Union { .. }
                        )
                    }) {
                        return Err(self.refuse(
                            "ext.call_subquery",
                            *span,
                            "use CALL { } only in a read without an outer UNION, and only MATCH, WITH, UNWIND, RETURN, and UNION inside it",
                        ));
                    }
                    let subquery = self.subquery(
                        body,
                        imports,
                        *span,
                        unwound.saturating_sub(i + offset),
                        !clauses.is_empty(),
                    )?;
                    // The retry counts the inner clauses in place of the CALL itself.
                    offset += body.len().saturating_sub(1);
                    subquery
                }
                ast::Clause::Union { all, span } => {
                    // the next part has variables of its own
                    self.scope = self.imports.clone();
                    union_at = Some(*span);
                    Clause::Union { all: *all }
                }
                ast::Clause::Match(mc) => {
                    let mut parts = self.match_clause(mc)?;
                    let last = parts.pop().expect("a MATCH is at least one clause");
                    clauses.extend(parts);
                    last
                }
                ast::Clause::Unwind(u) => {
                    // A mixed temporal parameter has the same row-dependent form as a
                    // literal list of dates and datetimes. Keep one JSON bind for the list.
                    let list = if let ast::ExprKind::Parameter(name) = &u.expression.kind
                        && self.param_types.get(name) == Some(&Type::MixedTemporalList)
                    {
                        self.params.insert(name.clone());
                        Expr::Param(name.clone(), Type::MixedTemporalList)
                    } else {
                        self.expr(&u.expression, false)?
                    };
                    if self.mixed(&list) {
                        return Err(self.refuse(
                        "read.unwind",
                        u.expression.span,
                        "unwind a list whose elements are all lists, all maps, all booleans, or none of these: SQL would read its booleans as 0 and 1 and its lists and maps as text",
                    ));
                    }
                    let t = type_of(self.m, &self.vars, &list).element();
                    if self.scope.contains_key(&u.variable.text) {
                        return Err(self.semantic(
                            "SyntaxError",
                            format!("variable `{}` already declared", u.variable.text),
                            u.variable.span,
                        ));
                    }
                    let var = self.push_element(&u.variable.text, &list, t, false);
                    if matches!(list, Expr::Param(_, Type::MixedTemporalList)) {
                        self.mixed_dates.push((var, u.variable.span));
                    }
                    self.scope.insert(u.variable.text.clone(), var);
                    Clause::Unwind { list, var }
                }
                ast::Clause::Call(c) => self.call_clause(c)?,
                ast::Clause::Create(c) => self.create_clause(c)?,
                ast::Clause::Merge(c) => self.merge_call(c, &mut clauses)?,
                ast::Clause::Set(c) => self.set_clause(c)?,
                ast::Clause::Delete(c) => self.delete_clause(c)?,
                ast::Clause::With(p) => {
                    // not after a write, where a `WITH` only passes rows on
                    let unwound = (i + offset < unwound && !clauses.iter().any(writes_graph))
                        .then(|| {
                            self.unwound_collect(
                                p,
                                &input[i + 1..],
                                call_end.unwrap_or(self.text.len()),
                            )
                        })
                        .flatten();
                    let (projection, took) =
                        self.projection(p, false, unwound, ProjectionSite::With)?;
                    taken = took;
                    Clause::Project(projection)
                }
                ast::Clause::Return(p) => {
                    // the last clause of the statement, or of a part of a UNION
                    let last =
                        i + 1 == n || matches!(input.get(i + 1), Some(ast::Clause::Union { .. }));
                    let site = if call_end.is_some() {
                        ProjectionSite::Call
                    } else if clauses.iter().any(writes_graph) {
                        ProjectionSite::Write
                    } else {
                        ProjectionSite::Read
                    };
                    Clause::Project(self.projection(p, last, None, site)?.0)
                }
            };
            clauses.push(clause);
        }
        Ok((clauses, union_at))
    }

    fn subquery(
        &mut self,
        input: &[ast::Clause],
        written: &ast::Imports,
        span: Span,
        unwound: usize,
        per_row: bool,
    ) -> Result<Clause, Error> {
        let visible = |scope: &BTreeMap<String, VarId>, vars: &[Var]| {
            scope
                .iter()
                .filter(|&(_, &v)| !vars[v].hidden)
                .map(|(n, &v)| (n.clone(), v))
                .collect()
        };
        let imports: BTreeMap<String, VarId> = match written {
            ast::Imports::All => visible(&self.scope, &self.vars),
            ast::Imports::Named(names) => names
                .iter()
                .map(|n| Ok((n.text.clone(), self.lookup(&n.text, n.span)?)))
                .collect::<Result<_, Error>>()?,
            ast::Imports::With => BTreeMap::new(),
        };
        if imports.values().any(|&v| self.vars[v].path) {
            return Err(self.refuse(
                "ext.call_subquery",
                span,
                "import the nodes of the path, not the path itself",
            ));
        }
        for c in input {
            if let ast::Clause::Return(p) = c
                && p.items.iter().any(|i| {
                    i.alias.is_none() && !matches!(i.expression.kind, ast::ExprKind::Variable(_))
                })
            {
                return Err(self.semantic(
                    "SyntaxError",
                    "give every expression returned by CALL a name with AS",
                    p.span,
                ));
            }
        }
        let outer = std::mem::replace(&mut self.scope, imports.clone());
        self.imports = imports;
        self.enclosing = matches!(written, ast::Imports::With).then(|| outer.clone());
        let bound = self.bind(input, unwound, Some(span.end));
        self.imports.clear();
        self.enclosing = None;
        let (mut clauses, union) = bound?;
        self.same_columns(&mut clauses, union.unwrap_or(span))?;
        let mut columns = Vec::new();
        for part in clauses.split_mut(|c| matches!(c, Clause::Union { .. })) {
            let Some(Clause::Project(p)) = part.last_mut() else {
                return Err(self.semantic(
                    "SyntaxError",
                    "a CALL subquery must end with RETURN",
                    span,
                ));
            };
            // The caller needs the entity key and properties, not the final JSON result.
            p.last = false;
            if p.items.is_empty() {
                return Err(self.semantic(
                    "SyntaxError",
                    "a CALL subquery must return columns",
                    span,
                ));
            }
            if columns.is_empty() {
                columns.extend(p.items.iter().map(|i| i.var));
            }
            if union.is_some() {
                for (item, &first) in p.items.iter().zip(&columns) {
                    let v = &self.vars[item.var];
                    let node = matches!(&v.kind, VarKind::Node { labels } if labels.len() == 1);
                    let scalar = matches!(
                        &v.kind,
                        VarKind::Value(
                            Type::Integer | Type::Float | Type::String | Type::Boolean | Type::Null
                        )
                    );
                    if v.kind != self.vars[first].kind
                        || !(node || scalar)
                        || v.open_key
                        || v.vector.is_some()
                    {
                        return Err(self.refuse("ext.call_subquery", span, "return matching scalar types or nodes from the same single table in every part"));
                    }
                    // A stored or dynamic value can come from any branch, not just the first.
                    self.vars[first].stored |= v.stored;
                    if self.dynamic_vars.contains(&item.var) {
                        self.dynamic_vars.insert(first);
                    }
                    if self.mixed_vars.contains(&item.var) {
                        self.mixed_vars.insert(first);
                    }
                    if self.dated_vars.contains(&item.var) {
                        self.dated_vars.insert(first);
                    }
                    if self.entity_vars.contains(&item.var) {
                        self.entity_vars.insert(first);
                    }
                }
            }
        }
        self.scope = outer;
        for v in columns {
            let name = self.vars[v].name.clone();
            if self.scope.insert(name.clone(), v).is_some() {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("variable `{name}` already declared outside the CALL: return it under another name"),
                    span,
                ));
            }
        }
        Ok(Clause::Subquery { clauses, per_row })
    }

    /// The scope that a leading `WITH a, b` or `WITH *` of a `CALL { }` part imports: it names
    /// outer variables and does nothing else. `None` for a `WITH` that imports nothing. A
    /// `WITH *` that does more is an error, as in Neo4j: as an ordinary `WITH` it would pass on
    /// no variable, and the patterns after it would match anything.
    fn importing_with(
        &self,
        p: &ast::Projection,
        span: Span,
    ) -> Result<Option<BTreeMap<String, VarId>>, Error> {
        let Some(outer) = self.enclosing.as_ref().filter(|o| !o.is_empty()) else {
            return Ok(None);
        };
        let plain = !p.distinct
            && p.where_clause.is_none()
            && p.order_by.is_empty()
            && p.skip.is_none()
            && p.limit.is_none();
        let imported: Option<BTreeMap<String, VarId>> = if p.star {
            if !plain || !p.items.is_empty() {
                return Err(self.semantic(
                    "SyntaxError",
                    "an importing WITH only names variables, as in WITH *: put DISTINCT, WHERE, ORDER BY, SKIP, LIMIT, and new names in a second WITH",
                    span,
                ));
            }
            Some(outer.clone())
        } else if plain {
            p.items
                .iter()
                .map(|it| match &it.expression.kind {
                    ast::ExprKind::Variable(n)
                        if it.alias.as_ref().is_none_or(|a| &a.text == n) =>
                    {
                        Some((n.clone(), *outer.get(n)?))
                    }
                    _ => None,
                })
                .collect()
        } else {
            None
        };
        if imported
            .iter()
            .flat_map(BTreeMap::values)
            .any(|&v| self.vars[v].path)
        {
            return Err(self.refuse(
                "ext.call_subquery",
                span,
                "import the nodes of the path, not the path itself",
            ));
        }
        Ok(imported)
    }

    /// Every part of a `UNION` ends with a `RETURN` of the same column names, in any order
    /// (Neo4j 2026.10.2 matches them by name): put the items of each part in the order of the
    /// first. Notices that two parts give are told once.
    fn same_columns(&mut self, clauses: &mut [Clause], span: Span) -> Result<(), Error> {
        let mut first: Option<Vec<String>> = None;
        for part in clauses.split_mut(|c| matches!(c, Clause::Union { .. })) {
            let Some(Clause::Project(p)) = part
                .last_mut()
                .filter(|c| matches!(c, Clause::Project(p) if p.last))
            else {
                return Err(self.semantic(
                    "SyntaxError",
                    "every part of a UNION ends with a RETURN",
                    span,
                ));
            };
            let names: Vec<String> = p.items.iter().map(|i| i.name.clone()).collect();
            let Some(want) = &first else {
                first = Some(names);
                continue;
            };
            let place = |i: &Item| want.iter().position(|n| *n == i.name);
            if names.len() != want.len() || p.items.iter().any(|i| place(i).is_none()) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!(
                        "all parts of a UNION must return the same column names: one returns ({}), another ({})",
                        want.join(", "),
                        names.join(", ")
                    ),
                    span,
                ));
            }
            p.items.sort_by_key(place);
        }
        let mut told = Vec::new();
        self.notices.retain(|n| {
            let new = !told.contains(n);
            if new {
                told.push(n.clone());
            }
            new
        });
        Ok(())
    }

    /// `WITH keys, collect([DISTINCT] n) AS l` and then `UNWIND l AS x`, where `n` is a node or
    /// a relationship and nothing after reads `l`: the item of the `collect()`, and `x`. Its rows
    /// are those of `WITH [DISTINCT] keys, n AS x WHERE x IS NOT NULL`, which keeps `x` a node or
    /// relationship that a later clause can match, set, or delete, and builds no list.
    fn unwound_collect<'q>(
        &self,
        p: &ast::Projection,
        rest: &'q [ast::Clause],
        scope_end: usize,
    ) -> Option<(usize, &'q ast::Name)> {
        let Some(ast::Clause::Unwind(u)) = rest.first() else {
            return None;
        };
        let ast::ExprKind::Variable(list) = &u.expression.kind else {
            return None;
        };
        // (`ORDER BY`, `SKIP`, `LIMIT`, and `WHERE` would work on the lists, and `*` passes on
        // more than the items written)
        if p.star
            || !p.order_by.is_empty()
            || p.skip.is_some()
            || p.limit.is_some()
            || p.where_clause.is_some()
        {
            return None;
        }
        let named = |i: &ast::ProjectionItem| {
            i.alias
                .as_ref()
                .map_or_else(|| i.text.clone(), |a| a.text.clone())
        };
        let x = &u.variable;
        if p.items.iter().any(|i| named(i) == x.text) {
            return None;
        }
        let mut same = (0..p.items.len()).filter(|&i| named(&p.items[i]) == *list);
        let (Some(at), None) = (same.next(), same.next()) else {
            return None;
        };
        let ast::ExprKind::Function {
            name, arguments, ..
        } = &p.items[at].expression.kind
        else {
            return None;
        };
        let [
            ast::Expr {
                kind: ast::ExprKind::Variable(of),
                ..
            },
        ] = arguments.as_slice()
        else {
            return None;
        };
        let var = &self.vars[*self.scope.get(of)?];
        let entity = matches!(
            var.kind,
            VarKind::Node { .. } | VarKind::Relationship { .. }
        );
        // `*` passes the list on, until a `WITH` without it
        let star = rest.iter().find_map(|c| match c {
            ast::Clause::With(p) | ast::Clause::Return(p) => Some(p.star),
            _ => None,
        });
        // The next UNION branch and the clauses outside a CALL have their own scope.
        let end = rest.iter().find_map(|c| match c {
            ast::Clause::Union { span, .. } => Some(span.start),
            _ => None,
        });
        let after = self.text.get(x.span.end..end.unwrap_or(scope_end))?;
        (name.text.eq_ignore_ascii_case("collect")
            && entity
            && star != Some(true)
            && !names(after, list))
        .then_some((at, x))
    }

    /// The projection of a `WITH` or `RETURN`, and whether it took in the `UNWIND` that
    /// `unwound` names (see [`Resolver::unwound_collect`]): only where no other item
    /// aggregates, since that would count the rows of each list once.
    fn projection(
        &mut self,
        p: &ast::Projection,
        last: bool,
        unwound: Option<(usize, &ast::Name)>,
        site: ProjectionSite,
    ) -> Result<(Projection, bool), Error> {
        let read = matches!(site, ProjectionSite::Read);
        let old = self.scope.clone();
        // the variables of the clauses before have lower ids than any that this one makes
        let first = self.vars.len();
        let mut written: Vec<(Expr, String)> = Vec::new();
        let mut paths = BTreeMap::new();
        if p.star && matches!(site, ProjectionSite::Call) && !self.imports.is_empty() {
            return Err(self.refuse(
                "ext.call_subquery",
                p.span,
                "name the columns that the CALL returns instead of *",
            ));
        }
        if p.star {
            for (name, &v) in &old {
                if self.vars[v].path {
                    paths.insert(name.clone(), v);
                    written.push((self.return_path(v, p.span, last && read)?, name.clone()));
                } else if !self.vars[v].hidden {
                    written.push((Expr::Var(v), name.clone()));
                }
            }
        }
        let mut unknown = Vec::new();
        for it in &p.items {
            self.unknown.clear();
            let name = match (&it.alias, &it.expression.kind) {
                (Some(alias), _) => alias.text.clone(),
                // A CALL exports a binding, not the spelling of its expression.
                (None, ast::ExprKind::Variable(n)) if matches!(site, ProjectionSite::Call) => {
                    n.clone()
                }
                _ => it.text.clone(),
            };
            let e = if let ast::ExprKind::Variable(n) = &it.expression.kind
                && let Some(&v) = old.get(n)
                && self.vars[v].path
            {
                paths.insert(name.clone(), v);
                self.return_path(v, it.expression.span, last && read)?
            } else {
                self.expr(&it.expression, true)?
            };
            unknown.push(std::mem::take(&mut self.unknown));
            written.push((e, name));
        }
        let mut distinct = p.distinct;
        let mut unwound_to = None;
        if let Some((at, x)) = unwound
            && written
                .iter()
                .enumerate()
                .all(|(i, (e, _))| i == at || !has_aggregate(e))
            && let Expr::Agg(Agg::Collect, each_once, Some(of)) = &written[at].0
        {
            // without it, `DISTINCT` on the lists changed nothing: each group is one row
            distinct = *each_once;
            written[at] = ((**of).clone(), x.text.clone());
            unwound_to = Some(at);
        }
        // `*` comes first in `written` and reads no unknown property
        let star = written.len() - unknown.len();
        // the hidden ends of the relationships in sight, which `startNode()` and `endNode()`
        // read, with the relationship of each
        let ends: Vec<(VarId, VarId)> = old
            .values()
            .flat_map(|&r| self.ends(r).map(move |v| (v, r)))
            .collect();
        // A correlated subquery can read anonymous steps through a path
        // list. Grouping by the path length does not group those steps.
        let steps = old
            .values()
            .filter_map(|v| self.fixed_paths.get(v))
            .flat_map(|(nodes, rels)| nodes.iter().chain(rels));
        let visible: Vec<(VarId, VarId)> = old
            .values()
            .chain(steps)
            .chain(
                old.values()
                    .filter_map(|v| self.bounded_paths.get(v))
                    .flat_map(|lists| lists.nodes.iter().chain(&lists.relationships)),
            )
            .map(|&v| (v, v))
            .chain(ends)
            .collect();
        let mut items = Vec::new();
        let mut scope = BTreeMap::new();
        for (expr, name) in written {
            // (one out of a list too: its properties would come back as JSON text)
            if !picked(&expr).is_empty()
                && matches!(
                    type_of(self.m, &self.vars, &expr),
                    Type::Node | Type::Relationship
                )
            {
                return Err(self.refuse("read.with", p.span, CHOICE_FIX));
            }
            // Only a named path projected as a whole column has this type. A map
            // with the same keys is still a map, even if it holds the same lists.
            let kind = if paths.contains_key(&name) {
                VarKind::Value(Type::Path)
            } else {
                self.carry(&expr)
            };
            let var = self.push(&name, kind, false);
            self.vars[var].vector = vector(&self.vars, self.m, &expr);
            self.vars[var].open_key = open_key(&self.vars, self.m, &expr);
            self.vars[var].stored = stored(self.m, &self.vars, &expr);
            if self.carries_dynamic(&expr) {
                self.dynamic_vars.insert(var);
            }
            if self.mixed(&expr) {
                self.mixed_vars.insert(var);
            }
            // a list that holds a date beside other values, under a name
            if !element_of(type_of(self.m, &self.vars, &expr)).is_temporal()
                && self.bare_date(&expr)
            {
                self.bare_vars.insert(var);
            }
            if self.dated(&expr) == (true, false) {
                self.dated_vars.insert(var);
            }
            if let Some(shape) = self.entry(&expr).map {
                self.shapes.insert(var, shape);
            }
            if self.carries_entity(&expr) {
                self.entity_vars.insert(var);
                if let Some(value) = self.path_value(&expr) {
                    self.path_values.insert(var, value);
                }
            }
            if let Some(&imported) = self.imports.get(&name)
                && expr != Expr::Var(imported)
            {
                return Err(self.semantic(
                    "SyntaxError",
                    format!(
                        "variable `{name}` is imported into the CALL and cannot be declared again"
                    ),
                    p.span,
                ));
            }
            if scope.insert(name.clone(), var).is_some() {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("multiple result columns with the same name `{name}`"),
                    p.span,
                ));
            }
            let aggregate = has_aggregate(&expr);
            items.push(Item {
                expr,
                name,
                var,
                aggregate,
            });
        }
        let aggregating = items.iter().any(|i| i.aggregate);
        if !paths.is_empty() && (distinct || aggregating) {
            return Err(self.refuse(
                "read.named_path",
                p.span,
                "return the path without DISTINCT or aggregation, or group by the keys of its nodes and relationships instead",
            ));
        }
        // Neo4j's AmbiguousAggregationExpression: next to an aggregation, an item reads only
        // grouping keys that are a variable or a property of one
        let simple = |i: &&Item| !i.aggregate && matches!(i.expr, Expr::Var(_) | Expr::Prop(..));
        let keys: Vec<Expr> = items
            .iter()
            .filter(simple)
            .map(|i| i.expr.clone())
            .collect();
        // a key that is a property the mapping does not have reads as null, so it is matched by
        // the variable and the name it was written with
        let reads_of = |i: usize| i.checked_sub(star).map_or(&[][..], |j| &unknown[j][..]);
        let unknown_keys: Vec<(VarId, String)> = items
            .iter()
            .enumerate()
            .filter(|(i, it)| !it.aggregate && it.expr == Expr::Null && reads_of(*i).len() == 1)
            .map(|(i, _)| reads_of(i)[0].clone())
            .collect();
        let read_key =
            |r: &(VarId, String)| keys.contains(&Expr::Var(r.0)) || unknown_keys.contains(r);
        for (i, it) in items.iter().enumerate().filter(|(_, i)| i.aggregate) {
            if !grouped(&it.expr, &keys, &visible) || !reads_of(i).iter().all(read_key) {
                return Err(self.ambiguous(&it.name, p.span));
            }
        }
        let new: BTreeSet<VarId> = items.iter().map(|i| i.var).collect();
        let mut sort_scope = old.clone();
        sort_scope.extend(scope.clone());
        // A path alias still names the path for ORDER BY length(alias).
        sort_scope.extend(paths);
        self.scope = sort_scope;
        // all that a sort key can read from outside its own braces
        let mut outer: BTreeSet<VarId> = (0..first).collect();
        outer.extend(
            new.iter()
                .flat_map(|&v| std::iter::once(v).chain(self.ends(v))),
        );
        let mut order_by = Vec::new();
        for s in &p.order_by {
            self.unknown.clear();
            let mut e = self.expr(&s.expression, true)?;
            let reads = std::mem::take(&mut self.unknown);
            if let Some(it) = items
                .iter()
                .find(|it| it.expr == e || self.same_pattern(&it.expr, &e, &outer))
            {
                e = Expr::Var(it.var);
            } else if aggregating || distinct {
                // after DISTINCT or an aggregation only the projected columns are in scope
                if !self.no_path_lists() && !scoped(&e, &items, &new) {
                    self.sort_path_sizes(&mut e, &items);
                }
                if !scoped(&e, &items, &new)
                    || !reads
                        .iter()
                        .all(|r| new.contains(&r.0) || unknown_keys.contains(r))
                {
                    return Err(self.semantic(
                        "SyntaxError",
                        "UndefinedVariable: after DISTINCT or an aggregation, ORDER BY reads only the projected columns",
                        s.expression.span,
                    ));
                }
                let mut sort_keys = keys.clone();
                sort_keys.extend(items.iter().map(|i| Expr::Var(i.var)));
                // a pattern here may read any variable, as in 0.6.0 (and Neo4j does for EXISTS
                // and COUNT): the check of grouped() on them is for items only
                if aggregating && !grouped(&e, &sort_keys, &[]) {
                    return Err(self.ambiguous("ORDER BY", s.expression.span));
                }
            }
            if matches!(
                type_of(self.m, &self.vars, &e),
                Type::List(_) | Type::Map | Type::Json | Type::Path
            ) {
                return Err(self.refuse(
                    "read.order",
                    s.expression.span,
                    "sort by numbers, strings, or dates, as in ORDER BY size(l) or l[0]: SQL would order lists and maps by their JSON text",
                ));
            }
            order_by.push((e, s.descending));
        }
        let skip = p.skip.as_ref().map(|e| self.expr(e, false)).transpose()?;
        let limit = p.limit.as_ref().map(|e| self.expr(e, false)).transpose()?;
        let skips = p.skip.iter().zip(skip.iter());
        for (written, e) in skips.chain(p.limit.iter().zip(limit.iter())) {
            if reads_variable(written) {
                return Err(self.semantic(
                    "SyntaxError",
                    "SKIP and LIMIT cannot read a variable: the value is fixed before any row is read",
                    written.span,
                ));
            }
            let negative = match e {
                Expr::Int(n) => *n < 0,
                Expr::Unary(UnaryOp::Negate, x) => matches!(**x, Expr::Int(n) if n > 0),
                _ => false,
            };
            let t = type_of(self.m, &self.vars, e);
            // Neo4j 2026.10.2 raises SyntaxError for `LIMIT null` too
            if negative || *e == Expr::Null || !matches!(t, Type::Integer | Type::Any | Type::Null)
            {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("SKIP and LIMIT take an integer of 0 or more, not a {t:?} value"),
                    p.span,
                ));
            }
            match e {
                // SQL cannot raise the error of a negative or float value: SQLite reads a
                // negative LIMIT as no limit, so the runner checks the value first
                Expr::Param(name, _) => {
                    self.count_params.insert(name.clone());
                }
                Expr::Int(_) => {}
                // a value computed in SQL has no check: `LIMIT $n + 1` with $n = -5 would read
                // as no limit (#125)
                _ => return Err(self.refuse("read.order", written.span, SKIP_LIMIT_FIX)),
            }
        }
        self.scope = scope;
        // What the scope clause of a CALL imports stays in sight after each WITH, as the
        // same variable: a WITH that names it passes the same value on.
        for (name, &v) in &self.imports {
            self.scope.insert(name.clone(), v);
        }
        let filter = match &p.where_clause {
            // collect() leaves a null out (an `UNWIND` is taken in only without a `WHERE`)
            None => unwound_to.map(|at| Expr::IsNull(true, Box::new(Expr::Var(items[at].var)))),
            Some(w) => {
                // `WITH a WHERE r IS NULL` reads `r` from before the projection: without
                // DISTINCT or an aggregation each row is still one row of the clause before,
                // so a variable that the filter reads is carried as a hidden column
                let mut extra = Vec::new();
                if !aggregating && !distinct {
                    for (name, &v) in &old {
                        if !self.scope.contains_key(name) && !self.vars[v].hidden {
                            let kind = self.carry(&Expr::Var(v));
                            let h = self.push(name, kind, true);
                            self.vars[h].vector = self.vars[v].vector;
                            self.vars[h].open_key = self.vars[v].open_key;
                            self.vars[h].stored = self.vars[v].stored;
                            if self.dynamic_vars.contains(&v) {
                                self.dynamic_vars.insert(h);
                            }
                            if self.dated_vars.contains(&v) {
                                self.dated_vars.insert(h);
                            }
                            if let Some(shape) = self.shapes.get(&v).cloned() {
                                self.shapes.insert(h, shape);
                            }
                            if self.entity_vars.contains(&v) {
                                self.entity_vars.insert(h);
                                if let Some(value) = self.path_values.get(&v).cloned() {
                                    self.path_values.insert(h, value);
                                }
                            }
                            self.scope.insert(name.clone(), h);
                            extra.push((v, h, name.clone()));
                        }
                    }
                }
                let f = self.expr(w, false)?;
                self.predicate(&f, w.span)?;
                for (v, h, name) in extra {
                    self.scope.remove(&name);
                    if mentions(&f, h) {
                        items.push(Item {
                            expr: Expr::Var(v),
                            name,
                            var: h,
                            aggregate: false,
                        });
                    }
                }
                Some(f)
            }
        };
        let projection = Projection {
            unwound_entity: unwound_to.map(|at| items[at].var),
            items,
            distinct,
            aggregating,
            order_by,
            skip,
            limit,
            filter,
            last,
        };
        Ok((projection, unwound_to.is_some()))
    }

    /// A list literal, or a variable that holds one, whose elements mix types where one of them
    /// is a boolean, list, or map: its elements cannot come out of SQL as what they are.
    fn mixed(&self, e: &Expr) -> bool {
        match e {
            Expr::Var(v) => self.mixed_vars.contains(v),
            // a list parameter that mixes booleans, lists, or maps with other values
            Expr::Param(_, Type::List(t)) => **t == Type::Json,
            Expr::List(xs) => {
                let mut ts: Vec<Type> = xs
                    .iter()
                    .map(|x| type_of(self.m, &self.vars, x))
                    .filter(|t| *t != Type::Null)
                    .collect();
                drop_empty_lists(&mut ts, |t| Some(t));
                let odd =
                    |t: &Type| matches!(t, Type::Boolean | Type::List(_) | Type::Map | Type::Json);
                ts.iter().any(|t| *t != ts[0]) && ts.iter().any(odd)
            }
            _ => false,
        }
    }

    /// The kind of the variable that a projected expression defines.
    fn carry(&mut self, expr: &Expr) -> VarKind {
        match expr {
            Expr::Var(v) => match self.vars[*v].kind.clone() {
                VarKind::Relationship {
                    sources,
                    start,
                    end,
                } => VarKind::Relationship {
                    sources,
                    start: start.map(|s| self.copy(s)),
                    end: end.map(|s| self.copy(s)),
                },
                k => k,
            },
            e => VarKind::Value(type_of(self.m, &self.vars, e)),
        }
    }

    fn ambiguous(&self, what: &str, span: Span) -> Error {
        self.semantic(
            "SyntaxError",
            Message::with_fix(format!("AmbiguousAggregationExpression: {what} reads a value next to an aggregation that is not a grouping key; "), "project it as a variable or property"),
            span,
        )
    }

    /// Whether the value of `e` is, or may hold, a node or a relationship.
    fn carries_entity(&self, e: &Expr) -> bool {
        let inside = |e: &Expr| self.carries_entity(e);
        match e {
            Expr::Call(Func::PathList, _) => true,
            Expr::Var(v) => {
                matches!(
                    self.vars[*v].kind,
                    VarKind::Node { .. } | VarKind::Relationship { .. }
                ) || self.entity_vars.contains(v)
            }
            Expr::List(xs) => xs.iter().any(inside),
            Expr::Map(entries) | Expr::MapProjection(_, _, entries) => {
                entries.iter().any(|(_, v)| inside(v))
            }
            Expr::Case(_, branches, otherwise) => {
                branches.iter().any(|(_, v)| inside(v)) || otherwise.as_deref().is_some_and(inside)
            }
            Expr::Call(Func::Coalesce | Func::Head | Func::Last | Func::Apoc(_), args) => {
                args.iter().any(inside)
            }
            Expr::Agg(Agg::Collect | Agg::Min | Agg::Max, _, Some(x)) => inside(x),
            Expr::Index(base, _) | Expr::Field(base, _) => inside(base),
            Expr::Comprehension(_, _, _, item) => inside(item),
            Expr::Binary(BinaryOp::Add, a, b) => inside(a) || inside(b),
            _ => false,
        }
    }

    /// Follow the selected field or element even through WITH and UNWIND.
    /// Keep a conservative answer when several origins are possible.
    fn path_value(&self, e: &Expr) -> Option<PathValue> {
        use PathValue as P;
        if self.no_path_lists() {
            return None;
        }
        let value = |x: &Expr| self.path_value(x);
        match e {
            Expr::Call(Func::PathList, _) => Some(P::Entity.list()),
            Expr::Var(v) => self.path_values.get(v).cloned(),
            Expr::Field(base, key) => value(base)?.select(Some(key)),
            Expr::Index(base, i) => value(base)?.select(match &**i {
                Expr::Str(k) => Some(k),
                _ => None,
            }),
            Expr::Map(entries) | Expr::MapProjection(_, _, entries) => {
                let mut fields = BTreeMap::new();
                for (key, x) in entries {
                    if let Some(origin) = value(x) {
                        fields.insert(key.clone(), origin);
                    } else {
                        fields.remove(key);
                    }
                }
                (!fields.is_empty()).then(|| P::Map(std::rc::Rc::new(fields)))
            }
            Expr::Comprehension(_, _, _, x) | Expr::Agg(Agg::Collect, _, Some(x)) => {
                Some(value(x)?.list())
            }
            Expr::List(xs) => xs.iter().filter_map(value).reduce(P::merge).map(P::list),
            Expr::Call(Func::Head | Func::Last, args) => value(args.first()?)?.select(None),
            Expr::Agg(Agg::Min | Agg::Max, _, Some(x)) => value(x),
            Expr::Case(_, branches, otherwise) => branches
                .iter()
                .map(|(_, x)| x)
                .chain(otherwise.as_deref())
                .filter_map(value)
                .reduce(P::merge),
            Expr::Call(Func::Coalesce, args) => args.iter().filter_map(value).reduce(P::merge),
            // an APOC function moves values from one level to another: the shape is not followed
            Expr::Call(Func::Apoc(_), args) => args
                .iter()
                .filter_map(value)
                .reduce(P::merge)
                .map(|_| P::Mixed),
            Expr::Binary(BinaryOp::Add, a, b) => {
                [a, b].into_iter().filter_map(|x| value(x)).reduce(P::merge)
            }
            _ => None,
        }
    }

    fn copy(&mut self, v: VarId) -> VarId {
        let var = self.vars[v].clone();
        self.vars.push(var);
        self.vars.len() - 1
    }

    fn exprs(&mut self, es: &[ast::Expr], agg: bool) -> Result<Vec<Expr>, Error> {
        es.iter().map(|e| self.expr(e, agg)).collect()
    }

    fn boxed(&mut self, e: &ast::Expr, agg: bool) -> Result<Box<Expr>, Error> {
        Ok(Box::new(self.expr(e, agg)?))
    }

    fn expr(&mut self, e: &ast::Expr, agg: bool) -> Result<Expr, Error> {
        let presence = std::mem::take(&mut self.presence);
        let found = self.any_expr(e, agg)?;
        if !presence {
            self.choice(&found, e.span)?;
        }
        Ok(found)
    }

    /// A matched node that `coalesce()` or `CASE` picks is its key to SQL: a property read from it is null,
    /// and a result, an element of a list, or an operand is the key. Only whether it is null is right, so
    /// `IS NULL` and `count()` take it. A node out of a list is the node, but beside a value of another type
    /// its JSON text would be the answer.
    fn choice(&self, e: &Expr, span: Span) -> Result<(), Error> {
        let from = picked(e);
        let key = |x: &&Expr| matches!(x, Expr::Var(v) if !matches!(self.vars[*v].kind, VarKind::Value(_)));
        let entity = |x: &&Expr| {
            matches!(
                type_of(self.m, &self.vars, x),
                Type::Node | Type::Relationship
            )
        };
        if from.iter().any(key)
            || (from.iter().any(entity) && type_of(self.m, &self.vars, e) == Type::Any)
        {
            return Err(self.refuse("read.with", span, CHOICE_FIX));
        }
        Ok(())
    }

    /// Whether no two different nodes that `e` picks from can have equal keys: they are one variable, or all
    /// of one table.
    fn keys_apart(&self, e: &Expr) -> bool {
        let from = picked(e);
        let source = |x: &Expr| match x {
            Expr::Var(v) => match &self.vars[*v].kind {
                VarKind::Node { labels } if labels.len() == 1 => Some((true, labels[0])),
                VarKind::Relationship { sources, .. } if sources.len() == 1 => {
                    Some((false, sources[0]))
                }
                _ => None,
            },
            _ => None,
        };
        from.windows(2)
            .all(|w| w[0] == w[1] || (source(w[0]).is_some() && source(w[0]) == source(w[1])))
    }

    fn any_expr(&mut self, e: &ast::Expr, agg: bool) -> Result<Expr, Error> {
        use ast::ExprKind as K;
        Ok(match &e.kind {
            K::Null => Expr::Null,
            K::Bool(b) => Expr::Bool(*b),
            K::Integer(i) => Expr::Int(*i),
            K::Float(f) => Expr::Float(*f),
            K::String(s) => Expr::Str(s.clone()),
            K::List(items) => Expr::List(self.exprs(items, agg)?),
            K::Map(entries) => {
                let mut out = Vec::new();
                for (k, v) in entries {
                    out.push((k.text.clone(), self.expr(v, agg)?));
                }
                Expr::Map(out)
            }
            K::Parameter(name) => {
                self.params.insert(name.clone());
                let t = self.param_types.get(name).cloned().unwrap_or(Type::Any);
                if t == Type::MixedTemporalList {
                    return Err(self.refuse(
                        "read.temporal",
                        e.span,
                        "use UNWIND to read the dates and datetimes, or pass values of one type",
                    ));
                }
                Expr::Param(name.clone(), t)
            }
            K::Variable(name) => {
                let v = self.lookup(name, e.span)?;
                if self.vars[v].path {
                    return Err(self.refuse("read.named_path", e.span, PATH_FIX));
                }
                Expr::Var(v)
            }
            // a part of `duration.between(a, b)` and its kin
            K::Property(base, key) if measure_of(base).is_some() => {
                let (measure, a, b) = measure_of(base).expect("tested above");
                if !crate::temporal::DURATION_PARTS.contains(&key.text.as_str()) {
                    return Err(self.refuse_with(
                        "read.temporal",
                        key.span,
                        format!(
                            "read one of the parts of a duration: {}",
                            crate::temporal::DURATION_PARTS.join(", ")
                        ),
                    ));
                }
                let (x, y) = (self.expr(a, agg)?, self.expr(b, agg)?);
                let (a, b) = (self.moment(x, a.span)?, self.moment(y, b.span)?);
                Expr::Call(
                    Func::DurationPart,
                    vec![Expr::Str(measure.into()), a, b, Expr::Str(key.text.clone())],
                )
            }
            K::Quantifier {
                kind,
                variable,
                list,
                predicate,
            } => {
                let list = self.expr(list, false)?;
                let var = self.element_var(&list, variable, "a quantifier", e.span)?;
                let predicate = self.with_element(variable, var, |r| r.expr(predicate, false))?;
                self.element_predicate(&predicate, "a quantifier", e.span)?;
                Expr::Quant(*kind, var, Box::new(list), Box::new(predicate))
            }
            K::ListComprehension {
                variable,
                list,
                predicate,
                projection,
            } => {
                let list = self.expr(list, false).map_err(|err| match err {
                    // the list is read inside a subquery of its own, where SQL has no aggregate
                    Error::Semantic(s) if *s.message == *NO_AGGREGATE => self.refuse(
                        "read.list_comprehension",
                        e.span,
                        "collect in a WITH first, as in WITH collect(n) AS ns RETURN [x IN ns | x.name]",
                    ),
                    err => err,
                })?;
                let var = self.element_var(&list, variable, "a list comprehension", e.span)?;
                let (predicate, item) = self.with_element(variable, var, |r| {
                    let p = predicate.as_deref().map(|p| r.expr(p, false)).transpose()?;
                    let item = match projection {
                        Some(x) => r.expr(x, false)?,
                        None => Expr::Var(var),
                    };
                    Ok((p, item))
                })?;
                if let Some(p) = &predicate {
                    self.element_predicate(p, "a list comprehension", e.span)?;
                }
                let t = type_of(self.m, &self.vars, &item);
                if matches!(t, Type::Bytes | Type::Vector) {
                    return Err(self.refuse(
                        "read.list_comprehension",
                        e.span,
                        "a list holds no bytes or vectors here: return them in a column of their own, one row each with UNWIND",
                    ));
                }
                if !t.is_temporal()
                    && !t.element().is_temporal()
                    && t != Type::Map
                    && self.dated(&item).0
                {
                    return Err(self.refuse(
                        "read.list_comprehension",
                        e.span,
                        "make every element a date, or every element a datetime, as in date(x)",
                    ));
                }
                Expr::Comprehension(var, Box::new(list), predicate.map(Box::new), Box::new(item))
            }
            K::Property(base, key) => match self.expr(base, agg)? {
                Expr::Var(v) if !matches!(self.vars[v].kind, VarKind::Value(_)) => {
                    self.property(v, &key.text)
                }
                b => {
                    // Neo4j's TypeError (InvalidArgumentType): a key of a value that is no map
                    let t = type_of(self.m, &self.vars, &b);
                    if matches!(
                        t,
                        Type::Boolean
                            | Type::Integer
                            | Type::Float
                            | Type::String
                            | Type::Bytes
                            | Type::List(_)
                    ) {
                        return Err(self.semantic(
                            "TypeError",
                            format!("InvalidArgumentType: property `{}` of a {t:?}", key.text),
                            e.span,
                        ));
                    }
                    // a date on some rows and a datetime on others has the parts of a date too
                    let (temporal, other) = match t {
                        Type::Any => self.dated(&b),
                        _ => (t.is_temporal(), false),
                    };
                    let date_part = crate::temporal::DATE_PARTS.contains(&key.text.as_str());
                    // A mixed list normally leaves the key ambiguous. At a known end of a
                    // literal, only a map literal or a known temporal type settles the question.
                    // Keep the entire list in the plan so all its elements still evaluate.
                    let (temporal, other) = if temporal && other && date_part {
                        match literal_list_end(&b) {
                            Some((Expr::Map(_), _))
                                if key_type(self.m, &self.vars, &b, &key.text) != Type::Any =>
                            {
                                (false, true)
                            }
                            Some((x, _))
                                if type_of(self.m, &self.vars, x).is_temporal()
                                    && !self.carries_dynamic(x) =>
                            {
                                (true, false)
                            }
                            _ => (temporal, other),
                        }
                    } else {
                        (temporal, other)
                    };
                    // where each value that CASE or coalesce() picks from is a date or a map of
                    // literals, the key is read from each as what it is
                    if temporal
                        && other
                        && date_part
                        && let Some(read) = self.key_of_each(&b, &key.text)
                    {
                        return Ok(read);
                    }
                    // another key of a value that may be a map is read from the map
                    if temporal && (date_part || !other) {
                        if other {
                            return Err(self.refuse(
                                "read.temporal",
                                e.span,
                                "read a part of a value that is a date or a datetime on every row: give coalesce(), CASE, and lists only dates and datetimes",
                            ));
                        }
                        if !date_part {
                            return Err(self.refuse(
                                "read.temporal",
                                e.span,
                                "of the parts of a date or datetime, read .year, .month, or .day",
                            ));
                        }
                        let part = Expr::Str(key.text.clone());
                        return Ok(Expr::Call(Func::DatePart, vec![b, part]));
                    }
                    Expr::Field(Box::new(b), key.text.clone())
                }
            },
            K::Index(base, index) => match (self.expr(base, agg)?, self.expr(index, agg)?) {
                // `n['name']` of a node or relationship is `n.name`: as a value's subscript it
                // would read the key of the variable, and give null
                (Expr::Var(v), Expr::Str(key))
                    if !matches!(self.vars[v].kind, VarKind::Value(_)) =>
                {
                    self.property(v, &key)
                }
                (b, i) => Expr::Index(Box::new(b), Box::new(i)),
            },
            K::Unary(op, x) => {
                let x = self.boxed(x, agg)?;
                if matches!(op, UnaryOp::Not) {
                    self.boolean_operand(&x, e.span)?;
                } else {
                    let t = type_of(self.m, &self.vars, &x);
                    if not_number(&t) {
                        return Err(self.type_error(
                            "unary - and + take a number",
                            &t,
                            "convert it with toInteger() or toFloat()",
                            e.span,
                        ));
                    }
                }
                Expr::Unary(*op, x)
            }
            K::Binary(ast::BinaryOp::Add, a, b) if duration_of(b).is_some() => {
                self.shift(a, duration_of(b).expect("tested above"), 1, agg)?
            }
            K::Binary(ast::BinaryOp::Add, a, b) if duration_of(a).is_some() => {
                self.shift(b, duration_of(a).expect("tested above"), 1, agg)?
            }
            K::Binary(ast::BinaryOp::Subtract, a, b) if duration_of(b).is_some() => {
                self.shift(a, duration_of(b).expect("tested above"), -1, agg)?
            }
            K::Binary(op, a, b) => {
                let (a, b) = (self.boxed(a, agg)?, self.boxed(b, agg)?);
                self.check_binary(*op, &a, &b, e.span)?;
                fold_equality(*op, &a, &b).unwrap_or(Expr::Binary(*op, a, b))
            }
            K::IsNull { negated, operand } => {
                // a path is null when its OPTIONAL MATCH found none, as its length is
                let path = match &operand.kind {
                    K::Variable(n) => self.scope.get(n).copied().filter(|&v| self.vars[v].path),
                    _ => None,
                };
                let x = match path {
                    Some(v) => Box::new(Expr::Var(v)),
                    None => {
                        self.presence = true;
                        self.boxed(operand, agg)?
                    }
                };
                Expr::IsNull(*negated, x)
            }
            K::Function {
                name,
                distinct,
                arguments,
            } => self.function(name, *distinct, arguments, agg, e.span)?,
            K::CountStar => {
                if !agg {
                    return Err(self.no_aggregate(e.span));
                }
                Expr::Agg(Agg::Count, false, None)
            }
            K::Case {
                subject,
                branches,
                otherwise,
            } => {
                let subject = subject.as_ref().map(|s| self.boxed(s, agg)).transpose()?;
                let st = subject.as_ref().map(|s| type_of(self.m, &self.vars, s));
                let mut bs = Vec::new();
                for (w, t) in branches {
                    let (w, t) = (self.expr(w, agg)?, self.expr(t, agg)?);
                    // Cypher's `CASE x WHEN y` is `x = y`, never true across types, where SQL
                    // finds true equal to 1
                    if st
                        .as_ref()
                        .is_some_and(|s| s.disjoint(&type_of(self.m, &self.vars, &w)))
                    {
                        continue;
                    }
                    if let Some(s) = &subject {
                        self.path_comparison(BinaryOp::Eq, s, &w, e.span)?;
                    }
                    bs.push((w, t));
                }
                let otherwise = otherwise.as_ref().map(|o| self.boxed(o, agg)).transpose()?;
                if subject.is_some() && bs.is_empty() {
                    return Ok(otherwise.map_or(Expr::Null, |o| *o));
                }
                // nodes are compared as `=` compares them: their keys alone can be those of two tables
                if let (Some(s), Some(Type::Node | Type::Relationship)) = (&subject, st) {
                    let eq = BinaryOp::Eq;
                    let bs = bs.into_iter().map(|(w, t)| {
                        let w = Box::new(w);
                        let same = fold_equality(eq, s, &w)
                            .unwrap_or_else(|| Expr::Binary(eq, s.clone(), w));
                        (same, t)
                    });
                    return Ok(Expr::Case(None, bs.collect(), otherwise));
                }
                Expr::Case(subject, bs, otherwise)
            }
            K::Pattern(p) => self.braces(std::slice::from_ref(&**p), None, true)?,
            K::Subquery {
                count,
                patterns,
                where_clause,
            } => {
                let found = self.braces(patterns, where_clause.as_deref(), false)?;
                if *count {
                    Expr::Call(Func::CountMatches, vec![found])
                } else {
                    found
                }
            }
            K::MapProjection { base, items } => {
                let v = self.lookup(&base.text, base.span)?;
                if matches!(self.vars[v].kind, VarKind::Value(_)) {
                    return Err(self.refuse(
                        "read.map_list",
                        base.span,
                        "project a node or relationship, or build the map with {key: value}",
                    ));
                }
                let mut all = false;
                let mut entries = Vec::new();
                for it in items {
                    match it {
                        ast::MapProjectionItem::AllProperties => all = true,
                        ast::MapProjectionItem::Property(k) => {
                            let p = self.property(v, &k.text);
                            entries.push((k.text.clone(), p));
                        }
                        ast::MapProjectionItem::Entry(k, x) => {
                            entries.push((k.text.clone(), self.expr(x, agg)?))
                        }
                        ast::MapProjectionItem::Variable(n) => {
                            entries.push((n.text.clone(), Expr::Var(self.lookup(&n.text, n.span)?)))
                        }
                    }
                }
                Expr::MapProjection(v, all, entries)
            }
        })
    }

    /// `AND`, `OR`, `XOR`, and `NOT` take booleans: an operand whose type is known to be another
    /// is Neo4j's compile-time SyntaxError (InvalidArgumentType), where SQL would read it as 0 or 1.
    fn boolean_operand(&self, x: &Expr, span: Span) -> Result<(), Error> {
        let t = type_of(self.m, &self.vars, x);
        if matches!(t, Type::Null | Type::Boolean | Type::Any | Type::Json) {
            return Ok(());
        }
        Err(self.semantic(
            "SyntaxError",
            format!("InvalidArgumentType: a boolean operator takes booleans, not a {t:?}"),
            span,
        ))
    }

    /// The predicate of a `WHERE` takes a boolean: a number or a string there is Neo4j's
    /// `TypeError` ("Don't know how to treat that as a predicate"), where SQLite would take a
    /// number other than 0 as true.
    fn predicate(&self, x: &Expr, span: Span) -> Result<(), Error> {
        let t = type_of(self.m, &self.vars, x);
        if matches!(t, Type::Integer | Type::Float | Type::String) || t.is_temporal() {
            return Err(self.type_error(
                "WHERE takes a boolean",
                &t,
                "compare the value, as in WHERE x IS NOT NULL or WHERE x <> 0",
                span,
            ));
        }
        Ok(())
    }

    /// An operand whose type the mapping or the query gives and that the operator or function
    /// never takes. Neo4j raises `TypeError` when it meets such a value, where SQLite reads text
    /// as 0 and a number as text; it is raised when compiling, since every value of that type
    /// would raise it, so the message names the conversion that makes the statement run.
    fn type_error(&self, what: &str, t: &Type, fix: &str, span: Span) -> Error {
        let why = format!("{what}, not a {t:?}: ");
        self.semantic("TypeError", Message::with_fix(why, fix), span)
    }

    fn no_aggregate(&self, span: Span) -> Error {
        self.semantic("SyntaxError", NO_AGGREGATE, span)
    }

    /// The variable of the elements of `list`, a hidden value variable that is not yet in scope.
    fn element_var(
        &mut self,
        list: &Expr,
        variable: &ast::Name,
        what: &str,
        span: Span,
    ) -> Result<VarId, Error> {
        let lt = type_of(self.m, &self.vars, list);
        if !matches!(lt, Type::List(_) | Type::Json | Type::Null | Type::Any) {
            return Err(self.semantic(
                "SyntaxError",
                format!("Type mismatch: the list of {what} cannot be a {lt:?}"),
                span,
            ));
        }
        if self.mixed(list) {
            return Err(self.refuse(
                if what == "a quantifier" { "read.quantifier" } else { "read.list_comprehension" },
                span,
                "read a list whose elements are all lists, all maps, all booleans, or none of these: SQL would read its booleans as 0 and 1 and its lists and maps as text",
            ));
        }
        Ok(self.push_element(&variable.text, list, lt.element(), true))
    }

    /// A value variable of the type `t` for the elements of `list`, of `UNWIND` or of the
    /// brackets of a list.
    fn push_element(&mut self, name: &str, list: &Expr, t: Type, hidden: bool) -> VarId {
        // an element of a list of several types (`Json` in a list inside a parameter) brings its
        // JSON type along; the elements of an empty list written out are none
        let open =
            matches!(t, Type::Any | Type::Json) && !matches!(list, Expr::List(xs) if xs.is_empty());
        let var = self.push(name, VarKind::Value(t), hidden);
        self.vars[var].open_key = open;
        self.vars[var].stored = stored(self.m, &self.vars, list);
        if self.carries_dynamic(list) {
            self.dynamic_vars.insert(var);
        }
        if self.dated(list) == (true, false) {
            self.dated_vars.insert(var);
        }
        // an element of a list of dates beside other values is one or the other, row by row
        if !element_of(type_of(self.m, &self.vars, list)).is_temporal() && self.bare_date(list) {
            self.bare_vars.insert(var);
        }
        if self.carries_entity(list) {
            self.entity_vars.insert(var);
            if let Some(item) = self.path_value(list).and_then(|v| v.select(None)) {
                self.path_values.insert(var, item);
            }
        }
        var
    }

    /// `read` with the element variable in scope under its name, which hides an outer one.
    fn with_element<T>(
        &mut self,
        variable: &ast::Name,
        var: VarId,
        read: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let outer = self.scope.insert(variable.text.clone(), var);
        let out = read(self);
        match outer {
            Some(o) => self.scope.insert(variable.text.clone(), o),
            None => self.scope.remove(&variable.text),
        };
        out
    }

    fn element_predicate(&self, p: &Expr, what: &str, span: Span) -> Result<(), Error> {
        let t = type_of(self.m, &self.vars, p);
        if !matches!(t, Type::Boolean | Type::Null | Type::Any) {
            return Err(self.semantic(
                "SyntaxError",
                format!("Type mismatch: the predicate of {what} is a {t:?}, not a Boolean"),
                span,
            ));
        }
        Ok(())
    }

    /// Only direct membership has both the pattern binding and the original
    /// path steps. Property maps alone cannot prove two entities are identical.
    fn path_comparison(&self, op: BinaryOp, a: &Expr, b: &Expr, span: Span) -> Result<(), Error> {
        if self.no_path_lists() || matches!(a, Expr::Null) || matches!(b, Expr::Null) {
            return Ok(());
        }
        if op == BinaryOp::In
            && matches!(b, Expr::Call(Func::PathList, args) if matches!(args[1], Expr::List(_)))
            && matches!(a, Expr::Var(v) if !matches!(self.vars[*v].kind, VarKind::Value(_)))
        {
            return Ok(());
        }
        if self.path_value(a).is_some() || self.path_value(b).is_some() {
            return Err(self.refuse("read.named_path", span,
                "compare unique key properties or test membership directly on a path with each step written out"));
        }
        Ok(())
    }

    /// refused (the dialects order mixed types differently), and integer division by a literal
    /// zero is the error Neo4j raises.
    fn check_binary(&self, op: BinaryOp, a: &Expr, b: &Expr, span: Span) -> Result<(), Error> {
        use BinaryOp as B;
        if matches!(op, B::Eq | B::Ne | B::In | B::Lt | B::Le | B::Gt | B::Ge) {
            self.path_comparison(op, a, b, span)?;
        }
        let (ta, tb) = (
            type_of(self.m, &self.vars, a),
            type_of(self.m, &self.vars, b),
        );
        let container = |t: &Type| matches!(t, Type::List(_) | Type::Map | Type::Json);
        let text = |t: &Type| matches!(t, Type::String | Type::Null | Type::Any);
        match op {
            B::And | B::Or | B::Xor => {
                self.boolean_operand(a, span)?;
                self.boolean_operand(b, span)
            }
            B::In if !matches!(tb, Type::Null | Type::Any | Type::Json | Type::List(_)) => {
                Err(self.semantic(
                    "SyntaxError",
                    format!("InvalidArgumentType: IN takes a list on its right, not a {tb:?}"),
                    span,
                ))
            }
            B::Lt | B::Le | B::Gt | B::Ge if container(&ta) || container(&tb) => Err(self.refuse(
                "read.where",
                span,
                "order lists and maps element by element, as in a[0] < b[0]: SQL would compare their JSON text",
            )),
            B::Eq | B::Ne
                if (container(&ta) || container(&tb))
                    && !(constant(a) && constant(b))
                    && (nested_null(a) || nested_null(b)) =>
            {
                Err(self.refuse(
                    "read.map_list",
                    span,
                    "compare lists and maps that hold no null, or test the elements one by one: SQL would compare their JSON text",
                ))
            }
            B::StartsWith | B::EndsWith | B::Contains if !text(&ta) || !text(&tb) => {
                Err(self.refuse(
                    "read.where.string",
                    span,
                    "pass strings on both sides, converting with toString(): Cypher gives null for other types",
                ))
            }
            B::Divide | B::Modulo
                if matches!(b, Expr::Float(f) if *f == 0.0)
                    || (matches!(b, Expr::Int(0)) && ta == Type::Float) =>
            {
                Err(self.refuse(
                    "read.functions.scalar",
                    span,
                    "guard the divisor, as in CASE WHEN d = 0 THEN null ELSE x / d END: SQLite gives null where Cypher gives NaN or Infinity",
                ))
            }
            B::Lt | B::Le | B::Gt | B::Ge
                if ta.disjoint(&tb) && (ta.is_temporal() || tb.is_temporal()) =>
            {
                Err(self.refuse(
                    "read.where",
                    span,
                    "compare a date with a date and a datetime with a datetime: write the date in the statement, as datetime('2026-03-01T00:00:00Z') or date('2026-03-01'), or pass a date or datetime parameter value, not text; a datetime property takes a datetime with an offset, a localdatetime property one without",
                ))
            }
            B::Lt | B::Le | B::Gt | B::Ge if ta.disjoint(&tb) => Err(self.refuse(
                "read.where",
                span,
                "compare values of one type: convert one side with toInteger(), toFloat() or toString()",
            )),
            B::Divide | B::Modulo
                if matches!(b, Expr::Int(0)) && ta != Type::Float && ta != Type::Null =>
            {
                Err(self.semantic(
                    "ArithmeticError",
                    "/ by zero",
                    span,
                ))
            }
            B::Power if !matches!(b, Expr::Int(0..=16)) => Err(self.refuse(
                "read.functions.scalar",
                span,
                "use a literal integer exponent from 0 to 16, or compute the power in the host",
            )),
            B::Subtract | B::Multiply | B::Divide | B::Modulo | B::Power
                if not_number(&ta) || not_number(&tb) =>
            {
                let t = if not_number(&ta) { &ta } else { &tb };
                Err(self.type_error(
                    "-, *, /, % and ^ take numbers",
                    t,
                    if t.is_temporal() {
                        "add or subtract a duration(), or take a part of duration.between()"
                    } else {
                        "convert the operand with toInteger() or toFloat()"
                    },
                    span,
                ))
            }
            // a boolean is added to a text (as 'true') or a list, and to nothing else
            B::Add
                if (ta == Type::Boolean
                    && !matches!(tb, Type::String | Type::Null | Type::List(_) | Type::Json | Type::Any))
                    || (tb == Type::Boolean
                        && !matches!(ta, Type::String | Type::Null | Type::List(_) | Type::Json | Type::Any)) =>
            {
                Err(self.semantic(
                    "SyntaxError",
                    Message::with_fix("Type mismatch: a boolean is added only to a string or a list: ", "write it as text with toString()"),
                    span,
                ))
            }
            B::Add
                if (ta.is_temporal() && !matches!(tb, Type::Null | Type::List(_) | Type::Json))
                    || (tb.is_temporal()
                        && !matches!(ta, Type::Null | Type::List(_) | Type::Json)) =>
            {
                let t = if ta.is_temporal() { &ta } else { &tb };
                Err(self.type_error(
                    "+ does not add to a date or a datetime here",
                    t,
                    "add a duration(), as in date() + duration({days: 7})",
                    span,
                ))
            }
            B::Add | B::Subtract | B::Multiply | B::Divide | B::Modulo
                if ta.is_json() || tb.is_json() =>
            {
                let fix = if ta == Type::Json || tb == Type::Json {
                    "build the list in the host, or collect() the values (for numbers in a column declared JSON, declare the column REAL or INTEGER)"
                } else {
                    "build the list in the host, or collect() the values"
                };
                Err(self.refuse("read.map_list", span, fix))
            }
            _ => Ok(()),
        }
    }

    /// `floor`, `round`, `substring`, `replace`, `split`, and `keys`: SQLite has the same or a
    /// near function, but treats some arguments differently from Cypher (a string in `floor`, a
    /// negative start in `substr`, an empty search text in `replace`). An argument that SQLite
    /// could give another answer for is refused with the fix, so only arguments whose type the
    /// mapping or the query gives, and literal positions and search texts, compile. `None` for
    /// any other name.
    fn checked_function(
        &mut self,
        name: &ast::Name,
        lower: &str,
        args: &[ast::Expr],
        agg: bool,
        span: Span,
    ) -> Result<Option<Expr>, Error> {
        let f = match lower {
            "floor" => Func::Floor,
            "round" => Func::Round,
            "substring" => Func::Substring,
            "replace" => Func::Replace,
            "split" => Func::Split,
            "keys" => Func::Keys,
            _ => return Ok(None),
        };
        match f {
            Func::Round if (2..=3).contains(&args.len()) => {
                return Err(self.refuse("read.functions.scalar", span, ROUND_FIX));
            }
            Func::Substring if args.len() == 2 => {}
            Func::Substring | Func::Replace => self.arity(name, args, 3, span)?,
            Func::Split => self.arity(name, args, 2, span)?,
            _ => self.arity(name, args, 1, span)?,
        }
        let args = self.exprs(args, agg)?;
        let ty = |i: usize| type_of(self.m, &self.vars, &args[i]);
        let text = |i: usize| matches!(ty(i), Type::String | Type::Null);
        let literal = |i: usize| matches!(&args[i], Expr::Str(s) if !s.is_empty());
        let (ok, feature, fix) = match f {
            Func::Floor | Func::Round => (
                matches!(ty(0), Type::Integer | Type::Float | Type::Null),
                "read.functions.scalar",
                NUMBER_FIX,
            ),
            Func::Substring => (
                text(0)
                    && args[1..]
                        .iter()
                        .all(|a| matches!(a, Expr::Int(n) if *n >= 0)),
                "read.functions.scalar",
                SUBSTRING_FIX,
            ),
            Func::Replace => (
                text(0) && literal(1) && text(2),
                "read.functions.scalar",
                REPLACE_FIX,
            ),
            Func::Split => (text(0) && literal(1), "read.functions.scalar", SPLIT_FIX),
            _ => (
                matches!(
                    ty(0),
                    Type::Map | Type::Node | Type::Relationship | Type::Null
                ),
                "read.functions.graph",
                KEYS_FIX,
            ),
        };
        if !ok {
            return Err(self.refuse(feature, span, fix));
        }
        Ok(Some(Expr::Call(f, args)))
    }

    fn arity(
        &self,
        name: &ast::Name,
        args: &[ast::Expr],
        n: usize,
        span: Span,
    ) -> Result<(), Error> {
        if args.len() == n {
            Ok(())
        } else {
            Err(self.semantic(
                "SyntaxError",
                format!("{} takes {n} argument(s), not {}", name.text, args.len()),
                span,
            ))
        }
    }

    /// Whether `e`, or an element of it, can be a date or a datetime, and whether it can be
    /// something else that is not null.
    fn dated(&self, e: &Expr) -> (bool, bool) {
        self.entry(e).dated
    }

    /// [`Resolver::dated`] of what is not a map, or a key or a subscript of one.
    fn dated_here(&self, e: &Expr) -> (bool, bool) {
        fn any<'a>(of: impl Iterator<Item = (bool, bool)> + 'a) -> (bool, bool) {
            of.fold((false, false), |a, b| (a.0 || b.0, a.1 || b.1))
        }
        let of_type = |t: Type| match t {
            Type::Null => (false, false),
            t => (t.is_temporal(), !t.is_temporal()),
        };
        match e {
            Expr::List(xs) | Expr::Call(Func::Coalesce | Func::Head | Func::Last, xs) => {
                any(xs.iter().map(|x| self.dated(x)))
            }
            Expr::Agg(Agg::Min | Agg::Max | Agg::Collect, _, Some(x)) => self.dated(x),
            Expr::Case(_, branches, otherwise) => any(branches
                .iter()
                .map(|(_, then)| then)
                .chain(otherwise.as_deref())
                .map(|x| self.dated(x))),
            Expr::Var(v) if self.dated_vars.contains(v) => (true, false),
            Expr::Comprehension(_, _, _, item) => self.dated(item),
            // a property may have another type on each table that the variable can be on
            Expr::Prop(v, name) => {
                let sources: Vec<&Vec<crate::mapping::Property>> = match &self.vars[*v].kind {
                    VarKind::Node { labels } => labels
                        .iter()
                        .map(|&i| &self.m.nodes[i].properties)
                        .collect(),
                    VarKind::Relationship { sources, .. } => sources
                        .iter()
                        .map(|&i| &self.m.relationships[i].properties)
                        .collect(),
                    VarKind::Value(_) => Vec::new(),
                };
                let mut found = sources
                    .into_iter()
                    .flatten()
                    .filter(|p| p.name == *name)
                    .map(|p| of_type(Type::of(p.value_type)))
                    .peekable();
                match found.peek() {
                    Some(_) => any(found),
                    None => of_type(type_of(self.m, &self.vars, e)),
                }
            }
            _ => match type_of(self.m, &self.vars, e) {
                Type::MixedTemporalList => (true, false),
                Type::List(element) => of_type(*element),
                t => of_type(t),
            },
        }
    }

    /// What is known of `e`, and of its entries where it is a map in the statement, an entry
    /// of one, or a variable that was given one. Each part of `e` is looked at once: a second
    /// look at each step of a chain of keys would take `2^n` steps.
    fn entry(&self, e: &Expr) -> Entry {
        let plain = |dated| Entry { dated, map: None };
        let of_base = |base: &Expr, key: &str| {
            let base = self.entry(base);
            match base.map {
                // a key that the map does not have is null
                Some(map) => Ok(map.get(key).cloned().unwrap_or_default()),
                None => Err(base.dated),
            }
        };
        match e {
            Expr::Map(entries) => {
                let mut known = BTreeMap::new();
                for (key, x) in entries {
                    let entry = self.entry(x);
                    // of a repeated key SQL reads the first value and Cypher means the last, so
                    // nothing is told of it: it is read as it is
                    if known.insert(key.clone(), entry).is_some() {
                        known.insert(key.clone(), plain((false, true)));
                    }
                }
                Entry {
                    dated: (false, true),
                    map: Some(Rc::new(known)),
                }
            }
            Expr::Var(v) => Entry {
                dated: self.dated_here(e),
                map: self.shapes.get(v).cloned(),
            },
            Expr::Field(base, key) => {
                of_base(base, key).unwrap_or_else(|_| plain(self.dated_here(e)))
            }
            Expr::Index(base, index) => match (base.as_ref(), index.as_ref()) {
                (_, Expr::Str(key)) => of_base(base, key).unwrap_or_else(plain),
                // the element itself, where the list and the position are written out
                (Expr::List(xs), Expr::Int(n)) => plain(
                    usize::try_from(*n)
                        .ok()
                        .and_then(|n| xs.get(n))
                        .map_or((false, false), |x| self.dated(x)),
                ),
                _ => plain(self.dated(base)),
            },
            _ => plain(self.dated_here(e)),
        }
    }

    /// `e.key`, a part of a date, where every value of `e` is a date or a datetime, null, a map
    /// of literals, or what a `CASE` or `coalesce()` picks from such values. `None` when one is
    /// something else: a column in a map would be checked as a number on every row.
    fn key_of_each(&self, e: &Expr, key: &str) -> Option<Expr> {
        let read = |x: &Expr| self.key_of_each(x, key);
        if *e == Expr::Null {
            return Some(Expr::Null);
        }
        if self.only_dates(e) {
            let part = Expr::Str(key.into());
            return Some(Expr::Call(Func::DatePart, vec![e.clone(), part]));
        }
        match e {
            Expr::Case(subject, branches, otherwise) => {
                let branches = branches
                    .iter()
                    .map(|(when, then)| Some((when.clone(), read(then)?)))
                    .collect::<Option<_>>()?;
                let otherwise = match otherwise {
                    Some(x) => Some(Box::new(read(x)?)),
                    None => None,
                };
                Some(Expr::Case(subject.clone(), branches, otherwise))
            }
            // A date that is not null has each part, so coalesce() of the parts picks as
            // coalesce() of the values does, when only the last value can be a map.
            Expr::Call(Func::Coalesce, args) => {
                let (_, before) = args.split_last()?;
                if !before
                    .iter()
                    .all(|x| *x == Expr::Null || self.only_dates(x))
                {
                    return None;
                }
                let parts = args.iter().map(read).collect::<Option<_>>()?;
                Some(Expr::Call(Func::Coalesce, parts))
            }
            // (of a repeated key, the binding would take the last value and SQL reads the first)
            Expr::Map(entries)
                if entries.iter().all(|(_, x)| is_literal(x))
                    && entries.iter().filter(|(k, _)| k == key).count() <= 1 =>
            {
                Some(Expr::Field(Box::new(e.clone()), key.into()))
            }
            _ => None,
        }
    }

    /// Whether `e` is a date or a datetime wherever it is not null. A dynamic property under a
    /// name that a table declares as a date may hold anything.
    fn only_dates(&self, e: &Expr) -> bool {
        // (`dated` speaks of the elements of a list too)
        self.dated(e) == (true, false)
            && !matches!(type_of(self.m, &self.vars, e), Type::List(_))
            && !self.carries_dynamic(e)
    }

    fn carries_dynamic(&self, value: &Expr) -> bool {
        !self.m.dynamic.is_empty()
            && carries(self.m, &self.vars, value, &|x| match x {
                Expr::Prop(v, name) => {
                    self.may_be_dynamic(*v, name) || self.dynamic_vars.contains(v)
                }
                Expr::Var(v) => self.dynamic_vars.contains(v),
                _ => false,
            })
    }

    /// Whether `v` may be on a table that does not declare `name` and keeps dynamic properties.
    fn may_be_dynamic(&self, v: VarId, name: &str) -> bool {
        let lacks = |ps: &[crate::mapping::Property]| !ps.iter().any(|p| p.name == name);
        match &self.vars[v].kind {
            VarKind::Node { labels } => labels.iter().any(|&i| {
                self.m.dynamic_of(i).is_some_and(|d| d.properties.is_some())
                    && lacks(&self.m.nodes[i].properties)
            }),
            VarKind::Relationship { sources, .. } => sources.iter().any(|&i| {
                opens_properties(self.m, i) && lacks(&self.m.relationships[i].properties)
            }),
            VarKind::Value(_) => false,
        }
    }

    /// `date(value)`, `datetime(value)`, or `localdatetime(value)`, with Neo4j's answers: null
    /// for null, and a `TypeError` for a number, or for a datetime out of a date.
    fn convert(&self, to: Form, value: Expr, span: Span) -> Result<Expr, Error> {
        let t = type_of(self.m, &self.vars, &value);
        let target = match to {
            Form::Date => Type::Date,
            Form::DateTime => Type::DateTime,
            Form::LocalDateTime => Type::LocalDateTime,
        };
        match t {
            Type::Null => return Ok(Expr::Null),
            // unchanged, unless a table may keep the name among its dynamic properties, with
            // any value: then each row is looked at
            _ if t == target && !self.carries_dynamic(&value) => return Ok(value),
            // a date written in the statement or passed to it is never null: refuse it now.
            // One read from a row is looked at row by row, and null gives null
            Type::Date if to != Form::Date && matches!(value, Expr::Param(..)) => {
                return Err(self.type_error(
                    "datetime() and localdatetime() take a value with a time of day",
                    &t,
                    "compare or return the date itself, or take date() of the other side",
                    span,
                ));
            }
            Type::Date | Type::DateTime | Type::LocalDateTime => {}
            Type::Any if self.dated(&value) == (true, false) => {}
            Type::Integer
            | Type::Float
            | Type::Boolean
            | Type::Bytes
            | Type::List(_)
            | Type::Node
            | Type::Relationship => {
                return Err(self.type_error(
                    "date(), datetime(), and localdatetime() take a date or a datetime",
                    &t,
                    "read a property declared with such a type",
                    span,
                ));
            }
            _ => {
                return Err(self.refuse(
                    "read.temporal",
                    span,
                    "date(), datetime(), and localdatetime() take a value that is a date or a datetime on every row, or one string literal: declare the column's type, or pass a date or datetime parameter, not text",
                ));
            }
        }
        Ok(Expr::Call(Func::To(to), vec![value]))
    }

    /// `value` when it is a date, a datetime, a local datetime, or null.
    fn moment(&self, value: Expr, span: Span) -> Result<Expr, Error> {
        let t = type_of(self.m, &self.vars, &value);
        if t.is_temporal() || t == Type::Null {
            return Ok(value);
        }
        Err(self.refuse(
            "read.temporal",
            span,
            "date maths takes a date, a datetime, or a local datetime: a property declared with that type, datetime(), date(), a literal such as date('2026-01-31'), or a date or datetime parameter, not text or a number",
        ))
    }

    /// `value + duration(written)` when `sign` is 1, and `value - duration(written)` when -1.
    fn shift(
        &mut self,
        value: &ast::Expr,
        written: &ast::Expr,
        sign: i64,
        agg: bool,
    ) -> Result<Expr, Error> {
        use ast::ExprKind as K;
        let at = value.span;
        let value = self.expr(value, agg)?;
        let value = self.moment(value, at)?;
        let mut units = vec![Expr::Null; crate::temporal::UNITS.len()];
        match &written.kind {
            K::String(text) => {
                let Some(parts) = crate::temporal::parse_duration(text) else {
                    return Err(self.refuse(
                        "read.temporal",
                        written.span,
                        "write the duration as P1Y2M3W4DT5H6M7.5S, with whole numbers but for the seconds, which take up to six digits after the point",
                    ));
                };
                units = parts.into_iter().map(Expr::Int).collect();
            }
            K::Map(entries) => {
                for (key, x) in entries {
                    let Some(i) = crate::temporal::UNITS.iter().position(|u| *u == key.text) else {
                        return Err(self.refuse_with(
                            "read.temporal",
                            key.span,
                            format!(
                                "name the units of a duration among {}",
                                crate::temporal::UNITS.join(", ")
                            ),
                        ));
                    };
                    let x_value = self.expr(x, agg)?;
                    if !matches!(
                        type_of(self.m, &self.vars, &x_value),
                        Type::Integer | Type::Null | Type::Any
                    ) {
                        return Err(self.refuse(
                            "read.temporal",
                            x.span,
                            "give each unit of a duration a whole number, in a smaller unit for a fraction",
                        ));
                    }
                    units[i] = x_value;
                }
                if units.iter().all(|u| *u == Expr::Null) {
                    return Err(self.semantic(
                        "ArgumentError",
                        "a duration takes at least one unit that is not null",
                        written.span,
                    ));
                }
            }
            _ => {
                return Err(self.refuse(
                    "read.temporal",
                    written.span,
                    "write duration() with a text such as 'P7D' or a map such as {days: 7}; a parameter goes into the map, as in duration({days: $days})",
                ));
            }
        }
        let mut args = vec![value, Expr::Int(sign)];
        args.extend(units);
        Ok(Expr::Call(Func::Shift, args))
    }

    /// `datetime({epochMillis: x})` and `datetime({epochSeconds: x})`, the datetime in UTC that
    /// long after 1970. As in Neo4j, `x` is an integer, and a null is an error, not a null.
    fn epoch_datetime(&mut self, x: &ast::Expr, unit: i64, agg: bool) -> Result<Expr, Error> {
        let value = self.expr(x, agg)?;
        // only a written null is refused here: a parameter or a row that is null raises when the
        // call runs, so a CASE or an OR that guards it holds
        if value == Expr::Null {
            return Err(self.semantic(
                "ArgumentError",
                "datetime() takes an integer of epochMillis or epochSeconds, not null",
                x.span,
            ));
        }
        let t = type_of(self.m, &self.vars, &value);
        if !matches!(t, Type::Integer | Type::Null | Type::Any) {
            let fix = match t {
                Type::Float | Type::String => "convert it with toInteger()",
                _ => "give the number since 1970, or compare the date or datetime itself",
            };
            return Err(self.type_error(
                "datetime() takes an integer of epochMillis or epochSeconds",
                &t,
                fix,
                x.span,
            ));
        }
        Ok(Expr::Call(Func::FromEpoch, vec![value, Expr::Int(unit)]))
    }

    /// `date('2026-01-31')`, `datetime('2026-01-31T09:30:00Z')`, and `localdatetime('...')` with one
    /// string literal: a parameter that no caller can name and that the runner binds to the value.
    /// A datetime without an offset is in UTC, the default zone of Neo4j.
    fn temporal_literal(&mut self, kind: &str, text: &str, span: Span) -> Result<Expr, Error> {
        use crate::temporal::{has_offset, literal_name, parameter_text};
        let (ty, text) = match kind {
            "date" => {
                let ok = text.len() == 10 && parameter_text(&format!("{text}T00:00:00")).is_some();
                (Type::Date, ok.then(|| text.to_owned()))
            }
            "localdatetime" => {
                let ok = !has_offset(text) && parameter_text(text).is_some();
                (Type::LocalDateTime, ok.then(|| text.to_owned()))
            }
            _ => {
                let zoned = if has_offset(text) {
                    text.to_owned()
                } else {
                    format!("{text}Z")
                };
                (Type::DateTime, parameter_text(&zoned).map(|_| zoned))
            }
        };
        let Some(text) = text else {
            let form = match kind {
                "date" => "2026-01-31",
                "localdatetime" => "2026-01-31T09:30:00, with no offset",
                _ => {
                    "2026-01-31T09:30:00Z, with an optional fraction and offset of at most 18 hours"
                }
            };
            return Err(self.refuse_with(
                "read.temporal",
                span,
                format!(
                    "write the text of {kind}('...') as {form}, or pass the value as a parameter"
                ),
            ));
        };
        let parameter = literal_name(kind, &text);
        self.params.insert(parameter.clone());
        Ok(Expr::Param(parameter, ty))
    }

    fn no_path_lists(&self) -> bool {
        self.fixed_paths.is_empty() && self.bounded_paths.is_empty()
    }

    /// Return the two ordered lists as one map. A missing optional path is
    /// null, whereas a zero-hop path has a start node and no relationships.
    fn return_path(&mut self, v: VarId, span: Span, read: bool) -> Result<Expr, Error> {
        if !read {
            return Err(self.refuse("read.named_path", span, PATH_FIX));
        }
        let path = Expr::Map(vec![
            ("nodes".into(), self.require_path_list(v, true, span)?),
            (
                "relationships".into(),
                self.require_path_list(v, false, span)?,
            ),
        ]);
        let present = Expr::IsNull(true, Box::new(Expr::Var(v)));
        Ok(Expr::Case(None, vec![(present, path)], None))
    }

    fn require_path_list(&mut self, v: VarId, nodes: bool, span: Span) -> Result<Expr, Error> {
        if let Some(lists) = self.bounded_paths.get(&v)
            && (if nodes {
                lists.nodes
            } else {
                lists.relationships
            })
            .is_none()
        {
            let element = if nodes {
                Type::Node
            } else {
                Type::Relationship
            };
            let column = self.push("", VarKind::Value(Type::List(Box::new(element))), true);
            let lists = self.bounded_paths.get_mut(&v).unwrap();
            if nodes {
                lists.nodes = Some(column);
            } else {
                lists.relationships = Some(column);
            }
        }
        self.path_list(v, nodes)
            .ok_or_else(|| self.refuse("read.named_path", span, PATH_FIX))
    }

    fn path_list(&self, v: VarId, nodes: bool) -> Option<Expr> {
        let list = if let Some((ns, rs)) = self.fixed_paths.get(&v) {
            let ids = if nodes { ns } else { rs };
            Expr::List(ids.iter().copied().map(Expr::Var).collect())
        } else {
            let lists = self.bounded_paths.get(&v)?;
            Expr::Var(if nodes {
                lists.nodes?
            } else {
                lists.relationships?
            })
        };
        let present = Expr::IsNull(true, Box::new(Expr::Var(v)));
        Some(Expr::Call(Func::PathList, vec![present, list]))
    }

    /// A sort after DISTINCT can see the projected list but no longer the
    /// path length that size(nodes(p)) or size(relationships(p)) usually reads.
    fn sort_path_sizes(&self, e: &mut Expr, items: &[Item]) {
        if items.iter().any(|i| i.expr == *e) {
            return;
        }
        let count = match e {
            Expr::Var(v) => Some((*v, false)),
            Expr::Binary(BinaryOp::Add, a, b) if **b == Expr::Int(1) => match **a {
                Expr::Var(v) => Some((v, true)),
                _ => None,
            },
            _ => None,
        };
        if let Some((v, nodes)) = count
            && let Some(list) = self.path_list(v, nodes)
            && let Some(item) = items.iter().find(|i| i.expr == list)
        {
            *e = Expr::Call(Func::Size, vec![Expr::Var(item.var)]);
            return;
        }
        for child in children_mut(e) {
            self.sort_path_sizes(child, items);
        }
    }

    /// Counts need only the path length. Fixed patterns also bind each element,
    /// so the usual list expressions can read them without another traversal.
    fn path_function(&mut self, lower: &str, args: &[ast::Expr]) -> Result<Option<Expr>, Error> {
        use ast::ExprKind as K;
        let named = |this: &Self, e: &ast::Expr| -> Option<VarId> {
            match &e.kind {
                K::Variable(n) => this.scope.get(n).copied().filter(|&v| this.vars[v].path),
                _ => None,
            }
        };
        let [arg] = args else { return Ok(None) };
        match lower {
            "length" => Ok(named(self, arg).map(Expr::Var)),
            "size" => match &arg.kind {
                K::Function {
                    name,
                    arguments,
                    distinct: false,
                    ..
                } if arguments.len() == 1 => {
                    let Some(v) = named(self, &arguments[0]) else {
                        return Ok(None);
                    };
                    match name.text.to_ascii_lowercase().as_str() {
                        "relationships" => Ok(Some(Expr::Var(v))),
                        "nodes" => Ok(Some(Expr::Binary(
                            BinaryOp::Add,
                            Box::new(Expr::Var(v)),
                            Box::new(Expr::Int(1)),
                        ))),
                        _ => Ok(None),
                    }
                }
                _ => Ok(None),
            },
            "nodes" | "relationships" => {
                let Some(v) = named(self, arg) else {
                    return Ok(None);
                };
                self.require_path_list(v, lower == "nodes", arg.span)
                    .map(Some)
            }
            _ => Ok(None),
        }
    }

    fn function(
        &mut self,
        name: &ast::Name,
        distinct: bool,
        args: &[ast::Expr],
        agg: bool,
        span: Span,
    ) -> Result<Expr, Error> {
        let lower = name.text.to_ascii_lowercase();
        let aggregate = match lower.as_str() {
            "count" => Some(Agg::Count),
            "sum" => Some(Agg::Sum),
            "avg" => Some(Agg::Avg),
            "min" => Some(Agg::Min),
            "max" => Some(Agg::Max),
            "collect" => Some(Agg::Collect),
            _ => None,
        };
        if let Some(a) = aggregate {
            if !agg {
                return Err(self.no_aggregate(span));
            }
            self.arity(name, args, 1, span)?;
            let outer = std::mem::replace(&mut self.in_aggregate, true);
            self.presence = a == Agg::Count;
            let arg = self.expr(&args[0], false);
            self.in_aggregate = outer;
            let arg = arg?;
            // the keys of two tables can be equal
            if distinct && !self.keys_apart(&arg) {
                self.choice(&arg, args[0].span)?;
            }
            let t = type_of(self.m, &self.vars, &arg);
            if matches!(a, Agg::Sum | Agg::Avg) && not_number(&t) {
                return Err(self.type_error(
                    &format!("{}() takes numbers", name.text),
                    &t,
                    &format!("convert them, as in {}(toInteger(x))", name.text),
                    span,
                ));
            }
            if matches!(a, Agg::Min | Agg::Max)
                && matches!(
                    type_of(self.m, &self.vars, &arg),
                    Type::Node | Type::Relationship
                )
            {
                return Err(self.refuse(
                    "read.aggregation",
                    span,
                    "take min() and max() over a property, as in max(n.age): a node has no order here, and SQL would answer with its key",
                ));
            }
            if matches!(a, Agg::Min | Agg::Max)
                && matches!(
                    type_of(self.m, &self.vars, &arg),
                    Type::List(_) | Type::Map | Type::Json
                )
            {
                return Err(self.refuse(
                    "read.aggregation",
                    span,
                    "take min() and max() over numbers, strings, or dates: SQL would order lists and maps by their JSON text",
                ));
            }
            return Ok(Expr::Agg(a, distinct, Some(Box::new(arg))));
        }
        if distinct {
            return Err(self.semantic(
                "SyntaxError",
                format!("DISTINCT is only for aggregations, not {}", name.text),
                span,
            ));
        }
        // one clock reading for the statement, as parameters that the runner fills
        if args.is_empty() && !distinct {
            use crate::temporal::{NOW_DATE, NOW_DATETIME, NOW_LOCALDATETIME, NOW_TIMESTAMP};
            let clock = match lower.as_str() {
                "datetime" => Some((NOW_DATETIME, Type::DateTime)),
                "date" => Some((NOW_DATE, Type::Date)),
                "localdatetime" => Some((NOW_LOCALDATETIME, Type::LocalDateTime)),
                "timestamp" => Some((NOW_TIMESTAMP, Type::Integer)),
                _ => None,
            };
            if let Some((parameter, ty)) = clock {
                self.params.insert(parameter.to_owned());
                return Ok(Expr::Param(parameter.to_owned(), ty));
            }
        }
        let to = match lower.as_str() {
            "date" => Some(Form::Date),
            "datetime" => Some(Form::DateTime),
            "localdatetime" => Some(Form::LocalDateTime),
            _ => None,
        };
        if let (Some(Form::DateTime), [arg]) = (to, args)
            && let ast::ExprKind::Map(entries) = &arg.kind
            && let [(key, x)] = entries.as_slice()
            && let Some(unit) = epoch_unit(&key.text)
        {
            return self.epoch_datetime(x, unit, agg);
        }
        if let Some(to) = to
            && args.len() == 1
        {
            let value = self.expr(&args[0], agg)?;
            return match value {
                Expr::Str(text) => self.temporal_literal(&lower, &text, name.span),
                // a map of components is not built here: the refusal below
                Expr::Map(_) => Err(self.refuse("read.temporal", name.span, TEMPORAL_FIX)),
                value => self.convert(to, value, name.span),
            };
        }
        let temporal = [
            "datetime",
            "date",
            "time",
            "localtime",
            "localdatetime",
            "duration",
            "timestamp",
        ];
        if temporal
            .iter()
            .any(|t| lower == *t || lower.starts_with(&format!("{t}.")))
        {
            return Err(self.refuse("read.temporal", name.span, TEMPORAL_FIX));
        }
        if lower == "vector.similarity.cosine" || lower == "vector.similarity.euclidean" {
            self.arity(name, args, 2, span)?;
            let args = self.exprs(args, agg)?;
            for a in &args {
                let t = type_of(self.m, &self.vars, a);
                // a text column may hold the vector as JSON text, which is how a vector column
                // is stored; a string literal or parameter is not a list, as in Neo4j
                let stored = t == Type::String && matches!(a, Expr::Prop(..));
                if !stored && !matches!(t, Type::List(_) | Type::Json | Type::Null | Type::Any) {
                    return Err(self.semantic(
                        "SyntaxError",
                        format!(
                            "Type mismatch: {} takes two lists of numbers, not a {t:?}",
                            name.text
                        ),
                        span,
                    ));
                }
            }
            let f = if lower.ends_with("cosine") {
                Func::VectorCosine
            } else {
                Func::VectorEuclidean
            };
            return Ok(Expr::Call(f, args));
        }
        if lower == "vector" && !distinct {
            self.arity(name, args, 3, span)?;
            let coordinate = match &args[2].kind {
                // decypher reads the type name of `vector(.., .., FLOAT32)` as a string
                ast::ExprKind::Variable(v) | ast::ExprKind::String(v) => {
                    Some(v.to_ascii_uppercase())
                }
                _ => None,
            };
            if coordinate.as_deref() != Some("FLOAT32") {
                return Err(self.refuse(
                    "read.functions.vector_constructor",
                    args[2].span,
                    "write the coordinate type as FLOAT32, the only one built: a vector is stored as 32-bit floats, as in vector($v, 1536, FLOAT32)",
                ));
            }
            let Expr::Int(dimension) = self.expr(&args[1], false)? else {
                return Err(self.refuse(
                    "read.functions.vector_constructor",
                    args[1].span,
                    "write the dimension as an integer literal, as in vector($v, 1536, FLOAT32)",
                ));
            };
            if dimension < 1 {
                return Err(self.refuse(
                    "read.functions.vector_constructor",
                    args[1].span,
                    "write a dimension of 1 or more, as in vector($v, 1536, FLOAT32)",
                ));
            }
            let value = self.expr(&args[0], false)?;
            let t = type_of(self.m, &self.vars, &value);
            if !matches!(
                t,
                Type::List(_) | Type::Json | Type::Bytes | Type::Null | Type::Any
            ) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Type mismatch: vector() takes a list of numbers or a float32 buffer, not a {t:?}"),
                    span,
                ));
            }
            return Ok(Expr::Call(Func::Vector, vec![value, Expr::Int(dimension)]));
        }
        if lower == "vector_dimension_count" && !distinct {
            self.arity(name, args, 1, span)?;
            // a vector reads as a list of numbers, so its dimension is its size
            let value = self.expr(&args[0], false)?;
            let t = type_of(self.m, &self.vars, &value);
            if !matches!(t, Type::List(_) | Type::Json | Type::Null | Type::Any) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Type mismatch: vector_dimension_count() takes a vector, not a {t:?}"),
                    span,
                ));
            }
            return Ok(Expr::Call(Func::Size, vec![value]));
        }
        if lower.starts_with("vector.") || lower.starts_with("gds.similarity") {
            return Err(self.refuse("read.functions.vector_similarity", name.span, VECTOR_FIX));
        }
        if let Some(f) = Apoc::of(&name.text) {
            return self.apoc(f, name, args, agg, span);
        }
        if let Some(value) = self.path_function(&lower, args)? {
            return Ok(value);
        }
        let simple = match lower.as_str() {
            "coalesce" => Some(Func::Coalesce),
            "tolower" => Some(Func::ToLower),
            "toupper" => Some(Func::ToUpper),
            "trim" => Some(Func::Trim),
            "ltrim" => Some(Func::LTrim),
            "rtrim" => Some(Func::RTrim),
            "size" => Some(Func::Size),
            "head" => Some(Func::Head),
            "last" => Some(Func::Last),
            "tostring" => Some(Func::ToString),
            "tointeger" => Some(Func::ToInteger),
            "tofloat" => Some(Func::ToFloat),
            "abs" => Some(Func::Abs),
            _ => None,
        };
        if let Some(f) = simple {
            if f == Func::Coalesce {
                if args.is_empty() {
                    self.arity(name, args, 1, span)?;
                }
            } else {
                self.arity(name, args, 1, span)?;
            }
            let args = self.exprs(args, agg)?;
            if matches!(
                f,
                Func::ToLower | Func::ToUpper | Func::Trim | Func::LTrim | Func::RTrim
            ) && type_of(self.m, &self.vars, &args[0]).is_json()
            {
                return Err(self.refuse("read.functions.scalar", span, FUNCTION_FIX));
            }
            let t = type_of(self.m, &self.vars, &args[0]);
            // Neo4j refuses these at compile time: a type that the function never takes
            if (f == Func::ToString
                && matches!(
                    t,
                    Type::List(_) | Type::Map | Type::Node | Type::Relationship
                ))
                || (f == Func::Size
                    && matches!(
                        t,
                        Type::Integer
                            | Type::Float
                            | Type::Boolean
                            | Type::Map
                            | Type::Node
                            | Type::Relationship
                    ))
                || (matches!(f, Func::Head | Func::Last)
                    && matches!(
                        t,
                        Type::String
                            | Type::Integer
                            | Type::Float
                            | Type::Boolean
                            | Type::Map
                            | Type::Node
                            | Type::Relationship
                    ))
                || (f == Func::Abs && matches!(t, Type::List(_)))
            {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Type mismatch: {} does not take a {t:?}", name.text),
                    span,
                ));
            }
            if matches!(f, Func::ToInteger | Func::ToFloat)
                && matches!(
                    t,
                    Type::List(_) | Type::Map | Type::Node | Type::Relationship
                )
            {
                return Err(self.semantic(
                    "TypeError",
                    format!("Invalid input for function '{}()': a {t:?}", name.text),
                    span,
                ));
            }
            if matches!(
                f,
                Func::ToLower | Func::ToUpper | Func::Trim | Func::LTrim | Func::RTrim
            ) && (matches!(t, Type::Integer | Type::Float | Type::Boolean) || t.is_temporal())
            {
                return Err(self.type_error(
                    &format!("{}() takes a string", name.text),
                    &t,
                    &format!("convert it, as in {}(toString(x))", name.text),
                    span,
                ));
            }
            if f == Func::ToString && t.is_temporal() {
                // Cypher writes `Z` for the offset zero, and the column holds `+00:00`
                return Err(self.refuse(
                    "read.functions.scalar",
                    span,
                    "return the date or datetime itself, and format it in the host",
                ));
            }
            if f == Func::Abs && not_number(&t) {
                return Err(self.type_error(
                    "abs() takes a number",
                    &t,
                    "convert it, as in abs(toInteger(x))",
                    span,
                ));
            }
            if matches!(f, Func::ToInteger | Func::ToFloat) && t.is_temporal() {
                return Err(self.type_error(
                    &format!("{}() takes a number, a boolean, or a string", name.text),
                    &t,
                    "compare dates and datetimes with date and datetime parameter values",
                    span,
                ));
            }
            return Ok(Expr::Call(f, args));
        }
        if let Some(e) = self.checked_function(name, &lower, args, agg, span)? {
            return Ok(e);
        }
        let graph = match lower.as_str() {
            "labels" => Some(Func::Labels),
            "type" => Some(Func::Type),
            "id" | "elementid" => Some(Func::Id),
            "properties" => Some(Func::Properties),
            "startnode" | "endnode" => None,
            _ => {
                return Err(self.refuse("read.functions.scalar", name.span, FUNCTION_FIX));
            }
        };
        self.arity(name, args, 1, span)?;
        let arg = self.expr(&args[0], agg)?;
        let Expr::Var(v) = arg else {
            return Err(self.refuse(
                "read.functions.graph",
                span,
                "pass a node or relationship variable",
            ));
        };
        let kind = self.vars[v].kind.clone();
        match (graph, kind) {
            (Some(Func::Labels), VarKind::Node { .. })
            | (Some(Func::Id | Func::Properties), VarKind::Node { .. })
            | (Some(Func::Type | Func::Id | Func::Properties), VarKind::Relationship { .. }) => {
                Ok(Expr::Call(graph.unwrap_or(Func::Id), vec![Expr::Var(v)]))
            }
            (None, VarKind::Relationship { start, end, .. }) => {
                let side = if lower == "startnode" { start } else { end };
                side.map(Expr::Var).ok_or_else(|| {
                    self.refuse(
                        "read.functions.graph",
                        span,
                        "name the relationship in its pattern",
                    )
                })
            }
            _ => Err(self.semantic(
                "SyntaxError",
                format!("{} does not take this argument", name.text),
                span,
            )),
        }
    }
}

impl Resolver<'_> {
    /// A function of APOC Core, with the arguments that it takes in APOC.
    fn apoc(
        &mut self,
        f: Apoc,
        name: &ast::Name,
        args: &[ast::Expr],
        agg: bool,
        span: Span,
    ) -> Result<Expr, Error> {
        let takes = match f {
            Apoc::ToSet => 1..=1,
            Apoc::Flatten => 1..=2,
            Apoc::RemoveKeys => 2..=3,
            Apoc::Clean => 3..=3,
        };
        if !takes.contains(&args.len()) {
            self.arity(name, args, *takes.start(), span)?;
        }
        // the one setting of each, written in the statement: what decides the shape of the
        // answer is not left to a value
        let recursive = match (f, args.get(1), args.get(2)) {
            (Apoc::Flatten, Some(x), _) => match &x.kind {
                ast::ExprKind::Bool(b) => Some(*b),
                _ => {
                    return Err(self.refuse(
                        "read.functions.scalar",
                        x.span,
                        "write the second argument of apoc.coll.flatten() as true or false",
                    ));
                }
            },
            (Apoc::Flatten, None, _) => Some(false),
            (Apoc::RemoveKeys, _, None) => Some(false),
            (Apoc::RemoveKeys, _, Some(x)) => match &x.kind {
                ast::ExprKind::Map(es) if es.is_empty() => Some(false),
                ast::ExprKind::Map(es) => match es.as_slice() {
                    [(key, value)] if key.text == "recursive" => match value.kind {
                        ast::ExprKind::Bool(b) => Some(b),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            }
            .map(Some)
            .ok_or_else(|| {
                self.refuse(
                    "read.functions.scalar",
                    x.span,
                    "write the third argument of apoc.map.removeKeys() as {recursive: true} or {recursive: false}, or leave it out",
                )
            })?,
            _ => None,
        };
        let values = match f {
            Apoc::ToSet | Apoc::Flatten => 1,
            Apoc::RemoveKeys => 2,
            Apoc::Clean => 3,
        };
        let mut out = self.exprs(&args[..values], agg)?;
        for (i, arg) in out.iter_mut().enumerate() {
            let map = i == 0 && matches!(f, Apoc::RemoveKeys | Apoc::Clean);
            let t = type_of(self.m, &self.vars, arg);
            // APOC takes a node or a relationship for its map: its properties
            if map && matches!(t, Type::Node | Type::Relationship) {
                if !matches!(arg, Expr::Var(v) if !matches!(self.vars[*v].kind, VarKind::Value(_)))
                {
                    return Err(self.refuse(
                        "read.functions.scalar",
                        args[i].span,
                        "pass a node or relationship that a pattern binds, or its properties(): one out of a list is not read as a map",
                    ));
                }
                *arg = Expr::Call(Func::Properties, vec![arg.clone()]);
                continue;
            }
            let ok = match &t {
                Type::Null | Type::Any | Type::Json => true,
                Type::Map => map,
                Type::List(of) => {
                    !map && (i == 0
                        || f == Apoc::Clean && i == 2
                        || matches!(**of, Type::String | Type::Null | Type::Any))
                }
                _ => false,
            };
            if !ok {
                let wants = match (map, i) {
                    (true, _) => "a map",
                    (false, 1) => "a list of strings",
                    _ => "a list",
                };
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Type mismatch: {} takes {wants}, not a {t:?}", name.text),
                    args[i].span,
                ));
            }
        }
        // what is compared: toSet()'s list, and clean()'s values
        let compared = match f {
            Apoc::ToSet => Some(0),
            Apoc::Clean => Some(2),
            _ => None,
        };
        if let Some(i) = compared {
            if self.carries_entity(&out[i]) {
                return Err(self.refuse(
                    "read.functions.scalar",
                    args[i].span,
                    "compare ids or properties, or use collect(DISTINCT x): a node or relationship in a list is compared by what it holds here, not by which one it is",
                ));
            }
            // a list keeps no type for a date in it, which then equals its text
            let dates_alone =
                f == Apoc::ToSet && element_of(type_of(self.m, &self.vars, &out[i])).is_temporal();
            if !dates_alone && self.bare_date(&out[i]) {
                return Err(self.refuse(
                    "read.functions.scalar",
                    args[i].span,
                    "keep dates and datetimes apart from other values: in a list here a date is not told from its text",
                ));
            }
        }
        out.extend(recursive.map(Expr::Bool));
        Ok(Expr::Call(Func::Apoc(f), out))
    }

    /// Whether a date or datetime stands in a list that `e` builds, outside a map, which tags
    /// it with its type.
    fn bare_date(&self, e: &Expr) -> bool {
        match e {
            Expr::Map(_) | Expr::MapProjection(..) => false,
            Expr::List(xs)
            | Expr::Call(Func::Coalesce | Func::Head | Func::Last | Func::Apoc(_), xs) => {
                xs.iter().any(|x| self.bare_date(x))
            }
            Expr::Index(base, _) => self.bare_date(base),
            Expr::Comprehension(_, list, _, item) => self.bare_date(list) || self.bare_date(item),
            Expr::Binary(_, a, b) => self.bare_date(a) || self.bare_date(b),
            Expr::Agg(Agg::Collect | Agg::Min | Agg::Max, _, Some(x)) => self.bare_date(x),
            Expr::Case(_, bs, o) => {
                bs.iter().any(|(_, x)| self.bare_date(x))
                    || o.as_deref().is_some_and(|x| self.bare_date(x))
            }
            Expr::Var(v) if self.bare_vars.contains(v) => true,
            e => element_of(type_of(self.m, &self.vars, e)).is_temporal(),
        }
    }
}

/// The type inside every list of `t`.
fn element_of(t: Type) -> Type {
    match t {
        Type::List(of) => element_of(*of),
        t => t,
    }
}

pub(crate) fn has_aggregate(e: &Expr) -> bool {
    match e {
        Expr::Agg(..) => true,
        Expr::List(xs) | Expr::Call(_, xs) => xs.iter().any(has_aggregate),
        Expr::Map(es) | Expr::MapProjection(_, _, es) => es.iter().any(|(_, x)| has_aggregate(x)),
        Expr::Field(x, _) | Expr::Unary(_, x) | Expr::IsNull(_, x) => has_aggregate(x),
        Expr::Comprehension(..) => children(e).into_iter().any(has_aggregate),
        Expr::Index(a, b) | Expr::Binary(_, a, b) => has_aggregate(a) || has_aggregate(b),
        Expr::Case(s, bs, o) => {
            s.as_deref().is_some_and(has_aggregate)
                || bs.iter().any(|(a, b)| has_aggregate(a) || has_aggregate(b))
                || o.as_deref().is_some_and(has_aggregate)
        }
        _ => false,
    }
}

/// The expressions directly inside `e` (the filter of a pattern predicate, not its paths).
pub(crate) fn children(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::List(xs) | Expr::Call(_, xs) => xs.iter().collect(),
        Expr::Map(es) | Expr::MapProjection(_, _, es) => es.iter().map(|(_, x)| x).collect(),
        Expr::Field(x, _) | Expr::Unary(_, x) | Expr::IsNull(_, x) => vec![&**x],
        Expr::Agg(_, _, x) | Expr::Exists(_, x) => x.as_deref().into_iter().collect(),
        Expr::Index(a, b) | Expr::Binary(_, a, b) | Expr::Quant(_, _, a, b) => vec![&**a, &**b],
        Expr::Comprehension(_, list, p, item) => [Some(&**list), p.as_deref(), Some(&**item)]
            .into_iter()
            .flatten()
            .collect(),
        Expr::Case(s, bs, o) => s
            .as_deref()
            .into_iter()
            .chain(bs.iter().flat_map(|(a, b)| [a, b]))
            .chain(o.as_deref())
            .collect(),
        _ => Vec::new(),
    }
}

/// Whether `e`, an item next to an aggregation, reads outside its aggregates only `keys` (a
/// variable, or a property of a variable that is a key), literals, and parameters. `outer` is
/// what a pattern may read from outside it, each with the variable that stands for it as a key.
fn grouped(e: &Expr, keys: &[Expr], outer: &[(VarId, VarId)]) -> bool {
    if keys.contains(e) {
        return true;
    }
    match e {
        Expr::Agg(..) => true,
        // of the variables that a pattern reads, those from outside it
        Expr::Exists(..) => outer
            .iter()
            .all(|&(v, of)| keys.contains(&Expr::Var(of)) || reads_keys(e, v, keys)),
        Expr::Quant(_, v, list, predicate) => {
            let mut inner = keys.to_vec();
            inner.push(Expr::Var(*v));
            grouped(list, keys, outer) && grouped(predicate, &inner, outer)
        }
        Expr::Comprehension(v, list, predicate, item) => {
            let mut inner = keys.to_vec();
            inner.push(Expr::Var(*v));
            grouped(list, keys, outer)
                && predicate.iter().all(|p| grouped(p, &inner, outer))
                && grouped(item, &inner, outer)
        }
        Expr::Var(_) => false,
        Expr::Prop(v, _) => keys.contains(&Expr::Var(*v)),
        Expr::MapProjection(v, _, es) => {
            keys.contains(&Expr::Var(*v)) && es.iter().all(|(_, x)| grouped(x, keys, outer))
        }
        // as in Neo4j, a map entry without an aggregate is read once per group
        Expr::Map(es) => es
            .iter()
            .all(|(_, x)| !has_aggregate(x) || grouped(x, keys, outer)),
        _ => children(e).into_iter().all(|x| grouped(x, keys, outer)),
    }
}

/// Whether all that `e` reads of `v` are properties that are grouping keys.
fn reads_keys(e: &Expr, v: VarId, keys: &[Expr]) -> bool {
    match e {
        Expr::Prop(x, _) if *x == v => keys.contains(e),
        Expr::Var(x) | Expr::MapProjection(x, ..) if *x == v => false,
        Expr::Exists(paths, f) => {
            !paths
                .iter()
                .any(|p| p.start == v || p.steps.iter().any(|s| s.rel == v || s.node == v))
                && f.as_deref().is_none_or(|x| reads_keys(x, v, keys))
        }
        _ => children(e).into_iter().all(|x| reads_keys(x, v, keys)),
    }
}

fn renumber(v: &mut VarId, outer: &BTreeSet<VarId>, local: &mut Vec<VarId>) {
    if outer.contains(v) {
        return;
    }
    let at = local.iter().position(|x| x == v).unwrap_or_else(|| {
        local.push(*v);
        local.len() - 1
    });
    // from the top, where no variable of the statement is
    *v = VarId::MAX - at;
}

/// Renumbers the variables of `e` that are not in `outer` in the order met.
fn number(e: &mut Expr, outer: &BTreeSet<VarId>, local: &mut Vec<VarId>) {
    match e {
        Expr::Var(v)
        | Expr::Prop(v, _)
        | Expr::MapProjection(v, ..)
        | Expr::Quant(_, v, ..)
        | Expr::Comprehension(v, ..) => renumber(v, outer, local),
        Expr::Exists(paths, _) => {
            for p in paths {
                renumber(&mut p.start, outer, local);
                for s in &mut p.steps {
                    renumber(&mut s.rel, outer, local);
                    renumber(&mut s.node, outer, local);
                }
            }
        }
        _ => {}
    }
    for x in children_mut(e) {
        number(x, outer, local);
    }
}

/// Whether a sort key after DISTINCT or an aggregation reads only projected columns.
fn scoped(e: &Expr, items: &[Item], new: &BTreeSet<VarId>) -> bool {
    if items.iter().any(|i| i.expr == *e) {
        return true;
    }
    match e {
        Expr::Var(v) | Expr::Prop(v, _) => new.contains(v),
        Expr::MapProjection(v, _, es) => {
            new.contains(v) && es.iter().all(|(_, x)| scoped(x, items, new))
        }
        Expr::Exists(..) => true,
        Expr::Quant(_, v, list, predicate) => {
            let mut inner = new.clone();
            inner.insert(*v);
            scoped(list, items, new) && scoped(predicate, items, &inner)
        }
        Expr::Comprehension(v, list, predicate, item) => {
            let mut inner = new.clone();
            inner.insert(*v);
            scoped(list, items, new)
                && predicate.iter().all(|p| scoped(p, items, &inner))
                && scoped(item, items, &inner)
        }
        _ => children(e).into_iter().all(|x| scoped(x, items, new)),
    }
}

/// Whether the clause reads or writes the variable `v`.
pub(crate) fn clause_reads(c: &Clause, v: VarId) -> bool {
    clause_uses(c, v, mentions)
}

/// A bare use of an element of a mixed temporal parameter, including through a map.
fn raw_date(e: &Expr, v: VarId) -> bool {
    match e {
        Expr::Call(Func::To(Form::Date) | Func::DatePart, args)
            if args.first() == Some(&Expr::Var(v)) =>
        {
            false
        }
        Expr::Var(x) | Expr::Prop(x, _) | Expr::MapProjection(x, ..) if *x == v => true,
        _ => children(e).into_iter().any(|x| raw_date(x, v)),
    }
}

fn clause_uses(c: &Clause, v: VarId, uses: fn(&Expr, VarId) -> bool) -> bool {
    let m = |e: &Expr| uses(e, v);
    let set = |ops: &[SetOp]| {
        ops.iter().any(|op| {
            op.target == v
                || match &op.change {
                    Change::Property { value, .. } | Change::Map { value, .. } => m(value),
                }
        })
    };
    match c {
        Clause::Match { paths, filter, .. } => {
            filter.as_ref().is_some_and(m)
                || paths
                    .iter()
                    .any(|p| p.start == v || p.steps.iter().any(|s| s.rel == v || s.node == v))
        }
        Clause::Unwind { list, .. } => m(list),
        Clause::Project(p) => {
            p.items.iter().any(|i| m(&i.expr))
                || p.order_by.iter().any(|(e, _)| m(e))
                || [&p.skip, &p.limit, &p.filter].into_iter().flatten().any(m)
        }
        Clause::Search(s) => {
            s.node == v
                || m(&s.query)
                || [&s.limit, &s.filter, &s.prefilter]
                    .into_iter()
                    .flatten()
                    .any(m)
        }
        Clause::Dijkstra(d) => d.start == v || d.end == v || d.filter.as_ref().is_some_and(m),
        Clause::MetaData(d) => d.filter.as_ref().is_some_and(m),
        Clause::Delete { targets, .. } => targets.iter().any(|t| t.var == v),
        Clause::Create {
            nodes,
            relationships,
        } => {
            nodes.iter().any(|n| {
                n.var == v
                    || n.properties.iter().any(|(_, e)| m(e))
                    || n.open.iter().any(|(_, e)| m(e))
            }) || relationships.iter().any(|r| {
                r.from == v
                    || r.to == v
                    || r.properties.iter().any(|(_, e)| m(e))
                    || r.open.iter().any(|(_, e)| m(e))
            })
        }
        Clause::Merge { node, on_match, .. } => {
            node.var == v
                || node.properties.iter().any(|(_, e)| m(e))
                || node.open.iter().any(|(_, e)| m(e))
                || set(on_match)
        }
        Clause::MergeRelationship {
            rel,
            on_match,
            call,
            ..
        } => {
            call.as_deref().is_some_and(|c| {
                c.only.as_ref().is_some_and(|o| m(&o.value))
                    || c.create_map
                        .as_ref()
                        .is_some_and(|op| set(std::slice::from_ref(op)))
            }) || rel.from == v
                || rel.to == v
                || rel.properties.iter().any(|(_, e)| m(e))
                || rel.open.iter().any(|(_, e)| m(e))
                || set(on_match)
        }
        Clause::Set(ops) => set(ops),
        Clause::Subquery { clauses, .. } => clauses.iter().any(|c| clause_uses(c, v, uses)),
        Clause::Union { .. } => false,
    }
}

/// Whether `e` reads the variable `v`.
pub(crate) fn mentions(e: &Expr, v: VarId) -> bool {
    match e {
        Expr::Var(x) | Expr::Prop(x, _) => *x == v,
        Expr::MapProjection(x, _, es) => *x == v || es.iter().any(|(_, y)| mentions(y, v)),
        Expr::Exists(paths, f) => {
            paths
                .iter()
                .any(|p| p.start == v || p.steps.iter().any(|s| s.rel == v || s.node == v))
                || f.as_deref().is_some_and(|y| mentions(y, v))
        }
        _ => children(e).into_iter().any(|y| mentions(y, v)),
    }
}

/// A literal: no variable, parameter, or call anywhere in it.
fn constant(e: &Expr) -> bool {
    match e {
        Expr::Null | Expr::Bool(_) | Expr::Int(_) | Expr::Float(_) | Expr::Str(_) => true,
        Expr::List(xs) => xs.iter().all(constant),
        Expr::Map(es) => es.iter().all(|(_, x)| constant(x)),
        _ => false,
    }
}

/// A list or map literal with a null anywhere inside it.
fn nested_null(e: &Expr) -> bool {
    match e {
        Expr::List(xs) => xs.iter().any(|x| *x == Expr::Null || nested_null(x)),
        Expr::Map(es) => es.iter().any(|(_, x)| *x == Expr::Null || nested_null(x)),
        _ => false,
    }
}

/// `=`, `<>`, and `IN` between literals with a list or map in them, answered here by Cypher's
/// rules (an element compared with null makes the answer null unless another one differs),
/// since SQL would compare JSON text.
fn fold_equality(op: BinaryOp, a: &Expr, b: &Expr) -> Option<Expr> {
    let container = |e: &Expr| matches!(e, Expr::List(_) | Expr::Map(_));
    if !constant(a) || !constant(b) {
        return None;
    }
    let r = match op {
        BinaryOp::Eq if container(a) || container(b) => equal(a, b),
        BinaryOp::Ne if container(a) || container(b) => equal(a, b).map(|x| !x),
        BinaryOp::In if container(a) => match b {
            Expr::List(xs) => {
                let mut r = Some(false);
                for x in xs {
                    match equal(a, x) {
                        Some(true) => {
                            r = Some(true);
                            break;
                        }
                        None => r = None,
                        Some(false) => {}
                    }
                }
                r
            }
            Expr::Null => None,
            _ => return None,
        },
        _ => return None,
    };
    Some(r.map_or(Expr::Null, Expr::Bool))
}

/// Cypher's equality of two literals: `None` is null.
fn equal(a: &Expr, b: &Expr) -> Option<bool> {
    let all = |pairs: Vec<(&Expr, &Expr)>| {
        let mut r = Some(true);
        for (x, y) in pairs {
            match equal(x, y) {
                Some(false) => return Some(false),
                None => r = None,
                Some(true) => {}
            }
        }
        r
    };
    match (a, b) {
        (Expr::Null, _) | (_, Expr::Null) => None,
        (Expr::Int(x), Expr::Int(y)) => Some(x == y),
        (Expr::Int(x), Expr::Float(y)) | (Expr::Float(y), Expr::Int(x)) => {
            Some(crate::functions::int_equals_real(*x, *y))
        }
        (Expr::Float(x), Expr::Float(y)) => Some(x == y),
        (Expr::Bool(x), Expr::Bool(y)) => Some(x == y),
        (Expr::Str(x), Expr::Str(y)) => Some(x == y),
        (Expr::List(xs), Expr::List(ys)) => {
            if xs.len() != ys.len() {
                return Some(false);
            }
            all(xs.iter().zip(ys).collect())
        }
        (Expr::Map(xs), Expr::Map(ys)) => {
            let xm: BTreeMap<&String, &Expr> = xs.iter().map(|(k, v)| (k, v)).collect();
            let ym: BTreeMap<&String, &Expr> = ys.iter().map(|(k, v)| (k, v)).collect();
            if !xm.keys().eq(ym.keys()) {
                return Some(false);
            }
            all(xm.values().copied().zip(ym.values().copied()).collect())
        }
        _ => Some(false),
    }
}

/// A mandatory `MATCH` with a `shortestPath()`, as in `MATCH (a:P {id: 1}), (b:P {id: 4}), p =
/// shortestPath((a)-[:K*]-(b))`, as a `MATCH` of the other patterns and the ends and then one
/// `MATCH` for each search, which runs once for each row. It is the same statement: Neo4j lets a
/// shortest path use a relationship that another pattern of the clause uses. The tests that read
/// no shortest path stay with the first. A variable below `known` was bound by an earlier clause.
///
/// The clause stays whole when both ends are new and it holds nothing else: the search finds
/// them itself.
fn ends_before_search(paths: Vec<Path>, filter: Vec<Expr>, known: usize) -> Vec<Clause> {
    let whole = match paths.as_slice() {
        [p] => p.start >= known && p.steps.iter().all(|s| s.node >= known),
        _ => false,
    };
    if whole {
        return vec![Clause::Match {
            optional: false,
            paths,
            filter: conjunction(filter),
        }];
    }
    let (searches, mut nodes): (Vec<Path>, Vec<Path>) = paths.into_iter().partition(|p| p.shortest);
    for v in searches
        .iter()
        .flat_map(|p| std::iter::once(p.start).chain(p.steps.iter().map(|s| s.node)))
    {
        if v >= known
            && nodes
                .iter()
                .all(|p| p.start != v && p.steps.iter().all(|s| s.node != v))
        {
            nodes.push(Path {
                start: v,
                steps: Vec::new(),
                var: None,
                shortest: false,
            });
        }
    }
    let mut tests = Vec::new();
    filter.into_iter().for_each(|e| split_and(e, &mut tests));
    let mut out = Vec::new();
    // from the last search back: a test goes to the last one whose path it reads
    for p in searches.into_iter().rev() {
        let (own, rest) = tests.into_iter().partition(|e| {
            p.var.is_some_and(|v| mentions(e, v)) || p.steps.iter().any(|s| mentions(e, s.rel))
        });
        tests = rest;
        out.push(Clause::Match {
            optional: false,
            paths: vec![p],
            filter: conjunction(own),
        });
    }
    if nodes.is_empty() {
        // both ends came from earlier clauses: the tests stay with the first search
        if let Some(Clause::Match { filter, .. }) = out.last_mut() {
            tests.extend(filter.take());
            *filter = conjunction(tests);
        }
    } else {
        out.push(Clause::Match {
            optional: false,
            paths: nodes,
            filter: conjunction(tests),
        });
    }
    out.reverse();
    out
}

fn split_and(e: Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Binary(BinaryOp::And, a, b) => {
            split_and(*a, out);
            split_and(*b, out);
        }
        e => out.push(e),
    }
}

fn conjunction(mut es: Vec<Expr>) -> Option<Expr> {
    let first = if es.is_empty() {
        return None;
    } else {
        es.remove(0)
    };
    Some(es.into_iter().fold(first, |a, b| {
        Expr::Binary(BinaryOp::And, Box::new(a), Box::new(b))
    }))
}

/// Whether a relationship source is a foreign key of its `from` table.
pub fn is_foreign_key(m: &Mapping, source: usize) -> bool {
    matches!(
        m.relationships[source].origin,
        RelationshipOrigin::ForeignKey { .. }
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::mapping::{Catalog, Column, ForeignKey, Table};

    /// person(id, name, age), city(id, name), knows(a, b, since) as a junction, person.city_id.
    pub(crate) fn sample() -> Mapping {
        let col = |n: &str, t: &str| Column {
            name: n.into(),
            declared_type: t.into(),
        };
        let fk = |c: &str, t: &str| ForeignKey {
            columns: vec![c.into()],
            table: t.into(),
            referenced: vec!["id".into()],
            enforced: true,
        };
        let catalog = Catalog {
            tables: vec![
                Table {
                    name: "Person".into(),
                    columns: vec![
                        col("id", "INTEGER"),
                        col("name", "TEXT"),
                        col("age", "INTEGER"),
                        col("city_id", "INTEGER"),
                    ],
                    primary_key: vec!["id".into()],
                    foreign_keys: vec![fk("city_id", "City")],
                    ..Default::default()
                },
                Table {
                    name: "City".into(),
                    columns: vec![col("id", "INTEGER"), col("name", "TEXT")],
                    primary_key: vec!["id".into()],
                    ..Default::default()
                },
                Table {
                    name: "KNOWS".into(),
                    columns: vec![
                        col("a", "INTEGER"),
                        col("b", "INTEGER"),
                        col("since", "INTEGER"),
                    ],
                    primary_key: vec!["a".into(), "b".into()],
                    foreign_keys: vec![fk("a", "Person"), fk("b", "Person")],
                    ..Default::default()
                },
            ],
        };
        Mapping::infer(&catalog).unwrap().mapping
    }

    fn bind(q: &str) -> Result<Bound, Error> {
        let tree = syntax::parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
        resolve(q, &tree, &sample())
    }

    fn refused(q: &str) -> (&'static str, &'static str) {
        match bind(q) {
            Err(Error::Unsupported(u)) => match u.fix {
                Some(std::borrow::Cow::Borrowed(fix)) => (u.feature, fix),
                _ => (u.feature, ""),
            },
            other => panic!("{q}: expected a refusal, got {other:?}"),
        }
    }

    #[test]
    fn column_checks_need_a_match_and_stop_at_the_first_counterexample() {
        let m = sample();
        let b = bind("MATCH (:Person)-->(n) RETURN n.name").unwrap();
        let n = b.vars.iter().position(|v| v.name == "n").unwrap();
        assert!(!every_column(&b.vars, &m, n, "missing", |_, _| true));
        // Only Person has an age. City contributes no column to the check.
        assert!(every_column(&b.vars, &m, n, "age", |t, c| t == "Person" && c == "age"));
        assert!(!every_column(&b.vars, &m, n, "name", |t, _| t == "Person"));
        let calls = std::cell::Cell::new(0);
        assert!(!every_column(&b.vars, &m, n, "name", |_, _| {
            calls.set(calls.get() + 1);
            false
        }));
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn names_bind_against_the_mapping_with_types() {
        let b = bind("MATCH (p:Person)-[k:KNOWS]->(f) RETURN p.name, k.since, f.age").unwrap();
        let cols = b.columns(&sample());
        assert_eq!(
            cols,
            [
                ("p.name".to_string(), Type::String),
                ("k.since".to_string(), Type::Integer),
                ("f.age".to_string(), Type::Integer)
            ]
        );
        // f has no label, and KNOWS fixes it to Person
        let f = b.vars.iter().position(|v| v.name == "f").unwrap();
        assert_eq!(b.vars[f].kind, VarKind::Node { labels: vec![0] });
    }

    #[test]
    fn a_foreign_key_relationship_fixes_the_label_of_its_end() {
        let b = bind("MATCH (p:Person)-[:city]->(c) RETURN c.name").unwrap();
        assert_eq!(b.columns(&sample())[0].1, Type::String);
    }

    #[test]
    fn names_finds_every_read_of_a_variable() {
        for text in [
            "RETURN l",
            "RETURN size(l)",
            "RETURN {a:l}",
            "RETURN [0..l]",
            "RETURN `l`",
        ] {
            assert!(names(text, "l"), "{text}");
        }
        for text in ["RETURN x.l, $l, al, l2", ""] {
            assert!(!names(text, "l"), "{text}");
        }
        assert!(names("", "my list"));
    }

    #[test]
    fn scope_ends_at_with() {
        let e = bind("MATCH (p:Person) WITH p.name AS n RETURN p.age").unwrap_err();
        assert!(matches!(&e, Error::Semantic(s) if s.message.contains("`p` not defined")));
        assert!(bind("MATCH (p:Person) WITH p, p.name AS n RETURN p.age, n").is_ok());
    }

    #[test]
    fn to_float_and_to_integer_of_a_string_are_read_when_the_statement_runs() {
        // the text is read by `humemdb_to_integer` and `humemdb_to_float`, as Neo4j reads it
        for s in [
            "NaN",
            "Infinity",
            "-Infinity",
            " NaN ",
            "nan",
            "12abc",
            "",
            "42",
        ] {
            for f in ["toFloat", "toInteger"] {
                assert!(bind(&format!("RETURN {f}('{s}') AS x")).is_ok(), "{f} {s}");
            }
        }
    }

    #[test]
    fn refusals_name_the_feature_and_the_fix() {
        assert_eq!(
            refused("MATCH (n {name: 'x'}) RETURN n").0,
            "read.match.unlabeled"
        );
        assert_eq!(
            refused("MATCH (n:Person) WHERE n.age > time() RETURN n").0,
            "read.temporal"
        );
        assert_eq!(
            refused("MATCH (n:Person) RETURN vector.similarity.dot([1], [1])").1,
            VECTOR_FIX
        );
        assert_eq!(
            refused("MATCH (n:Person) WHERE n.age < 'x' RETURN n").0,
            "read.where"
        );
        assert_eq!(
            refused("MATCH (n:Person) RETURN apoc.text.join([], '')").1,
            FUNCTION_FIX
        );
    }

    #[test]
    fn a_label_in_another_case_is_named_in_the_notice() {
        let b = bind("MATCH (p:person) RETURN p").unwrap();
        assert!(b.notices.contains(&Notice::UnknownLabel(
            "person".into(),
            Some("Person".into())
        )));
    }

    #[test]
    fn unknown_names_match_nothing_with_a_notice() {
        let b = bind("MATCH (p:Persn)-[:KNOW]->(q) RETURN p.agee").unwrap();
        assert!(
            b.notices
                .contains(&Notice::UnknownLabel("Persn".into(), None))
        );
        assert!(
            b.notices
                .contains(&Notice::UnknownRelationshipType("KNOW".into()))
        );
        let b = bind("MATCH (p:Person) RETURN p.agee").unwrap();
        assert_eq!(b.columns(&sample())[0].1, Type::Null);
    }

    #[test]
    fn aggregates_only_in_projections() {
        assert!(matches!(
            bind("MATCH (p:Person) WHERE count(p) > 1 RETURN p"),
            Err(Error::Semantic(_))
        ));
        let b = bind("MATCH (p:Person) RETURN p.name, count(*) AS n ORDER BY n").unwrap();
        let Some(Clause::Project(p)) = b.clauses.last() else {
            panic!()
        };
        assert!(p.aggregating && !p.items[0].aggregate && p.items[1].aggregate);
        assert_eq!(p.order_by[0].0, Expr::Var(p.items[1].var));
    }

    /// #125: SKIP and LIMIT take a literal or one parameter (which the runner checks); a value
    /// computed in SQL would have no check, and one that reads a variable is Neo4j's error.
    #[test]
    fn skip_and_limit_take_a_literal_or_one_parameter() {
        for q in [
            "MATCH (p:Person) RETURN p.name LIMIT $n + 1",
            "MATCH (p:Person) RETURN p.name SKIP $n - 1",
            "MATCH (p:Person) WITH p LIMIT toInteger($n) RETURN p.name",
            "MATCH (p:Person) RETURN p.name LIMIT -$n",
        ] {
            assert_eq!(refused(q), ("read.order", SKIP_LIMIT_FIX), "{q}");
        }
        let b = bind("MATCH (p:Person) RETURN p.name SKIP 1 LIMIT $n").unwrap();
        assert_eq!(b.count_parameters, ["n"]);
        // Neo4j 2026.10.2: SyntaxError at compile time for both
        for q in [
            "MATCH (p:Person) RETURN p.name SKIP p.age",
            "MATCH (p:Person) RETURN p.name LIMIT null",
        ] {
            match bind(q) {
                Err(Error::Semantic(s)) => assert_eq!(s.code, "SyntaxError", "{q}"),
                other => panic!("{q}: expected SyntaxError, got {other:?}"),
            }
        }
    }

    /// The openCypher TCK cases of #120: each raises Neo4j's error class or is refused.
    #[test]
    fn tck_wrong_answers_raise_or_are_refused() {
        let code = |q: &str| match bind(q) {
            Err(Error::Semantic(s)) => s.code,
            other => panic!("{q}: expected an error, got {other:?}"),
        };
        for q in [
            "RETURN 123 AND true",
            "RETURN false XOR [1]",
            "RETURN NOT 'foo'",
            "RETURN 1 IN 123",
            "UNWIND [1] AS x RETURN x LIMIT -1",
            "UNWIND [1] AS x RETURN x SKIP 1.5",
            "MATCH (p:Person) RETURN p.name + count(*)",
            "MATCH (p:Person) RETURN count(*) AS n ORDER BY p.name",
        ] {
            assert_eq!(code(q), "SyntaxError", "{q}");
        }
        assert_eq!(code("WITH 123 AS x RETURN x.num"), "TypeError");
        assert_eq!(refused("RETURN 0.0 / 0.0 = 1").0, "read.functions.scalar");
        // Neo4j answers NaN, which SQLite cannot hold
        assert_eq!(refused("RETURN 5.5 % 0 AS m").0, "read.functions.scalar");
        assert_eq!(refused("RETURN [1, 0] >= [1]").0, "read.where");
        assert_eq!(
            refused("UNWIND [1, 'a', [1]] AS x RETURN x").0,
            "read.unwind"
        );
        assert_eq!(
            refused("UNWIND [[1]] AS x RETURN max(x)").0,
            "read.aggregation"
        );
        assert_eq!(
            refused("UNWIND [[1]] AS x RETURN x ORDER BY x").0,
            "read.order"
        );
        let b = bind("RETURN [1, 2] = [null, 2] AS a, {k: 1} = {k: 1.0} AS b, CASE true WHEN 1 THEN 'one' ELSE 'else' END AS c").unwrap();
        let Some(Clause::Project(p)) = b.clauses.last() else {
            panic!()
        };
        assert_eq!(p.items[0].expr, Expr::Null);
        assert_eq!(p.items[1].expr, Expr::Bool(true));
        assert_eq!(p.items[2].expr, Expr::Str("else".into()));
        // `WITH n WHERE q IS NOT NULL` carries `q` as a hidden column
        let b =
            bind("MATCH (p:Person) WITH p.name AS n, p AS q WITH n WHERE q IS NOT NULL RETURN n")
                .unwrap();
        let Some(Clause::Project(w)) = b.clauses.iter().rev().nth(1) else {
            panic!()
        };
        assert_eq!(w.items.len(), 2);
        assert!(b.vars[w.items[1].var].hidden);
    }
}
