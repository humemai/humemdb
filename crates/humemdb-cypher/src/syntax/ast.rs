//! The syntax tree of the version 0 subset: reads, `CREATE`, `MERGE`, `SET`, `REMOVE`, and
//! `DELETE`.
//!
//! This tree belongs to `humemdb-cypher`, not to the parser crate: a [`Frontend`](super::Frontend)
//! lowers its own tree into this one and refuses, with a matrix id, every construct that has no
//! place here. Names are not resolved yet; that is the resolver's job. Every node carries the
//! [`Span`] of its text, so later errors can point into the query.

use super::Span;

/// A name as written in the query: a variable, label, relationship type, property key, or
/// function name (with its namespace joined by `.`).
#[derive(Debug, Clone, PartialEq)]
pub struct Name {
    pub text: String,
    pub span: Span,
}

/// One statement: clauses in the order written. A read ends with a `RETURN`; a write has its
/// reading clauses, then its writing clauses, then an optional `RETURN`.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub clauses: Vec<Clause>,
    pub span: Span,
}

impl Query {
    /// Clauses in reading order, including the body of a leading CALL.
    pub fn read_clauses(&self) -> impl Iterator<Item = &Clause> {
        self.clauses.iter().flat_map(|c| match c {
            Clause::Subquery { clauses, .. } => clauses.as_slice(),
            _ => std::slice::from_ref(c),
        })
    }
}

/// Which outer variables a `CALL { }` reads.
#[derive(Debug, Clone, PartialEq)]
pub enum Imports {
    /// `CALL (*) { }`.
    All,
    /// `CALL (a, b) { }`: visible in the whole body.
    Named(Vec<Name>),
    /// `CALL { }`: each part may start with `WITH a, b`.
    With,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Clause {
    /// A read-only `CALL { }`. Its RETURNs add their columns to the outer scope.
    Subquery {
        clauses: Vec<Clause>,
        imports: Imports,
        span: Span,
    },
    Match(Match),
    Unwind(Unwind),
    With(Projection),
    Return(Projection),
    /// `CALL db.index.fulltext.queryNodes(..)` or `CALL db.index.vector.queryNodes(..)`; other
    /// procedures are refused while lowering.
    Call(Call),
    Create(Create),
    Merge(Box<Merge>),
    /// `SET` or `REMOVE`.
    Set(Set),
    Delete(Delete),
    /// `UNION` or `UNION ALL` between two parts of a query: the clauses before it end with the
    /// `RETURN` of one part, and those after it are the next, with its own variables. Every
    /// `Union` of one query has the same `all`.
    Union {
        all: bool,
        span: Span,
    },
}

/// `DELETE` or `DETACH DELETE`, with its targets as written.
#[derive(Debug, Clone, PartialEq)]
pub struct Delete {
    pub detach: bool,
    pub targets: Vec<Expr>,
    pub span: Span,
}

/// The items of a `SET` or a `REMOVE`, in the order written.
#[derive(Debug, Clone, PartialEq)]
pub struct Set {
    pub items: Vec<SetItem>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SetItem {
    /// `variable.key = value`, or with no value `REMOVE variable.key`.
    Property {
        variable: Name,
        key: Name,
        value: Option<Expr>,
        span: Span,
    },
    /// `variable = value`, which replaces the properties, or `variable += value`.
    Map {
        variable: Name,
        value: Expr,
        replace: bool,
        span: Span,
    },
}

/// `CREATE`: its patterns, each a node or a chain of nodes and relationships.
#[derive(Debug, Clone, PartialEq)]
pub struct Create {
    pub patterns: Vec<PathPattern>,
    pub span: Span,
}

/// `MERGE`: one pattern, and the items of its `ON CREATE SET` and `ON MATCH SET` actions,
/// each in the order written.
#[derive(Debug, Clone, PartialEq)]
pub struct Merge {
    pub pattern: PathPattern,
    pub on_create: Vec<SetItem>,
    pub on_match: Vec<SetItem>,
    /// For `CALL apoc.merge.relationship`, which is read as a `MERGE`.
    pub call: Option<Box<MergeCall>>,
    pub span: Span,
}

/// What a call of `apoc.merge.relationship` has that a `MERGE` as written has not.
#[derive(Debug, Clone, PartialEq)]
pub struct MergeCall {
    /// The type where it is not a string written out; the pattern then names no type.
    pub type_value: Option<Expr>,
    /// `onCreateProps` where it is not a map written out, whose entries are in `on_create`.
    pub create_map: Option<Expr>,
}

/// `CALL procedure(arguments) YIELD field [AS variable], .. [WHERE predicate]`. A standalone
/// call is lowered to this clause and a `RETURN` of what it yields.
#[derive(Debug, Clone, PartialEq)]
pub struct Call {
    /// The name with its namespace joined by `.`.
    pub procedure: Name,
    pub arguments: Vec<Expr>,
    /// The fields and the variables they bind (the field's name when there is no alias).
    /// Empty when the statement yields nothing: only a standalone call may do that.
    pub yields: Vec<(Name, Name)>,
    pub where_clause: Option<Expr>,
    pub span: Span,
}

/// `MATCH` or `OPTIONAL MATCH`, with its comma-separated patterns and its `WHERE`.
#[derive(Debug, Clone, PartialEq)]
pub struct Match {
    pub optional: bool,
    pub patterns: Vec<PathPattern>,
    /// The `WHERE` of the `MATCH`; after a `SEARCH` it filters the hits, in either position.
    pub where_clause: Option<Expr>,
    /// Cypher 25's `SEARCH` subclause.
    pub search: Option<Box<SearchSubclause>>,
    pub span: Span,
}

/// `SEARCH n IN (VECTOR INDEX name FOR query [WHERE filter] LIMIT k) [SCORE AS s]`.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchSubclause {
    pub variable: Name,
    /// `VECTOR INDEX`; the other form is `FULLTEXT INDEX`.
    pub vector: bool,
    /// The index name: a literal, or `None` for a parameter.
    pub index: Option<Name>,
    pub query: Expr,
    /// `WHERE` inside the parentheses: the filter of the search itself.
    pub filter: Option<Expr>,
    /// `SKIP`, which the subclause does not build.
    pub skip: Option<Expr>,
    pub limit: Expr,
    pub score: Option<Name>,
    pub span: Span,
}

/// `UNWIND expression AS variable`.
#[derive(Debug, Clone, PartialEq)]
pub struct Unwind {
    pub expression: Expr,
    pub variable: Name,
    pub span: Span,
}

/// A node, then zero or more relationship and node pairs.
#[derive(Debug, Clone, PartialEq)]
pub struct PathPattern {
    /// The name of the path, as in `MATCH path = (a)-[*1..3]->(b)`; only a `MATCH` may name one.
    pub variable: Option<Name>,
    /// `shortestPath((a)-[*..n]->(b))`.
    pub shortest: bool,
    pub start: NodePattern,
    pub steps: Vec<(RelationshipPattern, NodePattern)>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodePattern {
    pub variable: Option<Name>,
    /// The labels the node must all carry, as in `(n:Entity:Person)`; empty for none.
    pub labels: Vec<Name>,
    pub properties: Option<Properties>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq, Eq, Copy)]
pub enum Direction {
    /// `-[]->`
    Out,
    /// `<-[]-`
    In,
    /// `-[]-` or `<-[]->`
    Either,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelationshipPattern {
    pub variable: Option<Name>,
    /// Empty for any type; several for `[:A|B]`.
    pub types: Vec<Name>,
    pub direction: Direction,
    /// `Some` for `*m..n`; without an upper bound, the upper bound is [`Length::UNBOUNDED`].
    pub length: Option<Length>,
    pub properties: Option<Properties>,
    pub span: Span,
}

/// The bounds of `*m..n`, both inclusive. `*n` is `n..n` and `*..n` is `1..n`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Length {
    pub min: u32,
    pub max: u32,
}

impl Length {
    /// The upper bound of `*`, `*m..`: no bound.
    pub const UNBOUNDED: u32 = u32::MAX;

    pub fn unbounded(self) -> bool {
        self.max == Self::UNBOUNDED
    }
}

/// `{key: value, ...}` or `$map` in a node or relationship pattern.
#[derive(Debug, Clone, PartialEq)]
pub enum Properties {
    Map(Vec<(Name, Expr)>),
    Parameter(Name),
}

/// The body of `WITH` and `RETURN`. `where_clause` is only set for `WITH`.
#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    pub distinct: bool,
    /// `RETURN *` or `WITH *`, followed by `items` when both are written.
    pub star: bool,
    pub items: Vec<ProjectionItem>,
    pub order_by: Vec<SortItem>,
    pub skip: Option<Expr>,
    pub limit: Option<Expr>,
    pub where_clause: Option<Expr>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionItem {
    pub expression: Expr,
    pub alias: Option<Name>,
    /// The expression as written, which is the column name when there is no alias.
    pub text: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SortItem {
    pub expression: Expr,
    pub descending: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Expr {
    pub kind: ExprKind,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExprKind {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    String(String),
    List(Vec<Expr>),
    Map(Vec<(Name, Expr)>),
    Parameter(String),
    Variable(String),
    /// `base.key`
    Property(Box<Expr>, Name),
    /// `list[index]` or `map[key]`
    Index(Box<Expr>, Box<Expr>),
    Unary(UnaryOp, Box<Expr>),
    Binary(BinaryOp, Box<Expr>, Box<Expr>),
    /// `IS NULL`, or `IS NOT NULL` when `negated`.
    IsNull {
        negated: bool,
        operand: Box<Expr>,
    },
    /// A function call. `name` keeps the namespace, as in `db.labels`.
    Function {
        name: Name,
        distinct: bool,
        arguments: Vec<Expr>,
    },
    /// `count(*)`
    CountStar,
    /// `CASE [subject] WHEN .. THEN .. [ELSE ..] END`
    Case {
        subject: Option<Box<Expr>>,
        branches: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
    /// `any(x IN list WHERE predicate)`, and `all`, `none`, `single`.
    Quantifier {
        kind: QuantKind,
        variable: Name,
        list: Box<Expr>,
        predicate: Box<Expr>,
    },
    /// `[x IN list WHERE predicate | projection]`, both parts optional.
    ListComprehension {
        variable: Name,
        list: Box<Expr>,
        predicate: Option<Box<Expr>>,
        projection: Option<Box<Expr>>,
    },
    /// A pattern used as a predicate in `WHERE`.
    Pattern(Box<PathPattern>),
    /// `EXISTS { pattern [WHERE predicate] }`, or `COUNT { .. }` when `count`; `MATCH` may be
    /// written before the pattern.
    Subquery {
        count: bool,
        patterns: Vec<PathPattern>,
        where_clause: Option<Box<Expr>>,
    },
    /// `n {.a, .*, b: expr, c}`
    MapProjection {
        base: Name,
        items: Vec<MapProjectionItem>,
    },
}

/// The list predicates `any`, `all`, `none`, and `single`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuantKind {
    Any,
    All,
    None,
    Single,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Not,
    Negate,
    Plus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    Or,
    Xor,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    StartsWith,
    EndsWith,
    Contains,
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Power,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MapProjectionItem {
    /// `.*`
    AllProperties,
    /// `.key`
    Property(Name),
    /// `key: expression`
    Entry(Name, Expr),
    /// `variable`, which projects as `variable: variable`
    Variable(Name),
}

/// What one statement is: a query (a read or a write), or a schema command.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    Query(Query),
    Schema(Schema),
}

/// `CREATE INDEX [name] IF NOT EXISTS FOR (n:Label) ON (n.a, n.b)`, the same on a relationship
/// type (`FOR ()-[r:TYPE]-()`), `CREATE CONSTRAINT [name] IF NOT EXISTS FOR (n:Label) REQUIRE
/// n.a IS UNIQUE`, `CREATE FULLTEXT INDEX [name] IF NOT EXISTS FOR (n:Label) ON EACH [n.a, n.b]`,
/// `CREATE VECTOR INDEX [name] IF NOT EXISTS FOR (n:Label) ON n.a`, or `DROP INDEX name [IF
/// EXISTS]` and `DROP CONSTRAINT name [IF EXISTS]`. Every other schema command is refused while
/// lowering.
#[derive(Debug, Clone, PartialEq)]
pub struct Schema {
    pub kind: SchemaKind,
    /// The name given in the statement, if any (always one for a `DROP`).
    pub name: Option<Name>,
    /// The label or type of a `CREATE`; for a `DROP`, the name again, as a label.
    pub target: SchemaTarget,
    /// The property keys, in the order written (none for a `DROP`).
    pub properties: Vec<Name>,
    /// The entries of `OPTIONS {indexConfig: {...}}` of a full-text or vector index, keys as
    /// written (`vector.dimensions`).
    pub options: Vec<(Name, SchemaValue)>,
    /// Whether `IF NOT EXISTS` was written.
    pub if_not_exists: bool,
    /// The type of an `IS :: TYPE` constraint, as the parser normalises it (`INTEGER`,
    /// `LOCAL DATETIME`).
    pub type_name: Option<String>,
    pub span: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaKind {
    /// A key constraint (`IS NODE KEY`), built by the graph schema (#511).
    Key,
    /// A `IS NOT NULL` constraint, built by the graph schema (#511).
    NotNull,
    /// A `IS :: TYPE` constraint, built by the graph schema (#511).
    Type,
    /// A range index.
    Index,
    /// A uniqueness constraint.
    Unique,
    /// A full-text index.
    FullText,
    /// A vector index.
    Vector,
    /// `DROP INDEX`, with whether `IF EXISTS` was written.
    DropIndex { if_exists: bool },
    /// `DROP CONSTRAINT`, with whether `IF EXISTS` was written.
    DropConstraint { if_exists: bool },
}

/// A value in the `OPTIONS` of a schema command.
#[derive(Debug, Clone, PartialEq)]
pub enum SchemaValue {
    Integer(i64),
    String(String),
    Boolean(bool),
}

#[derive(Debug, Clone, PartialEq)]
pub enum SchemaTarget {
    Label(Name),
    RelationshipType(Name),
}
