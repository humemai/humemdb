//! The plan: a small tree of relational operators over the mapped tables, built from a bound
//! query, and the expressions they compute.
//!
//! A `MATCH` becomes one projection per way its patterns can be matched (a choice of relationship
//! source and direction for each relationship, a length for each variable-length one), joined
//! with `UNION ALL` when there is more than one, and then joined to what the clauses before it
//! produced. Inside one `MATCH` two relationships of the same source never bind the same row
//! (Cypher's relationship uniqueness). Every variable has the same columns in each of those
//! projections: an identity, a label or type, and its properties, null where a source has none.
//! Once the plan is built, [`crate::prune`] drops the columns nothing reads and the joins to node
//! tables whose key alone is read and is held by a relationship row (#115).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use crate::functions::{ROUNDINGS, rounding};
use crate::mapping::{
    Collation, End, Mapping, Packed, RelationshipOrigin, SearchIndex, SearchKind, Similarity,
    ValueType,
};
use crate::resolve::{
    Agg, Apoc, BinaryOp, Bound, Clause, Expr, Func, MetaData, Path, Projection, RelChoice, Search,
    Step, Type, UnaryOp, VarId, VarKind, VectorRead,
};
use crate::syntax::{self, Span};
use crate::temporal::Form;
use crate::{Error, VectorType};

mod dijkstra;
pub use dijkstra::Neighbours;
mod graph;
pub use graph::Tables;

#[derive(Debug, Clone, PartialEq)]
pub enum Plan {
    /// One row and no columns.
    Unit,
    Scan {
        table: String,
        alias: String,
    },
    /// One more table joined to the input, on a reference (`on` is `Bool(true)` when the
    /// predicates are in a `Filter` above).
    Expand {
        input: Box<Plan>,
        table: String,
        alias: String,
        on: SExpr,
    },
    /// The input joined with a derived relation; `outer` keeps the input rows that match
    /// nothing (`OPTIONAL MATCH`).
    Join {
        left: Box<Plan>,
        right: Box<Plan>,
        outer: bool,
        on: SExpr,
        /// The rows keep the order of `left`, which SQLite reads first (`CROSS JOIN`): set where
        /// ordered rows became a table of their own (see [`crate::seed`]).
        in_order: bool,
    },
    /// One row per element of a JSON list, the element in column `value` of `alias`.
    Unwind {
        input: Box<Plan>,
        list: SExpr,
        alias: String,
    },
    Filter {
        input: Box<Plan>,
        predicate: SExpr,
    },
    Project {
        input: Box<Plan>,
        items: Vec<(SExpr, String)>,
        distinct: bool,
    },
    Aggregate {
        input: Box<Plan>,
        items: Vec<(SExpr, String)>,
        group_by: Vec<SExpr>,
        distinct: bool,
    },
    /// Sort keys, `true` for descending. Cypher puts nulls last in ascending order.
    Sort {
        input: Box<Plan>,
        keys: Vec<(SExpr, bool)>,
    },
    Limit {
        input: Box<Plan>,
        skip: Option<SExpr>,
        limit: Option<SExpr>,
    },
    /// Projections with the same columns, one after the other: `UNION ALL`, or with `distinct`
    /// `UNION`, which keeps one of the rows that are equal. `distinct` says for each column
    /// whether it is JSON text of any value, where equal numbers are written in two ways.
    Union {
        inputs: Vec<Plan>,
        distinct: Option<Vec<bool>>,
    },
    /// The statement `body` after the tables of rows it names, each computed once (#1037).
    With {
        rows: Vec<(String, Plan)>,
        body: Box<Plan>,
    },
    /// A projection used as a table.
    Derived {
        input: Box<Plan>,
        alias: String,
    },
    /// The hits of a search index, as a table with the columns `key` (the node key) and
    /// `score`.
    Search {
        search: SearchPlan,
        alias: String,
    },
    /// The nodes within a bounded number of relationships of the start nodes, with the length of
    /// the shortest way there (#668), as a table with the columns `s1..sN` (the key of the start
    /// node), `k1..kN` (the key of the node reached), and `d` (the length).
    Reach {
        reach: Box<ReachPlan>,
        alias: String,
    },
    /// Each row of `input` with the minimum total cost between two of its nodes, as the column
    /// `weight` of `alias`; no row when no path leads there (`CALL apoc.algo.dijkstra`, #1179).
    Cheapest {
        input: Box<Plan>,
        neighbours: Box<Neighbours>,
        /// The state of the start, then the state of the end.
        args: Vec<SExpr>,
        alias: String,
    },
    /// `input` joined to the table function of [`crate::graph`] as `alias`, with the columns
    /// `state` and `value`, for every node of `tables` (`CALL page_rank`, #1369).
    Graph {
        input: Box<Plan>,
        tables: Box<Tables>,
        alias: String,
    },
    /// The paths of a variable-length pattern without an upper bound (#939), as a table with the
    /// columns `s1..sN` (the key of the node a path starts at), `k1..kN` (the key of the node it
    /// ends at), `d` (its length), and `u` (the relationships it holds).
    Walk {
        walk: Box<WalkPlan>,
        alias: String,
    },
}

/// A walk over the relationships of a pattern, written as one recursive statement, with one row
/// for each path that uses no relationship twice (Cypher's relationship uniqueness, which also
/// ends the walk on a cycle). Nodes may repeat. A state is a node (`t`, `k1..kN`), the start of
/// its path, the length, and the relationships used so far.
#[derive(Debug, Clone, PartialEq)]
pub struct WalkPlan {
    /// The number of key columns of a state: the widest key of the node tables it can be on.
    pub width: usize,
    /// The name of the recursive table, which the steps scan.
    pub cte: String,
    /// The start states: a projection of `s1..sN`, `t`, `k1..kN`, `d` (0), and `u`.
    pub seed: Plan,
    /// One projection with the same columns for each relationship that a step can take: the
    /// states joined to it, built by the same join as one hop of a pattern.
    pub steps: Vec<Plan>,
    /// The least length of a path, and the node table that it ends on.
    pub lo: u32,
    pub end: usize,
    /// Whether the statement reads the relationships of a path (`u`), to keep them apart from
    /// those of the rest of the `MATCH`: without it they are not carried out of the walk.
    pub used: bool,
    /// The database allows a node at most one relationship to go on by, in one direction,
    /// so that its paths there are a line and not a tree of choices (see [`crate::walk_ends::one_way`]).
    pub one_way: bool,
    /// SQLite may build an index of the walk by its two ends, and only by them (see
    /// [`crate::walk_ends`]).
    pub by_ends: bool,
}

/// Whether a read could be heavy enough to be worth asking a router for the copy (#49): a plan of
/// tables only that aggregates, or joins three tables or more (a pattern over the whole graph).
/// A read that starts from one node, fixed by an equality of its key with a constant or a parameter
/// ([`Planned::key_seeded`]), is never one: only the node key counts, since an equality on another
/// property may select many rows. It is decided once, with the program, so that a lookup pays
/// nothing for it. A search, a shortest path (`Reach`), a path without an upper bound (`Walk`), a `UNION ALL`, or an `UNWIND` is never one:
/// those forms stay on the engine that has their functions.
pub fn may_scan(plan: &Plan) -> bool {
    #[derive(Default)]
    struct Seen {
        aggregate: bool,
        joins: usize,
        other: bool,
    }
    fn walk(p: &Plan, s: &mut Seen) {
        match p {
            Plan::Unit | Plan::Scan { .. } => {}
            Plan::Expand { input, .. } => {
                s.joins += 1;
                walk(input, s);
            }
            Plan::Join { left, right, .. } => {
                s.joins += 1;
                walk(left, s);
                walk(right, s);
            }
            Plan::Filter { input, .. }
            | Plan::Project { input, .. }
            | Plan::Sort { input, .. }
            | Plan::Limit { input, .. }
            | Plan::Derived { input, .. } => walk(input, s),
            Plan::With { rows, body } => {
                rows.iter().for_each(|(_, p)| walk(p, s));
                walk(body, s);
            }
            Plan::Aggregate { input, .. } => {
                s.aggregate = true;
                walk(input, s);
            }
            Plan::Union { .. }
            | Plan::Unwind { .. }
            | Plan::Search { .. }
            | Plan::Reach { .. }
            | Plan::Cheapest { .. }
            | Plan::Graph { .. }
            | Plan::Walk { .. } => s.other = true,
        }
    }
    let mut s = Seen::default();
    walk(plan, &mut s);
    !s.other && (s.aggregate || s.joins >= 2)
}

/// A breadth-first search over the relationships of a pattern, written as one recursive
/// statement. A state is a node: its node table (`t`) and its key (`k1..kN`, null past the key's
/// width), and the start it came from. The depth is carried under a collation that finds every
/// depth equal ([`functions::ANY_DEPTH`]), so `UNION` keeps the first row of a node and drops
/// every later one: a node is expanded once, and the work grows with the relationships, never
/// with the paths, also without an upper bound (#668, #939).
#[derive(Debug, Clone, PartialEq)]
pub struct ReachPlan {
    /// The number of key columns of a state: the widest key of the node tables it can be on.
    pub width: usize,
    /// The start states: a projection of `s1..sN`, `t`, and `k1..kN`. It may read columns of
    /// the statement around it, when the search is a subquery of one row.
    pub seed: Box<Plan>,
    /// The relationships that a step can take.
    pub edges: Vec<ReachEdge>,
    /// The bounds of the length, both inclusive; the search stops expanding at `hi`, unless it
    /// is [`Length::UNBOUNDED`](crate::syntax::ast::Length::UNBOUNDED). `lo` is 0 or 1: with 1, a
    /// start that is reached again, round a cycle, is a second state.
    pub lo: u32,
    pub hi: u32,
    /// The node table that the search ends on.
    pub end: usize,
    /// When the one start and the one end are known (both are named by their whole key), the
    /// test of the end over the state, `r` being the state: the search stops at the first state
    /// that passes, which is on the shortest way, since the recursive select is ordered by the depth.
    /// The stop, too, may read columns of the statement around the search.
    pub stop: Option<SExpr>,
}

/// One relationship source, read in one direction, as a step from a node table to another.
#[derive(Debug, Clone, PartialEq)]
pub struct ReachEdge {
    pub table: String,
    pub from_label: usize,
    /// The columns of `table` that hold the key of the node the step starts at, in key order.
    pub from: Vec<String>,
    pub to_label: usize,
    pub to: Vec<String>,
    /// The node tables of the two ends, each with its key columns.
    pub from_node: (String, Vec<String>),
    pub to_node: (String, Vec<String>),
    /// What the row of `table`, named `e`, must pass for the step to be taken.
    pub test: Option<SExpr>,
}

/// The key table of a search index over a node table whose key is not an integer: its `rid` is
/// the `rowid` of the FTS5 table or the row id of the vector index, and its `key` the node key.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyTable {
    pub table: String,
    /// The node table, and its key column: an entry whose node row is gone is not a hit.
    pub node: String,
    pub column: String,
}

/// The table a search index ranks: a node table (an index of `mapping.nodes`) or an edge table
/// (an index of `mapping.relationships`), whose rows are relationships.
#[derive(Debug, Clone, Copy)]
enum Ranked {
    Node(usize),
    Edge(usize),
}

/// What the index ranks. An index that does not fit its table (#817), or whose table the mapping
/// does not have, is refused: no source is a made-up position.
fn ranked(text: &str, mapping: &Mapping, index: &SearchIndex) -> Result<Ranked, Error> {
    let why = match (
        mapping.broken_index(&index.name),
        mapping.node_of(&index.table),
        mapping.edge_of(&index.table),
    ) {
        (Some(fix), _, _) => fix.to_owned(),
        (None, Some(label), _) => return Ok(Ranked::Node(label)),
        (None, None, Some(source)) => return Ok(Ranked::Edge(source)),
        (None, None, None) => format!(
            "the index {0} ranks the table {1}, which the mapping does not have: run DROP INDEX \
             {0}, and create it again on the table",
            index.name, index.table
        ),
    };
    Err(syntax::refuse_with(text, "search.index.stale", Span::default(), why).into())
}

/// One search over an FTS5 table or a vector index.
#[derive(Debug, Clone, PartialEq)]
pub enum SearchPlan {
    /// `MATCH` ranked by `bm25()`, the score `-bm25()`; on a `trigram` table a query shorter than
    /// three characters reads `columns` with `LIKE` instead, with the score 0.
    FullText {
        table: String,
        columns: Vec<String>,
        query: SExpr,
        limit: Option<SExpr>,
        keys: Option<KeyTable>,
    },
    /// The `k` nearest rows by the vector index `index`, the score computed from `column` of the
    /// row as Neo4j computes it for `similarity`. `query` is JSON text.
    Vector {
        index: String,
        /// The table that the index ranks, its key column, and the column that holds the vector.
        node: String,
        key: String,
        column: String,
        similarity: Similarity,
        query: SExpr,
        k: SExpr,
        keys: Option<KeyTable>,
        /// The filter inside a `SEARCH` subclause, and how the `k` nearest of the rows it
        /// selects are found.
        selection: Option<Box<Selection>>,
    },
}

/// The rows that a filtered vector search ranks.
#[derive(Debug, Clone, PartialEq)]
pub struct Selection {
    /// The alias that `filter` reads the table by.
    pub alias: String,
    pub filter: SExpr,
    /// The filter is only the endpoint check of an edge table (no filter of the caller). The
    /// plain `k` nearest rows of the index answer when all of them pass it; the plan
    /// above runs only when one does not.
    pub endpoints_only: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SExpr {
    Column {
        alias: String,
        name: String,
    },
    /// A column declared with the collation of the second field, not `BINARY`: compared
    /// exactly, as Cypher compares it (`COLLATE BINARY`).
    Exact(Box<SExpr>, Collation),
    /// The side of a key comparison that takes the collation of the column it references.
    Collate(Box<SExpr>, Collation),
    /// An output column of the same projection (in a sort key).
    Out(String),
    Null,
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
    /// The value of `Planned::binds[i]`.
    Param(usize),
    Not(Box<SExpr>),
    Neg(Box<SExpr>),
    /// A value that no index is searched by: SQLite's unary `+` (`for_where`).
    Unindexed(Box<SExpr>),
    Binary(SqlOp, Box<SExpr>, Box<SExpr>),
    IsNull(bool, Box<SExpr>),
    Call(SqlFn, Vec<SExpr>),
    Agg {
        func: SqlAgg,
        distinct: bool,
        arg: Option<Box<SExpr>>,
        filter: Option<Box<SExpr>>,
    },
    Case {
        subject: Option<Box<SExpr>>,
        branches: Vec<(SExpr, SExpr)>,
        otherwise: Option<Box<SExpr>>,
    },
    /// `CASE WHEN guard THEN then END`, where `guard` is the test of the stored type that
    /// `is_number` builds (#316). Only this node may become `then AND guard` in a `WHERE`
    /// (`for_where`), in a `WHERE` or in the `ON` of an `OPTIONAL MATCH`: a user's `CASE` keeps
    /// its lazy evaluation.
    NumberGuard(Box<SExpr>, Box<SExpr>),
    /// The left side is an element of the JSON list on the right.
    /// `x IN` the elements of a JSON list, only those whose JSON type is one of the third
    /// field's when it is set (SQLite would convert `'1'` to `1` for an `INTEGER` column).
    InList(Box<SExpr>, Box<SExpr>, Option<&'static str>),
    InValues(Box<SExpr>, Vec<SExpr>),
    Exists(Box<Plan>),
    /// `x IN` the one column of a query: the keys that the earlier rows of a read hold (#1037).
    InRows(Box<SExpr>, Box<Plan>),
    /// A query of one row and one column, as a value: the count of `COUNT { }`.
    Scalar(Box<Plan>),
    /// `any`, `all`, `none`, or `single` over the elements of a JSON list, which `alias.value`
    /// names in the predicate.
    Quant {
        kind: crate::syntax::ast::QuantKind,
        list: Box<SExpr>,
        alias: String,
        pred: Box<SExpr>,
    },
    /// `item` of each element of a JSON list that passes `pred`, as a JSON list in the same
    /// order; null for a null list. `alias.value` names the element.
    Comprehension {
        list: Box<SExpr>,
        alias: String,
        pred: Option<Box<SExpr>>,
        item: Box<SExpr>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlOp {
    And,
    Or,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlFn {
    Lower,
    Upper,
    Trim,
    LTrim,
    RTrim,
    Abs,
    Coalesce,
    Length,
    /// The state of a node, `humemdb_state(t, k1, .., kN)` ([`crate::dijkstra::STATE`]).
    State,
    /// The JSON type of the value at a path: `true`, `integer`, `real`, `text`, `array`, ...
    JsonType,
    /// A value as Cypher's text, a float in Java's form (`functions::TEXT`).
    CastText,
    CastInteger,
    CastReal,
    /// `CAST(x AS BLOB)`: with `''`, the smallest blob, which every number and text sorts before.
    CastBlob,
    StartsWith,
    EndsWith,
    Contains,
    /// A boolean as `true`, `false` or null, as text.
    BoolText,
    /// An identity array. Only binary key components need a JSON tag.
    KeyArray,
    /// Decode one component of an identity array to its SQL storage class.
    KeyPart(usize),
    /// `row_number()`: with no argument over all rows, else over the rows that have the first
    /// argument, in the order of the others, where bit `i` makes the `i`th of them descending.
    RowNumber(u64),
    JsonArray,
    JsonObject,
    /// Text that holds JSON, marked as JSON so that it nests.
    Json,
    /// A boolean as JSON `true` or `false`.
    JsonBool,
    /// The value at a JSON path.
    JsonGet,
    /// `json_quote(a)`: a value as JSON text.
    JsonQuote,
    /// Quote a text for comparison but keep SQL NULL for coalesce.
    JsonString,
    /// JSON text, or SQL NULL where it is the JSON `null`.
    JsonPresent,
    /// `a -> path`: the value at a JSON path as JSON text, so that it nests as it is.
    JsonSub,
    JsonSet,
    JsonLength,
    /// An object without its null members.
    JsonDropNulls,
    /// `json_patch(target, patch)`: the members of `patch` over `target`.
    /// Cypher's `floor()`: a float, exact for any finite double.
    Floor,
    /// Cypher's `round()`: a float, halves rounded up (`-2.5` to `-2.0`), as Neo4j does.
    Round,
    /// `substr`, with the start already made 1-based.
    Substr,
    Replace,
    /// Cypher's `split()` by a delimiter that is not empty: every part kept, empty ones too.
    Split,
    /// SQLite's `typeof()`, for Cypher's order between types.
    TypeOf,
    /// The keys of a JSON object, sorted, as a JSON array.
    Keys,
    /// `+`, `-`, `*`, and unary minus that raise on integer overflow (`functions::ADD` and on),
    /// and refuse a result that is NaN.
    CheckedAdd,
    CheckedSub,
    CheckedMul,
    /// `^` with a literal exponent from 1 to 16 (`functions::POW`).
    Pow,
    CheckedNeg,
    /// `functions::SAME_ENDS`.
    SameEnds,
    /// The name of a relationship in the list of those a walk holds: its source and the key of
    /// its row, with no comma.
    WalkToken(usize),
    /// Whether the list (the first argument) does not hold the token (the second).
    WalkUnused,
    /// The list with the token added.
    WalkAppend,
    /// Whether two lists hold no token in common.
    WalkDisjoint,
    /// A checked operation that reads null where it would raise (`functions::TRY_ADD` and on),
    /// in an index bound only (`index_bound`).
    Try(&'static str),
    /// `coalesce(bound, v)`, where `v` is before every value (`false`) or after every number and
    /// string (`true`): a bound that could not be computed leaves no row out (`index_bound`).
    OpenBound(bool),
    /// `/` as Neo4j computes it (`functions::DIV`).
    CheckedDiv,
    /// `vector.similarity.cosine()` and `.euclidean()` (`functions::VECTOR_COSINE`).
    VectorCosine,
    VectorEuclidean,
    /// A vector column as the JSON list it holds (`functions::VECTOR_TEXT`).
    VectorText,
    /// Validate the stored bytes before decoding a vector for a path list.
    VectorReadable,
    /// A list read beside a vector column, as the column reads (`functions::VECTOR_LIST`).
    VectorList(VectorType),
    /// A list beside a vector whose precision varies by row.
    VectorListMixed,
    /// The smallest number of `ROUNDINGS` over the keys of an unwound collect().
    PartitionPrecision,
    /// A list as the blob a vector column stores, checked (`functions::VECTOR_BLOB`).
    VectorBlob(VectorType),
    /// Date maths (`functions::SHIFT`, `DURATION_PART`, and `DATE_PART`).
    Shift,
    DurationPart,
    DatePart,
    /// `functions::FROM_EPOCH`.
    FromEpoch,
    /// A JSON list of bytes as the blob of them (`functions::BYTES_BLOB`).
    BytesBlob,
    /// [`SqlFn::DatePart`] with `date` of a mapped property: the argument is what a column
    /// stores, so its index bounds the comparison (`date_bounds`). A value that the statement
    /// computed may be the key of an offset, whose text does not start with its own date.
    DateOfColumn,
    /// A value of a numeric column that a sum or an average reads (`functions::NUMBER_ONLY`).
    NumberOnly,
    /// A text column that holds a JSON object or null: it is the value, else the statement fails
    /// with the message of the second argument.
    JsonObjectText,
    /// `functions::MAP_ONLY`.
    MapOnly,
    /// `functions::TYPE_FAIL` and `functions::REFUSE_SCALAR`.
    TypeFail,
    RefuseScalar,
    /// A function of [`crate::functions`], by its name.
    Registered(&'static str),
    /// `functions::TEXT_LENGTH`.
    TextLength,
    /// `functions::TO_INTEGER`.
    ToInteger,
    /// `functions::TO_FLOAT`.
    ToFloat,
    /// `functions::JSON_EQUAL`.
    JsonEqual,
    /// `functions::JSON_IN`.
    JsonIn,
    /// Compare arguments directly, without combining stored values as one SQL string.
    JsonInValues,
    /// `functions::JSON_IN_ITEM`.
    JsonInItem,
    /// `json_valid`.
    JsonValid,
    /// Beside a `sum()` that is null: refuses a sum that is NaN (`functions::SUM_NAN`).
    SumNan,
    /// An `avg()` and its `count()`, refused when the mean is not finite (`functions::AVG`).
    CheckedAvg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlAgg {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    /// `collect()`: a JSON array.
    JsonArray,
}

/// One placeholder of the SQL: the parameter, and whether it is sent as JSON text (a list or a
/// map) or as a plain value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bind {
    pub parameter: String,
    pub json: bool,
    /// Set when the placeholder is the value of `humemdb_vector_blob`, with the dimensions that
    /// call declares (`Some(None)`: any number). A list of numbers that is a whole vector of
    /// those dimensions is then sent as the blob of 32-bit floats it packs to, with no JSON text
    /// between (#490); any other value is sent as `json` says, and `humemdb_vector_blob` checks it.
    pub vector: Option<Option<i64>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Planned {
    pub plan: Plan,
    pub binds: Vec<Bind>,
    pub columns: Vec<(String, Type)>,
    /// For each of `columns`, the layout of its SQL columns when it is a node or relationship
    /// returned as typed columns ([`crate::Column::entity`]); empty when none is.
    pub entities: Vec<Option<crate::EntityColumns>>,
    /// Some node is fixed by an equality of its key with a constant or a parameter: a read from
    /// one node, which is not a scan ([`may_scan`]).
    pub key_seeded: bool,
    /// A recursive walk is used somewhere in the statement, an `EXISTS` or a
    /// `COUNT` included: its SQL is SQLite's, so the statement gets no copy form.
    pub walked: bool,
    /// Checks to run before the query, without binds: a row is the Neo4j code and the message
    /// of the error to raise (a temporal column that a comparison reads and that may hold
    /// another form, a search index whose table or extension is missing).
    pub checks: Vec<String>,
}

/// The Neo4j code of a search whose index cannot be read.
pub(crate) const SEARCH_FAILED: &str = "Neo.ClientError.Procedure.ProcedureCallFailed";

fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A check that raises `message` unless `condition` holds.
fn check(condition: &str, message: &str) -> String {
    format!(
        "SELECT {}, {} WHERE NOT ({condition})",
        sql_text(SEARCH_FAILED),
        sql_text(message)
    )
}

/// A single group, or duplicate removal on constant columns, leaves at most one row.
/// For other projections only a literal LIMIT bounds the result independently of the data.
fn call_limit(p: &Projection, dedup: bool) -> Option<i64> {
    if (p.aggregating || p.distinct || dedup)
        && p.items.iter().all(|item| {
            item.aggregate
                || matches!(
                    item.expr,
                    Expr::Null
                        | Expr::Bool(_)
                        | Expr::Int(_)
                        | Expr::Float(_)
                        | Expr::Str(_)
                        | Expr::Param(..)
                )
        })
    {
        return Some(1);
    }
    match p.limit {
        Some(Expr::Int(n)) if n >= 0 => Some(n),
        _ => None,
    }
}

/// Most SQL expression nodes, counted as often as the SQL writes them, in the expressions of
/// one statement. SQLite takes some 40 bytes of memory for each byte of SQL.
const MAX_EXPRESSION_NODES: usize = 100_000;

/// The nodes of `e` as its SQL has them, and one more for each 16 bytes of a text.
fn nodes(e: &mut SExpr) -> usize {
    let [first, rest] = crate::render::copies(e);
    let mut n = match e {
        SExpr::Str(s) => 1 + s.len() / 16,
        SExpr::Exists(p) | SExpr::Scalar(p) | SExpr::InRows(_, p) => 1 + plan_nodes(p),
        _ => 1,
    };
    for (i, x) in crate::prune::subexprs(e).into_iter().enumerate() {
        let copies = if i == 0 { first } else { rest };
        n = n.saturating_add(nodes(x).saturating_mul(copies));
    }
    n
}

fn plan_nodes(p: &mut Plan) -> usize {
    let (exprs, inputs) = crate::prune::parts(p);
    let mut n: usize = 0;
    for e in exprs {
        n = n.saturating_add(nodes(e));
    }
    for input in inputs {
        n = n.saturating_add(plan_nodes(input));
    }
    n
}

/// The check that refuses an unread product above MAX_UNREAD_PRODUCT (#389, #404).
/// Count the inputs separately, so checking never requires building the product.
fn unread_product_check(tables: &[String], outer: &[String], limit: Option<i64>) -> String {
    let count = |mut tables: Vec<&String>| {
        tables.sort();
        tables
            .iter()
            .map(|t| format!("(SELECT count(*) FROM {})", crate::render::quote(t)))
            .collect::<Vec<_>>()
            .join(" * ")
    };
    let (product, before) = if let Some(limit) = limit {
        (
            format!(
                "min({}, {limit}) * {}",
                count(tables.iter().collect()),
                count(outer.iter().collect())
            ),
            format!(
                "unread node patterns after a CALL branch limited to {limit} rows may repeat rows here "
            ),
        )
    } else {
        (
            count(tables.iter().chain(outer).collect()),
            format!(
                "{} node patterns of this statement have no relationship, no name, and no property, so each only repeats every row once for every row of its table, here ",
                tables.len() + outer.len()
            ),
        )
    };
    let after = format!(
        " times in all, over the limit of {MAX_UNREAD_PRODUCT} (MAX_UNREAD_PRODUCT): delete the patterns you do not read, or write RETURN DISTINCT (or WITH DISTINCT) so that each pattern is tested for a row and the product is not built, or give a pattern a name and connect it with a relationship or a WHERE"
    );
    format!(
        "SELECT {}, {} || CAST({product} AS TEXT) || {} WHERE {product} > {MAX_UNREAD_PRODUCT}",
        sql_text(&format!(
            "{}{UNREAD_PRODUCT_FEATURE}",
            crate::REFUSAL_PREFIX
        )),
        sql_text(&before),
        sql_text(&after)
    )
}

/// What must hold before a search reads its index: the extension and the table.
pub(crate) fn search_checks(s: &SearchIndex) -> Vec<String> {
    let table = |using: &str| {
        format!(
            "EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = {} AND sql LIKE {})",
            sql_text(&s.search_table),
            sql_text(&format!("%{using}%"))
        )
    };
    let module = |m: &str| {
        format!(
            "EXISTS (SELECT 1 FROM pragma_module_list WHERE name = {})",
            sql_text(m)
        )
    };
    let mut checks = match s.kind {
        SearchKind::FullText => vec![
            check(
                &module("fts5"),
                "this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite's bundled feature has it)",
            ),
            check(
                &table("fts5"),
                &format!(
                    "the full-text index `{}` reads the FTS5 table `{}`, which this database does not have: create it, as in CREATE VIRTUAL TABLE {} USING fts5({}, content='{}', content_rowid='<key column>', tokenize='trigram'), and fill it with INSERT INTO {}({}) VALUES('rebuild')",
                    s.name,
                    s.search_table,
                    s.search_table,
                    s.columns.join(", "),
                    s.table,
                    s.search_table,
                    s.search_table
                ),
            ),
        ],
        SearchKind::Vector(_) => vec![
            check(
                &module("humemdb_vector_search"),
                &format!(
                    "the vector index `{}` needs the search function of humemdb-vector, which is not on this connection: call humemdb_vector::register on it before the query",
                    s.name
                ),
            ),
            check(
                &format!(
                    "EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = {} COLLATE NOCASE)",
                    sql_text(&format!(
                        "{}{}_meta",
                        crate::schema::VECTOR_PREFIX,
                        s.search_table
                    ))
                ),
                &format!(
                    "the vector index `{}` is not in this database: create it, as in CREATE VECTOR INDEX {} ON {}({}) WITH (metric = 'cosine')",
                    s.name,
                    s.name,
                    s.table,
                    s.columns.join(", ")
                ),
            ),
        ],
    };
    if let Some(keys) = &s.key_table {
        checks.push(check(
            &format!(
                "EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = {})",
                sql_text(keys)
            ),
            &format!(
                "the index `{}` maps its text keys through the key table `{keys}`, which this database does not have: drop the index and create it again",
                s.name
            ),
        ));
    }
    checks
}

/// The most ways one `MATCH` may be matched before it is refused.
pub const MAX_ALTERNATIVES: usize = 64;

/// The most rows that the unread, unconnected node patterns of one `MATCH` may multiply each row
/// by (the product of the row counts of their tables), which the statement checks before it runs
/// (#389). `MATCH (g:Genre), (:Genre), (:Genre), ... RETURN g.name` repeats each row once for
/// every combination of rows of the `(:Genre)` patterns, so 19 patterns over 3 rows repeat it
/// 3^18 times, minutes of work for an answer that the patterns do not change.
pub const MAX_UNREAD_PRODUCT: u64 = 1_000_000;

/// The code of the check that refuses it, a row of the matrix (`docs/research/cypher-support-matrix.csv`).
const UNREAD_PRODUCT_FEATURE: &str = "read.match.unread_product";

thread_local! {
    static SELECTS_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PATTERNS_WHOLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// For the test that compares the two forms of a read: the plans this thread builds while `whole`
/// is set read every later pattern whole (see `crate::seed`), and search no walk by its ends (see
/// `crate::walk_ends`).
#[doc(hidden)]
pub fn read_patterns_whole(whole: bool) {
    PATTERNS_WHOLE.with(|w| w.set(whole));
}

/// How many `SELECT`s of a pattern this thread has built so far. A test reads it to show that a
/// refusal came before any was built (#796).
#[doc(hidden)]
pub fn selects_built() -> usize {
    SELECTS_BUILT.with(|n| n.get())
}

/// The most tables SQLite joins in one `SELECT`.
const MAX_JOINED_TABLES: usize = 64;

/// A hop takes its relationship's table and at most one more, for the node it ends on, so a
/// path of 31 hops fits whether or not any join to a node is left out.
const TOO_MANY_TABLES_FIX: &str = "use fewer hops in one MATCH, as in an upper bound of *1..31: SQLite joins at most 64 tables, and each hop takes one table, and one more for the node it ends on when that join is needed";

/// The fix when the upper bound of a variable-length pattern gives more than
/// [`MAX_ALTERNATIVES`] ways.
const TOO_MANY_BRANCHES_FIX: &str = "lower the upper bound of the variable-length pattern: a MATCH has at most 64 branches, one for each path length and each combination of relationship types, directions, and tables, so a direction, a type, or a label at both ends also leaves fewer";

impl<'a> Planner<'a> {
    fn new(text: &'a str, bound: &'a Bound, mapping: &'a Mapping) -> Self {
        Planner {
            text,
            m: mapping,
            b: bound,
            names: 0,
            binds: Vec::new(),
            cols: BTreeMap::new(),
            quantifiers: 0,
            expression_nodes: 0,
            left_out: Vec::new(),
            tagged: BTreeSet::new(),
            stand_ins: BTreeMap::new(),
            origins: BTreeMap::new(),
            kinds: BTreeMap::new(),
            sure_numbers: BTreeSet::new(),
            grouped_kinds: BTreeSet::new(),
            group_bindings: None,
            json_values: BTreeSet::new(),
            compared: BTreeSet::new(),
            node_columns: false,
            entities: Vec::new(),
            unread_tables: Vec::new(),
            unread_parts: Vec::new(),
            per_row: None,
            call_rows: Vec::new(),
            part_checks: Vec::new(),
            union_dedup: false,
            union_types: Vec::new(),
            pushdown: None,
            strict: false,
            key_seeded: false,
            walked: false,
            carried: false,
            shared: BTreeSet::new(),
        }
    }

    /// The rewrites of a finished plan, and the limit of tables in one join.
    fn prune(&mut self, plan: &mut Plan) -> Result<(), Error> {
        let has_exists = crate::prune::columns(plan);
        crate::prune::joins(plan, std::mem::take(&mut self.stand_ins));
        // Join elimination substitutes columns and never introduces an EXISTS.
        if has_exists {
            let keys = self
                .m
                .nodes
                .iter()
                .filter(|n| n.key.len() == 1)
                .map(|n| (n.table.clone(), n.key[0].clone()))
                .collect();
            crate::prune::same_row(plan, &keys);
        }
        crate::prune::passed_collations(plan);
        crate::prune::raw_json_columns(plan);
        if crate::prune::widest_join(plan) > MAX_JOINED_TABLES {
            return Err(self.too_many_tables());
        }
        Ok(())
    }

    fn too_many_tables(&self) -> Error {
        self.refuse("read.match.too_many_tables", TOO_MANY_TABLES_FIX)
    }

    /// Whether a way to match the pattern certainly joins more tables than SQLite does, found
    /// from the ways alone, before any SELECT is built (#796): each hop over a table of its own
    /// is one table whatever is dropped later, and so is each node whose non-key property the
    /// final `RETURN` of the one `MATCH` reads (a join to a node is only dropped when its key is
    /// all that is read). A pattern that fits after the planner has dropped joins is never
    /// refused here, because only tables that stay are counted.
    fn certainly_too_wide(&self, paths: &[Path], alts: &[Alt]) -> bool {
        // the statement, or the part of a UNION, that is these paths and a RETURN
        let Some(last) = self.b.parts().find_map(|part| match part {
            [
                Clause::Match {
                    optional: false,
                    paths: whole,
                    ..
                },
                Clause::Project(last),
            ] if last.last && whole.as_slice() == paths => Some(last),
            _ => None,
        }) else {
            return false;
        };
        let read: BTreeSet<(VarId, &str)> = last
            .items
            .iter()
            .filter_map(|it| match &it.expr {
                Expr::Prop(v, name) => Some((*v, name.as_str())),
                _ => None,
            })
            .collect();
        alts.iter().any(|alt| {
            let links = alt
                .picks
                .iter()
                .flatten()
                .filter(|c| {
                    matches!(
                        self.m.relationships[c.source].origin,
                        RelationshipOrigin::Table { .. }
                    )
                })
                .count();
            let nodes: BTreeSet<VarId> = read
                .iter()
                .filter(|(v, name)| {
                    alt.labels
                        .get(v)
                        .is_some_and(|&label| self.holds_off_key(label, name))
                })
                .map(|&(v, _)| v)
                .collect();
            links + nodes.len() > MAX_JOINED_TABLES
        })
    }

    /// Whether the property `name` of the node table `label` is a mapped column that is no part of
    /// any key: a read of it keeps the table in a join, where a read of a key column may be
    /// served by the relationship row that references it. A property that the table does not map
    /// is null and reads no table, so one variable may keep its table in one way to match the
    /// pattern and not in another.
    fn holds_off_key(&self, label: usize, name: &str) -> bool {
        let node = &self.m.nodes[label];
        node.properties
            .iter()
            .find(|p| p.name == name)
            .is_some_and(|p| {
                !self
                    .m
                    .nodes
                    .iter()
                    .any(|n| n.table == node.table && n.key.contains(&p.column))
            })
    }

    /// The held rows of a write, with each of `vars` as it is now: a node or a relationship
    /// of one table is joined to that table again by its key, which the held column keeps; a
    /// value is the held column. Returns the relation and the alias of the held table.
    fn held_rows(
        &mut self,
        held: &str,
        vars: &[(VarId, String)],
        deleted: &BTreeSet<VarId>,
    ) -> (Plan, String) {
        let (m, b) = (self.m, self.b);
        let alias = self.name("h");
        let mut rel = Plan::Scan {
            table: held.to_owned(),
            alias: alias.clone(),
        };
        let mut cols = BTreeMap::new();
        for (v, column) in vars {
            let kept = col(&alias, column);
            let lay = match &b.vars[*v].kind {
                // its row is gone: only its key is left, which `count()` reads
                _ if deleted.contains(v) => Layout::value(kept),
                VarKind::Node { labels } if labels.len() == 1 => {
                    let n = &m.nodes[labels[0]];
                    let t = self.name("n");
                    let mut lay = self.node_layout(*v, &t, labels[0]);
                    // the array of the columns of a key is not null where no row was found
                    if n.key.len() > 1 {
                        lay.id = null_if_absent(&self.read(&n.table, &t, &n.key[0]), lay.id);
                    }
                    rel = Plan::Join {
                        left: Box::new(rel),
                        right: Box::new(Plan::Scan {
                            table: n.table.clone(),
                            alias: t.clone(),
                        }),
                        outer: true,
                        // a key of several columns: each has its own held column
                        on: and(
                            std::iter::once(eq(self.read(&n.table, &t, &n.key[0]), kept))
                                .chain(n.key.iter().enumerate().skip(1).map(|(i, k)| {
                                    eq(
                                        self.read(&n.table, &t, k),
                                        col(&alias, &crate::write::held_key(*v, i)),
                                    )
                                }))
                                .collect(),
                        ),
                        in_order: false,
                    };
                    lay
                }
                VarKind::Relationship { sources, .. } if sources.len() == 1 => {
                    match &m.relationships[sources[0]].origin {
                        RelationshipOrigin::Table { table, key } if key.len() == 1 => {
                            let t = self.name("r");
                            let own = self.read(table, &t, &key[0]);
                            let mut lay =
                                self.rel_layout(*v, sources[0], &t, std::slice::from_ref(&own));
                            // the type is a constant, which a relationship that is not there lacks
                            lay.label = null_if_absent(&lay.id, lay.label);
                            rel = Plan::Join {
                                left: Box::new(rel),
                                right: Box::new(Plan::Scan {
                                    table: table.clone(),
                                    alias: t.clone(),
                                }),
                                outer: true,
                                on: eq(own, kept),
                                in_order: false,
                            };
                            lay
                        }
                        _ => Layout::value(kept),
                    }
                }
                _ => Layout::value(kept),
            };
            cols.insert(*v, lay);
        }
        // a relationship passes through a projection with its ends, which are not read here
        for (v, _) in vars {
            if let VarKind::Relationship { start, end, .. } = &b.vars[*v].kind {
                for end in [*start, *end].into_iter().flatten() {
                    cols.entry(end)
                        .or_insert_with(|| Layout::value(SExpr::Null));
                }
            }
        }
        self.cols = cols;
        (rel, alias)
    }

    /// The rows that a `WITH` between writes passes on: the key of each node and relationship,
    /// and each value.
    fn passed_on(&mut self, rel: Plan, with: &Projection) -> Result<Plan, Error> {
        let mut items = vec![(SExpr::Int(1), "one".to_owned())];
        for it in &with.items {
            let column = crate::write::carried_column(it.var);
            let value = match &it.expr {
                Expr::Var(v) => self.layout(*v)?.id.clone(),
                e if matches!(self.b.vars[it.var].kind, VarKind::Value(Type::List(_))) => {
                    self.list(e)?
                }
                e => self.value(e)?,
            };
            let width = match &self.b.vars[it.var].kind {
                VarKind::Node { labels } if labels.len() == 1 => self.m.nodes[labels[0]].key.len(),
                _ => 1,
            };
            if width == 1 {
                items.push((value, column));
                continue;
            }
            items.push((key_column(&value, 0), column));
            items.extend(
                (1..width).map(|i| (key_column(&value, i), crate::write::held_key(it.var, i))),
            );
        }
        Ok(Plan::Project {
            input: Box::new(rel),
            items,
            distinct: false,
        })
    }

    /// The checks to run before the statement.
    fn checks(&self) -> Vec<String> {
        let mut checks = Vec::new();
        // a comparison reads a temporal column only in its standard form (#211)
        for (table, column, form) in &self.compared {
            checks.extend(crate::temporal::checks(table, column, *form));
        }
        for c in self.b.read_clauses() {
            if let Clause::Search(s) = c {
                for sql in search_checks(&self.m.search[s.index]) {
                    if !checks.contains(&sql) {
                        checks.push(sql);
                    }
                }
            }
        }
        for sql in &self.part_checks {
            if !checks.contains(sql) {
                checks.push(sql.clone());
            }
        }
        let mut check_product = |tables: &[String], outer: &[String], limit: Option<i64>| {
            if tables.len() + outer.len() >= 2 {
                let sql = unread_product_check(tables, outer, limit);
                if !checks.contains(&sql) {
                    checks.push(sql);
                }
            }
        };
        // Keep the independent checks even if one side is empty. A MATCH after CALL
        // also multiplies each branch. A top-level UNION has no such suffix.
        check_product(&self.unread_tables, &[], None);
        for part in &self.unread_parts {
            check_product(&part.tables, &[], None);
            if !part.tables.is_empty()
                && !self.unread_tables.is_empty()
                && !matches!(part.limit, Some(0 | 1))
            {
                check_product(&part.tables, &self.unread_tables, part.limit);
            }
        }
        checks
    }
}

pub fn plan(text: &str, bound: &Bound, mapping: &Mapping) -> Result<Planned, Error> {
    plan_with(text, bound, mapping, false)
}

/// [`plan`], with `node_columns` returning a node or relationship that is a whole column as typed
/// columns.
pub fn plan_with(
    text: &str,
    bound: &Bound,
    mapping: &Mapping,
    node_columns: bool,
) -> Result<Planned, Error> {
    let mut p = Planner::new(text, bound, mapping);
    p.node_columns = node_columns;
    let plan = p.statement()?;
    let checks = p.checks();
    let mut plan = plan;
    let binds = p.binds_of(&mut plan);
    Ok(Planned {
        plan,
        binds,
        columns: bound.columns(mapping),
        entities: p.entities,
        key_seeded: p.key_seeded,
        walked: p.walked,
        checks,
    })
}

/// [`plan_with`] for the analytical copy (#49): a column that the mapping types as a number is read
/// as a number, with none of the tests for text that SQLite's dynamic types need. The plan is only
/// rendered for DuckDB ([`crate::Dialect::DuckDb`]) and only run on a copy, which refuses to hold a
/// value that its column's declared type does not keep.
pub fn plan_for_copy(text: &str, bound: &Bound, mapping: &Mapping) -> Result<Planned, Error> {
    let mut p = Planner::new(text, bound, mapping);
    p.strict = true;
    let plan = p.statement()?;
    let checks = p.checks();
    let mut plan = plan;
    let binds = p.binds_of(&mut plan);
    Ok(Planned {
        plan,
        binds,
        columns: bound.columns(mapping),
        entities: p.entities,
        key_seeded: p.key_seeded,
        walked: p.walked,
        checks,
    })
}

/// A value as the blob that a vector column stores.
fn pack(value: SExpr, packed: Packed) -> SExpr {
    SExpr::Call(
        SqlFn::VectorBlob(packed.vector_type),
        vec![value, packed.dimensions.map_or(SExpr::Null, SExpr::Int)],
    )
}

/// A value that the reading part of a write keeps for the writing part.
pub(crate) enum Keep<'a> {
    /// The key of a node variable that has one node table with a key of one column.
    Key(VarId),
    /// A value variable.
    Value(VarId),
    /// One column of the key of a node whose key has several (#939).
    KeyColumn(VarId, usize),
    /// A value to write, read before the first write.
    Written(&'a Expr, bool),
    /// What a call leaves of a map (the call and the map), null where there is no map.
    Left(&'a Expr, &'a Expr),
    /// What a map holds at a path of keys, a value to write.
    Entry(&'a Expr, Vec<&'a str>),
    /// The JSON type of what a map holds at a path of keys.
    EntryType(&'a Expr, Vec<&'a str>),
    /// A value to write to a vector column, packed as the blob that it stores and checked. With a target, only on the rows where that node or
    /// relationship exists: no row of an absent target is packed (OPTIONAL MATCH).
    Vector(Box<Keep<'a>>, Packed, Option<VarId>),
    /// The bytes that a key of a map gives, packed from the JSON list of them to a blob.
    Bytes(Box<Keep<'a>>),
    /// An entry of a parameter's map (the map and the path of keys), null where
    /// `apoc.map.clean()` with these values removes it (#1285).
    Cleaned(Box<Keep<'a>>, &'a Expr, Vec<&'a str>, &'a Expr),
}

/// A value that a write computes while it runs, from the held row and the tables as they are.
pub(crate) struct Compute<'a> {
    pub expr: &'a Expr,
    /// A list, which is kept as JSON text.
    pub list: bool,
    /// The variables the value reads, each with the held column of its key (a node or a
    /// relationship) or of its value.
    pub vars: Vec<(VarId, String)>,
    /// A value for a vector column: packed as the blob that it stores, and checked.
    pub pack: Option<Packed>,
}

/// The two queries of a write.
pub(crate) struct PlannedWrite {
    /// The reading part: one column per [`Keep`], in order, after a column that is always 1.
    pub reading: Plan,
    pub reading_binds: Vec<Bind>,
    /// The `RETURN`, over the held rows, and its binds.
    pub returning: Option<(Plan, Vec<Bind>)>,
    /// For each [`Compute`], in order: the query of the columns `r`, the held row's number,
    /// and `c`, the value, and its binds.
    pub computes: Vec<(Plan, Vec<Bind>)>,
    /// Checks to run before the statement, without binds.
    pub checks: Vec<String>,
}

/// Plan a write: the reading part, whose rows a runner holds in the table `held` with the
/// columns `names`, and the `RETURN` over those rows once the writes are done. A node that
/// `RETURN` reads is joined to its table again, by its key, so that it shows what the table
/// holds then, unless it is in `deleted`.
#[allow(clippy::too_many_arguments)] // the parts of one statement
pub(crate) fn plan_write(
    text: &str,
    bound: &Bound,
    mapping: &Mapping,
    reading: &[Clause],
    keep: &[(Keep<'_>, String)],
    held: &str,
    returning: Option<(&Projection, &[(VarId, String)])>,
    seed: Option<&[(VarId, String)]>,
    deleted: &BTreeSet<VarId>,
    computes: &[Compute<'_>],
) -> Result<PlannedWrite, Error> {
    let mut p = Planner::new(text, bound, mapping);
    let start = match seed {
        // the rows that the part before this one passed on (#939)
        Some(vars) => p.held_rows(crate::write::CARRIED, vars, &BTreeSet::new()).0,
        None => Plan::Unit,
    };
    let rel = p.run_from(start, reading)?;
    let mut items = vec![(SExpr::Int(1), "one".to_owned())];
    fn kept(p: &mut Planner<'_>, k: &Keep<'_>) -> Result<SExpr, Error> {
        Ok(match k {
            Keep::Key(v) | Keep::Value(v) => p.layout(*v)?.id.clone(),
            Keep::KeyColumn(v, i) => key_column(&p.layout(*v)?.id, *i),
            Keep::Written(e, true) => p.list(e)?,
            Keep::Written(e, false) => p.value(e)?,
            // the call over a map, not made where there is none
            Keep::Left(call, map) => SExpr::Case {
                subject: None,
                branches: vec![(
                    // a null parameter is bound as the JSON text `null`
                    SExpr::Binary(
                        SqlOp::Ne,
                        Box::new(SExpr::Call(
                            SqlFn::Coalesce,
                            vec![p.list(map)?, SExpr::Str("null".into())],
                        )),
                        Box::new(SExpr::Str("null".into())),
                    ),
                    p.list(call)?,
                )],
                otherwise: None,
            },
            Keep::Entry(base, path) => SExpr::Call(
                SqlFn::JsonGet,
                vec![p.list(base)?, SExpr::Str(keys_path(path))],
            ),
            Keep::EntryType(base, path) => SExpr::Call(
                SqlFn::JsonType,
                vec![p.list(base)?, SExpr::Str(keys_path(path))],
            ),
            Keep::Vector(inner, packed, target) => {
                let value = match &**inner {
                    // a list parameter that is packed whole may be sent as the blob (#490)
                    Keep::Written(Expr::Param(n, _), true) => {
                        let at = p.binds.len();
                        let e = p.bind(n, true);
                        p.binds[at].vector = Some(packed.dimensions);
                        e
                    }
                    inner => kept(p, inner)?,
                };
                let packed = pack(value, *packed);
                match target {
                    Some(t) => null_if_absent(&p.layout(*t)?.id.clone(), packed),
                    None => packed,
                }
            }
            // the entry, where `apoc.map.clean()` leaves it in a map of it alone
            Keep::Cleaned(inner, base, path, values) => {
                let key = path.last().copied().unwrap_or_default();
                let entry = Expr::Field(
                    Box::new(path[..path.len() - 1].iter().fold((*base).clone(), |b, k| {
                        Expr::Field(Box::new(b), (*k).to_owned())
                    })),
                    key.to_owned(),
                );
                let alone = Expr::Call(
                    Func::Apoc(Apoc::Clean),
                    vec![
                        Expr::Map(vec![(key.to_owned(), entry)]),
                        Expr::List(Vec::new()),
                        (*values).clone(),
                    ],
                );
                let left = SExpr::Call(
                    SqlFn::JsonType,
                    vec![p.value(&alone)?, SExpr::Str(keys_path(&[key]))],
                );
                SExpr::Case {
                    subject: None,
                    branches: vec![(SExpr::IsNull(true, Box::new(left)), kept(p, inner)?)],
                    otherwise: None,
                }
            }
            Keep::Bytes(inner) => SExpr::Call(SqlFn::BytesBlob, vec![kept(p, inner)?]),
        })
    }
    for (k, name) in keep {
        items.push((kept(&mut p, k)?, name.clone()));
    }
    let mut read = Plan::Project {
        input: Box::new(rel),
        items,
        distinct: false,
    };
    p.prune(&mut read)?;
    p.restrict_later(&mut read);
    crate::prune::compute_graphs_once(&mut read);
    let reading_binds = p.binds_of(&mut read);
    let returning = match returning {
        None => None,
        Some((projection, vars)) => {
            let rel = p.held_rows(held, vars, deleted).0;
            let mut plan = if projection.last {
                p.projection(rel, projection)?
            } else {
                p.passed_on(rel, projection)?
            };
            p.prune(&mut plan)?;
            let binds = p.binds_of(&mut plan);
            Some((plan, binds))
        }
    };
    let mut computed = Vec::new();
    for c in computes {
        let (rel, alias) = p.held_rows(held, &c.vars, &BTreeSet::new());
        let value = if c.list {
            p.list(c.expr)?
        } else {
            p.value(c.expr)?
        };
        let value = match c.pack {
            Some(packed) => pack(value, packed),
            None => value,
        };
        let mut plan = Plan::Project {
            input: Box::new(rel),
            items: vec![
                (col(&alias, "rowid"), "r".to_owned()),
                (value, "c".to_owned()),
            ],
            distinct: false,
        };
        p.prune(&mut plan)?;
        let binds = p.binds_of(&mut plan);
        computed.push((plan, binds));
    }
    let checks = p.checks();
    Ok(PlannedWrite {
        reading: read,
        reading_binds,
        returning,
        computes: computed,
        checks,
    })
}

fn col(alias: &str, name: &str) -> SExpr {
    SExpr::Column {
        alias: alias.to_string(),
        name: name.to_string(),
    }
}

/// Column `i` of the key that the id of a node with a key of several columns holds.
fn key_column(id: &SExpr, i: usize) -> SExpr {
    match id {
        SExpr::Call(SqlFn::KeyArray, columns) => columns[i].clone(),
        // the id of a node that may not be there: its columns are null then
        SExpr::Case {
            otherwise: Some(id),
            ..
        } => key_column(id, i),
        id => SExpr::Call(SqlFn::KeyPart(i), vec![id.clone()]),
    }
}

/// What names a relationship row in the list of a walk: its source and key. Only a mapping
/// written by hand can leave out the key of an edge table, and its rows then go by rowid.
fn walk_name(source: usize, holder: &str, key: &[SExpr]) -> (usize, Vec<SExpr>) {
    let mut key = key.to_vec();
    if key.is_empty() {
        key.push(col(holder, "rowid"));
    }
    (source, key)
}

/// A column of a walk without the affinity its recursive table took from the first node table:
/// a key of another table then compares as that table's column does, `'007'` never as `7`.
fn bare(column: SExpr) -> SExpr {
    SExpr::Unindexed(Box::new(column))
}

fn scan_tables(tables: Vec<(String, String)>) -> Plan {
    let mut input = Plan::Unit;
    for (table, alias) in tables {
        input = if matches!(input, Plan::Unit) {
            Plan::Scan { table, alias }
        } else {
            Plan::Expand {
                input: Box::new(input),
                table,
                alias,
                on: SExpr::Bool(true),
            }
        };
    }
    input
}

fn eq(a: SExpr, b: SExpr) -> SExpr {
    SExpr::Binary(SqlOp::Eq, Box::new(a), Box::new(b))
}

/// `left = right`, where both are key columns that say whether two rows are joined, under the
/// collation `target`; `own` is the collation of `left`, which SQL would compare by. The SQL of
/// columns that share the target's collation stays a plain `=`.
fn key_eq(left: SExpr, own: Collation, right: SExpr, target: Collation) -> SExpr {
    let (plain, exact) = (
        own == target && target != Collation::Unknown,
        matches!(target, Collation::Binary | Collation::Unknown),
    );
    if plain {
        eq(left, right)
    } else if exact {
        eq(SExpr::Exact(Box::new(left), own), right)
    } else {
        eq(left, SExpr::Collate(Box::new(right), target))
    }
}

fn reference_eq(m: &Mapping, holder: (&str, &str), node: (&str, &str), c: &str, k: &str) -> SExpr {
    let reference = col(holder.1, c);
    key_eq(
        if m.bare_reference((holder.0, c), (node.0, k)) {
            bare(reference)
        } else {
            reference
        },
        m.collation(holder.0, c),
        col(node.1, k),
        m.collation(node.0, k),
    )
}

fn and(mut es: Vec<SExpr>) -> SExpr {
    if es.is_empty() {
        return SExpr::Bool(true);
    }
    // SQLite refuses an expression nested deeper than 1000, which a chain of the pairwise
    // tests of a long path's relationships passes (#231): a long conjunction nests as a
    // balanced tree
    if es.len() > 64 {
        let rest = es.split_off(es.len() / 2);
        return SExpr::Binary(SqlOp::And, Box::new(and(es)), Box::new(and(rest)));
    }
    let first = es.remove(0);
    es.into_iter().fold(first, |a, b| {
        SExpr::Binary(SqlOp::And, Box::new(a), Box::new(b))
    })
}

/// Whether the value that `e` gives may come out of a `toString()` in it: what a `CASE` only
/// tests does not.
fn holds_to_string(e: &Expr) -> bool {
    match e {
        Expr::Call(Func::ToString, _) => true,
        Expr::Case(_, branches, otherwise) => branches
            .iter()
            .map(|(_, then)| then)
            .chain(otherwise.as_deref())
            .any(holds_to_string),
        e => crate::resolve::children(e).into_iter().any(holds_to_string),
    }
}

/// As [`and`], for `OR`.
fn or(mut es: Vec<SExpr>) -> SExpr {
    if es.len() > 64 {
        let rest = es.split_off(es.len() / 2);
        return SExpr::Binary(SqlOp::Or, Box::new(or(es)), Box::new(or(rest)));
    }
    es.into_iter()
        .reduce(|a, b| SExpr::Binary(SqlOp::Or, Box::new(a), Box::new(b)))
        .unwrap_or(SExpr::Bool(false))
}

fn null_if_absent(id: &SExpr, value: SExpr) -> SExpr {
    SExpr::Case {
        subject: None,
        branches: vec![(SExpr::IsNull(false, Box::new(id.clone())), SExpr::Null)],
        otherwise: Some(Box::new(value)),
    }
}

/// The JSON path of a key of a key, and so on.
fn keys_path(keys: &[&str]) -> String {
    keys.iter()
        .fold("$".to_owned(), |path, key| path + &key_path(key)[1..])
}

fn key_path(key: &str) -> String {
    let escaped = key.replace('\\', "\\\\").replace('"', "\\\"");
    format!("$.\"{escaped}\"")
}

/// `labels()` has no defined order; these come sorted.
fn sorted(items: &[String]) -> Vec<String> {
    let mut v = items.to_vec();
    v.sort();
    v
}

/// A list of strings as JSON text.
fn json_strings(items: &[String]) -> String {
    let quoted: Vec<String> = items
        .iter()
        .map(|s| format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect();
    format!("[{}]", quoted.join(","))
}

/// The hidden column of a value that a `WITH` made from a key of a JSON column: its `json_type`,
/// carried beside it, so that a later clause tells true from 1 as the `RETURN` of the key does.
const OPEN_JSON_TYPE: &str = "\0jtype";
const VECTOR_ROUNDING: &str = "\0rounding";
/// Beside a property of mixed kinds with a column of text or JSON among them: what the column holds, as
/// a subscript reads it.
const STORED_TEXT: &str = "\0stored";
/// Beside a result column of the last projection: its JSON type where it is a boolean, a list, or
/// a map, else null, for `ORDER BY` of that column.
const RESULT_CLASS: &str = "\0jclass";
/// The columns of one variable in the current relation.
#[derive(Debug, Clone)]
struct Layout {
    id: SExpr,
    label: SExpr,
    props: Vec<(String, SExpr)>,
}

impl Layout {
    fn value(e: SExpr) -> Layout {
        Layout {
            id: e,
            label: SExpr::Null,
            props: Vec::new(),
        }
    }

    fn exprs(&self) -> Vec<SExpr> {
        let mut v = vec![self.id.clone(), self.label.clone()];
        v.extend(self.props.iter().map(|(_, e)| e.clone()));
        v
    }

    fn rebase(self, alias: &str) -> Layout {
        let re = |e: SExpr| match e {
            SExpr::Out(n) => col(alias, &n),
            e => e,
        };
        Layout {
            id: re(self.id),
            label: re(self.label),
            props: self.props.into_iter().map(|(n, e)| (n, re(e))).collect(),
        }
    }
}

/// The output column names of one variable in a `MATCH` relation.
struct Shape {
    var: VarId,
    id: String,
    label: String,
    props: Vec<(String, String)>,
}

/// What the enumeration of the ways to match knows about states that have none (#399, #401).
struct Dead {
    /// For each step, the variables used by it and the steps after it.
    later: Vec<BTreeSet<VarId>>,
    states: BTreeSet<(usize, Vec<(VarId, usize)>)>,
}

/// One way to match the patterns of a `MATCH`: a label for each node variable and, for each
/// step, the relationship choice of each hop.
#[derive(Debug, Clone)]
struct Alt {
    labels: BTreeMap<VarId, usize>,
    picks: Vec<Vec<RelChoice>>,
}

/// One fixed hop from a walk end to a node looked up by a unique key.
struct Neighbour {
    other: VarId,
    label: usize,
    choice: RelChoice,
    from_left: bool,
    tests: Vec<Expr>,
}

/// Where a relationship of an alternative lives: its source, the alias of the row that holds it,
/// its key, and the node variables at its `from` and `to` ends.
type RelAt = (usize, String, Vec<SExpr>, VarId, VarId);

struct PathItem {
    value: SExpr,
    guards: Vec<SExpr>,
}

/// SQLite can materialize all alternatives before it joins the current rows.
/// Leave a null for a path that cannot be encoded. Only a selected path with
/// a non-null length raises the error, in the outer PathList expression.
fn path_array(items: Vec<PathItem>) -> SExpr {
    let (values, guards): (Vec<_>, Vec<_>) = items.into_iter().map(|i| (i.value, i.guards)).unzip();
    let array = SExpr::Call(SqlFn::JsonArray, values);
    let guards: Vec<_> = guards.into_iter().flatten().collect();
    if guards.is_empty() {
        return array;
    }
    SExpr::Case {
        subject: None,
        branches: vec![(and(guards), array)],
        otherwise: None,
    }
}

/// A branch's unconnected patterns and a known upper bound on the rows it passes on.
/// The bound applies only after the branch has read its own inputs.
struct UnreadPart {
    tables: Vec<String>,
    limit: Option<i64>,
}

/// The most columns SQLite takes in one result (`SQLITE_MAX_COLUMN` as built).
const MAX_RESULT_COLUMNS: usize = 2000;

/// A `CALL { }` that runs once for each row before it (see [`Planner::call_per_row`]).
struct PerRow {
    /// The table of the rows before the CALL, and the alias its scans have here.
    table: String,
    /// The number of a row of that table, in the column `rid` of it.
    rid: String,
    /// That number in the relation that the body has made so far.
    row: SExpr,
    /// The layouts of the outer variables in the table, and in the relation made so far.
    outer: Vec<(VarId, Layout)>,
}

struct Planner<'a> {
    text: &'a str,
    m: &'a Mapping,
    b: &'a Bound,
    names: usize,
    binds: Vec<Bind>,
    cols: BTreeMap<VarId, Layout>,
    /// The number of quantifiers planned, for their aliases.
    quantifiers: usize,
    /// The SQL expression nodes of what [`Planner::value`] has made.
    expression_nodes: usize,
    /// The properties that the node's JSON being made leaves out.
    left_out: Vec<String>,
    /// Value variables that may hold a map with a tagged date or datetime in it.
    tagged: BTreeSet<VarId>,
    /// Node aliases whose key a relationship row holds under an enforced reference.
    stand_ins: crate::prune::StandIns,
    /// The temporal columns that a value variable's value may come from.
    origins: BTreeMap<VarId, Columns>,
    /// The kinds of value that a value variable may hold (see `Planner::kinds`).
    kinds: BTreeMap<VarId, Kinds>,
    /// Value variables that hold a number read only from columns that cannot hold text (#432).
    sure_numbers: BTreeSet<VarId>,
    /// the variables of a `WITH` whose JSON type, carried beside them, is already the one that rows are grouped by
    grouped_kinds: BTreeSet<VarId>,
    /// Aggregates that must be computed before correlated expressions read the group.
    group_bindings: Option<GroupBindings>,
    /// The variables of a `WITH` whose value comes from a column of JSON ([`Planner::reads_json_column`]).
    json_values: BTreeSet<VarId>,
    /// The temporal columns that a comparison, an order, or a grouping reads.
    compared: Columns,
    /// Return a node or relationship of the last projection as typed columns.
    node_columns: bool,
    /// The layout of each column of the last projection that is returned as typed columns.
    entities: Vec<Option<crate::EntityColumns>>,
    /// The node tables of the unread, unconnected node patterns that the `MATCH` clauses of the
    /// statement keep as joins, one for each pattern (of the first way to match its clause),
    /// whose row counts the statement checks before it runs (see [`MAX_UNREAD_PRODUCT`], #404).
    unread_tables: Vec<String>,
    /// The unread tables of each UNION branch or single CALL, before the outer MATCH clauses.
    unread_parts: Vec<UnreadPart>,
    /// The CALL being planned, and the tables of rows before each CALL of the statement.
    per_row: Option<PerRow>,
    call_rows: Vec<(String, Plan)>,
    part_checks: Vec<String>,
    /// The statement is a `UNION`: the rows of each part's `RETURN` are compared with those of
    /// the others.
    union_dedup: bool,
    /// The types of the columns of a `UNION`, empty without one.
    union_types: Vec<Type>,
    /// The filter of the `MATCH` that is being planned: a search takes the tests that read one
    /// node only into its start (#668).
    pushdown: Option<Expr>,
    /// Plan for the analytical copy (#49): it holds a column as its declared type, and refuses
    /// to be built over a column that holds a value of another, so a column of numbers never holds
    /// text there and the tests that SQLite's dynamic types need are left out.
    strict: bool,
    /// The columns of later patterns that hold a variable of the rows before them (see
    /// [`crate::seed`]).
    shared: crate::seed::Shared,
    /// Some equality of a node key with a constant or a parameter was planned (see [`may_scan`]).
    key_seeded: bool,
    /// A walk was planned (see [`Planned::walked`]).
    walked: bool,
    /// A `MATCH` is being planned after rows that a walk can start from (see
    /// [`crate::seed::seeds_walks`]): it then weighs the ends those rows hold.
    carried: bool,
}

/// Temporal columns: table, column, and the form it holds.
type Columns = BTreeSet<(String, String, Form)>;

/// Kinds of value: a form of date or datetime, or `None` for another known type.
type Kinds = BTreeSet<Option<Form>>;

/// The kinds of value that a value of the type `t`, or an element of it, may be. Null, and a
/// type that is not known before the query runs, give none.
fn type_kinds(t: &Type) -> Kinds {
    let kind = match t {
        Type::List(element) => return type_kinds(element),
        // As for a mixed list literal, do not compare the underlying text as one form.
        Type::MixedTemporalList => {
            return [Form::Date, Form::DateTime, Form::LocalDateTime]
                .map(Some)
                .into();
        }
        Type::Date => Some(Form::Date),
        Type::DateTime => Some(Form::DateTime),
        Type::LocalDateTime => Some(Form::LocalDateTime),
        Type::Integer | Type::Float | Type::String | Type::Boolean | Type::Bytes => None,
        Type::Null
        | Type::Any
        | Type::Json
        | Type::Vector
        | Type::Map
        | Type::Path
        | Type::Node
        | Type::Relationship => {
            return Kinds::new();
        }
    };
    Kinds::from([kind])
}

/// The form that a column of this value type holds.
fn temporal_form(t: ValueType) -> Option<Form> {
    match t {
        ValueType::Date => Some(Form::Date),
        ValueType::DateTime => Some(Form::DateTime),
        ValueType::LocalDateTime => Some(Form::LocalDateTime),
        _ => None,
    }
}

/// A separate SELECT for aggregate values that a scalar query or list expression reads.
struct GroupBindings {
    alias: String,
    items: Vec<(SExpr, String)>,
    /// Raw precision flag and its grouped column, only for the vectors that are grouping keys.
    flags: Vec<(SExpr, SExpr)>,
}

/// The precision of a vector comparison, with the column supplying it where it varies by row.
#[derive(Clone, PartialEq)]
enum Precision {
    Fixed(VectorType),
    PerRow(SExpr),
}

/// Where equal vectors of several types form a group, keep the smallest of `ROUNDINGS`, which is float32 where there is one.
fn first_precision(number: SExpr) -> SExpr {
    SExpr::Agg {
        func: SqlAgg::Min,
        distinct: false,
        arg: Some(Box::new(number)),
        filter: None,
    }
}

fn contains_case(e: &Expr) -> bool {
    let mut left = vec![e];
    while let Some(e) = left.pop() {
        if matches!(e, Expr::Case(..)) {
            return true;
        }
        left.extend(crate::resolve::children(e));
    }
    false
}

/// How the `WHEN`s of a `CASE` are written.
enum CaseTests<'e> {
    /// Each one as `subject = when`.
    Equals(&'e Expr),
    /// Each one as its value, for SQL to compare with the subject: beside a stored vector of this type, if there is one.
    Beside(Option<Precision>),
    /// A nested subject used beside different kinds of WHEN. Bind it once in a scalar query.
    PerWhen {
        subject: &'e Expr,
        value: SExpr,
        encoded: bool,
        alias: String,
    },
}

impl CaseTests<'_> {
    fn finish(self, case: SExpr) -> SExpr {
        let Self::PerWhen { value, alias, .. } = self else {
            return case;
        };
        let input = Plan::Project {
            input: Box::new(Plan::Unit),
            items: vec![(value, "value".into())],
            distinct: false,
        };
        SExpr::Scalar(Box::new(Plan::Project {
            input: Box::new(Plan::Derived {
                input: Box::new(input),
                alias,
            }),
            items: vec![(case, "result".into())],
            distinct: false,
        }))
    }
}

impl Planner<'_> {
    fn name(&mut self, prefix: &str) -> String {
        self.names += 1;
        format!("{prefix}{}", self.names)
    }

    fn bind(&mut self, parameter: &str, json: bool) -> SExpr {
        self.binds.push(Bind {
            parameter: parameter.to_string(),
            json,
            vector: None,
        });
        SExpr::Param(self.binds.len() - 1)
    }

    /// The binds of the placeholders that `plan` still reads, numbered from zero. A column that
    /// nothing reads is dropped with its parameter, and SQLite counts the placeholders from the
    /// text, so a bind that no placeholder is left for would be one too many.
    fn binds_of(&mut self, plan: &mut Plan) -> Vec<Bind> {
        let mut read = BTreeSet::new();
        crate::prune::each_expr(plan, &mut |e| {
            if let SExpr::Param(i) = e {
                read.insert(*i);
            }
        });
        let at: BTreeMap<usize, usize> = read.iter().copied().zip(0..).collect();
        crate::prune::each_expr(plan, &mut |e| {
            if let SExpr::Param(i) = e {
                *i = at[i];
            }
        });
        let mut all = std::mem::take(&mut self.binds)
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();
        read.iter().filter_map(|&i| all[i].take()).collect()
    }

    fn refuse(&self, feature: &'static str, fix: &'static str) -> Error {
        syntax::refuse(self.text, feature, Span::default(), Some(fix)).into()
    }

    fn layout(&self, v: VarId) -> Result<&Layout, Error> {
        // the resolver binds every variable before its use, so this is a fault of the planner
        self.cols.get(&v).ok_or_else(|| {
            let (line, column) = Span::default().line_column(self.text);
            Error::Semantic(crate::Semantic {
                code: "InternalError",
                message: format!("the planner has no columns for variable {v}").into(),
                span: Span::default(),
                line,
                column,
            })
        })
    }

    fn labels(&self, v: VarId) -> &[usize] {
        match &self.b.vars[v].kind {
            VarKind::Node { labels } => labels,
            _ => &[],
        }
    }

    /// The node source at each end of a choice; `None` for an end that is no node table of the
    /// mapping.
    fn end_labels(&self, c: &RelChoice) -> (Option<usize>, Option<usize>) {
        let s = &self.m.relationships[c.source];
        let index = |t: &str| self.m.node_of(t);
        let (a, b) = (index(&s.from.table), index(&s.to.table));
        if c.forward { (a, b) } else { (b, a) }
    }

    /// The node or relationship sources a variable can stand for.
    fn sources(&self, v: VarId) -> &[usize] {
        match &self.b.vars[v].kind {
            VarKind::Node { labels } => labels,
            VarKind::Relationship { sources, .. } => sources,
            VarKind::Value(_) => &[],
        }
    }

    /// Whether `id()` of `e` is the text that [`Planner::canonical_id`] writes. A relationship
    /// that is a foreign key has the key of its node, which may be a number.
    fn id_is_text(&self, e: &Expr) -> bool {
        let Expr::Var(v) = e else {
            return false;
        };
        match &self.b.vars[*v].kind {
            VarKind::Node { labels } => labels.len() == 1,
            VarKind::Relationship { sources, .. } => matches!(
                sources.as_slice(),
                [s] if matches!(
                    &self.m.relationships[*s].origin,
                    RelationshipOrigin::Table { key, .. } if key.len() == 1
                )
            ),
            VarKind::Value(_) => false,
        }
    }

    /// `id()` in one form for every variable: the table (a relationship: its type and table)
    /// and the key values, as JSON text, so that ids of variables over different tables compare.
    fn canonical_id(&self, v: VarId, lay: &Layout) -> SExpr {
        let id = lay.id.clone();
        let mut a = Vec::new();
        let n = match &self.b.vars[v].kind {
            VarKind::Node { labels } if labels.len() == 1 => {
                let n = &self.m.nodes[labels[0]];
                a.push(SExpr::Str(n.table.clone()));
                n.key.len()
            }
            VarKind::Relationship { sources, .. } if sources.len() == 1 => {
                let s = &self.m.relationships[sources[0]];
                match &s.origin {
                    RelationshipOrigin::Table { table, key } if key.len() == 1 => {
                        a.push(SExpr::Str(s.rel_type.clone()));
                        a.push(SExpr::Str(table.clone()));
                        1
                    }
                    _ => return id,
                }
            }
            // over several tables the id already starts with the table
            _ => return id,
        };
        if n == 1 {
            a.push(id.clone());
        } else {
            for i in 0..n {
                a.push(key_column(&id, i));
            }
        }
        null_if_absent(&id, SExpr::Call(SqlFn::KeyArray, a))
    }

    /// The properties of every table a node or relationship variable may be on.
    fn source_properties(&self, v: VarId) -> Vec<&crate::mapping::Property> {
        match &self.b.vars[v].kind {
            VarKind::Node { labels } => labels
                .iter()
                .flat_map(|&i| &self.m.nodes[i].properties)
                .collect(),
            VarKind::Relationship { sources, .. } => sources
                .iter()
                .flat_map(|&i| &self.m.relationships[i].properties)
                .collect(),
            VarKind::Value(_) => Vec::new(),
        }
    }

    /// The temporal columns that hold properties of a node or relationship variable, all of
    /// them or those named `only`.
    fn columns_of(&self, v: VarId, only: Option<&str>, out: &mut Columns) {
        let (nodes, rels): (Vec<usize>, Vec<usize>) = match &self.b.vars[v].kind {
            VarKind::Node { .. } => (self.sources(v).to_vec(), Vec::new()),
            VarKind::Relationship { .. } => (Vec::new(), self.sources(v).to_vec()),
            VarKind::Value(_) => {
                // a value that may hold a node, as collect(n) does, keeps its columns
                out.extend(self.origins.get(&v).into_iter().flatten().cloned());
                return;
            }
        };
        let tables = nodes
            .iter()
            .map(|&i| (&self.m.nodes[i].table, &self.m.nodes[i].properties))
            .chain(rels.iter().map(|&i| {
                let r = &self.m.relationships[i];
                let (RelationshipOrigin::Table { table, .. }
                | RelationshipOrigin::ForeignKey { table }) = &r.origin;
                (table, &r.properties)
            }));
        for (table, properties) in tables {
            for p in properties {
                if let Some(form) = temporal_form(p.value_type)
                    && only.is_none_or(|name| name == p.name)
                {
                    out.insert((table.clone(), p.column.clone(), form));
                }
            }
        }
    }

    /// The temporal columns that the value of `e` may come from. More than needed costs a check
    /// that passes on a column in its standard form; fewer would compare another form.
    fn origin(&self, e: &Expr, out: &mut Columns) {
        match e {
            Expr::Null
            | Expr::Bool(_)
            | Expr::Int(_)
            | Expr::Float(_)
            | Expr::Str(_)
            | Expr::Param(..) => {}
            Expr::List(xs) => xs.iter().for_each(|x| self.origin(x, out)),
            Expr::Map(es) => es.iter().for_each(|(_, x)| self.origin(x, out)),
            // a node or relationship by itself compares by its id
            Expr::Var(v) => {
                out.extend(self.origins.get(v).into_iter().flatten().cloned());
            }
            Expr::Prop(v, name) => self.columns_of(*v, Some(name), out),
            Expr::Field(base, _) => self.origin(base, out),
            Expr::Index(a, b) | Expr::Binary(_, a, b) => {
                self.origin(a, out);
                self.origin(b, out);
            }
            Expr::Unary(_, x) | Expr::IsNull(_, x) => self.origin(x, out),
            Expr::Call(Func::Properties, args) => {
                for a in args {
                    if let Expr::Var(v) = a {
                        self.columns_of(*v, None, out);
                    }
                }
            }
            // a part of a date or a duration is a number, and its function reads any form of a
            // date and raises on what is none
            Expr::Call(Func::DurationPart | Func::DatePart, _) => {}
            Expr::Call(_, args) => args.iter().for_each(|x| self.origin(x, out)),
            // a count is a number
            Expr::Agg(Agg::Count, ..) => {}
            Expr::Agg(_, _, arg) => {
                if let Some(x) = arg {
                    self.origin(x, out);
                }
            }
            Expr::Case(subject, branches, otherwise) => {
                for x in subject.iter().chain(otherwise.iter()) {
                    self.origin(x, out);
                }
                for (w, t) in branches {
                    self.origin(w, out);
                    self.origin(t, out);
                }
            }
            // true or false; its own comparisons are noted where they are planned
            Expr::Exists(..) | Expr::Quant(..) => {}
            // its elements come from the list's columns or from the item's
            Expr::Comprehension(_, list, _, item) => {
                self.origin(list, out);
                self.origin(item, out);
            }
            Expr::MapProjection(v, all, entries) => {
                if *all {
                    self.columns_of(*v, None, out);
                }
                entries.iter().for_each(|(_, x)| self.origin(x, out));
            }
        }
    }

    /// The kinds of value that `e` may be, or that its elements may be when it is a list.
    /// Columns, parameters, and literals all count.
    fn kinds(&self, e: &Expr) -> Kinds {
        let any_of = |xs: &[Expr]| xs.iter().flat_map(|x| self.kinds(x)).collect();
        let by_type = || type_kinds(&self.b.type_of(self.m, e));
        match e {
            Expr::Var(v) => self.kinds.get(v).cloned().unwrap_or_else(by_type),
            // a property may have another type on each table that the variable can be on
            Expr::Prop(v, name) => self
                .source_properties(*v)
                .iter()
                .filter(|p| p.name == *name)
                .map(|p| temporal_form(p.value_type))
                .collect(),
            Expr::List(xs) | Expr::Call(Func::Coalesce | Func::Head | Func::Last, xs) => any_of(xs),
            Expr::Index(x, _) => self.kinds(x),
            Expr::Comprehension(v, list, _, item) if **item == Expr::Var(*v) => self.kinds(list),
            Expr::Comprehension(_, _, _, item) => self.kinds(item),
            Expr::Case(_, branches, otherwise) => branches
                .iter()
                .map(|(_, then)| then)
                .chain(otherwise.as_deref())
                .flat_map(|x| self.kinds(x))
                .collect(),
            Expr::Agg(Agg::Min | Agg::Max | Agg::Collect, _, Some(x)) => self.kinds(x),
            _ => by_type(),
        }
    }

    /// Note that `e` is compared, ordered, or grouped by. A value that is of one temporal form
    /// on some rows and of another, or of another type, on others is refused: SQL would compare
    /// the two by their text, where Cypher does not (#211, #227). A list compares element by
    /// element.
    fn compare(&mut self, e: &Expr) -> Result<(), Error> {
        if let Expr::List(xs) = e {
            return xs.iter().try_for_each(|x| self.compare(x));
        }
        let kinds = self.kinds(e);
        if kinds.len() > 1 && kinds.iter().any(Option::is_some) {
            return Err(self.refuse(
                "read.temporal",
                if kinds.contains(&None) {
                    "compare values of one type: this one is a date or datetime on some rows and another type on others, and SQL would compare the two as text; give coalesce(), CASE, and lists a date or datetime parameter of the column's type, with an offset for a datetime property and without one for a localdatetime property, or compare each value on its own"
                } else {
                    "compare values of one temporal type: this one is a date, a datetime, or a local datetime depending on the row"
                },
            ));
        }
        let mut out = Columns::new();
        self.origin(e, &mut out);
        let forms: BTreeSet<Form> = out.iter().map(|(_, _, f)| *f).collect();
        // a CASE of one temporal type has that type on every row, whatever columns it reads,
        // as in `date(e.at)` beside a date column (#966)
        let of = self.b.type_of(self.m, e);
        if forms.len() > 1 && (of == Type::Any || matches!(e, Expr::Case(..)) && !of.is_temporal())
        {
            return Err(self.refuse(
                "read.temporal",
                "compare values of one temporal type: this one is a date, a datetime, or a local datetime depending on the row",
            ));
        }
        self.compared.extend(out);
        Ok(())
    }

    fn has_temporal(&self, v: VarId) -> bool {
        self.source_properties(v)
            .iter()
            .any(|p| temporal_form(p.value_type).is_some())
    }

    /// Inside a map a date or datetime is tagged with its type (see `tagged`), which needs one
    /// type per property name: refuse a map of the properties of a variable over tables that
    /// give a date or datetime property another type.
    fn one_temporal_type(&self, v: VarId) -> Result<(), Error> {
        let props = self.source_properties(v);
        for (name, t) in self.b.properties(self.m, v) {
            let temporal = props
                .iter()
                .any(|p| p.name == name && temporal_form(p.value_type).is_some());
            if t == Type::Any && temporal {
                return Err(self.refuse(
                    "read.functions.graph",
                    "return the property by name: it is a date or datetime on one table and another type on another, so a map cannot tag its type",
                ));
            }
        }
        Ok(())
    }

    /// Whether a value may be or hold a map with a tagged date or datetime in it.
    fn tagged_inside(&self, e: &Expr) -> bool {
        let temporal = |x: &Expr| self.b.type_of(self.m, x).is_temporal();
        match e {
            Expr::Map(es) => es.iter().any(|(_, x)| temporal(x) || self.tagged_inside(x)),
            Expr::MapProjection(v, all, es) => {
                (*all && self.has_temporal(*v))
                    || es.iter().any(|(_, x)| temporal(x) || self.tagged_inside(x))
            }
            Expr::Call(Func::Properties, args) => args
                .iter()
                .any(|a| matches!(a, Expr::Var(v) if self.has_temporal(*v))),
            Expr::Var(v) => self.tagged.contains(v),
            Expr::List(xs) | Expr::Call(_, xs) => xs.iter().any(|x| self.tagged_inside(x)),
            Expr::Comprehension(_, list, _, item) => {
                self.tagged_inside(list) || self.tagged_inside(item)
            }
            Expr::Agg(_, _, Some(x))
            | Expr::Field(x, _)
            | Expr::Index(x, _)
            | Expr::Unary(_, x) => self.tagged_inside(x),
            Expr::Case(_, bs, o) => {
                bs.iter().any(|(_, t)| self.tagged_inside(t))
                    || o.as_deref().is_some_and(|x| self.tagged_inside(x))
            }
            _ => false,
        }
    }

    /// A key read from a map that may hold a tagged date or datetime would come back as the
    /// tag, or, untagged, as text: refuse it.
    ///
    /// Where the query gives the keys of the map (`properties(v)`, a map projection, a map
    /// literal), only a key that is or holds a date or datetime is refused, so
    /// `properties(n).name` reads as usual when `n` has a date property too.
    fn no_tagged_read(&self, base: &Expr, key: &str) -> Result<(), Error> {
        let temporal = |x: &Expr| self.b.type_of(self.m, x).is_temporal();
        let entry = |es: &[(String, Expr)]| {
            es.iter()
                .any(|(k, x)| k == key && (temporal(x) || self.tagged_inside(x)))
        };
        let prop = |v: VarId| {
            self.source_properties(v)
                .iter()
                .any(|p| p.name == key && temporal_form(p.value_type).is_some())
        };
        let tagged = match base {
            Expr::Call(Func::Properties, args) => match args.as_slice() {
                [Expr::Var(v)] => prop(*v),
                _ => self.tagged_inside(base),
            },
            Expr::Map(es) => entry(es),
            Expr::MapProjection(v, all, es) => entry(es) || (*all && prop(*v)),
            _ => self.tagged_inside(base),
        };
        if tagged {
            return Err(self.refuse(
                "read.map_list",
                "read the property from the node or relationship itself, as n.created_at; a map with a date or datetime in it holds them tagged with their type",
            ));
        }
        Ok(())
    }

    /// Point values are later: refuse a statement that reads one, by name (`only`) or as part
    /// of a whole node or relationship (`None`).
    fn no_point(&self, v: VarId, only: Option<&str>) -> Result<(), Error> {
        let props: Vec<&crate::mapping::Property> = match &self.b.vars[v].kind {
            VarKind::Node { labels } => labels
                .iter()
                .flat_map(|&i| &self.m.nodes[i].properties)
                .collect(),
            VarKind::Relationship { sources, .. } => sources
                .iter()
                .flat_map(|&i| &self.m.relationships[i].properties)
                .collect(),
            VarKind::Value(_) => Vec::new(),
        };
        if props
            .iter()
            .any(|p| p.value_type == ValueType::Point && only.is_none_or(|n| n == p.name))
        {
            return Err(self.refuse(
                "read.values.point",
                "point values are later: return the other properties by name",
            ));
        }
        Ok(())
    }

    /// The plan of a whole read: of its clauses, or of each part of a `UNION` in turn.
    fn statement(&mut self) -> Result<Plan, Error> {
        let b = self.b;
        let Some(all) = b.union_all() else {
            let mut plan = self.run(&b.clauses)?;
            if !self.call_rows.is_empty() {
                plan = Plan::With {
                    rows: std::mem::take(&mut self.call_rows),
                    body: Box::new(plan),
                };
            }
            self.prune(&mut plan)?;
            crate::prune::rows_before_calls(&mut plan);
            if crate::seed::names_too_often(&mut plan) {
                return Err(self.refuse(
                    "ext.call_subquery",
                    "aggregate in fewer CALL subqueries one after the other: return several counts from one, or use COUNT { }",
                ));
            }
            self.restrict_later(&mut plan);
            // after the seeding, which has to see a union to restrict its parts
            crate::prune::compute_graphs_once(&mut plan);
            return Ok(plan);
        };
        self.union_dedup = !all;
        self.union_types = b.columns(self.m).into_iter().map(|(_, t)| t).collect();
        let mut inputs = Vec::new();
        let mut entities = None;
        for part in b.parts() {
            let mut plan = self.run(part)?;
            self.prune(&mut plan)?;
            inputs.push(plan);
            // each part has its own unread patterns: their rows add up, and do not multiply
            self.finish_unread_part(None);
            let part = std::mem::take(&mut self.entities);
            match &entities {
                None => entities = Some(part),
                Some(first) if *first == part => {}
                Some(_) => {
                    return Err(self.refuse(
                        "read.union",
                        "the parts of a UNION ALL return a node or relationship in one column with the same properties, as from one table: return the properties you need, as in RETURN n.id AS id",
                    ));
                }
            }
        }
        self.entities = entities.unwrap_or_default();
        let distinct = (!all).then(|| self.union_types.iter().map(|t| *t == Type::Json).collect());
        let mut plan = Plan::Union { inputs, distinct };
        self.restrict_later(&mut plan);
        crate::prune::compute_graphs_once(&mut plan);
        Ok(plan)
    }

    /// Start each later pattern from the rows before it (see [`crate::seed`]), and let each walk
    /// be searched by its ends (see [`crate::walk_ends`]). The plan for the
    /// analytical copy stays as it is: it reads whole tables well.
    fn restrict_later(&mut self, plan: &mut Plan) {
        if !self.strict && !PATTERNS_WHOLE.with(|w| w.get()) {
            crate::seed::later_patterns(plan, &self.shared, self.m);
            if self.walked && crate::walk_ends::all_one_way(plan) {
                crate::walk_ends::search_by_ends(plan, true, self.m);
            }
        }
    }

    /// Keep a branch separate until all its following MATCH clauses have been planned.
    fn finish_unread_part(&mut self, limit: Option<i64>) {
        self.unread_parts.push(UnreadPart {
            tables: std::mem::take(&mut self.unread_tables),
            limit,
        });
    }

    fn run(&mut self, clauses: &[Clause]) -> Result<Plan, Error> {
        self.run_from(Plan::Unit, clauses)
    }

    fn run_from(&mut self, mut rel: Plan, clauses: &[Clause]) -> Result<Plan, Error> {
        for (i, c) in clauses.iter().enumerate() {
            rel = match c {
                Clause::Match {
                    optional,
                    paths,
                    filter,
                } => {
                    let set_only = !*optional && rows_only_as_a_set(&clauses[i + 1..]);
                    self.match_clause(rel, *optional, paths, filter.as_ref(), set_only)?
                }
                Clause::Unwind { list, var } => {
                    let alias = self.name("u");
                    Plan::Unwind {
                        input: Box::new(rel),
                        list: self.bind_element(*var, list, &alias)?,
                        alias,
                    }
                }
                Clause::Search(s) => self.search_clause(rel, s)?,
                Clause::Dijkstra(d) => self.dijkstra(rel, d)?,
                Clause::Graph(g) => self.graph(rel, g)?,
                Clause::MetaData(d) => self.meta_data(rel, d)?,
                Clause::Subquery {
                    clauses,
                    per_row: false,
                } => self.subquery(clauses)?,
                Clause::Subquery { clauses, .. } => self.call_per_row(rel, clauses)?,
                // a write plans its reading part only (`plan_write`)
                // `statement` plans each part on its own, and a write has no UNION
                Clause::Union { .. }
                | Clause::Create { .. }
                | Clause::Merge { .. }
                | Clause::MergeRelationship { .. }
                | Clause::Set(_)
                | Clause::Delete { .. } => {
                    return Err(self.refuse(
                        "write.multipart",
                        "end the statement after its writes and an optional RETURN",
                    ));
                }
                Clause::Project(p) => {
                    for it in &p.items {
                        if self.tagged_inside(&it.expr) {
                            self.tagged.insert(it.var);
                        }
                    }
                    self.projection(rel, p)?
                }
            };
        }
        Ok(rel)
    }

    /// Each branch ends at a WITH-like projection. Keep every column, including the
    /// node key, until the UNION has compared the complete rows.
    fn subquery(&mut self, clauses: &[Clause]) -> Result<Plan, Error> {
        let Some(all) = clauses.iter().find_map(|c| match c {
            Clause::Union { all } => Some(*all),
            _ => None,
        }) else {
            let input = self.run(clauses)?;
            if let Some(Clause::Project(p)) = clauses.last() {
                self.finish_unread_part(call_limit(p, false));
            }
            return Ok(input);
        };
        // The seed rewrite identifies columns by alias. Quantifiers have their own q1, q2, ...
        let alias = self.name("call");
        let mut inputs = Vec::new();
        let mut columns = BTreeMap::new();
        let mut names = Vec::new();
        let mut exported = Vec::new();
        for part in clauses.split(|c| matches!(c, Clause::Union { .. })) {
            let input = self.run(part)?;
            let Some(Clause::Project(p)) = part.last() else {
                unreachable!("the resolver requires RETURN");
            };
            let mut items = Vec::new();
            for (i, item) in p.items.iter().enumerate() {
                if !all {
                    self.compare(&item.expr)?;
                }
                let layout = self.layout(item.var)?.clone();
                let out = self.emit(&layout, &mut items);
                if inputs.is_empty() {
                    columns.insert(item.var, out.rebase(&alias));
                    exported.push(item.var);
                } else {
                    self.merge_output(exported[i], item.var);
                }
            }
            if inputs.is_empty() {
                names.extend(items.iter().map(|(_, n)| n.clone()));
            } else {
                if items.len() != names.len() {
                    return Err(self.refuse(
                        "ext.call_subquery",
                        "return the same columns from each branch",
                    ));
                }
                for ((_, name), first) in items.iter_mut().zip(&names) {
                    name.clone_from(first);
                }
            }
            inputs.push(Plan::Project {
                input: Box::new(input),
                items,
                distinct: false,
            });
            self.finish_unread_part(call_limit(p, !all));
        }
        self.cols = columns;
        let distinct = (!all).then(|| vec![false; names.len()]);
        Ok(Plan::Derived {
            input: Box::new(Plan::Union { inputs, distinct }),
            alias,
        })
    }

    /// A scan of the rows before a CALL, under an alias of its own, and their layouts there.
    fn scan_outer(&mut self) -> (Plan, SExpr, BTreeMap<VarId, Layout>) {
        let alias = self.name("call");
        let per_row = self.per_row.as_ref().expect("inside a CALL");
        let layouts = per_row
            .outer
            .iter()
            .map(|(v, l)| (*v, l.clone().rebase(&alias)))
            .collect();
        let row = col(&alias, &per_row.rid);
        let table = per_row.table.clone();
        (Plan::Scan { table, alias }, row, layouts)
    }

    /// `CALL { }` after other clauses. SQLite has no `LATERAL`, so the rows before the CALL
    /// become a table that numbers them, and the clauses of the body run on from it, which
    /// keeps the index lookups of their patterns. Every projection of the body carries the
    /// number and the outer variables along, and groups, removes duplicates, sorts, and limits
    /// per number. So a row whose body gives no rows is dropped, and equal rows stay apart.
    fn call_per_row(&mut self, rel: Plan, clauses: &[Clause]) -> Result<Plan, Error> {
        let table = format!("humemdb_call{}", self.call_rows.len() + 1);
        let rid = self.name("rid");
        let mut items = vec![(SExpr::Call(SqlFn::RowNumber(0), Vec::new()), rid.clone())];
        let mut outer = Vec::new();
        for (v, lay) in std::mem::take(&mut self.cols) {
            outer.push((v, self.emit(&lay, &mut items)));
        }
        self.call_rows.push((
            table.clone(),
            Plan::Project {
                input: Box::new(rel),
                items,
                distinct: false,
            },
        ));
        self.per_row = Some(PerRow {
            table,
            rid,
            row: SExpr::Null,
            outer,
        });
        let all = clauses.iter().find_map(|c| match c {
            Clause::Union { all } => Some(*all),
            _ => None,
        });
        let alias = self.name("call");
        let mut inputs = Vec::new();
        let mut names: Vec<String> = Vec::new();
        // the columns that a UNION compares: the number of the outer row and what is returned
        let mut compared = Vec::new();
        let mut columns = BTreeMap::new();
        let mut exported = Vec::new();
        let mut single = None;
        let before = std::mem::take(&mut self.unread_tables);
        let mut passed_on = Vec::new();
        for part in clauses.split(|c| matches!(c, Clause::Union { .. })) {
            let (scan, row, layouts) = self.scan_outer();
            self.cols = layouts;
            self.per_row.as_mut().expect("inside a CALL").row = row;
            let input = self.run_from(scan, part)?;
            let Some(Clause::Project(p)) = part.last() else {
                unreachable!("the resolver requires RETURN");
            };
            // A part reads its own unread patterns once for each row before the CALL,
            // whatever it then returns. The one part of a CALL with no bound on its rows
            // passes them all on; else they are counted as those of a UNION part are.
            let limit = call_limit(p, all == Some(false));
            if !self.unread_tables.is_empty() {
                let read: Vec<String> = before.iter().chain(&self.unread_tables).cloned().collect();
                if read.len() >= 2 {
                    self.part_checks
                        .push(unread_product_check(&read, &[], None));
                }
            }
            if all.is_none() && limit.is_none() {
                passed_on = std::mem::take(&mut self.unread_tables);
            } else {
                self.finish_unread_part(limit);
            }
            let Some(all) = all else {
                single = Some(input);
                break;
            };
            // each part gives the same columns: the row, the outer variables, and its own
            let per_row = self.per_row.as_ref().expect("inside a CALL");
            let mut items = vec![(per_row.row.clone(), per_row.rid.clone())];
            let outer: Vec<VarId> = per_row.outer.iter().map(|(v, _)| *v).collect();
            let returned = p.items.iter().map(|i| i.var);
            for (i, v) in outer.iter().copied().chain(returned).enumerate() {
                if !all && i >= outer.len() {
                    self.compare(&p.items[i - outer.len()].expr)?;
                }
                let layout = self.layout(v)?.clone();
                let first = items.len();
                let out = self.emit(&layout, &mut items);
                if inputs.is_empty() {
                    if i >= outer.len() {
                        compared.extend(items[first..].iter().map(|(_, n)| n.clone()));
                    }
                    columns.insert(v, out.rebase(&alias));
                    exported.push(v);
                } else if i >= outer.len() {
                    self.merge_output(exported[i], v);
                }
            }
            if inputs.is_empty() {
                names.extend(items.iter().map(|(_, n)| n.clone()));
            } else {
                if items.len() != names.len() {
                    return Err(self.refuse(
                        "ext.call_subquery",
                        "return the same columns from each branch",
                    ));
                }
                for ((_, name), first) in items.iter_mut().zip(&names) {
                    name.clone_from(first);
                }
            }
            inputs.push(Plan::Project {
                input: Box::new(input),
                items,
                distinct: false,
            });
        }
        self.per_row = None;
        self.unread_tables = before;
        self.unread_tables.append(&mut passed_on);
        if let Some(input) = single {
            return Ok(input);
        }
        self.cols = columns;
        // A UNION compares every column, and SQLite takes no more than it takes in a result.
        // Past that, group over UNION ALL: the number of the outer row decides the outer variables.
        let wide = all == Some(false) && names.len() > MAX_RESULT_COLUMNS;
        let mut union = Plan::Union {
            inputs,
            distinct: (all == Some(false) && !wide).then(|| vec![false; names.len()]),
        };
        if wide {
            compared.push(names[0].clone());
            let from = self.name("call");
            union = Plan::Aggregate {
                input: Box::new(Plan::Derived {
                    input: Box::new(union),
                    alias: from.clone(),
                }),
                items: names.iter().map(|n| (col(&from, n), n.clone())).collect(),
                group_by: compared.iter().map(|n| col(&from, n)).collect(),
                distinct: false,
            };
        }
        Ok(Plan::Derived {
            input: Box::new(union),
            alias,
        })
    }

    /// The aggregates of a CALL body with no grouping key give one row for every outer row,
    /// also where the body matched nothing: `grouped` has a row for each outer row that has
    /// input rows, and the others take what the aggregates give of no rows.
    fn aggregate_per_row(
        &mut self,
        rel: Plan,
        items: Vec<(SExpr, String)>,
    ) -> Result<(Plan, Vec<(VarId, Layout)>), Error> {
        let per_row = self.per_row.as_ref().expect("inside a CALL");
        let (rid, row) = (per_row.rid.clone(), per_row.row.clone());
        let group = self.name("call");
        let mut grouped = items.clone();
        grouped.push((row.clone(), rid.clone()));
        let grouped = Plan::Aggregate {
            input: Box::new(rel),
            items: grouped,
            group_by: vec![row],
            distinct: false,
        };
        let (scan, outer_row, layouts) = self.scan_outer();
        let found = col(&group, &rid);
        let mut out: Vec<(SExpr, String)> = items
            .into_iter()
            .map(|(mut of_none, n)| {
                // of no rows: the arguments are never read, so they need no table. A scalar
                // SELECT in the branch runs only for a row that has no group, so that an
                // error such as 1 / count(*) stays where Cypher raises it
                null_the_input(&mut of_none);
                let none = SExpr::Scalar(Box::new(Plan::Aggregate {
                    input: Box::new(Plan::Filter {
                        input: Box::new(Plan::Unit),
                        predicate: SExpr::Bool(false),
                    }),
                    items: vec![(of_none, n.clone())],
                    group_by: Vec::new(),
                    distinct: false,
                }));
                let value = SExpr::Case {
                    subject: None,
                    branches: vec![(SExpr::IsNull(false, Box::new(found.clone())), none)],
                    otherwise: Some(Box::new(col(&group, &n))),
                };
                (value, n)
            })
            .collect();
        out.push((outer_row.clone(), rid));
        let outer = self.pass_outer(&layouts, &mut out)?;
        let joined = Plan::Join {
            left: Box::new(scan),
            right: Box::new(Plan::Derived {
                input: Box::new(grouped),
                alias: group,
            }),
            outer: true,
            on: eq(outer_row, found),
            in_order: false,
        };
        let joined = Plan::Project {
            input: Box::new(joined),
            items: out,
            distinct: false,
        };
        Ok((joined, outer))
    }

    /// Adds the columns of the outer variables, as `layouts` has them, to a projection.
    fn pass_outer(
        &mut self,
        layouts: &BTreeMap<VarId, Layout>,
        items: &mut Vec<(SExpr, String)>,
    ) -> Result<Vec<(VarId, Layout)>, Error> {
        let vars: Vec<VarId> = layouts.keys().copied().collect();
        Ok(vars
            .into_iter()
            .map(|v| (v, self.emit(&layouts[&v], items)))
            .collect())
    }

    /// `ORDER BY`, `SKIP`, and `LIMIT` inside a CALL: they apply to the rows of each outer
    /// row, so the rows are numbered within it.
    fn slice_per_row(
        &mut self,
        plan: Plan,
        row: &str,
        keys: Vec<(SExpr, bool)>,
        skip: Option<SExpr>,
        limit: Option<SExpr>,
    ) -> Result<Plan, Error> {
        if skip.is_none() && limit.is_none() {
            if keys.is_empty() {
                return Ok(plan);
            }
            let mut all = vec![(SExpr::Out(row.to_owned()), false)];
            all.extend(keys);
            return Ok(Plan::Sort {
                input: Box::new(plan),
                keys: all,
            });
        }
        let names: Vec<String> = crate::prune::top_names(&plan)
            .expect("a projection has named columns")
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut plan = plan;
        let mut descending = 0u64;
        let mut sorted = Vec::new();
        if keys.len() >= 64 {
            return Err(self.refuse("ext.call_subquery", "sort by fewer expressions"));
        }
        if let Plan::Project { items, .. } | Plan::Aggregate { items, .. } = &mut plan {
            for (i, (mut key, desc)) in keys.into_iter().enumerate() {
                // a window cannot name a column of its own SELECT
                crate::prune::expr_each(&mut key, &mut |e| {
                    if let SExpr::Out(name) = e
                        && let Some((value, _)) = items.iter().find(|(_, n)| n == name)
                    {
                        *e = value.clone();
                    }
                });
                let name = self.name("s");
                items.push((key, name.clone()));
                sorted.push(name);
                descending |= u64::from(desc) << i;
            }
        }
        let inner = self.name("call");
        let number = self.name("n");
        let mut args = vec![col(&inner, row)];
        args.extend(sorted.iter().map(|n| col(&inner, n)));
        let pass = |alias: &str| -> Vec<(SExpr, String)> {
            names.iter().map(|n| (col(alias, n), n.clone())).collect()
        };
        let mut items = pass(&inner);
        items.push((
            SExpr::Call(SqlFn::RowNumber(descending), args),
            number.clone(),
        ));
        let numbered = self.name("call");
        let position = col(&numbered, &number);
        let mut tests = Vec::new();
        if let Some(limit) = limit {
            let last = match &skip {
                Some(skip) => SExpr::Binary(SqlOp::Add, Box::new(skip.clone()), Box::new(limit)),
                None => limit,
            };
            tests.push(SExpr::Binary(
                SqlOp::Le,
                Box::new(position.clone()),
                Box::new(last),
            ));
        }
        if let Some(skip) = skip {
            tests.push(SExpr::Binary(
                SqlOp::Gt,
                Box::new(position.clone()),
                Box::new(skip),
            ));
        }
        let mut out = pass(&numbered);
        out.push((position, number.clone()));
        let kept = Plan::Project {
            input: Box::new(Plan::Filter {
                input: Box::new(Plan::Derived {
                    input: Box::new(Plan::Project {
                        input: Box::new(Plan::Derived {
                            input: Box::new(plan),
                            alias: inner,
                        }),
                        items,
                        distinct: false,
                    }),
                    alias: numbered,
                }),
                predicate: and(tests),
            }),
            items: out,
            distinct: false,
        };
        Ok(Plan::Sort {
            input: Box::new(kept),
            keys: vec![
                (SExpr::Out(row.to_owned()), false),
                (SExpr::Out(number), false),
            ],
        })
    }

    /// The first variable names the result, but any branch can supply its value.
    fn merge_output(&mut self, first: VarId, other: VarId) {
        if !self.sure_numbers.contains(&other) {
            self.sure_numbers.remove(&first);
        }
        if self.tagged.contains(&other) {
            self.tagged.insert(first);
        }
        if self.json_values.contains(&other) {
            self.json_values.insert(first);
        }
        if let Some(origins) = self.origins.remove(&other) {
            self.origins.entry(first).or_default().extend(origins);
        }
        if let Some(kinds) = self.kinds.remove(&other) {
            self.kinds.entry(first).or_default().extend(kinds);
        }
    }

    /// The table a search index ranks, and its one key column: a node table, or an edge table.
    fn ranked_key(&self, ranked: Ranked) -> (String, String) {
        match ranked {
            Ranked::Node(label) => {
                let n = &self.m.nodes[label];
                (n.table.clone(), n.key[0].clone())
            }
            Ranked::Edge(source) => match &self.m.relationships[source].origin {
                RelationshipOrigin::Table { table, key } => (table.clone(), key[0].clone()),
                RelationshipOrigin::ForeignKey { .. } => unreachable!("an edge table has a key"),
            },
        }
    }

    /// The layout of a variable over a row of the table a search index ranks.
    fn ranked_layout(&self, v: VarId, alias: &str, ranked: Ranked) -> Layout {
        match ranked {
            Ranked::Node(label) => self.node_layout(v, alias, label),
            Ranked::Edge(source) => {
                let (table, key) = self.ranked_key(ranked);
                let own = self.read(&table, alias, &key);
                self.rel_layout(v, source, alias, &[own])
            }
        }
    }

    fn key_table(&self, idx: &SearchIndex, ranked: Ranked) -> Option<KeyTable> {
        let (node, column) = self.ranked_key(ranked);
        idx.key_table.as_ref().map(|table| KeyTable {
            table: table.clone(),
            node,
            column,
        })
    }

    /// The tests that a row of an edge table is a relationship that `MATCH` binds: both ends
    /// hold a reference, and a node has it. An edge table without enforced, non-null foreign
    /// keys can hold a row that fails them, which no `MATCH` returns and a search must not rank.
    fn endpoints(&mut self, source: usize, alias: &str) -> SExpr {
        let m = self.m;
        let r = &m.relationships[source];
        let (RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table }) =
            &r.origin;
        let mut tests = Vec::new();
        for end in [&r.from, &r.to] {
            let node = self.name("e");
            let on = end
                .columns
                .iter()
                .zip(&end.referenced)
                .map(|(c, k)| reference_eq(m, (table, alias), (&end.table, &node), c, k))
                .collect();
            tests.push(SExpr::Exists(Box::new(Plan::Filter {
                input: Box::new(Plan::Scan {
                    table: end.table.clone(),
                    alias: node,
                }),
                predicate: and(on),
            })));
        }
        and(tests)
    }

    /// The filter inside a `SEARCH` subclause, planned over its own alias of the table that the
    /// index ranks. The rows of an edge table are first those whose ends exist, so that the
    /// nearest `k` are all relationships that `MATCH` binds.
    fn selection(
        &mut self,
        s: &Search,
        ranked: Ranked,
        filter: Option<&Expr>,
    ) -> Result<Selection, Error> {
        let alias = self.name("f");
        let lay = self.ranked_layout(s.node, &alias, ranked);
        self.cols.insert(s.node, lay);
        let mut tests = Vec::new();
        if let Ranked::Edge(source) = ranked {
            tests.push(self.endpoints(source, &alias));
        }
        if let Some(f) = filter {
            tests.push(self.value(f)?);
        }
        let endpoints_only = filter.is_none();
        // every statement of a filtered search reads this filter as a `WHERE`, so it takes the
        // form of one, which an index of the filtered column can serve (#882)
        let filter = for_where(&and(tests), &Plan::Unit, &[], true);
        Ok(Selection {
            alias,
            filter,
            endpoints_only,
        })
    }

    /// The hits of a search joined to its node table, then to what came before (the arguments
    /// read no variable, so the search runs once).
    fn search_clause(&mut self, rel: Plan, s: &Search) -> Result<Plan, Error> {
        let idx = &self.m.search[s.index];
        let label = ranked(self.text, self.m, idx)?;
        let search = match idx.kind {
            SearchKind::FullText => SearchPlan::FullText {
                table: idx.search_table.clone(),
                columns: idx.columns.clone(),
                query: self.value(&s.query)?,
                limit: s.limit.as_ref().map(|e| self.value(e)).transpose()?,
                keys: self.key_table(idx, label),
            },
            SearchKind::Vector(similarity) => SearchPlan::Vector {
                index: idx.search_table.clone(),
                node: idx.table.clone(),
                key: self.ranked_key(label).1,
                column: idx.columns[0].clone(),
                similarity,
                query: self.vector_query(&s.query)?,
                k: match &s.limit {
                    Some(k) => self.value(k)?,
                    None => SExpr::Null,
                },
                keys: self.key_table(idx, label),
                selection: match (&s.prefilter, label) {
                    (None, Ranked::Node(_)) => None,
                    (f, _) => Some(Box::new(self.selection(s, label, f.as_ref())?)),
                },
            },
        };
        let (q, t) = (self.name("q"), self.name("t"));
        let (table, key) = self.ranked_key(label);
        let joined = Plan::Expand {
            input: Box::new(Plan::Search {
                search,
                alias: q.clone(),
            }),
            table,
            alias: t.clone(),
            on: eq(col(&t, &key), col(&q, "key")),
        };
        let lay = self.ranked_layout(s.node, &t, label);
        self.cols.insert(s.node, lay);
        self.cols.insert(s.score, Layout::value(col(&q, "score")));
        let rel = if matches!(rel, Plan::Unit) {
            joined
        } else {
            Plan::Join {
                left: Box::new(rel),
                right: Box::new(joined),
                outer: false,
                on: SExpr::Bool(true),
                in_order: false,
            }
        };
        Ok(
            match s.filter.as_ref().map(|f| self.value(f)).transpose()? {
                Some(predicate) => Plan::Filter {
                    input: Box::new(rel),
                    predicate,
                },
                None => rel,
            },
        )
    }

    /// The rows of `apoc.meta.data`, which are in the statement as one JSON value.
    fn meta_data(&mut self, rel: Plan, d: &MetaData) -> Result<Plan, Error> {
        let alias = self.name("m");
        for &(v, column) in &d.yields {
            let value = SExpr::Call(
                SqlFn::JsonGet,
                vec![col(&alias, "value"), SExpr::Str(format!("$[{column}]"))],
            );
            self.cols.insert(v, Layout::value(value));
        }
        let rel = Plan::Unwind {
            input: Box::new(rel),
            list: SExpr::Str(d.rows.clone()),
            alias,
        };
        Ok(
            match d.filter.as_ref().map(|f| self.value(f)).transpose()? {
                Some(predicate) => Plan::Filter {
                    input: Box::new(rel),
                    predicate,
                },
                None => rel,
            },
        )
    }

    fn match_clause(
        &mut self,
        rel: Plan,
        optional: bool,
        paths: &[Path],
        filter: Option<&Expr>,
        set_only: bool,
    ) -> Result<Plan, Error> {
        let unread = unread_patterns(self.b, paths, filter);
        self.pushdown = filter.cloned();
        if let Some(spec) = self.reach_spec(paths)?
            && spec.bound
        {
            self.pushdown = None;
            return self.reach_between(rel, optional, &spec, filter);
        }
        let walks = paths
            .iter()
            .flat_map(|p| &p.steps)
            .any(|s| s.length.is_some_and(syntax::ast::Length::unbounded));
        self.carried = walks
            && !matches!(rel, Plan::Unit)
            && crate::seed::seeds_walks(&rel, self.m, &self.call_rows);
        let related = self.match_relation(paths, &unread, set_only);
        self.carried = false;
        self.pushdown = None;
        let (m, lays) = related?;
        let mut on = Vec::new();
        for (v, lay) in &lays {
            if let Some(old) = self.cols.get(v) {
                if let SExpr::Column { alias, name } = &lay.id {
                    self.shared.insert((alias.clone(), name.clone()));
                }
                on.push(eq(old.id.clone(), lay.id.clone()));
            }
        }
        for (v, lay) in lays {
            self.cols.entry(v).or_insert(lay);
        }
        // SQLite can push a later list filter into every UNION arm before
        // applying the join or the other WHERE terms. Leave those terms
        // indexable. Only a failed conversion needs to check them again.
        let mut lists = Vec::new();
        for p in paths {
            if let Some(cols) = p.var.and_then(|v| self.b.path_lists.get(&v)) {
                lists.extend(cols.nodes);
                lists.extend(cols.relationships);
            }
        }
        let f = if lists.is_empty() {
            filter.map(|f| self.value(f)).transpose()?
        } else {
            let mut terms = Vec::new();
            if let Some(predicate) = filter {
                conjuncts(predicate, &mut terms);
            }
            let (late, early): (Vec<_>, Vec<_>) = terms
                .into_iter()
                .partition(|term| lists.iter().any(|&v| crate::resolve::mentions(term, v)));
            let mut tests = early
                .into_iter()
                .map(|t| self.value(t))
                .collect::<Result<Vec<_>, _>>()?;
            let mut fail = SExpr::Call(SqlFn::TypeFail, vec![SExpr::Str(
                "a path list cannot hold a binary property, invalid JSON, or a malformed vector. Return the endpoints or length instead".into()
            )]);
            if !on.is_empty() || !tests.is_empty() {
                let matched = and(on.iter().chain(&tests).cloned().collect());
                fail = SExpr::Case {
                    subject: None,
                    branches: vec![(matched, fail)],
                    otherwise: None,
                };
            }
            for v in lists {
                let list = self.layout(v)?.id.clone();
                self.cols.insert(
                    v,
                    Layout::value(SExpr::Call(SqlFn::Coalesce, vec![list, fail.clone()])),
                );
            }
            for term in late {
                tests.push(self.value(term)?);
            }
            filter.map(|_| and(tests))
        };
        Ok(if optional {
            // the `ON` of a left join keeps a pair only when it is true, as a `WHERE` keeps a
            // row, so the filter takes the form of one, which an index can serve (#894)
            // but the check of a text column is not split from its comparison (`sargable`): SQLite
            // may not flatten the right side of a left join, and then compares first
            on.extend(f.map(|f| for_where(&f, &m, &union_aliases(&m), false)));
            Plan::Join {
                left: Box::new(rel),
                right: Box::new(m),
                outer: true,
                on: and(on),
                in_order: false,
            }
        } else {
            let joined = if matches!(rel, Plan::Unit) && on.is_empty() {
                m
            } else {
                // inside a CALL the outer rows are read first, and the pattern is looked up
                // for each of them
                let in_order = self.per_row.is_some() && !on.is_empty();
                Plan::Join {
                    left: Box::new(rel),
                    right: Box::new(m),
                    outer: false,
                    on: and(on),
                    in_order,
                }
            };
            match f {
                Some(predicate) => Plan::Filter {
                    input: Box::new(joined),
                    predicate,
                },
                None => joined,
            }
        })
    }

    // Sharing a prefix requires visiting every length. Keep the original plans when
    // earlier matches, predicates or a limit could prune the work, including subqueries.
    fn share_lengths(&self, paths: &[Path]) -> bool {
        let [
            Clause::Match {
                optional: false,
                paths: whole,
                filter: None,
            },
            Clause::Project(last),
        ] = self.b.clauses.as_slice()
        else {
            return false;
        };
        if paths != whole
            || !last.last
            || last.limit.is_some()
            || last.skip.is_some()
            || last.filter.is_some()
            || !last.order_by.is_empty()
        {
            return false;
        }
        let [p] = paths else { return false };
        let [s] = p.steps.as_slice() else {
            return false;
        };
        let [choice] = s.choices.as_slice() else {
            return false;
        };
        if p.var.is_none()
            || p.shortest
            || !s.length.is_some_and(|len| len.min > 0 && !len.unbounded())
        {
            return false;
        }
        // Walk tokens must distinguish every relationship. A REAL key can lose
        // precision on conversion to text. Only use a known integer row identity.
        let rel = &self.m.relationships[choice.source];
        let RelationshipOrigin::Table { table: holder, key } = &rel.origin else {
            return false;
        };
        // The walk re-joins nodes by their mapped key. Alternate references can
        // reach NULL keys. The edge need not share the node's type: hop keeps
        // the node join when the reference would change the comparison.
        let Some(node) = self.m.node_of(&rel.from.table) else {
            return false;
        };
        let n = &self.m.nodes[node];
        if !matches!(key.as_slice(), [id] if self.m.is_row_id(holder, id) == Some(true))
            || rel.from.table != rel.to.table
            || [&rel.from, &rel.to].iter().any(|end| {
                end.referenced.len() != n.key.len()
                    || !n.key.iter().all(|k| end.referenced.contains(k))
            })
            || n.key.iter().any(|k| {
                self.m.collation(&n.table, k) != Collation::Binary
                    || !self
                        .m
                        .affinities
                        .contains_key(&(n.table.clone(), k.clone()))
            })
        {
            return false;
        }
        // A declared graph key need not be unique. Each lookup must recover just
        // the row that supplied the key, under the column's own comparison.
        let Some(facts) = self.m.tables.get(&rel.from.table) else {
            return false;
        };
        !facts.view
            && facts.unique.iter().zip(&facts.collations).any(|(key, by)| {
                key == &n.key
                    && by.len() == key.len()
                    && by.iter().all(|c| c.eq_ignore_ascii_case("BINARY"))
            })
    }

    /// The relation of a set of patterns, as a derived table, and the layout of each variable
    /// it exports.
    ///
    /// `unread` holds the node patterns that nothing reads and nothing connects (see
    /// [`unread_patterns`]). Each only repeats every row once for every row of its table, so
    /// when the rows are used as a set (`set_only`) a pattern is an existence test, and the
    /// product of the rows is never built. Otherwise it stays a join, and the statement checks
    /// the size of the product before it runs ([`MAX_UNREAD_PRODUCT`]).
    fn match_relation(
        &mut self,
        paths: &[Path],
        unread: &BTreeSet<VarId>,
        set_only: bool,
    ) -> Result<(Plan, Vec<(VarId, Layout)>), Error> {
        let reach = self.reach_spec(paths)?;
        let mut alts = if reach.is_some() {
            Vec::new()
        } else {
            self.alternatives(paths)?
        };
        if self.certainly_too_wide(paths, &alts) {
            return Err(self.too_many_tables());
        }
        // A single directed step with one choice and common endpoints differs only in
        // length across alternatives. Share its prefix instead of rendering all pairs of
        // distinct edges for every length (#832). Count branches before sharing them.
        let bounded_walk = alts.len() >= 32
            && !paths
                .iter()
                .any(|p| p.var.is_some_and(|v| self.b.path_lists.contains_key(&v)))
            && self.share_lengths(paths)
            && alts.iter().all(|a| a.labels == alts[0].labels);
        if bounded_walk {
            alts.truncate(1);
            // The walk supplies the whole length, including the first hop.
            alts[0].picks[0].clear();
        }
        let tests: BTreeSet<VarId> = if set_only {
            unread.clone()
        } else {
            BTreeSet::new()
        };
        let mut shapes = Vec::new();
        for v in self.exports(paths) {
            if tests.contains(&v) {
                continue;
            }
            let props: Vec<String> = self
                .b
                .properties(self.m, v)
                .into_iter()
                .map(|(n, _)| n)
                .chain(
                    self.mixed_vectors(v)
                        .map(|name| format!("{VECTOR_ROUNDING}{name}")),
                )
                .chain(
                    self.mixed_properties(v)
                        .map(|name| format!("{OPEN_JSON_TYPE}{name}")),
                )
                .chain(
                    self.mixed_properties(v)
                        .filter(|name| self.holds_text(v, name))
                        .map(|name| format!("{STORED_TEXT}{name}")),
                )
                .collect();
            // the analytical copy has no stored type to read
            if self.strict && self.mixed_properties(v).next().is_some() {
                return Err(self.refuse("read.where", "read these tables on SQLite"));
            }
            let (id, label) = (self.name("c"), self.name("c"));
            let props = props.into_iter().map(|n| (n, self.name("c"))).collect();
            shapes.push(Shape {
                var: v,
                id,
                label,
                props,
            });
        }
        // a relation with no column has the one column of a constant, for SQL's sake
        let filler = shapes.is_empty().then(|| self.name("c"));
        let mut selects = Vec::new();
        if let Some(spec) = &reach {
            selects = self.reach_selects(paths, spec, &shapes)?;
        }
        for (i, a) in alts.iter().enumerate() {
            let mut select = self.alt_select(paths, a, &shapes, &tests, bounded_walk)?;
            // the first way to match is a real one, so the rows of the clause are at least the
            // product of its tables
            if !set_only && i == 0 {
                let tables = unread
                    .iter()
                    .filter_map(|v| a.labels.get(v))
                    .map(|&l| self.m.nodes[l].table.clone());
                self.unread_tables.extend(tables);
            }
            if let (Some(name), Plan::Project { items, .. }) = (&filler, &mut select) {
                items.push((SExpr::Int(1), name.clone()));
            }
            selects.push(select);
        }
        let m = match selects.len() {
            0 => Plan::Project {
                input: Box::new(Plan::Filter {
                    input: Box::new(Plan::Unit),
                    predicate: SExpr::Bool(false),
                }),
                items: shapes
                    .iter()
                    .flat_map(|s| {
                        [s.id.clone(), s.label.clone()]
                            .into_iter()
                            .chain(s.props.iter().map(|(_, c)| c.clone()))
                    })
                    .chain(filler.clone())
                    .map(|n| (SExpr::Null, n))
                    .collect(),
                distinct: false,
            },
            1 => selects.remove(0),
            _ => Plan::Union {
                inputs: selects,
                distinct: None,
            },
        };
        let q = self.name("m");
        let lays = shapes
            .iter()
            .map(|s| {
                (
                    s.var,
                    Layout {
                        id: col(&q, &s.id),
                        label: col(&q, &s.label),
                        props: s
                            .props
                            .iter()
                            .map(|(n, c)| (n.clone(), col(&q, c)))
                            .collect(),
                    },
                )
            })
            .collect();
        Ok((
            Plan::Derived {
                input: Box::new(m),
                alias: q,
            },
            lays,
        ))
    }

    /// The variables a pattern relation exports: every node and relationship of its patterns
    /// (an anonymous one may have a property map to test), except the hops of variable-length
    /// steps, and the ends of named relationships (read by `startNode()` and `endNode()`).
    fn exports(&self, paths: &[Path]) -> Vec<VarId> {
        let mut out: Vec<VarId> = Vec::new();
        let add = |v: VarId, out: &mut Vec<VarId>| {
            if !out.contains(&v) {
                out.push(v);
            }
        };
        for p in paths {
            let mut vars = vec![p.start];
            for s in &p.steps {
                if s.length.is_none() {
                    vars.push(s.rel);
                }
                vars.push(s.node);
            }
            vars.extend(p.var);
            if let Some(lists) = p.var.and_then(|v| self.b.path_lists.get(&v)) {
                vars.extend(lists.nodes);
                vars.extend(lists.relationships);
            }
            for v in vars {
                add(v, &mut out);
                if let VarKind::Relationship {
                    start: Some(s),
                    end: Some(e),
                    ..
                } = &self.b.vars[v].kind
                {
                    add(*s, &mut out);
                    add(*e, &mut out);
                }
            }
        }
        out
    }

    fn alternatives(&self, paths: &[Path]) -> Result<Vec<Alt>, Error> {
        let mut steps: Vec<(VarId, &Step)> = Vec::new();
        let mut nodes: Vec<VarId> = Vec::new();
        for p in paths {
            let mut left = p.start;
            if !nodes.contains(&left) {
                nodes.push(left);
            }
            for s in &p.steps {
                steps.push((left, s));
                if !nodes.contains(&s.node) {
                    nodes.push(s.node);
                }
                left = s.node;
            }
        }
        let out = self.ways(&steps, &nodes);
        if out.len() <= MAX_ALTERNATIVES {
            return Ok(out);
        }
        // the bound is at fault when the pattern fits with each variable length cut to one hop
        let short: Vec<(VarId, Step)> = steps
            .iter()
            .map(|&(left, s)| {
                let mut s = s.clone();
                if let Some(len) = &mut s.length
                    && !len.unbounded()
                {
                    len.max = len.max.min(1);
                    len.min = len.min.min(len.max);
                }
                (left, s)
            })
            .collect();
        let bounded = steps
            .iter()
            .any(|(_, s)| s.length.is_some_and(|l| l.max > 1 && !l.unbounded()));
        let short: Vec<(VarId, &Step)> = short.iter().map(|(left, s)| (*left, s)).collect();
        Err(
            if bounded && self.ways(&short, &nodes).len() <= MAX_ALTERNATIVES {
                self.refuse("read.var_length.too_many_branches", TOO_MANY_BRANCHES_FIX)
            } else {
                self.refuse(
                    "read.match.untyped_rel",
                    "name the relationship types, or the labels at both ends, so that fewer tables can match",
                )
            },
        )
    }

    /// The ways the steps can be matched, or the first ones past [`MAX_ALTERNATIVES`].
    fn ways(&self, steps: &[(VarId, &Step)], nodes: &[VarId]) -> Vec<Alt> {
        let mut out = Vec::new();
        let mut alt = Alt {
            labels: BTreeMap::new(),
            picks: Vec::new(),
        };
        // the variables that the steps from each one on use: all that decides what is left to do
        let mut later: Vec<BTreeSet<VarId>> = vec![BTreeSet::new(); steps.len() + 1];
        for (i, &(left, step)) in steps.iter().enumerate().rev() {
            later[i] = later[i + 1].clone();
            later[i].extend([left, step.node]);
        }
        let mut dead = Dead {
            later,
            states: BTreeSet::new(),
        };
        self.enumerate(steps, 0, nodes, &mut alt, &mut out, &mut dead);
        out
    }

    fn assign(&self, alt: &mut Alt, v: VarId, label: usize) -> bool {
        match alt.labels.get(&v) {
            Some(&x) => x == label,
            None if self.labels(v).contains(&label) => {
                alt.labels.insert(v, label);
                true
            }
            None => false,
        }
    }

    /// `dead` holds the states, a step and the labels of the variables that this step and the
    /// ones after it use, from which no way to match exists: what the later steps can do depends
    /// on nothing else, so such a state is walked once. Without it a chain of `n` untyped hops
    /// whose last hop cannot match visits all `2^n` prefixes before it gives up (#399), and a
    /// chain of anonymous nodes, each with its own labels, does the same (#402).
    fn enumerate(
        &self,
        steps: &[(VarId, &Step)],
        i: usize,
        nodes: &[VarId],
        alt: &mut Alt,
        out: &mut Vec<Alt>,
        dead: &mut Dead,
    ) {
        if out.len() > MAX_ALTERNATIVES {
            return;
        }
        let state: (usize, Vec<(VarId, usize)>) = (
            i,
            alt.labels
                .iter()
                .filter(|(v, _)| dead.later[i].contains(v))
                .map(|(&v, &l)| (v, l))
                .collect(),
        );
        if dead.states.contains(&state) {
            return;
        }
        let found = out.len();
        if i == steps.len() {
            if let Some(&v) = nodes.iter().find(|v| !alt.labels.contains_key(v)) {
                for &l in self.labels(v) {
                    alt.labels.insert(v, l);
                    self.enumerate(steps, i, nodes, alt, out, dead);
                    alt.labels.remove(&v);
                }
            } else {
                out.push(alt.clone());
            }
            return;
        }
        let (left, step) = steps[i];
        let combos: Vec<Vec<RelChoice>> = match step.length {
            None => step.choices.iter().map(|c| vec![*c]).collect(),
            // one recursive walk, whatever its length (see `walk`)
            Some(len) if len.unbounded() => vec![Vec::new()],
            Some(len) => {
                let mut all = Vec::new();
                let mut layer: Vec<Vec<RelChoice>> = vec![Vec::new()];
                for n in 0..=len.max {
                    if n >= len.min {
                        all.extend(layer.iter().cloned());
                    }
                    if all.len() > MAX_ALTERNATIVES || layer.is_empty() {
                        break;
                    }
                    // short of the lower bound, chains this many, or this long, are taken as past
                    // the limit: stop before they fill the memory
                    if n < len.min
                        && (layer.len() > MAX_ALTERNATIVES || n as usize > MAX_ALTERNATIVES)
                    {
                        all = vec![Vec::new(); MAX_ALTERNATIVES + 1];
                        break;
                    }
                    // a hop starts on the table where the one before it ended
                    layer = layer
                        .iter()
                        .flat_map(|seq| {
                            step.choices
                                .iter()
                                .filter(move |c| {
                                    seq.last().is_none_or(|p| {
                                        // an end that is no node table joins nothing
                                        let (end, start) =
                                            (self.end_labels(p).1, self.end_labels(c).0);
                                        end.is_some() && end == start
                                    })
                                })
                                .map(move |c| {
                                    let mut s = seq.clone();
                                    s.push(*c);
                                    s
                                })
                        })
                        .collect();
                }
                all
            }
        };
        for picks in combos {
            let ends: Vec<(usize, usize)> = match (step.length, picks.first(), picks.last()) {
                // an end that is no node table of the mapping has no label to assign: no pick
                (None, Some(c), _) => {
                    let (a, b) = self.end_labels(c);
                    a.zip(b).into_iter().collect()
                }
                (Some(len), _, _) if len.unbounded() => self.walk_ends(left, step, len.min),
                (Some(_), Some(f), Some(l)) => self
                    .end_labels(f)
                    .0
                    .zip(self.end_labels(l).1)
                    .into_iter()
                    .collect(),
                // zero hops: one node, on any table both ends may be on
                (Some(_), None, _) => self
                    .labels(left)
                    .iter()
                    .filter(|t| self.labels(step.node).contains(t))
                    .map(|&t| (t, t))
                    .collect(),
                _ => continue,
            };
            for ends in ends {
                let saved = alt.labels.clone();
                if self.assign(alt, left, ends.0) && self.assign(alt, step.node, ends.1) {
                    alt.picks.push(picks.clone());
                    self.enumerate(steps, i + 1, nodes, alt, out, dead);
                    alt.picks.pop();
                }
                alt.labels = saved;
            }
        }
        if out.len() == found {
            dead.states.insert(state);
        }
    }

    /// The pairs of node tables that a path without an upper bound can start and end on: the
    /// ones that one relationship or more lead between, and with a lower bound of 0 one table
    /// for both ends.
    fn walk_ends(&self, left: VarId, step: &Step, min: u32) -> Vec<(usize, usize)> {
        let pairs: Vec<(usize, usize)> = step
            .choices
            .iter()
            .filter_map(|c| {
                let (a, b) = self.end_labels(c);
                a.zip(b)
            })
            .collect();
        let right = self.labels(step.node);
        let mut out = Vec::new();
        for &from in self.labels(left) {
            let mut reached: BTreeSet<usize> = BTreeSet::new();
            let mut next = vec![from];
            while let Some(at) = next.pop() {
                for &(_, b) in pairs.iter().filter(|(a, _)| *a == at) {
                    if reached.insert(b) {
                        next.push(b);
                    }
                }
            }
            if min == 0 {
                reached.insert(from);
            }
            out.extend(
                reached
                    .into_iter()
                    .filter(|t| right.contains(t))
                    .map(|t| (from, t)),
            );
        }
        out
    }

    /// SQLite can materialize the entire seed before returning even one row. Require
    /// a lookup from the neighbour and at most one edge per pair of endpoints.
    fn indexed_hop(&self, source: usize, forward: bool) -> bool {
        let rel = &self.m.relationships[source];
        let RelationshipOrigin::Table { table, .. } = &rel.origin else {
            return false;
        };
        let ([src], [dst]) = (rel.from.columns.as_slice(), rel.to.columns.as_slice()) else {
            return false;
        };
        let Some(facts) = self.m.tables.get(table) else {
            return false;
        };
        if !facts.lookup.contains(if forward { dst } else { src })
            || !facts
                .unique
                .iter()
                .any(|key| !key.is_empty() && key.iter().all(|c| c == src || c == dst))
        {
            return false;
        }
        // An implicit conversion or a different collation can defeat the lookup or
        // make several distinct edge keys refer to the same node.
        [&rel.from, &rel.to].iter().all(|end| {
            let ([col], [key]) = (end.columns.as_slice(), end.referenced.as_slice()) else {
                return false;
            };
            let own = self.m.affinities.get(&(table.clone(), col.clone()));
            own.is_some()
                && own == self.m.affinities.get(&(end.table.clone(), key.clone()))
                && self.m.collation(table, col) == Collation::Binary
                && self.m.collation(&end.table, key) == Collation::Binary
        })
    }

    /// For each walk end, one fixed hop to a node looked up by a unique key (#1094).
    /// The original join remains responsible for multiplicity and relationship reuse.
    fn neighbours(&self, paths: &[Path], alt: &Alt) -> BTreeMap<VarId, Neighbour> {
        let mut out = BTreeMap::new();
        let Some(filter) = self.pushdown.as_ref() else {
            return out;
        };
        if self.strict {
            return out;
        }
        let mut ends = BTreeSet::new();
        let mut hops = Vec::new();
        let mut picks = alt.picks.iter();
        for path in paths {
            let mut left = path.start;
            for step in &path.steps {
                let choice = picks.next().unwrap();
                if step.length.is_some_and(syntax::ast::Length::unbounded) {
                    ends.extend([left, step.node]);
                } else if step.length.is_none()
                    && step.choices.iter().all(|c| c.forward == choice[0].forward)
                {
                    hops.push((left, step.node, choice[0]));
                }
                left = step.node;
            }
        }
        if ends.is_empty() {
            return out;
        }
        let mut tests = Vec::new();
        conjuncts(filter, &mut tests);
        let mut equalities: BTreeMap<VarId, (Vec<Expr>, BTreeSet<String>)> = BTreeMap::new();
        for test in tests {
            if let Expr::Binary(BinaryOp::Eq, a, b) = test {
                for (x, y) in [(a, b), (b, a)] {
                    if let Expr::Prop(v, name) = x.as_ref()
                        && matches!(y.as_ref(), Expr::Param(..) | Expr::Int(_) | Expr::Str(_))
                        && let Some(&label) = alt.labels.get(v)
                        && let Some(prop) = self.m.nodes[label]
                            .properties
                            .iter()
                            .find(|p| p.name == *name)
                    {
                        let (tests, columns) = equalities.entry(*v).or_default();
                        tests.push(test.clone());
                        columns.insert(prop.column.clone());
                    }
                }
            }
        }
        for (left, right, c) in hops {
            for (start, other) in [(left, right), (right, left)] {
                if !ends.contains(&start) || out.contains_key(&start) || start == other {
                    continue;
                }
                let Some((tests, columns)) = equalities.get(&other) else {
                    continue;
                };
                let label = alt.labels[&start];
                if self.m.nodes[label].key.len() != 1 || !crate::seed::seeds_by(self.m, label) {
                    continue;
                }
                let target = &self.m.nodes[alt.labels[&other]];
                if crate::seed::unique_key(self.m, &target.table, columns)
                    && self.indexed_hop(c.source, c.forward == (start == left))
                {
                    out.insert(
                        start,
                        Neighbour {
                            other,
                            label: alt.labels[&other],
                            choice: c,
                            from_left: start == left,
                            tests: tests.clone(),
                        },
                    );
                }
            }
        }
        out
    }

    /// Each walk gets fresh aliases so that join pruning sees every table just once.
    fn neighbour_lookup(&mut self, label: usize, neighbour: &Neighbour) -> Result<Plan, Error> {
        let n = &self.m.nodes[label];
        let target = (self.name("n"), neighbour.label);
        let table = self.m.nodes[target.1].table.clone();
        let tests: Vec<_> = neighbour.tests.iter().collect();
        let mut preds = self.node_tests(neighbour.other, &target.0, target.1, &tests)?;
        let source = (self.name("n"), label);
        let mut tables = vec![
            (n.table.clone(), source.0.clone()),
            (table, target.0.clone()),
        ];
        let (l, r) = if neighbour.from_left {
            (&source, &target)
        } else {
            (&target, &source)
        };
        self.hop(neighbour.choice, l, r, false, &mut tables, &mut preds);
        Ok(Plan::Project {
            input: Box::new(Plan::Filter {
                input: Box::new(scan_tables(tables)),
                predicate: and(preds),
            }),
            items: vec![(col(&source.0, &n.key[0]), "id".into())],
            distinct: false,
        })
    }

    /// The recursive walk of a step from the node `left` (on table `ls`) to the node
    /// of the step (on table `le`), and what joins it to the two node rows, `l` and `r`.
    ///
    /// The walk starts from the nodes of one end that pass the tests of the `WHERE` and the
    /// property maps that read that end alone: from the right end, following the relationships
    /// back, when its tests are narrower. An end that an earlier clause matched starts from the
    /// nodes those rows hold, where they are few ([`crate::seed`]), and then counts as narrower
    /// than an end with no `=` test. A fixed hop can narrow the chosen start without reversing the walk.
    /// The statement applies every test again, so this only leaves
    /// out paths that could not be returned.
    fn walk(
        &mut self,
        step: &Step,
        left: VarId,
        l: &(String, usize),
        r: &(String, usize),
        neighbours: &BTreeMap<VarId, Neighbour>,
        lo: u32,
    ) -> Result<(Plan, String, Vec<SExpr>), Error> {
        let pushed = self.pushdown.clone();
        let mut all = Vec::new();
        if let Some(f) = &pushed {
            conjuncts(f, &mut all);
        }
        let tests_of = |v: VarId| -> Vec<&Expr> {
            all.iter()
                .copied()
                .filter(|e| reads_only(e, v) && crate::resolve::mentions(e, v))
                .collect()
        };
        let (lt, rt) = (tests_of(left), tests_of(step.node));
        let rank = |v: VarId, label: usize, tests: &[&Expr]| {
            let own = 2 * self.narrowness(v, label, tests);
            // below any `=` test, which may name one node by a unique column
            let seeds =
                self.carried && self.cols.contains_key(&v) && crate::seed::seeds_by(self.m, label);
            if seeds { own.max(3) } else { own }
        };
        let (left_rank, right_rank) = (rank(left, l.1, &lt), rank(step.node, r.1, &rt));
        // A unique neighbour can still have many edges. Keep an existing selective start.
        let use_neighbour = left_rank == 0 && right_rank == 0;
        let back = right_rank > left_rank;
        let (from, to, tests) = if back {
            ((r, step.node), l, rt)
        } else {
            ((l, left), r, lt)
        };
        let ((from, from_var), to_label) = (from, to.1);
        let edges: Vec<(RelChoice, usize, usize)> = step
            .choices
            .iter()
            .filter_map(|c| {
                let (a, b) = self.end_labels(c);
                a.zip(b).map(|(a, b)| (*c, a, b))
            })
            .collect();
        let width = edges
            .iter()
            .flat_map(|&(_, a, b)| [a, b])
            .chain([l.1, r.1])
            .map(|t| self.m.nodes[t].key.len())
            .max()
            .unwrap_or(1);
        let numbered =
            |prefix: &str| -> Vec<String> { (1..=width).map(|j| format!("{prefix}{j}")).collect() };
        let (starts, keys) = (numbered("s"), numbered("k"));
        self.walked = true;
        let cte = self.name("humemdb_walk");
        let undirected = step.choices.iter().any(|c| {
            step.choices.contains(&RelChoice {
                forward: !c.forward,
                ..*c
            })
        });

        let sources: Vec<usize> = edges.iter().map(|(c, ..)| c.source).collect();
        let one_way = !undirected && crate::walk_ends::one_way(&sources, self.m);

        let sa = self.name("n");
        let n = &self.m.nodes[from.1];
        let (table, key) = (n.table.clone(), n.key.clone());
        let mut seed_where = self.node_tests(from_var, &sa, from.1, &tests)?;
        if use_neighbour && let Some(neighbour) = neighbours.get(&from_var) {
            seed_where.push(SExpr::InRows(
                Box::new(col(&sa, &key[0])),
                Box::new(self.neighbour_lookup(from.1, neighbour)?),
            ));
        }
        let padded = |j: usize| key.get(j).map_or(SExpr::Null, |k| col(&sa, k));
        let mut items: Vec<(SExpr, String)> = Vec::new();
        items.extend(
            starts
                .iter()
                .enumerate()
                .map(|(j, s)| (padded(j), s.clone())),
        );
        items.push((SExpr::Int(from.1 as i64), "t".to_string()));
        items.extend(keys.iter().enumerate().map(|(j, k)| (padded(j), k.clone())));
        items.push((SExpr::Int(0), "d".to_string()));
        items.push((SExpr::Str(",".to_string()), "u".to_string()));
        let mut seed = Plan::Scan { table, alias: sa };
        if !seed_where.is_empty() {
            seed = Plan::Filter {
                input: Box::new(seed),
                predicate: and(seed_where),
            };
        }
        let seed = Plan::Project {
            input: Box::new(seed),
            items,
            distinct: false,
        };

        // The walk carries a key copied from a specific row. Look that row up
        // exactly, even when the edge itself matches several spellings (#1211).
        let m = self.m;
        let lookup = |label: usize, alias: &str, k: &str, value: SExpr| {
            key_eq(
                col(alias, k),
                m.collation(&m.nodes[label].table, k),
                bare(value),
                Collation::Binary,
            )
        };
        let mut steps = Vec::new();
        for (c, a, b) in edges {
            let w = self.name("w");
            // the node table the step leaves, and the one it arrives on
            let (leave, arrive) = if back { (b, a) } else { (a, b) };
            let (at, next) = (self.name("n"), self.name("n"));
            let mut tables = vec![(self.m.nodes[leave].table.clone(), at.clone())];
            let mut preds = vec![eq(col(&w, "t"), SExpr::Int(leave as i64))];
            if let Some(len) = step.length.filter(|len| !len.unbounded()) {
                preds.push(SExpr::Binary(
                    SqlOp::Lt,
                    Box::new(col(&w, "d")),
                    Box::new(SExpr::Int(i64::from(len.max))),
                ));
            }
            preds.extend(
                self.m.nodes[leave]
                    .key
                    .iter()
                    .zip(&keys)
                    .map(|(k, c)| lookup(leave, &at, k, col(&w, c))),
            );
            let at = (at, leave);
            let next = (next, arrive);
            let (hl, hr) = if back { (&next, &at) } else { (&at, &next) };
            let (holder, rel) = self.hop(c, hl, hr, undirected, &mut tables, &mut preds);
            preds.extend(self.hop_test(step, c.source, &holder, &rel)?);
            let rel = walk_name(0, &holder, &rel).1;
            tables.push((self.m.nodes[arrive].table.clone(), next.0.clone()));
            let token = SExpr::Call(SqlFn::WalkToken(c.source), rel);
            preds.push(SExpr::Call(
                SqlFn::WalkUnused,
                vec![col(&w, "u"), token.clone()],
            ));
            let mut items: Vec<(SExpr, String)> =
                starts.iter().map(|s| (col(&w, s), s.clone())).collect();
            items.push((SExpr::Int(arrive as i64), "t".to_string()));
            let arrived = &self.m.nodes[arrive].key;
            items.extend(keys.iter().enumerate().map(|(j, name)| {
                let e = arrived.get(j).map_or(SExpr::Null, |k| col(&next.0, k));
                (e, name.clone())
            }));
            items.push((
                SExpr::Binary(SqlOp::Add, Box::new(col(&w, "d")), Box::new(SExpr::Int(1))),
                "d".to_string(),
            ));
            items.push((
                SExpr::Call(SqlFn::WalkAppend, vec![col(&w, "u"), token]),
                "u".to_string(),
            ));
            let mut input = Plan::Scan {
                table: cte.clone(),
                alias: w,
            };
            for (table, alias) in tables {
                input = Plan::Expand {
                    input: Box::new(input),
                    table,
                    alias,
                    on: SExpr::Bool(true),
                };
            }
            steps.push(Plan::Project {
                input: Box::new(Plan::Filter {
                    input: Box::new(input),
                    predicate: and(preds),
                }),
                items,
                distinct: false,
            });
        }

        let alias = self.name("q");
        let mut on = Vec::new();
        for (node, names) in [(from, &starts), (to, &keys)] {
            on.extend(
                self.m.nodes[node.1]
                    .key
                    .iter()
                    .zip(names)
                    .map(|(k, c)| lookup(node.1, &node.0, k, col(&alias, c))),
            );
        }
        let walk = Plan::Walk {
            walk: Box::new(WalkPlan {
                width,
                cte,
                seed,
                steps,
                lo,
                end: to_label,
                used: false,
                one_way,
                by_ends: false,
            }),
            alias: alias.clone(),
        };
        Ok((walk, alias, on))
    }

    /// Whether an expression is a property that is a vector column.
    fn is_vector_prop(&self, e: &Expr) -> bool {
        self.b.vector_of(self.m, e).is_some()
    }

    /// The value of a table's column: as it is, or compared exactly when the column is
    /// declared with another collation (#235).
    fn read(&self, table: &str, alias: &str, column: &str) -> SExpr {
        if self.m.is_vector(table, column) {
            return SExpr::Call(SqlFn::VectorText, vec![col(alias, column)]);
        }
        match self.m.collation(table, column) {
            Collation::Binary => col(alias, column),
            own => SExpr::Exact(Box::new(col(alias, column)), own),
        }
    }

    /// The properties of `v` that carry the JSON type of each row, as a key of a JSON column
    /// does ([`Bound::is_open_key`]).
    fn mixed_properties(&self, v: VarId) -> impl Iterator<Item = String> + '_ {
        self.b
            .properties(self.m, v)
            .into_iter()
            .filter_map(move |(name, _)| {
                let prop = Expr::Prop(v, name.clone());
                self.b.is_open_key(self.m, &prop).then_some(name)
            })
    }

    /// Whether a table of `v` holds the property `name` in a column of text, JSON, or a list.
    fn holds_text(&self, v: VarId, name: &str) -> bool {
        self.source_properties(v)
            .iter()
            .any(|p| p.name == name && matches!(Type::of(p.value_type), Type::Json | Type::String))
    }

    /// In the branch of one table, makes each property of mixed kinds the value that SQL compares
    /// and adds its JSON type beside it: a boolean column holds `true`, not `1`, and a column of
    /// JSON is read as the value it holds.
    fn stored_kinds(
        &self,
        v: VarId,
        properties: &[crate::mapping::Property],
        props: &mut Vec<(String, SExpr)>,
    ) {
        // in the order of the columns of [`Planner::match_relation`]: every kind, then every
        // column as it is stored
        let mut as_stored = Vec::new();
        for name in self.mixed_properties(v) {
            let t = properties
                .iter()
                .find(|p| p.name == name)
                .map_or(Type::Null, |p| Type::of(p.value_type));
            let Some((_, value)) = props.iter_mut().find(|(n, _)| *n == name) else {
                continue;
            };
            let call = |f: SqlFn, x: &SExpr| SExpr::Call(f, vec![x.clone()]);
            let word = |w: &str| SExpr::Str(w.into());
            let stored = value.clone();
            if t == Type::Boolean {
                // any other number that SQL wrote is true, as it is where the type is one
                let truth =
                    SExpr::Binary(SqlOp::Ne, Box::new(stored.clone()), Box::new(SExpr::Int(0)));
                *value = SExpr::Case {
                    subject: None,
                    branches: vec![(is_number(stored.clone()), truth)],
                    otherwise: Some(Box::new(stored.clone())),
                };
            }
            let kind = match t {
                Type::Boolean => SExpr::Case {
                    subject: None,
                    branches: vec![
                        (SExpr::IsNull(false, Box::new(stored.clone())), word("null")),
                        (
                            SExpr::Not(Box::new(is_number(stored.clone()))),
                            call(SqlFn::TypeOf, &stored),
                        ),
                        (stored.clone(), word("true")),
                    ],
                    otherwise: Some(Box::new(word("false"))),
                },
                Type::Json => {
                    // JSON5 text and JSONB too, as `json_each` takes them
                    let valid = SExpr::Call(SqlFn::JsonValid, vec![stored.clone(), SExpr::Int(10)]);
                    let read = SExpr::Call(SqlFn::JsonGet, vec![stored.clone(), word("$")]);
                    *value = SExpr::Case {
                        subject: None,
                        branches: vec![(valid.clone(), read)],
                        otherwise: Some(Box::new(stored.clone())),
                    };
                    SExpr::Case {
                        subject: None,
                        branches: vec![(valid, call(SqlFn::JsonType, &stored))],
                        otherwise: Some(Box::new(call(SqlFn::TypeOf, &stored))),
                    }
                }
                _ => call(SqlFn::TypeOf, &stored),
            };
            // an untyped column may hold bytes, which the JSON of a result cannot
            if t == Type::Any {
                let blob = eq(call(SqlFn::TypeOf, &stored), word("blob"));
                let fail = word(
                    "a column with no declared type holds bytes where another table gives the property another type: match one label at a time",
                );
                *value = SExpr::Case {
                    subject: None,
                    branches: vec![(blob, SExpr::Call(SqlFn::TypeFail, vec![fail]))],
                    otherwise: Some(Box::new(stored.clone())),
                };
            }
            props.push((format!("{OPEN_JSON_TYPE}{name}"), kind));
            if self.holds_text(v, &name) {
                as_stored.push((format!("{STORED_TEXT}{name}"), stored));
            }
        }
        props.extend(as_stored);
    }

    /// Only a property with both precisions needs a hidden column in each MATCH branch.
    fn mixed_vectors(&self, v: VarId) -> impl Iterator<Item = String> + '_ {
        let multiple = match &self.b.vars[v].kind {
            VarKind::Node { labels } => labels.len() > 1,
            VarKind::Relationship { sources, .. } => sources.len() > 1,
            VarKind::Value(_) => false,
        };
        multiple
            .then(|| self.b.properties(self.m, v))
            .into_iter()
            .flatten()
            .filter_map(move |(name, _)| {
                // A foreign-key edge can expose an indexed node column under its declared type.
                let prop = Expr::Prop(v, name.clone());
                (self.b.vector_read(self.m, &prop) == Some(VectorRead::Mixed)).then_some(name)
            })
    }

    fn vector_flags(
        &self,
        v: VarId,
        table: &str,
        properties: &[crate::mapping::Property],
    ) -> Vec<(String, SExpr)> {
        self.mixed_vectors(v)
            .map(|name| {
                let t = properties
                    .iter()
                    .find(|p| p.name == name)
                    .and_then(|p| self.m.packed(table, &p.column))
                    .map_or(VectorType::Float32, |p| rounding(p.vector_type));
                let number = ROUNDINGS.iter().position(|r| *r == t).unwrap_or_default();
                (
                    format!("{VECTOR_ROUNDING}{name}"),
                    SExpr::Int(number as i64),
                )
            })
            .collect()
    }

    fn node_layout(&self, v: VarId, alias: &str, label: usize) -> Layout {
        let n = &self.m.nodes[label];
        let multi = self.labels(v).len() > 1;
        let mut key: Vec<SExpr> = n
            .key
            .iter()
            .map(|k| self.read(&n.table, alias, k))
            .collect();
        let id = if !multi && key.len() == 1 {
            key.remove(0)
        } else {
            // the table tells the rows of several node tables apart, since keys may repeat
            let mut a = Vec::new();
            if multi {
                a.push(SExpr::Str(n.table.clone()));
            }
            a.extend(key);
            SExpr::Call(SqlFn::KeyArray, a)
        };
        let mut props: Vec<(String, SExpr)> = self
            .b
            .properties(self.m, v)
            .into_iter()
            .map(|(name, _)| {
                let e = n
                    .properties
                    .iter()
                    .find(|p| p.name == name)
                    .map_or(SExpr::Null, |p| self.read(&n.table, alias, &p.column));
                (name, e)
            })
            .collect();
        props.extend(self.vector_flags(v, &n.table, &n.properties));
        self.stored_kinds(v, &n.properties, &mut props);
        // the labels as JSON text, which `json()` turns back into a list
        let label = SExpr::Str(json_strings(&sorted(&n.labels)));
        Layout { id, label, props }
    }

    fn path_node(&self, v: VarId, (alias, label): &(String, usize)) -> Result<PathItem, Error> {
        self.path_item(v, self.node_layout(v, alias, *label), false)
    }

    fn path_rel(
        &self,
        v: VarId,
        source: usize,
        holder: &str,
        key: &[SExpr],
    ) -> Result<PathItem, Error> {
        self.path_item(v, self.rel_layout(v, source, holder, key), true)
    }

    fn path_item(&self, v: VarId, lay: Layout, rel: bool) -> Result<PathItem, Error> {
        self.no_point(v, None)?;
        let mut guards = Vec::new();
        let json_or_null = |prop: &SExpr| {
            SExpr::Binary(
                SqlOp::Or,
                Box::new(SExpr::IsNull(false, Box::new(prop.clone()))),
                Box::new(SExpr::Call(
                    SqlFn::JsonValid,
                    vec![prop.clone(), SExpr::Int(10)],
                )),
            )
        };
        let non_blob = |prop: &SExpr| {
            SExpr::Not(Box::new(eq(
                SExpr::Call(SqlFn::TypeOf, vec![prop.clone()]),
                SExpr::Str("blob".into()),
            )))
        };
        for (name, ty) in self.b.properties(self.m, v) {
            let Some((_, prop)) = lay.props.iter().find(|(n, _)| *n == name) else {
                continue;
            };
            // SQLite does not enforce column types. A blob can be stored in a
            // text column, and json() can fail on malformed text.
            guards.push(if let SExpr::Call(SqlFn::VectorText, args) = prop {
                SExpr::Call(SqlFn::VectorReadable, args.clone())
            } else if ty == Type::Json {
                json_or_null(prop)
            } else {
                non_blob(prop)
            });
        }
        let value = as_json(self.entity(v, &lay, rel), &Type::Map);
        Ok(PathItem { value, guards })
    }

    fn rel_layout(&self, v: VarId, source: usize, holder: &str, key: &[SExpr]) -> Layout {
        let s = &self.m.relationships[source];
        let (table, fk) = match &s.origin {
            RelationshipOrigin::Table { table, .. } => (table, false),
            RelationshipOrigin::ForeignKey { table } => (table, true),
        };
        let type_of_row = || SExpr::Str(s.rel_type.clone());
        let single = matches!(&self.b.vars[v].kind, VarKind::Relationship { sources, .. } if sources.len() == 1);
        let id = if single && !fk && key.len() == 1 {
            key[0].clone()
        } else {
            let mut a = vec![type_of_row(), SExpr::Str(table.clone())];
            a.extend(key.iter().cloned());
            let after = self.m.shared_type_columns(source).iter();
            a.extend(after.map(|c| SExpr::Str(c.clone())));
            SExpr::Call(SqlFn::KeyArray, a)
        };
        let mut props: Vec<(String, SExpr)> = self
            .b
            .properties(self.m, v)
            .into_iter()
            .map(|(name, _)| {
                let e = s
                    .properties
                    .iter()
                    .find(|p| p.name == name)
                    .map_or(SExpr::Null, |p| self.read(table, holder, &p.column));
                (name, e)
            })
            .collect();
        props.extend(self.vector_flags(v, table, &s.properties));
        self.stored_kinds(v, &s.properties, &mut props);
        Layout {
            id,
            label: type_of_row(),
            props,
        }
    }

    /// Join one relationship between two node rows: the table that holds it (a new alias for a
    /// relationship table, the `from` row for a foreign key) and the predicates on its ends.
    /// Returns the holder and the key of the relationship row.
    fn hop(
        &mut self,
        c: RelChoice,
        left: &(String, usize),
        right: &(String, usize),
        undirected: bool,
        tables: &mut Vec<(String, String)>,
        preds: &mut Vec<SExpr>,
    ) -> (String, Vec<SExpr>) {
        let m = self.m;
        let s = &m.relationships[c.source];
        let (fa, ta) = if c.forward {
            (&left.0, &right.0)
        } else {
            (&right.0, &left.0)
        };
        let ends = if c.forward {
            [(&s.from, left), (&s.to, right)]
        } else {
            [(&s.from, right), (&s.to, left)]
        };
        let (holder, holder_table) = match &s.origin {
            RelationshipOrigin::Table { table, .. } => {
                let a = self.name("r");
                tables.push((table.clone(), a.clone()));
                (a, table)
            }
            RelationshipOrigin::ForeignKey { table } => (fa.clone(), table),
        };
        if s.enforced {
            // the reference holds the whole key of the node table, so its columns can stand in
            // for the node's key and the join to the node may be dropped (`prune::joins`)
            for (end, (alias, label)) in ends {
                let key = &m.nodes[*label].key;
                // a reference joins by the collation of the key, under which the row may
                // spell it otherwise: only exact columns stand in
                let exact = |table: &str, columns: &[String]| {
                    columns
                        .iter()
                        .all(|c| m.collation(table, c) == Collation::Binary)
                };
                let whole = end.referenced.len() == key.len()
                    && key.iter().all(|k| end.referenced.contains(k))
                    && exact(holder_table, &end.columns)
                    && exact(&end.table, &end.referenced)
                    // a column of another type than its key is not the key: the value is
                    // read from the node, where it has the key's type and compares as it does
                    && !end.columns.iter().zip(&end.referenced).any(|(c, r)| {
                        m.affinity_differs((holder_table, c), (&end.table, r))
                    });
                if whole && holder != *alias {
                    let at = self.stand_ins.entry(alias.clone()).or_default();
                    for (c, r) in end.columns.iter().zip(&end.referenced) {
                        at.push((r.clone(), col(&holder, c)));
                    }
                }
            }
        }
        // each reference holds as the database's foreign key does: by the referenced column
        let join = |end: &End, c: &str, r: &str, node: &str| {
            reference_eq(m, (holder_table, &holder), (&end.table, node), c, r)
        };
        for (c, r) in s.from.columns.iter().zip(&s.from.referenced) {
            if !(holder == *fa && c == r) {
                preds.push(join(&s.from, c, r, fa));
            }
        }
        for (c, r) in s.to.columns.iter().zip(&s.to.referenced) {
            preds.push(join(&s.to, c, r, ta));
        }
        if undirected && !c.forward && s.from.table == s.to.table {
            // Compare the actual nodes. Either reference alone can be non-unique,
            // and the mapped key may be NULL when the edge names an alternate key.
            let table = &s.from.table;
            let mut keys = Vec::new();
            let facts = m.tables.get(table);
            // Both joins prove the shared columns non-null. Prefer a unique
            // key they already supply, so pruning can still drop both joins.
            if let Some(key) = facts.and_then(|t| {
                t.unique.iter().find(|key| {
                    !key.is_empty()
                        && key
                            .iter()
                            .all(|k| s.from.referenced.contains(k) && s.to.referenced.contains(k))
                })
            }) {
                keys.extend(key);
            } else if let Some(id) = facts.and_then(|t| t.rowid.as_ref()) {
                keys.push(id);
            } else {
                for k in m.nodes[left.1]
                    .key
                    .iter()
                    .chain(&s.from.referenced)
                    .chain(&s.to.referenced)
                {
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
            }
            let same = keys
                .into_iter()
                .map(|k| {
                    let equal = key_eq(
                        col(fa, k),
                        m.collation(table, k),
                        col(ta, k),
                        Collation::Binary,
                    );
                    if s.from.referenced.contains(k) && s.to.referenced.contains(k) {
                        equal
                    } else {
                        SExpr::Call(
                            SqlFn::Coalesce,
                            vec![
                                equal,
                                and(vec![
                                    SExpr::IsNull(false, Box::new(col(fa, k))),
                                    SExpr::IsNull(false, Box::new(col(ta, k))),
                                ]),
                            ],
                        )
                    }
                })
                .collect();
            preds.push(SExpr::Not(Box::new(and(same))));
        }
        let key = self.rel_key(c.source, &holder);
        (holder, key)
    }

    /// The key of the row of a relationship of `source`, in the table that holds it as `holder`.
    fn rel_key(&self, source: usize, holder: &str) -> Vec<SExpr> {
        let s = &self.m.relationships[source];
        let (table, columns) = match &s.origin {
            RelationshipOrigin::Table { table, key, .. } => (table, key),
            RelationshipOrigin::ForeignKey { table } => (table, &s.from.columns),
        };
        columns
            .iter()
            .map(|k| self.read(table, holder, k))
            .collect()
    }

    /// The test of `step` over the relationship of `source` in the row `holder`.
    fn hop_test(
        &mut self,
        step: &Step,
        source: usize,
        holder: &str,
        key: &[SExpr],
    ) -> Result<Option<SExpr>, Error> {
        let Some(test) = &step.test else {
            return Ok(None);
        };
        let layout = self.rel_layout(step.rel, source, holder, key);
        Ok(self.tests_over(step.rel, layout, &[test])?.pop())
    }

    /// `tests` that read the variable `v` and no other, over its columns in `layout`.
    fn tests_over(
        &mut self,
        v: VarId,
        layout: Layout,
        tests: &[&Expr],
    ) -> Result<Vec<SExpr>, Error> {
        let saved = self.cols.insert(v, layout);
        let out: Result<Vec<SExpr>, Error> = tests.iter().map(|t| self.value(t)).collect();
        match saved {
            Some(s) => {
                self.cols.insert(v, s);
            }
            None => {
                self.cols.remove(&v);
            }
        }
        out
    }

    fn alt_select(
        &mut self,
        paths: &[Path],
        alt: &Alt,
        shapes: &[Shape],
        tests: &BTreeSet<VarId>,
        bounded_walk: bool,
    ) -> Result<Plan, Error> {
        SELECTS_BUILT.with(|n| n.set(n.get() + 1));
        let mut tables: Vec<(String, String)> = Vec::new();
        let mut preds: Vec<SExpr> = Vec::new();
        let mut node_at: BTreeMap<VarId, (String, usize)> = BTreeMap::new();
        let mut tested: BTreeSet<String> = BTreeSet::new();
        for (&v, &label) in &alt.labels {
            let a = self.name("n");
            if tests.contains(&v) {
                // the pattern only needs a row to exist, and one test of a table serves them all
                let table = self.m.nodes[label].table.clone();
                if tested.insert(table.clone()) {
                    preds.push(SExpr::Exists(Box::new(Plan::Scan { table, alias: a })));
                }
                continue;
            }
            tables.push((self.m.nodes[label].table.clone(), a.clone()));
            node_at.insert(v, (a, label));
        }
        let mut rows: Vec<(usize, Vec<SExpr>)> = Vec::new();
        // the same hops as a walk names them: by the rowid where an edge table has no key
        let mut held: Vec<(usize, Vec<SExpr>)> = Vec::new();
        let mut rel_at: BTreeMap<VarId, RelAt> = BTreeMap::new();
        // the hops of each path that are known here, and the lengths of its walks
        let mut path_len: BTreeMap<VarId, (i64, Vec<SExpr>)> = BTreeMap::new();
        let mut path_values = BTreeMap::new();
        // each walk, its alias, and the relationship sources it follows
        let mut walks: Vec<(Plan, String, BTreeSet<usize>)> = Vec::new();
        let neighbours = if paths
            .iter()
            .flat_map(|p| &p.steps)
            .any(|s| s.length.is_some_and(syntax::ast::Length::unbounded))
        {
            self.neighbours(paths, alt)
        } else {
            BTreeMap::new()
        };
        let mut k = 0;
        for p in paths {
            // The joins already have each hop in pattern order. Build only requested lists.
            let lists = p.var.and_then(|v| self.b.path_lists.get(&v));
            let mut nodes = Vec::new();
            let mut rels = Vec::new();
            if let Some(lists) = lists
                && lists.nodes.is_some()
            {
                let start = &node_at[&p.start];
                nodes.push(self.path_node(lists.by_label[&start.1], start)?);
            }
            let mut left = p.start;
            for s in &p.steps {
                let picks = &alt.picks[k];
                k += 1;
                if let Some(v) = p.var {
                    // a fixed step is one relationship, a variable one as many as it took hops
                    let hops = if s.length.is_none() { 1 } else { picks.len() };
                    path_len.entry(v).or_default().0 += hops as i64;
                }
                let (l, r) = (node_at[&left].clone(), node_at[&s.node].clone());
                let undirected = s.choices.iter().any(|c| {
                    s.choices.contains(&RelChoice {
                        forward: !c.forward,
                        ..*c
                    })
                });
                if s.length.is_none() {
                    let c = picks[0];
                    let (holder, key) = self.hop(c, &l, &r, undirected, &mut tables, &mut preds);
                    rows.push((c.source, key.clone()));
                    held.push(walk_name(c.source, &holder, &key));
                    let (fv, tv) = if c.forward {
                        (left, s.node)
                    } else {
                        (s.node, left)
                    };
                    if let Some(lists) = lists {
                        if lists.nodes.is_some() {
                            nodes.push(self.path_node(lists.by_label[&r.1], &r)?);
                        }
                        if lists.relationships.is_some() {
                            rels.push(self.path_rel(
                                lists.by_source[&c.source],
                                c.source,
                                &holder,
                                &key,
                            )?);
                        }
                    }
                    rel_at.insert(s.rel, (c.source, holder, key, fv, tv));
                } else if let Some(len) = s.length.filter(|len| bounded_walk || len.unbounded()) {
                    let (walk, alias, on) = self.walk(s, left, &l, &r, &neighbours, len.min)?;
                    preds.extend(on);
                    if let Some(v) = p.var {
                        path_len.entry(v).or_default().1.push(col(&alias, "d"));
                    }
                    let sources = s.choices.iter().map(|c| c.source).collect();
                    walks.push((walk, alias, sources));
                } else if picks.is_empty() {
                    // zero hops: the same row of the same table, compared by key, since the two
                    // variables may carry their ids in different forms
                    let n = &self.m.nodes[l.1];
                    let same = n
                        .key
                        .iter()
                        .map(|k| {
                            let own = self.m.collation(&n.table, k);
                            key_eq(col(&l.0, k), own, col(&r.0, k), Collation::Binary)
                        })
                        .collect();
                    preds.push(and(same));
                } else {
                    let mut prev = l.clone();
                    for (h, c) in picks.iter().enumerate() {
                        let next = if h + 1 == picks.len() {
                            r.clone()
                        } else {
                            // the node between two hops, on the table the hop ends on
                            // enumeration only joins hops through an end that is a node table
                            let Some(t) = self.end_labels(c).1 else {
                                preds.push(SExpr::Bool(false));
                                break;
                            };
                            let a = self.name("n");
                            tables.push((self.m.nodes[t].table.clone(), a.clone()));
                            (a, t)
                        };
                        let (holder, key) =
                            self.hop(*c, &prev, &next, undirected, &mut tables, &mut preds);
                        preds.extend(self.hop_test(s, c.source, &holder, &key)?);
                        held.push(walk_name(c.source, &holder, &key));
                        if let Some(lists) = lists {
                            if lists.nodes.is_some() {
                                nodes.push(self.path_node(lists.by_label[&next.1], &next)?);
                            }
                            if lists.relationships.is_some() {
                                rels.push(self.path_rel(
                                    lists.by_source[&c.source],
                                    c.source,
                                    &holder,
                                    &key,
                                )?);
                            }
                        }
                        rows.push((c.source, key));
                        prev = next;
                    }
                }
                left = s.node;
            }
            if let Some(lists) = lists {
                for (column, values) in [(lists.nodes, nodes), (lists.relationships, rels)] {
                    if let Some(v) = column {
                        path_values.insert(v, path_array(values));
                    }
                }
            }
        }
        for (i, a) in rows.iter().enumerate() {
            for b in &rows[i + 1..] {
                if a.0 == b.0 {
                    let same =
                        a.1.iter()
                            .zip(&b.1)
                            .map(|(x, y)| eq(x.clone(), y.clone()))
                            .collect();
                    preds.push(SExpr::Not(Box::new(and(same))));
                }
            }
        }
        // nor does a walk take a relationship that a hop or another walk of the MATCH holds
        let mut compared: BTreeSet<String> = BTreeSet::new();
        for (i, (_, alias, sources)) in walks.iter().enumerate() {
            for (source, key) in held.iter().filter(|(source, _)| sources.contains(source)) {
                let token = SExpr::Call(SqlFn::WalkToken(*source), key.clone());
                preds.push(SExpr::Call(SqlFn::WalkUnused, vec![col(alias, "u"), token]));
                compared.insert(alias.clone());
            }
            for (_, other, theirs) in &walks[i + 1..] {
                if !sources.is_disjoint(theirs) {
                    compared.extend([alias.clone(), other.clone()]);
                    preds.push(SExpr::Call(
                        SqlFn::WalkDisjoint,
                        vec![col(alias, "u"), col(other, "u")],
                    ));
                }
            }
        }
        let mut ends: BTreeMap<VarId, (String, usize)> = BTreeMap::new();
        for (&r, at) in &rel_at {
            if let VarKind::Relationship {
                start: Some(s),
                end: Some(e),
                ..
            } = &self.b.vars[r].kind
            {
                ends.insert(*s, node_at[&at.3].clone());
                ends.insert(*e, node_at[&at.4].clone());
            }
        }
        let mut items = Vec::new();
        for s in shapes {
            let lay = match &self.b.vars[s.var].kind {
                VarKind::Value(_) if path_values.contains_key(&s.var) => {
                    Layout::value(path_values.remove(&s.var).unwrap())
                }
                VarKind::Value(_) => {
                    let (hops, walked) = path_len.get(&s.var).cloned().unwrap_or_default();
                    let length = walked.into_iter().fold(SExpr::Int(hops), |sum, d| {
                        SExpr::Binary(SqlOp::Add, Box::new(sum), Box::new(d))
                    });
                    // SQLite may evaluate a pushed-down nodes(p) predicate
                    // after finding both endpoint rows but before looking up
                    // the edge. A path is present only if its hops match.
                    Layout::value(
                        if self.b.path_lists.contains_key(&s.var) && !preds.is_empty() {
                            SExpr::Case {
                                subject: None,
                                branches: vec![(and(preds.clone()), length)],
                                otherwise: None,
                            }
                        } else {
                            length
                        },
                    )
                }
                VarKind::Relationship { .. } => {
                    let (source, holder, key, _, _) = &rel_at[&s.var];
                    self.rel_layout(s.var, *source, holder, key)
                }
                _ => {
                    let (a, l) = node_at
                        .get(&s.var)
                        .or_else(|| ends.get(&s.var))
                        .cloned()
                        .unwrap_or_default();
                    self.node_layout(s.var, &a, l)
                }
            };
            items.push((lay.id, s.id.clone()));
            items.push((lay.label, s.label.clone()));
            for ((_, e), (_, c)) in lay.props.into_iter().zip(&s.props) {
                items.push((e, c.clone()));
            }
        }
        let mut input = scan_tables(tables);
        for (mut walk, _, _) in walks {
            if let Plan::Walk { walk, alias } = &mut walk {
                walk.used = compared.contains(alias);
            }
            input = Plan::Join {
                left: Box::new(input),
                right: Box::new(walk),
                outer: false,
                on: SExpr::Bool(true),
                in_order: false,
            };
        }
        if !preds.is_empty() {
            input = Plan::Filter {
                input: Box::new(input),
                predicate: and(preds),
            };
        }
        Ok(Plan::Project {
            input: Box::new(input),
            items,
            distinct: false,
        })
    }

    fn emit(&mut self, lay: &Layout, items: &mut Vec<(SExpr, String)>) -> Layout {
        let out = |e: &SExpr, items: &mut Vec<(SExpr, String)>, this: &mut Self| {
            let n = this.name("c");
            items.push((e.clone(), n.clone()));
            SExpr::Out(n)
        };
        let id = out(&lay.id, items, self);
        let label = out(&lay.label, items, self);
        let props = lay
            .props
            .iter()
            .map(|(n, e)| (n.clone(), out(e, items, self)))
            .collect();
        Layout { id, label, props }
    }

    /// A nested CASE with unlike vector comparisons needs a scalar SELECT. An aggregate in
    /// such a SELECT would count its one row instead of the rows of the surrounding group.
    fn nested_vector_case(&self, e: &Expr) -> bool {
        let mut left = vec![e];
        while let Some(e) = left.pop() {
            if let Expr::Case(Some(s), branches, _) = e
                && (self.uses_case_keys(s, branches)
                    || (branches.iter().any(|(w, _)| self.is_vector_prop(w)) && contains_case(s)))
            {
                return true;
            }
            left.extend(crate::resolve::children(e));
        }
        false
    }

    fn group_value(&mut self, mut value: SExpr) -> SExpr {
        let Some(group) = &mut self.group_bindings else {
            return value;
        };
        // Only the aggregate reads the group. Leave scalar checks on its
        // result (such as a non-finite average) in the selected CASE arm.
        let mut pending = vec![&mut value];
        while let Some(expr) = pending.pop() {
            if matches!(expr, SExpr::Agg { .. }) {
                let name = format!("a{}", group.items.len());
                let agg = std::mem::replace(expr, col(&group.alias, &name));
                group.items.push((agg, name));
            } else {
                pending.extend(crate::prune::subexprs(expr));
            }
        }
        value
    }

    fn projection(&mut self, rel: Plan, p: &Projection) -> Result<Plan, Error> {
        // DISTINCT groups by the visible values. A precision flag must not split a group.
        let mut flags = Vec::new();
        if p.aggregating || p.distinct && p.unwound_entity.is_none() {
            for it in &p.items {
                if let Some(Precision::PerRow(number)) = self.row_precision(&it.expr)?
                    && !flags.contains(&number)
                {
                    flags.push(number);
                }
            }
        }
        let grouping = p.aggregating || !flags.is_empty();
        let ungrouped = p.aggregating && p.items.iter().all(|i| i.aggregate);
        let nested_case = p.aggregating
            && (p
                .items
                .iter()
                .any(|it| it.aggregate && self.nested_vector_case(&it.expr))
                || p.order_by.iter().any(|(e, _)| self.nested_vector_case(e)));
        if nested_case || !flags.is_empty() {
            if self.per_row.is_some() {
                return Err(self.refuse(
                    "ext.call_subquery",
                    "aggregate the vector comparisons after the CALL: return the rows from it",
                ));
            }
            let alias = self.name("g");
            let mut group = GroupBindings {
                alias,
                items: Vec::new(),
                flags: Vec::new(),
            };
            for number in flags {
                let name = self.name("h");
                group
                    .items
                    .push((first_precision(number.clone()), name.clone()));
                group.flags.push((number, col(&group.alias, &name)));
            }
            self.group_bindings = Some(group);
        }
        let mut items = Vec::new();
        let mut group_by = Vec::new();
        let mut partition_flags = Vec::new();
        let mut outs: Vec<(VarId, Layout)> = Vec::new();
        let mut json_out: BTreeMap<VarId, (String, String)> = BTreeMap::new();
        for it in &p.items {
            let group_key = grouping || p.unwound_entity.is_some_and(|v| v != it.var);
            let mut from = Columns::new();
            self.origin(&it.expr, &mut from);
            // the rows are told apart by this value
            if p.distinct || (p.aggregating && !it.aggregate) || (self.union_dedup && p.last) {
                self.compare(&it.expr)?;
            }
            self.origins.entry(it.var).or_default().extend(from);
            let kinds = self.kinds(&it.expr);
            self.kinds.entry(it.var).or_default().extend(kinds);
            match (&it.expr, &self.b.vars[it.var].kind) {
                (Expr::Var(old), VarKind::Node { .. } | VarKind::Relationship { .. }) => {
                    let mut pairs = vec![(*old, it.var)];
                    if let (
                        VarKind::Relationship {
                            start: Some(os),
                            end: Some(oe),
                            ..
                        },
                        VarKind::Relationship {
                            start: Some(ns),
                            end: Some(ne),
                            ..
                        },
                    ) = (&self.b.vars[*old].kind, &self.b.vars[it.var].kind)
                    {
                        pairs.push((*os, *ns));
                        pairs.push((*oe, *ne));
                    }
                    for (o, n) in pairs {
                        let lay = self.layout(o)?.clone();
                        if group_key {
                            group_by.extend(lay.exprs());
                        }
                        let out = self.emit(&lay, &mut items);
                        outs.push((n, out));
                    }
                }
                _ => {
                    // A grouping key is evaluated on each input row, before the grouped
                    // precision exists. Only aggregate items and later clauses can read it.
                    let bindings = if it.aggregate {
                        None
                    } else {
                        self.group_bindings.take()
                    };
                    // a key of a JSON column, or a value that an earlier `WITH` made from one
                    let kind = if self.b.is_open_key(self.m, &it.expr) {
                        self.json_kind(&it.expr)?
                    } else {
                        None
                    };
                    let mut carried = None;
                    let mut ordering_class = None;
                    let e = self.value(&it.expr)?;
                    if !it.aggregate {
                        self.group_bindings = bindings;
                    }
                    if group_key && !it.aggregate {
                        group_by.push(e.clone());
                    }
                    let name = self.name("c");
                    // what the plain value cannot tell, beside it: true and 1 read the same,
                    // and a list or a map is text there. The rows are told apart by it too.
                    // a `WITH` carries the raw type, the last clause turns it into its class
                    let (carry, kind) = if p.last { (None, kind) } else { (kind, None) };
                    if let Some(kind) = carry {
                        let n = self.name("j");
                        // an integer and a real are one number, and a null is none: they group as one. A value that an
                        // earlier `WITH` made has that already. The rule names its value twice, and SQLite puts the rule
                        // before it in place of both: each `WITH` would double the text
                        let kind = if matches!(&it.expr, Expr::Var(v) if self.grouped_kinds.contains(v))
                        {
                            kind
                        } else {
                            SExpr::Case {
                                subject: Some(Box::new(kind.clone())),
                                branches: vec![
                                    (SExpr::Str("integer".into()), SExpr::Str("real".into())),
                                    // an explicit null and a missing key are one value
                                    (SExpr::Str("null".into()), SExpr::Null),
                                ],
                                otherwise: Some(Box::new(kind)),
                            }
                        };
                        self.grouped_kinds.insert(it.var);
                        if group_key && !it.aggregate {
                            group_by.push(kind.clone());
                        }
                        items.push((kind, n.clone()));
                        carried = Some((OPEN_JSON_TYPE.to_owned(), SExpr::Out(n)));
                    } else if let Some(kind) = kind {
                        let class = SExpr::Case {
                            subject: None,
                            branches: vec![(
                                SExpr::InValues(
                                    Box::new(kind.clone()),
                                    ["true", "false", "array", "object"]
                                        .iter()
                                        .map(|w| SExpr::Str((*w).into()))
                                        .collect(),
                                ),
                                kind,
                            )],
                            otherwise: None,
                        };
                        let n = self.name("j");
                        if group_key && !it.aggregate {
                            group_by.push(class.clone());
                        }
                        items.push((class, n.clone()));
                        ordering_class = Some((RESULT_CLASS.to_owned(), SExpr::Out(n.clone())));
                        json_out.insert(it.var, (n, name.clone()));
                    }
                    items.push((e, name.clone()));
                    if !it.aggregate
                        && matches!(
                            self.b.type_of(self.m, &it.expr),
                            Type::Integer | Type::Float
                        )
                        && !self.reads_column(&it.expr)
                    {
                        self.sure_numbers.insert(it.var);
                    }
                    if !it.aggregate && self.reads_json_column(&it.expr) {
                        self.json_values.insert(it.var);
                    }
                    let mut lay = Layout::value(SExpr::Out(name.clone()));
                    lay.props.extend(carried);
                    lay.props.extend(ordering_class);
                    // a subscript after a `WITH` reads the column as one before it does
                    if !p.last
                        && let Some(stored) = self.stored_text(&it.expr)
                    {
                        if !p.distinct && !group_key {
                            let n = self.name("s");
                            items.push((stored, n.clone()));
                            lay.props.push((STORED_TEXT.to_owned(), SExpr::Out(n)));
                        } else if !it.aggregate && self.reads_as_stored(&it.expr) {
                            // beside DISTINCT or an aggregate another column would tell the
                            // forms of one value apart, and the value itself is what is stored
                            lay.props.push((STORED_TEXT.to_owned(), SExpr::Out(name)));
                        }
                    }
                    if let Some(Precision::PerRow(number)) = self.precision(&it.expr)? {
                        let n = self.name("h");
                        if p.unwound_entity.is_some() {
                            partition_flags.push(items.len());
                        }
                        items.push((number, n.clone()));
                        lay.props.push((VECTOR_ROUNDING.to_owned(), SExpr::Out(n)));
                    }
                    outs.push((it.var, lay));
                }
            }
        }
        let returned = items.len();
        let unpartitioned = partition_flags.is_empty();
        // inside a CALL, the number of the outer row and its variables go along
        let mut carried_row = None;
        let mut carried = Vec::new();
        if let Some(per_row) = &self.per_row
            && !ungrouped
        {
            let (rid, row) = (per_row.rid.clone(), per_row.row.clone());
            let layouts: BTreeMap<VarId, Layout> = per_row
                .outer
                .iter()
                .map(|(v, _)| Ok((*v, self.layout(*v)?.clone())))
                .collect::<Result<_, Error>>()?;
            if grouping || p.unwound_entity.is_some() {
                // the outer columns are one value within a number
                group_by.push(row.clone());
            }
            items.push((row, rid.clone()));
            carried = self.pass_outer(&layouts, &mut items)?;
            carried_row = Some(rid);
        }
        // Inside a CALL, DISTINCT also takes each column of the outer variables. Where that
        // passes what SQLite takes in a result, group by the returned values and the number of
        // the outer row instead: the number decides the outer variables.
        let per_row_distinct = p.distinct
            && self.per_row.is_some()
            && unpartitioned
            && items.len() > MAX_RESULT_COLUMNS;
        let compared: Vec<SExpr> = if per_row_distinct && !grouping {
            items[..returned].iter().map(|(e, _)| e.clone()).collect()
        } else {
            Vec::new()
        };
        // The collect/UNWIND rewrite emits each entity directly. All rows
        // from the original group still share one precision, even when the
        // collected entities are distinct. Inside a CALL a group is of one outer row.
        for i in partition_flags {
            let args = std::iter::once(items[i].0.clone())
                .chain(group_by.iter().cloned())
                .collect();
            items[i].0 = SExpr::Call(SqlFn::PartitionPrecision, args);
        }
        let saved = self.cols.clone();
        for (v, l) in &outs {
            self.cols.insert(*v, l.clone());
        }
        let mut keys = Vec::new();
        for (e, d) in &p.order_by {
            self.compare(e)?;
            let v = self.value(e)?;
            if let Some(kind) = self.ordering_kind(e)? {
                // a boolean is held as a number: it sorts before every number
                keys.push((kind_rank(kind, v.clone()), *d));
            } else if matches!(self.b.type_of(self.m, e), Type::Any | Type::Json)
                || self.reads_numeric_column(e)
            {
                keys.push((type_rank(v.clone()), *d));
            }
            keys.push((v, *d));
        }
        let skip = p.skip.as_ref().map(|e| self.value(e)).transpose()?;
        let limit = p.limit.as_ref().map(|e| self.value(e)).transpose()?;
        self.cols = saved;
        if self.per_row.is_some() {
            // the one row of each number needs no order, and its keys would aggregate again
            if ungrouped {
                keys.clear();
            }
            // a pattern beside an aggregate has no value of its own over no rows, and one in
            // a sort key would tell apart rows that DISTINCT holds to be one
            if ungrouped && p.items.iter().any(|i| pattern_outside_aggregates(&i.expr))
                || p.distinct
                    && p.order_by
                        .iter()
                        .any(|(e, _)| pattern_outside_aggregates(e))
            {
                return Err(self.refuse(
                    "ext.call_subquery",
                    "inside a CALL, count or test a pattern inside the aggregate, or in a WITH before it",
                ));
            }
        }
        let mut plan = if let Some(GroupBindings {
            alias,
            items: mut bindings,
            flags,
        }) = self.group_bindings.take()
        {
            // An aggregate in ORDER BY can use an output alias. Inside the aggregate
            // SELECT it must read the original expression and its row precision.
            for (binding, _) in &mut bindings {
                crate::prune::expr_each(binding, &mut |e| {
                    if let SExpr::Out(name) = e
                        && let Some((value, _)) = items.iter().find(|(_, n)| n == name)
                    {
                        *e = flags
                            .iter()
                            .find(|(_, grouped)| grouped == value)
                            .map_or_else(|| value.clone(), |(raw, _)| raw.clone());
                    }
                });
            }
            // The aggregate SELECT owns the count, sum, etc. Its columns are the only outer
            // references the CASE and the other items can read in the second SELECT.
            let mut columns = BTreeMap::new();
            for mut e in self.cols.values().flat_map(Layout::exprs) {
                crate::prune::expr_each(&mut e, &mut |e| {
                    if let SExpr::Column { alias, name } = e {
                        columns.insert((alias.clone(), name.clone()), String::new());
                    }
                });
            }
            for e in items
                .iter_mut()
                .map(|(e, _)| e)
                .chain(keys.iter_mut().map(|(e, _)| e))
            {
                crate::prune::expr_each(e, &mut |e| {
                    if let SExpr::Column { alias: table, name } = e
                        && let Some(n) = columns.get_mut(&(table.clone(), name.clone()))
                    {
                        if n.is_empty() {
                            *n = self.name("c");
                            bindings.push((e.clone(), n.clone()));
                        }
                        *e = col(&alias, n);
                    }
                });
            }
            let input = Plan::Aggregate {
                input: Box::new(rel),
                items: bindings,
                group_by,
                distinct: false,
            };
            Plan::Project {
                input: Box::new(Plan::Derived {
                    input: Box::new(input),
                    alias,
                }),
                items,
                distinct: p.distinct,
            }
        } else if ungrouped && self.per_row.is_some() {
            carried_row = self.per_row.as_ref().map(|c| c.rid.clone());
            let (joined, outer) = self.aggregate_per_row(rel, items)?;
            carried = outer;
            joined
        } else if grouping {
            // in a wide CALL the grouping keys and the outer row already tell the rows apart
            Plan::Aggregate {
                input: Box::new(rel),
                items,
                group_by,
                distinct: p.distinct && !per_row_distinct,
            }
        } else if let Some(row) = self.per_row.as_ref().filter(|_| per_row_distinct) {
            let mut group_by = compared;
            group_by.push(row.row.clone());
            Plan::Aggregate {
                input: Box::new(rel),
                items,
                group_by,
                distinct: false,
            }
        } else {
            Plan::Project {
                input: Box::new(rel),
                items,
                distinct: p.distinct,
            }
        };
        if let Some(row) = &carried_row {
            plan = self.slice_per_row(plan, row, keys, skip, limit)?;
        } else {
            if !keys.is_empty() {
                plan = Plan::Sort {
                    input: Box::new(plan),
                    keys,
                };
            }
            if skip.is_some() || limit.is_some() {
                plan = Plan::Limit {
                    input: Box::new(plan),
                    skip,
                    limit,
                };
            }
        }
        let q = self.name("w");
        let json_q = q.clone();
        if let (Some(rid), Some(per_row)) = (&carried_row, self.per_row.as_mut()) {
            per_row.row = col(&q, rid);
        }
        self.cols = outs
            .into_iter()
            .chain(carried)
            .map(|(v, l)| (v, l.rebase(&q)))
            .collect();
        let mut rel = Plan::Derived {
            input: Box::new(plan),
            alias: q,
        };
        if p.last {
            let mut items = Vec::new();
            // a number or a string beside a JSON column of a UNION is written as JSON text
            let own = if self.union_types.is_empty() {
                Vec::new()
            } else {
                let clauses = self
                    .b
                    .parts()
                    .find(|c| matches!(c.last(), Some(Clause::Project(q)) if std::ptr::eq(q, p)));
                clauses.map_or_else(Vec::new, |c| self.b.part_columns(self.m, c))
            };
            for (i, it) in p.items.iter().enumerate() {
                let quote = self.union_types.get(i) == Some(&Type::Json)
                    && matches!(
                        own.get(i),
                        Some((_, Type::Integer | Type::Float | Type::String))
                    );
                let rel = match &self.b.vars[it.var].kind {
                    VarKind::Node { .. } => Some(false),
                    VarKind::Relationship { .. } => Some(true),
                    VarKind::Value(_) => None,
                };
                if let (true, Some(rel)) = (self.node_columns, rel) {
                    let lay = self.layout(it.var)?.clone();
                    self.no_point(it.var, None)?;
                    let (exprs, entity) = self.entity_columns(it.var, &lay, rel);
                    for e in exprs {
                        items.push((e, self.name("c")));
                    }
                    self.entities.push(Some(entity));
                } else {
                    let e = match json_out.get(&it.var) {
                        Some((class, plain)) => {
                            let (class, plain) = (col(&json_q, class), col(&json_q, plain));
                            let json = |e: SExpr| SExpr::Call(SqlFn::Json, vec![e]);
                            SExpr::Case {
                                subject: Some(Box::new(class)),
                                branches: vec![
                                    (SExpr::Str("true".into()), json(SExpr::Str("true".into()))),
                                    (SExpr::Str("false".into()), json(SExpr::Str("false".into()))),
                                    (SExpr::Str("array".into()), json(plain.clone())),
                                    (SExpr::Str("object".into()), json(plain.clone())),
                                ],
                                otherwise: Some(Box::new(SExpr::Call(
                                    SqlFn::JsonQuote,
                                    vec![plain],
                                ))),
                            }
                        }
                        None => self.output(it.var)?,
                    };
                    let e = if quote {
                        SExpr::Call(SqlFn::JsonQuote, vec![e])
                    } else {
                        e
                    };
                    items.push((e, self.name("c")));
                    self.entities.push(None);
                }
            }
            return Ok(Plan::Project {
                input: Box::new(rel),
                items,
                distinct: false,
            });
        }
        if let Some(f) = &p.filter {
            rel = Plan::Filter {
                input: Box::new(rel),
                predicate: self.value(f)?,
            };
        }
        Ok(rel)
    }

    /// A variable as a result value: nodes and relationships as JSON objects.
    fn output(&mut self, v: VarId) -> Result<SExpr, Error> {
        let lay = self.layout(v)?.clone();
        Ok(match &self.b.vars[v].kind {
            VarKind::Node { .. } => {
                self.no_point(v, None)?;
                self.entity(v, &lay, false)
            }
            VarKind::Relationship { .. } => {
                self.no_point(v, None)?;
                self.entity(v, &lay, true)
            }
            VarKind::Value(_) => lay.id,
        })
    }

    /// `labels()` or `type()` of a value, such as an item of a list: read from the JSON object
    /// that [`Planner::entity`] makes, null for null, and a `TypeError` for any other value.
    #[inline(never)]
    fn item_tag(&mut self, f: Func, item: &Expr) -> Result<SExpr, Error> {
        let (key, read, message) = if f == Func::Type {
            (
                crate::TYPE_KEY,
                SqlFn::JsonGet,
                "type() takes a relationship",
            )
        } else {
            (crate::LABELS_KEY, SqlFn::JsonSub, "labels() takes a node")
        };
        let v = self.value(item)?;
        let path = || SExpr::Str(key_path(key));
        let fail = || SExpr::Call(SqlFn::TypeFail, vec![SExpr::Str(message.into())]);
        let tagged = SExpr::Call(SqlFn::JsonType, vec![v.clone(), path()]);
        let mut null = SExpr::IsNull(false, Box::new(v.clone()));
        // a column of JSON holds a null as JSON: the text, with any spaces, or JSONB
        if self.holds_stored(item) && self.b.is_stored(self.m, item) {
            let word = SExpr::Str("null".into());
            let json = SExpr::Case {
                subject: None,
                branches: vec![(
                    SExpr::Call(SqlFn::JsonValid, vec![v.clone(), SExpr::Int(5)]),
                    eq(SExpr::Call(SqlFn::JsonType, vec![v.clone()]), word),
                )],
                otherwise: Some(Box::new(SExpr::Int(0))),
            };
            null = SExpr::Binary(SqlOp::Or, Box::new(null), Box::new(json));
        }
        let tag = SExpr::Case {
            subject: None,
            branches: vec![(
                SExpr::IsNull(true, Box::new(tagged)),
                SExpr::Call(read, vec![v.clone(), path()]),
            )],
            otherwise: Some(Box::new(fail())),
        };
        Ok(SExpr::Case {
            subject: None,
            branches: vec![
                (null, SExpr::Null),
                // json_type() raises on a text that is not JSON: test that first
                (SExpr::Call(SqlFn::JsonValid, vec![v]), tag),
            ],
            otherwise: Some(Box::new(fail())),
        })
    }

    /// Whether `e` is a value that only the run of the query shows to be a node or a
    /// relationship, as an item of a list of mixed values: its SQL is the JSON text then.
    fn may_be_entity(&self, e: &Expr) -> bool {
        self.b.type_of(self.m, e) == Type::Any && self.b.carries_entity(e)
    }

    /// `v`, the value of `e`, with Neo4j's `TypeError` where it is a node or a relationship,
    /// whose JSON text would else be read as a string.
    #[inline(never)]
    fn not_entity(&self, e: &Expr, v: SExpr, message: &str) -> SExpr {
        if !self.may_be_entity(e) {
            return v;
        }
        Self::not_entity_call(v, message, SExpr::Int(0))
    }

    /// `functions::NOT_ENTITY`, which names `v` once: a test in SQL names it several times, and a
    /// chain of `+` would then multiply its text at every step.
    fn not_entity_call(v: SExpr, message: &str, other: SExpr) -> SExpr {
        SExpr::Call(
            SqlFn::Registered(crate::functions::NOT_ENTITY),
            vec![v, SExpr::Str(message.into()), other],
        )
    }

    /// [`Planner::not_entity`] for an operand of `+`, which takes a node or a relationship beside
    /// a list, and gives null beside a null. A list that only the run shows to be one is refused
    /// too: `+` would join the two texts.
    #[inline(never)]
    fn not_entity_beside(&self, e: &Expr, v: SExpr, other: &Expr, w: &SExpr) -> SExpr {
        if !self.may_be_entity(e) || matches!(self.b.type_of(self.m, other), Type::List(_)) {
            return v;
        }
        // a sum is not named again to see whether it is null: a chain of them would double its
        // text at every step
        let w = match other {
            Expr::Binary(..) => SExpr::Int(0),
            _ => w.clone(),
        };
        let message =
            "+ does not join a node or a relationship to a value that is not written as a list";
        Self::not_entity_call(v, message, w)
    }

    /// A node or relationship as the SQL columns of [`crate::Column::entity`]: its tag, then each
    /// property as the mapping stores it.
    fn entity_columns(
        &self,
        v: VarId,
        lay: &Layout,
        rel: bool,
    ) -> (Vec<SExpr>, crate::EntityColumns) {
        let tag = if rel {
            lay.label.clone()
        } else {
            SExpr::Call(SqlFn::Json, vec![lay.label.clone()])
        };
        let mut exprs = vec![null_if_absent(&lay.id, tag)];
        let mut properties = self.b.properties(self.m, v);
        for (name, t) in &mut properties {
            let e = lay
                .props
                .iter()
                .find(|(n, _)| n == name)
                .map_or(SExpr::Null, |(_, e)| e.clone());
            if self.b.is_open_key(self.m, &Expr::Prop(v, name.clone())) {
                *t = Type::Json;
                exprs.push(json_of_kind(self.stored_kind(lay, name), e));
            } else {
                exprs.push(e);
            }
        }
        (
            exprs,
            crate::EntityColumns {
                relationship: rel,
                properties,
            },
        )
    }

    /// A node as `{LABELS_KEY: [label], properties...}`, a relationship as `{TYPE_KEY: type,
    /// properties...}`, without the properties that are null, as Neo4j stores none. A property
    /// of any name is read from it as it is.
    fn entity(&self, v: VarId, lay: &Layout, rel: bool) -> SExpr {
        let (key, tag) = if rel {
            (crate::TYPE_KEY, lay.label.clone())
        } else {
            (
                crate::LABELS_KEY,
                SExpr::Call(SqlFn::Json, vec![lay.label.clone()]),
            )
        };
        // the tag is the last member of the object, so that it wins over a property of the name
        // a result shows it under; one pass over the text instead of two (#161)
        null_if_absent(
            &lay.id,
            self.properties_json_with(v, lay, false, Some((key, tag))),
        )
    }

    /// The non-null properties as a JSON object; with `tag`, dates and datetimes tagged with
    /// their type (a map), else as text (a node or relationship, typed by its label or type).
    fn properties_json(&self, v: VarId, lay: &Layout, tag: bool) -> SExpr {
        self.properties_json_with(v, lay, tag, None)
    }

    /// [`Self::properties_json`] with one more member, `last`, after the properties.
    fn properties_json_with(
        &self,
        v: VarId,
        lay: &Layout,
        tag: bool,
        last: Option<(&str, SExpr)>,
    ) -> SExpr {
        let mut args = Vec::new();
        for (name, t) in self.b.properties(self.m, v) {
            if self.left_out.contains(&name) {
                continue;
            }
            let e = lay
                .props
                .iter()
                .find(|(n, _)| *n == name)
                .map_or(SExpr::Null, |(_, e)| e.clone());
            let mixed = self.b.is_open_key(self.m, &Expr::Prop(v, name.clone()));
            let kind = mixed.then(|| self.stored_kind(lay, &name));
            args.push(SExpr::Str(name));
            args.push(match kind {
                Some(kind) => json_of_kind(kind, e),
                None if tag => tagged(e, &t),
                None => as_json(e, &t),
            });
        }
        if let Some((key, value)) = last {
            args.push(SExpr::Str(key.into()));
            args.push(value);
        }
        SExpr::Call(
            SqlFn::JsonDropNulls,
            vec![SExpr::Call(SqlFn::JsonObject, args)],
        )
    }

    /// The list of an `UNWIND`, or of `size()`: as [`Planner::list`], but a parameter that is null
    /// is no list (the host sends the JSON text `null`, which `json_each` reads as one row).
    fn unwound(&mut self, e: &Expr) -> Result<SExpr, Error> {
        // a value that is no list is one row, as Neo4j reads it (`UNWIND 'abc' AS x` gives 'abc')
        let t = self.b.type_of(self.m, e);
        if matches!(
            t,
            Type::String | Type::Integer | Type::Float | Type::Boolean
        ) {
            let j = self.json(e)?;
            return Ok(SExpr::Case {
                subject: None,
                branches: vec![(SExpr::IsNull(false, Box::new(j.clone())), SExpr::Null)],
                otherwise: Some(Box::new(SExpr::Call(SqlFn::JsonArray, vec![j]))),
            });
        }
        if self.b.is_open_key(self.m, e)
            && let Some(k) = self.json_kind(e)?
        {
            let plain = self.value(e)?;
            let j = self.json(e)?;
            let word = |w: &str| SExpr::Str(w.into());
            return Ok(SExpr::Case {
                subject: None,
                branches: vec![
                    (
                        SExpr::Binary(
                            SqlOp::Or,
                            Box::new(SExpr::IsNull(false, Box::new(k.clone()))),
                            Box::new(eq(k.clone(), word("null"))),
                        ),
                        SExpr::Null,
                    ),
                    (eq(k, word("array")), plain),
                ],
                otherwise: Some(Box::new(SExpr::Call(SqlFn::JsonArray, vec![j]))),
            });
        }
        let list = self.list(e)?;
        Ok(match e {
            Expr::Param(..) => SExpr::Case {
                subject: None,
                branches: vec![(eq(list.clone(), SExpr::Str("null".into())), SExpr::Null)],
                otherwise: Some(Box::new(list)),
            },
            _ => list,
        })
    }

    /// Whether `e` is a value that SQL stored and that may be no list: a value of a JSON column.
    fn holds_stored(&self, e: &Expr) -> bool {
        // a vector column always holds a list, and a parameter is sent as what it is
        !self.is_vector_prop(e)
            && !matches!(e, Expr::Param(..))
            && self.b.type_of(self.m, e) == Type::Json
    }

    /// `size()` of a stored value: the characters of a string, the elements of a list, and 0
    /// for any other value.
    #[inline(never)]
    fn size_of_stored(&mut self, e: &Expr) -> Result<SExpr, Error> {
        let j = self.json(e)?;
        let v = self.value(e)?;
        let text = eq(
            SExpr::Call(SqlFn::JsonType, vec![j.clone()]),
            SExpr::Str("text".into()),
        );
        let chars = SExpr::Call(
            SqlFn::Length,
            vec![SExpr::Call(SqlFn::JsonGet, vec![j, SExpr::Str("$".into())])],
        );
        Ok(SExpr::Case {
            subject: None,
            branches: vec![(text, chars)],
            otherwise: Some(Box::new(SExpr::Call(SqlFn::JsonLength, vec![v]))),
        })
    }

    /// `x`, the value of `e`, as it is compared with a stored vector of type `t`: the vector reads as floats, so a list is read
    /// the same way (1 equals 1.0), and so is each list in a list. A string that the query
    /// gives or computes is no list, whatever it holds; a column of text can hold a list.
    fn beside_vector(&self, t: Option<&Precision>, e: &Expr, x: SExpr) -> SExpr {
        let string = !self.b.is_stored(self.m, e) && self.b.type_of(self.m, e) == Type::String;
        match t {
            Some(Precision::Fixed(t)) if !string && !self.is_vector_prop(e) => {
                SExpr::Call(SqlFn::VectorList(*t), vec![x])
            }
            Some(Precision::PerRow(number)) if !string && !self.is_vector_prop(e) => {
                SExpr::Call(SqlFn::VectorListMixed, vec![x, number.clone()])
            }
            _ => x,
        }
    }

    fn precision(&self, e: &Expr) -> Result<Option<Precision>, Error> {
        let mut precision = self.row_precision(e)?;
        if let Some(group) = &self.group_bindings
            && let Some(Precision::PerRow(number)) = &mut precision
            && let Some((_, grouped)) = group.flags.iter().find(|(raw, _)| raw == number)
        {
            *number = grouped.clone();
        }
        Ok(precision)
    }

    fn row_precision(&self, e: &Expr) -> Result<Option<Precision>, Error> {
        if let Expr::Var(v) = e
            && self.b.vars[*v].vector.is_some()
            && let Some((_, half)) = self
                .layout(*v)?
                .props
                .iter()
                .find(|(n, _)| n == VECTOR_ROUNDING)
        {
            return Ok(Some(Precision::PerRow(half.clone())));
        }
        Ok(match self.b.vector_read(self.m, e) {
            None => None,
            Some(VectorRead::Fixed(t)) => Some(Precision::Fixed(t)),
            Some(VectorRead::Mixed) => {
                let (v, name) = match e {
                    Expr::Prop(v, name) => (*v, format!("{VECTOR_ROUNDING}{name}")),
                    _ => unreachable!("only a vector property has mixed precision"),
                };
                let flag = self
                    .layout(v)?
                    .props
                    .iter()
                    .find(|(n, _)| *n == name)
                    .ok_or_else(|| {
                        self.refuse("read.where", "name the label of the vector property")
                    })?;
                Some(Precision::PerRow(flag.1.clone()))
            }
        })
    }

    /// The list that `IN` searches: a stored value that is no list is a list of that one value.
    fn searched(&mut self, b: &Expr) -> Result<SExpr, Error> {
        // (a value that carries its JSON type is SQL's own value, which may be no list)
        if self.holds_stored(b) || self.b.is_stored(self.m, b) && self.b.is_open_key(self.m, b) {
            self.elements_of(b)
        } else {
            self.list(b)
        }
    }

    /// The list whose elements `UNWIND` and the brackets of a list bind. A stored value that is
    /// no list is a list of that one value, with its own JSON type: of a JSON column. [`Planner::unwound`] does the rest.
    fn elements_of(&mut self, e: &Expr) -> Result<SExpr, Error> {
        // a vector column always holds a list
        if self.is_vector_prop(e) {
            return self.unwound(e);
        }
        // (a value that carries its JSON type, and the variable of an open list, which is typed
        // by its items, are read by `unwound`)
        if !self.holds_stored(e) || self.b.is_open_key(self.m, e) {
            return self.unwound(e);
        }
        // a JSON column is its own JSON text
        let j = self.value(e)?;
        let kind = SExpr::Call(SqlFn::JsonType, vec![j.clone()]);
        let word = |w: &str| SExpr::Str(w.into());
        Ok(SExpr::Case {
            subject: None,
            branches: vec![
                (
                    SExpr::Binary(
                        SqlOp::Or,
                        Box::new(SExpr::IsNull(false, Box::new(kind.clone()))),
                        Box::new(eq(kind.clone(), word("null"))),
                    ),
                    SExpr::Null,
                ),
                (eq(kind, word("array")), j.clone()),
            ],
            otherwise: Some(Box::new(SExpr::Call(
                SqlFn::JsonArray,
                vec![SExpr::Call(SqlFn::Json, vec![j])],
            ))),
        })
    }

    /// Binds `v` to the elements of `list`, the rows of `json_each` under `alias`: of `UNWIND`,
    /// or inside the brackets of a list. Gives the list as SQL, null for a null list.
    fn bind_element(&mut self, v: VarId, list: &Expr, alias: &str) -> Result<SExpr, Error> {
        if self.tagged_inside(list) {
            self.tagged.insert(v);
        }
        // what a comparison of the variable is checked against
        let mut from = Columns::new();
        self.origin(list, &mut from);
        self.origins.insert(v, from);
        self.kinds.insert(v, self.kinds(list));
        let list = self.elements_of(list)?;
        let mut lay = Layout::value(col(alias, "value"));
        if self.b.vars[v].open_key {
            // what json_each says each element is, so that true stays apart from 1
            lay.props
                .push((OPEN_JSON_TYPE.to_owned(), col(alias, "type")));
        }
        self.cols.insert(v, lay);
        Ok(list)
    }

    /// What `plan` gives where `v` is bound to the elements of `list` under a new alias, with the
    /// list and the alias. `v` is unbound again after it.
    fn with_element<T>(
        &mut self,
        v: VarId,
        list: &Expr,
        plan: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<(SExpr, String, T), Error> {
        self.quantifiers += 1;
        let alias = format!("q{}", self.quantifiers);
        let list = self.bind_element(v, list, &alias)?;
        let out = plan(self);
        self.cols.remove(&v);
        Ok((list, alias, out?))
    }

    /// A value that is a list or a map: JSON text, and a parameter sent as JSON.
    fn list(&mut self, e: &Expr) -> Result<SExpr, Error> {
        match e {
            Expr::Param(n, _) => Ok(self.bind(n, true)),
            e => self.value(e),
        }
    }

    /// [`Planner::list`] where a value is taken out of it: a stored value that carries its JSON
    /// type is read as JSON text, so that a string gives null and not `malformed JSON`.
    fn container(&mut self, e: &Expr) -> Result<SExpr, Error> {
        // a column is read as it is stored: a text column may hold a map or a list, and a string
        // in a column of JSON is no list
        if let Some(stored) = self.stored_text(e) {
            return Ok(stored);
        }
        // (the JSON text of a subscript asks for its base twice: a chain would take `2^n` steps)
        if matches!(e, Expr::Var(_)) && self.b.is_open_key(self.m, e) {
            self.json(e)
        } else {
            self.list(e)
        }
    }

    /// The column that `e`, a property of mixed kinds or an alias of one, is stored in, where
    /// [`Planner::stored_kinds`] kept it.
    fn stored_text(&self, e: &Expr) -> Option<SExpr> {
        let (v, name) = match e {
            Expr::Prop(v, name) => (*v, name.as_str()),
            Expr::Var(v) => (*v, ""),
            _ => return None,
        };
        self.cols
            .get(&v)?
            .props
            .iter()
            .find(|(n, _)| n.strip_prefix(STORED_TEXT) == Some(name))
            .map(|(_, stored)| stored.clone())
    }

    /// [`Planner::container`] of the base that `path` reads from: a key of a text column also
    /// checks that the column holds an object, and a key of a value that was itself read out of a
    /// map or a list checks that it is a map (#1310). A position (`list[0]`) does not.
    fn entry_base(&mut self, path: &str, base: &Expr) -> Result<SExpr, Error> {
        if path.starts_with("$.")
            && let Expr::Prop(v, name) = base
            && self.is_text_column(base)
        {
            return self.json_text(*v, name, base);
        }
        if let Some(key) = path.strip_prefix("$.\"").and_then(|k| k.strip_suffix('"'))
            && matches!(
                base,
                Expr::Field(..) | Expr::Index(..) | Expr::Call(Func::Head | Func::Last, _)
            )
            // a subscript of a known scalar reaches here too, and is no map either
            && matches!(
                self.b.type_of(self.m, base),
                Type::Any | Type::Json | Type::String | Type::Integer | Type::Float | Type::Boolean
            )
            && let Some((inner, at)) = self.entry_path(base)?
        {
            // `->` keeps the JSON type of the base, and names the base once at every level
            let b = self.entry_base(&at, inner)?;
            let json = SExpr::Call(SqlFn::JsonSub, vec![b, SExpr::Str(at)]);
            let key = key.replace("\\\"", "\"").replace("\\\\", "\\");
            return Ok(SExpr::Call(SqlFn::MapOnly, vec![json, SExpr::Str(key)]));
        }
        self.container(base)
    }

    fn is_text_column(&self, e: &Expr) -> bool {
        matches!(e, Expr::Prop(v, _) if !matches!(self.b.vars[*v].kind, VarKind::Value(_)))
            && self.b.type_of(self.m, e) == Type::String
    }

    /// A text column read as the JSON object it holds (#1325): a value that is no object is an
    /// error that names the column, where SQLite would give null or name nothing.
    fn json_text(&mut self, v: VarId, name: &str, e: &Expr) -> Result<SExpr, Error> {
        // DuckDB does not read JSON text as SQLite does
        if self.strict {
            return Err(self.refuse("read.map_list", "read the field on SQLite"));
        }
        let column = match self.value(e)? {
            SExpr::Exact(column, _) => *column,
            column => column,
        };
        let columns = self.b.columns_of(self.m, v, name).join(" or ");
        Ok(SExpr::Call(
            SqlFn::JsonObjectText,
            vec![
                column,
                SExpr::Str(format!(
                    "InvalidArgumentType: {columns} holds text that is not a JSON object, so its fields cannot be read: change that text with SQL, or read it whole"
                )),
            ],
        ))
    }

    /// The query vector of a vector search: a list, sent as JSON, or a blob of 32-bit floats (a
    /// float32 array from Python, #487), sent as the blob it is.
    fn vector_query(&mut self, e: &Expr) -> Result<SExpr, Error> {
        match e {
            Expr::Param(n, Type::Bytes) => Ok(self.bind(n, false)),
            e => self.list(e),
        }
    }

    /// The map or list that `e` takes one entry out of, and the path of the entry in it.
    fn entry_path<'e>(&self, e: &'e Expr) -> Result<Option<(&'e Expr, String)>, Error> {
        let found: Option<(&'e Expr, String)> = match e {
            Expr::Field(base, key) => {
                self.no_tagged_read(base, key)?;
                Some((base, key_path(key)))
            }
            Expr::Index(base, index) => match index.as_ref() {
                Expr::Int(i) if *i >= 0 => Some((base, format!("$[{i}]"))),
                Expr::Int(i) => Some((base, format!("$[#{i}]"))),
                Expr::Str(k) => {
                    self.no_tagged_read(base, k)?;
                    Some((base, key_path(k)))
                }
                _ => None,
            },
            Expr::Call(f @ (Func::Head | Func::Last), args) => {
                Some((&args[0], end_path(*f).into()))
            }
            _ => None,
        };
        // a field of a field of a text column is one path into its JSON: read step by step, a
        // string that holds JSON would be opened as if it were an object
        if let Some((base, path)) = &found
            && let Some((root, inner)) = self.entry_path(base)?
            && self.is_text_column(root)
        {
            return Ok(Some((root, format!("{inner}{}", &path[1..]))));
        }
        Ok(found)
    }

    /// A value that carries its JSON type, as JSON text that nests as it is: a stored true stays
    /// true inside a list or a map, and as a result column.
    fn open_json(&mut self, e: &Expr) -> Result<Option<SExpr>, Error> {
        if matches!(e, Expr::Var(_) | Expr::Prop(..) | Expr::Agg(..))
            && self.b.is_open_key(self.m, e)
        {
            return self.carried_json(e);
        }
        if self.b.is_open_key(self.m, e)
            && let Some((base, path)) = self.entry_path(e)?
        {
            // `->` gives the JSON text at once: naming the value and its type apart would
            // copy the map once for each, at every level of nested keys (#1287)
            let base = self.entry_base(&path, base)?;
            return Ok(Some(SExpr::Call(
                SqlFn::JsonSub,
                vec![base, SExpr::Str(path)],
            )));
        }
        // each branch as its own JSON text, so that it is written once
        if self.b.is_open_key(self.m, e) {
            match e {
                Expr::Case(subject, branches, otherwise) => {
                    return Ok(Some(self.case_expr(
                        Self::branch_json,
                        subject.as_deref(),
                        branches,
                        otherwise.as_deref(),
                    )?));
                }
                Expr::Call(Func::Coalesce, args) => {
                    let mut values = Vec::new();
                    for a in args {
                        let j = self.branch_json(a)?;
                        // a JSON null is passed over, as the null that it is
                        values.push(SExpr::Call(SqlFn::JsonPresent, vec![j]));
                    }
                    return Ok(Some(if values.len() == 1 {
                        values.remove(0)
                    } else {
                        SExpr::Call(SqlFn::Coalesce, values)
                    }));
                }
                _ => {}
            }
        }
        Ok(None)
    }

    /// What a `CASE` or `coalesce()` of an open key picks, as JSON text.
    #[inline(never)]
    fn branch_json(&mut self, e: &Expr) -> Result<SExpr, Error> {
        if let Some(j) = self.open_json(e)? {
            return Ok(j);
        }
        let v = self.value(e)?;
        Ok(match self.b.type_of(self.m, e) {
            Type::String => SExpr::Call(SqlFn::JsonQuote, vec![v]),
            // text that is not JSON is the string that it is
            Type::Json => SExpr::Case {
                subject: None,
                branches: vec![(
                    SExpr::Call(SqlFn::JsonValid, vec![v.clone()]),
                    SExpr::Call(SqlFn::JsonSub, vec![v.clone(), SExpr::Str("$".into())]),
                )],
                otherwise: Some(Box::new(SExpr::Call(SqlFn::JsonQuote, vec![v]))),
            },
            t => as_json(v, &t),
        })
    }

    /// A value that a `WITH` made from a key of a JSON column, as JSON text: its carried
    /// `json_type` says which it was. Out of line, like [`Planner::json_equality`].
    #[inline(never)]
    fn carried_json(&mut self, e: &Expr) -> Result<Option<SExpr>, Error> {
        let (Some(kind), plain) = (self.json_kind(e)?, self.value(e)?) else {
            return Ok(None);
        };
        Ok(Some(json_of_kind(kind, plain)))
    }

    fn json(&mut self, e: &Expr) -> Result<SExpr, Error> {
        if let Some(j) = self.open_json(e)? {
            return Ok(j);
        }
        if let Expr::Param(n, _) = e {
            let p = self.bind(n, true);
            return Ok(SExpr::Call(SqlFn::Json, vec![p]));
        }
        let t = self.b.type_of(self.m, e);
        let s = match e {
            Expr::Var(v) if matches!(t, Type::Node | Type::Relationship) => self.output(*v)?,
            e => self.value(e)?,
        };
        Ok(as_json(s, &t))
    }

    /// A value of a map entry: as inside a list, with a date or datetime tagged with its type.
    fn entry(&mut self, e: &Expr) -> Result<SExpr, Error> {
        let t = self.b.type_of(self.m, e);
        if t.element().is_temporal() {
            return Err(self.refuse(
                "read.map_list",
                "return the list of dates or datetimes as a column of its own; inside a map only a single date or datetime keeps its type",
            ));
        }
        let s = self.json(e)?;
        Ok(match t {
            Type::Date | Type::DateTime | Type::LocalDateTime => tagged(s, &t),
            _ => s,
        })
    }

    /// [`Planner::value_of`], refused when the SQL of the statement's expressions grows too
    /// large. SQL names a compared or computed operand several times, so nesting such forms
    /// multiplies the text at each level (#1287).
    fn value(&mut self, e: &Expr) -> Result<SExpr, Error> {
        let before = self.expression_nodes;
        let mut out = self.value_of(e)?;
        // what the parts of `e` added gives way to what `out` holds of them; a long chain of
        // AND or OR copies nothing, and keeps the sum of its parts
        if !matches!(e, Expr::Binary(BinaryOp::And | BinaryOp::Or, ..)) {
            let total = before.saturating_add(nodes(&mut out));
            self.fits(total)?;
            self.expression_nodes = total;
        }
        Ok(out)
    }

    fn fits(&self, nodes: usize) -> Result<(), Error> {
        if nodes <= MAX_EXPRESSION_NODES {
            return Ok(());
        }
        Err(self.refuse(
            "read.expression_size",
            "nest fewer comparisons, calculations, and functions in one expression: compute the inner value in a WITH first",
        ))
    }

    fn value_of(&mut self, e: &Expr) -> Result<SExpr, Error> {
        Ok(match e {
            Expr::Unary(UnaryOp::Not, x) => {
                // a key under a NOT fixes nothing
                let seeded = self.key_seeded;
                let x = self.value(x)?;
                self.key_seeded = seeded;
                SExpr::Not(Box::new(x))
            }
            Expr::Unary(UnaryOp::Negate, x) => match &**x {
                // the literal -9223372036854775808 is one integer (the parser keeps a sign it can
                // fold), and its negation does not fit: the checked negation raises `long overflow`
                // at run time, as `0 - -9223372036854775808` does (#391)
                Expr::Int(n) => match n.checked_neg() {
                    Some(v) => SExpr::Int(v),
                    None => SExpr::Call(SqlFn::CheckedNeg, vec![SExpr::Int(*n)]),
                },
                _ if self.b.type_of(self.m, x) == Type::Float => {
                    SExpr::Neg(Box::new(self.value(x)?))
                }
                _ => {
                    let v = self.value(x)?;
                    let v = self.expect_kind(x, v, &["n"], "-x takes a number")?;
                    SExpr::Call(SqlFn::CheckedNeg, vec![v])
                }
            },
            Expr::Unary(UnaryOp::Plus, x) => self.value(x)?,
            Expr::Binary(op, a, b) => self.binary(*op, a, b)?,
            Expr::IsNull(neg, x) => SExpr::IsNull(*neg, Box::new(self.value(x)?)),
            Expr::Call(Func::CountMatches, found) => self.count_matches(&found[0])?,
            Expr::Call(Func::Coalesce, args) if self.b.is_open_key(self.m, e) => {
                let mut a = Vec::new();
                for x in args {
                    a.push(self.branch_value(x, true)?);
                }
                if a.len() == 1 {
                    a.remove(0)
                } else {
                    SExpr::Call(SqlFn::Coalesce, a)
                }
            }
            Expr::Call(f, args) => self.call(*f, args)?,
            Expr::Agg(a, distinct, arg) => {
                // Arguments of an aggregate still read the individual rows.
                let bindings = self.group_bindings.take();
                let value = self.aggregate(*a, *distinct, arg.as_deref())?;
                self.group_bindings = bindings;
                self.group_value(value)
            }
            Expr::Case(subject, branches, otherwise) => {
                let carried = self.b.is_open_key(self.m, e);
                self.case_expr(
                    |p, t| p.branch_value(t, carried),
                    subject.as_deref(),
                    branches,
                    otherwise.as_deref(),
                )?
            }
            _ => self.operand(e)?,
        })
    }

    /// The values that are not an operator or a call. They are apart from `value`, which calls
    /// itself once for each operator of a long expression, so that its stack frame stays small.
    fn operand(&mut self, e: &Expr) -> Result<SExpr, Error> {
        Ok(match e {
            Expr::Null => SExpr::Null,
            Expr::Bool(b) => SExpr::Bool(*b),
            Expr::Int(i) => SExpr::Int(*i),
            Expr::Float(f) => SExpr::Float(*f),
            Expr::Str(s) => SExpr::Str(s.clone()),
            Expr::List(xs) => {
                let mut a = Vec::new();
                for x in xs {
                    a.push(self.json(x)?);
                }
                SExpr::Call(SqlFn::JsonArray, a)
            }
            Expr::Map(es) => {
                let mut a = Vec::new();
                for (k, x) in es {
                    a.push(SExpr::Str(k.clone()));
                    a.push(self.entry(x)?);
                }
                SExpr::Call(SqlFn::JsonObject, a)
            }
            Expr::Param(n, _) => self.bind(n, false),
            Expr::Var(v) => self.layout(*v)?.id.clone(),
            Expr::Prop(v, name) => {
                self.no_point(*v, Some(name))?;
                let lay = self.layout(*v)?;
                lay.props
                    .iter()
                    .find(|(n, _)| n == name)
                    .map_or(SExpr::Null, |(_, e)| e.clone())
            }
            Expr::Field(..) | Expr::Index(..) => {
                let Some((base, path)) = self.entry_path(e)? else {
                    return Err(self.refuse(
                        "read.map_list",
                        "index with a literal integer or string, as in list[0]",
                    ));
                };
                let b = self.entry_base(&path, base)?;
                SExpr::Call(SqlFn::JsonGet, vec![b, SExpr::Str(path)])
            }
            Expr::Exists(paths, filter) => self.exists(paths, filter.as_deref())?,
            Expr::Quant(kind, v, list, predicate) => {
                let (list, alias, pred) = self.with_element(*v, list, |p| p.value(predicate))?;
                SExpr::Quant {
                    kind: *kind,
                    list: Box::new(list),
                    alias,
                    pred: Box::new(pred),
                }
            }
            Expr::Comprehension(v, list, predicate, item) => {
                let (list, alias, (pred, item)) = self.with_element(*v, list, |p| {
                    let pred = predicate.as_deref().map(|x| p.value(x)).transpose()?;
                    Ok((pred.map(Box::new), p.json(item)?))
                })?;
                SExpr::Comprehension {
                    list: Box::new(list),
                    alias,
                    pred,
                    item: Box::new(item),
                }
            }
            Expr::MapProjection(v, all, entries) => {
                let lay = self.layout(*v)?.clone();
                if *all {
                    self.no_point(*v, None)?;
                    self.one_temporal_type(*v)?;
                }
                let mut args = vec![if *all {
                    self.properties_json(*v, &lay, true)
                } else {
                    SExpr::Call(SqlFn::JsonObject, Vec::new())
                }];
                for (k, x) in entries {
                    args.push(SExpr::Str(key_path(k)));
                    args.push(self.entry(x)?);
                }
                let body = if args.len() == 1 {
                    args.remove(0)
                } else {
                    SExpr::Call(SqlFn::JsonSet, args)
                };
                null_if_absent(&lay.id, body)
            }
            Expr::Unary(..)
            | Expr::Binary(..)
            | Expr::IsNull(..)
            | Expr::Call(..)
            | Expr::Agg(..)
            | Expr::Case(..) => unreachable!("planned by `value`"),
        })
    }

    /// A comparison that orders: a column of numbers that holds text gives null, as Cypher does
    /// for a string against a number, where SQLite puts the text after every number (#316).
    fn binary(&mut self, op: BinaryOp, a: &Expr, b: &Expr) -> Result<SExpr, Error> {
        let plain = self.binary_plain(op, a, b)?;
        if !matches!(
            op,
            BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
        ) {
            return Ok(plain);
        }
        let plain = self.kinded_ordering(a, b, plain)?;
        let mut props = Vec::new();
        self.numeric_properties(a, &mut props);
        self.numeric_properties(b, &mut props);
        let mut guarded = plain;
        for property in props {
            let column = self.value(property)?;
            // A null side makes the ordering null by itself. Under `coalesce` or `CASE` a null
            // column gives another value, so there the guard lets null through.
            let number = if std::ptr::eq(property, a) || std::ptr::eq(property, b) {
                is_number(column)
            } else {
                let null = SExpr::IsNull(false, Box::new(column.clone()));
                SExpr::Binary(SqlOp::Or, Box::new(null), Box::new(is_number(column)))
            };
            guarded = SExpr::NumberGuard(Box::new(number), Box::new(guarded));
        }
        Ok(guarded)
    }

    /// `x IN b` for a list that is not written out. A list that is null (a missing key,
    /// `split(null)`, `labels()` of null) gives null, where the empty set of `json_each` would
    /// give false; a whole parameter that is null reads as one null element, which gives null
    /// already. Out of line, like [`Planner::json_equality`].
    #[inline(never)]
    fn member_of(
        &mut self,
        x: SExpr,
        (a, b): (&Expr, &Expr),
        keep: Option<&'static str>,
    ) -> Result<SExpr, Error> {
        let list = self.searched(b)?;
        let precision = self.precision(a)?;
        let list = self.beside_vector(precision.as_ref(), b, list);
        // a null list reads as the list `[null]`, which gives null for every `x`, where the
        // empty set of `json_each` would give false; the form stays `x IN (SELECT ... json_each)`
        // so that an index on `x` is searched (a CASE around it makes it a scan)
        let list = if matches!(b, Expr::Param(..)) {
            list
        } else {
            SExpr::Call(SqlFn::Coalesce, vec![list, SExpr::Str("[null]".into())])
        };
        Ok(SExpr::InList(Box::new(x), Box::new(list), keep))
    }

    /// The variable of `e` when it is a node or relationship that a pattern matched: its value
    /// is its key.
    fn matched(&self, e: &Expr) -> Option<VarId> {
        match e {
            Expr::Var(v)
                if matches!(
                    self.b.vars[*v].kind,
                    VarKind::Node { .. } | VarKind::Relationship { .. }
                ) =>
            {
                Some(*v)
            }
            _ => None,
        }
    }

    /// `a = b`, `a <> b`, and `a IN b` where one side is a node or relationship that a pattern
    /// matched and the other is one that a list, a `collect()`, or a `CASE` holds as a map of its
    /// properties. Two entities are the same when their label (or type) and key are, so the
    /// map is read for its label and key properties. `None` when neither side is a matched
    /// entity held beside such a map. An expression of unknown type beside a matched entity is
    /// refused: its key would be compared as the number or text it is.
    #[inline(never)]
    fn identity(&mut self, op: BinaryOp, a: &Expr, b: &Expr) -> Result<Option<SExpr>, Error> {
        let is_entity = |t: &Type| matches!(t, Type::Node | Type::Relationship);
        let (ta, tb) = (self.b.type_of(self.m, a), self.b.type_of(self.m, b));
        let fix = "compare ids or keys, as in id(q) IN collect(id(p)) or x.id = q.id";
        if op == BinaryOp::In {
            let Some(q) = self.matched(a) else {
                return Ok(None);
            };
            // A fixed path's list is guarded for OPTIONAL MATCH. Compare
            // the bound entities before converting them to property maps.
            if let Expr::Call(Func::PathList, args) = b {
                let (present, list) = (&args[0], &args[1]);
                return Ok(Some(SExpr::Case {
                    subject: None,
                    branches: vec![(self.value(present)?, self.binary_plain(op, a, list)?)],
                    otherwise: None,
                }));
            }
            if let Expr::List(items) = b {
                // A path may cross several tables with overlapping keys. A
                // multi-table binding already carries the table in its id.
                if let Some(vars) = items
                    .iter()
                    .map(|i| self.matched(i))
                    .collect::<Option<Vec<_>>>()
                    && vars.iter().any(|&v| self.sources(q) != self.sources(v))
                    && items.iter().all(|i| self.b.type_of(self.m, i) == ta)
                {
                    let keys = vars
                        .into_iter()
                        .map(|v| self.membership_id(v))
                        .collect::<Result<_, _>>()?;
                    return Ok(Some(SExpr::InValues(
                        Box::new(self.membership_id(q)?),
                        keys,
                    )));
                }
                // a list written out holds the variables themselves, compared by key
                if items
                    .iter()
                    .all(|i| self.matched(i).is_some() || !is_entity(&self.b.type_of(self.m, i)))
                {
                    return Ok(None);
                }
                let mut out: Option<SExpr> = None;
                let mut size = 0;
                for i in items {
                    let mut one = self.binary_plain(BinaryOp::Eq, a, i)?;
                    // each item names `a` again, so a long list multiplies it
                    size += nodes(&mut one);
                    self.fits(size)?;
                    out = Some(match out {
                        None => one,
                        Some(o) => SExpr::Binary(SqlOp::Or, Box::new(o), Box::new(one)),
                    });
                }
                return Ok(Some(out.unwrap_or(SExpr::Bool(false))));
            }
            match tb.element() {
                t if is_entity(&t) => {}
                Type::Any | Type::Json => return Err(self.refuse("read.where", fix)),
                _ => return Ok(None),
            }
            let list = self.list(b)?;
            self.quantifiers += 1;
            let alias = format!("q{}", self.quantifiers);
            let pred = self.same_entity(q, &col(&alias, "value"))?;
            return Ok(Some(SExpr::Quant {
                kind: crate::syntax::ast::QuantKind::Any,
                list: Box::new(list),
                alias,
                pred: Box::new(pred),
            }));
        }
        let (q, other, held) = match (self.matched(a), self.matched(b)) {
            (Some(q), None) => (q, b, &tb),
            (None, Some(q)) => (q, a, &ta),
            _ => return Ok(None),
        };
        match held {
            t if is_entity(t) => {}
            Type::Any | Type::Json => return Err(self.refuse("read.where", fix)),
            _ => return Ok(None),
        }
        let held = self.json(other)?;
        let same = self.same_entity(q, &held)?;
        Ok(Some(if op == BinaryOp::Eq {
            same
        } else {
            SExpr::Not(Box::new(same))
        }))
    }

    /// Whether the entity `held`, as the JSON map of its properties, is the one that the
    /// variable `q` matched: the same label or type, and the same key, read from the key
    /// properties. Null when either is null.
    fn same_entity(&mut self, q: VarId, held: &SExpr) -> Result<SExpr, Error> {
        let lay = self.layout(q)?.clone();
        let (tag, tag_key, keys) = match &self.b.vars[q].kind {
            VarKind::Node { labels } if labels.len() == 1 => {
                let n = &self.m.nodes[labels[0]];
                (
                    SExpr::Call(SqlFn::Json, vec![lay.label.clone()]),
                    crate::LABELS_KEY,
                    n.key
                        .iter()
                        .map(|k| {
                            n.properties
                                .iter()
                                .find(|p| &p.column == k)
                                .map(|p| p.name.clone())
                        })
                        .collect::<Option<Vec<String>>>(),
                )
            }
            VarKind::Relationship { sources, .. } if sources.len() == 1 => {
                let s = &self.m.relationships[sources[0]];
                let keys = match &s.origin {
                    RelationshipOrigin::Table { key, .. } => key
                        .iter()
                        .map(|k| {
                            s.properties
                                .iter()
                                .find(|p| &p.column == k)
                                .map(|p| p.name.clone())
                        })
                        .collect::<Option<Vec<String>>>(),
                    RelationshipOrigin::ForeignKey { .. } => None,
                };
                (lay.label.clone(), crate::TYPE_KEY, keys)
            }
            _ => {
                return Err(self.refuse(
                    "read.where",
                    "a node or relationship over several tables is compared by id(), as in id(q) IN collect(id(x))",
                ));
            }
        };
        let Some(keys) = keys.filter(|k| !k.is_empty()) else {
            return Err(self.refuse(
                "read.where",
                "this node or relationship is held without its key: compare id(), as in id(q) IN collect(id(x))",
            ));
        };
        let held_tag = SExpr::Call(
            if tag_key == crate::LABELS_KEY {
                SqlFn::JsonSub
            } else {
                SqlFn::JsonGet
            },
            vec![held.clone(), SExpr::Str(key_path(tag_key))],
        );
        let mut same = eq(held_tag, tag);
        for k in keys {
            let own = lay
                .props
                .iter()
                .find(|(n, _)| *n == k)
                .map_or(SExpr::Null, |(_, e)| e.clone());
            let theirs = SExpr::Call(SqlFn::JsonGet, vec![held.clone(), SExpr::Str(key_path(&k))]);
            same = SExpr::Binary(SqlOp::And, Box::new(same), Box::new(eq(theirs, own)));
        }
        Ok(SExpr::Case {
            subject: None,
            branches: vec![(
                SExpr::Binary(
                    SqlOp::Or,
                    Box::new(SExpr::IsNull(false, Box::new(held.clone()))),
                    Box::new(SExpr::IsNull(false, Box::new(lay.id))),
                ),
                SExpr::Null,
            )],
            otherwise: Some(Box::new(same)),
        })
    }

    /// `a IN b` where a value carries its JSON type: `a` does, or an element of the list `b`
    /// does. Each pair is compared as `=` compares it, and a list that is not written out is
    /// read by `any()`, which keeps each element's type from `json_each`.
    #[inline(never)]
    fn kinded_in(&mut self, a: &Expr, b: &Expr, x: &SExpr) -> Result<Option<SExpr>, Error> {
        let ka = self.json_kind(a)?;
        match b {
            Expr::List(items) => {
                let kinded_item = items.iter().any(|i| self.b.is_open_key(self.m, i));
                if ka.is_none() && !kinded_item {
                    return Ok(None);
                }
                if let Some(ka) = &ka
                    && let Some(found) = self.in_literals(ka, x, items)
                {
                    return Ok(Some(found));
                }
                let mut terms = Vec::new();
                let mut size = 0;
                for i in items {
                    let mut one = self.binary_plain(BinaryOp::Eq, a, i)?;
                    // each item names `a` again, so a long list multiplies it
                    size += nodes(&mut one);
                    self.fits(size)?;
                    terms.push(one);
                }
                Ok(Some(or(terms)))
            }
            _ => {
                let ka = match ka {
                    Some(ka) => ka,
                    // the elements of a property of mixed kinds are told apart by their class,
                    // as is a list or a map beside any value that carries its type: a text
                    // element is not the list that it spells. Other values keep the plain `IN`,
                    // which an index serves, and an aggregate stays in this `SELECT`
                    None if !crate::resolve::has_aggregate(a)
                        && self.b.is_open_key(self.m, b)
                        && match self.b.type_of(self.m, a) {
                            Type::List(_) | Type::Map => true,
                            Type::Boolean | Type::Integer | Type::Float | Type::String => {
                                matches!(b, Expr::Prop(..))
                            }
                            _ => false,
                        } =>
                    {
                        self.branch_kind(a)?
                    }
                    None => return Ok(None),
                };
                Ok(Some(self.kinded_member(ka, x, b)?))
            }
        }
    }

    /// `x IN [literals]` where `x` carries its JSON type `ka`: one `IN` for the literals of each
    /// class, so that a long list stays flat, or `None` when an item is not a number, a text, or null. A null `x`
    /// passes the test of the class, and stays null: a branch of a `CASE` may give a kind for it.
    fn in_literals(&mut self, ka: &SExpr, x: &SExpr, items: &[Expr]) -> Option<SExpr> {
        let mut classes: [(&str, Vec<SExpr>); 2] = [("n", Vec::new()), ("text", Vec::new())];
        let mut null = false;
        for item in items {
            match item {
                Expr::Null => null = true,
                Expr::Int(i) => classes[0].1.push(SExpr::Int(*i)),
                Expr::Float(f) => classes[0].1.push(SExpr::Float(*f)),
                Expr::Str(t) => classes[1].1.push(SExpr::Str(t.clone())),
                _ => return None,
            }
        }
        let mut terms: Vec<SExpr> = classes
            .into_iter()
            .filter(|(_, values)| !values.is_empty())
            .map(|(class, values)| {
                let same = eq(json_class(ka), SExpr::Str(class.into()));
                and(vec![
                    SExpr::InValues(Box::new(x.clone()), values),
                    or(vec![SExpr::IsNull(false, Box::new(x.clone())), same]),
                ])
            })
            .collect();
        if null {
            terms.push(SExpr::Null);
        }
        Some(or(terms))
    }

    /// Whether `x` is the element of `json_each` under `alias`: a list and a map as `=` compares
    /// them, and any other element as `otherwise` does.
    fn equals_element(x: &SExpr, alias: &str, otherwise: SExpr) -> SExpr {
        let (element, kind) = (col(alias, "value"), col(alias, "type"));
        let container = SExpr::InValues(
            Box::new(kind),
            vec![SExpr::Str("array".into()), SExpr::Str("object".into())],
        );
        SExpr::Case {
            subject: None,
            branches: vec![(
                container,
                SExpr::Call(SqlFn::JsonEqual, vec![x.clone(), element]),
            )],
            otherwise: Some(Box::new(otherwise)),
        }
    }

    /// `x IN b` where `x` carries its JSON type `ka`: an element of another class is not equal.
    #[inline(never)]
    fn kinded_member(&mut self, ka: SExpr, x: &SExpr, b: &Expr) -> Result<SExpr, Error> {
        let list = self.searched(b)?;
        self.quantifiers += 1;
        let alias = format!("q{}", self.quantifiers);
        let element = col(&alias, "value");
        let kind = col(&alias, "type");
        let null = SExpr::Binary(
            SqlOp::Or,
            Box::new(SExpr::IsNull(false, Box::new(x.clone()))),
            Box::new(SExpr::IsNull(false, Box::new(element.clone()))),
        );
        let pred = SExpr::Case {
            subject: None,
            branches: vec![
                (null, SExpr::Null),
                (
                    SExpr::Binary(
                        SqlOp::Ne,
                        Box::new(json_class(&ka)),
                        Box::new(json_class(&kind)),
                    ),
                    SExpr::Bool(false),
                ),
            ],
            otherwise: Some(Box::new(Self::equals_element(
                x,
                &alias,
                eq(x.clone(), element),
            ))),
        };
        Ok(SExpr::Quant {
            kind: crate::syntax::ast::QuantKind::Any,
            list: Box::new(list),
            alias,
            pred: Box::new(pred),
        })
    }

    /// An ordering where the class of a side (number, text, boolean) is not known when the query
    /// is compiled: a value of another class than the other side is not ordered against it, so
    /// the answer is null, where SQLite would put the text after every number (#1290). The class
    /// is read from the JSON type that travels with the value ([`Planner::json_kind`]), or from
    /// the stored type of the value itself. A comparison of two known types is left as it is.
    #[inline(never)]
    fn kinded_ordering(&mut self, a: &Expr, b: &Expr, plain: SExpr) -> Result<SExpr, Error> {
        let (ca, cb) = (self.class_of(a)?, self.class_of(b)?);
        let twice = (matches!(ca, Class::Stored), matches!(cb, Class::Stored));
        let stored = twice.0 || twice.1;
        let SExpr::Binary(op, x, y) = plain else {
            return Ok(plain);
        };
        // the test reads a stored side again
        let bind = costs_to_repeat([(&x, twice.0), (&y, twice.1)]);
        let alias = bind.then(|| self.name("o"));
        let (mut l, mut r) = (*x, *y);
        let mut bound = None;
        if let Some(alias) = &alias {
            bound = Some(vec![(l, "l".into()), (r, "r".into())]);
            (l, r) = (col(alias, "l"), col(alias, "r"));
        }
        let word = |w: &str| SExpr::Str(w.into());
        let guard = match (ca, cb) {
            (Class::Json(ka), Class::Json(kb)) => Some(eq(json_class(&ka), json_class(&kb))),
            (Class::Json(k), Class::Known(w)) | (Class::Known(w), Class::Json(k)) => {
                Some(eq(json_class(&k), word(w)))
            }
            // a boolean is stored as 0 or 1, so it passes as a number does
            (Class::Stored, Class::Known(w)) => Some(is_class(l.clone(), w)),
            (Class::Known(w), Class::Stored) => Some(is_class(r.clone(), w)),
            (Class::Stored, Class::Stored) => Some(eq(is_number(l.clone()), is_number(r.clone()))),
            (Class::Stored, Class::Json(k)) if self.is_column(a) => {
                Some(column_class(l.clone(), &k, None))
            }
            (Class::Json(k), Class::Stored) if self.is_column(b) => {
                Some(column_class(r.clone(), &k, None))
            }
            (Class::Stored, Class::Json(k)) => Some(same_class(l.clone(), &k)),
            (Class::Json(k), Class::Stored) => Some(same_class(r.clone(), &k)),
            _ => None,
        };
        // the copy that DuckDB reads cannot compare a number with a text to tell them apart
        if self.strict && stored && guard.is_some() {
            return Err(self.refuse("read.where", "order values of one type"));
        }
        let mut out = SExpr::Binary(op, Box::new(l), Box::new(r));
        if let Some(guard) = guard {
            out = SExpr::NumberGuard(Box::new(guard), Box::new(out));
        }
        let (Some(items), Some(alias)) = (bound, alias) else {
            return Ok(out);
        };
        let input = Plan::Project {
            input: Box::new(Plan::Unit),
            items,
            distinct: false,
        };
        Ok(SExpr::Scalar(Box::new(Plan::Project {
            input: Box::new(Plan::Derived {
                input: Box::new(input),
                alias,
            }),
            items: vec![(out, "result".into())],
            distinct: false,
        })))
    }

    /// What is known of the class of `e` for an ordering.
    fn class_of(&mut self, e: &Expr) -> Result<Class, Error> {
        if let Some(kind) = self.json_kind(e)? {
            return Ok(Class::Json(kind));
        }
        if let Expr::Call(Func::Id, args) = e
            && self.id_is_text(&args[0])
        {
            return Ok(Class::Known("text"));
        }
        Ok(match self.b.type_of(self.m, e) {
            Type::Integer | Type::Float => Class::Known("n"),
            Type::Boolean => Class::Known("b"),
            // a date is text in SQL, so a value of unknown type that is a number is not one
            Type::String | Type::Date | Type::DateTime | Type::LocalDateTime => {
                Class::Known("text")
            }
            Type::Any => Class::Stored,
            _ => Class::Other,
        })
    }

    /// The comparison of a key of a JSON column ([`Planner::json_kind`]) with a value, or `None`
    /// when neither side is one. Kept out of line: `binary` recurses once for each level of an
    /// expression, and this much code in its frame overflows the stack at the depth of #390.
    #[inline(never)]
    fn json_equality(
        op: BinaryOp,
        (ka, kb): (Option<SExpr>, Option<SExpr>),
        (ta, tb): (&Type, &Type),
        x: &SExpr,
        y: &SExpr,
    ) -> Option<SExpr> {
        let bin = |o: SqlOp, x: SExpr, y: SExpr| SExpr::Binary(o, Box::new(x), Box::new(y));
        {
            let words = |k: &SExpr, w: &[&str]| {
                SExpr::InValues(
                    Box::new(k.clone()),
                    w.iter().map(|w| SExpr::Str((*w).into())).collect(),
                )
            };
            let class = json_class;
            let (eq_op, ne_op) = (SqlOp::Eq, SqlOp::Ne);
            let cmp = if op == BinaryOp::Eq { eq_op } else { ne_op };
            let is_null = |e: &SExpr| SExpr::IsNull(false, Box::new(e.clone()));
            let not_null = |e: &SExpr| SExpr::IsNull(true, Box::new(e.clone()));
            if let (Some(ka), Some(kb)) = (&ka, &kb) {
                // two keys of JSON columns: a null stays null, a value of another kind differs
                let null = bin(SqlOp::Or, is_null(x), is_null(y));
                let differ = bin(SqlOp::Ne, class(ka), class(kb));
                let by_value = SExpr::Call(SqlFn::JsonEqual, vec![x.clone(), y.clone()]);
                let same = SExpr::Case {
                    subject: None,
                    branches: vec![(
                        words(ka, &["array", "object"]),
                        if op == BinaryOp::Eq {
                            by_value
                        } else {
                            SExpr::Not(Box::new(by_value))
                        },
                    )],
                    otherwise: Some(Box::new(bin(cmp, x.clone(), y.clone()))),
                };
                return Some(SExpr::Case {
                    subject: None,
                    branches: vec![
                        (null, SExpr::Null),
                        (differ, SExpr::Bool(op == BinaryOp::Ne)),
                    ],
                    otherwise: Some(Box::new(same)),
                });
            }
            for prop_first in [true, false] {
                let other_type = if prop_first { &tb } else { &ta };
                let Some(kind) = (if prop_first { ka.clone() } else { kb.clone() }) else {
                    continue;
                };
                let (px, ox) = if prop_first { (x, y) } else { (y, x) };
                match other_type {
                    Type::Boolean => {
                        let word = SExpr::Case {
                            subject: None,
                            branches: vec![
                                (is_null(ox), SExpr::Null),
                                (ox.clone(), SExpr::Str("true".into())),
                            ],
                            otherwise: Some(Box::new(SExpr::Str("false".into()))),
                        };
                        return Some(SExpr::Case {
                            subject: None,
                            branches: vec![(bin(SqlOp::Or, is_null(px), is_null(ox)), SExpr::Null)],
                            otherwise: Some(Box::new(bin(cmp, kind, word))),
                        });
                    }
                    // lists and maps are equal by value, whatever the order of the keys
                    Type::List(_) | Type::Map | Type::Json => {
                        let same = SExpr::Case {
                            subject: None,
                            branches: vec![
                                (
                                    words(&kind, &["array", "object"]),
                                    SExpr::Call(SqlFn::JsonEqual, vec![px.clone(), ox.clone()]),
                                ),
                                (bin(SqlOp::Or, is_null(px), is_null(ox)), SExpr::Null),
                            ],
                            otherwise: Some(Box::new(SExpr::Bool(false))),
                        };
                        return Some(if op == BinaryOp::Eq {
                            same
                        } else {
                            SExpr::Not(Box::new(same))
                        });
                    }
                    // the test is a conjunct beside the comparison, so that an index on the key
                    // still serves it
                    Type::Integer | Type::Float | Type::String => {
                        let own: &[&str] = match other_type {
                            Type::String => &["text"],
                            _ => &["integer", "real"],
                        };
                        let own = words(&kind, own);
                        return Some(if op == BinaryOp::Eq {
                            bin(
                                SqlOp::And,
                                bin(SqlOp::Eq, px.clone(), ox.clone()),
                                bin(SqlOp::Or, own, bin(SqlOp::Or, is_null(px), is_null(ox))),
                            )
                        } else {
                            bin(
                                SqlOp::Or,
                                bin(SqlOp::Ne, px.clone(), ox.clone()),
                                bin(
                                    SqlOp::And,
                                    SExpr::Not(Box::new(own)),
                                    bin(SqlOp::And, not_null(px), not_null(ox)),
                                ),
                            )
                        });
                    }
                    _ => {}
                }
            }
            None
        }
    }

    /// The value of a branch of `coalesce()` or `CASE`. Where the whole carries its JSON type, a
    /// whole column of JSON gives the value that its text holds, as the other branches do.
    fn branch_value(&mut self, e: &Expr, carried: bool) -> Result<SExpr, Error> {
        let v = self.value(e)?;
        let json = self.b.type_of(self.m, e) == Type::Json;
        if !carried || !json || self.b.is_open_key(self.m, e) {
            return Ok(v);
        }
        // text that is not JSON is the string that it is
        let valid = SExpr::Call(SqlFn::JsonValid, vec![v.clone()]);
        let read = SExpr::Call(SqlFn::JsonGet, vec![v.clone(), SExpr::Str("$".into())]);
        Ok(SExpr::Case {
            subject: None,
            branches: vec![(valid, read)],
            otherwise: Some(Box::new(v)),
        })
    }

    /// A `CASE`. Out of line, like [`Planner::json_equality`]: `value` recurses once for each level
    /// of an expression, and this much code in its frame overflows the stack at the depth of
    /// #390.
    #[inline(never)]
    fn case_expr(
        &mut self,
        branch: impl Fn(&mut Self, &Expr) -> Result<SExpr, Error>,
        subject: Option<&Expr>,
        branches: &[(Expr, Expr)],
        otherwise: Option<&Expr>,
    ) -> Result<SExpr, Error> {
        if let Some(s) = subject {
            self.compare(s)?;
            for (w, _) in branches {
                self.compare(w)?;
            }
        }
        let (subject, tests) = self.case_subject(subject, branches)?;
        let mut bs = Vec::new();
        let mut size: usize = 0;
        for (w, t) in branches {
            let mut test = self.case_test(&tests, w)?;
            // each WHEN can name the subject again
            size = size.saturating_add(nodes(&mut test));
            self.fits(size)?;
            bs.push((test, branch(self, t)?));
        }
        let otherwise = match otherwise {
            Some(o) => Some(Box::new(branch(self, o)?)),
            None => None,
        };
        Ok(tests.finish(SExpr::Case {
            subject,
            branches: bs,
            otherwise,
        }))
    }

    /// The subject of a `CASE`, if SQL compares it with each `WHEN`, and how [`Planner::case_test`] writes the `WHEN`s.
    fn case_subject<'e>(
        &mut self,
        subject: Option<&'e Expr>,
        branches: &[(Expr, Expr)],
    ) -> Result<(Option<Box<SExpr>>, CaseTests<'e>), Error> {
        let Some(s) = subject else {
            return Ok((None, CaseTests::Beside(None)));
        };
        let encoded = self.uses_case_keys(s, branches);
        if !encoded && self.json_kind(s)?.is_some() {
            return Ok((None, CaseTests::Equals(s)));
        }
        let mut read = Vec::new();
        for (w, _) in branches {
            if !(encoded && self.mixed_case_key(w)) && self.json_kind(w)?.is_some() {
                return Ok((None, CaseTests::Equals(s)));
            }
            read.push(self.precision(w)?);
        }
        let vector = self.precision(s)?;
        // A mixed result with an opaque storage class has no JSON key. Keep
        // its native comparison when a nested CASE can also return a blob.
        let opaque = self.b.type_of(self.m, s) == Type::Any && contains_case(s);
        if vector.is_none() && (encoded || !opaque && read.windows(2).any(|r| r[0] != r[1])) {
            // Writing a nested subject once per WHEN would double the SQL at each level.
            if encoded || contains_case(s) {
                return Ok((
                    None,
                    CaseTests::PerWhen {
                        subject: s,
                        value: if encoded {
                            self.case_key(s)?
                        } else {
                            self.value(s)?
                        },
                        encoded,
                        alias: self.name("case"),
                    },
                ));
            }
            return Ok((None, CaseTests::Equals(s)));
        }
        let vector = vector.or_else(|| read.into_iter().flatten().next());
        let x = self.value(s)?;
        let x = self.beside_vector(vector.as_ref(), s, x);
        Ok((Some(Box::new(x)), CaseTests::Beside(vector)))
    }

    fn case_test(&mut self, tests: &CaseTests<'_>, w: &Expr) -> Result<SExpr, Error> {
        match tests {
            CaseTests::Equals(s) => self.binary_plain(BinaryOp::Eq, s, w),
            CaseTests::Beside(t) => {
                let x = self.value(w)?;
                Ok(self.beside_vector(t.as_ref(), w, x))
            }
            CaseTests::PerWhen {
                subject,
                alias,
                encoded,
                ..
            } => {
                let precision = self.precision(w)?;
                let x = self.beside_vector(precision.as_ref(), subject, col(alias, "value"));
                let types = (self.b.type_of(self.m, subject), self.b.type_of(self.m, w));
                // A JSON column can also contain opaque bytes. Compare against
                // one candidate as in IN, retaining the native CASE distinction
                // between a stored blob and JSON text on either side.
                if precision.is_none()
                    && (types.0 == Type::Json && is_json_value(&types.1)
                        || types.1 == Type::Json
                            && (is_json_value(&types.0)
                                || *encoded && self.b.is_open_key(self.m, subject)))
                {
                    return Ok(SExpr::Call(
                        SqlFn::JsonInValues,
                        vec![x, SExpr::Null, SExpr::Int(1), self.value(w)?],
                    ));
                }
                if *encoded {
                    if precision.is_some() {
                        // beside_vector has already normalized the key. As in
                        // ordinary equality, compare it with the stored vector.
                        return Ok(eq(x, self.value(w)?));
                    }
                    if self.mixed_case_key(w) || self.case_scalar(w) || types.1 == Type::Map {
                        return Ok(SExpr::Call(SqlFn::JsonEqual, vec![x, self.case_key(w)?]));
                    }
                    // Reuse the bound key for both the kind and value checks of
                    // ordinary equality. Replanning the subject here would double
                    // the SQL at every level of a nested CASE.
                    let y = self.value(w)?;
                    let root = SExpr::Str("$".into());
                    let raw = SExpr::Call(SqlFn::JsonGet, vec![x.clone(), root.clone()]);
                    if self.b.is_open_key(self.m, subject) {
                        let kind = SExpr::Call(SqlFn::JsonType, vec![x, root]);
                        return Ok(Self::json_equality(
                            BinaryOp::Eq,
                            (Some(kind), None),
                            (&types.0, &types.1),
                            &raw,
                            &y,
                        )
                        .unwrap_or_else(|| eq(raw, y)));
                    }
                    return self.operator(BinaryOp::Eq, (subject, w), types, raw, y);
                }
                let y = self.value(w)?;
                self.operator(BinaryOp::Eq, (subject, w), types, x, y)
            }
        }
    }

    fn uses_case_keys(&self, subject: &Expr, branches: &[(Expr, Expr)]) -> bool {
        self.mixed_case_key(subject)
            || (self.case_scalar(subject)
                && (contains_case(subject) || branches.iter().any(|(w, _)| self.is_vector_prop(w)))
                && branches.iter().any(|(w, _)| self.mixed_case_key(w)))
    }

    fn case_scalar(&self, e: &Expr) -> bool {
        // SQLite affinity does not guarantee a storage class, even through
        // expressions such as substring(blob, ...). Only encode known values.
        if matches!(self.b.type_of(self.m, e), Type::Any) {
            return false;
        }
        let mut pending = vec![e];
        while let Some(value) = pending.pop() {
            if matches!(
                value,
                Expr::Str(_) | Expr::Bool(_) | Expr::Int(_) | Expr::Float(_)
            ) || matches!(self.b.type_of(self.m, value), Type::List(_))
            {
                continue;
            }
            let choices = crate::resolve::picked(value);
            if choices.is_empty() {
                return false;
            }
            pending.extend(choices);
        }
        true
    }

    // Keep the selected branch's kind inside the single value bound by PerWhen.
    // A computed text such as '[1]' must never become the list [1].
    fn case_key(&mut self, e: &Expr) -> Result<SExpr, Error> {
        match (self.b.type_of(self.m, e), e) {
            (Type::String, _) if !self.b.is_stored(self.m, e) => {
                Ok(SExpr::Call(SqlFn::JsonString, vec![self.value(e)?]))
            }
            // JsonBool renders its argument twice. Bind the subject once even
            // when the boolean is another nested CASE.
            (Type::Boolean, _) => Ok(SExpr::Case {
                subject: Some(Box::new(SExpr::Not(Box::new(self.value(e)?)))),
                branches: vec![
                    (SExpr::Int(0), SExpr::Str("true".into())),
                    (SExpr::Int(1), SExpr::Str("false".into())),
                ],
                otherwise: None,
            }),
            (Type::Any, Expr::Case(s, bs, o)) => {
                self.case_expr(Self::case_key, s.as_deref(), bs, o.as_deref())
            }
            (Type::Any, Expr::Call(Func::Coalesce, args)) => {
                let values = args
                    .iter()
                    .map(|a| self.case_key(a))
                    .collect::<Result<Vec<_>, _>>()?;
                if values.len() == 1 {
                    Ok(values.into_iter().next().unwrap())
                } else {
                    Ok(SExpr::Call(SqlFn::Coalesce, values))
                }
            }
            _ => self.value(e),
        }
    }

    // Only use the vector path when a branch is an indexed vector. Leave
    // unrelated combinations of open JSON, lists and scalars to json_kind.
    fn mixed_case_key(&self, e: &Expr) -> bool {
        if self.b.type_of(self.m, e) != Type::Any {
            return false;
        }
        let mut pending = vec![e];
        let mut vector = false;
        while let Some(branch) = pending.pop() {
            if self.is_vector_prop(branch) {
                vector = true;
                continue;
            }
            if self.case_scalar(branch) {
                continue;
            }
            let choices = crate::resolve::picked(branch);
            if choices.is_empty() {
                return false;
            }
            pending.extend(choices);
        }
        vector
    }

    /// `size()` of a value that carries its JSON type: the characters of a text, the elements of
    /// a list, the keys of a map.
    #[inline(never)]
    fn size_of_kinded(&mut self, e: &Expr) -> Result<SExpr, Error> {
        let Some(k) = self.json_kind(e)? else {
            return Ok(SExpr::Call(SqlFn::JsonLength, vec![self.unwound(e)?]));
        };
        let v = self.value(e)?;
        let word = |w: &str| SExpr::Str(w.into());
        Ok(SExpr::Case {
            subject: None,
            branches: vec![
                (
                    eq(k.clone(), word("text")),
                    SExpr::Call(SqlFn::Length, vec![v.clone()]),
                ),
                (
                    SExpr::InValues(Box::new(k.clone()), vec![word("array"), word("object")]),
                    SExpr::Call(SqlFn::JsonLength, vec![v]),
                ),
                (
                    SExpr::Binary(
                        SqlOp::Or,
                        Box::new(SExpr::IsNull(false, Box::new(k.clone()))),
                        Box::new(eq(k, word("null"))),
                    ),
                    SExpr::Null,
                ),
            ],
            otherwise: Some(Box::new(SExpr::Call(
                SqlFn::TypeFail,
                vec![word("size() takes a string or a list")],
            ))),
        })
    }

    /// An operand that carries its JSON type, read only when it is of a type its operator takes:
    /// any other raises Neo4j's `TypeError`, where SQLite would add a text as 0 or a boolean as 1.
    /// A string operator gives null for another type, as Neo4j does. Out of line, like
    /// [`Planner::json_equality`].
    #[inline(never)]
    fn expect_kind(
        &mut self,
        e: &Expr,
        v: SExpr,
        classes: &[&str],
        message: &str,
    ) -> Result<SExpr, Error> {
        if !self.b.is_open_key(self.m, e) {
            return Ok(v);
        }
        let Some(k) = self.json_kind(e)? else {
            return Ok(v);
        };
        let word = |w: &str| SExpr::Str(w.into());
        let mut words: Vec<SExpr> = classes.iter().map(|w| word(w)).collect();
        words.push(word("null"));
        // (a branch of a CASE gives the type of its column, also where the value is null)
        let ok = or(vec![
            SExpr::IsNull(false, Box::new(k.clone())),
            SExpr::IsNull(false, Box::new(v.clone())),
            SExpr::InValues(Box::new(json_class(&k)), words),
        ]);
        Ok(SExpr::Case {
            subject: None,
            branches: vec![(ok, v)],
            otherwise: Some(Box::new(SExpr::Call(SqlFn::TypeFail, vec![word(message)]))),
        })
    }

    /// A value that carries its JSON type, as the text `true` or `false` where it is a boolean.
    #[inline(never)]
    fn bool_text_of_kind(&mut self, e: &Expr, v: SExpr) -> Result<SExpr, Error> {
        if !self.b.is_open_key(self.m, e) {
            return Ok(v);
        }
        let Some(k) = self.json_kind(e)? else {
            return Ok(v);
        };
        Ok(SExpr::Case {
            subject: None,
            branches: vec![(
                eq(json_class(&k), SExpr::Str("b".into())),
                SExpr::Call(SqlFn::BoolText, vec![v.clone()]),
            )],
            otherwise: Some(Box::new(v)),
        })
    }

    #[inline(never)]
    fn gate_operands(
        &mut self,
        op: BinaryOp,
        a: &Expr,
        b: &Expr,
        x: SExpr,
        y: SExpr,
    ) -> Result<(SExpr, SExpr), Error> {
        use BinaryOp as B;
        match op {
            B::Subtract | B::Multiply | B::Divide | B::Modulo | B::Power => {
                let m = "-, *, /, % and ^ take numbers";
                let x = self.expect_kind(a, x, &["n"], m)?;
                let y = self.expect_kind(b, y, &["n"], m)?;
                Ok((x, y))
            }
            // a boolean is added to nothing; a text, a list, and a number may be
            B::Add => {
                // a node or relationship is added to a list only
                let plain = x.clone();
                let x = self.not_entity_beside(a, x, b, &y);
                let y = self.not_entity_beside(b, y, a, &plain);
                // next to a string, a boolean is written out as text: 'a' + true is 'atrue', however
                // the boolean is held
                let string = |p: &mut Self, e: &Expr| p.b.type_of(p.m, e) == Type::String;
                let (xs, ys) = (string(self, a), string(self, b));
                if xs || ys {
                    let x = if ys { self.bool_text_of_kind(a, x)? } else { x };
                    let y = if xs { self.bool_text_of_kind(b, y)? } else { y };
                    return Ok((x, y));
                }
                let m = "+ does not add a boolean to a number: write a text with toString(x) to join it";
                let c = ["n", "text", "array", "object"];
                // beside a boolean, only a list is added to (a text takes the boolean as text, which
                // this does not copy for a value that is not known to be one)
                let other_is_boolean =
                    |p: &mut Self, e: &Expr| p.b.type_of(p.m, e) == Type::Boolean;
                let cx: &[&str] = if other_is_boolean(self, b) {
                    &["array"]
                } else {
                    &c
                };
                let cy: &[&str] = if other_is_boolean(self, a) {
                    &["array"]
                } else {
                    &c
                };
                let x = self.expect_kind(a, x, cx, m)?;
                let y = self.expect_kind(b, y, cy, m)?;
                Ok((x, y))
            }
            B::StartsWith | B::EndsWith | B::Contains => {
                // another type than a text gives null
                let (mut x, mut y) = (x, y);
                for (e, v) in [(a, &mut x), (b, &mut y)] {
                    if self.b.is_open_key(self.m, e)
                        && let Some(k) = self.json_kind(e)?
                    {
                        let text = eq(json_class(&k), SExpr::Str("text".into()));
                        *v = SExpr::Case {
                            subject: None,
                            branches: vec![(text, v.clone())],
                            otherwise: Some(Box::new(SExpr::Null)),
                        };
                    }
                }
                Ok((x, y))
            }
            _ => Ok((x, y)),
        }
    }

    /// What one branch of a `CASE` or one argument of `coalesce` is, as a JSON type: its own
    /// type when the query gives one, else the type it carries.
    fn branch_kind(&mut self, e: &Expr) -> Result<SExpr, Error> {
        let word = |w: &str| SExpr::Str(w.into());
        if self.b.is_open_key(self.m, e) {
            return Ok(self.json_kind(e)?.unwrap_or_else(|| word("null")));
        }
        Ok(match self.b.type_of(self.m, e) {
            Type::Integer => word("integer"),
            Type::Float => word("real"),
            Type::String => word("text"),
            Type::Boolean => {
                let v = self.value(e)?;
                SExpr::Case {
                    subject: None,
                    branches: vec![
                        (SExpr::IsNull(false, Box::new(v.clone())), word("null")),
                        (v, word("true")),
                    ],
                    otherwise: Some(Box::new(word("false"))),
                }
            }
            t @ (Type::List(_) | Type::Map | Type::Json) => {
                let v = self.value(e)?;
                match t {
                    Type::Json => SExpr::Case {
                        subject: None,
                        branches: vec![
                            (
                                SExpr::Call(SqlFn::JsonValid, vec![v.clone()]),
                                SExpr::Call(SqlFn::JsonType, vec![v.clone()]),
                            ),
                            (SExpr::IsNull(false, Box::new(v)), word("null")),
                        ],
                        otherwise: Some(Box::new(word("text"))),
                    },
                    t => SExpr::Case {
                        subject: None,
                        branches: vec![(SExpr::IsNull(false, Box::new(v)), word("null"))],
                        otherwise: Some(Box::new(word(if t == Type::Map {
                            "object"
                        } else {
                            "array"
                        }))),
                    },
                }
            }
            _ => word("null"),
        })
    }

    /// The JSON type of a sort key that carries it, or of the result column that it names.
    fn ordering_kind(&mut self, e: &Expr) -> Result<Option<SExpr>, Error> {
        if let Expr::Var(v) = e
            && let Some((_, class)) = self
                .layout(*v)?
                .props
                .iter()
                .find(|(n, _)| n == RESULT_CLASS)
        {
            return Ok(Some(class.clone()));
        }
        if !self.b.is_open_key(self.m, e) {
            return Ok(None);
        }
        self.json_kind(e)
    }

    /// The kind that [`Planner::stored_kinds`] put beside the property `name`.
    fn stored_kind(&self, lay: &Layout, name: &str) -> SExpr {
        lay.props
            .iter()
            .find(|(n, _)| n.strip_prefix(OPEN_JSON_TYPE) == Some(name))
            .map_or(SExpr::Str("null".into()), |(_, e)| e.clone())
    }

    /// `json_type` of a value that carries it (out of a JSON column, a map, or a list), else
    /// `None`.
    fn json_kind(&mut self, e: &Expr) -> Result<Option<SExpr>, Error> {
        if let Expr::Var(v) = e {
            return Ok(self
                .layout(*v)?
                .props
                .iter()
                .find(|(n, _)| n == OPEN_JSON_TYPE)
                .map(|(_, e)| e.clone()));
        }
        match e {
            Expr::Agg(a @ (Agg::Min | Agg::Max), _, Some(x)) if self.b.is_open_key(self.m, e) => {
                return Ok(Some(self.kinded_extreme(*a, x)?.1));
            }
            Expr::Prop(v, name) if self.b.is_open_key(self.m, e) => {
                return Ok(Some(self.stored_kind(self.layout(*v)?, name)));
            }
            Expr::Call(Func::Head | Func::Last, _) if !self.b.is_open_key(self.m, e) => {}
            // a value out of a map or a list: the JSON type at its path
            Expr::Field(..) | Expr::Index(..) | Expr::Call(Func::Head | Func::Last, _) => {
                let Some((base, path)) = self.entry_path(e)? else {
                    return Ok(None);
                };
                let b = self.entry_base(&path, base)?;
                return Ok(Some(SExpr::Call(
                    SqlFn::JsonType,
                    vec![b, SExpr::Str(path)],
                )));
            }
            Expr::Case(subject, branches, otherwise) if self.b.is_open_key(self.m, e) => {
                let (subject, tests) = self.case_subject(subject.as_deref(), branches)?;
                let mut bs = Vec::new();
                for (w, t) in branches {
                    let k = self.branch_kind(t)?;
                    bs.push((self.case_test(&tests, w)?, k));
                }
                let otherwise = match otherwise {
                    Some(o) => self.branch_kind(o)?,
                    None => SExpr::Str("null".into()),
                };
                return Ok(Some(tests.finish(SExpr::Case {
                    subject,
                    branches: bs,
                    otherwise: Some(Box::new(otherwise)),
                })));
            }
            Expr::Call(Func::Coalesce, args) if self.b.is_open_key(self.m, e) => {
                let mut bs = Vec::new();
                // coalesce() in coalesce() picks the same value from all of them in one row, and
                // names each once: the kind and value of an inner one would name it twice
                // (one of whole columns of JSON only picks by their stored text, not by their
                // values, and stays as it is)
                let open = |c: &Expr| self.b.is_open_key(self.m, c);
                let args = coalesced(args, &open);
                for a in args {
                    let k = self.branch_kind(a)?;
                    let v = self.branch_value(a, true)?;
                    bs.push((SExpr::IsNull(true, Box::new(v)), k));
                }
                return Ok(Some(SExpr::Case {
                    subject: None,
                    branches: bs,
                    otherwise: Some(Box::new(SExpr::Str("null".into()))),
                }));
            }
            _ => {}
        }
        Ok(None)
    }

    fn binary_plain(&mut self, op: BinaryOp, a: &Expr, b: &Expr) -> Result<SExpr, Error> {
        use BinaryOp as B;
        let (ta, tb) = (self.b.type_of(self.m, a), self.b.type_of(self.m, b));
        if op == B::Eq && (self.fixes_key(a, b) || self.fixes_key(b, a)) {
            self.key_seeded = true;
        }
        if matches!(op, B::Eq | B::Ne | B::Lt | B::Le | B::Gt | B::Ge | B::In) {
            self.compare(a)?;
            self.compare(b)?;
        }
        if matches!(op, B::Eq | B::Ne | B::In)
            && let Some(e) = self.identity(op, a, b)?
        {
            return Ok(e);
        }
        if op == B::In {
            return self.in_test(a, b, &ta, &tb);
        }
        if let (B::Eq | B::Ne, Expr::Var(va), Expr::Var(vb)) = (op, a, b) {
            // ids of variables over different tables have different forms, and keys repeat
            // across tables, so only variables over the same tables compare by id
            let entity = |v: &VarId| !matches!(self.b.vars[*v].kind, VarKind::Value(_));
            if entity(va) && entity(vb) && self.sources(*va) != self.sources(*vb) {
                return Err(self.refuse(
                    "read.where",
                    "compare a key property of the two, as in a.id = b.id",
                ));
            }
        }
        // under an OR, a key fixes the rows only when each side fixes one (#951)
        let before = std::mem::take(&mut self.key_seeded);
        let x = self.value(a)?;
        let left = std::mem::take(&mut self.key_seeded);
        let y = self.value(b)?;
        let right = self.key_seeded;
        self.key_seeded = before
            || if matches!(op, B::Or | B::Xor) {
                left && right
            } else {
                left || right
            };
        let (x, y) = if matches!(op, B::Eq | B::Ne) {
            let (va, vb) = (self.precision(a)?, self.precision(b)?);
            (
                self.beside_vector(vb.as_ref(), a, x),
                self.beside_vector(va.as_ref(), b, y),
            )
        } else {
            (x, y)
        };
        self.operator(op, (a, b), (ta, tb), x, y)
    }

    /// Aggregates and ORDER BY references to the projection must stay in
    /// their SELECT. Moving either inside the subject binding changes scope.
    fn can_bind_membership(&self, a: &Expr, b: &Expr) -> bool {
        let mut pending = vec![a, b];
        while let Some(e) = pending.pop() {
            match e {
                Expr::Agg(..) => return false,
                Expr::Var(v)
                    if self
                        .cols
                        .get(v)
                        .is_some_and(|l| matches!(l.id, SExpr::Out(_))) =>
                {
                    return false;
                }
                _ => pending.extend(crate::resolve::children(e)),
            }
        }
        true
    }

    /// Compare different bindings in the same form that id() returns.
    fn membership_id(&self, v: VarId) -> Result<SExpr, Error> {
        Ok(self.canonical_id(v, self.layout(v)?))
    }

    /// `a IN b`.
    fn in_test(&mut self, a: &Expr, b: &Expr, ta: &Type, tb: &Type) -> Result<SExpr, Error> {
        // a whole column of JSON looked for in a stored list is read as the value it holds
        if !matches!(b, Expr::List(_))
            && *ta == Type::Json
            && !self.is_vector_prop(a)
            && !self.b.is_open_key(self.m, a)
            && !crate::resolve::has_aggregate(a)
            && !crate::resolve::has_aggregate(b)
            && (self.holds_stored(b) || tb.element() == Type::Json)
        {
            let kind = self.branch_kind(a)?;
            let x = self.branch_value(a, true)?;
            return self.kinded_member(kind, &x, b);
        }
        let x = self.value(a)?;
        if let Some(e) = self.kinded_in(a, b, &x)? {
            return Ok(e);
        }
        Ok(match b {
            Expr::List(items) => {
                // IN is = on each element: an element of a type that x never equals is
                // left out, as `=` answers false for it, where SQLite would convert '30' to
                // 30 for an INTEGER column or read true as 1 (#171). Where it is null, `=`
                // answers null, so that much of it stays
                // (x is read as each stored vector is that it is compared with: one IN for each type of them)
                let mut groups: Vec<(Option<Precision>, Vec<SExpr>)> = Vec::new();
                let mut json = Vec::new();
                let mut stored = false;
                let mut plain = Vec::new();
                let mut left_out = false;
                let mut nulls: Vec<SExpr> = Vec::new();
                let vector = self.precision(a)?;
                // a stored vector is a list, which no text, number, or boolean equals
                let no_list = ta.disjoint(&Type::List(Box::new(Type::Any)));
                let has_json = items
                    .iter()
                    .any(|i| is_json_value(&self.b.type_of(self.m, i)));
                for i in items {
                    let of = self.precision(i)?;
                    let ti = self.b.type_of(self.m, i);
                    if ta.disjoint(&ti) || no_list && of.is_some() {
                        left_out = true;
                        // what is written or passed is not null, or its type would be
                        let written = matches!(
                            i,
                            Expr::Int(_)
                                | Expr::Float(_)
                                | Expr::Str(_)
                                | Expr::Bool(_)
                                | Expr::List(_)
                                | Expr::Map(_)
                                | Expr::Param(..)
                        );
                        if !written {
                            nulls.push(SExpr::IsNull(false, Box::new(self.value(i)?)));
                        }
                        continue;
                    }
                    let y = self.value(i)?;
                    if vector.is_none() && of.is_none() && is_json_value(ta) {
                        if is_json_value(&ti) || ti == Type::Null && has_json {
                            stored |= !matches!(i, Expr::List(_) | Expr::Map(_) | Expr::Null);
                            json.push(json_operand(y, &ti, false));
                            continue;
                        }
                        // A nested list subject can contain another IN. Keep an
                        // bound ID or a scalar beside a computed JSON subject in the same test.
                        if matches!(ta, Type::List(_) | Type::Map)
                            && matches!(ti, Type::Any | Type::Null)
                            || *ta == Type::Json
                                && !matches!(
                                    x,
                                    SExpr::Column { .. } | SExpr::Exact(..) | SExpr::Out(_)
                                )
                        {
                            plain.push(y);
                            continue;
                        }
                    }
                    let y = self.beside_vector(vector.as_ref(), i, y);
                    let of = of.filter(|_| vector.is_none());
                    match groups.iter_mut().find(|(t, _)| *t == of) {
                        Some((_, vs)) => vs.push(y),
                        None => groups.push((of, vec![y])),
                    }
                }
                // The outer array has one argument per chunk. Even a caller that
                // raises the query byte limit must stay within SQLite's arity.
                if !json.is_empty() && (json.len() > JSON_IN_LIMIT || plain.len() > JSON_IN_LIMIT) {
                    return Err(
                        self.refuse("read.where", "split the written list into smaller lists")
                    );
                }
                let any_null = |nulls: Vec<SExpr>| SExpr::Case {
                    subject: None,
                    branches: nulls.into_iter().map(|n| (n, SExpr::Null)).collect(),
                    otherwise: Some(Box::new(SExpr::Bool(false))),
                };
                if groups.is_empty() && plain.is_empty() && json.is_empty() && left_out {
                    // no element can be x: null when x or one of them is null, else false
                    nulls.insert(0, SExpr::IsNull(false, Box::new(x)));
                    any_null(nulls)
                } else {
                    let nulls = (!nulls.is_empty()).then(|| any_null(nulls));
                    let binding = (*ta == Type::Json && !plain.is_empty() && !json.is_empty())
                        .then(|| self.name("membership"));
                    groups
                        .into_iter()
                        .map(|(t, vs)| {
                            let x = self.beside_vector(t.as_ref(), a, x.clone());
                            SExpr::InValues(Box::new(x), vs)
                        })
                        .chain((!plain.is_empty() || !json.is_empty()).then(|| {
                            if json.is_empty() {
                                SExpr::InValues(Box::new(x.clone()), plain)
                            } else if (stored || !plain.is_empty())
                                && json.len() + plain.len() + 3 <= JSON_IN_CHUNK
                                && (plain.is_empty()
                                    || *ta != Type::Json
                                    || self.can_bind_membership(a, b))
                            {
                                // SQLite limits each value separately. Combining large
                                // stored columns into one escaped array can exceed that limit.
                                let direct = |value: SExpr, raw: SExpr| {
                                    let mut args = vec![
                                        json_operand(value, ta, false),
                                        raw,
                                        SExpr::Int(json.len() as i64),
                                    ];
                                    args.extend(json);
                                    args.extend(plain);
                                    SExpr::Call(SqlFn::JsonInValues, args)
                                };
                                if let Some(alias) = binding {
                                    // Bind a computed subject once. A JSONB column needs
                                    // decoded text for JSON and its original bytes for SQL.
                                    let key = col(&alias, "value");
                                    SExpr::Scalar(Box::new(Plan::Project {
                                        input: Box::new(Plan::Derived {
                                            input: Box::new(Plan::Project {
                                                input: Box::new(Plan::Unit),
                                                items: vec![(x.clone(), "value".into())],
                                                distinct: false,
                                            }),
                                            alias,
                                        }),
                                        items: vec![(direct(key.clone(), key), "result".into())],
                                        distinct: false,
                                    }))
                                } else {
                                    direct(x.clone(), SExpr::Null)
                                }
                            } else {
                                json_in_values(
                                    json_operand(x.clone(), ta, !plain.is_empty()),
                                    json,
                                    plain,
                                )
                            }
                        }))
                        .chain(nulls)
                        .reduce(|o, one| SExpr::Binary(SqlOp::Or, Box::new(o), Box::new(one)))
                        .unwrap_or_else(|| SExpr::InValues(Box::new(x), Vec::new()))
                }
            }
            b if matches!(ta, Type::List(_) | Type::Map)
                && self.holds_stored(b)
                && !crate::resolve::has_aggregate(a)
                && !crate::resolve::has_aggregate(b) =>
            {
                let list = self.searched(b)?;
                let precision = self.precision(a)?;
                let list = self.beside_vector(precision.as_ref(), b, list);
                self.quantifiers += 1;
                let alias = format!("q{}", self.quantifiers);
                let element = col(&alias, "value");
                let null = SExpr::Binary(
                    SqlOp::Or,
                    Box::new(SExpr::IsNull(false, Box::new(x.clone()))),
                    Box::new(SExpr::IsNull(false, Box::new(element.clone()))),
                );
                SExpr::Quant {
                    kind: crate::syntax::ast::QuantKind::Any,
                    list: Box::new(list),
                    pred: Box::new(SExpr::Case {
                        subject: None,
                        branches: vec![(null, SExpr::Null)],
                        otherwise: Some(Box::new(Self::equals_element(
                            &x,
                            &alias,
                            SExpr::Bool(false),
                        ))),
                    }),
                    alias,
                }
            }
            b if !self.is_vector_prop(a)
                && is_json_value(ta)
                && (self.holds_stored(b) || is_json_value(&tb.element())) =>
            {
                let list = self.searched(b)?;
                let list = if self.holds_stored(b) {
                    // SQLite also reads JSONB and JSON5 from a stored column.
                    SExpr::Call(SqlFn::Json, vec![list])
                } else {
                    list
                };
                SExpr::Call(
                    SqlFn::JsonIn,
                    vec![json_operand(x, ta, false), list, SExpr::Null],
                )
            }
            b => {
                // the elements of another type than x cannot equal it (#166); nulls stay
                let te = tb.element();
                let keep = match ta {
                    // a date or a datetime is JSON text, as a string is: only a list of
                    // the same type can hold an equal element
                    Type::Date | Type::DateTime | Type::LocalDateTime if te != *ta => {
                        Some("'null'")
                    }
                    Type::String if te.is_temporal() => Some("'null'"),
                    Type::Integer | Type::Float if !matches!(te, Type::Integer | Type::Float) => {
                        Some("'integer', 'real', 'null'")
                    }
                    Type::String if te != Type::String => Some("'text', 'null'"),
                    Type::Boolean if te != Type::Boolean => Some("'true', 'false', 'null'"),
                    _ => None,
                };
                self.member_of(x, (a, b), keep)?
            }
        })
    }

    /// Whether `e` reads a column of a node or relationship itself, which no table declares as
    /// boolean.
    fn is_column(&self, e: &Expr) -> bool {
        matches!(e, Expr::Prop(v, name)
            if !matches!(self.b.vars[*v].kind, VarKind::Value(_))
                && !self.declares(*v, name, Type::Boolean))
    }

    /// Whether a table of `v` declares the property `name` as `t`.
    fn declares(&self, v: VarId, name: &str, t: Type) -> bool {
        self.source_properties(v)
            .iter()
            .any(|p| p.name == name && Type::of(p.value_type) == t)
    }

    /// Whether the value `e` is what its column stores: no column declared `JSON`, which may
    /// hold a string, is read into it. (A list column holds lists, and reads as it is stored.)
    fn reads_as_stored(&self, e: &Expr) -> bool {
        let other = |p: &crate::mapping::Property| p.value_type != crate::mapping::ValueType::Json;
        match e {
            Expr::Prop(v, name) => (self.source_properties(*v).into_iter())
                .filter(|p| p.name == *name)
                .all(other),
            // an alias does not say which tables it came from
            _ => (self.m.nodes.iter().flat_map(|n| &n.properties))
                .chain(self.m.relationships.iter().flat_map(|r| &r.properties))
                .all(other),
        }
    }

    /// A value that carries its JSON type beside a column with no declared type: such a column
    /// holds no boolean, so a carried `true` is not its 1. `None` for other operands.
    #[inline(never)]
    fn column_equality(
        &mut self,
        op: BinaryOp,
        (a, b): (&Expr, &Expr),
        (ta, tb): (&Type, &Type),
        x: &SExpr,
        y: &SExpr,
    ) -> Result<Option<SExpr>, Error> {
        let (kind, column) = match (self.json_kind(a)?, self.json_kind(b)?) {
            (Some(k), None) if *tb == Type::Any && self.is_column(b) => (k, y),
            (None, Some(k)) if *ta == Type::Any && self.is_column(a) => (k, x),
            _ => return Ok(None),
        };
        let bin = |o: SqlOp, x: SExpr, y: SExpr| SExpr::Binary(o, Box::new(x), Box::new(y));
        let null = |not: bool, e: &SExpr| SExpr::IsNull(not, Box::new(e.clone()));
        let own = column_class(column.clone(), &kind, Some(SExpr::Bool(false)));
        Ok(Some(if op == BinaryOp::Eq {
            let either = bin(SqlOp::Or, null(false, x), null(false, y));
            bin(
                SqlOp::And,
                bin(SqlOp::Eq, x.clone(), y.clone()),
                bin(SqlOp::Or, either, own),
            )
        } else {
            let both = bin(SqlOp::And, null(true, x), null(true, y));
            bin(
                SqlOp::Or,
                bin(SqlOp::Ne, x.clone(), y.clone()),
                bin(SqlOp::And, SExpr::Not(Box::new(own)), both),
            )
        }))
    }

    /// An operator over its two planned sides, apart from `binary_plain` for its stack frame (see
    /// `operand`).
    fn operator(
        &mut self,
        op: BinaryOp,
        (a, b): (&Expr, &Expr),
        (ta, tb): (Type, Type),
        x: SExpr,
        y: SExpr,
    ) -> Result<SExpr, Error> {
        use BinaryOp as B;
        let (x, y) = self.gate_operands(op, a, b, x, y)?;
        // a value that carries its JSON type beside a whole column of JSON, which is its stored
        // text: both are compared by their JSON values (#1034)
        if matches!(op, B::Eq | B::Ne) && !self.is_vector_prop(a) && !self.is_vector_prop(b) {
            let (oa, ob) = (self.b.is_open_key(self.m, a), self.b.is_open_key(self.m, b));
            if oa && tb == Type::Json || ob && ta == Type::Json {
                let x = if oa { self.json(a)? } else { x };
                let y = if ob { self.json(b)? } else { y };
                let same = SExpr::Call(SqlFn::JsonEqual, vec![x, y]);
                return Ok(if op == B::Eq {
                    same
                } else {
                    SExpr::Not(Box::new(same))
                });
            }
        }
        // two lists or two maps are equal element by element, a 1 and a 1.0 equal, a null element
        // making the answer null: the JSON texts are not compared
        if matches!(op, B::Eq | B::Ne)
            && is_json_value(&ta)
            && is_json_value(&tb)
            && !self.is_vector_prop(a)
            && !self.is_vector_prop(b)
        {
            let same = SExpr::Call(SqlFn::JsonEqual, vec![x, y]);
            return Ok(if op == B::Eq {
                same
            } else {
                SExpr::Not(Box::new(same))
            });
        }
        let bin = |o: SqlOp, x: SExpr, y: SExpr| SExpr::Binary(o, Box::new(x), Box::new(y));
        // a key of a JSON column holds true as a JSON true, which SQLite reads as 1: a number
        // never equals it, and a boolean equals only a boolean. The test is a conjunct beside
        // the comparison, so that an index on the key still serves it, and a null on either
        // side stays null.
        if matches!(op, B::Eq | B::Ne)
            && let Some(e) = self.column_equality(op, (a, b), (&ta, &tb), &x, &y)?
        {
            return Ok(e);
        }
        if matches!(op, B::Eq | B::Ne)
            && let Some(e) = Self::json_equality(
                op,
                (self.json_kind(a)?, self.json_kind(b)?),
                (&ta, &tb),
                &x,
                &y,
            )
        {
            return Ok(e);
        }
        Ok(match op {
            B::And => bin(SqlOp::And, x, y),
            B::Or => bin(SqlOp::Or, x, y),
            B::Xor => bin(SqlOp::Ne, x, y),
            B::Eq | B::Ne if ta.disjoint(&tb) => SExpr::Case {
                subject: None,
                branches: vec![(
                    bin(
                        SqlOp::Or,
                        SExpr::IsNull(false, Box::new(x)),
                        SExpr::IsNull(false, Box::new(y)),
                    ),
                    SExpr::Null,
                )],
                otherwise: Some(Box::new(SExpr::Bool(op == B::Ne))),
            },
            B::Eq => bin(SqlOp::Eq, x, y),
            B::Ne => bin(SqlOp::Ne, x, y),
            B::Lt => bin(SqlOp::Lt, x, y),
            B::Le => bin(SqlOp::Le, x, y),
            B::Gt => bin(SqlOp::Gt, x, y),
            B::Ge => bin(SqlOp::Ge, x, y),
            B::StartsWith => SExpr::Call(SqlFn::StartsWith, vec![x, y]),
            B::EndsWith => SExpr::Call(SqlFn::EndsWith, vec![x, y]),
            B::Contains => SExpr::Call(SqlFn::Contains, vec![x, y]),
            B::Add if ta == Type::String || tb == Type::String => {
                // a float joins as Java's text, as in Neo4j
                let text = |e: SExpr, t: &Type| match t {
                    Type::Float | Type::Any => SExpr::Call(SqlFn::CastText, vec![e]),
                    Type::Boolean => SExpr::Call(SqlFn::BoolText, vec![e]),
                    _ => e,
                };
                bin(SqlOp::Concat, text(x, &ta), text(y, &tb))
            }
            // SQLite turns an integer result that overflows into a float, where Neo4j raises,
            // and a float result that is NaN into null (#215): plain SQL only where a float
            // side and a literal rule both out
            B::Add | B::Subtract | B::Multiply
                if (ta != Type::Float && tb != Type::Float)
                    || !(rules_out_nan(op, a) || rules_out_nan(op, b)) =>
            {
                let f = match op {
                    B::Add => SqlFn::CheckedAdd,
                    B::Subtract => SqlFn::CheckedSub,
                    _ => SqlFn::CheckedMul,
                };
                SExpr::Call(f, vec![x, y])
            }
            B::Add => bin(SqlOp::Add, x, y),
            B::Subtract => bin(SqlOp::Sub, x, y),
            B::Multiply => bin(SqlOp::Mul, x, y),
            B::Divide if rules_out_nan(op, b) => bin(SqlOp::Div, x, y),
            B::Divide => SExpr::Call(SqlFn::CheckedDiv, vec![x, y]),
            B::Modulo => bin(SqlOp::Mod, x, y),
            B::Power => {
                // the resolver admits literal exponents 0 to 16 only; the result is a float
                let n = if let Expr::Int(n) = b { *n } else { 0 };
                if n == 0 {
                    // 1.0 for any number, and null for null
                    SExpr::Case {
                        subject: None,
                        branches: vec![(SExpr::IsNull(false, Box::new(x)), SExpr::Null)],
                        otherwise: Some(Box::new(SExpr::Float(1.0))),
                    }
                } else {
                    // one call that multiplies from the left, as a chain of `*` would: the base
                    // is written once, so the SQL of a chain of `^` grows with the chain and
                    // not with the product of its exponents (#390)
                    SExpr::Call(
                        SqlFn::Pow,
                        vec![SExpr::Call(SqlFn::CastReal, vec![x]), SExpr::Int(n)],
                    )
                }
            }
            B::In => unreachable!("handled above"),
        })
    }

    fn call(&mut self, f: Func, args: &[Expr]) -> Result<SExpr, Error> {
        let one = |f: SqlFn, this: &mut Self| -> Result<SExpr, Error> {
            Ok(SExpr::Call(f, vec![this.value(&args[0])?]))
        };
        let var = |this: &Self| -> Result<(VarId, Layout), Error> {
            match &args[0] {
                Expr::Var(v) => Ok((*v, this.layout(*v)?.clone())),
                _ => Err(this.refuse(
                    "read.functions.graph",
                    "pass a node or relationship variable",
                )),
            }
        };
        Ok(match f {
            Func::CountMatches => unreachable!("planned by `count_matches`"),
            Func::Truth => {
                let v = self.value(&args[0])?;
                let message = "WHERE, CASE WHEN, AND, OR, XOR, and NOT take a boolean";
                self.expect_kind(&args[0], v, &["b"], message)?
            }
            Func::PathList => SExpr::Case {
                subject: None,
                branches: vec![(self.value(&args[0])?, self.value(&args[1])?)],
                otherwise: None,
            },
            Func::Coalesce => {
                let mut a = Vec::new();
                for x in args {
                    a.push(self.value(x)?);
                }
                if a.len() == 1 {
                    a.remove(0)
                } else {
                    SExpr::Call(SqlFn::Coalesce, a)
                }
            }
            Func::ToLower | Func::ToUpper | Func::Trim | Func::LTrim | Func::RTrim => {
                let (f, message) = match f {
                    Func::ToLower => (SqlFn::Lower, "toLower() takes a string"),
                    Func::ToUpper => (SqlFn::Upper, "toUpper() takes a string"),
                    Func::Trim => (SqlFn::Trim, "trim() takes a string"),
                    Func::LTrim => (SqlFn::LTrim, "ltrim() takes a string"),
                    _ => (SqlFn::RTrim, "rtrim() takes a string"),
                };
                let v = self.value(&args[0])?;
                SExpr::Call(f, vec![self.not_entity(&args[0], v, message)])
            }
            Func::Abs => one(SqlFn::Abs, self)?,
            Func::ToInteger | Func::ToFloat => {
                // a text is read as Neo4j reads it (`humemdb_to_integer`), not as SQLite's CAST
                let (cast, text) = if f == Func::ToInteger {
                    (SqlFn::CastInteger, SqlFn::ToInteger)
                } else {
                    (SqlFn::CastReal, SqlFn::ToFloat)
                };
                let v = self.value(&args[0])?;
                if self.b.type_of(self.m, &args[0]) == Type::String {
                    return Ok(SExpr::Call(text, vec![v]));
                }
                if let Some(k) = self
                    .b
                    .is_open_key(self.m, &args[0])
                    .then(|| self.json_kind(&args[0]))
                    .transpose()?
                    .flatten()
                {
                    // a text that is no number is null in Cypher and 0 for SQLite's CAST
                    let word = |w: &str| SExpr::Str(w.into());
                    let number = SExpr::Binary(
                        SqlOp::Or,
                        Box::new(SExpr::IsNull(false, Box::new(k.clone()))),
                        Box::new(SExpr::InValues(
                            Box::new(json_class(&k)),
                            // a boolean is an integer for toInteger() and no float for toFloat()
                            if f == Func::ToInteger {
                                vec![word("n"), word("b"), word("null")]
                            } else {
                                vec![word("n"), word("null")]
                            },
                        )),
                    );
                    SExpr::Case {
                        subject: None,
                        branches: vec![
                            (number, SExpr::Call(cast, vec![v.clone()])),
                            (
                                eq(json_class(&k), word("text")),
                                SExpr::Call(text, vec![v.clone()]),
                            ),
                        ],
                        otherwise: Some(Box::new(SExpr::Call(
                            SqlFn::TypeFail,
                            vec![word(
                                "toInteger() and toFloat() take a number, a boolean, or a string",
                            )],
                        ))),
                    }
                } else if self.b.type_of(self.m, &args[0]) == Type::Any {
                    // such as what min() picks from a mixed list: it may be a text
                    SExpr::Call(text, vec![v])
                } else {
                    SExpr::Call(cast, vec![v])
                }
            }
            Func::ToString if self.b.type_of(self.m, &args[0]) == Type::Boolean => {
                one(SqlFn::BoolText, self)?
            }
            // a boolean that carries its type is `true` or `false`, not 1 or 0 (the test names
            // the value again, so not around another toString(): nested calls would double the
            // text at each level)
            Func::ToString => {
                let v = self.value(&args[0])?;
                let mut v = self.not_entity(
                    &args[0],
                    v,
                    "toString() does not take a node or a relationship",
                );
                if !holds_to_string(&args[0]) {
                    v = self.bool_text_of_kind(&args[0], v)?;
                }
                SExpr::Call(SqlFn::CastText, vec![v])
            }
            Func::Size if self.b.type_of(self.m, &args[0]) == Type::String => {
                // length() stops at a NUL character: a text that is written in the statement or
                // sent as a parameter is counted with each NUL read as another character
                if matches!(&args[0], Expr::Str(_) | Expr::Param(..)) {
                    SExpr::Call(SqlFn::TextLength, vec![self.value(&args[0])?])
                } else {
                    one(SqlFn::Length, self)?
                }
            }
            Func::Size
                if self.b.is_stored(self.m, &args[0])
                    && (self.holds_stored(&args[0]) || self.b.is_open_key(self.m, &args[0])) =>
            {
                self.size_of_stored(&args[0])?
            }
            Func::Size if self.b.is_open_key(self.m, &args[0]) => self.size_of_kinded(&args[0])?,
            Func::Size => SExpr::Call(SqlFn::JsonLength, vec![self.unwound(&args[0])?]),
            Func::Head | Func::Last => SExpr::Call(
                SqlFn::JsonGet,
                vec![self.container(&args[0])?, SExpr::Str(end_path(f).into())],
            ),
            Func::Labels | Func::Type => match &args[0] {
                Expr::Var(v) if !matches!(self.b.vars[*v].kind, VarKind::Value(_)) => {
                    let (_, lay) = var(self)?;
                    if f == Func::Type {
                        lay.label
                    } else {
                        let labels = SExpr::Call(SqlFn::Json, vec![lay.label.clone()]);
                        null_if_absent(&lay.id, labels)
                    }
                }
                item => self.item_tag(f, item)?,
            },
            Func::Id => {
                let (v, lay) = var(self)?;
                self.canonical_id(v, &lay)
            }
            Func::VectorCosine | Func::VectorEuclidean => {
                let f = if f == Func::VectorCosine {
                    SqlFn::VectorCosine
                } else {
                    SqlFn::VectorEuclidean
                };
                SExpr::Call(f, vec![self.list(&args[0])?, self.list(&args[1])?])
            }
            Func::Vector => {
                let dimension = match &args[1] {
                    Expr::Int(d) => *d,
                    _ => unreachable!("the resolver keeps an integer literal"),
                };
                let value = match &args[0] {
                    // a list parameter that is packed whole may be sent as the blob (#490)
                    Expr::Param(n, _) => {
                        let at = self.binds.len();
                        let e = self.bind(n, true);
                        self.binds[at].vector = Some(Some(dimension));
                        e
                    }
                    other => self.list(other)?,
                };
                pack(
                    value,
                    Packed {
                        dimensions: Some(dimension),
                        vector_type: VectorType::Float32,
                    },
                )
            }
            Func::To(to) => SExpr::Call(
                match (to, &args[0]) {
                    (Form::Date, Expr::Prop(..)) => SqlFn::DateOfColumn,
                    _ => SqlFn::DatePart,
                },
                vec![
                    self.value(&args[0])?,
                    SExpr::Str(
                        match to {
                            Form::Date => "date",
                            Form::DateTime => "datetime",
                            Form::LocalDateTime => "localdatetime",
                        }
                        .into(),
                    ),
                ],
            ),
            Func::FromEpoch => {
                let value = self.value(&args[0])?;
                let m = "datetime() takes an integer of epochMillis or epochSeconds";
                let value = self.expect_kind(&args[0], value, &["n"], m)?;
                SExpr::Call(SqlFn::FromEpoch, vec![value, self.value(&args[1])?])
            }
            Func::Shift | Func::DurationPart | Func::DatePart => {
                let f = match f {
                    Func::Shift => SqlFn::Shift,
                    Func::DurationPart => SqlFn::DurationPart,
                    _ => SqlFn::DatePart,
                };
                let mut values = Vec::with_capacity(args.len());
                for (i, a) in args.iter().enumerate() {
                    let mut v = self.value(a)?;
                    if f == SqlFn::Shift && i >= 2 {
                        let m = "a unit of a duration takes a whole number";
                        v = self.expect_kind(a, v, &["n"], m)?;
                    }
                    values.push(v);
                }
                SExpr::Call(f, values)
            }
            Func::Floor => one(SqlFn::Floor, self)?,
            Func::Round => one(SqlFn::Round, self)?,
            Func::Substring => {
                // the resolver admits literal integers of 0 or more only
                let mut a = vec![self.value(&args[0])?];
                for (i, x) in args[1..].iter().enumerate() {
                    let Expr::Int(n) = x else {
                        unreachable!("checked by the resolver")
                    };
                    // the 1-based start of substr; the largest integer is past the end of any text, and
                    // saturating keeps it there instead of wrapping to a start from the end (#394)
                    a.push(SExpr::Int(if i == 0 { n.saturating_add(1) } else { *n }));
                }
                SExpr::Call(SqlFn::Substr, a)
            }
            Func::Replace => {
                let a = vec![
                    self.value(&args[0])?,
                    self.value(&args[1])?,
                    self.value(&args[2])?,
                ];
                SExpr::Call(SqlFn::Replace, a)
            }
            Func::Split => {
                let a = vec![self.value(&args[0])?, self.value(&args[1])?];
                SExpr::Call(SqlFn::Split, a)
            }
            Func::Keys => match &args[0] {
                Expr::Null => SExpr::Null,
                Expr::Var(v) if !matches!(self.b.vars[*v].kind, VarKind::Value(_)) => {
                    let (v, lay) = var(self)?;
                    self.no_point(v, None)?;
                    null_if_absent(
                        &lay.id,
                        SExpr::Call(SqlFn::Keys, vec![self.properties_json(v, &lay, false)]),
                    )
                }
                x => SExpr::Call(SqlFn::Keys, vec![self.list(x)?]),
            },
            Func::Properties => {
                let (v, lay) = var(self)?;
                self.no_point(v, None)?;
                self.one_temporal_type(v)?;
                null_if_absent(&lay.id, self.properties_json(v, &lay, true))
            }
            // the arguments as one list, which keeps the type of each
            Func::Apoc(f) => {
                // toSet() tells values apart by their text, as DISTINCT does
                if f == Apoc::ToSet {
                    self.compare(&args[0])?;
                }
                // a property that is removed by name is left out of the node's JSON, which
                // holds no bytes
                let removed: Vec<String> = match (f, args.get(1)) {
                    (Apoc::RemoveKeys | Apoc::Clean, Some(Expr::List(xs))) => xs
                        .iter()
                        .filter_map(|x| match x {
                            Expr::Str(s) => Some(s.clone()),
                            _ => None,
                        })
                        .collect(),
                    _ => Vec::new(),
                };
                let mut list = Vec::new();
                for (i, x) in args.iter().enumerate() {
                    if i == 0 && matches!(x, Expr::Call(Func::Properties, _)) {
                        self.left_out.clone_from(&removed);
                    }
                    let json = self.json(x);
                    self.left_out.clear();
                    list.push(json?);
                }
                let args = SExpr::Call(SqlFn::JsonArray, list);
                SExpr::Call(SqlFn::Registered(f.sql_name()), vec![args])
            }
        })
    }

    /// Whether `p` is the key of a node and `c` a constant or a parameter.
    fn fixes_key(&self, p: &Expr, c: &Expr) -> bool {
        matches!((p, c), (Expr::Prop(v, name), Expr::Param(..) | Expr::Int(_) | Expr::Str(_))
            if self.b.holds_key(self.m, *v, name))
    }

    /// Whether `e` is a number that is read from a column of numbers (#316). SQLite lets such a
    /// column hold text, which it orders after every number and adds up as 0, where Cypher orders
    /// it before the numbers, gives null for a comparison with a number, and raises in a sum.
    fn reads_numeric_column(&self, e: &Expr) -> bool {
        // a value that went through WITH may come from such a column, so its stored type is
        // tested too; that changes nothing for a number that SQLite computed
        matches!(self.b.type_of(self.m, e), Type::Integer | Type::Float) && self.reads_column(e)
    }

    /// Whether `sum()` and `avg()` test that each value of `e` is a number: a column of numbers
    /// that may hold text, or a column of JSON, which holds lists and maps as text (#1026).
    fn sums_stored_values(&self, e: &Expr) -> bool {
        self.reads_numeric_column(e)
            || (!self.strict
                && self.b.type_of(self.m, e) == Type::Json
                && self.reads_json_column(e))
    }

    /// Whether `e` reads a whole column of JSON, itself or through a `WITH`.
    fn reads_json_column(&self, e: &Expr) -> bool {
        match e {
            Expr::Prop(..) => self.b.type_of(self.m, e) == Type::Json,
            Expr::Var(v) => self.json_values.contains(v),
            // what a pattern reads is read inside it, and its answer is a boolean or a count
            Expr::Exists(..) => false,
            _ => crate::resolve::children(e)
                .into_iter()
                .any(|x| self.reads_json_column(x)),
        }
    }

    /// Whether `e` reads a column, or a value that went through WITH, that may hold text.
    fn reads_column(&self, e: &Expr) -> bool {
        // what a pattern reads is read inside it, and its answer is a boolean or a count
        !matches!(e, Expr::Exists(..))
            && (self.may_hold_text(e)
                || crate::resolve::children(e)
                    .into_iter()
                    .any(|x| self.reads_column(x)))
    }

    /// A property of a column that can hold text, or a value variable that may come from one.
    fn may_hold_text(&self, e: &Expr) -> bool {
        match e {
            Expr::Prop(v, name) => !self.strict && !self.b.holds_only_numbers(self.m, *v, name),
            Expr::Var(v) => !self.sure_numbers.contains(v),
            _ => false,
        }
    }

    /// The properties that `e` reads from columns of numbers.
    fn numeric_properties<'e>(&self, e: &'e Expr, out: &mut Vec<&'e Expr>) {
        // A date part is an integer or null. A known literal field at a list end
        // also cannot depend on numeric columns in the discarded elements.
        if matches!(e, Expr::Call(Func::DatePart, _))
            || matches!(e, Expr::Field(base, _) if matches!(base.as_ref(), Expr::Call(Func::Head | Func::Last, _)) && self.b.type_of(self.m, e) != Type::Any)
        {
            return;
        }
        // inside a pattern the variables have columns there only
        if matches!(e, Expr::Exists(..)) {
            return;
        }
        // Path lengths are integer hop counts or NULL. A column guard on
        // a missing path would also null out the caller's COALESCE default.
        let value = matches!(e, Expr::Var(v) if !self.b.vars[*v].path
            && matches!(self.b.vars[*v].kind, VarKind::Value(_)));
        // the variable of a list inside `e` has no columns outside its brackets
        let bound = !matches!(e, Expr::Var(v) if !self.cols.contains_key(v));
        if bound
            && (matches!(e, Expr::Prop(..)) || value)
            && self.may_hold_text(e)
            && matches!(self.b.type_of(self.m, e), Type::Integer | Type::Float)
        {
            out.push(e);
        }
        let inside = match e {
            // what a CASE tests is not its value; an ordering in the test has its own guard
            Expr::Case(_, branches, otherwise) => branches
                .iter()
                .map(|(_, then)| then)
                .chain(otherwise.as_deref())
                .collect(),
            _ => crate::resolve::children(e),
        };
        for x in inside {
            self.numeric_properties(x, out);
        }
    }

    fn aggregate(&mut self, a: Agg, distinct: bool, arg: Option<&Expr>) -> Result<SExpr, Error> {
        let agg = |func: SqlAgg, arg: Option<SExpr>, filter: Option<SExpr>| SExpr::Agg {
            func,
            distinct,
            arg: arg.map(Box::new),
            filter: filter.map(Box::new),
        };
        let Some(x) = arg else {
            return Ok(agg(SqlAgg::Count, None, None));
        };
        if distinct || matches!(a, Agg::Min | Agg::Max) {
            self.compare(x)?;
        }
        if matches!(a, Agg::Min | Agg::Max) && self.b.is_open_key(self.m, x) {
            return Ok(self.kinded_extreme(a, x)?.0);
        }
        // integers never add up to NaN or an infinity
        let integers = self.b.type_of(self.m, x) == Type::Integer;
        Ok(match a {
            // DISTINCT tells true from 1, and a list from its text
            Agg::Count => {
                let mut v = self.value(x)?;
                if distinct
                    && self.b.is_open_key(self.m, x)
                    && let Some(carried) = self.carried_json(x)?
                {
                    // a null is not counted, though the JSON of its text is `null`
                    v = SExpr::Case {
                        subject: None,
                        branches: vec![(SExpr::IsNull(false, Box::new(v)), SExpr::Null)],
                        otherwise: Some(Box::new(carried)),
                    };
                }
                agg(SqlAgg::Count, Some(v), None)
            }
            // sum() of no rows is 0 in Cypher and null in SQL, and so is a sum that is NaN
            Agg::Sum => {
                let v = self.value(x)?;
                let v = self.expect_kind(x, v, &["n"], "sum() and avg() take numbers")?;
                let v = if self.sums_stored_values(x) {
                    SExpr::Call(SqlFn::NumberOnly, vec![v])
                } else {
                    v
                };
                let mut terms = vec![agg(SqlAgg::Sum, Some(v.clone()), None)];
                if !integers {
                    let n = agg(SqlAgg::Count, Some(v), None);
                    terms.push(SExpr::Call(SqlFn::SumNan, vec![n]));
                }
                terms.push(SExpr::Int(0));
                SExpr::Call(SqlFn::Coalesce, terms)
            }
            Agg::Avg => {
                let v = self.value(x)?;
                let v = self.expect_kind(x, v, &["n"], "sum() and avg() take numbers")?;
                let v = if self.sums_stored_values(x) {
                    SExpr::Call(SqlFn::NumberOnly, vec![v])
                } else {
                    v
                };
                let mean = agg(SqlAgg::Avg, Some(v.clone()), None);
                if integers {
                    mean
                } else {
                    let n = agg(SqlAgg::Count, Some(v), None);
                    SExpr::Call(SqlFn::CheckedAvg, vec![mean, n])
                }
            }
            // strings are lower than numbers in Cypher and higher in SQLite: min() is the lowest
            // string when there is one, and max() the highest value that is not a string
            Agg::Min | Agg::Max
                if matches!(self.b.type_of(self.m, x), Type::Any | Type::Json)
                    || self.reads_numeric_column(x) =>
            {
                let v = self.value(x)?;
                let text = SExpr::Binary(
                    SqlOp::Eq,
                    Box::new(SExpr::Call(SqlFn::TypeOf, vec![v.clone()])),
                    Box::new(SExpr::Str("text".into())),
                );
                let (f, filter) = match a {
                    Agg::Min => (SqlAgg::Min, text),
                    _ => (SqlAgg::Max, SExpr::Not(Box::new(text))),
                };
                SExpr::Call(
                    SqlFn::Coalesce,
                    vec![agg(f, Some(v.clone()), Some(filter)), agg(f, Some(v), None)],
                )
            }
            Agg::Min => agg(SqlAgg::Min, Some(self.value(x)?), None),
            Agg::Max => agg(SqlAgg::Max, Some(self.value(x)?), None),
            Agg::Collect => {
                // collect() leaves out nulls
                let v = self.value(x)?;
                // DISTINCT compares what is collected: of an entry of a map or a list, a
                // number as a number (1 and 1.0 are one), not its JSON text
                let j = match x {
                    Expr::Field(..) | Expr::Index(..) | Expr::Case(..) | Expr::Call(..)
                        if distinct && self.b.is_open_key(self.m, x) =>
                    {
                        match self.carried_json(x)? {
                            Some(j) => j,
                            None => self.json(x)?,
                        }
                    }
                    _ => self.json(x)?,
                };
                agg(
                    SqlAgg::JsonArray,
                    Some(j),
                    Some(SExpr::IsNull(true, Box::new(v))),
                )
            }
        })
    }

    /// `min()` or `max()` of values that carry their JSON type, and the type of the one it gives:
    /// in Cypher's order maps are lowest, then lists, strings, booleans, and numbers, where SQL
    /// would put true among the numbers and text above them. One aggregate takes each type, and
    /// the first that found a value gives the result.
    #[inline(never)]
    fn kinded_extreme(&mut self, a: Agg, x: &Expr) -> Result<(SExpr, SExpr), Error> {
        let v = self.value(x)?;
        let Some(k) = self.json_kind(x)? else {
            let func = if a == Agg::Min {
                SqlAgg::Min
            } else {
                SqlAgg::Max
            };
            let plain = SExpr::Agg {
                func,
                distinct: false,
                arg: Some(Box::new(v)),
                filter: None,
            };
            return Ok((plain, SExpr::Str("null".into())));
        };
        let word = |w: &str| SExpr::Str(w.into());
        let func = if a == Agg::Min {
            SqlAgg::Min
        } else {
            SqlAgg::Max
        };
        let mut classes = ["object", "array", "text", "b", "n"];
        if a == Agg::Max {
            classes.reverse();
        }
        let mut values = Vec::new();
        let mut kinds = Vec::new();
        for class in classes {
            let of_class = SExpr::Binary(
                SqlOp::And,
                Box::new(eq(json_class(&k), word(class))),
                Box::new(SExpr::IsNull(true, Box::new(v.clone()))),
            );
            let of = |func: SqlAgg, arg: SExpr| SExpr::Agg {
                func,
                distinct: false,
                arg: Some(Box::new(arg)),
                filter: Some(Box::new(of_class.clone())),
            };
            // a boolean is told by its kind: a column may hold true as another number than 1
            let found = match class {
                "b" => of(
                    func,
                    SExpr::Case {
                        subject: None,
                        branches: vec![(eq(k.clone(), word("true")), SExpr::Int(1))],
                        otherwise: Some(Box::new(SExpr::Int(0))),
                    },
                ),
                _ => of(func, v.clone()),
            };
            let kind = match class {
                "b" => SExpr::Case {
                    subject: Some(Box::new(found.clone())),
                    branches: vec![(SExpr::Int(1), word("true"))],
                    otherwise: Some(Box::new(word("false"))),
                },
                "n" => SExpr::Case {
                    subject: None,
                    branches: vec![(
                        eq(
                            SExpr::Call(SqlFn::TypeOf, vec![found.clone()]),
                            word("integer"),
                        ),
                        word("integer"),
                    )],
                    otherwise: Some(Box::new(word("real"))),
                },
                class => word(class),
            };
            kinds.push((SExpr::IsNull(true, Box::new(found.clone())), kind));
            values.push(found);
        }
        let value = SExpr::Call(SqlFn::Coalesce, values);
        let kind = SExpr::Case {
            subject: None,
            branches: kinds,
            otherwise: Some(Box::new(word("null"))),
        };
        Ok((value, kind))
    }

    /// `COUNT { }`: the rows that `EXISTS` would ask for, counted.
    fn count_matches(&mut self, found: &Expr) -> Result<SExpr, Error> {
        let Expr::Exists(paths, filter) = found else {
            unreachable!("the resolver counts a pattern");
        };
        let SExpr::Exists(rows) = self.exists(paths, filter.as_deref())? else {
            unreachable!("exists() gives EXISTS");
        };
        let count = SExpr::Agg {
            func: SqlAgg::Count,
            distinct: false,
            arg: None,
            filter: None,
        };
        Ok(SExpr::Scalar(Box::new(Plan::Aggregate {
            input: rows,
            items: vec![(count, self.name("c"))],
            group_by: Vec::new(),
            distinct: false,
        })))
    }

    fn exists(&mut self, paths: &[Path], filter: Option<&Expr>) -> Result<SExpr, Error> {
        let saved = self.cols.clone();
        // a key inside a pattern does not limit the outer rows
        let seeded = self.key_seeded;
        // the tests of the pattern itself narrow where its walks start
        let walked = paths
            .iter()
            .flat_map(|p| &p.steps)
            .any(|s| s.length.is_some_and(syntax::ast::Length::unbounded));
        let outer = self.pushdown.take();
        self.pushdown = if walked {
            filter.cloned()
        } else {
            outer.clone()
        };
        let related = self.match_relation(paths, &BTreeSet::new(), false);
        self.pushdown = outer;
        let (m, lays) = related?;
        let mut preds = Vec::new();
        for (v, lay) in &lays {
            if let Some(old) = saved.get(v) {
                preds.push(eq(old.id.clone(), lay.id.clone()));
            }
        }
        for (v, lay) in lays {
            self.cols.entry(v).or_insert(lay);
        }
        if let Some(f) = filter {
            preds.push(self.value(f)?);
        }
        self.cols = saved;
        self.key_seeded = seeded;
        Ok(SExpr::Exists(Box::new(if preds.is_empty() {
            m
        } else {
            Plan::Filter {
                input: Box::new(m),
                predicate: and(preds),
            }
        })))
    }
}

const SHORTEST_ENDS_FIX: &str = "give shortestPath() two different nodes, and in an OPTIONAL MATCH match both before it, as in MATCH (a:Person {id: $a}), (b:Person {id: $b}) OPTIONAL MATCH path = shortestPath((a)-[:KNOWS*]->(b))";
const SHORTEST_MAPPING_FIX: &str = "shortestPath() follows relationships that hold the whole key of both node tables under a reference the database enforces, and the columns of those keys compare as they are: declare the relationship with CREATE REL TABLE, or with a foreign key to the primary key, and declare each reference column with the type of the key that it references";
const SHORTEST_ONE_FIX: &str = "in an OPTIONAL MATCH put shortestPath() with no other pattern: match the rest first, as in MATCH (a:Person {id: $a}), (b:Person {id: $b}) OPTIONAL MATCH path = shortestPath((a)-[:KNOWS*]->(b))";

/// What a path answered by the search needs to know.
struct ReachSpec {
    rel: VarId,
    start: VarId,
    end: VarId,
    var: VarId,
    lo: u32,
    hi: u32,
    shortest: bool,
    /// Both ends were matched by an earlier clause: one search for each row.
    bound: bool,
    edges: Vec<ReachEdge>,
    width: usize,
}

fn conjuncts<'e>(e: &'e Expr, out: &mut Vec<&'e Expr>) {
    match e {
        Expr::Binary(BinaryOp::And, a, b) => {
            conjuncts(a, out);
            conjuncts(b, out);
        }
        _ => out.push(e),
    }
}

/// The variables an expression reads, or `false` when it holds something that is not a plain
/// test (a pattern, an aggregate).
pub(crate) fn reads_only(e: &Expr, v: VarId) -> bool {
    match e {
        Expr::Var(x) | Expr::Prop(x, _) => *x == v,
        Expr::MapProjection(..) | Expr::Exists(..) | Expr::Agg(..) | Expr::Quant(..) => false,
        _ => crate::resolve::children(e)
            .into_iter()
            .all(|c| reads_only(c, v)),
    }
}

/// Whether every read of `v` in `e` is the argument of a `min()`.
fn only_in_min(e: &Expr, v: VarId) -> bool {
    match e {
        Expr::Agg(Agg::Min, false, Some(a)) if matches!(**a, Expr::Var(x) if x == v) => true,
        Expr::Var(x) => *x != v,
        _ => crate::resolve::children(e)
            .into_iter()
            .all(|c| only_in_min(c, v)),
    }
}

const SHORTEST_REL_FIX: &str = "leave the relationship in shortestPath() without a variable, as in shortestPath((a)-[:KNOWS*..8]->(b)): the search returns the length, and not the relationships; to filter them, write WHERE all(r IN relationships(path) WHERE ...)";
const SHORTEST_WHERE_FIX: &str = "filter each end on its own, with values and parameters (a variable of an earlier clause, or a pattern is not applied before the shortest is chosen), in its map or in a WHERE that reads one end, as in shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person)) WHERE b.id > 5; to filter the relationships, write all(r IN relationships(path) WHERE ...); to filter on the length, read it after the search, as in MATCH path = shortestPath(...) WITH length(path) AS n WHERE n > 1, which filters the shortest path";
/// The name of the recursive table of a search: no mapped table is called this.
pub const REACH: &str = "humemdb_reach";

/// Whether every aggregate in `e` gives the same value for a row that is repeated: `min()`,
/// `max()`, and `count(DISTINCT ...)`.
fn repeat_proof(e: &Expr) -> bool {
    match e {
        Expr::Agg(Agg::Min | Agg::Max, _, _) | Expr::Agg(Agg::Count, true, _) => true,
        Expr::Agg(..) => false,
        _ => crate::resolve::children(e).into_iter().all(repeat_proof),
    }
}

impl Planner<'_> {
    /// Whether the statement reads the length of the named path `v` only as `min(length(v))`, in
    /// the one projection after its `MATCH`, next to aggregates that a repeated row does not
    /// change. Then the paths are not needed, only the shortest of them for each pair of ends.
    fn length_only_min(&self, v: VarId) -> bool {
        let mut seen = false;
        for c in self.b.read_clauses() {
            match c {
                Clause::Match { filter, .. } => {
                    if filter
                        .as_ref()
                        .is_some_and(|f| crate::resolve::mentions(f, v))
                    {
                        return false;
                    }
                }
                Clause::Project(p) => {
                    let reads = p.items.iter().any(|i| crate::resolve::mentions(&i.expr, v));
                    let elsewhere = p
                        .order_by
                        .iter()
                        .map(|(e, _)| e)
                        .chain(p.skip.iter())
                        .chain(p.limit.iter())
                        .chain(p.filter.iter())
                        .any(|e| crate::resolve::mentions(e, v));
                    // a count() in ORDER BY or a later WHERE would see one row for each pair
                    let multiplicity = p
                        .order_by
                        .iter()
                        .map(|(e, _)| e)
                        .chain(p.filter.iter())
                        .any(|e| !repeat_proof(e));
                    if elsewhere || (reads && multiplicity) {
                        return false;
                    }
                    if reads {
                        if seen
                            || !p
                                .items
                                .iter()
                                .all(|i| only_in_min(&i.expr, v) && repeat_proof(&i.expr))
                        {
                            return false;
                        }
                        seen = true;
                    }
                }
                Clause::Union { .. } => {}
                Clause::Unwind { list, .. } => {
                    if crate::resolve::mentions(list, v) {
                        return false;
                    }
                }
                // a search filter or a write may read the path, or count its rows
                _ => return false,
            }
        }
        seen
    }

    /// The search form of a named path, when the path asks for one: a `shortestPath()` always
    /// (refused with the fix when its ends or its relationships do not fit), and a path of one
    /// variable-length step whose length is read only as `min(length(path))`, directed, from a
    /// lower bound of 0 or 1, when they do. Otherwise `None`, and the paths are listed.
    fn reach_spec(&mut self, paths: &[Path]) -> Result<Option<ReachSpec>, Error> {
        let shortest = paths.iter().any(|p| p.shortest);
        if shortest && paths.len() != 1 {
            return Err(self.refuse("read.shortest_path", SHORTEST_ONE_FIX));
        }
        let [p] = paths else { return Ok(None) };
        let (Some(var), [step]) = (p.var, p.steps.as_slice()) else {
            return Ok(None);
        };
        if self.b.path_lists.contains_key(&var) {
            return Ok(None);
        }
        // a fixed relationship in shortestPath() is the bound 1..1: one path, as in Neo4j
        let Some(len) = step
            .length
            .or(shortest.then_some(crate::syntax::ast::Length { min: 1, max: 1 }))
        else {
            return Ok(None);
        };
        if len.min > 1 || len.max == 0 {
            return Ok(None);
        }
        let undirected = step.choices.iter().any(|c| {
            step.choices.contains(&RelChoice {
                forward: !c.forward,
                ..*c
            })
        });
        if !shortest && (undirected || !self.length_only_min(var)) {
            return Ok(None);
        }
        let no = |fix: &'static str| {
            if shortest {
                Err(self.refuse("read.shortest_path", fix))
            } else {
                Ok(None)
            }
        };
        let end = step.node;
        // the search returns the length: a relationship variable, a test on the relationship, a
        // test on the path, on both ends, or on anything but one end (a variable of an earlier
        // clause, a pattern) is not applied to the paths it chooses among, where Neo4j filters
        // before the shortest is chosen
        if !self.b.vars[step.rel].hidden {
            return no(SHORTEST_REL_FIX);
        }
        let mut all = Vec::new();
        if let Some(f) = &self.pushdown {
            conjuncts(f, &mut all);
        }
        let (from_row, to_row) = (
            self.cols.contains_key(&p.start),
            self.cols.contains_key(&end),
        );
        let bound = shortest && from_row && to_row;
        // with both ends fixed by the row, a test that does not read the path keeps or drops
        // the pair, and does not choose among its paths
        if all.iter().any(|e| {
            if bound {
                crate::resolve::mentions(e, var) || crate::resolve::mentions(e, step.rel)
            } else {
                !(reads_only(e, p.start) || reads_only(e, end))
            }
        }) {
            return no(SHORTEST_WHERE_FIX);
        }
        if p.start == end || ((from_row || to_row) && !bound) {
            return no(SHORTEST_ENDS_FIX);
        }
        let Some((mut edges, width)) = self.reach_edges(p.start, end, &step.choices) else {
            return no(SHORTEST_MAPPING_FIX);
        };
        for (edge, c) in edges.iter_mut().zip(&step.choices) {
            let key = self.rel_key(c.source, "e");
            edge.test = self.hop_test(step, c.source, "e", &key)?;
        }
        Ok(Some(ReachSpec {
            start: p.start,
            end,
            var,
            rel: step.rel,
            lo: len.min,
            hi: len.max,
            shortest,
            bound,
            edges,
            width,
        }))
    }

    /// The columns of `holder` that hold the key of a node of `label`, in key order, when the
    /// reference is to that whole key and both sides compare as they are.
    fn end_columns(&self, end: &End, label: usize, holder: &str) -> Option<Vec<String>> {
        let n = &self.m.nodes[label];
        if end.referenced.len() != n.key.len() {
            return None;
        }
        n.key
            .iter()
            .map(|k| {
                let i = end.referenced.iter().position(|r| r == k)?;
                let c = &end.columns[i];
                // a column and the key it references must have the same, known affinity, or
                // SQLite compares a state with an edge by another rule than a join does
                let affinity =
                    |t: &str, c: &str| self.m.affinities.get(&(t.to_owned(), c.to_owned()));
                (affinity(holder, c).is_some()
                    && affinity(holder, c) == affinity(&n.table, k)
                    && self.m.collation(holder, c) == Collation::Binary
                    && self.m.collation(&n.table, k) == Collation::Binary)
                    .then(|| c.clone())
            })
            .collect()
    }

    fn reach_edges(
        &self,
        start: VarId,
        end: VarId,
        choices: &[RelChoice],
    ) -> Option<(Vec<ReachEdge>, usize)> {
        let mut edges = Vec::new();
        let mut width = 1;
        for c in choices {
            let s = &self.m.relationships[c.source];
            if !s.enforced {
                return None;
            }
            let (Some(fl), Some(tl)) = self.end_labels(c) else {
                return None;
            };
            let (from, to) = if c.forward {
                (&s.from, &s.to)
            } else {
                (&s.to, &s.from)
            };
            let table = match &s.origin {
                RelationshipOrigin::Table { table, .. }
                | RelationshipOrigin::ForeignKey { table } => table,
            };
            width = width
                .max(self.m.nodes[fl].key.len())
                .max(self.m.nodes[tl].key.len());
            edges.push(ReachEdge {
                table: table.clone(),
                from_label: fl,
                from: self.end_columns(from, fl, table)?,
                to_label: tl,
                to: self.end_columns(to, tl, table)?,
                from_node: (self.m.nodes[fl].table.clone(), self.m.nodes[fl].key.clone()),
                to_node: (self.m.nodes[tl].table.clone(), self.m.nodes[tl].key.clone()),
                test: None,
            });
        }
        for l in self.labels(start).iter().chain(self.labels(end)) {
            width = width.max(self.m.nodes[*l].key.len());
            let n = &self.m.nodes[*l];
            if n.key
                .iter()
                .any(|k| self.m.collation(&n.table, k) != Collation::Binary)
            {
                return None;
            }
        }
        Some((edges, width))
    }

    /// The tests of the `WHERE` and the property maps that read the node `v` and nothing else,
    /// planned over a row of `label` as `alias`. The relation of the statement applies them
    /// again, so the search only starts from, and ends at, the nodes that pass.
    fn node_tests(
        &mut self,
        v: VarId,
        alias: &str,
        label: usize,
        tests: &[&Expr],
    ) -> Result<Vec<SExpr>, Error> {
        let layout = self.node_layout(v, alias, label);
        self.tests_over(v, layout, tests)
    }

    /// Whether the tests name the whole key of `label` by a parameter or a literal, so that at
    /// most one row of its table passes them.
    fn anchored(&self, v: VarId, label: usize, tests: &[&Expr]) -> bool {
        let n = &self.m.nodes[label];
        let fixed = |e: &Expr| matches!(e, Expr::Param(..) | Expr::Int(_) | Expr::Str(_));
        n.key.iter().all(|k| {
            let Some(prop) = n.properties.iter().find(|p| &p.column == k) else {
                return false;
            };
            tests.iter().any(|t| match t {
                Expr::Binary(BinaryOp::Eq, a, b) => {
                    let is = |e: &Expr| matches!(e, Expr::Prop(x, name) if *x == v && *name == prop.name);
                    (is(a) && fixed(b)) || (is(b) && fixed(a))
                }
                _ => false,
            })
        })
    }

    /// How far the tests of an end narrow the start states of a search or a walk: the whole key,
    /// then an equality, then any other test.
    fn narrowness(&self, v: VarId, label: usize, tests: &[&Expr]) -> u8 {
        if self.anchored(v, label, tests) {
            3
        } else if tests
            .iter()
            .any(|t| matches!(t, Expr::Binary(BinaryOp::Eq, _, _)))
        {
            2
        } else {
            u8::from(!tests.is_empty())
        }
    }

    fn reach_selects(
        &mut self,
        paths: &[Path],
        spec: &ReachSpec,
        shapes: &[Shape],
    ) -> Result<Vec<Plan>, Error> {
        let _ = paths;
        let pushed = self.pushdown.clone();
        let mut all = Vec::new();
        if let Some(f) = &pushed {
            conjuncts(f, &mut all);
        }
        let start_tests: Vec<&Expr> = all
            .iter()
            .copied()
            .filter(|e| reads_only(e, spec.start))
            .collect();
        let end_tests: Vec<&Expr> = all
            .iter()
            .copied()
            .filter(|e| reads_only(e, spec.end))
            .collect();
        // the same search from the other end, following the relationships back
        let back = ReachSpec {
            start: spec.end,
            end: spec.start,
            edges: spec
                .edges
                .iter()
                .map(|e| ReachEdge {
                    table: e.table.clone(),
                    from_label: e.to_label,
                    from: e.to.clone(),
                    to_label: e.from_label,
                    to: e.from.clone(),
                    from_node: e.to_node.clone(),
                    to_node: e.from_node.clone(),
                    test: e.test.clone(),
                })
                .collect(),
            ..*spec
        };
        let mut out = Vec::new();
        for ls in self.labels(spec.start).to_vec() {
            for le in self.labels(spec.end).to_vec() {
                if ls != le && !spec.edges.iter().any(|e| e.to_label == le) {
                    continue;
                }
                // start from the end whose tests are narrower, as `walk` does: a search from
                // every node of a label keeps a row for each pair of ends it reaches
                out.push(
                    if self.narrowness(spec.end, le, &end_tests)
                        > self.narrowness(spec.start, ls, &start_tests)
                    {
                        self.reach_select(&back, (le, ls), &end_tests, &start_tests, shapes)?
                    } else {
                        self.reach_select(spec, (ls, le), &start_tests, &end_tests, shapes)?
                    },
                );
            }
        }
        Ok(out)
    }

    /// The search between two nodes that the row already holds: one scalar subquery for each
    /// row, whose one value is carried as the element of a list of one, so that it runs once
    /// however often the statement reads the length. No path gives a null, which drops the row
    /// unless the clause is `OPTIONAL`.
    fn reach_between(
        &mut self,
        rel: Plan,
        optional: bool,
        spec: &ReachSpec,
        filter: Option<&Expr>,
    ) -> Result<Plan, Error> {
        let filter = filter.map(|f| self.value(f)).transpose()?;
        let mut searches = Vec::new();
        for ls in self.labels(spec.start).to_vec() {
            for le in self.labels(spec.end).to_vec() {
                if ls != le && !spec.edges.iter().any(|e| e.to_label == le) {
                    continue;
                }
                searches.push(self.reach_from_row(spec, (ls, le))?);
            }
        }
        let mut found = match searches.len() {
            0 => SExpr::Null,
            1 => searches.remove(0),
            _ => SExpr::Call(SqlFn::Coalesce, searches),
        };
        if let Some(f) = filter {
            found = SExpr::Case {
                subject: None,
                branches: vec![(f, found)],
                otherwise: None,
            };
        }
        let alias = self.name("u");
        let length = col(&alias, "value");
        self.cols.insert(spec.var, Layout::value(length.clone()));
        let out = Plan::Unwind {
            input: Box::new(rel),
            list: SExpr::Call(SqlFn::JsonArray, vec![found]),
            alias,
        };
        Ok(if optional {
            out
        } else {
            Plan::Filter {
                input: Box::new(out),
                predicate: SExpr::IsNull(true, Box::new(length)),
            }
        })
    }

    /// The columns of the key of the row's node `v`, a node of table `label`, read from its id,
    /// and the test that the id is one of that table.
    fn key_of_row(&self, v: VarId, label: usize) -> (Vec<SExpr>, Option<SExpr>) {
        let n = &self.m.nodes[label];
        let id = self.cols[&v].id.clone();
        let several = self.labels(v).len() > 1;
        // the id of `node_layout`: the key itself, or a JSON list of the table and the key
        if !several && n.key.len() == 1 {
            return (vec![id], None);
        }
        let keys = (0..n.key.len())
            .map(|j| key_column(&id, j + usize::from(several)))
            .collect();
        let table = several.then(|| {
            let name = SExpr::Call(SqlFn::JsonGet, vec![id, SExpr::Str("$[0]".into())]);
            eq(name, SExpr::Str(n.table.clone()))
        });
        (keys, table)
    }

    /// The length of the shortest path between the two nodes of the row, on the tables `ls` and
    /// `le`, or null.
    fn reach_from_row(
        &mut self,
        spec: &ReachSpec,
        (ls, le): (usize, usize),
    ) -> Result<SExpr, Error> {
        let (skeys, stable) = self.key_of_row(spec.start, ls);
        let (ekeys, etable) = self.key_of_row(spec.end, le);
        let padded = |j: usize| skeys.get(j).cloned().unwrap_or(SExpr::Null);
        let mut items: Vec<(SExpr, String)> = (0..spec.width)
            .map(|j| (padded(j), format!("s{}", j + 1)))
            .collect();
        items.push((SExpr::Int(ls as i64), "t".to_string()));
        items.extend((0..spec.width).map(|j| (padded(j), format!("k{}", j + 1))));
        // no search starts for a pair whose ids are not of these tables, or whose end is null
        let mut tests: Vec<SExpr> = stable.iter().chain(&etable).cloned().collect();
        tests.extend(
            ekeys
                .iter()
                .map(|k| SExpr::IsNull(true, Box::new(k.clone()))),
        );
        if spec.lo >= 1 && ls == le {
            // Neo4j raises for a start that is also an end, unless the length may be 0. The
            // table tests are part of it, since SQLite may call it before the ones beside it
            let same = and(stable
                .iter()
                .chain(&etable)
                .cloned()
                .chain(
                    skeys
                        .iter()
                        .zip(&ekeys)
                        .map(|(a, b)| eq(a.clone(), b.clone())),
                )
                .collect());
            tests.push(SExpr::Call(SqlFn::SameEnds, vec![same]));
        }
        let seed = Plan::Project {
            input: Box::new(Plan::Filter {
                input: Box::new(Plan::Unit),
                predicate: and(tests),
            }),
            items,
            distinct: false,
        };
        let mut stop: Vec<SExpr> = ekeys
            .into_iter()
            .enumerate()
            .map(|(j, k)| eq(col(REACH, &format!("k{}", j + 1)), k))
            .collect();
        stop.extend(etable);
        // the search runs on SQLite, which has its collation
        self.walked = true;
        let rq = self.name("q");
        let reach = Plan::Reach {
            reach: Box::new(ReachPlan {
                width: spec.width,
                seed: Box::new(seed),
                edges: spec.edges.clone(),
                lo: spec.lo,
                hi: spec.hi,
                end: le,
                stop: Some(and(stop)),
            }),
            alias: rq.clone(),
        };
        let name = self.name("c");
        Ok(SExpr::Scalar(Box::new(Plan::Project {
            input: Box::new(reach),
            items: vec![(col(&rq, "d"), name)],
            distinct: false,
        })))
    }

    fn reach_select(
        &mut self,
        spec: &ReachSpec,
        (ls, le): (usize, usize),
        start_tests: &[&Expr],
        end_tests: &[&Expr],
        shapes: &[Shape],
    ) -> Result<Plan, Error> {
        let width = spec.width;
        let (stable, skey) = (self.m.nodes[ls].table.clone(), self.m.nodes[ls].key.clone());
        let (etable, ekey) = (self.m.nodes[le].table.clone(), self.m.nodes[le].key.clone());
        let padded = |alias: &str, key: &[String]| -> Vec<SExpr> {
            (0..width)
                .map(|j| key.get(j).map_or(SExpr::Null, |k| col(alias, k)))
                .collect()
        };
        let sa = self.name("n");
        let mut seed_where = self.node_tests(spec.start, &sa, ls, start_tests)?;
        if spec.shortest && spec.lo >= 1 && ls == le {
            // Neo4j raises for a start that is also an end, unless the length may be 0
            let ea = self.name("n");
            let mut same: Vec<SExpr> = skey.iter().map(|k| eq(col(&ea, k), col(&sa, k))).collect();
            same.extend(self.node_tests(spec.end, &ea, le, end_tests)?);
            let found = SExpr::Exists(Box::new(Plan::Filter {
                input: Box::new(Plan::Scan {
                    table: stable.clone(),
                    alias: ea,
                }),
                predicate: and(same),
            }));
            seed_where.push(SExpr::Call(SqlFn::SameEnds, vec![found]));
        }
        let mut items: Vec<(SExpr, String)> = Vec::new();
        for (j, e) in padded(&sa, &skey).into_iter().enumerate() {
            items.push((e, format!("s{}", j + 1)));
        }
        items.push((SExpr::Int(ls as i64), "t".to_string()));
        for (j, e) in padded(&sa, &skey).into_iter().enumerate() {
            items.push((e, format!("k{}", j + 1)));
        }
        let mut seed = Plan::Scan {
            table: stable.clone(),
            alias: sa,
        };
        if !seed_where.is_empty() {
            seed = Plan::Filter {
                input: Box::new(seed),
                predicate: and(seed_where),
            };
        }
        let seed = Plan::Project {
            input: Box::new(seed),
            items,
            distinct: false,
        };
        let stop = if self.anchored(spec.start, ls, start_tests)
            && self.anchored(spec.end, le, end_tests)
        {
            let nb = self.name("n");
            let mut tests: Vec<SExpr> = ekey
                .iter()
                .enumerate()
                .map(|(j, k)| eq(col(&nb, k), col(REACH, &format!("k{}", j + 1))))
                .collect();
            tests.extend(self.node_tests(spec.end, &nb, le, end_tests)?);
            Some(SExpr::Exists(Box::new(Plan::Filter {
                input: Box::new(Plan::Scan {
                    table: etable.clone(),
                    alias: nb,
                }),
                predicate: and(tests),
            })))
        } else {
            None
        };
        let rq = self.name("q");
        let reach = Plan::Reach {
            reach: Box::new(ReachPlan {
                width,
                seed: Box::new(seed),
                edges: spec.edges.clone(),
                lo: spec.lo,
                hi: spec.hi,
                end: le,
                stop,
            }),
            alias: rq.clone(),
        };
        let (na, nb) = (self.name("n"), self.name("n"));
        let on_start = and(skey
            .iter()
            .enumerate()
            .map(|(j, k)| eq(col(&na, k), col(&rq, &format!("s{}", j + 1))))
            .collect());
        let on_end = and(ekey
            .iter()
            .enumerate()
            .map(|(j, k)| eq(col(&nb, k), col(&rq, &format!("k{}", j + 1))))
            .collect());
        let input = Plan::Expand {
            input: Box::new(Plan::Expand {
                input: Box::new(reach),
                table: stable,
                alias: na.clone(),
                on: on_start,
            }),
            table: etable,
            alias: nb.clone(),
            on: on_end,
        };
        let mut out = Vec::new();
        for s in shapes {
            let lay = if s.var == spec.var {
                Layout::value(col(&rq, "d"))
            } else if s.var == spec.start {
                self.node_layout(s.var, &na, ls)
            } else if s.var == spec.end || s.var == spec.rel {
                // the relationship is hidden and has no test (see `reach_spec`): nothing reads it
                self.node_layout(s.var, &nb, le)
            } else {
                // the resolver gives the search no other variable: a fault of the planner
                let (line, column) = Span::default().line_column(self.text);
                return Err(Error::Semantic(crate::Semantic {
                    code: "InternalError",
                    message: format!("the search has no columns for variable {}", s.var).into(),
                    span: Span::default(),
                    line,
                    column,
                }));
            };
            out.push((lay.id, s.id.clone()));
            out.push((lay.label, s.label.clone()));
            for ((_, e), (_, c)) in lay.props.into_iter().zip(&s.props) {
                out.push((e, c.clone()));
            }
        }
        Ok(Plan::Project {
            input: Box::new(input),
            items: out,
            distinct: false,
        })
    }
}

/// Whether the literal `e`, as an operand of `op` (as the divisor, for `/`), rules out a result
/// that SQLite and Neo4j would disagree on: NaN, an integer divided by zero, or `i64::MIN / -1`.
/// NaN needs two infinities under `+` and `-`, an infinity and a zero under `*`, and two
/// infinities or two zeros under `/`.
/// Whether the rows that the clauses before `rest` give are used only as a set: the next
/// projection is `DISTINCT` and has no aggregate, and only reads (`MATCH`, `UNWIND`) come
/// between. Then a row that repeats changes nothing, so a pattern that only repeats rows is a
/// test that a row exists.
/// Whether `e` reads a pattern, as `COUNT { }` does, other than as the input of an aggregate.
fn pattern_outside_aggregates(e: &Expr) -> bool {
    match e {
        Expr::Agg(..) => false,
        Expr::Exists(..) => true,
        _ => crate::resolve::children(e)
            .into_iter()
            .any(pattern_outside_aggregates),
    }
}

fn rows_only_as_a_set(rest: &[Clause]) -> bool {
    for c in rest {
        match c {
            Clause::Match { .. } | Clause::Unwind { .. } => {}
            Clause::Project(p) => return p.distinct && !p.aggregating,
            _ => return false,
        }
    }
    false
}

/// The anonymous node patterns of a `MATCH` that stand alone, `(:Genre)`: no name, no property
/// map or `WHERE` that reads them, and no relationship, so the only thing each does is to
/// repeat every row once for every row of its table. An end of a `shortestPath()` of the same
/// `MATCH` is not one: the search is a later clause of `b` that reads it.
fn unread_patterns(b: &Bound, paths: &[Path], filter: Option<&Expr>) -> BTreeSet<VarId> {
    let joined: BTreeSet<VarId> = b
        .read_clauses()
        .filter_map(|c| match c {
            Clause::Match { paths, .. } => Some(paths),
            _ => None,
        })
        .flatten()
        .filter(|p| !p.steps.is_empty())
        .flat_map(|p| std::iter::once(p.start).chain(p.steps.iter().map(|s| s.node)))
        .collect();
    // nodes(p) expands to a list containing the anonymous node. Naming
    // the path or reading only its length still leaves the node unread.
    let read = |v| {
        b.read_clauses().any(|c| match c {
            // The pattern itself binds the node. Only its filter can read it here.
            Clause::Match { filter, .. } => filter
                .as_ref()
                .is_some_and(|e| crate::resolve::mentions(e, v)),
            _ => crate::resolve::clause_reads(c, v),
        })
    };
    paths
        .iter()
        .filter(|p| p.steps.is_empty() && (p.var.is_none() || !read(p.start)))
        .map(|p| p.start)
        .filter(|v| {
            b.vars[*v].hidden
                && matches!(b.vars[*v].kind, VarKind::Node { .. })
                && !joined.contains(v)
                && !filter.is_some_and(|f| crate::resolve::mentions(f, *v))
        })
        .collect()
}

fn rules_out_nan(op: BinaryOp, e: &Expr) -> bool {
    let (negated, e) = match e {
        Expr::Unary(UnaryOp::Negate, x) => (true, x.as_ref()),
        e => (false, e),
    };
    let zero_matters = matches!(op, BinaryOp::Multiply | BinaryOp::Divide);
    match e {
        Expr::Int(n) => {
            let minus_one = if negated { *n == 1 } else { *n == -1 };
            !(zero_matters && *n == 0) && !(op == BinaryOp::Divide && minus_one)
        }
        Expr::Float(f) => f.is_finite() && !(zero_matters && *f == 0.0),
        _ => false,
    }
}

/// SQLite may keep a JSON column as JSONB. Decode only that storage form,
/// leaving ordinary SQL numbers and text intact.
fn json_operand(mut value: SExpr, t: &Type, mixed: bool) -> SExpr {
    // Normalize only value branches. Repeating a CASE condition would
    // duplicate any membership test nested in it.
    if *t == Type::Json {
        match value {
            SExpr::Null => return value,
            SExpr::Scalar(ref mut plan) => {
                // A nested CASE can bind its subject in a scalar SELECT.
                // Normalize the result branches without touching that subject.
                if let Plan::Project { items, .. } = plan.as_mut()
                    && let [(result @ SExpr::Case { .. }, _)] = items.as_mut_slice()
                {
                    let case = std::mem::replace(result, SExpr::Null);
                    *result = json_operand(case, t, mixed);
                    return value;
                }
            }
            SExpr::Case {
                subject,
                branches,
                otherwise,
            } => {
                return SExpr::Case {
                    subject,
                    branches: branches
                        .into_iter()
                        .map(|(when, then)| (when, json_operand(then, t, mixed)))
                        .collect(),
                    otherwise: otherwise.map(|e| Box::new(json_operand(*e, t, mixed))),
                };
            }
            SExpr::Call(SqlFn::Coalesce, args) => {
                return SExpr::Call(
                    SqlFn::Coalesce,
                    args.into_iter()
                        .map(|e| json_operand(e, t, mixed))
                        .collect(),
                );
            }
            _ => {}
        }
    }
    let item = |v| SExpr::Call(SqlFn::JsonInItem, vec![v]);
    let raw = if mixed {
        item(value.clone())
    } else {
        value.clone()
    };
    if *t != Type::Json
        || !matches!(
            value,
            SExpr::Column { .. } | SExpr::Exact(..) | SExpr::Out(_)
        )
    {
        return raw;
    }
    let jsonb = SExpr::Call(SqlFn::JsonValid, vec![value.clone(), SExpr::Int(8)]);
    let decoded = SExpr::Call(SqlFn::Json, vec![value.clone()]);
    // A computed subject beside both a JSON and an ordinary SQL candidate
    // needs both the decoded JSONB and the original bytes for equality.
    let decoded = if mixed {
        SExpr::Call(SqlFn::JsonArray, vec![item(decoded), item(value.clone())])
    } else {
        decoded
    };
    let mut branches = vec![(jsonb, decoded)];
    if mixed {
        branches.push((SExpr::IsNull(false, Box::new(value)), SExpr::Null));
    }
    SExpr::Case {
        subject: None,
        branches,
        otherwise: Some(Box::new(raw)),
    }
}

const JSON_IN_CHUNK: usize = 1_000;
const JSON_IN_LIMIT: usize = JSON_IN_CHUNK * JSON_IN_CHUNK;

/// A written list gets one scalar call, so its subject and any aggregates stay in
/// the enclosing query. Split the arguments below SQLite's limit of 1,000 per call.
fn json_in_values(x: SExpr, items: Vec<SExpr>, plain: Vec<SExpr>) -> SExpr {
    let chunks = |items: Vec<SExpr>| {
        let mut chunks = Vec::new();
        let mut items = items.into_iter();
        while !items.as_slice().is_empty() {
            chunks.push(SExpr::Call(
                SqlFn::JsonArray,
                items.by_ref().take(JSON_IN_CHUNK).collect(),
            ));
        }
        SExpr::Call(SqlFn::JsonArray, chunks)
    };
    let packed = |items: Vec<SExpr>| {
        chunks(
            items
                .into_iter()
                .map(|item| SExpr::Call(SqlFn::JsonInItem, vec![item]))
                .collect(),
        )
    };
    let plain = if plain.is_empty() {
        SExpr::Bool(true)
    } else {
        packed(plain)
    };
    SExpr::Call(SqlFn::JsonIn, vec![x, packed(items), plain])
}

/// The types whose values are compared as JSON when both operands have one.
fn is_json_value(t: &Type) -> bool {
    matches!(t, Type::List(_) | Type::Map | Type::Json)
}

/// The class of a side of an ordering ([`Planner::kinded_ordering`]).
enum Class {
    /// Known when the query is compiled: `n`, `text`, or `b`, as [`json_class`] names them.
    Known(&'static str),
    /// The JSON type that travels with the value.
    Json(SExpr),
    /// Only the stored value tells: a number, or a text.
    Stored,
    /// A null, or a type that the resolver has its own rule for.
    Other,
}

/// Whether the stored value `v` is of the class `w`.
fn is_class(v: SExpr, w: &str) -> SExpr {
    if w == "text" {
        SExpr::Binary(SqlOp::Ge, Box::new(v), Box::new(SExpr::Str(String::new())))
    } else {
        is_number(v)
    }
}

/// Whether the stored value `v` is of the class of the JSON type `kind`.
fn same_class(v: SExpr, kind: &SExpr) -> SExpr {
    let branch = |w: &str| (SExpr::Str(w.into()), is_class(v.clone(), w));
    SExpr::Case {
        subject: Some(Box::new(json_class(kind))),
        branches: vec![branch("n"), branch("b"), branch("text")],
        otherwise: None,
    }
}

/// [`same_class`] for a value `v` of a column with no declared type, which holds no boolean.
fn column_class(v: SExpr, kind: &SExpr, otherwise: Option<SExpr>) -> SExpr {
    let word = |w: &str| SExpr::Str(w.into());
    SExpr::Case {
        subject: Some(Box::new(json_class(kind))),
        branches: vec![
            (word("b"), SExpr::Bool(false)),
            (word("n"), is_class(v.clone(), "n")),
            (word("text"), is_class(v, "text")),
        ],
        otherwise: otherwise.map(Box::new),
    }
}

/// Whether to bind the sides of an ordering in a subquery of their own, so that each is
/// computed once: one that the test reads again (`twice`) runs a subquery, or holds an ordering
/// with a test of its own, which would double at each level. Not where a side reads an aggregate
/// of this `SELECT`, itself or by the name of its column: it would belong to the inner one. An
/// aggregate inside a subquery of the side is that subquery's.
fn costs_to_repeat(sides: [(&SExpr, bool); 2]) -> bool {
    fn walk(e: &mut SExpr, nested: &mut bool, aggregate: &mut bool) {
        match e {
            SExpr::Exists(_)
            | SExpr::Scalar(_)
            | SExpr::InRows(..)
            | SExpr::Quant { .. }
            | SExpr::Comprehension { .. }
            | SExpr::NumberGuard(..) => *nested = true,
            SExpr::Agg { .. } | SExpr::Out(_) => *aggregate = true,
            _ => {}
        }
        for x in crate::prune::subexprs(e) {
            walk(x, nested, aggregate);
        }
    }
    let (mut costs, mut aggregate) = (false, false);
    for (side, twice) in sides {
        let mut nested = false;
        walk(&mut side.clone(), &mut nested, &mut aggregate);
        costs |= nested && twice;
    }
    costs && !aggregate
}

/// What a JSON type compares as: true and false are booleans (`b`), integer and real are numbers
/// (`n`), text, array, and object only equal their own.
fn json_class(k: &SExpr) -> SExpr {
    SExpr::Case {
        subject: Some(Box::new(k.clone())),
        branches: vec![
            (SExpr::Str("true".into()), SExpr::Str("b".into())),
            (SExpr::Str("false".into()), SExpr::Str("b".into())),
            (SExpr::Str("integer".into()), SExpr::Str("n".into())),
            (SExpr::Str("real".into()), SExpr::Str("n".into())),
        ],
        otherwise: Some(Box::new(k.clone())),
    }
}

/// The JSON text of the value `plain`, whose JSON type is `kind`.
fn json_of_kind(kind: SExpr, plain: SExpr) -> SExpr {
    let call = |f: SqlFn, x: SExpr| SExpr::Call(f, vec![x]);
    let word = |w: &str| SExpr::Str(w.into());
    SExpr::Case {
        subject: Some(Box::new(kind)),
        branches: vec![
            (word("true"), call(SqlFn::Json, word("true"))),
            (word("false"), call(SqlFn::Json, word("false"))),
            (word("array"), call(SqlFn::Json, plain.clone())),
            (word("object"), call(SqlFn::Json, plain.clone())),
            (word("text"), call(SqlFn::JsonQuote, plain.clone())),
        ],
        otherwise: Some(Box::new(plain)),
    }
}

/// Makes null every column that `e` reads from outside itself. The element of a quantifier or
/// a list comprehension, and the tables of an `EXISTS` or a `COUNT`, are its own and stay.
fn null_the_input(e: &mut SExpr) {
    let mut own = BTreeSet::new();
    crate::prune::expr_each(e, &mut |x| match x {
        SExpr::Quant { alias, .. } | SExpr::Comprehension { alias, .. } => {
            own.insert(alias.clone());
        }
        SExpr::Exists(p) | SExpr::Scalar(p) | SExpr::InRows(_, p) => {
            crate::prune::each_plan(p, &mut |p| {
                if let Plan::Scan { alias, .. }
                | Plan::Derived { alias, .. }
                | Plan::Unwind { alias, .. } = p
                {
                    own.insert(alias.clone());
                }
            });
        }
        _ => {}
    });
    crate::prune::expr_each(e, &mut |x| {
        if matches!(x, SExpr::Column { alias, .. } if !own.contains(alias)) {
            *x = SExpr::Null;
        }
    });
}

/// "The value is a number", as one comparison: SQLite orders every number before every text
/// (and text before blobs), so `v < ''` holds for an integer or a real, is false for text and
/// blobs, and is null for null. The same answer as `typeof(v) IN ('integer', 'real')` in three
/// values, for one operator in place of a call and a list (#432).
fn is_number(v: SExpr) -> SExpr {
    SExpr::Binary(SqlOp::Lt, Box::new(v), Box::new(SExpr::Str(String::new())))
}

/// The aliases of the `UNION ALL` subqueries that a filter over `p` reads, also through joins:
/// an index bound on a column of one is written in the other order ([`for_where`]).
pub(crate) fn union_aliases(p: &Plan) -> Vec<&str> {
    match p {
        Plan::Derived { input, alias } if matches!(**input, Plan::Union { .. }) => vec![alias],
        Plan::Join { left, right, .. } => [union_aliases(left), union_aliases(right)].concat(),
        Plan::Filter { input, .. } | Plan::Unwind { input, .. } | Plan::Expand { input, .. } => {
            union_aliases(input)
        }
        _ => Vec::new(),
    }
}

/// Whether a filter over `p` reads a `UNION ALL` subquery, which changes the order in which
/// [`for_where`] writes its terms.
pub(crate) fn over_union(p: &Plan) -> bool {
    matches!(p, Plan::Derived { input, .. } if matches!(**input, Plan::Union { .. }))
}

/// A predicate where only "true" keeps a row (a `WHERE`, or the `ON` of an `OPTIONAL MATCH`): a
/// `NumberGuard` is true when its test and its comparison are both true and null or false
/// otherwise, which `comparison AND test` is too. A column that has an index can then be searched
/// by the comparison (#432), and never by the test `v < ''`: SQLite takes the first upper bound
/// it reads for an index range, in an order that depends on how it rewrites the statement, so the
/// test reads `+v`, which no index serves (#882). The truth is the same, since no value is
/// converted to compare with `''`. Only when the comparison cannot raise (`cannot_fail`): `AND`
/// does not promise an order, and a checked division or a function that raises must stay behind
/// its test. Only through `AND` and `OR`: under `NOT`, a null and a false differ. Any other node,
/// a user's `CASE` too, is left as it is.
///
/// A guard that stays gets an [`index_bound`] beside the other terms where it can have one (#900).
pub(crate) fn for_where(e: &SExpr, input: &Plan, unions: &[&str], split: bool) -> SExpr {
    let mut bounds = Vec::new();
    let e = where_terms(e, input, unions, split, &mut bounds);
    // SQLite seeks by the first bound of a side that it reads, so a bound that the statement
    // gives as it is (`m.created > $cursor`) stays the one it takes: the added bounds go after
    // every other term, those that are computed last. The arms of a `UNION ALL` subquery read
    // the terms in reverse order, so for its columns the whole order is turned around.
    // anything but a literal or a parameter as it is: arithmetic on floats needs no `OpenBound`
    let computed = |b: &SExpr| {
        matches!(b, SExpr::Binary(_, _, v) if !matches!(
            **v,
            SExpr::Null | SExpr::Int(_) | SExpr::Float(_) | SExpr::Str(_) | SExpr::Bool(_) | SExpr::Param(_)
        ))
    };
    let (mut before, mut after): (Vec<_>, Vec<_>) = bounds.into_iter().partition(
        |b| matches!(b, SExpr::Binary(_, c, _) if matches!(&**c, SExpr::Column { alias, .. } if unions.contains(&alias.as_str()))),
    );
    before.sort_by_key(|b| !computed(b));
    after.sort_by_key(computed);
    let and = |a, b| SExpr::Binary(SqlOp::And, Box::new(a), Box::new(b));
    let e = match after.into_iter().reduce(and) {
        None => e,
        Some(b) => and(e, b),
    };
    match before.into_iter().reduce(and) {
        None => e,
        Some(b) => and(b, e),
    }
}

/// A comparison with a field of a text column, in the form that an expression index on
/// `json_extract(column, path)` matches: the check of the column is a term of its own before it,
/// and the comparison reads the column as it is. The check gives null for a null column alone,
/// where the comparison is not true either.
///
/// Only where the column is a table's own as it is ([`plain_column`]). SQLite copies the terms of a
/// filter into a subquery that it cannot flatten, such as a `UNION ALL` or a `DISTINCT`, and may
/// then run the comparison before the check.
fn sargable(e: &SExpr, input: &Plan) -> SExpr {
    let SExpr::Binary(op, a, b) = e else {
        return e.clone();
    };
    let constant = |e: &SExpr| {
        matches!(
            e,
            SExpr::Int(_) | SExpr::Float(_) | SExpr::Str(_) | SExpr::Param(_)
        )
    };
    let field = |e: &SExpr| match e {
        SExpr::Call(SqlFn::JsonGet, args) => match args.as_slice() {
            [SExpr::Call(SqlFn::JsonObjectText, checked), path] if matches!(&checked[0], SExpr::Column { alias, name } if plain_column(input, alias, name)) => {
                Some((
                    SExpr::Call(SqlFn::JsonObjectText, checked.clone()),
                    SExpr::Call(SqlFn::JsonGet, vec![checked[0].clone(), path.clone()]),
                ))
            }
            _ => None,
        },
        _ => None,
    };
    let (check, a, b) = match (field(a), field(b)) {
        (Some((check, read)), None) if constant(b) => (check, read, (**b).clone()),
        (None, Some((check, read))) if constant(a) => (check, (**a).clone(), read),
        _ => return e.clone(),
    };
    SExpr::Binary(
        SqlOp::And,
        Box::new(SExpr::IsNull(true, Box::new(check))),
        Box::new(SExpr::Binary(*op, Box::new(a), Box::new(b))),
    )
}

/// Whether `alias.name` under `p` is a column of a table as it is: not one of a subquery, unless
/// that subquery reads one table and passes the column on unchanged.
fn plain_column(p: &Plan, alias: &str, name: &str) -> bool {
    fn one_table(p: &Plan) -> bool {
        match p {
            Plan::Scan { .. } => true,
            Plan::Filter { input, .. } => one_table(input),
            _ => false,
        }
    }
    match p {
        Plan::Derived { input, alias: a } if a == alias => matches!(
            &**input,
            Plan::Project { input, items, distinct: false }
                if one_table(input)
                    && items.iter().any(|(e, n)| n == name && matches!(e, SExpr::Column { .. }))
        ),
        Plan::Expand { input, .. } | Plan::Filter { input, .. } | Plan::Unwind { input, .. } => {
            plain_column(input, alias, name)
        }
        Plan::Join { left, right, .. } => {
            plain_column(left, alias, name) && plain_column(right, alias, name)
        }
        _ => true,
    }
}

/// [`for_where`] without the index bounds, which go to `bounds`; each side of an `OR` keeps its
/// own.
fn where_terms(
    e: &SExpr,
    input: &Plan,
    unions: &[&str],
    split: bool,
    bounds: &mut Vec<SExpr>,
) -> SExpr {
    match e {
        SExpr::Binary(SqlOp::And, a, b) => {
            let a = where_terms(a, input, unions, split, bounds);
            let b = where_terms(b, input, unions, split, bounds);
            SExpr::Binary(SqlOp::And, Box::new(a), Box::new(b))
        }
        SExpr::Binary(SqlOp::Eq | SqlOp::Lt | SqlOp::Le | SqlOp::Gt | SqlOp::Ge, _, _) => {
            bounds.extend(date_bounds(e, input));
            if split { sargable(e, input) } else { e.clone() }
        }
        SExpr::Binary(SqlOp::Or, a, b) => SExpr::Binary(
            SqlOp::Or,
            Box::new(for_where(a, input, unions, split)),
            Box::new(for_where(b, input, unions, split)),
        ),
        SExpr::NumberGuard(guard, then) => {
            let then = where_terms(then, input, unions, split, bounds);
            if cannot_fail(&then) && cannot_fail(guard) {
                let test = Box::new(unindexed(guard));
                // SQLite copies a WHERE term over a `UNION ALL` subquery into each arm in
                // reverse order and keeps the original in the outer query, so the test written
                // last runs first on every row of an arm: the test goes first here, and the
                // comparison runs first in the arms (#432)
                let (first, second) = if over_union(input) {
                    (test, Box::new(then))
                } else {
                    (Box::new(then), test)
                };
                SExpr::Binary(SqlOp::And, first, second)
            } else {
                bounds.extend(index_bound(&then));
                SExpr::NumberGuard(guard.clone(), Box::new(then))
            }
        }
        e => e.clone(),
    }
}

/// For an ordering of a value of the row against a bound that reads no row, as in
/// `m.created > $now - 86400`: a condition that holds wherever the ordering does, cannot raise,
/// and that an index of the column serves (#900). It stands beside the guarded ordering, which
/// decides. A checked operation can raise (an integer overflow, a wrong type), so the bound
/// reads null there instead, and then lets every row through to the guard, which raises as it
/// did before. That needs an inclusive comparison: a bound that is let through may equal a
/// stored infinity. A bound that is null for another reason (a null parameter) reads as one that
/// raised, so the index is walked and the guard keeps no row.
fn index_bound(then: &SExpr) -> Option<SExpr> {
    // past the check of a text column that holds a JSON object (`sargable`), which runs before
    let then = match then {
        SExpr::Binary(SqlOp::And, check, comparison) if matches!(&**check, SExpr::IsNull(true, x) if matches!(**x, SExpr::Call(SqlFn::JsonObjectText, _))) => {
            comparison
        }
        other => other,
    };
    let SExpr::Binary(op @ (SqlOp::Lt | SqlOp::Le | SqlOp::Gt | SqlOp::Ge), a, b) = then else {
        return None;
    };
    let (row, written, bound, swapped) = match (rowless(a), rowless(b)) {
        (None, Some(bound)) => (a, b, bound, false),
        (Some(bound), None) => (b, a, bound, true),
        _ => return None,
    };
    let column = match &**row {
        SExpr::Column { .. } => true,
        SExpr::Call(SqlFn::JsonGet, args) => args.iter().all(cannot_fail),
        _ => false,
    };
    if !column {
        return None;
    }
    // whether the row's value must be below the bound
    let below = matches!(op, SqlOp::Lt | SqlOp::Le) != swapped;
    // a bound with no checked operation cannot raise, and keeps its own comparison
    let (op, bound) = if bound == **written {
        let op = match (*op, swapped) {
            (SqlOp::Lt, true) => SqlOp::Gt,
            (SqlOp::Le, true) => SqlOp::Ge,
            (SqlOp::Gt, true) => SqlOp::Lt,
            (SqlOp::Ge, true) => SqlOp::Le,
            (op, _) => op,
        };
        (op, bound)
    } else {
        let op = if below { SqlOp::Le } else { SqlOp::Ge };
        (op, SExpr::Call(SqlFn::OpenBound(below), vec![bound]))
    };
    Some(SExpr::Binary(op, row.clone(), Box::new(bound)))
}

/// Whether a column of `input` is what a `WITH` computed from literals and parameters alone
/// (#974): a date that was named there. `seen` holds the columns looked at, so that each is
/// looked at once however often the ones after it name it. Every test of them must hold, so a
/// column that did not has ended the search.
fn given_by_with<'p>(input: &'p Plan, e: &SExpr, seen: &RefCell<Vec<(&'p Plan, String)>>) -> bool {
    let SExpr::Column { alias, name } = e else {
        return false;
    };
    match input {
        Plan::Derived {
            input,
            alias: table,
        } if table == alias => {
            let mut p = input.as_ref();
            while let Plan::Sort { input, .. } | Plan::Limit { input, .. } = p {
                p = input;
            }
            let Plan::Project { input, items, .. } = p else {
                return false;
            };
            let at: &'p Plan = input;
            if seen
                .borrow()
                .iter()
                .any(|(p, key)| std::ptr::eq(*p, at) && key == name)
            {
                return true;
            }
            seen.borrow_mut().push((at, name.to_string()));
            items
                .iter()
                .any(|(value, key)| key == name && given(value, &|x| given_by_with(at, x, seen)))
        }
        _ => false,
    }
}

/// For a comparison of `date(column)` with a date that reads no row: the same range on the
/// column itself, which its index serves (#966). It stands beside the comparison, which
/// decides. The standard form of a date or datetime starts with its date, and `d || 'U'` comes
/// after `d` followed by any time of day (`T...`) and before the next day.
fn date_bounds(e: &SExpr, input: &Plan) -> Vec<SExpr> {
    let SExpr::Binary(op, a, b) = e else {
        return Vec::new();
    };
    let column = |x: &SExpr| match x {
        SExpr::Call(SqlFn::DateOfColumn, args) => match args.first() {
            Some(c @ SExpr::Column { .. }) => Some(c.clone()),
            _ => None,
        },
        _ => None,
    };
    let (column, day, op) = match (column(a), column(b)) {
        (Some(c), None) => (c, b, *op),
        (None, Some(c)) => {
            let turned = match op {
                SqlOp::Lt => SqlOp::Gt,
                SqlOp::Le => SqlOp::Ge,
                SqlOp::Gt => SqlOp::Lt,
                SqlOp::Ge => SqlOp::Le,
                op => *op,
            };
            (c, a, turned)
        }
        _ => return Vec::new(),
    };
    // a column is not given by itself: a row of the MATCH gives it
    let fixed = |x: &SExpr| given(x, &|_| false);
    if !fixed(day) {
        // Only add a join bound for a direct, single-table MATCH after WITH.
        // Through a UNION ALL or DISTINCT SQLite may test the range before
        // date(), hiding a type error in a property.
        let Plan::Join {
            left,
            right,
            outer: false,
            ..
        } = input
        else {
            return Vec::new();
        };
        let Plan::Derived { input, alias } = right.as_ref() else {
            return Vec::new();
        };
        if !matches!(&column, SExpr::Column { alias: a, .. } if a == alias)
            || !matches!(input.as_ref(), Plan::Project { input, .. } if matches!(**input, Plan::Scan { .. }))
            || !given(day, &|x| given_by_with(left, x, &RefCell::default()))
        {
            return Vec::new();
        }
    }
    let bound = |op, value: SExpr| SExpr::Binary(op, Box::new(column.clone()), Box::new(value));
    let day = (**day).clone();
    let end = SExpr::Binary(
        SqlOp::Concat,
        Box::new(day.clone()),
        Box::new(SExpr::Str("U".into())),
    );
    match op {
        SqlOp::Eq => vec![bound(SqlOp::Ge, day), bound(SqlOp::Lt, end)],
        SqlOp::Lt => vec![bound(SqlOp::Lt, day)],
        SqlOp::Le => vec![bound(SqlOp::Lt, end)],
        SqlOp::Gt => vec![bound(SqlOp::Ge, end)],
        SqlOp::Ge => vec![bound(SqlOp::Ge, day)],
        _ => Vec::new(),
    }
}

/// Whether a date reads no row: a literal or a parameter, moved by a duration or not, or the
/// date of one. A unit of the duration may be arithmetic on these. `column` says it of a column.
fn given(e: &SExpr, column: &dyn Fn(&SExpr) -> bool) -> bool {
    let given = |x: &SExpr| given(x, column);
    match e {
        SExpr::Null | SExpr::Int(_) | SExpr::Str(_) | SExpr::Param(_) => true,
        SExpr::Column { .. } => column(e),
        SExpr::Neg(x) => given(x),
        SExpr::Binary(SqlOp::Add | SqlOp::Sub | SqlOp::Mul | SqlOp::Div | SqlOp::Mod, a, b) => {
            given(a) && given(b)
        }
        SExpr::Call(
            SqlFn::Shift
            | SqlFn::DatePart
            | SqlFn::DateOfColumn
            | SqlFn::FromEpoch
            | SqlFn::CheckedAdd
            | SqlFn::CheckedSub
            | SqlFn::CheckedMul
            | SqlFn::CheckedDiv
            | SqlFn::CheckedNeg,
            args,
        ) => args.iter().all(given),
        _ => false,
    }
}

/// `e` when it reads no row, only literals, parameters, and arithmetic on them, with each checked
/// operation in the form that reads null where it would raise.
fn rowless(e: &SExpr) -> Option<SExpr> {
    let all = |args: &[SExpr]| args.iter().map(rowless).collect::<Option<Vec<_>>>();
    Some(match e {
        SExpr::Null
        | SExpr::Int(_)
        | SExpr::Float(_)
        | SExpr::Str(_)
        | SExpr::Bool(_)
        | SExpr::Param(_) => e.clone(),
        SExpr::Neg(x) => SExpr::Neg(Box::new(rowless(x)?)),
        SExpr::Binary(op @ (SqlOp::Add | SqlOp::Sub | SqlOp::Mul | SqlOp::Div), a, b) => {
            SExpr::Binary(*op, Box::new(rowless(a)?), Box::new(rowless(b)?))
        }
        // `%` is rendered as a call that raises
        SExpr::Binary(SqlOp::Mod, a, b) => SExpr::Call(
            SqlFn::Try(crate::functions::TRY_MOD),
            vec![rowless(a)?, rowless(b)?],
        ),
        SExpr::Call(f, args) => {
            let f = match f {
                SqlFn::CheckedAdd => SqlFn::Try(crate::functions::TRY_ADD),
                SqlFn::CheckedSub => SqlFn::Try(crate::functions::TRY_SUB),
                SqlFn::CheckedMul => SqlFn::Try(crate::functions::TRY_MUL),
                SqlFn::CheckedDiv => SqlFn::Try(crate::functions::TRY_DIV),
                SqlFn::CheckedNeg => SqlFn::Try(crate::functions::TRY_NEG),
                SqlFn::Pow => SqlFn::Try(crate::functions::TRY_POW),
                SqlFn::CastReal => *f,
                _ => return None,
            };
            SExpr::Call(f, all(args)?)
        }
        _ => return None,
    })
}

/// The test of the stored type, `v < ''` or `v >= ''`, with `+v`. Another guard is left as it is.
fn unindexed(guard: &SExpr) -> SExpr {
    match guard {
        SExpr::Binary(op @ (SqlOp::Lt | SqlOp::Ge), v, text) if matches!(&**text, SExpr::Str(t) if t.is_empty()) => {
            SExpr::Binary(*op, Box::new(SExpr::Unindexed(v.clone())), text.clone())
        }
        SExpr::Binary(SqlOp::Or, a, b) => {
            SExpr::Binary(SqlOp::Or, Box::new(unindexed(a)), Box::new(unindexed(b)))
        }
        guard => guard.clone(),
    }
}

/// An expression built only from columns, literals, parameters, comparisons, and `AND`, `OR`,
/// `NOT` and `IS NULL` of those: SQLite cannot raise an error while it evaluates one.
fn cannot_fail(e: &SExpr) -> bool {
    match e {
        SExpr::Column { .. } | SExpr::Null | SExpr::Int(_) | SExpr::Float(_) | SExpr::Str(_) => {
            true
        }
        SExpr::Bool(_) | SExpr::Param(_) => true,
        // `Neg` is the minus of a float, which cannot overflow; an integer's is checked
        SExpr::Not(x) | SExpr::Neg(x) | SExpr::Unindexed(x) | SExpr::IsNull(_, x) => cannot_fail(x),
        SExpr::Binary(
            SqlOp::And
            | SqlOp::Or
            | SqlOp::Eq
            | SqlOp::Ne
            | SqlOp::Lt
            | SqlOp::Le
            | SqlOp::Gt
            | SqlOp::Ge,
            a,
            b,
        ) => cannot_fail(a) && cannot_fail(b),
        _ => false,
    }
}

/// The rank of a value's type in Cypher's order between types, for a sort key whose type is not
/// known: strings (0), then numbers (1), then null. SQLite keeps booleans as integers, lists and
/// maps as text, so those rank as numbers and strings; a blob, which a plain table can hold,
/// ranks as null. `CASE WHEN v < x'' THEN v < '' END`: SQLite orders numbers, then text, then
/// blobs, so the first test is false for a blob and null for null, and the second is
/// `is_number`. Two comparisons in place of a `CASE typeof(..)` (#432).
fn type_rank(e: SExpr) -> SExpr {
    let not_blob = SExpr::Binary(
        SqlOp::Lt,
        Box::new(e.clone()),
        Box::new(SExpr::Call(
            SqlFn::CastBlob,
            vec![SExpr::Str(String::new())],
        )),
    );
    SExpr::Case {
        subject: None,
        branches: vec![(not_blob, is_number(e))],
        otherwise: None,
    }
}

/// [`type_rank`] of a value that carries its JSON type, `kind`: maps, lists, strings, booleans,
/// numbers, and then null. Where `kind` does not tell, the value does.
fn kind_rank(kind: SExpr, value: SExpr) -> SExpr {
    let word = |w: &str| SExpr::Str(w.into());
    // (a branch of a CASE may give a kind for a null)
    let null = (SExpr::IsNull(false, Box::new(value.clone())), SExpr::Null);
    let kinds = [
        ("object", 0),
        ("array", 1),
        ("text", 2),
        ("true", 3),
        ("false", 3),
        ("integer", 4),
        ("real", 4),
    ]
    .into_iter()
    .map(|(w, rank)| (eq(kind.clone(), word(w)), SExpr::Int(rank)));
    let branches = std::iter::once(null)
        .chain(kinds)
        .chain([(is_number(value), SExpr::Int(4))])
        .collect();
    SExpr::Case {
        subject: None,
        branches,
        otherwise: Some(Box::new(SExpr::Int(2))),
    }
}

/// A value as it goes into a JSON list or map: JSON text marked as JSON, booleans as JSON.
/// A value inside a map: a date as `{"$date": text}`, a datetime as `{"$datetime": text}`, and
/// a local datetime as `{"$localdatetime": text}`, since a map has no other place for their type, and null as null; anything else as `as_json`.
fn tagged(e: SExpr, t: &Type) -> SExpr {
    let tag = match t {
        Type::Date => "$date",
        Type::DateTime => "$datetime",
        Type::LocalDateTime => "$localdatetime",
        t => return as_json(e, t),
    };
    SExpr::Call(
        SqlFn::Json,
        vec![SExpr::Case {
            subject: None,
            branches: vec![(SExpr::IsNull(false, Box::new(e.clone())), SExpr::Null)],
            otherwise: Some(Box::new(SExpr::Call(
                SqlFn::JsonObject,
                vec![SExpr::Str(tag.into()), e],
            ))),
        }],
    )
}

/// The path of what `head()` or `last()` gives.
fn end_path(f: Func) -> &'static str {
    if f == Func::Head { "$[0]" } else { "$[#-1]" }
}

/// The arguments of `coalesce()`, with those of each `coalesce()` among them that `splice`
/// takes in its place.
fn coalesced<'e>(args: &'e [Expr], splice: &dyn Fn(&Expr) -> bool) -> Vec<&'e Expr> {
    let mut out = Vec::new();
    for a in args {
        match a {
            Expr::Call(Func::Coalesce, inner) if splice(a) => {
                out.extend(coalesced(inner, splice));
            }
            a => out.push(a),
        }
    }
    out
}

fn as_json(e: SExpr, t: &Type) -> SExpr {
    if t.is_json() {
        SExpr::Call(SqlFn::Json, vec![e])
    } else if *t == Type::Boolean {
        SExpr::Call(SqlFn::JsonBool, vec![e])
    } else {
        e
    }
}
