//! The walk over the tree of one `SELECT`: it resolves each name, types each expression, refuses what is
//! not shown to mean the same in DuckDB, and writes the text that DuckDB gets. One pass does all of it, so
//! a rewrite takes its types from the same place as the rule that allows it. A node without a rule here
//! means SQLite. It carries its depth and gives up at [`MAX_DEPTH`].
//!
//! What DuckDB gets: the statement written again from the tree, every operator in brackets (so that DuckDB
//! groups it as SQLite did), and these forms written so that they keep SQLite's meaning:
//!
//! * `sum(x)` and `avg(x)` of an INTEGER or REAL expression become the aggregates of `exact_sum.rs`, which return
//!   SQLite's bits or raise (#678); `sum` of an INTEGER is `humemdb_sum_int` (#627);
//! * `a / b` of integers is `a // NULLIF(b, 0)`: both truncate, a zero divisor is NULL in SQLite where
//!   DuckDB raises, and `-2^63 / -1` raises in DuckDB where SQLite gives a REAL (#627);
//! * `a / b` with a REAL among them is `a / NULLIF(b, 0)`, a part of such a chain;
//! * `LIKE` of a column against a written pattern compares both in lower case ASCII;
//! * `date` and `strftime` are a part of the text of a date, or of the text of a timestamp made from an epoch, and
//!   `julianday` is the division SQLite does, of the milliseconds it counts; a value of another form gives up;
//! * `group_concat` is `string_agg` with the same `ORDER BY`, and gives up when that order leaves two values free
//!   to change places;
//! * `sum` of a condition adds it as 0 and 1;
//! * `CAST` of a REAL to an INTEGER truncates first;
//! * `round` is `humemdb_round`, which asks SQLite;
//! * in `OVER`, `ORDER BY` says where NULL goes; where the order of tied rows decides the answer, each row
//!   first looks for a row that ties with it (`lag` and `lead` also beside it, or in the whole partition when they
//!   look further than one row) and gives up when there is one;
//! * a decimal literal is `CAST('0.1' AS DOUBLE)`, a DOUBLE where DuckDB reads a DECIMAL (#627);
//! * an expression of `+ - *` that is a REAL is `humemdb_nan_null(expr)`: `0 * inf` and `inf - inf` have no
//!   value, which is NULL in SQLite and NaN in DuckDB, where NaN is a value that sorts last, equals itself and
//!   is counted (#737). NaN passes through `+ - *`, so one wrap around the whole chain is enough.
use sqlite3_parser::ast::{
    As, CompoundOperator, CompoundSelect, Distinctness, Expr, FrameBound, FrameExclude, FrameMode,
    FromClause, FunctionCallOrder, FunctionTail, JoinConstraint, JoinOperator, JoinType,
    LikeOperator, Limit, Literal, Name, NullsOrder, OneSelect, Operator, Over, ResultColumn,
    Select, SelectTable, SortOrder, SortedColumn, UnaryOperator, With,
};

use super::{
    rules::{self, Operand},
    scope::{Alias, Catalog, Col, Scope, Seen, Source},
    types::{Ex, T, ZeroChoice},
};
use crate::Value;
use crate::exact_sum::GAVE_UP;

/// The most `SELECT`s of one compound that are written for DuckDB.
const MAX_PARTS: usize = 64;
/// Deeper than this, the statement stays on SQLite (#857: the walk is recursive, the parser is not).
pub const MAX_DEPTH: usize = 200;
/// SQLite refuses a `LIKE` pattern longer than this many bytes.
const MAX_PATTERN: usize = 50_000;
const UPPER: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
const LOWER: &str = "abcdefghijklmnopqrstuvwxyz";
/// A date that SQLite and the text agree on: a day that its month has, and no time that rolls over to the next.
const DATE: &str = "([0-9]{4}-((0[1-9]|1[0-2])-(0[1-9]|1[0-9]|2[0-8])|(0[13-9]|1[0-2])-(29|30)|(0[13578]|1[02])-31)|([0-9]{2}(0[48]|[2468][048]|[13579][26])|([02468][048]|[13579][26])00)-02-29)([ T]([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9]){0,1}){0,1}";
/// The seconds since 1970 of the first and the last moment of the years 1 to 9999.
const EPOCHS: (i64, i64) = (-62_135_596_800, 253_402_300_799);
/// The milliseconds of SQLite's Julian day number at 1970-01-01 00:00, as SQLite counts a time.
const JULIAN_1970_MS: i64 = 210_866_760_000_000;
/// A `group_concat` of this many bytes or more is left to SQLite, which refuses one whose bytes and the NUL after
/// them pass its limit: this in a restricted database and larger in others. DuckDB has none.
const MAX_CONCAT: i32 = 128 << 20;
/// The most `humemdb_nan_null` inside one another that the text inside one more may hold.
const MAX_WRAPS: usize = 8;
const TOO_DEEP: &str = "the statement is nested too deeply to check";

/// The start of the names that the walk makes up. A statement that holds it is not walked (`parse.rs`).
pub const GENERATED: &str = "_hdb_src";

type R<T> = Result<T, String>;

/// A typed expression and the text that DuckDB gets for it.
struct Node {
    ex: Ex,
    sql: String,
}

struct Walk<'c> {
    catalog: &'c Catalog,
    params: &'c [Value],
    /// The subqueries without a name that have been given one.
    generated: usize,
    /// The position of the next `?` in the order of the text.
    next_param: usize,
    seen: Seen,
    /// The number of `SELECT`s around the one being walked.
    nested: usize,
    /// Some `HAVING` that DuckDB may decide without the groups.
    decided_having: bool,
    /// Some value of the answer may be one of several equal REALs, which the engines need not pick alike: `min`,
    /// `max`, a grouping, a duplicate removal, or a sort over a REAL. `0.0` and `-0.0` are such values (#1407).
    zero_choice: bool,
    /// The statement can make a `-0.0` of its own: a `*` or `/` of REALs, `round`, or a written `-0.0`. A `+` and a
    /// `-` give one only from one (`-x` is written as `0 - x`), and `sum` starts at `0.0`.
    makes_negative_zero: bool,
    /// The `avg`s written in the statement: one over another divides a tiny value again (see [`AVERAGES_MAX`]).
    averages: usize,
    /// The expression being walked is an operand of a chain of `+ - *`, which is wrapped as a whole.
    chain: bool,
    /// The columns named so far that no aggregate has taken: the address of the scope that has the column,
    /// and the column as written for DuckDB.
    loose: Vec<(usize, String)>,
    /// The `GROUP BY` terms, while `HAVING` and `ORDER BY` of their `SELECT` are walked: such an expression is grouped.
    grouping: Vec<String>,
    /// How many `EXISTS`, `IN`, and scalar subqueries are around what is walked.
    in_expression: usize,
    /// The names of `WITH` that are seen here, the innermost last.
    ctes: Vec<Cte>,
    /// The tables of `WITH` that have been written, for the name of the next one.
    named_ctes: usize,
    /// The outer joins walked so far, a table of `WITH` counted each time it is read.
    outer_joins: usize,
    /// The expressions whose value the answer holds for every group: where a `group_concat` may stand. SQLite
    /// raises on a text over its limit while it adds the rows, and DuckDB checks the length only of a value that
    /// it reads.
    answered: Vec<usize>,
}

/// A name of a `WITH`. Its table gets a name of the router's own in the text for DuckDB, so that DuckDB resolves
/// no name of `WITH` itself: it would take a table of the schema where SQLite takes a later table of the same
/// `WITH`.
struct Cte {
    name: String,
    /// `None` while its own body, or that of an earlier one of the same `WITH`, is walked: SQLite reads this one
    /// there, not a table of that name further out.
    def: Option<CteDef>,
}

#[derive(Clone)]
struct CteDef {
    sql: String,
    cols: Vec<Col>,
    seen: Seen,
    outer_join: bool,
    read: bool,
}

/// The most `avg`s of a statement through which a value of at least 2^-500 in magnitude cannot be divided down to
/// `-0.0` (`analytics.rs`, `can_sign_a_zero`). With more, the read counts as one that may compute a `-0.0`.
const AVERAGES_MAX: usize = 4;

/// The text DuckDB gets for one `SELECT` and its [`ZeroChoice`], or why it stays on SQLite.
pub fn statement(s: &Select<'_>, params: &[Value], catalog: &Catalog) -> R<(String, ZeroChoice)> {
    let mut walk = Walk {
        catalog,
        params,
        generated: 0,
        next_param: 0,
        seen: Seen::default(),
        nested: 0,
        decided_having: false,
        zero_choice: false,
        makes_negative_zero: false,
        averages: 0,
        chain: false,
        loose: Vec::new(),
        grouping: Vec::new(),
        in_expression: 0,
        ctes: Vec::new(),
        named_ctes: 0,
        outer_joins: 0,
        answered: Vec::new(),
    };
    let (_, sql) = walk.select(s, None, false, 0)?;
    // `HAVING` that DuckDB can decide without the groups drops the sums of integers with them (#738, #768)
    if walk.seen.int_sum && walk.decided_having {
        return Err("a sum of integers beside a HAVING that DuckDB may decide without the groups, where SQLite adds the sum".into());
    }
    let makes = walk.makes_negative_zero || walk.averages > AVERAGES_MAX;
    let zero = match (walk.zero_choice, makes) {
        (false, _) => ZeroChoice::None,
        (true, false) => ZeroChoice::OfTheData,
        (true, true) => ZeroChoice::OfAny,
    };
    Ok((sql, zero))
}

/// A term of `ORDER BY` with its direction.
fn sorted(mut term: String, t: &SortedColumn<'_>) -> String {
    match t.order {
        Some(SortOrder::Asc) => term.push_str(" ASC"),
        Some(SortOrder::Desc) => term.push_str(" DESC"),
        None => {}
    }
    match t.nulls {
        Some(NullsOrder::First) => term.push_str(" NULLS FIRST"),
        Some(NullsOrder::Last) => term.push_str(" NULLS LAST"),
        None => {}
    }
    term
}

/// Whether SQLite surely finds the result column at `at` of the first part by its name. Over two sources or
/// more, `a.x` is found by `x` only while no other source has an `x`; if one does, SQLite looks for the name in the
/// next part, and may sort by another column.
fn surely_named(first: &OneSelect<'_>, at: usize) -> bool {
    let OneSelect::Select { columns, from, .. } = first else {
        return false;
    };
    let one_source = from.as_ref().is_none_or(|f| {
        f.joins.as_ref().is_none_or(|j| j.is_empty())
            && !matches!(f.select, Some(SelectTable::Sub(..)))
    });
    // `*` moves the places, and may give the name of a column of two sources
    one_source
        || !columns
            .iter()
            .any(|c| matches!(c, ResultColumn::Star | ResultColumn::TableStar(_)))
            && matches!(
                columns.get(at),
                Some(ResultColumn::Expr(_, Some(_)) | ResultColumn::Expr(Expr::Id(_), _))
            )
}

/// The column that a term of `ORDER BY` of a compound `SELECT` sorts by: its number, or a name that the first part
/// has there and no part has at another place. SQLite looks for a name in one part after another, and takes an
/// expression when it is written as a result column of one; only the plain cases are read.
fn compound_sort_column(e: &Expr<'_>, cols: &[Col], later: &[Vec<String>]) -> R<usize> {
    let at = match e {
        Expr::Literal(Literal::Numeric(n)) => n
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=cols.len()).contains(n)),
        Expr::Id(_) | Expr::Name(_) => lone_name(e).and_then(|name| {
            let mut found = cols.iter().enumerate().filter(|(_, c)| c.name == name);
            let at = found.next()?.0;
            let elsewhere = later
                .iter()
                .enumerate()
                .any(|(other, names)| other != at && names.contains(&name));
            (found.next().is_none() && !elsewhere).then_some(at + 1)
        }),
        _ => None,
    };
    at.ok_or_else(|| {
        "`ORDER BY` of a compound SELECT by other than a column number or a column name of its first part".into()
    })
}

/// Whether the first part has the column `name` under another alias too, as `SELECT g AS k, g` does. SQLite takes
/// `ORDER BY g` as an alias, and else as the first result column that holds the expression `g`, which may be `k`.
fn under_another_alias(first: &OneSelect<'_>, name: &str) -> bool {
    let OneSelect::Select { columns, .. } = first else {
        return false;
    };
    let mut other = false;
    for c in columns.iter() {
        if let ResultColumn::Expr(e, Some(alias)) = c {
            if name_of(alias_name(alias).0) == name {
                return false;
            }
            other |= match unbracketed(e) {
                Expr::Id(i) => name_of(i.0) == name,
                Expr::Name(n) | Expr::Qualified(_, n) | Expr::DoublyQualified(_, _, n) => {
                    name_of(n.0) == name
                }
                _ => false,
            };
        }
    }
    other
}

/// Whether DuckDB may give another column of the subquery the name `name`: it calls a second `id` `id_1`, and a column
/// that was called `id_1` then `id_1_1`.
fn renamed_to(name: &str, cols: &[Col]) -> bool {
    let mut seen = std::collections::HashSet::new();
    cols.iter()
        .filter(|c| c.name != "\0" && !seen.insert(c.name.as_str()))
        .filter_map(|twice| name.strip_prefix(twice.name.as_str()))
        .any(|rest| rest.starts_with('_') && rest.bytes().all(|b| b == b'_' || b.is_ascii_digit()))
}

/// The name without its quotes, lowercase.
pub(super) fn name_of(raw: &str) -> String {
    let b = raw.as_bytes();
    let inner = match (b.first(), raw.len()) {
        (Some(b'"'), 2..) => raw[1..raw.len() - 1].replace("\"\"", "\""),
        (Some(b'`'), 2..) => raw[1..raw.len() - 1].replace("``", "`"),
        (Some(b'['), 2..) => raw[1..raw.len() - 1].to_string(),
        (Some(b'\''), 2..) => raw[1..raw.len() - 1].replace("''", "'"),
        _ => raw.to_string(),
    };
    // as SQLite matches names, and `lower()` in the catalog: ASCII only
    inner.to_ascii_lowercase()
}

/// A name of the statement as DuckDB gets it: always in double quotes, so that no word means anything else.
fn ident(raw: &str) -> R<String> {
    if raw.starts_with('\'') {
        return Err("a name written as a string literal is not read".into());
    }
    let lower = name_of(raw);
    if lower.starts_with("sqlite_") {
        return Err(format!(
            "`{lower}` is a SQLite system table, which the copy does not mirror"
        ));
    }
    let inner = match (raw.as_bytes().first(), raw.len()) {
        (Some(b'"'), 2..) => raw[1..raw.len() - 1].replace("\"\"", "\""),
        (Some(b'`'), 2..) => raw[1..raw.len() - 1].replace("``", "`"),
        (Some(b'['), 2..) => raw[1..raw.len() - 1].to_string(),
        _ => raw.to_string(),
    };
    Ok(quoted(&inner))
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The name of an expression that is one bare name, in brackets or not.
fn lone_name(e: &Expr<'_>) -> Option<String> {
    match unbracketed(e) {
        Expr::Id(i) => Some(name_of(i.0)),
        Expr::Name(n) => Some(name_of(n.0)),
        _ => None,
    }
}

/// How many calls of `humemdb_nan_null` stand inside one another at the deepest place of the text.
fn wraps_deep(sql: &str) -> usize {
    let (mut open, mut quote) = (Vec::new(), None);
    let (mut now, mut most) = (0, 0);
    for (at, c) in sql.char_indices() {
        match (quote, c) {
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => {
                let wrap = sql[..at].ends_with("humemdb_nan_null");
                open.push(wrap);
                now += usize::from(wrap);
                most = most.max(now);
            }
            (None, ')') => now -= usize::from(open.pop().unwrap_or(false)),
            _ => {}
        }
    }
    most
}

/// A checked time value of a date function.
struct Moment {
    /// The column or the written date, as DuckDB gets it.
    value: String,
    /// The condition under which the value is one that SQLite and DuckDB read alike.
    usual: String,
    /// The value is seconds since 1970, not text.
    epoch: bool,
    /// What another value is, for the reason.
    other: &'static str,
}

impl Moment {
    /// The time as text, `YYYY-MM-DD` first.
    fn text(&self) -> String {
        if self.epoch {
            format!("CAST(make_timestamp({} * 1000000) AS VARCHAR)", self.value)
        } else {
            self.value.clone()
        }
    }

    /// `result`, of the type `t`, for a NULL or a usual value; any other gives up.
    fn node(&self, t: T, result: &str) -> Node {
        let Moment {
            value,
            usual,
            other,
            ..
        } = self;
        Node {
            ex: Ex::new(t),
            sql: format!(
                "(CASE WHEN {value} IS NULL THEN NULL WHEN {usual} THEN {result} ELSE error('{GAVE_UP}{other}') END)"
            ),
        }
    }
}

/// Whether a written text, quotes included, is a date as [`DATE`] takes one.
fn written_date(raw: &str) -> bool {
    let Some(text) = raw.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')) else {
        return false;
    };
    let b = text.as_bytes();
    // `d` is a digit; every other byte is itself, with `T` also for the space
    let shaped = |shape: &[u8]| {
        b.len() == shape.len()
            && b.iter().zip(shape).all(|(c, s)| match s {
                b'd' => c.is_ascii_digit(),
                b' ' => matches!(c, b' ' | b'T'),
                s => c == s,
            })
    };
    if !(shaped(b"dddd-dd-dd") || shaped(b"dddd-dd-dd dd:dd") || shaped(b"dddd-dd-dd dd:dd:dd")) {
        return false;
    }
    let number = |from: usize, to: usize| {
        text.get(from..to)
            .map_or(0, |d| d.parse::<u32>().unwrap_or(u32::MAX))
    };
    let (year, month, day) = (number(0, 4), number(5, 7), number(8, 10));
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => 0,
    };
    (1..=days).contains(&day) && number(11, 13) < 24 && number(14, 16) < 60 && number(17, 19) < 60
}

/// Which node of the tree an expression is.
fn address(e: &Expr<'_>) -> usize {
    std::ptr::from_ref(e) as usize
}

/// The expression whose value a result column holds for every group: the column itself, or the first argument of a
/// `coalesce` there.
fn whole_value<'a, 'b>(e: &'a Expr<'b>) -> &'a Expr<'b> {
    match unbracketed(e) {
        Expr::FunctionCall {
            name,
            args: Some(args),
            ..
        } if choosing(name.0) && !args.is_empty() => unbracketed(&args[0]),
        e => e,
    }
}

/// A `CASE` whose results are each a written `0`, `1`, or NULL.
fn zero_or_one(e: &Expr<'_>) -> bool {
    let Expr::Case {
        when_then_pairs,
        else_expr,
        ..
    } = unbracketed(e)
    else {
        return false;
    };
    let small = |e: &Expr<'_>| match unbracketed(e) {
        Expr::Literal(Literal::Numeric(n)) => matches!(*n, "0" | "1"),
        Expr::Literal(Literal::Null) => true,
        _ => false,
    };
    when_then_pairs.iter().all(|(_, then)| small(then)) && else_expr.is_none_or(small)
}

/// `coalesce` or `ifnull`.
fn choosing(name: &str) -> bool {
    name.eq_ignore_ascii_case("coalesce") || name.eq_ignore_ascii_case("ifnull")
}

/// A written integer `0`.
fn zero(e: &Expr<'_>) -> bool {
    matches!(unbracketed(e), Expr::Literal(Literal::Numeric(n)) if *n == "0")
}

/// The text of an expression without the brackets around all of it.
fn without_brackets(mut sql: &str) -> &str {
    while let Some(inside) = sql.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
        // the first and the last bracket are a pair only if no other closes the first one
        let (mut open, mut quote) = (0i32, None);
        for c in inside.chars() {
            match (quote, c) {
                (Some(q), _) if c == q => quote = None,
                (Some(_), _) => {}
                (None, '\'' | '"') => quote = Some(c),
                (None, '(') => open += 1,
                (None, ')') => open -= 1,
                _ => {}
            }
            if open < 0 {
                return sql;
            }
        }
        sql = inside;
    }
    sql
}

fn alias_name<'a, 'b>(a: &'a As<'b>) -> &'a Name<'b> {
    match a {
        As::As(n) | As::Elided(n) => n,
    }
}

/// The expression without brackets around it.
fn unbracketed<'a, 'b>(mut e: &'a Expr<'b>) -> &'a Expr<'b> {
    while let Expr::Parenthesized(v) = e
        && v.len() == 1
    {
        e = &v[0];
    }
    e
}

/// Whether the result column that a sort term names by its number is a REAL; `None` for another term.
fn real_column(term: &Expr<'_>, cols: &[Col]) -> Option<bool> {
    let Expr::Literal(Literal::Numeric(n)) = unbracketed(term) else {
        return None;
    };
    let at = n.parse::<usize>().ok()?.checked_sub(1)?;
    cols.get(at).map(|c| c.ex.t == T::Real)
}

/// The expression without brackets around it and signs before it.
fn bare<'a, 'b>(mut e: &'a Expr<'b>) -> &'a Expr<'b> {
    loop {
        e = match e {
            Expr::Parenthesized(v) if v.len() == 1 => &v[0],
            Expr::Unary(UnaryOperator::Negative | UnaryOperator::Positive, x) => x,
            _ => return e,
        };
    }
}

fn operand(e: &Expr<'_>, ex: Ex) -> Operand {
    let exact = match bare(e) {
        Expr::Literal(Literal::Numeric(_)) | Expr::Variable(_) => true,
        Expr::FunctionCall { name, .. } | Expr::FunctionCallStar { name, .. } => {
            name_of(name.0) == "count"
        }
        // two written integers, each below 10^15, so their sum is below 2^53
        Expr::Binary(l, Operator::Add | Operator::Subtract, r) => [l, r].iter().all(|x| {
            matches!(bare(x), Expr::Literal(Literal::Numeric(n)) if n.len() < 16 && !n.contains(['.', 'e', 'E']))
        }),
        _ => false,
    };
    Operand { ex, exact }
}

fn parameter(p: &Value) -> Ex {
    match p {
        Value::Integer(_) => Ex::new(T::Integer),
        Value::Boolean(_) => Ex::CONDITION,
        Value::Real(_) => Ex::new(T::Real),
        Value::Text(_) | Value::Date(_) | Value::DateTime(_) => Ex::new(T::Text),
        Value::Blob(_) => Ex::new(T::Blob),
        Value::Null => Ex::new(T::Null),
        // no SQL value: the statement cannot be bound
        Value::List(_) | Value::Map(_) | Value::Entity(_) => Ex::UNKNOWN,
    }
}

/// Integer literals, parameters, `+ - *`, signs, and brackets.
fn constant(e: &Expr<'_>) -> bool {
    match e {
        Expr::Literal(Literal::Numeric(n)) => !n.contains(['.', 'e', 'E']),
        Expr::Variable(_) => true,
        Expr::Unary(UnaryOperator::Negative | UnaryOperator::Positive, x) => constant(x),
        Expr::Parenthesized(v) => v.len() == 1 && constant(&v[0]),
        Expr::Cast { expr, .. } => constant(expr),
        Expr::Binary(l, Operator::Add | Operator::Subtract | Operator::Multiply, r) => {
            constant(l) && constant(r)
        }
        _ => false,
    }
}

/// Whether the expression holds a `+`, `-`, or `*` of two operands (inside brackets, calls, and subqueries too).
fn has_arithmetic(e: &Expr<'_>) -> bool {
    match e {
        Expr::Binary(_, Operator::Add | Operator::Subtract | Operator::Multiply, _) => true,
        Expr::Binary(l, _, r) => has_arithmetic(l) || has_arithmetic(r),
        Expr::Unary(_, x) | Expr::IsNull(x) | Expr::NotNull(x) | Expr::Cast { expr: x, .. } => {
            has_arithmetic(x)
        }
        Expr::Parenthesized(v) => v.iter().any(has_arithmetic),
        Expr::FunctionCall { args, .. } => args.iter().flat_map(|a| a.iter()).any(has_arithmetic),
        Expr::Between {
            lhs, start, end, ..
        } => has_arithmetic(lhs) || has_arithmetic(start) || has_arithmetic(end),
        Expr::InList { lhs, rhs, .. } => {
            has_arithmetic(lhs) || rhs.iter().flat_map(|r| r.iter()).any(has_arithmetic)
        }
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            base.iter().chain(else_expr).any(|e| has_arithmetic(e))
                || when_then_pairs
                    .iter()
                    .any(|(w, t)| has_arithmetic(w) || has_arithmetic(t))
        }
        // whatever a subquery computes may overflow
        Expr::InSelect { .. } | Expr::Exists(_) | Expr::Subquery(_) => true,
        _ => false,
    }
}

/// The factors of a product, counted as constants and others: brackets that hold only a product are opened.
fn factors(e: &Expr<'_>, constants: &mut usize, others: &mut usize) {
    let mut x = e;
    while let Expr::Unary(UnaryOperator::Negative | UnaryOperator::Positive, inner) = x {
        x = inner;
    }
    if constant(x) {
        *constants += 1;
        return;
    }
    match unbracketed(x) {
        Expr::Binary(l, Operator::Multiply, r) => {
            factors(l, constants, others);
            factors(r, constants, others);
        }
        _ => *others += 1,
    }
}

/// The number of `?` in an expression, in the order of the text.
fn params_in(e: &Expr<'_>, depth: usize) -> R<usize> {
    if depth > MAX_DEPTH {
        return Err(TOO_DEEP.into());
    }
    let d = depth + 1;
    let all =
        |v: &[Expr<'_>]| -> R<usize> { v.iter().try_fold(0, |n, e| Ok(n + params_in(e, d)?)) };
    Ok(match e {
        Expr::Variable(_) => 1,
        Expr::Unary(_, x) | Expr::IsNull(x) | Expr::NotNull(x) => params_in(x, d)?,
        Expr::Binary(l, _, r) => params_in(l, d)? + params_in(r, d)?,
        Expr::Parenthesized(v) => all(v)?,
        Expr::Between {
            lhs, start, end, ..
        } => params_in(lhs, d)? + params_in(start, d)? + params_in(end, d)?,
        Expr::InList { lhs, rhs, .. } => params_in(lhs, d)? + all(rhs.unwrap_or_default())?,
        Expr::InSelect { lhs, rhs, .. } => params_in(lhs, d)? + params_in_select(rhs, d)?,
        Expr::Exists(s) | Expr::Subquery(s) => params_in_select(s, d)?,
        Expr::FunctionCall {
            args, filter_over, ..
        } => all(args.unwrap_or_default())? + params_in_tail(filter_over.as_ref(), d)?,
        Expr::FunctionCallStar { filter_over, .. } => params_in_tail(filter_over.as_ref(), d)?,
        Expr::Cast { expr, .. } => params_in(expr, d)?,
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            let escape = escape.map_or(Ok(0), |e| params_in(e, d))?;
            params_in(lhs, d)? + params_in(rhs, d)? + escape
        }
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            let mut n = 0;
            for e in base.iter().chain(else_expr) {
                n += params_in(e, d)?;
            }
            for (w, t) in when_then_pairs.iter() {
                n += params_in(w, d)? + params_in(t, d)?;
            }
            n
        }
        // the other nodes have no rule: the walk refuses the statement
        _ => 0,
    })
}

/// The `?` of the `FILTER` behind a call; a statement with one inside `OVER` is refused.
fn params_in_tail(tail: Option<&FunctionTail<'_>>, depth: usize) -> R<usize> {
    tail.and_then(|t| t.filter_clause)
        .map_or(Ok(0), |e| params_in(e, depth))
}

fn params_in_select(s: &Select<'_>, depth: usize) -> R<usize> {
    if depth > MAX_DEPTH {
        return Err(TOO_DEEP.into());
    }
    let mut n = 0;
    for c in s.with.iter().flat_map(|w| w.ctes.iter()) {
        n += params_in_select(c.select, depth + 1)?;
    }
    let parts = s
        .body
        .compounds
        .iter()
        .flat_map(|v| v.iter())
        .map(|c| &c.select);
    for part in std::iter::once(&s.body.select).chain(parts) {
        n += params_in_core(part, depth)?;
    }
    for t in s.order_by.iter().flat_map(|o| o.iter()) {
        n += params_in(&t.expr, depth)?;
    }
    if let Some(l) = s.limit {
        n += params_in(&l.expr, depth)?;
        if let Some(o) = &l.offset {
            n += params_in(o, depth)?;
        }
    }
    Ok(n)
}

fn params_in_core(select: &OneSelect<'_>, depth: usize) -> R<usize> {
    let mut n = 0;
    if let OneSelect::Select {
        columns,
        from,
        where_clause,
        group_by,
        having,
        ..
    } = select
    {
        for c in columns.iter() {
            if let ResultColumn::Expr(e, _) = c {
                n += params_in(e, depth)?;
            }
        }
        if let Some(from) = from {
            n += params_in_from(from, depth)?;
        }
        if let Some(e) = where_clause {
            n += params_in(e, depth)?;
        }
        for e in group_by.iter().flat_map(|g| g.iter()) {
            n += params_in(e, depth)?;
        }
        if let Some(e) = having {
            n += params_in(e, depth)?;
        }
    }
    Ok(n)
}

fn params_in_from(from: &FromClause<'_>, depth: usize) -> R<usize> {
    if depth > MAX_DEPTH {
        return Err(TOO_DEEP.into());
    }
    let table = |t: &SelectTable<'_>| -> R<usize> {
        match t {
            SelectTable::Select(s, _) => params_in_select(s, depth + 1),
            SelectTable::Sub(f, _) => params_in_from(f, depth + 1),
            _ => Ok(0),
        }
    };
    let mut n = 0;
    if let Some(t) = from.select {
        n += table(t)?;
    }
    for join in from.joins.iter().flatten() {
        n += table(&join.table)?;
        if let Some(JoinConstraint::On(e)) = &join.constraint {
            n += params_in(e, depth)?;
        }
    }
    Ok(n)
}

/// An `ON` condition, typed once all sources of its `FROM` are known.
struct On<'e, 'b> {
    expr: &'e Expr<'b>,
    first_param: usize,
    /// The place in the text of `FROM` where the text of the condition goes.
    at: usize,
    /// The sources that are joined where the condition stands.
    joined: std::ops::Range<usize>,
}

impl Walk<'_> {
    fn enter(&self, depth: usize) -> R<usize> {
        let d = depth + 1;
        if d > MAX_DEPTH {
            return Err(TOO_DEEP.into());
        }
        Ok(d)
    }

    /// Run `f` and give back what its part of the statement holds, which the parts around it hold too.
    fn part<T>(&mut self, f: impl FnOnce(&mut Self) -> R<T>) -> R<(T, Seen)> {
        let outer = std::mem::take(&mut self.seen);
        let out = f(self);
        let inner = self.seen;
        self.seen = outer;
        self.seen.add(inner);
        Ok((out?, inner))
    }

    fn select(
        &mut self,
        s: &Select<'_>,
        outer: Option<&Scope<'_>>,
        exists: bool,
        depth: usize,
    ) -> R<(Vec<Col>, String)> {
        let depth = self.enter(depth)?;
        let top = self.nested == 0;
        self.nested += 1;
        let aggregate = self.seen.aggregate;
        let (out, seen) = self.part(|w| w.query(s, outer, top, exists, depth))?;
        self.nested -= 1;
        // an aggregate inside a subquery does not group the `SELECT` around it
        if !top {
            self.seen.aggregate = aggregate;
        }
        // a sum in a subquery, a derived table among them, may never be evaluated (#738)
        if !top && seen.int_sum {
            return Err("a sum of integers in a subquery: DuckDB may never evaluate it, where SQLite adds it and raises on an overflow".into());
        }
        Ok(out)
    }

    /// A `SELECT` with its `WITH`, whose tables are seen in all of it and nowhere else.
    fn query(
        &mut self,
        s: &Select<'_>,
        outer: Option<&Scope<'_>>,
        top: bool,
        exists: bool,
        depth: usize,
    ) -> R<(Vec<Col>, String)> {
        let Some(with) = &s.with else {
            return self.body(s, outer, top, exists, depth);
        };
        let base = self.ctes.len();
        let mut sql = self.with(with, depth)?;
        let (cols, body) = self.body(s, outer, top, exists, depth)?;
        // SQLite never looks into a table that nothing reads, which DuckDB would check, and may refuse
        if self
            .ctes
            .drain(base..)
            .any(|c| c.def.is_none_or(|d| !d.read))
        {
            return Err(
                "a table of `WITH` that nothing reads, which SQLite never looks into".into(),
            );
        }
        sql.push_str(&body);
        Ok((cols, sql))
    }

    /// The text of a `WITH`, whose names are pushed on `ctes`. A body sees no column of a `SELECT` around it.
    fn with(&mut self, with: &With<'_>, depth: usize) -> R<String> {
        if with.recursive {
            return Err("`WITH RECURSIVE` is not checked".into());
        }
        let base = self.ctes.len();
        for c in with.ctes {
            let name = name_of(c.tbl_name.0);
            if self.ctes[base..].iter().any(|o| o.name == name) {
                return Err(format!("two tables of `WITH` are called `{name}`"));
            }
            self.ctes.push(Cte { name, def: None });
        }
        let around = std::mem::take(&mut self.grouping);
        let mut texts = Vec::new();
        for (i, c) in with.ctes.iter().enumerate() {
            ident(c.tbl_name.0)?;
            let joins = self.outer_joins;
            let ((mut cols, body), mut seen) =
                self.part(|w| w.select(c.select, None, false, depth))?;
            seen.aggregate = false;
            self.named_ctes += 1;
            let sql = format!("{GENERATED}w{}", self.named_ctes);
            let mut text = quoted(&sql);
            if let Some(names) = c.columns {
                if names.len() != cols.len() {
                    return Err("`WITH` names another number of columns than its SELECT has".into());
                }
                let mut written = Vec::new();
                for (at, n) in names.iter().enumerate() {
                    if n.collation_name.is_some() || n.order.is_some() {
                        return Err(
                            "a collation or an order among the column names of `WITH`".into()
                        );
                    }
                    written.push(ident(n.col_name.0)?);
                    cols[at].name = name_of(n.col_name.0);
                }
                text.push_str(&format!("({})", written.join(", ")));
            }
            texts.push(format!("{text} AS ({body})"));
            self.ctes[base + i].def = Some(CteDef {
                sql,
                cols,
                seen,
                outer_join: self.outer_joins > joins,
                read: false,
            });
        }
        self.grouping = around;
        Ok(format!("WITH {} ", texts.join(", ")))
    }

    /// The table of a `WITH` that the name `table` of a `FROM` means, `None` when it means a table of the schema.
    fn with_table(&mut self, table: &str) -> R<Option<CteDef>> {
        let Some(cte) = self.ctes.iter_mut().rev().find(|c| c.name == table) else {
            return Ok(None);
        };
        let Some(def) = &mut cte.def else {
            return Err(format!(
                "`{table}` is a table of `WITH` that reads itself or a later one"
            ));
        };
        def.read = true;
        let def = def.clone();
        if def.seen.compound && self.in_expression > 0 {
            return Err("a compound SELECT in a subquery of an expression is not checked".into());
        }
        if def.outer_join {
            // the outer join of a subquery of an expression, wherever it is written (duckdb/duckdb#30364)
            if self.in_expression > 0 {
                return Err(
                    "an outer join in a subquery of an expression: DuckDB can lose rows there"
                        .into(),
                );
            }
            self.outer_joins += 1;
        }
        self.seen.add(def.seen);
        Ok(Some(def))
    }

    /// What follows a `WITH`: one `SELECT`, or several joined by `UNION`, `INTERSECT`, and `EXCEPT`.
    fn body(
        &mut self,
        s: &Select<'_>,
        outer: Option<&Scope<'_>>,
        top: bool,
        exists: bool,
        depth: usize,
    ) -> R<(Vec<Col>, String)> {
        match &s.body.compounds {
            Some(rest) => self.compound(s, rest, outer, depth),
            None => self.core(
                &s.body.select,
                s.order_by,
                s.limit,
                outer,
                top,
                exists,
                depth,
            ),
        }
    }

    /// Both engines compare the rows of a compound `SELECT` alike once each column has one type on every side:
    /// NULL equals NULL, `-0.0` equals `0.0`, and text is compared by its bytes. SQLite keeps each value's own
    /// type, where DuckDB casts a column to one type, and reads the operators from left to right, where DuckDB
    /// binds `INTERSECT` first. Without `ORDER BY` the rows have no order.
    fn compound(
        &mut self,
        s: &Select<'_>,
        rest: &[CompoundSelect<'_>],
        outer: Option<&Scope<'_>>,
        depth: usize,
    ) -> R<(Vec<Col>, String)> {
        if self.in_expression > 0 {
            return Err("a compound SELECT in a subquery of an expression is not checked".into());
        }
        if rest.len() >= MAX_PARTS {
            return Err("a compound SELECT of too many parts to check".into());
        }
        // the columns, and the names that each later part has at each place
        let (mut cols, first) = self.part_of_compound(&s.body.select, outer, depth)?;
        let mut later: Vec<Vec<String>> = vec![Vec::new(); cols.len()];
        let mut sql = format!("({first})");
        // an operator that keeps one of equal rows
        let mut removes = false;
        // an operator that DuckDB binds after `INTERSECT` is in the text
        let mut looser = false;
        for part in rest {
            let (more, text) = self.part_of_compound(&part.select, outer, depth)?;
            if more.len() != cols.len() {
                return Err(
                    "the parts of a compound SELECT have different numbers of columns".into(),
                );
            }
            for (at, (col, other)) in cols.iter_mut().zip(more).enumerate() {
                col.ex = rules::same_column(col.ex, other.ex)?;
                col.seen.add(other.seen);
                later[at].push(other.name);
            }
            let op = match part.operator {
                CompoundOperator::Union => "UNION",
                CompoundOperator::UnionAll => "UNION ALL",
                CompoundOperator::Except => "EXCEPT",
                CompoundOperator::Intersect => {
                    if std::mem::take(&mut looser) {
                        sql = format!("({sql})");
                    }
                    "INTERSECT"
                }
            };
            looser |= part.operator != CompoundOperator::Intersect;
            removes |= part.operator != CompoundOperator::UnionAll;
            sql.push_str(&format!(" {op} ({text})"));
        }
        // a text of the copy begins with a word, and here `ORDER BY` and `LIMIT` are those of the whole
        let mut sql = format!(
            "SELECT * FROM ({sql}) AS {}",
            quoted(&format!("{GENERATED}u"))
        );
        if let Some(order) = s.order_by {
            let mut terms = Vec::new();
            for t in order {
                let at = compound_sort_column(&t.expr, &cols, &later)?;
                if !matches!(t.expr, Expr::Literal(_)) && !surely_named(&s.body.select, at - 1) {
                    return Err("`ORDER BY` of a compound SELECT by a column that SQLite may not find by its name in the first part, over a join".into());
                }
                if lone_name(&t.expr).is_some_and(|n| under_another_alias(&s.body.select, &n)) {
                    return Err("`ORDER BY` of a compound SELECT by a column that the first part also has under another alias: SQLite sorts by the first of them".into());
                }
                self.zero_choice |= cols.get(at - 1).is_some_and(|c| c.ex.t == T::Real);
                terms.push(sorted(at.to_string(), t));
            }
            sql.push_str(" ORDER BY ");
            sql.push_str(&terms.join(", "));
        }
        if let Some(limit) = s.limit {
            if limit.offset.is_some() {
                return Err("`OFFSET`: neither SQLite nor DuckDB applies it in every case".into());
            }
            if s.order_by.is_none() {
                return Err("`LIMIT` without ORDER BY in a compound SELECT: the engines may keep other rows".into());
            }
            sql.push_str(" LIMIT ");
            sql.push_str(&self.count(&limit.expr)?);
        }
        self.seen.compound = true;
        // `UNION ALL` keeps every row, so it chooses none (#1407)
        self.zero_choice |= removes && cols.iter().any(|c| c.ex.t == T::Real);
        Ok((cols, sql))
    }

    fn part_of_compound(
        &mut self,
        select: &OneSelect<'_>,
        outer: Option<&Scope<'_>>,
        depth: usize,
    ) -> R<(Vec<Col>, String)> {
        let (out, seen) = self.part(|w| w.core(select, None, None, outer, false, false, depth))?;
        // DuckDB may never read one side of `INTERSECT` or `EXCEPT`
        if seen.int_sum {
            return Err("a sum of integers in a compound SELECT: DuckDB may never evaluate it, where SQLite adds it and raises on an overflow".into());
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn core(
        &mut self,
        select: &OneSelect<'_>,
        order_by: Option<&[SortedColumn<'_>]>,
        limit: Option<&Limit<'_>>,
        outer: Option<&Scope<'_>>,
        top: bool,
        exists: bool,
        depth: usize,
    ) -> R<(Vec<Col>, String)> {
        let OneSelect::Select {
            distinctness,
            columns,
            from,
            where_clause,
            group_by,
            having,
            window_clause,
        } = select
        else {
            return Err("`VALUES` does not mean the same in DuckDB".into());
        };
        if window_clause.is_some() {
            return Err("`WINDOW` does not mean the same in DuckDB".into());
        }

        // the parameters of the result columns come first in the text, and FROM is typed first
        let first_column_param = self.next_param;
        if !self.params.is_empty() {
            for c in columns.iter() {
                if let ResultColumn::Expr(e, _) = c {
                    self.next_param += params_in(e, depth)?;
                }
            }
        }
        // SQLite sees the result names in no `ON` and no result column of its own `SELECT`, and a name that
        // is only found among them there is refused
        let mut scope = Scope {
            parent: outer,
            pending: columns
                .iter()
                .filter_map(|c| match c {
                    ResultColumn::Expr(_, Some(a)) => Some(name_of(alias_name(a).0)),
                    _ => None,
                })
                .collect(),
            ..Scope::default()
        };
        let own = std::ptr::from_ref(&scope) as usize;
        let mark = self.loose.len();
        let around = std::mem::take(&mut self.grouping);
        let mut from_sql = String::new();
        if let Some(from) = from {
            let mut on = Vec::new();
            self.from(
                from,
                outer,
                depth,
                &mut scope.sources,
                &mut from_sql,
                &mut on,
            )?;
            let after = self.next_param;
            let mut written = 0;
            for c in on {
                self.next_param = c.first_param;
                scope.joined = Some(c.joined);
                let node = self.expr(c.expr, &scope, depth)?;
                rules::condition(node.ex)?;
                from_sql.insert_str(c.at + written, &node.sql);
                written += node.sql.len();
            }
            self.next_param = after;
            scope.joined = None;
        }
        let after_from = self.next_param;
        // what names of this `SELECT` stand for in `FROM` and `WHERE` is read row by row
        let mut outward = self.loose.split_off(mark);

        self.next_param = first_column_param;
        let mut cols = Vec::new();
        let mut items = Vec::new();
        let mut aliases = Vec::new();
        let mut starred = Vec::new();
        // each result column's text and the columns it names outside an aggregate
        let mut named = Vec::new();
        let (_, selected) = self.part(|w| {
            for column in columns.iter() {
                match column {
                    ResultColumn::Star => {
                        let at = cols.len();
                        let names = star(None, &scope, top, exists, &mut cols)?;
                        starred.extend(cols[at..].iter().map(|c| c.name.clone()));
                        named.extend(starred_columns(own, at, names));
                        items.push("*".to_string());
                    }
                    ResultColumn::TableStar(n) => {
                        nameable(&name_of(n.0), &scope, &scope)?;
                        let at = cols.len();
                        let names = star(Some(&name_of(n.0)), &scope, top, false, &mut cols)?;
                        starred.extend(cols[at..].iter().map(|c| c.name.clone()));
                        named.extend(starred_columns(own, at, names));
                        items.push(format!("{}.*", ident(n.0)?));
                    }
                    ResultColumn::Expr(e, alias) => {
                        // a `HAVING` or a `LIMIT` drops rows after DuckDB's aggregate and before its check
                        if top && having.is_none() && limit.is_none() {
                            w.answered.push(address(whole_value(e)));
                        }
                        // a BLOB column may leave the statement only as it is, under its own name
                        let plain = top
                            && alias.is_none()
                            && matches!(e, Expr::Id(_) | Expr::Qualified(..));
                        let (node, seen) = w.part(|w| {
                            if plain {
                                w.plain_column(e, &scope, depth)
                            } else {
                                w.expr(e, &scope, depth)
                            }
                        })?;
                        let column = match unbracketed(e) {
                            Expr::Id(i) => Some(name_of(i.0)),
                            Expr::Qualified(_, n) | Expr::DoublyQualified(_, _, n) => {
                                Some(name_of(n.0))
                            }
                            _ => None,
                        };
                        let loose = w.loose.split_off(mark);
                        named.push((cols.len(), node.sql.clone(), loose.clone()));
                        let mut item = node.sql;
                        let name = match alias.as_ref().map(alias_name) {
                            Some(a) => {
                                let name = name_of(a.0);
                                aliases.push(Alias {
                                    name: name.clone(),
                                    ex: node.ex,
                                    sql: item.clone(),
                                    seen,
                                    position: cols.len() + 1,
                                    copies: !constant(e) && params_in(e, depth)? == 0,
                                    loose,
                                });
                                item = format!("{item} AS {}", ident(a.0)?);
                                name
                            }
                            // no statement can write this name
                            None => column.unwrap_or_else(|| "\0".into()),
                        };
                        items.push(item);
                        cols.push(Col {
                            name,
                            ex: node.ex,
                            faithful: true,
                            binary: true,
                            seen,
                        });
                    }
                }
            }
            Ok(())
        })?;
        self.next_param = after_from;
        scope.aliases = aliases;
        scope.pending.clear();

        let mut sql = String::from("SELECT ");
        match distinctness {
            Some(Distinctness::Distinct) => sql.push_str("DISTINCT "),
            Some(Distinctness::All) => sql.push_str("ALL "),
            None => {}
        }
        sql.push_str(&items.join(", "));
        if from.is_some() {
            sql.push_str(" FROM ");
            sql.push_str(&from_sql);
        }
        if let Some(e) = where_clause {
            let node = self.expr(e, &scope, depth)?;
            rules::condition(node.ex)?;
            sql.push_str(" WHERE ");
            sql.push_str(&node.sql);
        }
        // the texts of the terms, without their outer brackets, and the result columns grouped by number or name
        let mut grouped = Vec::new();
        let mut by_number = Vec::new();
        if let Some(group) = group_by {
            let mut terms = Vec::new();
            for e in group.iter() {
                rules::sort_term(e)?;
                // a lone name that is no column is the result column of that name
                let alias = lone_name(e)
                    .filter(|n| scope.columns(None, n).next().is_none())
                    .and_then(|n| scope.aliases.iter().find(|a| a.name == n));
                // a bare integer literal is a column number; `(1)` is one too in both engines, and is not resolved
                let number = match (alias, e) {
                    (Some(a), _) => Some(a.position),
                    (None, Expr::Literal(Literal::Numeric(n))) => n.parse::<usize>().ok(),
                    _ => None,
                };
                terms.push(match alias {
                    Some(a) => {
                        self.seen.add(a.seen);
                        self.zero_choice |= a.ex.t == T::Real;
                        a.position.to_string()
                    }
                    None => {
                        let node = self.expr(e, &scope, depth)?;
                        self.zero_choice |= node.ex.t == T::Real;
                        node.sql
                    }
                });
                let term = terms.last().cloned().unwrap_or_default();
                // a column number stands for the result column
                by_number.extend(number);
                self.zero_choice |= real_column(e, &cols) == Some(true);
                let text = number
                    .and_then(|n| named.iter().find(|(at, ..)| at + 1 == n))
                    .map_or(term.as_str(), |(_, text, _)| text);
                grouped.push(without_brackets(text).to_string());
            }
            sql.push_str(" GROUP BY ");
            sql.push_str(&terms.join(", "));
        }
        outward.extend(self.loose.split_off(mark));
        // a `?` is positional, so two texts that hold one are not the same expression
        self.grouping = grouped
            .iter()
            .filter(|g| !g.contains('?'))
            .cloned()
            .collect();
        let mut in_having = Seen::default();
        if let Some(e) = having {
            let (node, seen) = self.part(|w| w.expr(e, &scope, depth))?;
            rules::condition(node.ex)?;
            in_having = seen;
            self.decided_having |= !seen.aggregate || seen.folds || seen.product || seen.extreme;
            sql.push_str(" HAVING ");
            sql.push_str(&node.sql);
        }
        let mut in_order = Seen::default();
        if let Some(order) = order_by {
            let (terms, seen) = self.part(|w| {
                let mut terms = Vec::new();
                for t in order {
                    rules::sort_term(&t.expr)?;
                    // `ORDER BY` takes a lone name as the result column of that name first
                    let alias =
                        lone_name(&t.expr).and_then(|n| scope.aliases.iter().find(|a| a.name == n));
                    if alias.is_some_and(|a| starred.contains(&a.name)) {
                        return Err("`ORDER BY` a result name that `*` gives too: SQLite takes the first of them".into());
                    }
                    let term = match alias {
                        Some(a) => {
                            w.seen.add(a.seen);
                            w.zero_choice |= a.ex.t == T::Real;
                            a.position.to_string()
                        }
                        None => {
                            let (node, seen) = w.part(|w| w.expr(&t.expr, &scope, depth))?;
                            w.zero_choice |=
                                real_column(&t.expr, &cols).unwrap_or(node.ex.t == T::Real);
                            // DuckDB drops a sort key that cannot change the order, and its sum with it
                            if seen.int_sum && named.iter().all(|(_, text, _)| *text != node.sql) {
                                return Err("a sum of integers only in `ORDER BY`, which DuckDB may never add".into());
                            }
                            node.sql
                        }
                    };
                    terms.push(sorted(term, t));
                }
                Ok(terms)
            })?;
            in_order = seen;
            sql.push_str(" ORDER BY ");
            sql.push_str(&terms.join(", "));
        }
        let aggregating = selected.aggregate || in_having.aggregate || group_by.is_some();
        if in_order.aggregate && !aggregating {
            return Err("an aggregate in `ORDER BY` of a SELECT that does not aggregate".into());
        }
        // DuckDB takes a column that is neither grouped nor inside an aggregate from a SELECT around this
        // one, or from any row
        let mut loose = self.loose.split_off(mark);
        self.grouping = around;
        for (at, text, names) in named {
            // a column grouped by its number needs no comparison of texts, which a `?` would not allow
            let same = !text.contains('?') && grouped.iter().any(|g| g == without_brackets(&text));
            if by_number.contains(&(at + 1)) || same {
                outward.extend(names.into_iter().filter(|(of, _)| *of != own));
            } else {
                loose.extend(names);
            }
        }
        if (aggregating || having.is_some())
            && loose
                .iter()
                .any(|(of, column)| *of == own && !grouped.contains(column))
        {
            return Err("a column that is neither grouped nor inside an aggregate, in a SELECT that aggregates".into());
        }
        outward.extend(loose.into_iter().filter(|(of, _)| *of != own));
        self.loose.extend(outward);
        self.zero_choice |= matches!(distinctness, Some(Distinctness::Distinct))
            && cols.iter().any(|c| c.ex.t == T::Real);
        // SQLite runs an `EXISTS` without its `OFFSET`, and DuckDB 2.0.1 can skip the wrong rows of a sorted read
        // (duckdb/duckdb#29016, fixed in 2.0.2.dev: that half can be looked at again with 2.0.2)
        if limit.is_some_and(|l| l.offset.is_some()) {
            return Err("`OFFSET`: neither SQLite nor DuckDB applies it in every case".into());
        }
        // SQLite gives the rows in the order of a window, which DuckDB need not keep
        if limit.is_some() && order_by.is_none() && self.seen.window {
            return Err("`LIMIT` without ORDER BY beside a window function: the engines may keep other rows".into());
        }
        // and the rows of a compound SELECT in the order of its own comparison, or of none
        if limit.is_some() && order_by.is_none() && self.seen.compound {
            return Err("`LIMIT` without ORDER BY beside a compound SELECT: the engines may keep other rows".into());
        }
        if let Some(limit) = limit {
            sql.push_str(" LIMIT ");
            sql.push_str(&self.count(&limit.expr)?);
        }
        // an `AND`, `OR`, or NULL beside a sum of integers can decide the expression without the sum (#768)
        if [selected, in_having, in_order]
            .iter()
            .any(|p| p.int_sum && p.folds)
        {
            return Err("a sum of integers beside AND, OR or a NULL operand: DuckDB may decide the expression without the sum".into());
        }
        Ok((cols, sql))
    }

    /// `LIMIT`: SQLite raises a datatype error for a NULL, text, REAL, or computed count, where DuckDB answers,
    /// so only an integer literal or an integer parameter (#651).
    fn count(&mut self, e: &Expr<'_>) -> R<String> {
        match e {
            Expr::Literal(Literal::Numeric(n)) if !n.contains(['.', 'e', 'E']) => {
                return Ok(rules::number(n)?.1);
            }
            Expr::Variable("") => {
                let k = self.next_param;
                self.next_param += 1;
                if let Some(Value::Integer(_)) = self.params.get(k) {
                    return Ok("?".into());
                }
            }
            _ => {}
        }
        Err("`limit` is not an integer literal or an integer parameter, which SQLite checks and DuckDB does not".into())
    }

    /// The sources of a `FROM` clause and its text, without the text of the `ON` conditions.
    fn from<'e, 'b>(
        &mut self,
        from: &'e FromClause<'b>,
        outer: Option<&Scope<'_>>,
        depth: usize,
        sources: &mut Vec<Source>,
        sql: &mut String,
        on: &mut Vec<On<'e, 'b>>,
    ) -> R<()> {
        let depth = self.enter(depth)?;
        // the first source that an `ON` condition from here on sees: a comma starts anew in DuckDB
        let mut first = sources.len();
        let mut comma = false;
        if let Some(t) = from.select {
            self.table(t, outer, depth, sources, sql, on)?;
        }
        for join in from.joins.iter().flatten() {
            match join.operator {
                JoinOperator::Comma => sql.push_str(", "),
                JoinOperator::TypedJoin(None) => sql.push_str(" JOIN "),
                JoinOperator::TypedJoin(Some(k)) => {
                    if k.contains(JoinType::NATURAL) {
                        return Err("`NATURAL` does not mean the same in DuckDB".into());
                    }
                    let (left, right) = (k.contains(JoinType::LEFT), k.contains(JoinType::RIGHT));
                    if (left || right) && self.in_expression > 0 {
                        // duckdb/duckdb#30364, fixed only on their main (2.1.0.dev), still wrong in
                        // 2.0.2.dev2612181210: look again with the first release that has the fix, 2.1
                        return Err("an outer join in a subquery of an expression: DuckDB can lose rows there".into());
                    }
                    if left || right {
                        self.outer_joins += 1;
                    }
                    if right && comma {
                        return Err("`RIGHT` or `FULL JOIN` after a comma: SQLite joins from left to right, DuckDB joins what follows the comma first".into());
                    }
                    sql.push_str(match (left, right) {
                        (true, true) => " FULL JOIN ",
                        (true, false) => " LEFT JOIN ",
                        (false, true) => " RIGHT JOIN ",
                        (false, false) if k.contains(JoinType::CROSS) => " CROSS JOIN ",
                        (false, false) => " JOIN ",
                    });
                }
            }
            if join.operator == JoinOperator::Comma {
                first = sources.len();
                comma = true;
            }
            self.table(&join.table, outer, depth, sources, sql, on)?;
            match &join.constraint {
                Some(JoinConstraint::On(e)) => {
                    sql.push_str(" ON ");
                    let first_param = self.next_param;
                    if !self.params.is_empty() {
                        self.next_param += params_in(e, depth)?;
                    }
                    on.push(On {
                        expr: e,
                        first_param,
                        at: sql.len(),
                        joined: first..sources.len(),
                    });
                }
                Some(JoinConstraint::Using(_)) => {
                    return Err("`JOIN ... USING` is not checked".into());
                }
                None => {}
            }
        }
        Ok(())
    }

    fn table<'e, 'b>(
        &mut self,
        t: &'e SelectTable<'b>,
        outer: Option<&Scope<'_>>,
        depth: usize,
        sources: &mut Vec<Source>,
        sql: &mut String,
        on: &mut Vec<On<'e, 'b>>,
    ) -> R<()> {
        let alias_sql = |a: &Option<As<'_>>| -> R<String> {
            match a {
                Some(a) => Ok(format!(" AS {}", ident(alias_name(a).0)?)),
                None => Ok(String::new()),
            }
        };
        let alias_lower = |a: &Option<As<'_>>| a.as_ref().map(|a| name_of(alias_name(a).0));
        match t {
            SelectTable::Table(q, alias, indexed) => {
                if indexed.is_some() {
                    return Err("`INDEXED BY` does not mean the same in DuckDB".into());
                }
                let table = name_of(q.name.0);
                // `main.name` is never a table of `WITH`
                if q.db_name.is_none()
                    && let Some(def) = self.with_table(&table)?
                {
                    sql.push_str(&quoted(&def.sql));
                    sql.push_str(" AS ");
                    let name = alias.as_ref().map_or(q.name.0, |a| alias_name(a).0);
                    sql.push_str(&ident(name)?);
                    sources.push(Source {
                        name: name_of(name),
                        cols: def.cols,
                        table: false,
                    });
                    return Ok(());
                }
                if let Some(db) = &q.db_name {
                    sql.push_str(&ident(db.0)?);
                    sql.push('.');
                }
                sql.push_str(&ident(q.name.0)?);
                sql.push_str(&alias_sql(alias)?);
                let Some(cols) = self.catalog.tables.get(&table) else {
                    return Err(format!(
                        "`{table}` is no table of the schema, which the copy does not mirror"
                    ));
                };
                sources.push(Source {
                    name: alias_lower(alias).unwrap_or(table),
                    cols: cols.clone(),
                    table: true,
                });
            }
            SelectTable::TableCall(q, ..) => {
                return Err(format!(
                    "function `{}` is not on the list that keep SQLite's meaning",
                    name_of(q.name.0)
                ));
            }
            SelectTable::Select(s, alias) => {
                sql.push('(');
                // one level more: the frames of a subquery are the largest
                let depth = self.enter(depth)?;
                // SQLite shows it no source beside it, and DuckDB does: their names are taken there, so that
                // a name of one around them is refused
                let beside = Scope {
                    sources: sources
                        .iter()
                        .map(|s| Source {
                            name: s.name.clone(),
                            cols: Vec::new(),
                            table: s.table,
                        })
                        .collect(),
                    parent: outer,
                    ..Scope::default()
                };
                let (cols, inner) = self.select(s, Some(&beside), false, depth)?;
                sql.push_str(&inner);
                sql.push(')');
                let name = match alias_lower(alias) {
                    Some(name) => {
                        sql.push_str(&alias_sql(alias)?);
                        name
                    }
                    None => {
                        self.generated += 1;
                        let name = format!("{GENERATED}{}", self.generated);
                        sql.push_str(&format!(" AS {}", quoted(&name)));
                        name
                    }
                };
                sources.push(Source {
                    name,
                    cols,
                    table: false,
                });
            }
            SelectTable::Sub(from, alias) => {
                if alias.is_some() {
                    return Err("an alias of a bracketed join is not checked".into());
                }
                sql.push('(');
                // the places of the `ON` conditions inside are places of `sql`
                self.from(from, outer, depth, sources, sql, on)?;
                sql.push(')');
            }
        }
        Ok(())
    }

    /// A result column of the outer `SELECT` that is one column name: the only place for a BLOB column.
    fn plain_column(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        self.enter(depth)?;
        match e {
            Expr::Qualified(t, n) => self.column(Some(&name_of(t.0)), n.0, scope, true, false),
            Expr::Id(i) => self.column(None, i.0, scope, true, false),
            _ => Err("not a column name".into()),
        }
    }

    /// What a name means in SQLite: a column of this `SELECT`, then a result name of it, then the same in each
    /// `SELECT` around it. It is written so that DuckDB has nothing to resolve: a column as its source and
    /// name, a result name as its expression.
    fn column(
        &mut self,
        table: Option<&str>,
        raw: &str,
        scope: &Scope<'_>,
        blob_as_it_is: bool,
        in_schema: bool,
    ) -> R<Node> {
        let name = name_of(raw);
        if matches!(name.as_str(), "rowid" | "_rowid_" | "oid") {
            return Err(format!("`{name}` does not mean the same in DuckDB"));
        }
        ident(raw)?;
        let mut at = Some(scope);
        let mut inner = true;
        while let Some(s) = at {
            if s.joined_later(table, &name) {
                return Err(format!(
                    "`{name}` in ON is a column of a source that is joined later, which DuckDB does not see there"
                ));
            }
            // `main.t.c` is no column of a subquery called `t`: SQLite looks past it, to a table further out
            let mut found = s
                .columns(table, &name)
                .filter(|(source, _)| !in_schema || source.table);
            if let Some((source, c)) = found.next() {
                // SQLite takes the first of two columns of one name in one source
                if found.next().is_some() {
                    return Err(format!("`{name}` names two columns"));
                }
                if !source.table && renamed_to(&name, &source.cols) {
                    return Err(format!(
                        "`{name}` is a column of a subquery in which DuckDB may give that name to another column"
                    ));
                }
                if !c.faithful {
                    return Err(format!(
                        "column `{name}` is held in the copy with another type than SQLite's"
                    ));
                }
                if !c.binary {
                    return Err(format!(
                        "column `{name}` has a collation other than BINARY, which DuckDB does not share"
                    ));
                }
                if c.ex.t == T::Blob && !blob_as_it_is {
                    return Err(format!(
                        "BLOB column `{name}` is used as more than a plain result column"
                    ));
                }
                nameable(&source.name, scope, s)?;
                self.seen.int_sum |= c.seen.int_sum;
                self.seen.arithmetic |= c.seen.arithmetic;
                self.seen.named |= c.seen.arithmetic;
                self.seen.choice |= c.seen.choice;
                let sql = format!("{}.{}", quoted(&source.name), quoted(&name));
                self.loose
                    .push((std::ptr::from_ref(s) as usize, sql.clone()));
                return Ok(Node { ex: c.ex, sql });
            }
            if table.is_none() {
                if s.pending.contains(&name) {
                    return Err(format!(
                        "`{name}` is a result name used in ON or among the result columns"
                    ));
                }
                if let Some(a) = s.aliases.iter().find(|a| a.name == name) {
                    if !inner {
                        return Err(format!(
                            "`{name}` is a result name of a SELECT around this one"
                        ));
                    }
                    if !a.copies {
                        return Err(format!(
                            "`{name}` names a constant or an expression with a parameter, which is not written twice"
                        ));
                    }
                    self.seen.add(a.seen);
                    self.seen.named |= a.seen.arithmetic;
                    self.loose.extend_from_slice(&a.loose);
                    return Ok(Node {
                        ex: a.ex,
                        sql: format!("({})", a.sql),
                    });
                }
            }
            at = s.parent;
            inner = false;
        }
        // an unknown double-quoted name is a string in SQLite
        Err(format!("`{name}` is a name that no source declares"))
    }

    // `expr` and `binary` recurse once for each level of the tree, up to `MAX_DEPTH` of them, on a stack that may
    // be 2 MiB. Keep their locals few: what needs more goes into a function of its own.
    fn expr(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let depth = self.enter(depth)?;
        // only brackets and signs pass it on
        let chain = std::mem::take(&mut self.chain);
        let mark = self.loose.len();
        let node = match e {
            Expr::Binary(l, op @ (Operator::Is | Operator::IsNot), r)
                if matches!(unbracketed(r), Expr::Literal(Literal::Null)) =>
            {
                // `x IS NULL`, which the tree holds as a comparison with `NULL`
                self.is_null(l, *op == Operator::IsNot, scope, depth)
            }
            Expr::Binary(l, op, r) => self.binary((l, *op, r), scope, chain, depth),
            Expr::IsNull(x) => self.is_null(x, false, scope, depth),
            Expr::NotNull(x) => self.is_null(x, true, scope, depth),
            Expr::Parenthesized(v) if v.len() == 1 => {
                self.chain = chain;
                self.parenthesized(&v[0], scope, depth)
            }
            Expr::Unary(op, x) => {
                self.chain = chain && *op != UnaryOperator::Not;
                self.unary(*op, x, scope, depth)
            }
            Expr::Between { .. } => self.between(e, scope, depth),
            Expr::InList { .. } => self.in_list(e, scope, depth),
            Expr::InSelect { .. } => self.in_select(e, scope, depth),
            Expr::Exists(s) => self.exists(s, scope, depth),
            Expr::Subquery(s) => self.subquery(s, scope, depth),
            Expr::Like { .. } => self.like(e, scope),
            Expr::Cast { .. } => self.cast(e, scope, depth),
            Expr::Case { .. } => Ok(self.case(e, false, scope, depth)?.0),
            Expr::FunctionCall { name, args, .. } if choosing(name.0) => Ok(self
                .coalesce(name.0, args.unwrap_or_default(), false, scope, depth)?
                .0),
            Expr::FunctionCall { .. } => self.call(e, scope, depth),
            Expr::FunctionCallStar { name, filter_over } => {
                self.count_star(name.0, filter_over.as_ref(), scope, depth)
            }
            _ => self.leaf(e, scope),
        }?;
        // a whole expression that `GROUP BY` names is grouped, whatever columns of this `SELECT` it holds;
        // one of a `SELECT` around stays noted, since an aggregate of it is computed there
        if self
            .grouping
            .iter()
            .any(|g| g == without_brackets(&node.sql))
        {
            let own = std::ptr::from_ref(scope) as usize;
            let kept: Vec<_> = self
                .loose
                .drain(mark..)
                .filter(|(of, _)| *of != own)
                .collect();
            self.loose.extend(kept);
        }
        Ok(node)
    }

    fn parenthesized(&mut self, x: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let mut node = self.expr(x, scope, depth)?;
        node.sql.insert(0, '(');
        node.sql.push(')');
        Ok(node)
    }

    /// A node that holds no expression.
    fn leaf(&mut self, e: &Expr<'_>, scope: &Scope<'_>) -> R<Node> {
        Ok(match e {
            Expr::Id(i) => self.column(None, i.0, scope, false, false)?,
            Expr::Name(n) => self.column(None, n.0, scope, false, false)?,
            Expr::Qualified(t, n) => self.column(Some(&name_of(t.0)), n.0, scope, false, false)?,
            Expr::DoublyQualified(_, t, n) => {
                self.column(Some(&name_of(t.0)), n.0, scope, false, true)?
            }
            Expr::Literal(l) => match l {
                Literal::Numeric(n) => {
                    let (t, sql) = rules::number(n)?;
                    Node {
                        ex: Ex::new(t),
                        sql,
                    }
                }
                Literal::String(s) => Node {
                    ex: Ex::new(T::Text),
                    sql: (*s).to_string(),
                },
                Literal::Null => {
                    self.seen.folds = true;
                    Node {
                        ex: Ex::new(T::Null),
                        sql: "NULL".into(),
                    }
                }
                Literal::Blob(_) => return Err("a blob literal".into()),
                Literal::Keyword(_)
                | Literal::CurrentDate
                | Literal::CurrentTime
                | Literal::CurrentTimestamp => {
                    return Err("a keyword value does not mean the same in DuckDB".into());
                }
            },
            Expr::Variable(v) => {
                if !v.is_empty() {
                    return Err("a named or numbered parameter".into());
                }
                let k = self.next_param;
                self.next_param += 1;
                let Some(p) = self.params.get(k) else {
                    return Err("a parameter without a value".into());
                };
                if matches!(p, Value::Null) {
                    self.seen.folds = true;
                }
                Node {
                    ex: parameter(p),
                    sql: "?".into(),
                }
            }
            Expr::Parenthesized(_) => return Err("a row value is not checked".into()),
            Expr::Collate(..) => return Err("`COLLATE` does not mean the same in DuckDB".into()),
            Expr::InTable { .. } => {
                return Err("`IN` with a table name reads a column of that name in DuckDB".into());
            }
            Expr::Raise(..) => return Err("`RAISE` is not checked".into()),
            _ => return Err("an expression that has no rule".into()),
        })
    }

    /// `count(*)`, alone or with `FILTER`.
    fn count_star(
        &mut self,
        name: &str,
        tail: Option<&FunctionTail<'_>>,
        scope: &Scope<'_>,
        depth: usize,
    ) -> R<Node> {
        let (filter, over) = tail.map_or((None, None), |t| (t.filter_clause, t.over_clause));
        if let Some(over) = over {
            return self.window(name, None, filter, over, scope, depth);
        }
        let f = rules::aggregate_name(name)?;
        if f != "count" {
            return Err(format!("`{f}(*)` is not checked"));
        }
        self.seen.aggregate = true;
        // the condition is a part of the aggregate, as an argument is
        let (folds, choice) = (self.seen.folds, self.seen.choice);
        let mark = self.loose.len();
        let filter = self.part(|w| w.filter(filter, scope, depth))?.0;
        self.seen.folds = folds;
        self.seen.choice = choice;
        self.own_columns(mark, scope)?;
        Ok(Node {
            ex: Ex::new(T::Integer),
            sql: format!("{name}(*){filter}"),
        })
    }

    /// `f(...) OVER (...)`; `args` is `None` for `f(*)`. A window function is allowed when each row's value is
    /// the same whatever order the engine gives rows that tie in the `ORDER BY` of the window, or else the read
    /// gives up when some do. Its frame starts before the first row of the partition, so that SQLite only adds
    /// to a sum: taking a value out again, as a sliding frame does, leaves another REAL.
    fn window(
        &mut self,
        raw: &str,
        args: Option<&[Expr<'_>]>,
        filter: Option<&Expr<'_>>,
        over: &Over<'_>,
        scope: &Scope<'_>,
        depth: usize,
    ) -> R<Node> {
        let Over::Window(w) = over else {
            return Err("a named window is not checked".into());
        };
        if w.base.is_some() {
            return Err("a named window is not checked".into());
        }
        let name = raw.to_ascii_lowercase();
        let ranking = matches!(name.as_str(), "row_number" | "rank" | "dense_rank");
        let shifted = matches!(name.as_str(), "lag" | "lead");
        if !ranking && !shifted {
            rules::aggregate_name(raw)?;
        }
        let (folds, choice) = (self.seen.folds, self.seen.choice);
        let mark = self.loose.len();
        // how many rows away `lag` and `lead` look
        let mut shift = 1;
        let (call, ex) = match args {
            None if name == "count" => ("count(*)".to_string(), Ex::new(T::Integer)),
            Some([]) if ranking => (format!("{name}()"), Ex::new(T::Integer)),
            Some(args @ [x, rest @ ..]) if shifted && rest.len() <= 2 => {
                let x = self.expr(x, scope, depth)?;
                if matches!(x.ex.t, T::Unknown | T::Blob) {
                    return Err(format!("`{name}` of an unknown value or a BLOB"));
                }
                let mut texts = vec![x.sql];
                if let Some(offset) = rest.first() {
                    match offset {
                        Expr::Literal(Literal::Numeric(n)) if n.parse::<i32>().is_ok() => {
                            shift = n.parse::<i32>().unwrap_or(0);
                            texts.push((*n).to_string());
                        }
                        _ => {
                            return Err(format!(
                                "`{name}` by an offset that is not a written integer"
                            ));
                        }
                    }
                }
                if args.len() == 3 {
                    let other = &args[2];
                    if !matches!(
                        bare(other),
                        Expr::Literal(Literal::Numeric(_) | Literal::String(_) | Literal::Null)
                    ) {
                        return Err(format!("`{name}` with a default that is not written"));
                    }
                    let other = self.expr(other, scope, depth)?;
                    // SQLite keeps the type of the default, DuckDB casts it to that of the value
                    if other.ex.t != T::Null && other.ex != x.ex {
                        return Err(format!(
                            "`{name}` with a default of another type than the value"
                        ));
                    }
                    texts.push(other.sql);
                }
                (format!("{name}({})", texts.join(", ")), x.ex)
            }
            Some([x]) if !ranking && !shifted => {
                let x = self.expr(x, scope, depth)?;
                self.averages += usize::from(name == "avg");
                let ex = rules::aggregate(rules::aggregate_name(raw)?, &[x.ex], false)?;
                let mut value = x.sql;
                if name == "sum" && x.ex.cond {
                    // as in a plain `sum`: a BOOLEAN to DuckDB, and a sum of 0 and 1 cannot overflow
                    value = format!("CAST({value} AS BIGINT)");
                }
                let call = match (name.as_str(), x.ex.t) {
                    ("sum", T::Integer) => {
                        self.seen.int_sum |= !x.ex.cond;
                        "humemdb_sum_int"
                    }
                    ("sum", _) => "humemdb_sum_real",
                    ("avg", T::Integer) => "humemdb_avg_int",
                    ("avg", _) => "humemdb_avg_real",
                    _ => name.as_str(),
                };
                (format!("{call}({value})"), ex)
            }
            _ => return Err(format!("window function `{name}` with these arguments")),
        };
        if filter.is_some() && (ranking || shifted) {
            return Err("`FILTER` behind a function that is no aggregate".into());
        }
        let filtered = self.filter(filter, scope, depth)?;
        self.seen.extreme |= matches!(name.as_str(), "min" | "max");
        self.zero_choice |= matches!(name.as_str(), "min" | "max") && ex.t == T::Real;

        // the terms of `PARTITION BY` and `ORDER BY`, which the check for ties writes a second time
        let (inside, seen) = self.part(|this| {
            let mut partition = Vec::new();
            for e in w.partition_by.unwrap_or_default() {
                partition.push(this.repeated_term(e, scope, depth, "inside OVER")?);
            }
            let mut order = Vec::new();
            for t in w.order_by.unwrap_or_default() {
                rules::sort_term(&t.expr)?;
                let term = this.repeated_term(&t.expr, scope, depth, "inside OVER")?;
                // SQLite's NULL is below every value, which is written out
                let (way, nulls) = match t.order {
                    Some(SortOrder::Desc) => ("DESC", NullsOrder::Last),
                    _ => ("ASC", NullsOrder::First),
                };
                let nulls = match t.nulls.unwrap_or(nulls) {
                    NullsOrder::First => "FIRST",
                    NullsOrder::Last => "LAST",
                };
                order.push((format!("{term} {way} NULLS {nulls}"), term));
            }
            Ok((partition, order))
        })?;
        let (partition, order) = inside;
        // DuckDB may drop a sort that cannot change a result, and its sum with it
        if seen.int_sum {
            return Err("a sum of integers inside OVER, which DuckDB may never add".into());
        }
        let mut around = std::iter::successors(scope.parent, |s| s.parent);
        if around.any(|s| {
            let of = std::ptr::from_ref(s) as usize;
            self.loose[mark..].iter().any(|(from, _)| *from == of)
        }) {
            return Err("a window function over a column of a SELECT around this one".into());
        }

        // whether rows that tie in the order can take each other's place in a result
        let mut ties = name == "row_number" || shifted;
        let frame = match &w.frame_clause {
            None => String::new(),
            Some(_) if ranking || shifted => {
                return Err("a frame behind a function that has none".into());
            }
            Some(f) => {
                let unit = match f.mode {
                    FrameMode::Rows => "ROWS",
                    FrameMode::Range => "RANGE",
                    FrameMode::Groups => return Err("a `GROUPS` frame is not checked".into()),
                };
                if !matches!(f.exclude, None | Some(FrameExclude::NoOthers)) {
                    return Err("a frame with `EXCLUDE` is not checked".into());
                }
                let end = match f.end {
                    None | Some(FrameBound::CurrentRow) => "CURRENT ROW",
                    Some(FrameBound::UnboundedFollowing) => "UNBOUNDED FOLLOWING",
                    Some(_) => "",
                };
                if !matches!(f.start, FrameBound::UnboundedPreceding) || end.is_empty() {
                    return Err("a frame that does not start at UNBOUNDED PRECEDING and end at the current row or the last".into());
                }
                ties = f.mode == FrameMode::Rows && end == "CURRENT ROW";
                format!(" {unit} BETWEEN UNBOUNDED PRECEDING AND {end}")
            }
        };
        if (ranking || shifted) && order.is_empty() {
            return Err(format!(
                "`{name}` without ORDER BY: the order of the rows decides it"
            ));
        }
        let by = |terms: &[String]| match terms {
            [] => String::new(),
            _ => format!("PARTITION BY {}", terms.join(", ")),
        };
        let mut spec = by(&partition);
        if !order.is_empty() {
            let terms: Vec<&str> = order.iter().map(|(t, _)| t.as_str()).collect();
            spec.push_str(&format!(" ORDER BY {}", terms.join(", ")));
        }
        let mut sql = format!("{call}{filtered} OVER ({spec}{frame})");
        if ties {
            if order.is_empty() {
                return Err(
                    "a frame of ROWS without ORDER BY: the order of the rows decides it".into(),
                );
            }
            // The rows before a row that ties with none are the same in any order of the others, and so is its number,
            // and a count, sum, or extreme up to it. What `lag` and `lead` take from the next row to it is sure when
            // that row ties with none either. A `WHERE` may drop rows that tie before this is evaluated: no other row
            // depends on them. DuckDB reads these counts off the order it has sorted for the window itself.
            let rows = |frame: &str| format!("count(*) OVER ({spec} {frame})");
            let own = rows("RANGE BETWEEN CURRENT ROW AND CURRENT ROW");
            let tied = match (name.as_str(), shift) {
                ("lag", 1) => format!(
                    "{own} > 1 OR {} > 2",
                    rows("GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW")
                ),
                ("lead", 1) => format!(
                    "{own} > 1 OR {} > 2",
                    rows("GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING")
                ),
                // further away, the whole partition must have no ties
                ("lag" | "lead", _) => {
                    let keys: Vec<&str> = order.iter().map(|(_, t)| t.as_str()).collect();
                    let whole = by(&partition);
                    format!(
                        "count(DISTINCT row({})) OVER ({whole}) < count(*) OVER ({whole})",
                        keys.join(", ")
                    )
                }
                _ => format!("{own} > 1"),
            };
            sql = format!(
                "CASE WHEN {tied} THEN error('{GAVE_UP}rows tie in the order of a window') ELSE {sql} END"
            );
        }
        // DuckDB does not know a `count`, `sum`, or `avg`, or a rank, before it reads the rows
        if !shifted && !matches!(name.as_str(), "min" | "max") {
            self.seen.folds = folds;
            self.seen.choice = choice;
        }
        self.seen.window = true;
        Ok(Node { ex, sql })
    }

    /// A term of `PARTITION BY` or `ORDER BY` in `OVER`, or of the `ORDER BY` of `group_concat`: one that a check
    /// for ties writes a second time.
    fn repeated_term(
        &mut self,
        e: &Expr<'_>,
        scope: &Scope<'_>,
        depth: usize,
        place: &str,
    ) -> R<String> {
        if constant(e) || matches!(unbracketed(e), Expr::Literal(_)) {
            return Err(format!("a constant {place}"));
        }
        let node = self.expr(e, scope, depth)?;
        if matches!(node.ex.t, T::Unknown | T::Blob) {
            return Err(format!("an unknown value or a BLOB {place}"));
        }
        if node.sql.contains('?') || node.sql.contains("SELECT ") {
            return Err(format!("a parameter or a subquery {place}"));
        }
        Ok(node.sql)
    }

    /// `group_concat(x [, 'sep'] ORDER BY ...)`, and `string_agg` of the same. Its text follows from the order of the
    /// rows: SQLite takes that of its scan where no `ORDER BY` inside it says another, which DuckDB does not share, and
    /// rows that tie in it come in any order. So an `ORDER BY` is needed, and the read gives up when two rows of a
    /// group tie in it with different values. A REAL value is written otherwise by DuckDB.
    fn group_concat(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let Expr::FunctionCall {
            name,
            distinctness,
            args,
            order_by,
            filter_over,
        } = e
        else {
            return Err("an expression that has no rule".into());
        };
        let name = name.0.to_ascii_lowercase();
        if *distinctness == Some(Distinctness::Distinct) {
            return Err(format!("`{name}` of DISTINCT values is not checked"));
        }
        let (x, separator) = match args.unwrap_or_default() {
            [x] if name == "group_concat" => (x, "','"),
            [x, Expr::Literal(Literal::String(s))] => (x, *s),
            _ => {
                return Err(format!(
                    "`{name}` with a separator that is not a written text, or another number of arguments"
                ));
            }
        };
        let Some(FunctionCallOrder::SortList(order)) = order_by else {
            return Err(format!(
                "`{name}` without `ORDER BY` inside it: the order of the rows decides its text"
            ));
        };
        if !self.answered.contains(&address(e)) {
            return Err(format!(
                "`{name}` other than as a result column of the outer SELECT, without `HAVING` and `LIMIT`: DuckDB may skip the length that SQLite raises on"
            ));
        }
        self.seen.aggregate = true;
        let (folds, choice) = (self.seen.folds, self.seen.choice);
        let mark = self.loose.len();
        let value = self.expr(x, scope, depth)?;
        if !matches!(value.ex.t, T::Integer | T::Text) || value.ex.cond {
            return Err(format!(
                "`{name}` of a value that is not known to be TEXT or an INTEGER: DuckDB writes a REAL another way"
            ));
        }
        if value.sql.contains('?') || value.sql.contains("SELECT ") {
            return Err(format!("a parameter or a subquery inside `{name}`"));
        }
        let (mut terms, mut keys) = (Vec::new(), Vec::new());
        for t in order.iter() {
            let key =
                self.repeated_term(&t.expr, scope, depth, "in the ORDER BY of an aggregate")?;
            // SQLite's NULL is below every value, which is written out
            let (way, nulls) = match t.order {
                Some(SortOrder::Desc) => ("DESC", NullsOrder::Last),
                _ => ("ASC", NullsOrder::First),
            };
            let nulls = match t.nulls.unwrap_or(nulls) {
                NullsOrder::First => "FIRST",
                NullsOrder::Last => "LAST",
            };
            terms.push(format!("{key} {way} NULLS {nulls}"));
            keys.push(key);
        }
        let filter = filter_over.as_ref().and_then(|t| t.filter_clause);
        let filtered = self.filter(filter, scope, depth)?;
        if filtered.contains('?') {
            return Err(format!("a parameter in the `FILTER` of `{name}`"));
        }
        self.own_columns(mark, scope)?;
        // DuckDB knows no `group_concat` before it reads the rows
        self.seen.folds = folds;
        self.seen.choice = choice;

        let x = &value.sql;
        let text = if value.ex.t == T::Integer {
            format!("CAST({x} AS VARCHAR)")
        } else {
            x.clone()
        };
        let joined = format!(
            "string_agg({text}, {separator} ORDER BY {}){filtered}",
            terms.join(", ")
        );
        let mut sql = String::from("CASE");
        // rows with equal values may change places: a sort by the value itself needs no check
        if !keys
            .iter()
            .any(|k| without_brackets(k) == without_brackets(x))
        {
            // the rows that give a value: those of the FILTER that are not NULL
            let given = match filtered.strip_prefix(" FILTER (WHERE ") {
                Some(rest) => format!(" FILTER (WHERE {x} IS NOT NULL AND {rest}"),
                None => format!(" FILTER (WHERE {x} IS NOT NULL)"),
            };
            let keys = keys.join(", ");
            sql.push_str(&format!(
                " WHEN count(DISTINCT row({keys})){given} < count(DISTINCT row({keys}, {x})){given} THEN error('{GAVE_UP}rows tie in the ORDER BY of an aggregate')"
            ));
        }
        // SQLite also puts the sort keys and the value of a row into one record of that limit, a key as often as
        // it is written: `ORDER BY s` holds `s` twice. 9 bytes are room for a number and its place in the header.
        let record: Vec<String> = keys
            .iter()
            .chain([x])
            .map(|t| format!("coalesce(strlen(CAST({t} AS VARCHAR)), 0) + 9"))
            .collect();
        sql.push_str(&format!(
            " WHEN max({} + strlen({separator})) >= {MAX_CONCAT} - 1024 THEN error('{GAVE_UP}a text longer than SQLite may take')",
            record.join(" + ")
        ));
        sql.push_str(&format!(
            " WHEN strlen({joined}) >= {MAX_CONCAT} THEN error('{GAVE_UP}a text longer than SQLite may take') ELSE {joined} END"
        ));
        Ok(Node {
            ex: Ex::new(T::Text),
            sql,
        })
    }

    /// The text of ` FILTER (WHERE ...)`, empty without one. Both engines give an aggregate the rows whose
    /// condition is true, so the rules of a condition in `WHERE` are the rules here.
    fn filter(&mut self, cond: Option<&Expr<'_>>, scope: &Scope<'_>, depth: usize) -> R<String> {
        let Some(cond) = cond else {
            return Ok(String::new());
        };
        let node = self.expr(cond, scope, depth)?;
        rules::condition(node.ex)?;
        if node.sql.contains("SELECT ") {
            return Err("a subquery inside `FILTER` is not checked".into());
        }
        Ok(format!(" FILTER (WHERE {})", node.sql))
    }

    /// Take from `loose` the columns named since `mark`, which the aggregate takes. SQLite computes an aggregate
    /// of a column of a `SELECT` around this one there.
    fn own_columns(&mut self, mark: usize, scope: &Scope<'_>) -> R<()> {
        let mut around = std::iter::successors(scope.parent, |s| s.parent);
        if around.any(|s| {
            let of = std::ptr::from_ref(s) as usize;
            self.loose[mark..].iter().any(|(from, _)| *from == of)
        }) {
            return Err(
                "an aggregate of a column of a SELECT around this one: SQLite computes it there"
                    .into(),
            );
        }
        self.loose.truncate(mark);
        Ok(())
    }

    fn is_null(&mut self, x: &Expr<'_>, not: bool, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let extreme = self.seen.extreme;
        // whether `min(x)` or `max(x)` is NULL is not in the statistics: DuckDB reads the rows (probed, #857)
        let of_extreme = matches!(unbracketed(x), Expr::FunctionCall { name, .. } if matches!(name_of(name.0).as_str(), "min" | "max"));
        let x = self.expr(x, scope, depth)?;
        if of_extreme {
            self.seen.extreme = extreme;
        }
        Ok(Node {
            ex: Ex::CONDITION,
            sql: format!("({} IS {}NULL)", x.sql, if not { "NOT " } else { "" }),
        })
    }

    fn unary(
        &mut self,
        op: UnaryOperator,
        x: &Expr<'_>,
        scope: &Scope<'_>,
        depth: usize,
    ) -> R<Node> {
        // SQLite sees a written number through brackets and `+`, and through no other `-`
        let mut number = unbracketed(x);
        while let Expr::Unary(UnaryOperator::Positive, inner) = number {
            number = unbracketed(inner);
        }
        let written = matches!(number, Expr::Literal(Literal::Numeric(_)));
        let x = self.expr(x, scope, depth)?;
        let sign = match op {
            UnaryOperator::Not => "NOT",
            UnaryOperator::Negative => "-",
            UnaryOperator::Positive => "+",
            UnaryOperator::BitwiseNot => return Err("the operator `~`".into()),
        };
        let ex = rules::unary(op, x.ex)?;
        // a written zero is negated as it stands, by both engines
        self.makes_negative_zero |= op == UnaryOperator::Negative
            && ex.t == T::Real
            && matches!(number, Expr::Literal(Literal::Numeric(n)) if n.parse() == Ok(0.0_f64));
        // SQLite negates what is not a written number as `0 - x`, which is `0.0` for a zero of either sign,
        // where DuckDB flips the sign (#1407)
        let sql = if op == UnaryOperator::Negative && ex.t == T::Real && !written {
            format!("(0 - {})", x.sql)
        } else {
            format!("({sign} {})", x.sql)
        };
        Ok(Node { ex, sql })
    }

    fn between(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let Expr::Between {
            lhs,
            not,
            start,
            end,
        } = e
        else {
            return Err("an expression that has no rule".into());
        };
        self.seen.folds = true;
        let a = self.expr(lhs, scope, depth)?;
        let b = self.expr(start, scope, depth)?;
        let c = self.expr(end, scope, depth)?;
        rules::between([operand(lhs, a.ex), operand(start, b.ex), operand(end, c.ex)])?;
        Ok(Node {
            ex: Ex::CONDITION,
            sql: format!(
                "({} {}BETWEEN {} AND {})",
                a.sql,
                if *not { "NOT " } else { "" },
                b.sql,
                c.sql
            ),
        })
    }

    fn in_list(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let Expr::InList { lhs, not, rhs } = e else {
            return Err("an expression that has no rule".into());
        };
        let l = self.expr(lhs, scope, depth)?;
        let mut items = Vec::new();
        let mut texts = Vec::new();
        for i in rhs.unwrap_or_default() {
            let node = self.expr(i, scope, depth)?;
            if matches!(
                bare(i),
                Expr::Id(_) | Expr::Qualified(..) | Expr::DoublyQualified(..)
            ) {
                return Err("an IN list that holds a column compares a number with something that may be text".into());
            }
            items.push(operand(i, node.ex));
            texts.push(node.sql);
        }
        rules::in_list(operand(lhs, l.ex), &items)?;
        Ok(Node {
            ex: Ex::CONDITION,
            sql: format!(
                "({} {}IN ({}))",
                l.sql,
                if *not { "NOT " } else { "" },
                texts.join(", ")
            ),
        })
    }

    fn in_select(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let Expr::InSelect { lhs, not, rhs } = e else {
            return Err("an expression that has no rule".into());
        };
        let l = self.expr(lhs, scope, depth)?;
        self.seen.arithmetic = true;
        self.in_expression += 1;
        let (cols, sql) = self.select(rhs, Some(scope), false, depth)?;
        self.in_expression -= 1;
        let [r] = cols.as_slice() else {
            return Err("IN of a subquery of several columns".into());
        };
        rules::comparison(
            operand(lhs, l.ex),
            Operand {
                ex: r.ex,
                exact: false,
            },
        )
        .map_err(|why| format!("IN of a subquery: {why}"))?;
        Ok(Node {
            ex: Ex::CONDITION,
            sql: format!("({} {}IN ({sql}))", l.sql, if *not { "NOT " } else { "" }),
        })
    }

    fn exists(&mut self, s: &Select<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        self.seen.arithmetic = true;
        self.in_expression += 1;
        let (_, sql) = self.select(s, Some(scope), true, depth)?;
        self.in_expression -= 1;
        Ok(Node {
            ex: Ex::CONDITION,
            sql: format!("EXISTS ({sql})"),
        })
    }

    fn subquery(&mut self, s: &Select<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        self.seen.arithmetic = true;
        self.in_expression += 1;
        let (cols, sql) = self.select(s, Some(scope), false, depth)?;
        self.in_expression -= 1;
        let [c] = cols.as_slice() else {
            return Err("a row value is not checked".into());
        };
        Ok(Node {
            ex: c.ex,
            sql: format!("({sql})"),
        })
    }

    fn call(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let Expr::FunctionCall {
            name,
            distinctness,
            args,
            order_by,
            filter_over,
        } = e
        else {
            return Err("an expression that has no rule".into());
        };
        let (filter, over) = filter_over
            .as_ref()
            .map_or((None, None), |t| (t.filter_clause, t.over_clause));
        let scalar = name.0.to_ascii_lowercase();
        if matches!(scalar.as_str(), "group_concat" | "string_agg") && over.is_none() {
            return self.group_concat(e, scope, depth);
        }
        if order_by.is_some() {
            return Err("`ORDER BY` inside a function is not checked".into());
        }
        if let Some(over) = over {
            if distinctness.is_some() {
                return Err("`DISTINCT` in a window function".into());
            }
            let args = args.unwrap_or_default();
            return self.window(name.0, Some(args), filter, over, scope, depth);
        }
        if matches!(
            scalar.as_str(),
            "round" | "substr" | "substring" | "strftime" | "date" | "julianday"
        ) {
            if filter.is_some() {
                return Err("`FILTER` behind a function that is no aggregate".into());
            }
            if distinctness.is_some() {
                return Err("`DISTINCT` in a function that is no aggregate".into());
            }
            let args = args.unwrap_or_default();
            return match scalar.as_str() {
                "round" => self.round(args, scope, depth),
                "strftime" => self.strftime(args, scope),
                "date" => self.date(args, scope),
                "julianday" => self.julianday(args, scope),
                _ => self.substr(args, scope),
            };
        }
        let f = rules::aggregate_name(name.0)?;
        self.averages += usize::from(f == "avg");
        self.seen.aggregate = true;
        self.seen.extreme |= matches!(f, "min" | "max");
        let args = args.unwrap_or_default();
        let mut types = Vec::new();
        let mut texts = Vec::new();
        let mark = self.loose.len();
        let folds = self.seen.folds;
        let choice = self.seen.choice;
        // the values of `sum`'s argument that are no written `0`, when it holds some beside REALs
        let mut reals = None;
        let summed = matches!(f, "sum" | "avg") && args.len() == 1;
        let mut filtered = String::new();
        self.part(|w| {
            for a in args {
                let node = match unbracketed(a) {
                    e @ Expr::Case { .. } if summed => {
                        let (node, rest) = w.case(e, true, scope, depth)?;
                        reals = rest;
                        node
                    }
                    Expr::FunctionCall {
                        name,
                        distinctness: None,
                        args: Some(inner),
                        order_by: None,
                        filter_over: None,
                    } if summed && choosing(name.0) => {
                        let (node, rest) = w.coalesce(name.0, inner, true, scope, depth)?;
                        reals = rest;
                        node
                    }
                    _ => w.expr(a, scope, depth)?,
                };
                types.push(node.ex);
                texts.push(node.sql);
            }
            filtered = w.filter(filter, scope, depth)?;
            Ok(())
        })?;
        // what the arguments, the condition, and the subqueries in them take from a `SELECT` around the one of
        // this call
        self.own_columns(mark, scope)?;
        // DuckDB does not know a `count`, `sum`, or `avg` before it reads the rows, whatever its argument holds,
        // while it may know a `min` or `max` of a NULL to be NULL
        if matches!(f, "count" | "sum" | "avg") {
            self.seen.folds = folds;
            self.seen.choice = choice;
        }
        let distinct = *distinctness == Some(Distinctness::Distinct);
        let ex = rules::aggregate(f, &types, distinct)?;
        self.zero_choice |= matches!(f, "min" | "max") && ex.t == T::Real;
        // a sum that adds 0 or 1 a row cannot pass 64 bits, so it raises in neither engine, and the rules for sums
        // of integers that SQLite may raise on do not hold for it
        let mut bounded = false;
        if f == "sum"
            && let ([a], [t]) = (args, types.as_slice())
        {
            bounded = t.cond || zero_or_one(a);
            if t.cond {
                // a BOOLEAN to DuckDB, which adds no BOOLEAN
                texts[0] = format!("CAST({} AS BIGINT)", texts[0]);
            }
        }
        let call = match (f, types.first().map(|a| a.t)) {
            ("sum", Some(T::Integer)) => {
                self.seen.int_sum |= !bounded;
                "humemdb_sum_int"
            }
            ("sum", _) => "humemdb_sum_real",
            ("avg", Some(T::Integer)) => "humemdb_avg_int",
            ("avg", _) => "humemdb_avg_real",
            _ => name.0,
        };
        let mut sql = format!(
            "{call}({}{}){filtered}",
            if distinct { "DISTINCT " } else { "" },
            texts.join(", ")
        );
        // SQLite's `sum` of written zeros alone is the INTEGER 0, and DuckDB's is a REAL
        if let (Some(rest), "sum") = (reals, f) {
            if !filtered.is_empty() {
                return Err("a sum over a CASE with a `0` beside REALs, with `FILTER`".into());
            }
            if params_in(&args[0], depth)? > 0 {
                return Err("a sum over a CASE with a `0` beside REALs and a parameter".into());
            }
            // the argument is written three times, which subqueries inside one another would multiply
            if texts[0].contains("SELECT ") {
                return Err("a sum over a CASE with a `0` beside REALs and a subquery".into());
            }
            sql = format!(
                "CASE WHEN count({rest}) = 0 AND count({}) > 0 THEN error('{GAVE_UP}a sum of zeros is an INTEGER in SQLite') ELSE {sql} END",
                texts.join(", ")
            );
        }
        Ok(Node { ex, sql })
    }

    /// `CASE`. The second part of the result, for the argument of a `sum` or `avg` that holds a written `0`
    /// beside REALs, is the same `CASE` with NULL in place of each `0`.
    fn case(
        &mut self,
        e: &Expr<'_>,
        summed: bool,
        scope: &Scope<'_>,
        depth: usize,
    ) -> R<(Node, Option<String>)> {
        let depth = self.enter(depth)?;
        let Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } = e
        else {
            return Err("an expression that has no rule".into());
        };
        // DuckDB may decide it without its other parts, or know its value before it reads a row
        self.seen.folds = true;
        self.seen.choice = true;
        self.seen.arithmetic = true;
        let mut head = String::from("CASE");
        let base = match base {
            Some(b) => {
                let node = self.expr(b, scope, depth)?;
                head.push(' ');
                head.push_str(&node.sql);
                Some((operand(b, node.ex), b))
            }
            None => None,
        };
        let mut parts = Vec::new();
        let mut branches = Vec::new();
        for (when, then) in when_then_pairs.iter() {
            let w = self.expr(when, scope, depth)?;
            match &base {
                Some((b, _)) => rules::comparison(*b, operand(when, w.ex))?,
                None => rules::condition(w.ex)?,
            }
            let t = self.expr(then, scope, depth)?;
            branches.push((t.ex, zero(then)));
            parts.push((format!(" WHEN {} THEN ", w.sql), t.sql));
        }
        if let Some(other) = else_expr {
            let o = self.expr(other, scope, depth)?;
            branches.push((o.ex, zero(other)));
            parts.push((" ELSE ".into(), o.sql));
        }
        let (ex, mixed) = rules::choice(&branches, summed)?;
        let written = |without_zeros: bool| {
            let mut sql = head.clone();
            for ((lead, value), (_, zero)) in parts.iter().zip(&branches) {
                sql.push_str(lead);
                sql.push_str(if without_zeros && *zero {
                    "NULL"
                } else {
                    value
                });
            }
            sql.push_str(" END");
            sql
        };
        let rest = mixed.then(|| written(true));
        Ok((
            Node {
                ex,
                sql: written(false),
            },
            rest,
        ))
    }

    /// `coalesce` and `ifnull`, as [`Walk::case`] gives a `CASE`.
    fn coalesce(
        &mut self,
        name: &str,
        args: &[Expr<'_>],
        summed: bool,
        scope: &Scope<'_>,
        depth: usize,
    ) -> R<(Node, Option<String>)> {
        let depth = self.enter(depth)?;
        let count = args.len();
        if count < 2 || (name.eq_ignore_ascii_case("ifnull") && count != 2) {
            return Err(format!("`{name}` with another number of arguments"));
        }
        self.seen.folds = true;
        self.seen.choice = true;
        self.seen.arithmetic = true;
        let mut texts = Vec::new();
        let mut branches = Vec::new();
        for a in args {
            let node = self.expr(a, scope, depth)?;
            branches.push((node.ex, zero(a)));
            texts.push(node.sql);
        }
        let (ex, mixed) = rules::choice(&branches, summed)?;
        // a row that SQLite gives a written `0` reaches no argument after it, so the REALs that it met are
        // those of the arguments before the first `0`
        let rest = mixed.then(|| {
            let before = branches.iter().take_while(|(_, zero)| !zero).count();
            let mut values = texts[..before].to_vec();
            values.push("NULL".into());
            format!("coalesce({})", values.join(", "))
        });
        Ok((
            Node {
                ex,
                sql: format!("coalesce({})", texts.join(", ")),
            },
            rest,
        ))
    }

    /// The column of TEXT that `LIKE` and `substr` read: a column alone, since its text is written more than
    /// once, which a `?` or a long expression would not stand.
    fn text_column(&mut self, e: &Expr<'_>, scope: &Scope<'_>) -> R<String> {
        if !matches!(
            unbracketed(e),
            Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..)
        ) {
            return Err(
                "`LIKE`, `substr`, and a date function are checked for a column alone".into(),
            );
        }
        let node = self.leaf(unbracketed(e), scope)?;
        if node.ex.t != T::Text {
            return Err(
                "`LIKE`, `substr`, and a date function of a value that is not known to be TEXT"
                    .into(),
            );
        }
        Ok(node.sql)
    }

    /// `x [NOT] LIKE 'pattern'`. SQLite folds the case of ASCII letters alone and reads a text up to its first
    /// NUL: both sides are written in lower case ASCII, and a text with a NUL gives up.
    fn like(&mut self, e: &Expr<'_>, scope: &Scope<'_>) -> R<Node> {
        let Expr::Like {
            lhs,
            not,
            op: LikeOperator::Like,
            rhs,
            escape: None,
        } = e
        else {
            return Err("`GLOB`, `REGEXP`, `MATCH`, and `LIKE` with `ESCAPE` do not mean the same in DuckDB".into());
        };
        let pattern = match unbracketed(rhs) {
            Expr::Literal(Literal::String(p)) if p.len() < MAX_PATTERN && !p.contains('\0') => p,
            _ => return Err("a `LIKE` pattern that is not a short written text".into()),
        };
        let x = self.text_column(lhs, scope)?;
        let folded = if pattern.chars().any(|c| c.is_ascii_alphabetic()) {
            format!("translate({x}, '{UPPER}', '{LOWER}')")
        } else {
            x.clone()
        };
        self.seen.folds = true;
        Ok(Node {
            ex: Ex::CONDITION,
            sql: format!(
                "(CASE WHEN strpos({x}, chr(0)) > 0 THEN error('{GAVE_UP}a text with a NUL') ELSE {folded} {}LIKE {} END)",
                if *not { "NOT " } else { "" },
                pattern.to_ascii_lowercase()
            ),
        })
    }

    /// `substr(column, start[, length])` with written integers, `start` from 1: characters in both engines. SQLite
    /// reads a text up to its first NUL, so one with a NUL gives up.
    fn substr(&mut self, args: &[Expr<'_>], scope: &Scope<'_>) -> R<Node> {
        let written = |e: &Expr<'_>, least: u32| match e {
            Expr::Literal(Literal::Numeric(n)) => n
                .parse::<u32>()
                .ok()
                .filter(|v| (least..1 << 30).contains(v)),
            _ => None,
        };
        let (x, from, length) = match args {
            [x, from] => (x, written(from, 1), None),
            [x, from, length] => (x, written(from, 1), Some(written(length, 0))),
            _ => return Err("`substr` with another number of arguments".into()),
        };
        let (Some(from), Some(length)) = (from, length.map_or(Some(None), |l| l.map(Some))) else {
            return Err(
                "`substr` that does not start and stop at written integers, the start at 1 or more"
                    .into(),
            );
        };
        let x = self.text_column(x, scope)?;
        let length = length.map(|l| format!(", {l}")).unwrap_or_default();
        Ok(Node {
            ex: Ex::new(T::Text),
            sql: format!(
                "(CASE WHEN strpos({x}, chr(0)) > 0 THEN error('{GAVE_UP}a text with a NUL') ELSE substr({x}, {from}{length}) END)"
            ),
        })
    }

    /// The time value of `date`, `julianday`, and `strftime`: a TEXT column or a written date, or an INTEGER column
    /// of seconds since 1970 with `'unixepoch'`. SQLite reads many other texts as a time (a time zone, a fraction,
    /// `'now'`, a day that its month lacks) or as NULL, so a row with another one gives up.
    fn moment(
        &mut self,
        what: &str,
        x: &Expr<'_>,
        modifiers: &[Expr<'_>],
        scope: &Scope<'_>,
    ) -> R<Moment> {
        match modifiers {
            [] => {
                let value = match unbracketed(x) {
                    Expr::Literal(Literal::String(d)) if written_date(d) => (*d).to_string(),
                    Expr::Literal(_) => {
                        return Err(format!(
                            "`{what}` of a written value that is no date of the usual form"
                        ));
                    }
                    _ => self.text_column(x, scope)?,
                };
                Ok(Moment {
                    usual: format!("regexp_full_match({value}, '{DATE}')"),
                    value,
                    epoch: false,
                    other: "a text that is no date of the usual form",
                })
            }
            [Expr::Literal(Literal::String(m))] if m.eq_ignore_ascii_case("'unixepoch'") => {
                let column = matches!(
                    unbracketed(x),
                    Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..)
                );
                let node = column
                    .then(|| self.leaf(unbracketed(x), scope))
                    .transpose()?;
                let Some(node) = node.filter(|n| n.ex.t == T::Integer && !n.ex.cond) else {
                    return Err(format!(
                        "`{what}` with `'unixepoch'` of a value that is not an INTEGER column"
                    ));
                };
                let (first, last) = EPOCHS;
                Ok(Moment {
                    usual: format!("{0} BETWEEN {first} AND {last}", node.sql),
                    value: node.sql,
                    epoch: true,
                    other: "seconds outside the years 1 to 9999",
                })
            }
            _ => Err(format!("`{what}` with a modifier other than `'unixepoch'`")),
        }
    }

    /// `julianday(x)`: SQLite counts the milliseconds of the Julian day, and divides them by those of a day.
    fn julianday(&mut self, args: &[Expr<'_>], scope: &Scope<'_>) -> R<Node> {
        let Some((x, modifiers)) = args.split_first() else {
            return Err("`julianday` of the time of the call".into());
        };
        let m = self.moment("julianday", x, modifiers, scope)?;
        let v = &m.value;
        let ms = if m.epoch {
            format!("{v} * 1000 + {JULIAN_1970_MS}")
        } else {
            let part = |from: u32| format!("CAST(substr({v}, {from}, 2) AS BIGINT)");
            format!(
                "(CAST(substr({v}, 1, 10) AS DATE) - DATE '1970-01-01') * 86400000 + {JULIAN_1970_MS} \
                 + CASE WHEN length({v}) > 10 THEN {} * 3600000 + {} * 60000 \
                 + CASE WHEN length({v}) > 16 THEN {} * 1000 ELSE 0 END ELSE 0 END",
                part(12),
                part(15),
                part(18)
            )
        };
        Ok(m.node(
            T::Real,
            &format!("CAST({ms} AS DOUBLE) / CAST('86400000' AS DOUBLE)"),
        ))
    }

    /// `date(x)`: the day of the text of the time.
    fn date(&mut self, args: &[Expr<'_>], scope: &Scope<'_>) -> R<Node> {
        let Some((x, modifiers)) = args.split_first() else {
            return Err("`date` of the time of the call".into());
        };
        let m = self.moment("date", x, modifiers, scope)?;
        let text = m.text();
        Ok(m.node(T::Text, &format!("substr({text}, 1, 10)")))
    }

    /// `strftime` with one of a few formats, whose parts stand in the text of the time as the format writes them.
    fn strftime(&mut self, args: &[Expr<'_>], scope: &Scope<'_>) -> R<Node> {
        let [Expr::Literal(Literal::String(format)), x, modifiers @ ..] = args else {
            return Err("`strftime` other than of one time with a written format".into());
        };
        let (from, length) =
            match *format {
                "'%Y'" => (1, 4),
                "'%m'" => (6, 2),
                "'%d'" => (9, 2),
                "'%Y-%m'" => (1, 7),
                "'%Y-%m-%d'" => (1, 10),
                _ => return Err(
                    "`strftime` with a format other than '%Y', '%m', '%d', '%Y-%m', or '%Y-%m-%d'"
                        .into(),
                ),
            };
        let m = self.moment("strftime", x, modifiers, scope)?;
        let text = m.text();
        Ok(m.node(T::Text, &format!("substr({text}, {from}, {length})")))
    }

    fn cast(&mut self, e: &Expr<'_>, scope: &Scope<'_>, depth: usize) -> R<Node> {
        let Expr::Cast {
            expr,
            type_name: Some(to),
        } = e
        else {
            return Err("an expression that has no rule".into());
        };
        let mark = self.loose.len();
        let x = self.expr(expr, scope, depth)?;
        // of no column: DuckDB may know the value before it reads a row, as it may of a `CASE`
        if self.loose.len() == mark {
            self.seen.choice = true;
            self.seen.arithmetic = true;
        }
        // the digits that `strftime` gives for one part are a number as they are; `1996-04` is not one
        let digits = matches!(unbracketed(expr), Expr::FunctionCall { name, args: Some(args), .. }
            if name.0.eq_ignore_ascii_case("strftime")
                && matches!(args.first(), Some(Expr::Literal(Literal::String(f))) if matches!(*f, "'%Y'" | "'%m'" | "'%d'")));
        if to.size.is_some() {
            return Err("`CAST` to a type with a size".into());
        }
        let ex = if digits { Ex::new(T::Integer) } else { x.ex };
        let (ex, sql) = rules::cast(to.name, ex, &x.sql)?;
        Ok(Node { ex, sql })
    }

    fn round(&mut self, args: &[Expr<'_>], scope: &Scope<'_>, depth: usize) -> R<Node> {
        let (x, digits) = match args {
            [x] => (x, Some("0")),
            [x, Expr::Literal(Literal::Numeric(n))] => (
                x,
                Some(*n).filter(|n| n.len() < 16 && n.bytes().all(|b| b.is_ascii_digit())),
            ),
            [x, _] => (x, None),
            _ => return Err("`round` with another number of arguments".into()),
        };
        let x = self.expr(x, scope, depth)?;
        let ex = rules::round(x.ex, digits.is_some())?;
        self.makes_negative_zero = true;
        Ok(Node {
            ex,
            sql: format!("humemdb_round({}, {})", x.sql, digits.unwrap_or_default()),
        })
    }

    fn binary(
        &mut self,
        (l, op, r): (&Expr<'_>, Operator, &Expr<'_>),
        scope: &Scope<'_>,
        chain: bool,
        depth: usize,
    ) -> R<Node> {
        let arithmetic = matches!(op, Operator::Add | Operator::Subtract | Operator::Multiply);
        // what each side holds, apart, and then both as part of what is around
        let outer = std::mem::take(&mut self.seen);
        // NaN passes through a division too: `x / NULLIF(NaN, 0)` is NaN
        let in_chain = arithmetic || op == Operator::Divide;
        self.chain = in_chain;
        let a = self.expr(l, scope, depth)?;
        let left = std::mem::take(&mut self.seen);
        self.chain = in_chain;
        let b = self.expr(r, scope, depth)?;
        let right = std::mem::replace(&mut self.seen, outer);
        self.seen.add(left);
        self.seen.add(right);
        self.seen.arithmetic |= arithmetic;
        self.joined((l, op, r), (a, b), (left, right), chain)
    }

    /// The rules of one operator over its two checked sides, and its text.
    fn joined(
        &mut self,
        (l, op, r): (&Expr<'_>, Operator, &Expr<'_>),
        (a, b): (Node, Node),
        (left, right): (Seen, Seen),
        chain: bool,
    ) -> R<Node> {
        let arithmetic = matches!(op, Operator::Add | Operator::Subtract | Operator::Multiply);
        let ex = rules::binary(op, operand(l, a.ex), operand(r, b.ex))?;
        self.makes_negative_zero |=
            matches!(op, Operator::Multiply | Operator::Divide) && ex.t == T::Real;
        // a divisor that DuckDB may know to be zero makes the quotient a NULL that it folds, as it does `NULL`
        if op == Operator::Divide && !never_folds_as_divisor(r) {
            self.seen.folds = true;
        }
        if matches!(op, Operator::And | Operator::Or) {
            self.seen.folds = true;
        }
        if op == Operator::Multiply {
            self.seen.product = true;
            // DuckDB's optimizer decides `c * x = d` and `0 * x` without the value of `x`, so a sum is never added
            // and nothing raises; it folds such a product of an integer that may overflow, where SQLite makes a
            // REAL; and it regroups the factors of a product, the constants first (#738, #810, #823)
            if (left.int_sum && constant(r)) || (right.int_sum && constant(l)) {
                return Err("a sum of integers times a constant: DuckDB may decide the comparison without adding the sum, where SQLite raises on an overflow".into());
            }
            let folded =
                |x: &Expr<'_>, seen: Seen| !constant(x) && (has_arithmetic(x) || seen.arithmetic);
            if (folded(l, left) && constant(r)) || (folded(r, right) && constant(l)) {
                return Err("integer arithmetic times a constant: DuckDB may fold the product without computing it, where SQLite turns an overflow into a REAL".into());
            }
            if ex.t == T::Integer && (left.choice || right.choice) {
                return Err("an integer product with a CASE or coalesce, whose value DuckDB may know and regroup, where SQLite turns an overflow into a REAL".into());
            }
            // the factors behind a name are not counted below, and DuckDB sees them all
            if ex.t == T::Integer && (left.named || right.named) {
                return Err("an integer product with a name that stands for arithmetic: DuckDB may regroup the factors, where SQLite turns an overflow into a REAL".into());
            }
            let (mut constants, mut others) = (0, 0);
            factors(l, &mut constants, &mut others);
            factors(r, &mut constants, &mut others);
            if constants >= 1 && others >= 2 {
                return Err("an integer product with a constant among two or more other factors: DuckDB regroups the factors, where SQLite turns an overflow into a REAL".into());
            }
        }
        let text = match op {
            Operator::And => "AND",
            Operator::Or => "OR",
            Operator::Equals => "=",
            Operator::NotEquals => "<>",
            Operator::Less => "<",
            Operator::LessEquals => "<=",
            Operator::Greater => ">",
            Operator::GreaterEquals => ">=",
            Operator::Add => "+",
            Operator::Subtract => "-",
            Operator::Multiply => "*",
            Operator::Divide => "//",
            Operator::Concat => "||",
            _ => return Err("a bit operator, `%`, or `->`".into()),
        };
        // SQLite truncates, gives NULL for a zero divisor, and a REAL for `-2^63 / -1`, where DuckDB raises. Of a
        // REAL it gives NULL for a zero divisor too, and for `inf / inf`, where DuckDB gives `inf` and NaN
        let sql = if op == Operator::Divide && ex.t == T::Real {
            format!("({} / NULLIF({}, 0))", a.sql, b.sql)
        } else if op == Operator::Divide {
            format!("({} // NULLIF({}, 0))", a.sql, b.sql)
        } else {
            format!("({} {text} {})", a.sql, b.sql)
        };
        // a REAL with no value: the whole chain is wrapped once (#737)
        let sql = if (arithmetic || op == Operator::Divide) && !chain && ex.t == T::Real {
            // the macro writes its argument twice, so wraps inside wraps double the text that DuckDB binds
            if wraps_deep(&sql) >= MAX_WRAPS {
                return Err(TOO_DEEP.into());
            }
            format!("humemdb_nan_null{sql}")
        } else {
            sql
        };
        Ok(Node { ex, sql })
    }
}

/// A nonzero integer, or `count`, `sum`, or `avg`, of which DuckDB knows nothing before it reads the rows.
fn never_folds_as_divisor(e: &Expr<'_>) -> bool {
    match bare(e) {
        // the digits before an exponent: `0e5` is zero
        Expr::Literal(Literal::Numeric(n)) => n
            .bytes()
            .take_while(|b| !matches!(b, b'e' | b'E'))
            .any(|b| matches!(b, b'1'..=b'9')),
        Expr::FunctionCall { name, .. } | Expr::FunctionCallStar { name, .. } => {
            matches!(name_of(name.0).as_str(), "count" | "sum" | "avg")
        }
        _ => false,
    }
}

/// Whether DuckDB finds the source `name` of the scope `of` when it is written in the scope `from`: no source in
/// between has that name, and no second source of `of`.
fn nameable(name: &str, from: &Scope<'_>, of: &Scope<'_>) -> R<()> {
    let mut at = Some(from);
    while let Some(s) = at {
        let called = s.sources.iter().filter(|x| x.name == name).count();
        let same = std::ptr::eq(s, of);
        if called > usize::from(same) {
            return Err(format!(
                "`{name}` names two sources, and DuckDB would not know which is meant"
            ));
        }
        if same {
            break;
        }
        at = s.parent;
    }
    Ok(())
}

/// The columns that `*` (or `name.*`) stands for.
fn star(
    only: Option<&str>,
    scope: &Scope<'_>,
    top: bool,
    exists: bool,
    cols: &mut Vec<Col>,
) -> R<Vec<String>> {
    let mut texts = Vec::new();
    for source in &scope.sources {
        if only.is_some_and(|t| source.name != t) {
            continue;
        }
        for c in &source.cols {
            if !c.faithful {
                return Err(
                    "`*` would include a column that the copy holds with another type".into(),
                );
            }
            if !c.binary {
                return Err(
                    "`*` would include a column with a collation other than BINARY, which DuckDB does not share".into(),
                );
            }
            // `EXISTS (SELECT * ...)` hands no value out
            if c.ex.t == T::Blob && !top && !exists {
                return Err("`*` in a subquery can hand a BLOB column to an expression".into());
            }
            texts.push(format!("{}.{}", quoted(&source.name), quoted(&c.name)));
            cols.push(c.clone());
        }
    }
    Ok(texts)
}

/// The columns of a `*` as result columns from position `at` of the `SELECT` whose scope is `own`.
fn starred_columns(
    own: usize,
    at: usize,
    texts: Vec<String>,
) -> impl Iterator<Item = (usize, String, Vec<(usize, String)>)> {
    texts
        .into_iter()
        .enumerate()
        .map(move |(i, text)| (at + i, text.clone(), vec![(own, text)]))
}
