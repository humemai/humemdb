//! Vector search in SQL (#480, form B): the function `vector_distance(a, b, metric)`, the one
//! statement shape that is answered from a vector index, and the SQL statement that makes the
//! index.
//!
//! The function is exact and there on every connection, so any statement can rank rows with
//! it. A `SELECT ... FROM t ORDER BY vector_distance(col, q, 'metric') [ASC] LIMIT k` over a
//! column that has a vector index of that metric is rewritten to ask the index for its `k`
//! nearest rows first and rank those with the same function, at the top of a statement or in a CTE or a subquery.
//! Recognising the shape is a scan of tokens, not a SQL parser (#22, #49): whatever it does not
//! recognise stays as written and is an exact scan.
//! The function itself is in `humemdb-vector`, with `vector_from_json` and `vector_to_json`.

use rusqlite::functions::{Context, FunctionFlags};
use rusqlite::types::{Value as S, ValueRef};

type FnResult<T> = rusqlite::Result<T>;

fn refuse<T>(message: String) -> FnResult<T> {
    Err(rusqlite::Error::UserFunctionError(message.into()))
}

#[cfg(test)]
thread_local! {
    /// How many times the query vector was read on this thread: once per search of an index.
    static CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// `humemdb_query_vector(q, dimensions)`: the blob that a vector index is asked about, from a blob
/// or a JSON array, checked against the dimensions of the index (null: any).
fn query_vector(ctx: &Context<'_>) -> FnResult<S> {
    #[cfg(test)]
    CALLS.with(|c| c.set(c.get() + 1));
    // A NULL query ranks no row first, as `vector_distance` of it is NULL for every row, and the
    // exact scan returns any `k` of them. The index is asked about the zero vector, which
    // is as far from every row, so that the statement runs the same way and the outer ORDER BY
    // sees NULL throughout. Without declared dimensions there is no zero vector to ask about.
    if matches!(ctx.get_raw(0), ValueRef::Null) {
        if let ValueRef::Integer(d) = ctx.get_raw(1)
            && let Ok(d) = usize::try_from(d)
        {
            return Ok(S::Blob(vec![0u8; d * 4]));
        }
        return refuse(
            "vector_distance: the query vector is NULL and the index has no declared dimensions: \
             bind a float32 blob or a JSON array"
                .into(),
        );
    }
    let v = humemdb_vector::floats("vector_distance", ctx.get_raw(0))?;
    if let ValueRef::Integer(d) = ctx.get_raw(1)
        && i64::try_from(v.len()) != Ok(d)
    {
        return refuse(format!(
            "vector_distance: the query vector has {} floats and the vector index has {d} \
             dimensions: the query vector must have the dimensions of the column",
            v.len()
        ));
    }
    Ok(S::Blob(v.iter().flat_map(|f| f.to_le_bytes()).collect()))
}

/// Register the helper that the index path calls.
pub(crate) fn register(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    conn.create_scalar_function("humemdb_query_vector", 2, flags, |ctx| query_vector(ctx))
}

// ---------------------------------------------------------------- tokens

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum K {
    Word,
    Quoted,
    Str,
    Num,
    Param,
    Punct(u8),
}

#[derive(Clone, Copy, Debug)]
struct Tok {
    kind: K,
    s: usize,
    e: usize,
    depth: i32,
}

#[cfg(test)]
thread_local! {
    /// The bytes this thread handed to the tokenizer, so that a test can see a rewrite read its
    /// text once.
    static TOKENIZED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The end of the variable that starts at `b[i]` (`?`, `:`, `@` or `$`), as SQLite reads it;
/// `None` when it is not one. `cast` is a `:` that follows a `:` (`x::vector`): its name is plain.
fn param_end(b: &[u8], i: usize, cast: bool) -> Option<usize> {
    let id = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
    if b[i] == b'?' {
        let mut e = i + 1;
        while b.get(e).is_some_and(u8::is_ascii_digit) {
            e += 1;
        }
        return Some(e);
    }
    let (mut e, mut n) = (i + 1, 0);
    while let Some(&c) = b.get(e) {
        if id(c) {
            n += 1;
        } else if c == b'(' && n > 0 && !cast {
            while b
                .get(e)
                .is_some_and(|&c| !c.is_ascii_whitespace() && c != b')')
            {
                e += 1;
            }
            if b.get(e) != Some(&b')') {
                return None;
            }
            e += 1;
            break;
        } else if c == b':' && b.get(e + 1) == Some(&b':') && !cast {
            // `$1::vector` is pgvector's cast of a parameter, not a Tcl name (SQLite would read
            // one name); any other `::name` is part of the name, as in SQLite
            let name = &b[e + 2..];
            let len = name.iter().position(|&c| !id(c)).unwrap_or(name.len());
            if name[..len].eq_ignore_ascii_case(b"vector") {
                break;
            }
            e += 1;
        } else {
            break;
        }
        e += 1;
    }
    (n > 0).then_some(e)
}

/// The tokens of `sql`, without its comments; `None` for a text that ends inside one of them.
fn tokens(sql: &str) -> Option<Vec<Tok>> {
    #[cfg(test)]
    TOKENIZED.with(|n| n.set(n.get() + sql.len()));
    let b = sql.as_bytes();
    let (mut i, mut depth) = (0, 0i32);
    let mut out = Vec::new();
    while i < b.len() {
        let c = b[i];
        let s = i;
        let kind = match c {
            _ if c.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                i += sql[i..].find('\n').unwrap_or(sql.len() - i);
                continue;
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += sql[i + 2..].find("*/").map_or(sql.len() - i, |n| n + 4);
                continue;
            }
            // a BLOB literal, `X'00ff'`, is one token
            b'\'' | b'"' | b'`' | b'x' | b'X'
                if c.is_ascii_punctuation() || b.get(i + 1) == Some(&b'\'') =>
            {
                let c = if c == b'x' || c == b'X' {
                    i += 1;
                    b'\''
                } else {
                    c
                };
                i += 1;
                loop {
                    match b.get(i) {
                        None => return None,
                        Some(&q) if q == c => {
                            if b.get(i + 1) == Some(&c) {
                                i += 2;
                            } else {
                                i += 1;
                                break;
                            }
                        }
                        Some(_) => i += 1,
                    }
                }
                if c == b'\'' { K::Str } else { K::Quoted }
            }
            b'[' => {
                i = s + sql[s..].find(']')? + 1;
                K::Quoted
            }
            // SQLite's variables (`sqlite3GetToken`): `?` and digits; `:`, `@` or `$` and name
            // characters (letters, digits, `_`, `$`, any byte of 0x80 or more), with Tcl's `::`
            // inside the name and a `(...)` suffix to the next space or `)`. The `:` of a
            // `::cast` is the exception: it takes only the type name
            b'?' | b':' | b'$' | b'@' => match param_end(
                b,
                i,
                out.last()
                    .is_some_and(|p: &Tok| p.kind == K::Punct(b':') && p.e == i),
            ) {
                Some(end) => {
                    i = end;
                    K::Param
                }
                None => {
                    i += 1;
                    K::Punct(c)
                }
            },
            // a byte of 0x80 or more belongs to a multi-byte character, which SQLite takes as part
            // of a name: the token is whole characters, so slicing it cannot split one
            _ if c.is_ascii_alphabetic() || c == b'_' || c >= 0x80 => {
                while i < b.len()
                    && (b[i].is_ascii_alphanumeric()
                        || b[i] == b'_'
                        || b[i] == b'$'
                        || b[i] >= 0x80)
                {
                    i += 1;
                }
                K::Word
            }
            _ if c.is_ascii_digit() => {
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'.') {
                    i += 1;
                }
                K::Num
            }
            _ => {
                i += 1;
                K::Punct(c)
            }
        };
        let tok_depth = match kind {
            K::Punct(b'(') => {
                depth += 1;
                depth - 1
            }
            K::Punct(b')') => {
                depth -= 1;
                depth
            }
            _ => depth,
        };
        out.push(Tok {
            kind,
            s,
            e: i,
            depth: tok_depth,
        });
    }
    (depth == 0).then_some(out)
}

fn is_word(sql: &str, t: &Tok, w: &str) -> bool {
    t.kind == K::Word && sql[t.s..t.e].eq_ignore_ascii_case(w)
}

/// An identifier token, unquoted.
fn ident(sql: &str, t: &Tok) -> Option<String> {
    let text = &sql[t.s..t.e];
    match t.kind {
        K::Word => Some(text.to_owned()),
        K::Quoted => {
            let q = text.as_bytes()[0];
            let (open, close) = if q == b'[' {
                ('[', ']')
            } else {
                (q as char, q as char)
            };
            let inner = text.strip_prefix(open)?.strip_suffix(close)?;
            Some(inner.replace(&format!("{close}{close}"), &close.to_string()))
        }
        _ => None,
    }
}

/// An identifier token, or the text in single quotes that SQLite takes where it expects a name.
fn name_of(sql: &str, t: &Tok) -> Option<String> {
    match t.kind {
        K::Str if sql.as_bytes()[t.s] == b'\'' => Some(sql[t.s + 1..t.e - 1].replace("''", "'")),
        _ => ident(sql, t),
    }
}

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Whether a statement may hold the shape: the word is there. A cheap test, so that every other
/// statement runs as it did.
pub(crate) fn mentions(sql: &str) -> bool {
    sql.as_bytes()
        .windows(15)
        .any(|w| w.eq_ignore_ascii_case(b"vector_distance"))
}

/// The numbers that SQLite gives to the bare `?` of a statement, with where each stands, so that text can be added that
/// names one parameter twice. `None` for a statement with a `$x` or `@x`.
fn numbers(sql: &str, toks: &[Tok]) -> Option<Vec<(usize, usize)>> {
    let mut out = Vec::new();
    let mut n = 0usize;
    let mut names: Vec<&str> = Vec::new();
    for t in toks.iter().filter(|t| t.kind == K::Param) {
        let text = &sql[t.s..t.e];
        match text.as_bytes()[0] {
            b'?' if text.len() == 1 => {
                n += 1;
                out.push((t.s, n));
            }
            // `?N`: SQLite's next bare `?` is one more than the largest number so far
            b'?' => n = n.max(text[1..].parse::<usize>().ok()?),
            b':' => {
                if !names.contains(&text) {
                    names.push(text);
                    n += 1;
                }
            }
            _ => return None,
        }
    }
    Some(out)
}

/// A part of the statement with its bare `?` numbered.
fn numbered(sql: &str, numbers: &[(usize, usize)], (from, to): (usize, usize)) -> String {
    let mut out = String::with_capacity(to - from + 8);
    let mut at = from;
    for (mark, n) in numbers.iter().filter(|m| (from..to).contains(&m.0)) {
        out.push_str(&sql[at..=*mark]);
        out.push_str(&n.to_string());
        at = mark + 1;
    }
    out.push_str(&sql[at..to]);
    out
}

/// A recognised `SELECT`: the parts that the rewrite uses, as byte ranges of the text.
struct Shape {
    table: String,
    alias: Option<String>,
    column: String,
    /// Cosine, not Euclidean.
    cosine: bool,
    query: (usize, usize),
    limit: (usize, usize),
    /// The end of `FROM table [alias] [WHERE column IS NOT NULL]`, and whether it has the `WHERE`.
    at: usize,
    filtered: bool,
    /// The condition of a `WHERE` that selects among the rows of the index.
    filter: Option<(usize, usize)>,
    /// The name that `ORDER BY` uses for the distance, where a `*` in the list may hold a column of that name.
    named: Option<String>,
}

/// The names that a `WITH` gives to its queries (and the windows, which are written alike): a table of that name is not
/// the one with the index.
fn with_names(sql: &str, toks: &[Tok]) -> Vec<String> {
    let mut names = Vec::new();
    for i in 1..toks.len() {
        if !is_word(sql, &toks[i], "as") {
            continue;
        }
        let mut j = i + 1;
        while toks
            .get(j)
            .is_some_and(|t| is_word(sql, t, "not") || is_word(sql, t, "materialized"))
        {
            j += 1;
        }
        if toks.get(j).is_none_or(|t| t.kind != K::Punct(b'(')) {
            continue;
        }
        // `name AS (` or `name(column, ...) AS (`
        let mut at = i - 1;
        if toks[at].kind == K::Punct(b')') {
            let Some(open) = (0..at)
                .rev()
                .find(|&o| toks[o].depth == toks[at].depth && toks[o].kind == K::Punct(b'('))
            else {
                continue;
            };
            let Some(before) = open.checked_sub(1) else {
                continue;
            };
            at = before;
        }
        names.extend(name_of(sql, &toks[at]));
    }
    names
}

/// How many `SELECT`s in parentheses are looked at, each by a scan of its text: enough for a statement that a person or a
/// program means, and a bound on the work for any other.
const SELECTS: usize = 64;

/// Every `SELECT` of the shape: the statement itself (after `EXPLAIN QUERY PLAN` too), and those in
/// parentheses, which are CTEs and subqueries, up to [`SELECTS`] of them.
fn recognise(sql: &str, mut toks: Vec<Tok>) -> Vec<Shape> {
    if toks.last().is_some_and(|t| t.kind == K::Punct(b';')) {
        toks.pop();
    }
    let word = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_word(sql, t, w));
    let start = if word(0, "explain") && word(1, "query") && word(2, "plan") {
        3
    } else {
        0
    };
    // a statement that writes reads its rows as SQLite does
    let writes = |i: usize| {
        ["insert", "update", "delete"].iter().any(|w| word(i, w))
            || word(i, "replace") && word(i + 1, "into")
    };
    if !(word(start, "select") || word(start, "with"))
        || (0..toks.len()).any(|i| toks[i].depth == 0 && writes(i))
    {
        return Vec::new();
    }
    let names = with_names(sql, &toks);
    // the text that is added names tables of HumemDB
    if names
        .iter()
        .any(|n| n.to_ascii_lowercase().starts_with("humemdb_"))
    {
        return Vec::new();
    }
    let inner = (start..toks.len())
        .filter(|&i| toks[i].kind == K::Punct(b'(') && word(i + 1, "select"))
        .take(SELECTS)
        .filter_map(|i| {
            let end = (i + 1..toks.len())
                .find(|&j| toks[j].depth == toks[i].depth && toks[j].kind == K::Punct(b')'))?;
            Some(&toks[i + 1..end])
        });
    std::iter::once(&toks[start..])
        .chain(inner)
        .filter_map(|select| nearest_rows(sql, select))
        .filter(|s| !names.iter().any(|n| n.eq_ignore_ascii_case(&s.table)))
        .collect()
}

/// `column` or `owner.column`, as the column.
fn column_of(sql: &str, toks: &[Tok], owner: &str) -> Option<String> {
    match toks {
        [c] => ident(sql, c),
        [q, dot, c] if dot.kind == K::Punct(b'.') => ident(sql, q)?
            .eq_ignore_ascii_case(owner)
            .then(|| ident(sql, c))?,
        _ => None,
    }
}

/// The tokens of one `SELECT`, all of them, where it has the shape.
fn nearest_rows(sql: &str, toks: &[Tok]) -> Option<Shape> {
    let base = toks.first()?.depth;
    let top = |w: &str| {
        toks.iter()
            .enumerate()
            .filter(|(_, t)| t.depth == base && is_word(sql, t, w))
            .map(|(i, _)| i)
            .collect::<Vec<_>>()
    };
    if !is_word(sql, toks.first()?, "select") {
        return None;
    }
    // one plain SELECT over one table: nothing that changes which rows are ranked or how many
    for w in [
        "join",
        "group",
        "having",
        "union",
        "intersect",
        "except",
        "window",
        "offset",
        "distinct",
        "with",
        "values",
        "returning",
        "natural",
        "cross",
        "indexed",
    ] {
        if !top(w).is_empty() {
            return None;
        }
    }
    let (select, from, order, limit, wher) = (
        top("select"),
        top("from"),
        top("order"),
        top("limit"),
        top("where"),
    );
    if select.len() != 1 || from.len() != 1 || order.len() != 1 || limit.len() != 1 {
        return None;
    }
    // an aggregate or a window function in the list reads every row, and the rewrite would hand
    // it the candidates only: `count(*)` would count them
    if from[0] > select[0] {
        for i in select[0]..from[0] {
            let word = |w: &str| ident(sql, &toks[i]).is_some_and(|n| n.eq_ignore_ascii_case(w));
            let call = toks.get(i + 1).is_some_and(|n| n.kind == K::Punct(b'('));
            if word("over")
                || (call
                    && [
                        "count",
                        "sum",
                        "avg",
                        "total",
                        "min",
                        "max",
                        "group_concat",
                        "string_agg",
                        "json_group_array",
                        "json_group_object",
                        "jsonb_group_array",
                        "jsonb_group_object",
                        "humemdb_vector_ids",
                    ]
                    .iter()
                    .any(|w| word(w)))
            {
                return None;
            }
        }
    }
    let (from, order, limit) = (from[0], order[0], limit[0]);
    if !(from < order && order < limit) {
        return None;
    }
    // FROM table [[AS] alias] [WHERE ...] ORDER
    let t = |i: usize| toks.get(i);
    let table = ident(sql, t(from + 1)?)?;
    let (alias, after) = match toks.get(from + 2) {
        Some(x) if is_word(sql, x, "as") => (Some(ident(sql, t(from + 3)?)?), from + 4),
        Some(x)
            if matches!(x.kind, K::Word | K::Quoted)
                && !is_word(sql, x, "order")
                && !is_word(sql, x, "where") =>
        {
            (Some(ident(sql, x)?), from + 3)
        }
        _ => (None, from + 2),
    };
    let owner = alias.as_deref().unwrap_or(&table);
    let condition = match wher[..] {
        [] if after == order => None,
        [w] if after == w && w < order => Some(&toks[w + 1..order]),
        _ => return None,
    };
    // ORDER BY vector_distance(col, query, 'metric') [ASC] LIMIT k, or by the name of that column of the list
    if !is_word(sql, t(order + 1)?, "by") {
        return None;
    }
    let mut named = None;
    let (call, mut next) = if is_word(sql, t(order + 2)?, "vector_distance") {
        let close = (order + 4..toks.len())
            .find(|&i| toks[i].depth == base && toks[i].kind == K::Punct(b')'))?;
        (&toks[order + 2..=close], close + 1)
    } else {
        let name = ident(sql, t(order + 2)?)?;
        let mut found = None;
        for item in toks[1..from].split(|t| t.depth == base && t.kind == K::Punct(b',')) {
            let last = item.last()?;
            if last.kind == K::Punct(b'*') {
                named = Some(name.clone());
            } else if name_of(sql, last).is_some_and(|n| n.eq_ignore_ascii_case(&name)) {
                // SQLite takes the first of two columns of that name
                if found.is_some() {
                    return None;
                }
                let mut end = item.len() - 1;
                if end > 0 && is_word(sql, &item[end - 1], "as") {
                    end -= 1;
                } else if is_word(sql, last, "isnull") || is_word(sql, last, "notnull") {
                    // an operator and no name
                    return None;
                }
                found = Some(&item[..end]);
            }
        }
        (found?, order + 3)
    };
    // `vector_distance ( col , query , 'metric' )` and nothing after it
    if !is_word(sql, call.first()?, "vector_distance")
        || call.get(1)?.kind != K::Punct(b'(')
        || (2..call.len()).find(|&i| call[i].depth == base && call[i].kind == K::Punct(b')'))
            != Some(call.len() - 1)
    {
        return None;
    }
    let close = call.len() - 1;
    let commas: Vec<usize> = (2..close)
        .filter(|&i| call[i].depth == base + 1 && call[i].kind == K::Punct(b','))
        .collect();
    let [c1, c2] = commas[..] else {
        return None;
    };
    let column = column_of(sql, &call[2..c1], owner)?;
    // a filter gives the index the rows to search among, but for the one that every row of the index passes
    let mut filter = None;
    if let Some(c) = condition {
        let not_null = |n: usize, words: &[&str]| {
            c.len() == n + words.len()
                && words.iter().zip(&c[n..]).all(|(w, t)| is_word(sql, t, w))
                && column_of(sql, &c[..n], owner).is_some_and(|c| c.eq_ignore_ascii_case(&column))
        };
        if ![1, 3]
            .iter()
            .any(|&n| not_null(n, &["is", "not", "null"]) || not_null(n, &["notnull"]))
        {
            if !moves(sql, c, &toks[1..from], base) {
                return None;
            }
            filter = Some((c.first()?.s, c.last()?.e));
        }
    }
    // the metric is a literal
    let [m] = &call[c2 + 1..close] else {
        return None;
    };
    if m.kind != K::Str {
        return None;
    }
    // the negative inner product is an exact scan: no index ranks by it
    let cosine = match sql[m.s + 1..m.e - 1].trim().to_ascii_lowercase().as_str() {
        "cosine" => true,
        "l2" => false,
        _ => return None,
    };
    if c1 + 1 >= c2 {
        return None;
    }
    let query = (call[c1 + 1].s, call[c2 - 1].e);
    if is_word(sql, toks.get(next)?, "asc") {
        next += 1;
    }
    if !is_word(sql, toks.get(next)?, "limit") || next != limit {
        return None;
    }
    let k = toks.get(limit + 1)?;
    if !matches!(k.kind, K::Num | K::Param) {
        return None;
    }
    if limit + 2 != toks.len() {
        return None;
    }
    // the query vector is an expression that does not read the table: a name in it is a function
    for i in c1 + 1..c2 {
        if matches!(call[i].kind, K::Word | K::Quoted)
            && call.get(i + 1).is_none_or(|n| n.kind != K::Punct(b'('))
        {
            return None;
        }
    }
    Some(Shape {
        table,
        alias,
        column,
        cosine,
        query,
        limit: (k.s, k.e),
        at: toks[order - 1].e,
        filtered: condition.is_some(),
        filter,
        named,
    })
}

/// Whether the condition `c` means the same in a `SELECT` of its own over the table: it uses no name that the list of this one, `list`,
/// gives to an expression, which SQLite would read there, and none that the rewrite gives. One with a distance in it computes that for each row, as the exact scan does.
fn moves(sql: &str, c: &[Tok], list: &[Tok], base: i32) -> bool {
    let given: Vec<String> = list
        .split(|t| t.depth == base && t.kind == K::Punct(b','))
        .filter(|item| match item {
            [_, dot, _] => dot.kind != K::Punct(b'.'),
            _ => item.len() > 1,
        })
        .filter_map(|item| name_of(sql, item.last()?))
        .collect();
    !c.is_empty()
        && !c.iter().any(|t| {
            name_of(sql, t).is_some_and(|n| {
                let ours = ["vector_distance", "humemdb_ids", "humemdb_key"];
                ours.iter().any(|o| n.eq_ignore_ascii_case(o))
                    || given.iter().any(|g| g.eq_ignore_ascii_case(&n))
            })
        })
}

/// What the rewrite needs to know of the index: its name in `humemdb-vector`, its key table if there is one,
/// the key column of the node table, and the declared dimensions.
pub(crate) struct Index {
    pub search_table: String,
    pub key_table: Option<String>,
    pub key_column: String,
    pub dimensions: Option<i64>,
}

/// The statement rewritten so that each `SELECT` of the shape asks the vector index of its column for the `k` nearest
/// rows, or `None` when there is none, or no index of that metric covers the column. `find` looks an index up: it is
/// given the table, the column, whether the metric is cosine (else l2), and a name that must be no column of the table.
pub(crate) fn rewrite(
    sql: &str,
    mut find: impl FnMut(&str, &str, bool, Option<&str>) -> Option<Index>,
) -> Option<String> {
    let toks = tokens(sql)?;
    let numbers = numbers(sql, &toks)?;
    // what takes the place of a part of the text, or of nothing between two
    let mut added: Vec<((usize, usize), String)> = recognise(sql, toks)
        .iter()
        .filter_map(|s| {
            let index = find(&s.table, &s.column, s.cosine, s.named.as_deref())?;
            let query = numbered(sql, &numbers, s.query);
            let limit = numbered(sql, &numbers, s.limit);
            let filter = s.filter.map(|f| numbered(sql, &numbers, f));
            let part = s.filter.unwrap_or((s.at, s.at));
            Some((
                part,
                condition(&query, &limit, s, &index, filter.as_deref()),
            ))
        })
        .collect();
    added.sort_by_key(|a| a.0);
    // a search inside the condition of another is written with it
    let mut end = 0;
    added.retain(|(part, _)| {
        let apart = part.0 >= end;
        end = end.max(part.1);
        apart
    });
    // up to the first condition the text stays as it is, since SQLite names a column without a name by its text; after it, the
    // conditions have moved SQLite's own numbers
    let mut from = added.first()?.0.0;
    let mut out = sql[..from].to_owned();
    for (part, condition) in added {
        out.push_str(&numbered(sql, &numbers, (from, part.0)));
        out.push_str(&condition);
        from = part.1;
    }
    out.push_str(&numbered(sql, &numbers, (from, sql.len())));
    Some(out)
}

/// The condition that leaves a `SELECT` of the shape the rows that the index finds, among those that pass `filter`.
fn condition(query: &str, k: &str, shape: &Shape, index: &Index, filter: Option<&str>) -> String {
    let dims = index
        .dimensions
        .map_or_else(|| "NULL".to_owned(), |d| d.to_string());
    let owner = quote_ident(shape.alias.as_deref().unwrap_or(&shape.table));
    let key = format!("{owner}.{}", quote_ident(&index.key_column));
    // a negative LIMIT is every row
    let wanted = format!(
        "CASE WHEN CAST({k} AS INTEGER) < 0 THEN {} ELSE CAST({k} AS INTEGER) END",
        i64::MAX
    );
    // The filter is a `SELECT` of its own over the table, before the search and not inside its arguments: its names find no column but
    // the table's and those of the statement around, and its parameters come before those of the search, as in the text.
    let (first, ids) = filter.map_or_else(Default::default, |filter| {
        let table = quote_ident(&shape.table);
        let passing = match &index.key_table {
            None => format!(
                "SELECT humemdb_vector_ids({key}) AS \"humemdb_ids\" FROM {table} AS {owner} WHERE ({filter})"
            ),
            Some(kt) => {
                let kt = quote_ident(kt);
                format!(
                    "SELECT humemdb_vector_ids({kt}.\"rid\") AS \"humemdb_ids\" FROM (SELECT {key} AS \"humemdb_key\" FROM {table} AS {owner} WHERE ({filter})) AS \"p\" JOIN {kt} ON {kt}.\"key\" = \"p\".\"humemdb_key\""
                )
            }
        };
        (
            format!("({passing}) AS \"f\" CROSS JOIN "),
            ", \"f\".\"humemdb_ids\"",
        )
    });
    let rowids = format!(
        "SELECT humemdb_vector_search.rowid AS \"r\" FROM {first}humemdb_vector_search('{}', humemdb_query_vector({query}, {dims}), {wanted}{ids})",
        index.search_table
    );
    let inner = match &index.key_table {
        None => rowids,
        Some(kt) => {
            let kt = quote_ident(kt);
            format!(
                "SELECT {kt}.\"key\" FROM ({rowids}) AS \"v\" JOIN {kt} ON {kt}.\"rid\" = \"v\".\"r\""
            )
        }
    };
    match (filter, shape.filtered) {
        (Some(_), _) => format!("{key} IN ({inner})"),
        (None, true) => format!(" AND {key} IN ({inner})"),
        (None, false) => format!(" WHERE {key} IN ({inner})"),
    }
}

// ---------------------------------------------------------------- pgvector operators

/// Whether the text may hold a pgvector distance operator. A cheap test, so that every other
/// statement runs as it did.
pub(crate) fn has_pgvector_operator(sql: &str) -> bool {
    ["<=>", "<->", "<#>"].iter().any(|op| sql.contains(op))
}

/// The pgvector operator whose three tokens start at `i`, as its metric and symbol: `<=>` cosine
/// distance, `<->` Euclidean (L2) distance, `<#>` negative inner product.
fn vector_operator(toks: &[Tok], i: usize) -> Option<(&'static str, &'static str)> {
    let t = toks.get(i..i + 3)?;
    if t[0].e != t[1].s || t[1].e != t[2].s {
        return None;
    }
    match (t[0].kind, t[1].kind, t[2].kind) {
        (K::Punct(b'<'), K::Punct(b'='), K::Punct(b'>')) => Some(("cosine", "<=>")),
        (K::Punct(b'<'), K::Punct(b'-'), K::Punct(b'>')) => Some(("l2", "<->")),
        (K::Punct(b'<'), K::Punct(b'#'), K::Punct(b'>')) => Some(("ip", "<#>")),
        _ => None,
    }
}

/// Words that start or end a clause, so that they are never an operand.
const CLAUSE_WORDS: [&str; 34] = [
    "select",
    "from",
    "where",
    "and",
    "or",
    "not",
    "by",
    "order",
    "group",
    "having",
    "limit",
    "offset",
    "on",
    "in",
    "is",
    "as",
    "when",
    "then",
    "else",
    "case",
    "end",
    "between",
    "like",
    "glob",
    "union",
    "all",
    "distinct",
    "asc",
    "desc",
    "using",
    "join",
    "values",
    "set",
    "returning",
];

fn is_clause_word(sql: &str, t: &Tok) -> bool {
    t.kind == K::Word
        && CLAUSE_WORDS
            .iter()
            .any(|w| sql[t.s..t.e].eq_ignore_ascii_case(w))
}

/// An operand of a distance operator: the expression itself, and the expression with its
/// `::vector` casts, which SQLite cannot parse and which change nothing here.
struct Operand {
    atom: (usize, usize),
    whole: (usize, usize),
}

const NEST: &str = "wrap each operand of a distance operator in parentheses, as in `(a) <=> (b)`";

fn chain(symbol: &str) -> String {
    format!(
        "`{symbol}` is next to another distance operator, and a distance is a number, not a \
         vector: compare the distances instead, as in `(a <=> b) < (c <=> d)`"
    )
}

fn arithmetic(t: &Tok) -> bool {
    matches!(
        t.kind,
        K::Punct(b'+' | b'-' | b'*' | b'/' | b'%' | b'|' | b'&' | b'~' | b'^')
    )
}

/// The type name of a cast whose name is token `j`: the tokenizer reads `::vector` as a `:` and
/// the parameter `:vector`.
fn cast_name<'a>(sql: &'a str, toks: &[Tok], j: usize) -> Option<&'a str> {
    let t = toks.get(j)?;
    let prev = toks.get(j.checked_sub(1)?)?;
    (t.kind == K::Param
        && sql.as_bytes()[t.s] == b':'
        && prev.kind == K::Punct(b':')
        && prev.e == t.s)
        .then(|| &sql[t.s + 1..t.e])
}

/// The fix for a statement that SQLite could not parse and that holds PostgreSQL's `x::type` cast
/// of something that is not a vector (#618): SQLite has no such cast (its SQL is SQLite's, #11),
/// so the error names the form SQLite reads. `None` when the text holds no such cast.
pub(crate) fn cast_hint(sql: &str) -> Option<String> {
    if !sql.contains("::") {
        return None;
    }
    let toks = tokens(sql)?;
    let name = (0..toks.len()).find_map(|j| {
        let name = cast_name(sql, &toks, j)?;
        (!name.eq_ignore_ascii_case("vector")).then_some(name)
    })?;
    let form = match name.to_ascii_lowercase().as_str() {
        "date" => "date(x)".to_owned(),
        "timestamp" | "timestamptz" | "datetime" => "datetime(x)".to_owned(),
        "int" | "int2" | "int4" | "int8" | "integer" | "smallint" | "bigint" | "bool"
        | "boolean" => "CAST(x AS INTEGER)".to_owned(),
        "float" | "float4" | "float8" | "real" | "double" | "numeric" | "decimal" => {
            "CAST(x AS REAL)".to_owned()
        }
        "text" | "varchar" | "char" | "uuid" | "json" | "jsonb" => "CAST(x AS TEXT)".to_owned(),
        _ => "CAST(x AS INTEGER), CAST(x AS REAL) or CAST(x AS TEXT)".to_owned(),
    };
    Some(format!(
        "`::{name}` is PostgreSQL's cast, and HumemDB's SQL is SQLite's, which has no `::` cast \
         (only `::vector` on a vector is read): write {form} for `x::{name}` (date(x) and \
         datetime(x) read a date or time text; CAST(x AS INTEGER), CAST(x AS REAL) and CAST(x AS \
         TEXT) convert), and the same around a parameter, as in date(?)"
    ))
}

/// DuckDB's joins that SQLite reads as a table name: the word after a table is its alias, so
/// `trade ANTI JOIN price` runs as `trade AS anti JOIN price` and returns the wrong rows (#696).
const DUCKDB_JOINS: [&str; 4] = ["anti", "semi", "asof", "positional"];

/// Words after which a name is a table or an expression, not a table that has just ended.
const NOT_A_TABLE: [&str; 32] = [
    "as", "join", "from", "into", "update", "table", "on", "and", "or", "not", "select", "where",
    "by", "set", "using", "in", "is", "like", "then", "else", "when", "case", "distinct", "all",
    "exists", "values", "with", "having", "between", "glob", "match", "regexp",
];

/// Whether the text holds one of the four words, ignoring case. A byte scan that starts at the
/// few letters they start with, so that a statement without them is not tokenized.
fn has_duckdb_join_word(sql: &str) -> bool {
    let b = sql.as_bytes();
    // the first two letters as one number: one compare a byte, no branch for ordinary text
    let two = |w: &[u8; 2]| u16::from_le_bytes([w[0] | 0x20, w[1] | 0x20]);
    let (an, se, asx, po) = (two(b"an"), two(b"se"), two(b"as"), two(b"po"));
    b.windows(2).enumerate().any(|(i, w)| {
        let t = u16::from_le_bytes([w[0] | 0x20, w[1] | 0x20]);
        ((t == an) | (t == se) | (t == asx) | (t == po))
            && DUCKDB_JOINS.iter().any(|w| {
                b[i..].len() >= w.len() && b[i..][..w.len()].eq_ignore_ascii_case(w.as_bytes())
            })
    })
}

/// Whether a `JOIN` word follows token `i` directly, past the words that go before
/// it (`NATURAL`, `LEFT`, `RIGHT`, `FULL`, `OUTER`, `INNER`, `CROSS`).
fn join_after(sql: &str, toks: &[Tok], i: usize) -> bool {
    let mut j = i + 1;
    while let Some(t) = toks.get(j) {
        if is_word(sql, t, "join") {
            return true;
        }
        let before = [
            "natural", "left", "right", "full", "outer", "inner", "cross",
        ];
        if t.kind != K::Word || !before.iter().any(|w| is_word(sql, t, w)) || j > i + 4 {
            return false;
        }
        j += 1;
    }
    false
}

/// The refusal for DuckDB's `ANTI JOIN`, `SEMI JOIN`, `ASOF JOIN` and `POSITIONAL JOIN` (#696).
/// SQLite reads the word as the alias of the table before it and joins plainly, with no error,
/// so the statement would return rows that DuckDB does not. The word is refused when it stands
/// unquoted, without `AS`, right after a table (a name, `schema.name` or a `)`) and right before
/// a join, and the statement uses it nowhere else as a name (as in `anti.x`). `Ok` otherwise.
pub(crate) fn duckdb_join_hint(sql: &str) -> Result<(), String> {
    if !has_duckdb_join_word(sql) {
        return Ok(());
    }
    // unbalanced or unterminated text: SQLite gives its own error
    let Some(toks) = tokens(sql) else {
        return Ok(());
    };
    let named = |t: &Tok| match t.kind {
        K::Word | K::Quoted => ident(sql, t),
        _ => None,
    };
    let candidate = |i: usize| -> Option<&'static str> {
        let t = &toks[i];
        let w = DUCKDB_JOINS.iter().find(|w| is_word(sql, t, w))?;
        let prev = toks.get(i.checked_sub(1)?)?;
        let after_table = match prev.kind {
            K::Quoted => true,
            K::Punct(b')') => true,
            K::Word => !NOT_A_TABLE.iter().any(|k| is_word(sql, prev, k)),
            _ => false,
        };
        (after_table && join_after(sql, &toks, i)).then_some(*w)
    };
    let found: Vec<(usize, &str)> = (0..toks.len())
        .filter_map(|i| candidate(i).map(|w| (i, w)))
        .collect();
    for &(i, w) in &found {
        // the word is a real name when the statement uses it anywhere else
        let used = toks.iter().enumerate().any(|(k, t)| {
            k != i
                && !found.iter().any(|&(f, _)| f == k)
                && named(t).is_some_and(|n| n.eq_ignore_ascii_case(w))
        });
        if used {
            continue;
        }
        let form = match w {
            "anti" => "WHERE NOT EXISTS (SELECT 1 FROM ...)",
            "semi" => "WHERE EXISTS (SELECT 1 FROM ...)",
            "asof" => {
                "a subquery with ORDER BY ... DESC LIMIT 1 that picks the nearest earlier row"
            }
            _ => "a join on row_number() OVER () of both sides",
        };
        let upper = w.to_ascii_uppercase();
        return Err(format!(
            "`{upper} JOIN` is DuckDB's join, and HumemDB's SQL is SQLite's, which reads `{w}` as \
             a name for the table before it and would join plainly, with other rows: write {form} \
             instead (or `AS {w}` if `{w}` is meant as a name)"
        ));
    }
    Ok(())
}

fn check_cast(name: &str) -> Result<(), String> {
    if name.eq_ignore_ascii_case("vector") {
        Ok(())
    } else {
        Err(format!(
            "`::{name}` is not supported: HumemDB vectors are float32, pgvector's `vector`: drop \
             the cast, or write `::vector`"
        ))
    }
}

/// The `)` that closes the `(` at `open`.
fn closing(toks: &[Tok], open: usize) -> Option<usize> {
    (open + 1..toks.len())
        .find(|&i| toks[i].kind == K::Punct(b')') && toks[i].depth == toks[open].depth)
}

/// The `(` that the `)` at `close` closes.
fn opening(toks: &[Tok], close: usize) -> Option<usize> {
    (0..close)
        .rev()
        .find(|&i| toks[i].kind == K::Punct(b'(') && toks[i].depth == toks[close].depth)
}

/// For `CAST(expr AS vector)` or `CAST(expr AS vector(N))`, with `cast` the index of the `CAST`
/// word and `close` that of its `)`: the first and last token of `expr`. pgvector's other spelling of `::vector`.
fn cast_inner(sql: &str, toks: &[Tok], cast: usize, close: usize) -> Option<(usize, usize)> {
    if !is_word(sql, toks.get(cast)?, "cast")
        || toks.get(cast + 1)?.kind != K::Punct(b'(')
        || closing(toks, cast + 1) != Some(close)
    {
        return None;
    }
    let mut k = close.checked_sub(1)?;
    if toks[k].kind == K::Punct(b')') {
        k = k.checked_sub(3)?;
        if toks[k + 1].kind != K::Punct(b'(') || toks[k + 2].kind != K::Num {
            return None;
        }
    }
    (k >= cast + 4 && is_word(sql, &toks[k], "vector") && is_word(sql, &toks[k - 1], "as"))
        .then(|| (cast + 2, k - 2))
}

/// The tokens `a..=b` of an operand without the wrappers that change nothing here (#623): a
/// trailing `::vector` or `::vector(N)`, `CAST(expr AS vector)` and `CAST(expr AS vector(N))`,
/// and parentheses around a cast, to any depth. Parentheses are dropped only when what they hold
/// loses a cast (so a subquery, a list or a plain `(a + b)` keeps them). A trailing cast that
/// follows a distance operator of the same level belongs to that operator's operand, so it stays.
/// A cast to another type is refused, as it is anywhere in an operand. Iterative, and refused
/// past `MAX_NESTING` groups, so a deep text is an error, never a stack overflow. Every scan over
/// the operand (the operator check, the match of a `CAST(` or a group) is charged to one budget
/// of `MAX_NESTING` passes over it, so many casts are refused, not rescanned quadratically (#638).
fn strip_casts(
    sql: &str,
    toks: &[Tok],
    mut a: usize,
    mut b: usize,
) -> Result<(usize, usize), String> {
    // the last state that lost a cast (or the operand itself): groups above it are dropped only
    // when a cast was found under them
    let mut kept = (a, b);
    let mut groups = 0usize;
    let mut budget = MAX_NESTING * (b - a + 1);
    loop {
        // an operator at this level: the cast at the end is its operand's, not this operand's
        let has_operator = || {
            (a..=b).any(|i| toks[i].depth == toks[a].depth && vector_operator(toks, i).is_some())
        };
        // a scan over `a..=b` is charged before it runs
        let cost = b - a + 1;
        if (b >= a + 2 && cast_name(sql, toks, b).is_some()) || toks[b].kind == K::Punct(b')') {
            budget = budget
                .checked_sub(cost)
                .ok_or_else(|| too_much(MAX_NESTING))?;
        }
        if b >= a + 2
            && let Some(name) = cast_name(sql, toks, b)
            && !has_operator()
        {
            check_cast(name)?;
            b -= 2;
            kept = (a, b);
        } else if b >= a + 5
            && toks[b].kind == K::Punct(b')')
            && toks[b - 1].kind == K::Num
            && toks[b - 2].kind == K::Punct(b'(')
            && let Some(name) = cast_name(sql, toks, b - 3)
            && !has_operator()
        {
            check_cast(name)?;
            b -= 5;
            kept = (a, b);
        } else if toks[b].kind == K::Punct(b')')
            && let Some((x, y)) = cast_inner(sql, toks, a, b)
        {
            (a, b) = (x, y);
            kept = (a, b);
        } else if toks[a].kind == K::Punct(b'(')
            && b > a + 1
            && closing(toks, a) == Some(b)
            && !is_word(sql, &toks[a + 1], "select")
            && !is_word(sql, &toks[a + 1], "with")
            && !is_word(sql, &toks[a + 1], "values")
            && toks[a + 1..b]
                .iter()
                .all(|t| t.kind != K::Punct(b',') || t.depth != toks[a].depth + 1)
        {
            groups += 1;
            if groups > MAX_NESTING {
                return Err(too_much(MAX_NESTING));
            }
            (a, b) = (a + 1, b - 1);
        } else {
            return Ok(kept);
        }
    }
}

fn too_much(limit: usize) -> String {
    format!(
        "an operand of a distance operator is wrapped in too many casts or parentheses (more than \
         {limit} levels, or more work than that): drop the extra casts and parentheses"
    )
}

/// The operand that ends just before the operator at token `op`.
fn operand_before(sql: &str, toks: &[Tok], op: usize, symbol: &str) -> Result<Operand, String> {
    let missing = || format!("`{symbol}` has no vector on its left: write `column {symbol} query`");
    let mut j = op.checked_sub(1).ok_or_else(missing)?;
    let whole_end = toks[j].e;
    // casts: `x::vector` and `x::vector(3)`
    loop {
        if toks[j].kind == K::Punct(b')')
            && j >= 5
            && toks[j - 1].kind == K::Num
            && toks[j - 2].kind == K::Punct(b'(')
            && let Some(name) = cast_name(sql, toks, j - 3)
        {
            check_cast(name)?;
            j -= 5;
        } else if j >= 2
            && let Some(name) = cast_name(sql, toks, j)
        {
            check_cast(name)?;
            j -= 2;
        } else {
            break;
        }
    }
    let t = toks[j];
    let start = match t.kind {
        K::Param | K::Num | K::Str => {
            if t.kind == K::Num
                && j >= 1
                && toks[j - 1].kind == K::Punct(b'$')
                && toks[j - 1].e == t.s
            {
                j - 1
            } else {
                j
            }
        }
        K::Word | K::Quoted if !is_clause_word(sql, &t) => {
            let mut s = j;
            while s >= 2
                && toks[s - 1].kind == K::Punct(b'.')
                && matches!(toks[s - 2].kind, K::Word | K::Quoted)
                && !is_clause_word(sql, &toks[s - 2])
            {
                s -= 2;
            }
            s
        }
        K::Punct(b')') => {
            let open = opening(toks, j).ok_or_else(missing)?;
            match open.checked_sub(1).map(|k| toks[k]) {
                Some(f) if matches!(f.kind, K::Word | K::Quoted) && !is_clause_word(sql, &f) => {
                    open - 1
                }
                _ => open,
            }
        }
        _ => return Err(missing()),
    };
    if let Some(prev) = start.checked_sub(1).map(|k| &toks[k]) {
        if arithmetic(prev) {
            return Err(format!(
                "the left operand of `{symbol}` follows an operator: {NEST}"
            ));
        }
        if start >= 3 && vector_operator(toks, start - 3).is_some() {
            return Err(chain(symbol));
        }
    }
    let (a, b) = strip_casts(sql, toks, start, j)?;
    Ok(Operand {
        atom: (toks[a].s, toks[b].e),
        whole: (toks[start].s, whole_end),
    })
}

/// The operand that starts at token `from`, just after an operator.
fn operand_after(sql: &str, toks: &[Tok], from: usize, symbol: &str) -> Result<Operand, String> {
    let missing =
        || format!("`{symbol}` has no vector on its right: write `column {symbol} query`");
    let t = *toks.get(from).ok_or_else(missing)?;
    let mut j = from;
    match t.kind {
        K::Param | K::Num | K::Str => {}
        K::Punct(b'$')
            if toks
                .get(j + 1)
                .is_some_and(|n| n.kind == K::Num && n.s == t.e) =>
        {
            j += 1;
        }
        K::Word | K::Quoted if !is_clause_word(sql, &t) => {
            while toks.get(j + 1).is_some_and(|d| d.kind == K::Punct(b'.'))
                && toks
                    .get(j + 2)
                    .is_some_and(|n| matches!(n.kind, K::Word | K::Quoted))
            {
                j += 2;
            }
            if j == from && toks.get(j + 1).is_some_and(|n| n.kind == K::Punct(b'(')) {
                j = closing(toks, j + 1).ok_or_else(missing)?;
            }
        }
        K::Punct(b'(') => j = closing(toks, j).ok_or_else(missing)?,
        _ => return Err(missing()),
    }
    let atom_end = j;
    while toks.get(j + 1).is_some_and(|c| c.kind == K::Punct(b':'))
        && let Some(name) = cast_name(sql, toks, j + 2)
    {
        check_cast(name)?;
        j += 2;
        if toks.get(j + 1).is_some_and(|n| n.kind == K::Punct(b'('))
            && toks.get(j + 2).is_some_and(|n| n.kind == K::Num)
            && toks.get(j + 3).is_some_and(|n| n.kind == K::Punct(b')'))
        {
            j += 3;
        }
    }
    if let Some(next) = toks.get(j + 1) {
        if arithmetic(next) {
            return Err(format!(
                "the right operand of `{symbol}` is followed by an operator: {NEST}"
            ));
        }
        if vector_operator(toks, j + 1).is_some() {
            return Err(chain(symbol));
        }
    }
    let (a, b) = strip_casts(sql, toks, from, atom_end)?;
    Ok(Operand {
        atom: (toks[a].s, toks[b].e),
        whole: (t.s, toks[j].e),
    })
}

/// pgvector's distance operators rewritten to `vector_distance(a, b, metric)` (#566): `a <=> b` is
/// the cosine distance, `a <-> b` the Euclidean distance, `a <#> b` the negative inner product,
/// as in pgvector. The text is returned as given when it has none. A use that cannot be read
/// without guessing is refused with the fix. A `::vector` cast is dropped (a `'[1,2]'` text, a
/// JSON array bound as text, or a float32 blob is a vector as it is); another cast is refused.
/// The result is the form that is answered from a vector index, so `ORDER BY col <=> ? LIMIT k`
/// runs as `ORDER BY vector_distance(col, ?, 'cosine') LIMIT k` does.
pub(crate) fn pgvector_operators(sql: &str) -> Result<std::borrow::Cow<'_, str>, String> {
    use std::borrow::Cow;
    if !has_pgvector_operator(sql) {
        return Ok(Cow::Borrowed(sql));
    }
    // one tokenizer pass; unbalanced or unterminated text: SQLite gives its own error
    let Some(toks) = tokens(sql) else {
        return Ok(Cow::Borrowed(sql));
    };
    let mut found = Vec::new();
    for i in 0..toks.len() {
        if let Some((metric, symbol)) = vector_operator(&toks, i) {
            let left = operand_before(sql, &toks, i, symbol)?;
            let right = operand_after(sql, &toks, i + 3, symbol)?;
            found.push(Found {
                metric,
                left,
                right,
            });
        }
    }
    if found.is_empty() {
        return Ok(Cow::Borrowed(sql));
    }
    // an operator inside an operand starts after the one that holds it, so by start the outer
    // comes first and the spans nest or stand apart
    found.sort_by_key(|f| f.left.whole.0);
    let (mut out, mut at) = (String::with_capacity(sql.len() + 32 * found.len()), 0);
    emit(sql, &found, &mut at, 0, sql.len(), 0, &mut out)?;
    Ok(Cow::Owned(out))
}

/// A distance operator read from the text: its metric and its two operands.
struct Found {
    metric: &'static str,
    left: Operand,
    right: Operand,
}

/// Write `sql[from..to]` to `out`, each operator that starts in it (`found[*at..]`, by start) as
/// its `vector_distance` call, whose operands are written the same way.
///
/// Each operator nested in an operand is one call deeper, so the depth is bounded, before the
/// call: a statement nested past `MAX_NESTING` is refused, not left to overflow the thread's stack.
fn emit(
    sql: &str,
    found: &[Found],
    at: &mut usize,
    from: usize,
    to: usize,
    depth: usize,
    out: &mut String,
) -> Result<(), String> {
    let mut pos = from;
    while let Some(f) = found.get(*at).filter(|f| f.left.whole.0 < to) {
        if depth >= MAX_NESTING {
            return Err(format!(
                "distance operators are nested more than {MAX_NESTING} deep: write the inner \
                 distance as a subquery or a CTE, or call vector_distance(a, b, metric) yourself"
            ));
        }
        // an operator whose operand runs past the span that holds it cannot be written inside it
        if f.right.whole.1 > to || f.left.whole.0 < pos {
            return Err(format!(
                "a distance operator is nested in a way that cannot be read: {NEST}"
            ));
        }
        *at += 1;
        out.push_str(&sql[pos..f.left.whole.0]);
        // the call may not run into the token before it (`SELECT(..) <-> ..`)
        if out.as_bytes().last().is_some_and(|&c| {
            c.is_ascii_alphanumeric()
                || matches!(c, b'_' | b'$' | b'\'' | b'"' | b'`' | b']')
                || c >= 0x80
        }) {
            out.push(' ');
        }
        out.push_str("vector_distance(");
        emit(sql, found, at, f.left.atom.0, f.left.atom.1, depth + 1, out)?;
        out.push_str(", ");
        emit(
            sql,
            found,
            at,
            f.right.atom.0,
            f.right.atom.1,
            depth + 1,
            out,
        )?;
        out.push_str(", '");
        out.push_str(f.metric);
        out.push_str("')");
        pos = f.right.whole.1;
    }
    out.push_str(&sql[pos..to]);
    Ok(())
}

/// How deep distance operators may nest in one another (one frame of `emit` each: far below any
/// thread's stack).
const MAX_NESTING: usize = 64;

// ---------------------------------------------------------------- CREATE VECTOR INDEX

/// A `CREATE VECTOR INDEX [IF NOT EXISTS] name ON table (column) [WITH (metric = 'cosine',
/// dimensions = 8)]`.
pub(crate) struct CreateIndex {
    pub name: String,
    pub table: String,
    pub column: String,
    pub if_not_exists: bool,
    pub cosine: bool,
    pub dimensions: Option<i64>,
    /// The name was not written: PostgreSQL's `<table>_<column>_idx`, or the next free one
    /// (`..._idx1`, `..._idx2`), is picked inside the schema write (#630).
    pub generated_name: bool,
}

/// Whether the statement is the SQL form of the index statement (not Cypher's `FOR (n:Label)`).
pub(crate) fn is_create_index(sql: &str) -> bool {
    parse_create_index(sql).is_some()
}

const CREATE_FIX: &str = "write CREATE VECTOR INDEX [IF NOT EXISTS] name ON table(column) WITH \
    (metric = 'cosine' or 'l2', dimensions = N), where metric and dimensions are optional \
    (cosine; the dimensions of the first vector in the column)";

/// `None` when the statement is not `CREATE VECTOR INDEX name ON ...`; `Some(Err)` when it is but
/// is malformed.
pub(crate) fn parse_create_index(sql: &str) -> Option<Result<CreateIndex, String>> {
    // comments are skipped: `CREATE INDEX ... USING hnsw (...) /* note */` is the same statement
    let toks = tokens(sql)?;
    let w = |i: usize, want: &str| toks.get(i).is_some_and(|t| is_word(sql, t, want));
    if w(0, "create") && w(1, "index") {
        return parse_pgvector_index(sql, &toks);
    }
    if !(w(0, "create") && w(1, "vector") && w(2, "index")) {
        return None;
    }
    let mut i = 3;
    let if_not_exists = w(i, "if") && w(i + 1, "not") && w(i + 2, "exists");
    if if_not_exists {
        i += 3;
    }
    let name = ident(sql, toks.get(i)?)?;
    i += 1;
    // Cypher's form has FOR (or IF NOT EXISTS) after the name: not this statement
    if !w(i, "on") {
        return None;
    }
    i += 1;
    Some(parse_create_rest(sql, &toks, i, name, if_not_exists))
}

const PGVECTOR_FIX: &str = "write CREATE INDEX name ON table USING hnsw (column \
    vector_cosine_ops) with no WITH clause (HumemDB picks its own parameters; vector_l2_ops for \
    Euclidean), or CREATE VECTOR INDEX name ON table(column) WITH (metric = 'cosine' or 'l2')";

/// pgvector's `CREATE INDEX [IF NOT EXISTS] name ON table USING hnsw|ivfflat (column
/// vector_cosine_ops|vector_l2_ops)` (#617), read as `CREATE VECTOR INDEX name ON table(column)
/// WITH (metric = ...)`. SQLite's `CREATE INDEX` has no `USING`, so only a statement that SQLite
/// cannot parse is read: the method word is an alias and chooses no algorithm, the operator class
/// sets the metric, and a `WITH (...)` list is refused, never ignored. `None` for a `CREATE INDEX`
/// without `USING` after the table name (SQLite's own statement).
fn parse_pgvector_index(sql: &str, toks: &[Tok]) -> Option<Result<CreateIndex, String>> {
    let w = |i: usize, want: &str| toks.get(i).is_some_and(|t| is_word(sql, t, want));
    let p = |i: usize, c: u8| toks.get(i).is_some_and(|t| t.kind == K::Punct(c));
    let mut i = 2;
    let if_not_exists = w(i, "if") && w(i + 1, "not") && w(i + 2, "exists");
    if if_not_exists {
        i += 3;
    }
    // PostgreSQL's unnamed `CREATE INDEX ON table USING ...` is named `<table>_<column>_idx`
    let unnamed = w(i, "on");
    let name = if unnamed {
        None
    } else {
        let name = ident(sql, toks.get(i)?)?;
        i += 1;
        if !w(i, "on") {
            return None;
        }
        Some(name)
    };
    let table = ident(sql, toks.get(i + 1)?)?;
    if !w(i + 2, "using") {
        return None;
    }
    i += 3;
    let bad = |what: &str| Err(format!("CREATE INDEX ... USING: {what}: {PGVECTOR_FIX}"));
    let Some(method) = toks.get(i).and_then(|t| ident(sql, t)) else {
        return Some(bad("expected hnsw or ivfflat after USING"));
    };
    if !matches!(method.to_ascii_lowercase().as_str(), "hnsw" | "ivfflat") {
        return Some(bad(&format!(
            "the index method {method} is not read, only hnsw and ivfflat are"
        )));
    }
    if !p(i + 1, b'(') {
        return Some(bad("expected (column vector_cosine_ops) after the method"));
    }
    let Some(column) = toks.get(i + 2).and_then(|t| ident(sql, t)) else {
        return Some(bad("expected the column name"));
    };
    let Some(class) = toks.get(i + 3).and_then(|t| ident(sql, t)) else {
        return Some(bad(
            "expected an operator class: vector_cosine_ops or vector_l2_ops",
        ));
    };
    let cosine = match class.to_ascii_lowercase().as_str() {
        "vector_cosine_ops" => true,
        "vector_l2_ops" => false,
        "vector_ip_ops" => {
            return Some(bad(
                "no index ranks by the inner product, so vector_ip_ops is not read: ORDER BY a <#> b \
                 runs as an exact scan without an index",
            ));
        }
        _ => {
            return Some(bad(&format!(
                "the operator class {class} is not read: use vector_cosine_ops or vector_l2_ops"
            )));
        }
    };
    if !p(i + 4, b')') {
        return Some(bad("an index covers one column"));
    }
    i += 5;
    if w(i, "with") {
        return Some(bad(
            "the WITH options (m, ef_construction, lists) are refused, not ignored: drop the WITH clause",
        ));
    }
    if !(toks.get(i).is_none() || (p(i, b';') && i + 1 == toks.len())) {
        return Some(bad("nothing may follow the column list"));
    }
    let generated_name = name.is_none();
    let name = match name {
        Some(n) => n,
        None if if_not_exists => {
            return Some(bad("IF NOT EXISTS needs an index name, as in PostgreSQL"));
        }
        None => format!("{table}_{column}_idx"),
    };
    Some(Ok(CreateIndex {
        name,
        table,
        column,
        if_not_exists,
        cosine,
        dimensions: None,
        generated_name,
    }))
}

fn parse_create_rest(
    sql: &str,
    toks: &[Tok],
    mut i: usize,
    name: String,
    if_not_exists: bool,
) -> Result<CreateIndex, String> {
    let bad = |what: &str| format!("CREATE VECTOR INDEX: {what}: {CREATE_FIX}");
    let p = |i: usize, c: u8| toks.get(i).is_some_and(|t| t.kind == K::Punct(c));
    let table = toks
        .get(i)
        .and_then(|t| ident(sql, t))
        .ok_or_else(|| bad("expected the table name after ON"))?;
    i += 1;
    if !p(i, b'(') {
        return Err(bad("expected (column) after the table name"));
    }
    let column = toks
        .get(i + 1)
        .and_then(|t| ident(sql, t))
        .ok_or_else(|| bad("expected the column name"))?;
    if !p(i + 2, b')') {
        return Err(bad("an index covers one column"));
    }
    i += 3;
    let mut out = CreateIndex {
        name,
        table,
        column,
        if_not_exists,
        cosine: true,
        dimensions: None,
        generated_name: false,
    };
    if toks.get(i).is_none() || (p(i, b';') && i + 1 == toks.len()) {
        return Ok(out);
    }
    if !toks.get(i).is_some_and(|t| is_word(sql, t, "with")) || !p(i + 1, b'(') {
        return Err(bad(
            "expected WITH (metric = '...') or the end of the statement",
        ));
    }
    i += 2;
    loop {
        let key = toks
            .get(i)
            .and_then(|t| ident(sql, t))
            .ok_or_else(|| bad("expected an option name"))?
            .to_ascii_lowercase();
        if !p(i + 1, b'=') {
            return Err(bad(&format!("expected = after {key}")));
        }
        let value = toks.get(i + 2).ok_or_else(|| bad("expected a value"))?;
        let text = &sql[value.s..value.e];
        match (key.as_str(), value.kind) {
            ("metric", K::Str) => {
                match text[1..text.len() - 1].trim().to_ascii_lowercase().as_str() {
                    "cosine" => out.cosine = true,
                    "l2" => out.cosine = false,
                    _ => {
                        return Err(bad(&format!("unknown metric {text}: use 'cosine' or 'l2'")));
                    }
                }
            }
            ("dimensions", K::Num) => match text.parse::<i64>() {
                Ok(d) if (1..=4096).contains(&d) => out.dimensions = Some(d),
                _ => return Err(bad("dimensions is an integer from 1 to 4096")),
            },
            _ => {
                return Err(bad(&format!(
                    "unknown option {key} (or a value of the wrong type): the options are \
                     metric = '...' and dimensions = N"
                )));
            }
        }
        i += 3;
        if p(i, b',') {
            i += 1;
        } else if p(i, b')') {
            i += 1;
            break;
        } else {
            return Err(bad("expected , or ) after an option"));
        }
    }
    if toks.get(i).is_none() || (p(i, b';') && i + 1 == toks.len()) {
        Ok(out)
    } else {
        Err(bad("nothing may follow the WITH list"))
    }
}

/// The Cypher statement that makes the same index (`CREATE VECTOR INDEX ... FOR (n:label) ON
/// n.column`), once the label and the dimensions are known.
pub(crate) fn cypher_of(c: &CreateIndex, label: &str, property: &str, dimensions: i64) -> String {
    let q = |s: &str| format!("`{}`", s.replace('`', "``"));
    format!(
        "CREATE VECTOR INDEX {} {}FOR (n:{}) ON n.{} OPTIONS {{indexConfig: {{`vector.dimensions`: \
         {dimensions}, `vector.similarity_function`: '{}'}}}}",
        q(&c.name),
        "IF NOT EXISTS ",
        q(label),
        q(property),
        if c.cosine { "cosine" } else { "euclidean" }
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_join_word_scan_reads_the_edges_of_a_text() {
        for sql in [
            "",
            "a",
            "x",
            "é",
            "an",
            "anti",
            "ANTI",
            "positionaL",
            "semi",
            "asOf",
        ] {
            assert_eq!(
                has_duckdb_join_word(sql),
                ["anti", "semi", "asof", "positional"].contains(&sql.to_lowercase().as_str()),
                "{sql:?}"
            );
        }
        // the word at the very start and the very end of the text, and inside non-ASCII text
        assert!(has_duckdb_join_word("anti join"));
        assert!(has_duckdb_join_word("x ASOF"));
        assert!(has_duckdb_join_word("é€ semi 日本"));
        assert!(has_duckdb_join_word("日本語 positional"));
        assert!(!has_duckdb_join_word(
            "日本語é€ an se as po ant sem aso positiona"
        ));
        assert!(!has_duckdb_join_word("AN SE AS PO"));
        // no word, so nothing is refused; with one at the ends, the refusal reads the text
        for sql in ["", "a", "é", "SELECT 1 FROM 日本"] {
            assert!(duckdb_join_hint(sql).is_ok(), "{sql:?}");
        }
        assert!(duckdb_join_hint("SELECT 1 FROM t anti JOIN u").is_err());
        assert!(duckdb_join_hint("anti JOIN u").is_ok());
        assert!(duckdb_join_hint("SELECT 日本 FROM t ASOF JOIN u").is_err());
    }

    use super::*;

    fn index(_: &str, _: &str, _: bool, _: Option<&str>) -> Option<Index> {
        Some(Index {
            search_table: "i".into(),
            key_table: None,
            key_column: "id".into(),
            dimensions: Some(8),
        })
    }

    #[test]
    fn the_shape_is_rewritten_and_everything_else_is_left() {
        let yes = [
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 10",
            "select id, vector_distance(embedding, :v, 'l2') as d from memory m order by vector_distance(m.embedding, :v, 'l2') asc limit :k;",
            "SELECT * FROM \"memory\" AS m ORDER BY vector_distance(m.embedding, vector_from_json(?), 'cosine') LIMIT ?",
        ];
        for sql in yes {
            let out = rewrite(sql, index).unwrap_or_else(|| panic!("not recognised: {sql}"));
            assert!(out.contains("humemdb_vector_search('i'"), "{out}");
            assert!(out.contains("humemdb_query_vector("), "{out}");
        }
        let no = [
            "WITH 'memory' AS (SELECT 1) SELECT * FROM (SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3)",
            "WITH humemdb_key_i AS (SELECT 1) SELECT * FROM (SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3)",
            "SELECT id, vector_distance(embedding, ?, 'cosine') ISNULL FROM memory ORDER BY [isnull] LIMIT 3",
            "SELECT id AS 'd', vector_distance(embedding, ?, 'cosine') AS d FROM memory ORDER BY d LIMIT 3",
            "SELECT \"count\"(*), vector_distance(embedding, ?, 'cosine') AS d FROM memory ORDER BY d LIMIT 3",
            "SELECT humemdb_vector_ids(id) FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3",
            "WITH memory(id, embedding) AS (SELECT 1, ?) SELECT * FROM (SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3)",
            "WITH memory AS NOT MATERIALIZED (SELECT 1) SELECT * FROM (SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3)",
            "WITH near AS (SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3) DELETE FROM memory WHERE id IN (SELECT id FROM near)",
            "DELETE FROM memory WHERE id IN (SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3)",
            "SELECT (SELECT id FROM memory ORDER BY vector_distance(embedding, o.v, 'cosine') LIMIT 1) FROM other o",
            "SELECT id, 1 - vector_distance(embedding, ?, 'cosine') AS s FROM memory ORDER BY s LIMIT 3",
            "SELECT id, vector_distance(embedding, ?, 'cosine') + 1 AS s FROM memory ORDER BY s LIMIT 3",
            "SELECT id AS d, vector_distance(embedding, ?, 'cosine') AS d FROM memory ORDER BY d LIMIT 3",
            "SELECT id, vector_distance(embedding, ?, 'cosine') AS d FROM memory ORDER BY d DESC LIMIT 3",
            // a filter by a name that the list gives, and by the distance
            "SELECT id, lower(owner) AS o FROM memory WHERE o = 'ada' ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3",
            "SELECT id, lower(owner) \"o\" FROM memory WHERE [O] = 'ada' ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3",
            "SELECT id FROM memory WHERE \"vector_distance\"(embedding, ?1, 'cosine') < 0.3 ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3",
            "SELECT id FROM memory WHERE owner = humemdb_ids ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3",
            "SELECT id FROM memory WHERE owner = \"Humemdb_Key\" ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3",
            "SELECT id FROM memory WHERE vector_distance(embedding, ?1, 'cosine') < 0.3 ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3",
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 10 OFFSET 2",
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') DESC LIMIT 10",
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine'), id LIMIT 10",
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine')",
            "SELECT id FROM memory a JOIN other b ON a.id = b.id ORDER BY vector_distance(a.embedding, ?, 'cosine') LIMIT 3",
            "SELECT id FROM memory, other ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3",
            "SELECT id FROM memory ORDER BY vector_distance(embedding, embedding, 'cosine') LIMIT 3",
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'dot') LIMIT 3",
            "SELECT id FROM memory ORDER BY vector_distance(embedding, $q, 'cosine') LIMIT 3",
            "SELECT id FROM a UNION SELECT id FROM b ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3",
        ];
        for sql in no {
            assert!(rewrite(sql, index).is_none(), "recognised: {sql}");
        }
        // no index of that metric: not rewritten
        assert!(rewrite(yes[0], |_, _, _, _| None).is_none());
    }

    #[test]
    fn a_filter_selects_the_rows_that_the_index_searches_among() {
        let out = rewrite(
            "SELECT ?, m.owner FROM memory m WHERE owner = ? OR topic IN (?, 2) -- all\n ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT ?",
            index,
        )
        .unwrap();
        assert!(
            out.starts_with(
                "SELECT ?, m.owner FROM memory m WHERE \"m\".\"id\" IN (SELECT humemdb_vector_search.rowid"
            ),
            "{out}"
        );
        assert!(
            out.contains("(SELECT humemdb_vector_ids(\"m\".\"id\") AS \"humemdb_ids\" FROM \"memory\" AS \"m\" WHERE (owner = ?2 OR topic IN (?3, 2)))"),
            "{out}"
        );
        assert!(
            out.ends_with(" -- all\n ORDER BY vector_distance(embedding, ?4, 'cosine') LIMIT ?5"),
            "{out}"
        );
        // SQLite numbers named parameters as they come, and the values are bound in the order of the text
        let out = rewrite(
            "SELECT id FROM memory WHERE owner = :owner ORDER BY vector_distance(embedding, :q, 'cosine') LIMIT :k",
            index,
        )
        .unwrap();
        let at = |name: &str| out.find(name).unwrap();
        assert!(at(":owner") < at(":q") && at(":q") < at(":k"), "{out}");
        // a search inside the filter runs as it is written
        let out = rewrite(
            "SELECT id FROM memory WHERE owner IN (SELECT owner FROM memory WHERE topic = 1) ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3",
            index,
        )
        .unwrap();
        assert_eq!(out.matches("humemdb_vector_search(").count(), 1, "{out}");
    }

    #[test]
    fn a_comment_does_not_hide_the_shape() {
        let out = rewrite(
            "-- near\nSELECT id FROM memory -- all of it\n ORDER BY vector_distance(embedding, ? /* q */, 'cosine') LIMIT 3 -- few",
            index,
        )
        .unwrap();
        assert!(
            out.contains(
                "FROM memory WHERE \"memory\".\"id\" IN (SELECT humemdb_vector_search.rowid"
            ),
            "{out}"
        );
        assert!(out.contains(")) -- all of it\n ORDER BY"), "{out}");
    }

    #[test]
    fn bare_question_marks_are_numbered_in_order() {
        let out = rewrite(
            "SELECT ? FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT ?",
            index,
        )
        .unwrap();
        assert!(out.starts_with("SELECT ? FROM memory WHERE"), "{out}");
        assert!(out.contains("humemdb_query_vector(?2, 8)"), "{out}");
        assert!(out.ends_with("LIMIT ?3"), "{out}");
    }

    /// How many times the index is searched for `sql`, as the number of times the query vector
    /// is read (once per search) on this thread.
    fn searches(db: &crate::Database, sql: &str) -> usize {
        let before = CALLS.with(|c| c.get());
        db.query(sql, &[]).unwrap();
        CALLS.with(|c| c.get()) - before
    }

    #[test]
    fn pgvector_operators_are_rewritten_to_the_function() {
        let r = |sql: &str| pgvector_operators(sql).unwrap().into_owned();
        assert_eq!(
            r("SELECT id FROM t ORDER BY embedding <=> ? LIMIT 10"),
            "SELECT id FROM t ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 10"
        );
        assert_eq!(
            r("SELECT a<->b, a <#> b FROM t"),
            "SELECT vector_distance(a, b, 'l2'), vector_distance(a, b, 'ip') FROM t"
        );
        assert_eq!(
            r("SELECT m.e <=> $1::vector(3), (x) <=> f(1, 2)::vector FROM t m"),
            "SELECT vector_distance(m.e, $1, 'cosine'), vector_distance((x), f(1, 2), 'cosine') FROM t m"
        );
        // an operator inside an operand is read too
        assert_eq!(
            r("SELECT a <-> (SELECT b <=> c FROM u) FROM t"),
            "SELECT vector_distance(a, (SELECT vector_distance(b, c, 'cosine') FROM u), 'l2') FROM t"
        );
        // not operators: a string, a comment, other text
        for same in [
            "SELECT '<=>' FROM t",
            "SELECT 1 -- a <=> b",
            "SELECT 1 /* a <-> b */ < 2",
            "SELECT a <= b, a > c, a < -b FROM t",
        ] {
            assert!(matches!(
                pgvector_operators(same),
                Ok(std::borrow::Cow::Borrowed(_))
            ));
        }
        // after the rewrite the statement is the shape that the index answers
        let out = rewrite(
            &r("SELECT id FROM memory ORDER BY embedding <=> ? LIMIT 10"),
            index,
        )
        .unwrap();
        assert!(out.contains("humemdb_vector_search('i'"), "{out}");
    }

    #[test]
    fn a_blob_literal_is_one_operand_on_either_side() {
        let r = |sql: &str| pgvector_operators(sql).unwrap().into_owned();
        assert_eq!(
            r("SELECT X'00000000' <-> a, b <=> x'0000803f' FROM t"),
            "SELECT vector_distance(X'00000000', a, 'l2'), vector_distance(b, x'0000803f', 'cosine') FROM t"
        );
    }

    #[test]
    fn a_quoted_function_name_stays_with_its_arguments() {
        let r = |sql: &str| pgvector_operators(sql).unwrap().into_owned();
        assert_eq!(
            r(r#"SELECT "json_array"(1) <-> a, a <=> "json_array"(1, 2) FROM t"#),
            r#"SELECT vector_distance("json_array"(1), a, 'l2'), vector_distance(a, "json_array"(1, 2), 'cosine') FROM t"#
        );
    }

    #[test]
    fn the_call_does_not_run_into_the_token_before_it() {
        let r = |sql: &str| pgvector_operators(sql).unwrap().into_owned();
        assert_eq!(
            r("SELECT('[1]') <-> '[1]'"),
            "SELECT vector_distance(('[1]'), '[1]', 'l2')"
        );
        assert_eq!(
            r("SELECT 1 WHERE'a'<->'b'"),
            "SELECT 1 WHERE vector_distance('a', 'b', 'l2')"
        );
    }

    #[test]
    fn the_text_is_tokenized_once_however_many_operators_it_has() {
        let one = "INSERT INTO s SELECT id, (a <-> (SELECT b <=> c FROM u)) FROM t;\n";
        let before = |sql: &str| {
            TOKENIZED.with(|n| n.set(0));
            let out = pgvector_operators(sql).unwrap().into_owned();
            (TOKENIZED.with(|n| n.get()), out)
        };
        for n in [1usize, 50, 400] {
            let sql = one.repeat(n);
            let (bytes, out) = before(&sql);
            assert_eq!(bytes, sql.len(), "{n} statements are read in one pass");
            assert_eq!(out.matches("vector_distance(").count(), 2 * n);
            assert!(!out.contains("<->") && !out.contains("<=>"), "{out}");
        }
    }

    #[test]
    fn deep_nesting_is_refused_before_it_can_overflow_the_stack() {
        let mut sql = String::from("a");
        for i in 0..3000 {
            sql = format!("({sql} <-> v{i})");
        }
        let sql = format!("SELECT {sql} FROM t");
        // a small stack: the unbounded recursion of one frame per level aborts the process
        let out = std::thread::Builder::new()
            .stack_size(128 * 1024)
            .spawn(move || pgvector_operators(&sql).map(|c| c.len()))
            .unwrap()
            .join()
            .expect("the rewrite did not crash");
        let err = out.unwrap_err();
        assert!(err.contains("64") && err.contains("subquery"), "{err}");
        // within the limit it still rewrites
        let mut ok = String::from("a");
        for i in 0..60 {
            ok = format!("({ok} <-> v{i})");
        }
        assert!(pgvector_operators(&format!("SELECT {ok}")).is_ok());
    }

    #[test]
    fn a_cast_as_vector_is_dropped_like_the_double_colon_cast() {
        let r = |s: &str| pgvector_operators(s).unwrap().into_owned();
        assert_eq!(
            r("SELECT x FROM t ORDER BY e <=> CAST(:v AS vector) LIMIT 10"),
            "SELECT x FROM t ORDER BY vector_distance(e, :v, 'cosine') LIMIT 10"
        );
        assert_eq!(
            r("SELECT cast( e  as VECTOR ( 3 ) ) <-> Cast(?1 AS vector(3))::vector"),
            "SELECT vector_distance(e, ?1, 'l2')"
        );
        // another type, or a cast that is no operand, stays as written
        assert_eq!(
            r(
                "SELECT CAST(a AS text), e <=> CAST(:v AS vector) FROM t WHERE CAST(k AS integer) = 1"
            ),
            "SELECT CAST(a AS text), vector_distance(e, :v, 'cosine') FROM t WHERE CAST(k AS integer) = 1"
        );
        assert_eq!(
            r("SELECT CAST(a AS vector), e <=> CAST(CAST(:v AS text) AS vector)"),
            "SELECT CAST(a AS vector), vector_distance(e, CAST(:v AS text), 'cosine')"
        );
        assert!(pgvector_operators("SELECT e <=> CAST(:v AS halfvec)").is_ok());
    }

    /// PostgreSQL with pgvector accepts a cast inside a grouping and a cast of a cast, and a cast to
    /// `vector` changes nothing: all of these stand for the plain operand (#623).
    #[test]
    fn casts_inside_parentheses_and_nested_casts_are_dropped_as_pgvector_reads_them() {
        let r = |s: &str| pgvector_operators(s).unwrap().into_owned();
        // the two inputs of the issue
        assert_eq!(
            r("SELECT CAST('[1]'::vector AS vector) <-> '[1]'"),
            "SELECT vector_distance('[1]', '[1]', 'l2')"
        );
        assert_eq!(
            r("SELECT (CAST('[1]' AS vector)) <-> '[1]'"),
            "SELECT vector_distance('[1]', '[1]', 'l2')"
        );
        // the right side, deeper nesting, sizes, and a cast inside a group
        assert_eq!(
            r("SELECT e <=> (CAST(:v AS vector(3))) FROM t"),
            "SELECT vector_distance(e, :v, 'cosine') FROM t"
        );
        assert_eq!(
            r("SELECT e <#> ((CAST(CAST(:v::vector AS vector(3)) AS vector))::vector)"),
            "SELECT vector_distance(e, :v, 'ip')"
        );
        assert_eq!(
            r("SELECT (e::vector) <-> ((:v)::vector(3))"),
            "SELECT vector_distance(e, (:v), 'l2')"
        );
        // groups that hold no cast stay as written, so do a subquery and a list
        assert_eq!(
            r("SELECT (e) <-> (:v)"),
            "SELECT vector_distance((e), (:v), 'l2')"
        );
        assert_eq!(
            r("SELECT (SELECT e FROM t LIMIT 1)::vector <-> :v"),
            "SELECT vector_distance((SELECT e FROM t LIMIT 1), :v, 'l2')"
        );
        // another type inside the wrapper is still refused
        assert!(pgvector_operators("SELECT CAST('[1]'::int AS vector) <-> e").is_err());
        assert!(pgvector_operators("SELECT e <-> ('[1]'::text)::vector").is_err());
    }

    /// Casts around operators inside a group, a malformed `CAST`, and a deep group are a rewrite or a
    /// normal error, never a panic or a stack overflow (#623).
    #[test]
    fn wrappers_around_nested_operators_and_malformed_casts_never_panic() {
        let r = |s: &str| pgvector_operators(s).map(|c| c.into_owned());
        // the operator inside the group owns the trailing cast
        for q in [
            "SELECT (a <-> b::vector) <-> c",
            "SELECT (a <-> b::vector(3)) <-> c",
            "SELECT c <-> (a <-> b::vector)",
            "SELECT c <-> (a <-> b::vector(3))",
            "SELECT CAST(a <-> b::vector AS vector) <-> c",
            "SELECT CAST(a <-> b::vector(3) AS vector(3)) <-> c",
            "SELECT c <-> CAST(a <-> b::vector AS vector)",
            "SELECT ((a <-> b::vector)) <-> (c <=> d::vector(2))",
            "SELECT (CAST(a AS vector) <-> CAST(b AS vector)) <-> c",
        ] {
            assert!(r(q).is_ok(), "{q}: {r:?}", r = r(q));
        }
        assert_eq!(
            r("SELECT (a <-> b::vector) <-> c").unwrap(),
            "SELECT vector_distance((vector_distance(a, b, 'l2')), c, 'l2')"
        );
        // a malformed CAST, with and without a SELECT before it
        for q in [
            "CAST()  x <-> y",
            "SELECT CAST()  x <-> y",
            "SELECT CAST() <-> y",
            "SELECT y <-> CAST()",
            "SELECT y <-> CAST(",
            "SELECT CAST(AS vector) <-> y",
            "SELECT CAST( AS vector(3)) <-> y",
            "SELECT y <-> CAST(x AS vector(",
            "SELECT y <-> (CAST())",
        ] {
            let _ = r(q);
        }
        // every prefix and suffix of a statement with wrappers is a result, not a panic
        let text = "SELECT ((CAST(a::vector(3) AS vector(3)))) <-> (b <=> CAST(c AS vector)::vector) ORDER BY x";
        for i in 0..=text.len() {
            if text.is_char_boundary(i) {
                let _ = r(&text[..i]);
                let _ = r(&text[i..]);
            }
        }
        // a group deeper than the limit is refused, not recursed into
        let deep = |n: usize| format!("SELECT {}'[1]'{} <-> '[1]'", "(".repeat(n), ")".repeat(n));
        assert!(r(&deep(5)).is_ok());
        let e = r(&format!(
            "SELECT {}'[1]'::vector{} <-> '[1]'",
            "(".repeat(MAX_NESTING + 5),
            ")".repeat(MAX_NESTING + 5)
        ))
        .unwrap_err();
        assert!(e.contains("parentheses"), "{e}");
        assert!(r(&deep(20_000)).is_ok() || r(&deep(20_000)).is_err());
    }

    /// Peeling casts costs work bounded by the size of the operand, not its square (#638): many
    /// trailing casts in a group and many nested `CAST` wrappers are normalized or refused fast.
    #[test]
    fn adversarial_cast_peeling_is_bounded() {
        let n = 8_000;
        let casts = format!("SELECT ('[1]'{}) <-> '[1]'", "::vector".repeat(n));
        let nested = format!(
            "SELECT {}'[1]'{} <-> '[1]'",
            "CAST(".repeat(n),
            " AS vector)".repeat(n)
        );
        for sql in [casts, nested] {
            let t = std::time::Instant::now();
            let out = pgvector_operators(&sql);
            eprintln!("cast peel n={n}: {:?}", t.elapsed());
            match out {
                Ok(o) => assert_eq!(o, "SELECT vector_distance('[1]', '[1]', 'l2')"),
                Err(e) => assert!(e.contains("too many"), "{e}"),
            }
            assert!(t.elapsed() < std::time::Duration::from_secs(2));
        }
    }

    #[test]
    fn a_malformed_cast_is_an_error_or_left_alone_never_a_panic() {
        for sql in [
            "SELECT CAST( AS vector) <-> '[1]'",
            "SELECT '[1]' <-> CAST( AS vector)",
            "SELECT CAST( AS vector(3)) <-> '[1]'",
            "SELECT '[1]' <-> CAST( AS vector(3))",
            "SELECT CAST(AS vector) <-> x",
            "SELECT CAST() <-> x",
            "SELECT x <-> CAST()",
            "SELECT CAST(x) <-> y",
            "SELECT x <-> CAST(AS)",
        ] {
            // Ok (left for SQLite to reject) or Err are both fine; a panic fails the test
            if let Ok(out) = pgvector_operators(sql) {
                assert!(out.contains("CAST"), "{sql} -> {out}");
            }
        }
    }

    #[test]
    fn sqlite_parameter_names_stay_whole() {
        let r = |s: &str| pgvector_operators(s).unwrap().into_owned();
        assert_eq!(
            r("SELECT :é <-> :f, a <-> @é, $é <=> $a::b(1,2), $p() <#> :q"),
            "SELECT vector_distance(:é, :f, 'l2'), vector_distance(a, @é, 'l2'), \
             vector_distance($é, $a::b(1,2), 'cosine'), vector_distance($p(), :q, 'ip')"
        );
        // the casts still work, on columns and parameters
        assert_eq!(
            r("SELECT x::vector <=> $1::vector(3), y <-> :q::vector"),
            "SELECT vector_distance(x, $1, 'cosine'), vector_distance(y, :q, 'l2')"
        );
    }

    #[test]
    fn pgvector_refusals_name_the_fix() {
        for (sql, fix) in [
            ("SELECT a <=> b::halfvec FROM t", "write `::vector`"),
            ("SELECT a <=> b <-> c FROM t", "compare the distances"),
            ("SELECT a <=> b * 2 FROM t", "in parentheses"),
            ("SELECT a + b <=> c FROM t", "in parentheses"),
            ("SELECT <=> b FROM t", "no vector on its left"),
            ("SELECT a <=> FROM t", "no vector on its right"),
        ] {
            let e = pgvector_operators(sql).unwrap_err();
            assert!(e.contains(fix), "{sql}: {e}");
        }
    }

    #[test]
    fn an_ordered_limit_of_an_operator_uses_the_index_and_the_inner_product_does_not() {
        use crate::Value;
        let db = crate::Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, v BLOB)")
            .unwrap();
        for id in 1..=200i64 {
            db.execute(
                "INSERT INTO note VALUES (?1, vector_from_json(?2))",
                &[
                    Value::from(id),
                    Value::from(format!("[1, {}]", id as f64 / 10.0)),
                ],
            )
            .unwrap();
        }
        db.execute(
            "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
            &[],
        )
        .unwrap();
        assert_eq!(
            searches(&db, "SELECT id FROM note ORDER BY v <=> '[1, 0]' LIMIT 1"),
            1,
            "the index is searched, as for vector_distance"
        );
        assert_eq!(
            searches(&db, "SELECT id FROM note ORDER BY v <#> '[1, 0]' LIMIT 1"),
            0,
            "no index ranks by the inner product"
        );
    }
}
