//! Today's rules: the code of `routing.rs` as it is (`build.rs`), and its schema facts.
#![allow(dead_code, clippy::all)]

use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension as _};

/// The parameter values of the router, as far as the rules look at them.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
    Date(String),
    DateTime(String),
}

#[derive(Debug, Clone)]
pub(crate) struct Estimate;

include!(concat!(env!("OUT_DIR"), "/today.rs"));

/// The query of `Database::facts`, on a plain connection.
pub fn facts(c: &Connection) -> rusqlite::Result<Facts> {
    let mut f = Facts {
        collation: c
            .query_row(
                "SELECT 1 FROM main.sqlite_schema WHERE instr(lower(sql), 'collate') > 0 LIMIT 1",
                [],
                |_| Ok(()),
            )
            .optional()?
            .is_some(),
        ..Facts::default()
    };
    let (mut other, mut not_text, mut not_real) = (HashSet::new(), HashSet::new(), HashSet::new());
    let mut st = c.prepare(
        "SELECT p.name, coalesce(p.type, '') FROM main.sqlite_schema s \
         JOIN pragma_table_xinfo(s.name) p WHERE s.type = 'table' AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (name, declared): (String, String) = (r.get(0)?, r.get(1)?);
        let name = name.to_lowercase();
        f.columns.insert(name.clone());
        let faithful = Ty::faithful(&declared);
        if !faithful {
            f.unfaithful.insert(name.clone());
        }
        if faithful && Ty::of(&declared) == Ty::Real {
            f.real.insert(name.clone());
            f.maybe_real.insert(name.clone());
        } else {
            not_real.insert(name.clone());
        }
        if faithful && Ty::of(&declared) == Ty::Blob {
            f.blob.insert(name.clone());
        }
        if faithful && Ty::of(&declared) == Ty::Text {
            f.text.insert(name.clone());
        } else {
            not_text.insert(name.clone());
        }
        if faithful && matches!(Ty::of(&declared), Ty::Int | Ty::Real) {
            f.numeric.insert(name);
        } else {
            other.insert(name);
        }
    }
    f.numeric.retain(|n| !other.contains(n));
    f.text.retain(|n| !not_text.contains(n));
    f.real.retain(|n| !not_real.contains(n));
    Ok(f)
}

/// What `try_copy` asks of a text before SQLite prepares it.
pub fn verdict(sql: &str, params: &[Value], f: &Facts) -> Result<(), String> {
    if f.collation {
        return Err("the schema declares a collation, which DuckDB does not share".into());
    }
    meaning_kept(sql, params, f)
}

/// The rules of `meaning_kept` that look at tokens only and need no column type. The same helpers are
/// called; the loop over the words is written again here without its type checks.
/// `int_col` says whether a name is an INTEGER column.
pub fn token_rules(
    sql: &str,
    params: &[Value],
    int_col: &dyn Fn(&str) -> bool,
) -> Result<(), String> {
    let toks = tokens(sql)?;
    for (i, t) in toks.iter().enumerate() {
        if matches!(t, Tok::Text) && i > 0 && matches!(&toks[i - 1], Tok::Word(w) if w == "as") {
            return Err("an alias written as a string".into());
        }
    }
    decimals_ok(params)?;
    if params.iter().any(|p| matches!(p, Value::Blob(_))) {
        return Err("a parameter is a blob".into());
    }
    if toks
        .windows(2)
        .any(|w| w[0] == Tok::Punct(".") && w[1] == Tok::Text)
    {
        return Err("a column name written as a string literal is not read".into());
    }
    if !matches!(toks.first(), Some(Tok::Word(w)) if w == "select") {
        return Err("the statement does not begin with SELECT".into());
    }
    if let Some(i) = toks.iter().position(|t| *t == Tok::Punct(";"))
        && i + 1 != toks.len()
    {
        return Err("more than one statement".into());
    }
    for (i, t) in toks.iter().enumerate() {
        let next_is_paren = toks.get(i + 1) == Some(&Tok::Punct("("));
        match t {
            Tok::Word(w) => {
                if w.starts_with("sqlite_") {
                    return Err(format!("`{w}` is a SQLite system table"));
                }
                if REFUSED.contains(&w.as_str()) {
                    return Err(format!("`{w}` does not mean the same in DuckDB"));
                }
                if next_is_paren
                    && !SYNTAX.contains(&w.as_str())
                    && !FUNCTIONS.contains(&w.as_str())
                {
                    return Err(format!(
                        "function `{w}` is not on the list that keep SQLite's meaning"
                    ));
                }
                if w == "distinct"
                    && matches!(i.checked_sub(1).map(|j| &toks[j]), Some(Tok::Word(p)) if p == "is" || p == "not")
                    && matches!(toks.get(i + 1), Some(Tok::Word(f)) if f == "from")
                {
                    return Err("`IS DISTINCT FROM`".into());
                }
                if w == "limit" && limit_comma(&toks, i) {
                    return Err("`LIMIT a, b` has its offset first in SQLite".into());
                }
                if (w == "limit" || w == "offset") && !integer_count(&toks, params, i) {
                    return Err(format!("`{w}` is not an integer literal or parameter"));
                }
            }
            Tok::Quoted(name) if name.to_lowercase().starts_with("sqlite_") => {
                return Err(format!("`{name}` is a SQLite system table"));
            }
            Tok::Quoted(name) if next_is_paren => {
                return Err(format!("`\"{name}\"(` is a quoted function name"));
            }
            _ => {}
        }
    }
    int_overflow_times_constant(&toks, |c| int_col(c))?;
    int_sum_always_evaluated(&toks, params, |c| int_col(c))?;
    grouping_ok(&toks)?;
    sort_terms_ok(&toks)?;
    string_directly_after_ok(&toks)
}

pub fn faithful(declared: &str) -> bool {
    Ty::faithful(declared)
}
