//! Sized vector columns in SQLite. A column CHECK persists in the table definition and applies
//! even to writes that bypass the SQL rewrite (including triggers). For VALUES and scalar SET
//! assignments, wrap only the vector expressions so that SQLite stores a blob from the start.
//! In particular, RETURNING, indexes, and triggers see the same value as a later SELECT.

use std::borrow::Cow;
use std::fmt::Write;

use humemdb_vector_form::{self as form, VectorType};
use rusqlite::functions::{Context, FunctionFlags};
use rusqlite::types::{Assign, ValueRef};
use rusqlite::{Connection, Error, Result, ToSql};

use crate::vector_sql::{K, Tok, closing, is_word, name_of, quote_ident, tokens};

fn refuse<T>(message: String) -> Result<T> {
    Err(Error::UserFunctionError(message.into()))
}

fn width(ty: VectorType) -> u8 {
    match ty {
        VectorType::Float32 => 32,
        VectorType::Float16 => 16,
    }
}

fn precision(ctx: &Context<'_>, at: usize) -> Result<VectorType> {
    match ctx.get::<i64>(at)? {
        32 => Ok(VectorType::Float32),
        16 => Ok(VectorType::Float16),
        _ => refuse("a vector column holds float32 or float16 numbers".into()),
    }
}

/// A blob already packed by a client or an explicit SQL function passes through SQLite as
/// the original argument. No decoding, precision change, or copy on the common blob path.
enum Input {
    Original,
    Encoded(Vec<u8>),
}

impl ToSql for Input {
    fn to_sql(&self, out: Assign<'_>) -> Result<()> {
        match self {
            Self::Original => out.assign_arg(0),
            Self::Encoded(bytes) => bytes.to_sql(out),
        }
    }
}

fn encode(text: &[u8], ty: VectorType) -> Result<Vec<u8>> {
    // Bound the allocation even for an oversized array supplied to the SQL helper directly.
    if text
        .iter()
        .filter(|&&b| b == b',')
        .nth(form::MAX_VECTOR_DIMENSIONS - 1)
        .is_some()
    {
        return refuse(format!(
            "a vector column holds at most {} dimensions",
            form::MAX_VECTOR_DIMENSIONS
        ));
    }
    let values = serde_json::from_slice::<Vec<f32>>(text).map_err(|_| {
        Error::UserFunctionError(
            "a vector column needs a JSON array of numbers or a vector blob".into(),
        )
    })?;
    if values.iter().any(|x| !x.is_finite()) {
        return refuse("a vector column holds only finite numbers".into());
    }
    ty.encode(&values)
        .map_err(|e| Error::UserFunctionError(e.into()))
}

fn input(ctx: &Context<'_>) -> Result<Input> {
    let ValueRef::Text(text) = ctx.get_raw(0) else {
        return Ok(Input::Original);
    };
    Ok(Input::Encoded(encode(text, precision(ctx, 1)?)?))
}

/// Validate in place. The float16 exponent is the five bits under the sign bit of the high
/// byte. An exponent of all ones means infinity or NaN, just as for float32.
fn valid(ctx: &Context<'_>) -> Result<bool> {
    let ValueRef::Blob(bytes) = ctx.get_raw(0) else {
        return Ok(matches!(ctx.get_raw(0), ValueRef::Null));
    };
    let Ok(n) = usize::try_from(ctx.get::<i64>(1)?) else {
        return Ok(false);
    };
    let ty = precision(ctx, 2)?;
    if !(1..=form::MAX_VECTOR_DIMENSIONS).contains(&n)
        || bytes.len() != ty.bytes(n)
        || VectorType::of(bytes) != Some(ty)
    {
        return Ok(false);
    }
    Ok(match ty {
        VectorType::Float32 => bytes
            .as_chunks::<4>()
            .0
            .iter()
            .all(|x| f32::from_le_bytes(*x).is_finite()),
        VectorType::Float16 => bytes.as_chunks::<2>().0.iter().all(|x| x[1] & 0x7c != 0x7c),
    })
}

pub(crate) fn register(conn: &Connection) -> Result<()> {
    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    conn.create_scalar_function("humemdb_vector_valid", 3, flags, |ctx| valid(ctx))?;
    conn.create_scalar_function("humemdb_vector_input", 2, flags, |ctx| input(ctx))
}

/// Make ordered edits at original byte offsets, keeping comments and parameter numbers intact.
#[derive(Default)]
struct Edits {
    text: String,
    from: usize,
}

impl Edits {
    fn replace(&mut self, sql: &str, from: usize, to: usize, text: &str) {
        self.text.push_str(&sql[self.from..from]);
        self.text.push_str(text);
        self.from = to;
    }

    fn wrap(&mut self, sql: &str, expr: &[Tok], ty: VectorType) {
        if let (Some(first), Some(last)) = (expr.first(), expr.last())
            && first.s >= self.from
        {
            self.replace(sql, first.s, first.s, "humemdb_vector_input(");
            self.replace(sql, last.e, last.e, &format!(", {})", width(ty)));
        }
    }

    fn finish(mut self, sql: &str) -> Cow<'_, str> {
        if self.text.is_empty() {
            return Cow::Borrowed(sql);
        }
        self.text.push_str(&sql[self.from..]);
        Cow::Owned(self.text)
    }
}

fn comma(t: &Tok, depth: i32) -> bool {
    t.depth == depth && t.kind == K::Punct(b',')
}

fn column(sql: &str, col: &[Tok], edits: &mut Edits) -> Result<()> {
    let [name, ty, open, ..] = col else {
        return Ok(());
    };
    if open.kind != K::Punct(b'(') || is_word(sql, name, "CHECK") || is_word(sql, name, "UNIQUE") {
        return Ok(());
    }
    let Some(kind) = name_of(sql, ty) else {
        return Ok(());
    };
    if !kind.eq_ignore_ascii_case("vector") && !kind.eq_ignore_ascii_case("halfvec") {
        return Ok(());
    }
    let Some(end) = closing(col, 2) else {
        return Ok(());
    };
    let dimensions = if end == 4 && col[3].kind == K::Num {
        &sql[col[3].s..col[3].e]
    } else {
        &sql[open.e..col[end].s]
    };
    let declaration = format!("{kind}({dimensions})");
    let Some((ty, n)) = form::declaration(&declaration) else {
        return refuse(format!(
            "use vector(N) or halfvec(N) with a whole number of dimensions from 1 to {}",
            form::MAX_VECTOR_DIMENSIONS
        ));
    };
    let Some(name) = name_of(sql, name) else {
        return Ok(());
    };
    let check = format!(
        " CHECK(humemdb_vector_valid({}, {n}, {}))",
        quote_ident(&name),
        width(ty)
    );
    // Both SQLite and the analytical copy use BLOB affinity. Keep the shape
    // in the declared type so callers never need to parse sqlite_schema.sql.
    edits.replace(
        sql,
        col[1].s,
        col[end].e,
        &format!("BLOB {kind}({n}){check}"),
    );

    // Keep a literal default constant so SQLite can also use it when adding a column to
    // an existing table. Explicit vector helpers in parenthesized defaults work as usual.
    for pair in col[end + 1..].windows(2) {
        let [default, value] = pair else { continue };
        if default.depth != open.depth
            || !is_word(sql, default, "DEFAULT")
            || value.kind != K::Str
            || sql.as_bytes()[value.s] != b'\''
        {
            continue;
        }
        let text = &sql[value.s + 1..value.e - 1];
        let bytes = encode(text.as_bytes(), ty)?;
        if bytes.len() != ty.bytes(n) {
            return refuse(format!("the vector default must have {n} dimensions"));
        }
        let mut literal = String::from("X'");
        for byte in bytes {
            write!(literal, "{byte:02x}").expect("writing to a string");
        }
        literal.push('\'');
        edits.replace(sql, value.s, value.e, &literal);
    }
    Ok(())
}

fn schema(sql: &str, toks: &[Tok], edits: &mut Edits) -> Result<()> {
    let Some(table) = toks.iter().position(|t| is_word(sql, t, "TABLE")) else {
        return Ok(());
    };
    if table != 1
        && !(table == 2 && (is_word(sql, &toks[1], "TEMP") || is_word(sql, &toks[1], "TEMPORARY")))
    {
        return Ok(());
    }
    let after = &toks[table + 1..];
    if is_word(sql, &toks[0], "ALTER") {
        if let Some(add) = after.iter().position(|t| is_word(sql, t, "ADD")) {
            let mut col = &after[add + 1..];
            if col.first().is_some_and(|t| is_word(sql, t, "COLUMN")) {
                col = &col[1..];
            }
            column(sql, col, edits)?;
        }
    } else if let Some(open) = after.iter().position(|t| t.kind == K::Punct(b'('))
        && !after[..open].iter().any(|t| is_word(sql, t, "AS"))
        && let Some(end) = closing(after, open)
    {
        for col in after[open + 1..end].split(|t| comma(t, 1)) {
            column(sql, col, edits)?;
        }
    }
    Ok(())
}

struct Column {
    name: String,
    ty: Option<VectorType>,
}

/// Resolve the write targets once at prepare time, excluding generated columns.
fn columns(conn: &Connection, db: Option<&str>, table: &str) -> Result<Vec<Column>> {
    let mut statement = conn.prepare_cached(
        "SELECT name, type FROM pragma_table_xinfo(?1, ?2) WHERE hidden = 0 ORDER BY cid",
    )?;
    let rows = statement.query_map((table, db), |row| {
        let name: String = row.get(0)?;
        let ty = form::stored_declaration(row.get_ref(1)?.as_str()?).map(|(ty, _)| ty);
        Ok(Column { name, ty })
    })?;
    rows.collect()
}

fn lookup(cols: &[Column], sql: &str, name: &Tok) -> Option<VectorType> {
    let name = name_of(sql, name)?;
    cols.iter().find(|c| c.name.eq_ignore_ascii_case(&name))?.ty
}

fn assignments(sql: &str, toks: &[Tok], cols: &[Column], edits: &mut Edits) {
    // The target of a scalar SET is a single column. Stop before UPDATE FROM, WHERE,
    // RETURNING, and the next ON CONFLICT arm of an upsert.
    let stop = toks
        .iter()
        .enumerate()
        .position(|(i, t)| {
            t.depth == 0
                && (t.kind == K::Punct(b';')
                    || ["WHERE", "RETURNING", "LIMIT", "ORDER", "ON"]
                        .iter()
                        .any(|w| is_word(sql, t, w))
                    || (is_word(sql, t, "FROM")
                        && (i == 0 || !is_word(sql, &toks[i - 1], "DISTINCT"))))
        })
        .unwrap_or(toks.len());
    for set in toks[..stop].split(|t| comma(t, 0)) {
        if let [name, equals, expr @ ..] = set
            && equals.kind == K::Punct(b'=')
            && let Some(ty) = lookup(cols, sql, name)
        {
            edits.wrap(sql, expr, ty);
        }
    }
}

fn values(sql: &str, mut toks: &[Tok], cols: &[Column], edits: &mut Edits) {
    let types: Vec<_> = if toks.first().is_some_and(|t| t.kind == K::Punct(b'(')) {
        let Some(close) = closing(toks, 0) else {
            return;
        };
        let names = &toks[1..close];
        toks = &toks[close + 1..];
        names
            .split(|t| comma(t, 1))
            .map(|name| name.first().and_then(|n| lookup(cols, sql, n)))
            .collect()
    } else {
        cols.iter().map(|col| col.ty).collect()
    };
    if !toks.first().is_some_and(|t| is_word(sql, t, "VALUES")) {
        return;
    }
    toks = &toks[1..];
    while toks.first().is_some_and(|t| t.kind == K::Punct(b'(')) {
        let Some(end) = closing(toks, 0) else { return };
        for (expr, ty) in toks[1..end].split(|t| comma(t, 1)).zip(&types) {
            if let Some(ty) = ty {
                edits.wrap(sql, expr, *ty);
            }
        }
        toks = &toks[end + 1..];
        if !toks.first().is_some_and(|t| comma(t, 0)) {
            break;
        }
        toks = &toks[1..];
    }
    for (i, pair) in toks.windows(2).enumerate() {
        if pair[0].depth == 0 && is_word(sql, &pair[0], "UPDATE") && is_word(sql, &pair[1], "SET") {
            assignments(sql, &toks[i + 2..], cols, edits);
        }
    }
}

fn write_statement(conn: &Connection, sql: &str, toks: &[Tok], edits: &mut Edits) -> Result<()> {
    let Some(start) = toks.iter().position(|t| {
        t.depth == 0
            && ["INSERT", "REPLACE", "UPDATE"]
                .iter()
                .any(|w| is_word(sql, t, w))
    }) else {
        return Ok(());
    };
    let update = is_word(sql, &toks[start], "UPDATE");
    let mut target = &toks[start + 1..];
    if target.first().is_some_and(|t| is_word(sql, t, "OR")) {
        let Some(rest) = target.get(2..) else {
            return Ok(());
        };
        target = rest;
    }
    if !update && target.first().is_some_and(|t| is_word(sql, t, "INTO")) {
        target = &target[1..];
    }
    let [first, rest @ ..] = target else {
        return Ok(());
    };
    let (db, table, rest) = match rest {
        [dot, name, rest @ ..] if dot.kind == K::Punct(b'.') => (name_of(sql, first), name, rest),
        _ => (None, first, rest),
    };
    let Some(table) = name_of(sql, table) else {
        return Ok(());
    };
    let cols = columns(conn, db.as_deref(), &table)?;
    if !cols.iter().any(|c| c.ty.is_some()) {
        return Ok(());
    }
    if update {
        if let Some(set) = rest.iter().position(|t| is_word(sql, t, "SET")) {
            assignments(sql, &rest[set + 1..], &cols, edits);
        }
    } else {
        let rest = if rest.first().is_some_and(|t| is_word(sql, t, "AS")) {
            rest.get(2..).unwrap_or_default()
        } else {
            rest
        };
        values(sql, rest, &cols, edits);
    }
    Ok(())
}

/// Even an unchanged INSERT or UPDATE depends on the column declarations.
/// Another connection or a rollback can replace its target under the same name.
pub(crate) fn rewrite<'s>(conn: &Connection, sql: &'s str) -> Result<(Cow<'s, str>, bool)> {
    let Some(word) = crate::writing_word(sql) else {
        return Ok((Cow::Borrowed(sql), false));
    };
    let ddl = matches!(word.as_str(), "CREATE" | "ALTER");
    if ddl {
        if !sql
            .as_bytes()
            .windows(6)
            .any(|w| w.eq_ignore_ascii_case(b"vector"))
            && !sql
                .as_bytes()
                .windows(7)
                .any(|w| w.eq_ignore_ascii_case(b"halfvec"))
        {
            return Ok((Cow::Borrowed(sql), false));
        }
    } else if !matches!(word.as_str(), "INSERT" | "REPLACE" | "UPDATE") {
        return Ok((Cow::Borrowed(sql), false));
    }
    let Some(toks) = tokens(sql) else {
        return Ok((Cow::Borrowed(sql), false));
    };
    let mut edits = Edits::default();
    if ddl {
        schema(sql, &toks, &mut edits)?;
    } else {
        write_statement(conn, sql, &toks, &mut edits)?;
    }
    Ok((edits.finish(sql), !ddl))
}
