//! Sized vector declarations are compiled to SQLite BLOB columns and CHECKs at DDL time.
//! SQLite enforces the same rule for every writer, including triggers and bulk imports.

use std::borrow::Cow;
use std::fmt::Write;

use humemdb_vector_form::{self as form, VectorType};
use rusqlite::functions::{Context, FunctionFlags};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, Error, Result};

use crate::vector_sql::{K, Tok, closing, is_word, name_of, quote_ident, tokens};

fn refuse<T>(message: String) -> Result<T> {
    Err(Error::UserFunctionError(message.into()))
}

fn width(ty: VectorType) -> u8 {
    match ty {
        VectorType::Float32 => 32,
        VectorType::Float16 => 16,
        VectorType::Int8 => 8,
        // the numbers of the check name a type: 9 is not a width
        VectorType::Uint8 => 9,
        VectorType::Bit => 1,
        VectorType::Sq8 => 10,
        VectorType::Sq4 => 11,
        VectorType::Sq2 => 12,
    }
}

fn precision(ctx: &Context<'_>, at: usize) -> Result<VectorType> {
    match ctx.get::<i64>(at)? {
        32 => Ok(VectorType::Float32),
        16 => Ok(VectorType::Float16),
        8 => Ok(VectorType::Int8),
        9 => Ok(VectorType::Uint8),
        1 => Ok(VectorType::Bit),
        10 => Ok(VectorType::Sq8),
        11 => Ok(VectorType::Sq4),
        12 => Ok(VectorType::Sq2),
        _ => refuse(
            "this vector column was declared by a newer version of HumemDB: update it".into(),
        ),
    }
}

fn encode(text: &[u8], ty: VectorType) -> Result<Vec<u8>> {
    // Bound allocation for a literal default in the table definition.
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
    let values = serde_json::from_slice::<Vec<f64>>(text).map_err(|_| {
        Error::UserFunctionError(
            "a vector column needs a JSON array of numbers or a vector blob".into(),
        )
    })?;
    if values.iter().any(|x| !(*x as f32).is_finite()) {
        return refuse("a vector column holds only finite numbers".into());
    }
    // no bytes have no dimensions, which the caller refuses
    if values.is_empty() && ty.code_bits().is_none() {
        return Ok(Vec::new());
    }
    ty.encode(&values)
        .map_err(|e| Error::UserFunctionError(e.into()))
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
        // one and two bytes of numbers make blobs of one length
        || form::dimensions(bytes) != Some(n)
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
        // the length and the tail say all there is, and of codes `VectorType::of` has seen the range
        VectorType::Int8
        | VectorType::Uint8
        | VectorType::Bit
        | VectorType::Sq8
        | VectorType::Sq4
        | VectorType::Sq2 => true,
    })
}

pub(crate) fn register(conn: &Connection) -> Result<()> {
    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    conn.create_scalar_function("humemdb_vector_valid", 3, flags, |ctx| valid(ctx))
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
    let ours = [
        "vector", "halfvec", "i8vec", "u8vec", "bitvec", "sq8vec", "sq4vec", "sq2vec",
    ];
    if !ours.iter().any(|name| kind.eq_ignore_ascii_case(name)) {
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
            "use vector(N), halfvec(N), i8vec(N), u8vec(N), bitvec(N), sq8vec(N), sq4vec(N), or sq2vec(N) with a whole number \
             of dimensions from 1 to {}, for bitvec a multiple of 8, for sq2vec of 4, and for sq4vec an even one",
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
        if form::dimensions(&bytes) != Some(n) {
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

/// Only DDL enters this path. Queries and writes keep SQLite's own statement cache.
pub(crate) fn rewrite(sql: &str) -> Result<Cow<'_, str>> {
    let start = crate::past_blanks(sql);
    if !start
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("CREATE"))
        && !start
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case("ALTER"))
    {
        return Ok(Cow::Borrowed(sql));
    }
    let Some(toks) = tokens(start) else {
        return Ok(Cow::Borrowed(sql));
    };
    let mut edits = Edits::default();
    schema(start, &toks, &mut edits)?;
    if edits.text.is_empty() {
        return Ok(Cow::Borrowed(sql));
    }
    Ok(edits.finish(start))
}
