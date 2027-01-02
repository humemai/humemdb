//! The SQL functions over vectors, which are blobs of the types of `humemdb-vector-form`: `vector_distance`, `vector_from_json`,
//! `vector16`, `vector_int8`, `vector_uint8`, `vector_bit`, `vector_sq8`, `vector_sq4`, `vector_sq2`, `binary_quantize`, `vector_to_json`,
//! and the score that a search in Cypher gives.

use rusqlite::functions::{Aggregate, Context, FunctionFlags};
use rusqlite::types::{Value as S, ValueRef};
use rusqlite::{Connection, Result};

use humemdb_vector_form::{self as form, VectorType};

use crate::distance;

fn refuse<T>(message: String) -> Result<T> {
    Err(rusqlite::Error::UserFunctionError(message.into()))
}

/// The numbers of a JSON array of finite numbers, `[0.1, 0.9]`, each finite also as a 32-bit float.
fn json_numbers(text: &str) -> Option<Vec<f64>> {
    let inner = text.trim().strip_prefix('[')?.strip_suffix(']')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    inner
        .split(',')
        .map(|t| {
            t.trim()
                .parse::<f64>()
                .ok()
                // finite as a 32-bit float: `1e100` is finite as a double and not as a float
                .filter(|x| (*x as f32).is_finite())
        })
        .collect()
}

fn json_floats(text: &str) -> Option<Vec<f32>> {
    json_numbers(text).map(|v| v.into_iter().map(|x| x as f32).collect())
}

/// A vector argument: a vector blob, or a JSON array as text. `who` names the function
/// in the errors.
pub fn floats(who: &str, v: ValueRef<'_>) -> Result<Vec<f32>> {
    match v {
        ValueRef::Blob(b) => {
            let v = match form::decode(b) {
                Some(v) => v,
                None if b.is_empty() => Vec::new(),
                None => {
                    return refuse(format!(
                        "{who}: {}, and this one of {} bytes is neither: write the vector with \
                         vector_from_json('[...]') or bind a float32 blob",
                        form::FORMS,
                        b.len()
                    ));
                }
            };
            if v.iter().any(|x| !x.is_finite()) {
                return refuse(format!(
                    "{who}: a vector holds a NaN or an infinite value, which has no distance: \
                     write finite numbers, as in vector_from_json('[...]')"
                ));
            }
            Ok(v)
        }
        ValueRef::Text(t) => std::str::from_utf8(t)
            .ok()
            .and_then(json_floats)
            .map_or_else(
                || {
                    refuse(format!(
                        "{who}: text is read only as a JSON array of finite 32-bit numbers such as \
                         '[0.1, 0.9]'; this text is not one: pass a JSON array, a float32 blob, or \
                         vector_from_json('[...]')"
                    ))
                },
                Ok,
            ),
        other => refuse(format!(
            "{who}: expected a vector (a float32 blob or a JSON array as text), got {}: bind the \
             query vector as a blob or as '[...]' text",
            match other {
                ValueRef::Integer(_) => "an integer",
                ValueRef::Real(_) => "a real number",
                _ => "a value of another type",
            }
        )),
    }
}

/// The count of places where two vectors of 0 and 1 differ; `None` where one of them has another number.
fn hamming(a: &[f32], b: &[f32]) -> Option<f64> {
    let bits = a.iter().chain(b).all(|x| *x == 0.0 || *x == 1.0);
    bits.then(|| distance::squared_l2(a, b))
}

fn vector_distance(ctx: &Context<'_>) -> Result<S> {
    let mut count_bits = false;
    let distance: fn(&[f32], &[f32]) -> f64 = match ctx.get_raw(2) {
        ValueRef::Text(t) => {
            let name = String::from_utf8_lossy(t);
            match name.to_ascii_lowercase().as_str() {
                "cosine" => distance::cosine,
                "l2" => |a: &[f32], b: &[f32]| distance::squared_l2(a, b).sqrt(),
                "ip" => distance::negative_inner_product,
                "hamming" => {
                    count_bits = true;
                    distance::squared_l2
                }
                _ => {
                    return refuse(format!(
                        "vector_distance: unknown metric '{name}': use 'cosine', 'l2', 'ip' or 'hamming'"
                    ));
                }
            }
        }
        _ => {
            return refuse(
                "vector_distance: the metric is the third argument, a text: 'cosine', 'l2', 'ip' or 'hamming'"
                    .into(),
            );
        }
    };
    if matches!(ctx.get_raw(0), ValueRef::Null) || matches!(ctx.get_raw(1), ValueRef::Null) {
        return Ok(S::Null);
    }
    let a = floats("vector_distance", ctx.get_raw(0))?;
    let b = floats("vector_distance", ctx.get_raw(1))?;
    if a.len() != b.len() {
        return refuse(format!(
            "vector_distance: the vectors differ in length ({} and {} floats): the query vector \
             must have the dimensions of the column",
            a.len(),
            b.len()
        ));
    }
    if count_bits {
        return hamming(&a, &b).map(S::Real).map_or_else(
            || refuse("vector_distance: 'hamming' compares bit vectors, of 0 and 1 only".into()),
            Ok,
        );
    }
    Ok(S::Real(distance(&a, &b)))
}

/// A JSON array of numbers as a blob.
fn from_json(ctx: &Context<'_>) -> Result<S> {
    if matches!(ctx.get_raw(0), ValueRef::Null) {
        return Ok(S::Null);
    }
    let ValueRef::Text(_) = ctx.get_raw(0) else {
        return refuse("vector_from_json: pass a JSON array of numbers as text".into());
    };
    let v = floats("vector_from_json", ctx.get_raw(0))?;
    if v.is_empty() {
        return refuse("vector_from_json: a vector has at least one number".into());
    }
    Ok(S::Blob(form::float32(&v)))
}

/// A vector as a float16 blob.
fn vector16(ctx: &Context<'_>) -> Result<S> {
    if matches!(ctx.get_raw(0), ValueRef::Null) {
        return Ok(S::Null);
    }
    let v = floats("vector16", ctx.get_raw(0))?;
    if v.is_empty() {
        return refuse("vector16: a vector has at least one number".into());
    }
    match form::float16(&v) {
        Ok(b) => Ok(S::Blob(b)),
        Err(e) => refuse(format!("vector16: {e}")),
    }
}

/// `vector_int8(x)`, `vector_uint8(x)`, `vector_bit(x)`: a JSON array of numbers that the type holds as they are, or a blob
/// whose bytes are the numbers themselves, as sqlite-vec's `vec_int8` and `vec_bit` read one.
fn packed(ctx: &Context<'_>, t: VectorType) -> Result<S> {
    let who = t.function();
    let blob = match ctx.get_raw(0) {
        ValueRef::Null => return Ok(S::Null),
        ValueRef::Blob([]) => Vec::new(),
        ValueRef::Blob(b) => {
            let n = if t == VectorType::Bit {
                8 * b.len()
            } else {
                b.len()
            };
            if n > form::MAX_VECTOR_DIMENSIONS {
                return refuse(format!(
                    "{who}: a vector has at most {} numbers, and these bytes hold {n}",
                    form::MAX_VECTOR_DIMENSIONS
                ));
            }
            t.packed(b.to_vec())
        }
        other => {
            // text is looked at as it is written: a number is not narrowed first
            let numbers = match other {
                ValueRef::Text(text) => std::str::from_utf8(text).ok().and_then(json_numbers),
                _ => None,
            };
            let v = match numbers {
                Some(v) => v,
                None => floats(who, other)?.into_iter().map(f64::from).collect(),
            };
            if v.len() > form::MAX_VECTOR_DIMENSIONS {
                return refuse(format!(
                    "{who}: a vector has at most {} numbers, and this one has {}",
                    form::MAX_VECTOR_DIMENSIONS,
                    v.len()
                ));
            }
            if v.is_empty() {
                Vec::new()
            } else {
                t.encode(&v).or_else(|e| refuse(format!("{who}: {e}")))?
            }
        }
    };
    if blob.is_empty() {
        return refuse(format!("{who}: a vector has at least one number"));
    }
    Ok(S::Blob(blob))
}

/// `vector_sq8(x)`, `vector_sq4(x)`, `vector_sq2(x)`: a JSON array or a vector of any type, each number rounded to a code. A
/// vector of the same type is returned as it is.
fn quantized(ctx: &Context<'_>, t: VectorType) -> Result<S> {
    let who = t.function();
    let too_long = |n: usize| {
        refuse(format!(
            "{who}: a vector has at most {} numbers, and this one has {n}",
            form::MAX_VECTOR_DIMENSIONS
        ))
    };
    let v = match ctx.get_raw(0) {
        ValueRef::Null => return Ok(S::Null),
        // a blob is counted before it is read: its numbers can take 32 times its bytes
        ValueRef::Blob(b) => match form::dimensions(b) {
            Some(n) if n > form::MAX_VECTOR_DIMENSIONS => return too_long(n),
            Some(_) if VectorType::of(b) == Some(t) => return Ok(S::Blob(b.to_vec())),
            _ => floats(who, ValueRef::Blob(b))?,
        },
        other => floats(who, other)?,
    };
    if v.is_empty() {
        return refuse(format!("{who}: a vector has at least one number"));
    }
    if v.len() > form::MAX_VECTOR_DIMENSIONS {
        return too_long(v.len());
    }
    t.encode(&v)
        .map(S::Blob)
        .or_else(|e| refuse(format!("{who}: {e}")))
}

/// `binary_quantize(x)`: the bits of a vector of any type, by the rule of pgvector's function of the name: 1 for a number above
/// zero, else 0. pgvector takes no NaN or infinity in a vector, and [`floats`] refuses them too.
fn binary_quantize(ctx: &Context<'_>) -> Result<S> {
    let who = "binary_quantize";
    let too_long = |n: usize| {
        refuse(format!(
            "{who}: a vector has at most {} numbers, and this one has {n}",
            form::MAX_VECTOR_DIMENSIONS
        ))
    };
    let v = match ctx.get_raw(0) {
        ValueRef::Null => return Ok(S::Null),
        // a blob is counted before it is read, as in `quantized`
        ValueRef::Blob(b) => match form::dimensions(b) {
            Some(n) if n > form::MAX_VECTOR_DIMENSIONS => return too_long(n),
            _ => floats(who, ValueRef::Blob(b))?,
        },
        other => floats(who, other)?,
    };
    if v.is_empty() {
        return refuse(format!("{who}: a vector has at least one number"));
    }
    if v.len() > form::MAX_VECTOR_DIMENSIONS {
        return too_long(v.len());
    }
    let bits: Vec<u8> = v.iter().map(|x| u8::from(*x > 0.0)).collect();
    VectorType::Bit
        .encode(&bits)
        .map(S::Blob)
        .or_else(|e| refuse(format!("{who}: {e}")))
}

/// A blob as a JSON array, each number as short as it can be written and read back the same.
fn to_json(ctx: &Context<'_>) -> Result<S> {
    if matches!(ctx.get_raw(0), ValueRef::Null) {
        return Ok(S::Null);
    }
    let numbers: Vec<String> = floats("vector_to_json", ctx.get_raw(0))?
        .iter()
        .map(|n| {
            let n = format!("{n:?}");
            n.strip_suffix(".0").map_or(n.clone(), str::to_owned)
        })
        .collect();
    Ok(S::Text(format!("[{}]", numbers.join(","))))
}

/// `humemdb_vector_score(a, b, similarity)`: Neo4j's score of two vectors, `(1 + cos) / 2`, or `1 / (1 + d²)` for `'euclidean'`.
fn score(ctx: &Context<'_>) -> Result<S> {
    let a = floats("vector score", ctx.get_raw(0))?;
    let b = floats("vector score", ctx.get_raw(1))?;
    if a.len() != b.len() {
        return refuse(format!(
            "vector search: the query vector has {} floats, and the column holds vectors of {}",
            b.len(),
            a.len()
        ));
    }
    Ok(S::Real(match ctx.get_raw(2) {
        ValueRef::Text(b"euclidean") => 1.0 / (1.0 + distance::squared_l2(&a, &b)),
        _ => 1.0 - distance::cosine(&a, &b) / 2.0,
    }))
}

/// `humemdb_vector_ids(id)`: the row ids of a group, eight bytes each, as [`super::search`] takes the rows it may answer with.
struct Ids;

/// The ids so far, and the number of them at which those that are there more than once are dropped: a join may have a row many times.
struct Group {
    ids: Vec<i64>,
    full: usize,
}

impl Aggregate<Group, S> for Ids {
    fn init(&self, _: &mut Context<'_>) -> Result<Group> {
        Ok(Group {
            ids: Vec::new(),
            full: 1 << 16,
        })
    }

    fn step(&self, ctx: &mut Context<'_>, group: &mut Group) -> Result<()> {
        // what an integer key can be equal to, as SQLite compares them
        let whole = |x: f64| {
            let fits = (i64::MIN as f64..i64::MAX as f64).contains(&x);
            (fits && x.fract() == 0.0).then_some(x as i64)
        };
        let id = match ctx.get_raw(0) {
            ValueRef::Integer(id) => Some(id),
            ValueRef::Real(x) => whole(x),
            ValueRef::Text(t) => std::str::from_utf8(t).ok().and_then(|t| {
                let t = t.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\x0b');
                t.parse().ok().or_else(|| whole(t.parse().ok()?))
            }),
            ValueRef::Null | ValueRef::Blob(_) => None,
        };
        if let Some(id) = id {
            group.ids.push(id);
            if group.ids.len() == group.full {
                once(&mut group.ids);
                group.full = group.full.max(2 * group.ids.len());
            }
        }
        Ok(())
    }

    fn finalize(&self, _: &mut Context<'_>, group: Option<Group>) -> Result<S> {
        let mut ids = group.map_or_else(Vec::new, |g| g.ids);
        once(&mut ids);
        Ok(S::Blob(
            ids.iter().flat_map(|id| id.to_le_bytes()).collect(),
        ))
    }
}

/// Each id once, in order.
fn once(ids: &mut Vec<i64>) {
    if !ids.is_sorted_by(|a, b| a < b) {
        ids.sort_unstable();
        ids.dedup();
    }
}

/// The ids that [`Ids`] made, each once, in order.
pub(super) fn ids(blob: &[u8]) -> Result<Vec<i64>> {
    let (ids, []) = blob.as_chunks::<8>() else {
        return refuse("vector search: the allowed ids come from humemdb_vector_ids(id)".into());
    };
    let mut ids: Vec<i64> = ids.iter().map(|b| i64::from_le_bytes(*b)).collect();
    once(&mut ids);
    Ok(ids)
}

pub(super) fn register(conn: &Connection) -> Result<()> {
    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    conn.create_scalar_function("vector_distance", 3, flags, |ctx| vector_distance(ctx))?;
    conn.create_scalar_function("vector_from_json", 1, flags, |ctx| from_json(ctx))?;
    conn.create_scalar_function("vector16", 1, flags, |ctx| vector16(ctx))?;
    for t in [VectorType::Int8, VectorType::Uint8, VectorType::Bit] {
        conn.create_scalar_function(t.function(), 1, flags, move |ctx| packed(ctx, t))?;
    }
    for t in [VectorType::Sq8, VectorType::Sq4, VectorType::Sq2] {
        conn.create_scalar_function(t.function(), 1, flags, move |ctx| quantized(ctx, t))?;
    }
    conn.create_scalar_function("binary_quantize", 1, flags, |ctx| binary_quantize(ctx))?;
    conn.create_scalar_function("vector_to_json", 1, flags, |ctx| to_json(ctx))?;
    conn.create_scalar_function("humemdb_vector_score", 3, flags, |ctx| score(ctx))?;
    conn.create_aggregate_function("humemdb_vector_ids", 1, flags, Ids)
}
