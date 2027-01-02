//! Scalar functions that the SQL of a program calls where SQLite has none with Cypher's meaning.
//!
//! The crate does no I/O, so it registers nothing itself: the connection that runs a program
//! registers every entry of [`FUNCTIONS`] under its name. HumemDB does on each connection it
//! opens, and the conformance harness on its own. Each function is deterministic and reads only
//! its arguments.
//!
//! `toLower()` and `toUpper()` are Rust's `str::to_lowercase` and `str::to_uppercase`, which
//! follow Unicode's default case mappings without a locale, final sigma included. Neo4j calls
//! Java's `String.toLowerCase()` and `toUpperCase()` in the JVM's default locale, so the two
//! differ only where that locale is Turkish, Azeri, or Lithuanian (`I` lowers to a dotless `ı`
//! there), and for letters whose case mapping is newer than one of the two Unicode versions.
//!
//! A float becomes text as Java's `Double.toString` writes it ([`float_text`]), in `toString()`
//! and in a string `+`, where SQLite's own text has up to 17 digits.
//!
//! `/` and `%` are Neo4j's division and remainder. SQLite stores NaN as null, so an operation
//! whose result is NaN, such as `0.0 / 0.0` or `Infinity - Infinity`, is refused instead (#215).
//! An infinite result is a value SQLite holds, and stays.

use std::fmt;

use humemdb_vector_form::{self as form, VectorType};

/// An argument, as SQLite passes it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Arg<'a> {
    Null,
    Integer(i64),
    Real(f64),
    Text(&'a str),
    Blob(&'a [u8]),
    /// SQLite TEXT that is not UTF-8, distinct from a BLOB in membership.
    InvalidText(&'a [u8]),
}

impl<'a> Arg<'a> {
    pub fn sql_text(function: &str, bytes: &'a [u8]) -> Self {
        match std::str::from_utf8(bytes) {
            Ok(t) => Self::Text(t),
            Err(_) if matches!(function, JSON_IN | JSON_IN_ITEM | JSON_IN_VALUES) => {
                Self::InvalidText(bytes)
            }
            Err(_) => Self::Blob(bytes),
        }
    }
}

/// A result, as SQLite takes it.
#[derive(Debug, Clone, PartialEq)]
pub enum Out {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl From<Arg<'_>> for Out {
    fn from(a: Arg<'_>) -> Self {
        match a {
            Arg::Null => Out::Null,
            Arg::Integer(i) => Out::Integer(i),
            Arg::Real(f) => Out::Real(f),
            Arg::Text(s) => Out::Text(s.into()),
            Arg::Blob(b) | Arg::InvalidText(b) => Out::Blob(b.into()),
        }
    }
}

/// Neo4j's code for an arithmetic error, such as an integer divided by zero.
pub const ARITHMETIC_ERROR: &str = "Neo.ClientError.Statement.ArithmeticError";
/// Neo4j's code for an argument of the right type that the function cannot take.
pub const ARGUMENT_ERROR: &str = "Neo.ClientError.Statement.ArgumentError";
/// Neo4j's code for an operand of the wrong type.
pub const TYPE_ERROR: &str = "Neo.ClientError.Statement.TypeError";

/// Neo4j's code for a `shortestPath()` whose start and end are the same node.
pub const EXECUTION_FAILED: &str = "Neo.DatabaseError.Statement.ExecutionFailed";

/// The code of a refusal that a function raises: [`crate::REFUSAL_PREFIX`] and the support matrix
/// id.
pub const SCALAR_REFUSED: &str = "HumemDB.Unsupported.read.functions.scalar";
/// The fix of an exponent that is not a literal from 1 to 16.
pub const POW_FIX: &str =
    "use a literal integer exponent from 0 to 16, or compute the power in the host";
/// The fix of a result that is NaN.
pub const NAN_FIX: &str = "a result here is NaN (as 0.0 / 0.0 and Infinity - Infinity are), which SQLite stores as null: test the operands first, as in CASE WHEN d = 0 THEN null ELSE x / d END, or compute it in the host";
/// The fix of an `avg()` that is not finite.
pub const AVG_FIX: &str = "avg() is not finite here, and SQLite adds the values up before it divides, which can overflow where Neo4j does not: leave the infinite values out, or compute the mean in the host";

/// The code and message of an error that a function raised, read back from the message of the
/// error SQLite reports for the statement. The code is Neo4j's, or a refusal's, which starts
/// with [`crate::REFUSAL_PREFIX`].
pub fn raised(message: &str) -> Option<(&str, &str)> {
    // SQLite's own sum() raises this where Neo4j raises "long overflow"
    if message == "integer overflow" {
        return Some((ARITHMETIC_ERROR, "long overflow"));
    }
    let (code, message) = message.split_once(": ")?;
    (code.starts_with("Neo.ClientError.")
        || code == EXECUTION_FAILED
        || code.starts_with(crate::REFUSAL_PREFIX))
    .then_some((code, message))
}

/// The error a function raises where Neo4j raises one: Neo4j's code, and a message. SQLite
/// carries its text, `code: message`, as the statement's error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raised {
    pub code: &'static str,
    pub message: String,
}

impl fmt::Display for Raised {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

/// One function: its SQL name, its number of arguments, and its body.
#[derive(Debug, Clone, Copy)]
pub struct Function {
    pub name: &'static str,
    pub arity: u8,
    pub call: fn(&[Arg<'_>]) -> Result<Out, Raised>,
}

impl Function {
    /// SQLite takes -1 for a variable number of arguments.
    pub fn sqlite_arity(&self) -> i32 {
        if self.name == JSON_IN_VALUES {
            -1
        } else {
            i32::from(self.arity)
        }
    }
}

/// `toLower()`.
pub const LOWER: &str = "humemdb_lower";
/// `toUpper()`.
pub const UPPER: &str = "humemdb_upper";
/// `toString()`, and the side of a string `+` that is not known to be a string.
pub const TEXT: &str = "humemdb_text";
/// `%`.
pub const MOD: &str = "humemdb_mod";
/// `/` where the divisor is not a literal that rules out NaN, zero, and overflow.
pub const DIV: &str = "humemdb_div";
/// `+` where neither side is known to be a float, or no side is a literal that rules out NaN.
pub const ADD: &str = "humemdb_add";
/// `-`, as [`ADD`].
pub const SUB: &str = "humemdb_sub";
/// [`ADD`] and the other checked operations, reading null where they would raise: an index bound
/// is computed by these, beside the comparison that computes it again and raises (#900).
pub const TRY_ADD: &str = "humemdb_try_add";
pub const TRY_SUB: &str = "humemdb_try_sub";
pub const TRY_MUL: &str = "humemdb_try_mul";
pub const TRY_DIV: &str = "humemdb_try_div";
pub const TRY_POW: &str = "humemdb_try_pow";
pub const TRY_NEG: &str = "humemdb_try_neg";
pub const TRY_MOD: &str = "humemdb_try_mod";
/// A date or datetime plus or minus a duration: the value, 1 or -1, and one number or null for
/// each of [`crate::temporal::UNITS`] (#938).
pub const SHIFT: &str = "humemdb_shift";
/// A part of `duration.between()` and its kin: the function, its two values, and the part.
pub const DURATION_PART: &str = "humemdb_duration_part";
/// The year, month, or day of a date or datetime, or its date as text (`date`): the value and the
/// part.
pub const DATE_PART: &str = "humemdb_date_part";
/// `datetime({epochMillis: n})` and its kin: `n`, and the microseconds in one of it.
pub const FROM_EPOCH: &str = "humemdb_from_epoch";
/// `*`, as [`ADD`].
pub const MUL: &str = "humemdb_mul";
/// `^` with a literal exponent from 1 to 16: the base times itself that many times, from the
/// left. The SQL names the base once, where `*` repeated would write it once for each factor,
/// and a chain of `^` would then grow with the product of its exponents (#390).
pub const POW: &str = "humemdb_pow";
/// Beside a `sum()` that is null: refuses when values were added, since their sum is NaN.
pub const SUM_NAN: &str = "humemdb_sum_nan";
/// Over an `avg()` and its `count()`: refuses a mean that is NaN or infinite.
pub const AVG: &str = "humemdb_avg";
/// Unary minus of a value that is not known to be a float.
pub const NEG: &str = "humemdb_neg";
/// Over the test "the start of this `shortestPath()` is also an end": raises as Neo4j does when
/// the test holds, and passes on 1 otherwise.
pub const SAME_ENDS: &str = "humemdb_same_ends";

/// The collation of the depth of a breadth-first search: it finds every two texts equal, so that
/// the `UNION` of the search keeps one row for each node, whatever its depth. A connection that
/// runs the SQL of a program registers it.
pub const ANY_DEPTH: &str = "humemdb_any_depth";

/// `vector.similarity.cosine()`.
pub const VECTOR_COSINE: &str = "humemdb_vector_cosine";
/// `vector.similarity.euclidean()`.
pub const VECTOR_EUCLIDEAN: &str = "humemdb_vector_euclidean";
/// The float32 blob that a list of numbers is stored as in a vector column, checked: `(list, dimensions)`. A vector that is a blob
/// already, of either type, gives the same.
pub const VECTOR_BLOB: &str = "humemdb_vector_blob";
/// [`VECTOR_BLOB`] for a column of float16 vectors.
pub const VECTOR_BLOB16: &str = "humemdb_vector_blob16";
/// [`VECTOR_BLOB`] for a column of int8 vectors, which takes only numbers that it holds as they are.
pub const VECTOR_BLOB_INT8: &str = "humemdb_vector_blob_int8";
/// [`VECTOR_BLOB_INT8`] for uint8.
pub const VECTOR_BLOB_UINT8: &str = "humemdb_vector_blob_uint8";
/// [`VECTOR_BLOB_INT8`] for bits, a list of 0 and 1.
pub const VECTOR_BLOB_BIT: &str = "humemdb_vector_blob_bit";
/// [`VECTOR_BLOB`] for a column of sq8 vectors.
pub const VECTOR_BLOB_SQ8: &str = "humemdb_vector_blob_sq8";
/// [`VECTOR_BLOB`] for sq4.
pub const VECTOR_BLOB_SQ4: &str = "humemdb_vector_blob_sq4";
/// [`VECTOR_BLOB`] for sq2.
pub const VECTOR_BLOB_SQ2: &str = "humemdb_vector_blob_sq2";
/// The blob of a JSON list of bytes, which is how JSON text carries the bytes under a key of a
/// parameter's map; null stays null.
pub const BYTES_BLOB: &str = "humemdb_bytes_blob";
/// The list, as JSON text, that a vector column holds: a blob is unpacked, text is passed on.
pub const VECTOR_TEXT: &str = "humemdb_vector_text";
/// Whether VECTOR_TEXT can read this value without raising a conversion error.
pub const VECTOR_READABLE: &str = "humemdb_vector_readable";
/// A list as a vector column reads, for a comparison with one: a JSON list of numbers becomes the list of
/// its 32-bit floats (integer 1 equals float 1.0), anything else passes on.
pub const VECTOR_LIST: &str = "humemdb_vector_list";
/// [`VECTOR_LIST`] beside a column of float16 vectors.
pub const VECTOR_LIST16: &str = "humemdb_vector_list16";
/// [`VECTOR_LIST`] for a column of sq8 vectors, which reads a list with its numbers rounded to codes.
pub const VECTOR_LIST_SQ8: &str = "humemdb_vector_list_sq8";
/// [`VECTOR_LIST_SQ8`] for sq4.
pub const VECTOR_LIST_SQ4: &str = "humemdb_vector_list_sq4";
/// [`VECTOR_LIST_SQ8`] for sq2.
pub const VECTOR_LIST_SQ2: &str = "humemdb_vector_list_sq2";
/// The types that a list compared with a stored vector is rounded to, by the number that the row of the vector carries where
/// its variable matches several ([`VECTOR_LIST_MIXED`]). The other types read a list as float32, which is first: of the numbers
/// of the rows of one group, the smallest is taken.
pub const ROUNDINGS: [VectorType; 5] = [
    VectorType::Float32,
    VectorType::Float16,
    VectorType::Sq8,
    VectorType::Sq4,
    VectorType::Sq2,
];

/// The type that a list compared with a vector of type `t` is rounded to.
pub fn rounding(t: VectorType) -> VectorType {
    if ROUNDINGS.contains(&t) {
        t
    } else {
        VectorType::Float32
    }
}

/// A list beside a vector whose row supplies a flag for float16.
pub const VECTOR_LIST_MIXED: &str = "humemdb_vector_list_mixed";

/// A value that a sum or an average reads from a column of numbers: it passes when it is a number
/// or null, and raises Neo4j's `TypeError` when SQLite holds text or bytes there (#316).
pub const NUMBER_ONLY: &str = "humemdb_number_only";

/// `=` of two lists or two maps, as JSON text: Cypher's equality of each element, with its three
/// values. A number equals a number of another form (`1` and `1.0`), a null element makes the
/// answer null unless another element already differs, and lists of other lengths, or maps of
/// other keys, differ (#821).
pub const JSON_EQUAL: &str = "humemdb_json_equal";
/// `IN` over JSON values. A null third argument means the list has its own JSON
/// types. A written list passes chunks of SQL values and either 1 or chunks of
/// untyped candidates to compare by their exact SQL values.
pub const JSON_IN: &str = "humemdb_json_in";
/// The decoded and raw subject, the JSON candidate count, JSON candidates, then SQL candidates.
pub const JSON_IN_VALUES: &str = "humemdb_json_in_values";
/// Preserve SQL text (including JSON subtypes) and blobs inside a written list.
pub const JSON_IN_ITEM: &str = "humemdb_json_item";

/// The number of characters of a text, a NUL character counted (SQLite's `length()` stops at one).
pub const TEXT_LENGTH: &str = "humemdb_text_length";
/// `toInteger()` of a value of unknown type or of a string, as Neo4j reads it.
pub const TO_INTEGER: &str = "humemdb_to_integer";
/// `toFloat()` of a value of unknown type or of a string, as Neo4j reads it.
pub const TO_FLOAT: &str = "humemdb_to_float";
/// The fix of a text that Neo4j reads as a number by a rule that this version does not copy.
pub const TEXT_NUMBER_FIX: &str = "this text has underscores, digits of another script, or an 0o prefix, which Neo4j reads as a number: strip them in the host, or store the number";
/// The fix of a `toFloat()` of a text that reads as NaN or an infinity.
pub const TEXT_NON_FINITE_FIX: &str = "test for the string in Cypher or in the host: Cypher reads it as NaN or Infinity, and SQLite cannot hold NaN, nor its JSON functions Infinity";

/// Raises Neo4j's `TypeError` with the message it is given: the branch of a value that carries its
/// JSON type and is not of the type its operator takes (#821).
pub const TYPE_FAIL: &str = "humemdb_type_fail";
/// The JSON text of a value that a key is read from: a map or null, else Neo4j's `TypeError`. The
/// second argument is the key.
pub const MAP_ONLY: &str = "humemdb_map_only";

/// The first argument as it is, and Neo4j's `TypeError` with the message of the second where it is
/// the JSON text of a node or a relationship. A third argument of null keeps the value: `+` gives
/// null beside a null.
pub const NOT_ENTITY: &str = "humemdb_not_entity";

fn is_entity(text: &str) -> bool {
    text.starts_with('{')
        && matches!(json::parse(text), Ok(json::Value::Map(m))
            if m.contains_key(crate::LABELS_KEY) || m.contains_key(crate::TYPE_KEY))
}

/// Refuses, with the fix it is given, a value that SQLite cannot convert as Cypher does (#821).
pub const REFUSE_SCALAR: &str = "humemdb_refuse_scalar";

/// The function `name` of [`FUNCTIONS`], with null where it raises.
fn or_null(name: &str, args: &[Arg<'_>]) -> Result<Out, Raised> {
    let f = FUNCTIONS.iter().find(|f| f.name == name);
    Ok(f.and_then(|f| (f.call)(args).ok()).unwrap_or(Out::Null))
}

/// The text of a date or datetime, or `None` for null.
fn temporal<'a>(a: Arg<'a>) -> Result<Option<&'a str>, Raised> {
    match a {
        Arg::Null => Ok(None),
        Arg::Text(t) => Ok(Some(t)),
        _ => Err(type_error(NOT_TEMPORAL)),
    }
}

const NOT_TEMPORAL: &str = "date maths takes a date, a datetime, or a local datetime, stored in its standard form, such as 2026-01-31T09:30:00+00:00";

fn shift(a: &[Arg<'_>]) -> Result<Out, Raised> {
    let mut parts = [0i64; 9];
    let mut any = false;
    for (part, value) in parts.iter_mut().zip(&a[2..]) {
        match value {
            // Neo4j leaves a null unit of a duration out, and wants one that is not
            Arg::Null => {}
            Arg::Integer(i) => {
                *part = *i;
                any = true;
            }
            _ => return Err(type_error("a unit of a duration takes a whole number")),
        }
    }
    if !any {
        return Err(Raised {
            code: ARGUMENT_ERROR,
            message: "a duration takes at least one unit that is not null".into(),
        });
    }
    let Some(text) = temporal(a[0])? else {
        return Ok(Out::Null);
    };
    let subtract = a[1] == Arg::Integer(-1);
    let by = crate::temporal::amount(parts).ok_or_else(overflow)?;
    match crate::temporal::shift(text, by, subtract) {
        Some(Ok(t)) => Ok(Out::Text(t)),
        Some(Err(_)) => Err(Raised {
            code: ARITHMETIC_ERROR,
            message: "a date outside the years 0000 to 9999".into(),
        }),
        None => Err(type_error(NOT_TEMPORAL)),
    }
}

fn duration_part(a: &[Arg<'_>]) -> Result<Out, Raised> {
    let (x, y) = (temporal(a[1])?, temporal(a[2])?);
    let (Some(x), Some(y)) = (x, y) else {
        return Ok(Out::Null);
    };
    let (Arg::Text(measure), Arg::Text(part)) = (a[0], a[3]) else {
        return Err(type_error(NOT_TEMPORAL));
    };
    let amount = crate::temporal::Measure::named(measure)
        .and_then(|m| crate::temporal::between(m, x, y))
        .ok_or_else(|| type_error(NOT_TEMPORAL))?;
    crate::temporal::duration_part(amount, part)
        .map(Out::Integer)
        .ok_or_else(overflow)
}

fn from_epoch(a: &[Arg<'_>]) -> Result<Out, Raised> {
    let (Arg::Integer(n), Arg::Integer(unit)) = (a[0], a[1]) else {
        // Neo4j raises for a null here too
        return Err(match a[0] {
            Arg::Null => Raised {
                code: ARGUMENT_ERROR,
                message: "datetime() takes an integer of epochMillis or epochSeconds, not null"
                    .into(),
            },
            _ => type_error("datetime() takes an integer of epochMillis or epochSeconds"),
        });
    };
    n.checked_mul(unit)
        .and_then(crate::temporal::now_text)
        .map(Out::Text)
        .ok_or_else(|| Raised {
            code: ARITHMETIC_ERROR,
            message: "a date outside the years 0000 to 9999".into(),
        })
}

fn date_part(a: &[Arg<'_>]) -> Result<Out, Raised> {
    let (Some(text), Arg::Text(part)) = (temporal(a[0])?, a[1]) else {
        return Ok(Out::Null);
    };
    use crate::temporal::Form;
    let to = match part {
        "date" => Form::Date,
        "datetime" => Form::DateTime,
        "localdatetime" => Form::LocalDateTime,
        _ => {
            return crate::temporal::date_part(text, part)
                .map(Out::Integer)
                .ok_or_else(|| type_error(NOT_TEMPORAL));
        }
    };
    // a date by its row, where another row holds a datetime
    if to != Form::Date && text.len() == 10 {
        return Err(type_error(
            "datetime() and localdatetime() take a value with a time of day, not a date",
        ));
    }
    crate::temporal::convert(text, to)
        .map(Out::Text)
        .ok_or_else(|| type_error(NOT_TEMPORAL))
}

/// A decoded second argument of [`JSON_IN`]. SQLite can retain it for the
/// current statement while the argument stays constant.
pub struct JsonInList {
    written: bool,
    items: Vec<json::Value>,
}

impl JsonInList {
    /// A malformed or unusual value falls back to the ordinary
    /// short-circuiting comparison.
    pub fn prepare(list: &str, written: bool) -> Option<Self> {
        let json::Value::List(mut items) = json::parse(list).ok()? else {
            return None;
        };
        if written {
            let mut values = Vec::new();
            for item in items {
                let json::Value::List(chunk) = item else {
                    return None;
                };
                for y in chunk {
                    values.push(json::unpack(y, true).ok()?);
                }
            }
            items = values;
        }
        Some(Self { written, items })
    }

    /// An argument can keep its bytes while a direct SQL caller switches
    /// between the written and bound encodings. Only reuse the same format.
    pub fn matches_encoding(&self, written: bool) -> bool {
        self.written == written
    }

    /// Compare a subject against this list. Mixed SQL and JSON lists have
    /// an additional argument and use the ordinary function instead.
    pub fn contains(&self, subject: Arg<'_>) -> Result<Out, Raised> {
        let x = json_subject(subject)?;
        let mut found = Some(false);
        for item in &self.items {
            match json::equal(&x, item).map_err(refused)? {
                Some(true) => return Ok(Out::Integer(1)),
                None => found = None,
                Some(false) => {}
            }
        }
        Ok(found.map_or(Out::Null, |v| Out::Integer(v.into())))
    }
}

fn json_subject(a: Arg<'_>) -> Result<json::Value, Raised> {
    match a {
        Arg::Blob(b) => Ok(json::Value::Blob(b.to_vec())),
        Arg::InvalidText(b) => Ok(json::Value::InvalidText(b.to_vec())),
        Arg::Text(t) => json::candidate(t).map_err(refused),
        other => json::side(other),
    }
}

/// `apoc.map.removeKeys()`, as the other functions of APOC that are built: one argument, the
/// JSON array of the arguments.
pub const REMOVE_KEYS: &str = "humemdb_remove_keys";
/// `apoc.map.clean()`.
pub const MAP_CLEAN: &str = "humemdb_map_clean";
/// `apoc.coll.toSet()`.
pub const TO_SET: &str = "humemdb_to_set";
/// `apoc.coll.flatten()`.
pub const FLATTEN: &str = "humemdb_flatten";

/// Every function the SQL of a program may call.
pub const FUNCTIONS: &[Function] = &[
    Function {
        name: REMOVE_KEYS,
        arity: 1,
        call: |a| apoc::remove_keys(a[0]),
    },
    Function {
        name: MAP_CLEAN,
        arity: 1,
        call: |a| apoc::clean(a[0]),
    },
    Function {
        name: TO_SET,
        arity: 1,
        call: |a| apoc::to_set(a[0]),
    },
    Function {
        name: FLATTEN,
        arity: 1,
        call: |a| apoc::flatten(a[0]),
    },
    Function {
        name: LOWER,
        arity: 1,
        call: |a| Ok(text(a[0], str::to_lowercase)),
    },
    Function {
        name: UPPER,
        arity: 1,
        call: |a| Ok(text(a[0], str::to_uppercase)),
    },
    Function {
        name: TEXT,
        arity: 1,
        call: |a| Ok(to_text(a[0])),
    },
    Function {
        name: MOD,
        arity: 2,
        call: |a| modulo(a[0], a[1]),
    },
    Function {
        name: VECTOR_COSINE,
        arity: 2,
        call: |a| similarity("cosine", a[0], a[1]),
    },
    Function {
        name: VECTOR_EUCLIDEAN,
        arity: 2,
        call: |a| similarity("euclidean", a[0], a[1]),
    },
    Function {
        name: VECTOR_BLOB,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Float32),
    },
    Function {
        name: VECTOR_BLOB16,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Float16),
    },
    Function {
        name: VECTOR_BLOB_INT8,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Int8),
    },
    Function {
        name: VECTOR_BLOB_UINT8,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Uint8),
    },
    Function {
        name: VECTOR_BLOB_BIT,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Bit),
    },
    Function {
        name: VECTOR_BLOB_SQ8,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Sq8),
    },
    Function {
        name: VECTOR_BLOB_SQ4,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Sq4),
    },
    Function {
        name: VECTOR_BLOB_SQ2,
        arity: 2,
        call: |a| vector_blob(a[0], a[1], VectorType::Sq2),
    },
    Function {
        name: BYTES_BLOB,
        arity: 1,
        call: |a| bytes_blob(a[0]),
    },
    Function {
        name: VECTOR_READABLE,
        arity: 1,
        call: |a| {
            let valid = match a[0] {
                Arg::Null | Arg::Blob([]) => true,
                Arg::Blob(b) => VectorType::of(b).is_some(),
                _ => false,
            };
            Ok(Out::Integer(valid.into()))
        },
    },
    Function {
        name: VECTOR_TEXT,
        arity: 1,
        call: |a| {
            match a[0] {
            Arg::Blob([]) => Ok(Out::Text("[]".into())),
            Arg::Blob(b) => match form::decode(b) {
                Some(v) => Ok(Out::Text(list_text(&v))),
                None => Err(Raised {
                    code: ARGUMENT_ERROR,
                    message: format!("{}, and this one of {} bytes is neither: rewrite the value as a list of numbers", form::FORMS, b.len()),
                }),
            },
            Arg::Null => Ok(Out::Null),
            _ => Err(Raised {
                code: ARGUMENT_ERROR,
                message: "a vector column holds a float32 blob: write it as a list in Cypher, or bind a blob or call vector_from_json('[...]') in SQL".into(),
            }),
        }
        },
    },
    Function {
        name: VECTOR_LIST,
        arity: 1,
        call: |a| Ok(vector_list(a[0], VectorType::Float32)),
    },
    Function {
        name: VECTOR_LIST16,
        arity: 1,
        call: |a| Ok(vector_list(a[0], VectorType::Float16)),
    },
    Function {
        name: VECTOR_LIST_SQ8,
        arity: 1,
        call: |a| Ok(vector_list(a[0], VectorType::Sq8)),
    },
    Function {
        name: VECTOR_LIST_SQ4,
        arity: 1,
        call: |a| Ok(vector_list(a[0], VectorType::Sq4)),
    },
    Function {
        name: VECTOR_LIST_SQ2,
        arity: 1,
        call: |a| Ok(vector_list(a[0], VectorType::Sq2)),
    },
    Function {
        name: VECTOR_LIST_MIXED,
        arity: 2,
        call: |a| {
            let t = match a[1] {
                Arg::Integer(i) => usize::try_from(i).ok().and_then(|i| ROUNDINGS.get(i)),
                _ => None,
            };
            Ok(vector_list(a[0], t.copied().unwrap_or_default()))
        },
    },
    Function {
        name: JSON_EQUAL,
        arity: 2,
        call: |a| {
            let (x, y) = (json::side(a[0])?, json::side(a[1])?);
            Ok(json::equal(&x, &y)
                .map_err(refused)?
                .map_or(Out::Null, |v| Out::Integer(v.into())))
        },
    },
    Function {
        name: JSON_IN_ITEM,
        arity: 1,
        call: |a| {
            Ok(match a[0] {
                Arg::Text(t) => Out::Text(format!("t{t}")),
                Arg::InvalidText(b) | Arg::Blob(b) => {
                    let mut text = String::new();
                    text.push(if matches!(a[0], Arg::Blob(_)) {
                        'b'
                    } else {
                        'o'
                    });
                    text.extend(b.iter().copied().map(char::from));
                    Out::Text(text)
                }
                other => other.into(),
            })
        },
    },
    Function {
        name: JSON_IN_VALUES,
        arity: 0,
        call: |a| {
            let [first, raw, Arg::Integer(count), rest @ ..] = a else {
                return Ok(Out::Null);
            };
            let Some((items, plain)) = usize::try_from(*count)
                .ok()
                .and_then(|n| rest.split_at_checked(n))
            else {
                return Ok(Out::Null);
            };
            let x = json_subject(*first)?;
            let mut answer = Out::Integer(0);
            for item in items {
                match json::equal(&x, &json_subject(*item)?).map_err(refused)? {
                    Some(true) => return Ok(Out::Integer(1)),
                    None => answer = Out::Null,
                    Some(false) => {}
                }
            }
            if !plain.is_empty() {
                let sql = |v| match v {
                    Arg::Text(t) => Ok(json::Value::Text(t.to_owned())),
                    _ => json_subject(v),
                };
                let raw = sql(if *raw == Arg::Null { *first } else { *raw })?;
                for item in plain {
                    match json::equal(&raw, &sql(*item)?).map_err(refused)? {
                        Some(true) => return Ok(Out::Integer(1)),
                        None => answer = Out::Null,
                        Some(false) => {}
                    }
                }
            }
            Ok(answer)
        },
    },
    Function {
        name: JSON_IN,
        arity: 3,
        call: |a| {
            let written = !matches!(a[2], Arg::Null);
            let mut plain_subject = None;
            let x = match a[0] {
                Arg::Text(t) if matches!(a[2], Arg::Text(_)) => {
                    let (value, raw) = json::mixed_subject(t).map_err(refused)?;
                    plain_subject = Some(raw);
                    value
                }
                other => json_subject(other)?,
            };
            let list = match a[1] {
                Arg::Text(t) => t.as_bytes(),
                Arg::InvalidText(bytes) if !written => bytes,
                _ => return Ok(Out::Null),
            };
            let mut found = json::member(&x, list, written, true).map_err(refused)?;
            if let Arg::Text(plain) = a[2]
                && found != Some(true)
            {
                let other = json::member(
                    plain_subject.as_ref().unwrap_or(&x),
                    plain.as_bytes(),
                    true,
                    false,
                )
                .map_err(refused)?;
                if other != Some(false) {
                    found = other;
                }
            }
            Ok(found.map_or(Out::Null, |v| Out::Integer(v.into())))
        },
    },
    Function {
        name: TO_INTEGER,
        arity: 1,
        call: |a| match a[0] {
            Arg::Null => Ok(Out::Null),
            Arg::Integer(i) => Ok(Out::Integer(i)),
            // a real is cut towards zero and stays inside the integers, as Neo4j gives
            Arg::Real(f) => Ok(Out::Integer(f as i64)),
            Arg::Text(t) => Ok(text_to_integer(t)?.map_or(Out::Null, Out::Integer)),
            Arg::Blob(_) | Arg::InvalidText(_) => Err(type_error(
                "toInteger() takes a number, a boolean, or a string",
            )),
        },
    },
    Function {
        name: TO_FLOAT,
        arity: 1,
        call: |a| match a[0] {
            Arg::Null => Ok(Out::Null),
            Arg::Integer(i) => Ok(Out::Real(i as f64)),
            Arg::Real(f) => Ok(Out::Real(f)),
            Arg::Text(t) => Ok(text_to_float(t)?.map_or(Out::Null, Out::Real)),
            Arg::Blob(_) | Arg::InvalidText(_) => {
                Err(type_error("toFloat() takes a number or a string"))
            }
        },
    },
    Function {
        name: TEXT_LENGTH,
        arity: 1,
        call: |a| match a[0] {
            Arg::Null => Ok(Out::Null),
            Arg::Text(t) => Ok(Out::Integer(t.chars().count() as i64)),
            other => Ok(other.into()),
        },
    },
    Function {
        name: TYPE_FAIL,
        arity: 1,
        call: |a| match a[0] {
            Arg::Text(m) => Err(type_error(m)),
            _ => Err(type_error("a value of the wrong type")),
        },
    },
    Function {
        name: NOT_ENTITY,
        arity: 3,
        call: |a| match (a[0], a[1], a[2]) {
            (Arg::Text(t), Arg::Text(m), other) if !matches!(other, Arg::Null) && is_entity(t) => {
                Err(type_error(m))
            }
            (value, ..) => Ok(value.into()),
        },
    },
    Function {
        name: MAP_ONLY,
        arity: 2,
        call: |a| match (a[0], a[1]) {
            (Arg::Null | Arg::Text("null"), _) => Ok(Out::Null),
            (Arg::Text(json), _) if json.starts_with('{') => Ok(Out::Text(json.into())),
            (value, Arg::Text(key)) => {
                let found = match value {
                    Arg::Text(t) if t.starts_with('"') => "String",
                    Arg::Text(t) if t.starts_with('[') => "List",
                    Arg::Text("true" | "false") => "Boolean",
                    Arg::Text(t) if t.contains(['.', 'e', 'E']) => "Float",
                    _ => "Integer",
                };
                Err(type_error(&format!(
                    "InvalidArgumentType: property `{key}` of a {found}"
                )))
            }
            _ => Err(type_error(
                "InvalidArgumentType: a key of a value that is no map",
            )),
        },
    },
    Function {
        name: REFUSE_SCALAR,
        arity: 1,
        call: |a| match a[0] {
            Arg::Text(m) => Err(refused(m)),
            _ => Err(refused("convert the value in the host")),
        },
    },
    Function {
        name: NUMBER_ONLY,
        arity: 1,
        call: |a| match a[0] {
            Arg::Null | Arg::Integer(_) | Arg::Real(_) => Ok(a[0].into()),
            _ => Err(type_error(
                "sum() and avg() take numbers, and this column holds a value that is not one: correct the value in the table",
            )),
        },
    },
    Function {
        name: DIV,
        arity: 2,
        call: |a| divide(a[0], a[1]),
    },
    Function {
        name: SUM_NAN,
        arity: 1,
        call: |a| match a[0] {
            Arg::Integer(0) => Ok(Out::Null),
            _ => Err(refused(NAN_FIX)),
        },
    },
    Function {
        name: AVG,
        arity: 2,
        call: |a| match (a[0], a[1]) {
            (Arg::Null, Arg::Integer(0)) => Ok(Out::Null),
            (Arg::Null, _) => Err(refused(NAN_FIX)),
            (Arg::Real(f), _) if !f.is_finite() => Err(refused(AVG_FIX)),
            (mean, _) => Ok(mean.into()),
        },
    },
    Function {
        name: ADD,
        arity: 2,
        call: |a| match (a[0], a[1]) {
            // a string and a number or string join, as in Neo4j
            (Arg::Text(_), Arg::Null) | (Arg::Null, Arg::Text(_)) => Ok(Out::Null),
            (x @ Arg::Text(_), y) | (x, y @ Arg::Text(_)) => match (to_text(x), to_text(y)) {
                (Out::Text(x), Out::Text(y)) => Ok(Out::Text(x + &y)),
                _ => Err(type_error("+ takes numbers or strings")),
            },
            (x, y) => arith(x, y, i64::checked_add, |x, y| x + y),
        },
    },
    Function {
        name: SUB,
        arity: 2,
        call: |a| arith(a[0], a[1], i64::checked_sub, |x, y| x - y),
    },
    Function {
        name: MUL,
        arity: 2,
        call: |a| arith(a[0], a[1], i64::checked_mul, |x, y| x * y),
    },
    Function {
        name: POW,
        arity: 2,
        call: |a| match (a[0], a[1]) {
            (Arg::Null, _) => Ok(Out::Null),
            (x @ (Arg::Integer(_) | Arg::Real(_)), Arg::Integer(n @ 1..=16)) => {
                let x = match x {
                    Arg::Integer(i) => i as f64,
                    Arg::Real(f) => f,
                    _ => unreachable!(),
                };
                // the same products, in the same order, as `x * x * x`: the float that comes
                // out is the one that a chain of `*` gives, an infinity where it overflows
                Ok(Out::Real((1..n).fold(x, |acc, _| acc * x)))
            }
            (Arg::Integer(_) | Arg::Real(_), _) => Err(refused(POW_FIX)),
            _ => Err(type_error("^ takes numbers")),
        },
    },
    Function {
        name: SAME_ENDS,
        arity: 1,
        call: |a| {
            match a[0] {
            Arg::Integer(0) | Arg::Null => Ok(Out::Integer(1)),
            _ => Err(Raised {
                code: EXECUTION_FAILED,
                message: "The shortest path algorithm does not work when the start and end nodes are the same: start the lower bound at 0, as in shortestPath((a)-[*0..8]->(b)), to get a path of length 0 for them".into(),
            }),
        }
        },
    },
    Function {
        name: NEG,
        arity: 1,
        call: |a| match a[0] {
            Arg::Null => Ok(Out::Null),
            Arg::Integer(i) => i.checked_neg().map(Out::Integer).ok_or_else(overflow),
            Arg::Real(f) => Ok(Out::Real(-f)),
            _ => Err(type_error("unary minus takes a number")),
        },
    },
    Function {
        name: TRY_ADD,
        arity: 2,
        call: |a| or_null(ADD, a),
    },
    Function {
        name: TRY_SUB,
        arity: 2,
        call: |a| or_null(SUB, a),
    },
    Function {
        name: TRY_MUL,
        arity: 2,
        call: |a| or_null(MUL, a),
    },
    Function {
        name: TRY_DIV,
        arity: 2,
        call: |a| or_null(DIV, a),
    },
    Function {
        name: TRY_POW,
        arity: 2,
        call: |a| or_null(POW, a),
    },
    Function {
        name: TRY_MOD,
        arity: 2,
        call: |a| or_null(MOD, a),
    },
    Function {
        name: TRY_NEG,
        arity: 1,
        call: |a| or_null(NEG, a),
    },
    Function {
        name: SHIFT,
        arity: 11,
        call: shift,
    },
    Function {
        name: DURATION_PART,
        arity: 4,
        call: duration_part,
    },
    Function {
        name: FROM_EPOCH,
        arity: 2,
        call: from_epoch,
    },
    Function {
        name: DATE_PART,
        arity: 2,
        call: date_part,
    },
];

/// Integer arithmetic that raises on overflow, as Java's `Math.addExact` and the like do for
/// Neo4j, and float arithmetic where one side is a float.
fn arith(
    a: Arg<'_>,
    b: Arg<'_>,
    int: fn(i64, i64) -> Option<i64>,
    float: fn(f64, f64) -> f64,
) -> Result<Out, Raised> {
    let num = |x: Arg<'_>| match x {
        Arg::Integer(i) => Some(i as f64),
        Arg::Real(f) => Some(f),
        _ => None,
    };
    Ok(match (a, b) {
        (Arg::Null, _) | (_, Arg::Null) => Out::Null,
        (Arg::Integer(x), Arg::Integer(y)) => Out::Integer(int(x, y).ok_or_else(overflow)?),
        (x, y) => match (num(x), num(y)) {
            (Some(x), Some(y)) => real(float(x, y))?,
            _ => return Err(type_error("arithmetic takes numbers")),
        },
    })
}

/// A float result, which is refused when it is NaN: SQLite would store it as null.
fn real(f: f64) -> Result<Out, Raised> {
    if f.is_nan() {
        return Err(refused(NAN_FIX));
    }
    Ok(Out::Real(f))
}

fn refused(fix: &str) -> Raised {
    Raised {
        code: SCALAR_REFUSED,
        message: fix.into(),
    }
}

/// What `s` holds as a decimal number, written as Java reads one: an optional sign, digits with an
/// optional point (`1.`, `.5`), and an optional exponent. `(integer part, fraction, exponent)`.
fn decimal(s: &str) -> Option<(&str, &str, bool)> {
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (mantissa, exp) = match body.find(['e', 'E']) {
        Some(at) => {
            let exp = &body[at + 1..];
            let digits = exp.strip_prefix(['+', '-']).unwrap_or(exp);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (&body[..at], true)
        }
        None => (body, false),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    (digits(whole) && digits(fraction) && !(whole.is_empty() && fraction.is_empty()))
        .then_some((whole, fraction, exp))
}

/// A text with parts that Neo4j reads as a number and this version does not copy: a digit of
/// another script, underscores between digits, an octal `0o` prefix. `number` is the answer that the
/// plain rules give for the text without them.
fn exotic(t: &str, number: impl Fn(&str) -> bool) -> Result<(), Raised> {
    let unsigned = t.strip_prefix(['+', '-']).unwrap_or(t);
    let octal = unsigned
        .strip_prefix("0o")
        .or_else(|| unsigned.strip_prefix("0O"))
        .is_some_and(|d| !d.is_empty() && d.bytes().all(|b| (b'0'..=b'7').contains(&b)));
    let script = t.chars().any(|c| !c.is_ascii() && c.is_numeric());
    let plain = t.replace('_', "");
    let underscores = t.contains('_') && number(&plain);
    if octal || script || underscores {
        return Err(refused(TEXT_NUMBER_FIX));
    }
    Ok(())
}

/// `toInteger()` of a text as Neo4j reads it (recorded against Neo4j 2026.10.2): white space is
/// cut off, `0x1A` and `-0x1A` are hexadecimal, `+5`, `01`, `1.`, `.5`, and `1e3` are numbers, a
/// fraction is cut off, and a text that is no number gives null. A number outside the integers
/// raises `TypeError`, as in Neo4j. `Err` is also a text that this version does not read
/// ([`TEXT_NUMBER_FIX`]).
pub fn text_to_integer(text: &str) -> Result<Option<i64>, Raised> {
    let t = text.trim();
    let hex = |t: &str| {
        let (sign, digits) = t.strip_prefix('-').map_or(("", t), |d| ("-", d));
        digits
            .strip_prefix("0x")
            .filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(|d| i64::from_str_radix(&format!("{sign}{d}"), 16).ok())
    };
    let plain = |t: &str| -> Result<Option<i64>, Raised> {
        if let Some(h) = hex(t) {
            return Ok(h);
        }
        let too_large = || type_error(&format!("integer, {t}, is too large"));
        let Some((whole, fraction, exp)) = decimal(t) else {
            return Ok(None);
        };
        // a whole number is exact; a fraction of zeros only is the whole number as well
        if !exp && fraction.bytes().all(|b| b == b'0') {
            let sign = if t.starts_with('-') { "-" } else { "" };
            let digits = if whole.is_empty() { "0" } else { whole };
            return format!("{sign}{digits}")
                .parse::<i64>()
                .map(Some)
                .map_err(|_| too_large());
        }
        let f: f64 = t.parse().map_err(|_| too_large())?;
        if !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f.trunc()) {
            return Err(too_large());
        }
        Ok(Some(f as i64))
    };
    let answer = plain(t)?;
    exotic(t, |p| plain(p).is_ok_and(|a| a.is_some()))?;
    Ok(answer)
}

/// `toFloat()` of a text as Neo4j reads it: as [`text_to_integer`], and a trailing `d` or `f`
/// (Java's suffixes) is allowed. `NaN`, an infinity, and a number too large for a float are
/// refused ([`TEXT_NON_FINITE_FIX`]), since SQLite cannot hold them.
pub fn text_to_float(text: &str) -> Result<Option<f64>, Raised> {
    let t = text.trim();
    let plain = |t: &str| -> Result<Option<f64>, Raised> {
        if matches!(t.strip_prefix(['+', '-']).unwrap_or(t), "NaN" | "Infinity") {
            return Err(refused(TEXT_NON_FINITE_FIX));
        }
        if let Some(h) = t
            .strip_prefix('-')
            .map_or(("", t), |d| ("-", d))
            .1
            .strip_prefix("0x")
            .filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            let sign = if t.starts_with('-') { "-" } else { "" };
            return Ok(i64::from_str_radix(&format!("{sign}{h}"), 16)
                .ok()
                .map(|i| i as f64));
        }
        let number = t.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(t);
        if decimal(number).is_none() {
            return Ok(None);
        }
        let f: f64 = number.parse().map_err(|_| refused(TEXT_NON_FINITE_FIX))?;
        if f.is_infinite() {
            return Err(refused(TEXT_NON_FINITE_FIX));
        }
        Ok(Some(f))
    };
    let answer = plain(t)?;
    exotic(t, |p| plain(p).is_ok_and(|a| a.is_some()))?;
    Ok(answer)
}

/// `/` as Neo4j computes it: an integer divisor of zero raises, whatever the dividend, two
/// integers give an integer, and a float divisor of zero gives an infinity, or NaN for a dividend
/// of zero.
/// `vector.similarity.cosine()` and `.euclidean()`: the score that a Neo4j vector index gives
/// (`(1 + cos) / 2`, and `1 / (1 + d^2)`), from two lists of numbers given as JSON text. The
/// elements are read as 32-bit floats, as a vector index reads them and as Neo4j's vectors are, and the
/// result is a 32-bit float widened to a double. Null in either argument gives null; a list that
/// is empty, holds a value that is not a number, or (for cosine) has no length is not a valid
/// vector; two vectors of different dimensions are an error, as in Neo4j.
fn similarity(kind: &str, a: Arg<'_>, b: Arg<'_>) -> Result<Out, Raised> {
    let (a, b) = match (a, b) {
        (Arg::Null, _) | (_, Arg::Null) => return Ok(Out::Null),
        (Arg::Text(_) | Arg::Blob(_), Arg::Text(_) | Arg::Blob(_)) => (a, b),
        _ => {
            return Err(type_error(&format!(
                "vector.similarity.{kind}() takes two lists of numbers"
            )));
        }
    };
    let invalid = |which: &str| Raised {
        code: ARGUMENT_ERROR,
        message: format!(
            "Invalid input for 'vector.similarity.{kind}()': Argument {which} is not a valid vector for this similarity function."
        ),
    };
    let cosine = kind == "cosine";
    let x = elements(a, cosine).ok_or_else(|| invalid("a"))?;
    let y = elements(b, cosine).ok_or_else(|| invalid("b"))?;
    if x.len() != y.len() {
        return Err(Raised {
            code: ARGUMENT_ERROR,
            message: format!(
                "Invalid input for 'vector.similarity.{kind}()': The supplied vectors do not have the same number of dimensions."
            ),
        });
    }
    let score = if cosine {
        let dot: f64 = x.iter().zip(&y).map(|(p, q)| p * q).sum();
        let (nx, ny): (f64, f64) = (x.iter().map(|p| p * p).sum(), y.iter().map(|q| q * q).sum());
        (1.0 + dot / (nx * ny).sqrt()) / 2.0
    } else {
        let d: f64 = x.iter().zip(&y).map(|(p, q)| (p - q) * (p - q)).sum();
        1.0 / (1.0 + d)
    };
    Ok(Out::Real(f64::from(score as f32)))
}

/// The elements of a vector column's value: a vector blob, or a JSON list.
fn elements(a: Arg<'_>, not_zero: bool) -> Option<Vec<f64>> {
    match a {
        Arg::Blob(b) => {
            let out: Vec<f64> = form::decode(b)?.into_iter().map(f64::from).collect();
            let ok = out.iter().all(|n| n.is_finite());
            (ok && !(not_zero && out.iter().all(|n| *n == 0.0))).then_some(out)
        }
        Arg::Text(t) => vector(t, not_zero),
        _ => None,
    }
}

/// A list as a column of vectors of type `t` reads it, and so is each list in a list, for `IN`; one that the column cannot hold
/// equals none of them, and stays as it is.
fn vector_list(a: Arg<'_>, t: VectorType) -> Out {
    let read = |list: &str| {
        let v = form::decode(&t.encode(&narrow(&vector(list, false)?)).ok()?)?;
        Some(list_text(&v))
    };
    let Arg::Text(text) = a else {
        return Out::from(a);
    };
    if let Some(v) = read(text) {
        return Out::Text(v);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(['[', '"']) {
        let (before, from) = rest.split_at(at);
        out.push_str(before);
        // a string is passed over, whatever it holds; a list ends where no other one starts in it
        let end = if from.starts_with('"') {
            let mut escaped = false;
            let close = from.char_indices().skip(1).find(|&(_, c)| {
                let closes = c == '"' && !escaped;
                escaped = c == '\\' && !escaped;
                closes
            });
            close.map_or(from.len(), |(i, _)| i + 1)
        } else {
            let next = from
                .char_indices()
                .skip(1)
                .find(|(_, c)| "[]\"".contains(*c));
            next.filter(|(_, c)| *c == ']').map_or(1, |(i, _)| i + 1)
        };
        let (part, after) = from.split_at(end);
        match read(part) {
            Some(v) => out.push_str(&v),
            None => out.push_str(part),
        }
        rest = after;
    }
    out.push_str(rest);
    Out::Text(out)
}

fn narrow(x: &[f64]) -> Vec<f32> {
    x.iter().map(|n| *n as f32).collect()
}

/// The JSON list of some 32-bit floats, each as Rust prints it (`1.0`).
fn list_text(fs: &[f32]) -> String {
    let items: Vec<String> = fs.iter().map(|f| format!("{f:?}")).collect();
    format!("[{}]", items.join(","))
}

fn bytes_blob(a: Arg<'_>) -> Result<Out, Raised> {
    let bytes = match a {
        Arg::Null => return Ok(Out::Null),
        Arg::Text(t) => t
            .strip_prefix('[')
            .and_then(|t| t.strip_suffix(']'))
            .and_then(|t| {
                t.split(',')
                    .filter(|n| !n.is_empty())
                    .map(|n| n.parse::<u8>().ok())
                    .collect::<Option<Vec<u8>>>()
            }),
        _ => None,
    };
    bytes.map(Out::Blob).ok_or_else(|| Raised {
        code: ARGUMENT_ERROR,
        message: "a bytes property takes bytes: pass bytes".into(),
    })
}

/// The stored form of a list written to a vector column: a blob of `dimensions` numbers of type `t`.
/// A value that is not a list of that length of finite numbers is
/// refused with the fix.
fn vector_blob(a: Arg<'_>, dimensions: Arg<'_>, t: VectorType) -> Result<Out, Raised> {
    let refuse = |why: String| Raised {
        code: ARGUMENT_ERROR,
        message: format!("{why}: pass a list of the declared number of finite numbers"),
    };
    // an index with no declared dimensions takes any length
    let d = match dimensions {
        Arg::Integer(d) => Some(d),
        _ => None,
    };
    let encoded = |x: Result<Vec<u8>, form::Unheld>| {
        x.map(Out::Blob).map_err(|e| Raised {
            code: ARGUMENT_ERROR,
            message: e.to_string(),
        })
    };
    let text = match a {
        Arg::Null => return Ok(Out::Null),
        Arg::Blob(b) => {
            // as a parameter gives it: float32, as a rule, whatever the column holds
            let right = form::decode(b).filter(|v| {
                d.is_none_or(|d| v.len() as i64 == d) && v.iter().all(|x| x.is_finite())
            });
            let Some(v) = right else {
                return Err(refuse(format!(
                    "a vector column takes {} bytes of finite 32-bit floats, and this value has {}",
                    d.map_or_else(|| "a multiple of 4".to_owned(), |d| (d * 4).to_string()),
                    b.len()
                )));
            };
            return encoded(t.encode(&v));
        }
        Arg::Text(t) => t,
        _ => return Err(refuse("a vector column takes a list of numbers".into())),
    };
    let x = numbers(text).ok_or_else(|| {
        refuse("the value is not a list of finite numbers, or it is empty".into())
    })?;
    if let Some(d) = d.filter(|d| *d != x.len() as i64) {
        return Err(refuse(format!(
            "the vector has {} elements and its index declares {d} (or vector(.., {d}, FLOAT32) does): pass a list of {d} numbers",
            x.len()
        )));
    }
    encoded(t.encode(&x))
}

/// The elements of a JSON list of numbers as 32-bit floats, widened. `None` for anything else:
/// no list, no element, a value that is not a finite number, or (`not_zero`) all zeros.
fn vector(text: &str, not_zero: bool) -> Option<Vec<f64>> {
    let mut out = numbers(text)?;
    out.iter_mut().for_each(|n| *n = f64::from(*n as f32));
    (!(not_zero && out.iter().all(|n| *n == 0.0))).then_some(out)
}

/// The numbers of a list as it is written, each finite also as a 32-bit float; `None` where the list is empty or holds anything
/// else. A column of int8, uint8, or bits looks at them before any is narrowed.
fn numbers(text: &str) -> Option<Vec<f64>> {
    let inner = text.trim().strip_prefix('[')?.strip_suffix(']')?;
    let mut out = Vec::new();
    for part in inner.split(',') {
        let n: f64 = part.trim().parse().ok()?;
        if !(n as f32).is_finite() {
            return None;
        }
        out.push(n);
    }
    (!out.is_empty()).then_some(out)
}

fn divide(a: Arg<'_>, b: Arg<'_>) -> Result<Out, Raised> {
    let num = |x: Arg<'_>| match x {
        Arg::Integer(i) => Some(i as f64),
        Arg::Real(f) => Some(f),
        _ => None,
    };
    Ok(match (a, b) {
        (Arg::Null, _) | (_, Arg::Null) => Out::Null,
        (_, Arg::Integer(0)) => return Err(by_zero()),
        // i64::MIN / -1 does not fit
        (Arg::Integer(x), Arg::Integer(y)) => Out::Integer(x.checked_div(y).ok_or_else(overflow)?),
        (x, y) => match (num(x), num(y)) {
            (Some(x), Some(y)) => real(x / y)?,
            _ => return Err(type_error("/ takes numbers")),
        },
    })
}

fn by_zero() -> Raised {
    Raised {
        code: ARITHMETIC_ERROR,
        message: "/ by zero".into(),
    }
}

fn overflow() -> Raised {
    Raised {
        code: ARITHMETIC_ERROR,
        message: "long overflow".into(),
    }
}

/// An integer and a real are equal when the real is that whole number, exactly: `2^53 + 1` is not
/// `2^53` as a real, as SQLite and Neo4j compare them.
pub fn int_equals_real(x: i64, y: f64) -> bool {
    y.fract() == 0.0
        && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&y)
        && y as i64 == x
}

mod apoc;

/// A small JSON reader for [`JSON_EQUAL`]: the values SQLite's JSON functions write.
mod json {
    use std::collections::BTreeMap;

    /// The deepest nesting that is read: SQLite's own limit for JSON (1000 levels). The reader
    /// and `equal` recurse once for each level, and a level takes less than 1 KB of stack in a
    /// debug build, so this fits the 2 MB stack of a test thread.
    pub const MAX_DEPTH: usize = 1000;

    #[derive(Debug, Clone, PartialEq)]
    pub enum Value {
        Null,
        Bool(bool),
        Int(i64),
        Real(f64),
        Text(String),
        Blob(Vec<u8>),
        Opaque(String),
        InvalidText(Vec<u8>),
        List(Vec<Value>),
        /// A map with each key once. A repeated key keeps its first value, which is what SQLite's
        /// `json_extract` reads for the same text (the other paths of a property see that value),
        /// so `=` answers for the value that `m.k` reads.
        Map(BTreeMap<String, Value>),
    }

    /// Why a text is not read: the message that the refusal gives.
    pub type Bad = &'static str;

    const SYNTAX: Bad = "compare lists and maps that are JSON text";
    const DEEP: Bad = "a list or map nested deeper than 1000 levels cannot be compared";
    const SURROGATE: Bad = "a text with a lone surrogate cannot be compared";

    /// [`parse`], with text that is not JSON as the string that it is.
    pub fn stored(text: &str) -> Result<Value, Bad> {
        match parse(text) {
            Err(SYNTAX) => Ok(Value::Text(text.to_owned())),
            read => read,
        }
    }

    pub fn parse(text: &str) -> Result<Value, Bad> {
        let mut p = Parser {
            s: text,
            b: text.as_bytes(),
            i: 0,
            lone_surrogate: false,
        };
        let v = p.value(0)?;
        p.skip();
        if p.i != p.b.len() {
            return Err(SYNTAX);
        }
        if p.lone_surrogate {
            return Err(SURROGATE);
        }
        Ok(v)
    }

    struct Parser<'a> {
        s: &'a str,
        b: &'a [u8],
        i: usize,
        // A bad escape only makes an otherwise valid document opaque.
        // Keep checking the syntax so a plain string retains its spelling.
        lone_surrogate: bool,
    }

    impl Parser<'_> {
        fn skip(&mut self) {
            while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t' | b'\n' | b'\r') {
                self.i += 1;
            }
        }

        fn eat(&mut self, c: u8) -> bool {
            self.skip();
            if self.b.get(self.i) == Some(&c) {
                self.i += 1;
                true
            } else {
                false
            }
        }

        fn word(&mut self, w: &str) -> bool {
            if self.b[self.i..].starts_with(w.as_bytes()) {
                self.i += w.len();
                true
            } else {
                false
            }
        }

        fn value(&mut self, depth: usize) -> Result<Value, Bad> {
            if depth > MAX_DEPTH {
                return Err(DEEP);
            }
            self.skip();
            match *self.b.get(self.i).ok_or(SYNTAX)? {
                b'n' if self.word("null") => Ok(Value::Null),
                b't' if self.word("true") => Ok(Value::Bool(true)),
                b'f' if self.word("false") => Ok(Value::Bool(false)),
                b'"' => self.text(depth == 0).map(Value::Text),
                b'[' => {
                    self.i += 1;
                    let mut out = Vec::new();
                    if self.eat(b']') {
                        return Ok(Value::List(out));
                    }
                    loop {
                        out.push(self.value(depth + 1)?);
                        if self.eat(b']') {
                            return Ok(Value::List(out));
                        }
                        if !self.eat(b',') {
                            return Err(SYNTAX);
                        }
                    }
                }
                b'{' => {
                    self.i += 1;
                    let mut out = BTreeMap::new();
                    if self.eat(b'}') {
                        return Ok(Value::Map(out));
                    }
                    loop {
                        self.skip();
                        let k = self.text(false)?;
                        if !self.eat(b':') {
                            return Err(SYNTAX);
                        }
                        let v = self.value(depth + 1)?;
                        out.entry(k).or_insert(v);
                        if self.eat(b'}') {
                            return Ok(Value::Map(out));
                        }
                        if !self.eat(b',') {
                            return Err(SYNTAX);
                        }
                    }
                }
                _ => self.number(depth == 0),
            }
        }

        fn number(&mut self, standalone: bool) -> Result<Value, Bad> {
            let start = self.i;
            while self.i < self.b.len() && b"+-.eE0123456789".contains(&self.b[self.i]) {
                self.i += 1;
            }
            let t = &self.s[start..self.i];
            // A standalone spelling such as 007 is plain text. Inside a
            // container keep the number spellings that = already accepts.
            if standalone {
                let unsigned = t.strip_prefix('-').unwrap_or(t);
                if !unsigned.starts_with(|c: char| c.is_ascii_digit())
                    || unsigned.starts_with('0')
                        && unsigned.as_bytes().get(1).is_some_and(u8::is_ascii_digit)
                    || unsigned.split_once('.').is_some_and(|(_, digits)| {
                        !digits.starts_with(|c: char| c.is_ascii_digit())
                    })
                {
                    return Err(SYNTAX);
                }
            }
            match t.parse::<i64>() {
                Ok(i) => Ok(Value::Int(i)),
                Err(_) => t.parse::<f64>().map(Value::Real).map_err(|_| SYNTAX),
            }
        }

        fn hex4(&mut self) -> Result<u32, Bad> {
            let h = self.s.get(self.i..self.i + 4).ok_or(SYNTAX)?;
            if !h.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(SYNTAX);
            }
            self.i += 4;
            u32::from_str_radix(h, 16).map_err(|_| SYNTAX)
        }

        /// A text: runs between a quote and a backslash are copied as slices of the input.
        fn text(&mut self, standalone: bool) -> Result<String, Bad> {
            if self.b.get(self.i) != Some(&b'"') {
                return Err(SYNTAX);
            }
            self.i += 1;
            let mut out = String::new();
            loop {
                let run = self.i;
                while self.i < self.b.len() && self.b[self.i] != b'"' && self.b[self.i] != b'\\' {
                    self.i += 1;
                }
                // a quote and a backslash are ASCII: both ends of the run are on a boundary
                if standalone && self.b[run..self.i].iter().any(|b| *b < 0x20) {
                    return Err(SYNTAX);
                }
                out.push_str(&self.s[run..self.i]);
                match self.b.get(self.i).ok_or(SYNTAX)? {
                    b'"' => {
                        self.i += 1;
                        return Ok(out);
                    }
                    _ => {
                        self.i += 1;
                        let e = *self.b.get(self.i).ok_or(SYNTAX)?;
                        self.i += 1;
                        match e {
                            b'"' => out.push('"'),
                            b'\\' => out.push('\\'),
                            b'/' => out.push('/'),
                            b'n' => out.push('\n'),
                            b't' => out.push('\t'),
                            b'r' => out.push('\r'),
                            b'b' => out.push('\u{8}'),
                            b'f' => out.push('\u{c}'),
                            b'u' => {
                                let u = self.hex4()?;
                                let c = match u {
                                    0xD800..=0xDBFF if self.b[self.i..].starts_with(b"\\u") => {
                                        self.i += 2;
                                        let lo = self.hex4()?;
                                        if !(0xDC00..=0xDFFF).contains(&lo) {
                                            self.i -= 6;
                                            self.lone_surrogate = true;
                                            continue;
                                        }
                                        0x10000 + ((u - 0xD800) << 10) + (lo - 0xDC00)
                                    }
                                    0xD800..=0xDFFF => {
                                        self.lone_surrogate = true;
                                        continue;
                                    }
                                    u => u,
                                };
                                out.push(char::from_u32(c).ok_or(SYNTAX)?);
                            }
                            _ => return Err(SYNTAX),
                        }
                    }
                }
            }
        }
    }

    /// A column declared JSON can also hold a number or text that is not JSON (#1026).
    pub fn side(v: super::Arg<'_>) -> Result<Value, super::Raised> {
        use super::Arg;
        match v {
            Arg::Null => Ok(Value::Null),
            Arg::Text(t) => stored(t).map_err(super::refused),
            Arg::Integer(i) => Ok(Value::Int(i)),
            Arg::Real(f) => Ok(Value::Real(f)),
            Arg::Blob(_) | Arg::InvalidText(_) => Err(super::refused(SYNTAX)),
        }
    }

    /// A string SQLite can store but cannot decode as Unicode can still be
    /// compared as the original text, as in ordinary SQL membership.
    pub fn candidate(t: &str) -> Result<Value, Bad> {
        match stored(t) {
            // Beyond the depth limit even the syntax is unknown.
            Err(DEEP) => Ok(Value::Opaque(t.to_owned())),
            Err(SURROGATE) => {
                let mut s = t.trim().as_bytes().to_vec();
                let mut i = 0;
                while i + 1 < s.len() {
                    if s[i] == b'\\' {
                        if s[i + 1] == b'u' && i + 6 <= s.len() {
                            s[i + 2..i + 6].make_ascii_lowercase();
                            i += 6;
                        } else {
                            i += 2;
                        }
                    } else {
                        i += 1;
                    }
                }
                Ok(Value::Opaque(String::from_utf8(s).map_err(|_| SYNTAX)?))
            }
            other => other,
        }
    }

    /// A mixed comparison packs the subject once, retaining the original
    /// SQL value beside the decoded value when a JSONB column was read.
    pub fn mixed_subject(text: &str) -> Result<(Value, Value), Bad> {
        if text.starts_with('[') {
            let Value::List(mut pair) = parse(text)? else {
                return Err(SYNTAX);
            };
            let raw = unpack(pair.pop().ok_or(SYNTAX)?, false)?;
            let value = unpack(pair.pop().ok_or(SYNTAX)?, true)?;
            return Ok((value, raw));
        }
        let raw = unpack(Value::Text(text.to_owned()), false)?;
        let value = match &raw {
            Value::Text(t) => candidate(t)?,
            _ => raw.clone(),
        };
        Ok((value, raw))
    }

    pub(super) fn unpack(y: Value, decode_text: bool) -> Result<Value, Bad> {
        let Value::Text(t) = y else {
            return Ok(y);
        };
        if let Some(b) = t.strip_prefix(['o', 'b']) {
            let bytes = b
                .chars()
                .map(|c| u8::try_from(c).map_err(|_| SYNTAX))
                .collect::<Result<_, _>>()?;
            return Ok(if t.starts_with('o') {
                Value::InvalidText(bytes)
            } else {
                Value::Blob(bytes)
            });
        }
        let t = t.strip_prefix('t').ok_or(SYNTAX)?;
        if decode_text {
            candidate(t)
        } else {
            Ok(Value::Text(t.to_owned()))
        }
    }

    /// A stored list compares the contents of a string even when those
    /// contents cannot be decoded as UTF-8.
    pub fn invalid_string(bytes: &[u8]) -> Value {
        let text = bytes
            .strip_prefix(b"\"")
            .and_then(|s| s.strip_suffix(b"\""))
            .unwrap_or(bytes);
        Value::InvalidText(text.to_vec())
    }

    /// Find one array element without interpreting string bytes. SQLite can
    /// return invalid UTF-8, and a bad string must not hide a later match.
    pub(super) fn element_end(bytes: &[u8]) -> Result<usize, Bad> {
        let mut depth = 0;
        let mut quoted = false;
        let mut escaped = false;
        for (i, &b) in bytes.iter().enumerate() {
            if quoted {
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == b'"' {
                    quoted = false;
                }
            } else {
                match b {
                    b'"' => quoted = true,
                    b'[' | b'{' => depth += 1,
                    b',' | b']' if depth == 0 => return Ok(i),
                    b']' | b'}' if depth > 0 => depth -= 1,
                    _ => {}
                }
            }
        }
        Err(SYNTAX)
    }

    /// True wins over null, and null wins over false. A written list nests chunks of
    /// SQL values, so text there is the stored value, as on either side of equality.
    pub fn member(
        x: &Value,
        list: &[u8],
        written: bool,
        decode_text: bool,
    ) -> Result<Option<bool>, Bad> {
        let mut result = Some(false);
        let mut matches = |y: &Value| -> Result<bool, Bad> {
            match equal(x, y)? {
                Some(true) => return Ok(true),
                None => result = None,
                Some(false) => {}
            }
            Ok(false)
        };
        if !written {
            let Some(mut items) = list.trim_ascii().strip_prefix(b"[") else {
                return Ok(None);
            };
            if items.trim_ascii() == b"]" {
                return Ok(Some(false));
            }
            loop {
                let end = element_end(items)?;
                let item = items[..end].trim_ascii();
                if !(matches!(x, Value::List(_) | Value::Map(_)) && item.starts_with(b"\"")) {
                    let y = match std::str::from_utf8(item) {
                        Ok(t) => candidate(t)?,
                        Err(_) => invalid_string(item),
                    };
                    if matches(&y)? {
                        return Ok(Some(true));
                    }
                }
                if items[end] == b']' {
                    break;
                }
                items = &items[end + 1..];
            }
        } else {
            let list = std::str::from_utf8(list).map_err(|_| SYNTAX)?;
            let Value::List(items) = parse(list)? else {
                return Ok(None);
            };
            for item in items {
                let Value::List(chunk) = item else {
                    return Err(SYNTAX);
                };
                for y in chunk {
                    let y = unpack(y, decode_text)?;
                    let found = matches(&y)?;
                    if found {
                        return Ok(Some(true));
                    }
                }
            }
        }
        Ok(result)
    }

    /// Cypher's `=`: `Ok(None)` is null.
    pub fn equal(a: &Value, b: &Value) -> Result<Option<bool>, Bad> {
        equal_at(a, b, 0)
    }

    fn equal_at(a: &Value, b: &Value, depth: usize) -> Result<Option<bool>, Bad> {
        use Value::*;
        if depth > MAX_DEPTH {
            return Err(DEEP);
        }
        Ok(match (a, b) {
            (Null, _) | (_, Null) => None,
            (Bool(x), Bool(y)) => Some(x == y),
            (Int(x), Int(y)) => Some(x == y),
            (Int(x), Real(y)) | (Real(y), Int(x)) => Some(super::int_equals_real(*x, *y)),
            (Real(x), Real(y)) => Some(x == y),
            (Text(x), Text(y)) => Some(x == y),
            (Blob(x), Blob(y)) => Some(x == y),
            (Opaque(x), Opaque(y)) => Some(x == y),
            (InvalidText(x), InvalidText(y)) => Some(x == y),
            (List(x), List(y)) => {
                if x.len() != y.len() {
                    return Ok(Some(false));
                }
                let mut parts = Vec::with_capacity(x.len());
                for (p, q) in x.iter().zip(y) {
                    parts.push(equal_at(p, q, depth + 1)?);
                }
                all(parts.into_iter())
            }
            (Map(x), Map(y)) => {
                if x.len() != y.len() {
                    return Ok(Some(false));
                }
                let mut parts = Vec::with_capacity(x.len());
                for (k, p) in x {
                    match y.get(k) {
                        Some(q) => parts.push(equal_at(p, q, depth + 1)?),
                        None => return Ok(Some(false)),
                    }
                }
                all(parts.into_iter())
            }
            _ => Some(false),
        })
    }

    /// False when any is false, else null when any is null, else true.
    fn all(parts: impl Iterator<Item = Option<bool>>) -> Option<bool> {
        let mut unknown = false;
        for p in parts {
            match p {
                Some(false) => return Some(false),
                None => unknown = true,
                Some(true) => {}
            }
        }
        if unknown { None } else { Some(true) }
    }
}

fn type_error(message: &str) -> Raised {
    Raised {
        code: TYPE_ERROR,
        message: message.into(),
    }
}

/// `%` as Neo4j computes it: the remainder has the sign of the dividend, an integer divisor of
/// zero raises, and a float remainder keeps its fraction (`5.5 % 2` is `1.5`). A float divisor of
/// zero, or an infinite dividend, gives NaN, which is refused.
fn modulo(a: Arg<'_>, b: Arg<'_>) -> Result<Out, Raised> {
    let float = |x: Arg<'_>| match x {
        Arg::Integer(i) => Some(i as f64),
        Arg::Real(f) => Some(f),
        _ => None,
    };
    Ok(match (a, b) {
        (Arg::Null, _) | (_, Arg::Null) => Out::Null,
        // Neo4j raises for an integer zero divisor under a float dividend too
        (_, Arg::Integer(0)) => return Err(by_zero()),
        // i64::MIN % -1 is 0, as in Java
        (Arg::Integer(x), Arg::Integer(y)) => Out::Integer(x.wrapping_rem(y)),
        (x, y) => match (float(x), float(y)) {
            (Some(x), Some(y)) => real(x % y)?,
            _ => {
                return Err(Raised {
                    code: TYPE_ERROR,
                    message: "% takes numbers".into(),
                });
            }
        },
    })
}

/// A value as Cypher's text: a float as [`float_text`] writes it, an integer in decimal, and text
/// and anything else as they are.
fn to_text(a: Arg<'_>) -> Out {
    match a {
        Arg::Integer(i) => Out::Text(i.to_string()),
        Arg::Real(f) => Out::Text(float_text(f)),
        other => other.into(),
    }
}

/// A float as Java's `Double.toString` writes it (JDK 19 and later), which Neo4j calls: the
/// shortest decimal that reads back as the same float, plain from 10^-3 up to 10^7 and in
/// computerized scientific notation outside (`1.0E10`, `1.0E-5`), with at least one digit after
/// the point. Where one digit is the shortest, Java takes the closer of the decimals of one or
/// two digits (`4.9E-324`, not `5.0E-324`).
pub fn float_text(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    let sign = if f.is_sign_negative() { "-" } else { "" };
    if f.is_infinite() {
        return format!("{sign}Infinity");
    }
    if f == 0.0 {
        return format!("{sign}0.0");
    }
    let x = f.abs();
    // Rust writes the shortest digits that read back, as d.ddde<exponent>
    let split = |s: String| -> (String, i32) {
        let (m, e) = s.split_once('e').expect("Rust writes an exponent");
        (
            m.replace('.', ""),
            e.parse().expect("Rust writes an integer exponent"),
        )
    };
    let (mut digits, mut exp) = split(format!("{x:e}"));
    if digits.len() == 1 {
        let two = format!("{x:.1e}");
        if two.parse::<f64>() == Ok(x) {
            let (d, e) = split(two);
            digits = d.trim_end_matches('0').to_owned();
            exp = e;
        }
    }
    let body = if (-3..7).contains(&exp) {
        if exp < 0 {
            format!("0.{}{digits}", "0".repeat((-exp - 1) as usize))
        } else {
            let whole = (exp + 1) as usize;
            if digits.len() <= whole {
                format!("{digits}{}.0", "0".repeat(whole - digits.len()))
            } else {
                format!("{}.{}", &digits[..whole], &digits[whole..])
            }
        }
    } else {
        let rest = if digits.len() > 1 { &digits[1..] } else { "0" };
        format!("{}.{rest}E{exp}", &digits[..1])
    };
    format!("{sign}{body}")
}

/// Text through `f`. A value of another type comes back as it is: the resolver refuses or raises
/// for an argument it knows to be of the wrong type.
fn text(a: Arg<'_>, f: fn(&str) -> String) -> Out {
    match a {
        Arg::Text(s) => Out::Text(f(s)),
        other => other.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lists_in_a_list_are_read_as_a_vector_is() {
        for (given, float32, float16) in [
            ("[1, 0.1]", "[1.0,0.1]", "[1.0,0.099975586]"),
            (" [1, 0.1] ", "[1.0,0.1]", "[1.0,0.099975586]"),
            (
                "[[1,0.1],null, [0.1]]",
                "[[1.0,0.1],null, [0.1]]",
                "[[1.0,0.099975586],null, [0.099975586]]",
            ),
            // no list of numbers, a number that no float16 holds, and text that looks like a list
            (
                "[[],[true],{\"a\":\"x\"}]",
                "[[],[true],{\"a\":\"x\"}]",
                "[[],[true],{\"a\":\"x\"}]",
            ),
            ("[[1e6]]", "[[1000000.0]]", "[[1e6]]"),
            (
                "[\"[1]\",\"\\\"[1]\\\\\",[1]]",
                "[\"[1]\",\"\\\"[1]\\\\\",[1.0]]",
                "[\"[1]\",\"\\\"[1]\\\\\",[1.0]]",
            ),
            ("[\"open", "[\"open", "[\"open"),
            ("[[[1", "[[[1", "[[[1"),
            ("", "", ""),
        ] {
            let read = |t| vector_list(Arg::Text(given), t);
            assert_eq!(
                read(VectorType::Float32),
                Out::Text(float32.into()),
                "{given}"
            );
            assert_eq!(
                read(VectorType::Float16),
                Out::Text(float16.into()),
                "{given}"
            );
        }
    }

    fn call(name: &str, args: &[Arg<'_>]) -> Out {
        let f = FUNCTIONS.iter().find(|f| f.name == name).unwrap();
        assert_eq!(usize::from(f.arity), args.len());
        (f.call)(args).unwrap()
    }

    fn t(s: &str) -> Out {
        Out::Text(s.into())
    }

    #[test]
    fn case_follows_unicode_as_java_does_outside_a_turkish_locale() {
        assert_eq!(call(LOWER, &[Arg::Text("Émile")]), t("émile"));
        assert_eq!(call(UPPER, &[Arg::Text("émile")]), t("ÉMILE"));
        // final sigma, as Java's toLowerCase() gives it
        assert_eq!(call(LOWER, &[Arg::Text("ΟΔΟΣ")]), t("οδος"));
        // one letter to two
        assert_eq!(call(UPPER, &[Arg::Text("straße")]), t("STRASSE"));
        assert_eq!(call(LOWER, &[Arg::Text("İ")]), t("i\u{307}"));
        // a Turkish locale would give `İ` and `ı` here; Neo4j's default locale does not
        assert_eq!(call(UPPER, &[Arg::Text("i")]), t("I"));
        assert_eq!(call(LOWER, &[Arg::Text("I")]), t("i"));
        assert_eq!(call(UPPER, &[Arg::Text("ı")]), t("I"));
    }

    #[test]
    fn remainder_has_the_sign_of_the_dividend_and_keeps_the_fraction() {
        let m = |a, b| (FUNCTIONS.iter().find(|f| f.name == MOD).unwrap().call)(&[a, b]);
        assert_eq!(m(Arg::Real(5.5), Arg::Integer(2)), Ok(Out::Real(1.5)));
        assert_eq!(m(Arg::Real(-5.5), Arg::Integer(2)), Ok(Out::Real(-1.5)));
        assert_eq!(m(Arg::Real(5.5), Arg::Real(-2.0)), Ok(Out::Real(1.5)));
        assert_eq!(m(Arg::Integer(-7), Arg::Integer(3)), Ok(Out::Integer(-1)));
        assert_eq!(m(Arg::Integer(7), Arg::Integer(-3)), Ok(Out::Integer(1)));
        assert_eq!(
            m(Arg::Integer(i64::MIN), Arg::Integer(-1)),
            Ok(Out::Integer(0))
        );
        assert_eq!(m(Arg::Null, Arg::Integer(0)), Ok(Out::Null));
        let e = m(Arg::Integer(1), Arg::Integer(0)).unwrap_err();
        assert_eq!(
            raised(&e.to_string()),
            Some((ARITHMETIC_ERROR, "/ by zero"))
        );
        assert_eq!(
            m(Arg::Real(1.5), Arg::Integer(0)).unwrap_err().code,
            ARITHMETIC_ERROR
        );
        // NaN, which SQLite would store as null, is refused
        let e = m(Arg::Real(1.0), Arg::Real(0.0)).unwrap_err();
        assert_eq!(raised(&e.to_string()), Some((SCALAR_REFUSED, NAN_FIX)));
        assert!(SCALAR_REFUSED.starts_with(crate::REFUSAL_PREFIX));
        assert_eq!(
            m(Arg::Text("a"), Arg::Integer(2)).unwrap_err().code,
            TYPE_ERROR
        );
        assert_eq!(raised("no such function: x"), None);
    }

    #[test]
    fn a_float_as_text_is_what_java_writes() {
        for (f, s) in [
            (30.0 / 7.0, "4.285714285714286"),
            (0.1, "0.1"),
            (0.1 + 0.2, "0.30000000000000004"),
            (100.0, "100.0"),
            (1234567.0, "1234567.0"),
            (1.0e7, "1.0E7"),
            (1.0e10, "1.0E10"),
            (3.0e10, "3.0E10"),
            (0.001, "0.001"),
            (1.0e-4, "1.0E-4"),
            (1.0e-5, "1.0E-5"),
            (-1.5, "-1.5"),
            (-0.0, "-0.0"),
            (0.0, "0.0"),
            (1.0e23, "1.0E23"),
            (123456789.125, "1.23456789125E8"),
            (f64::MIN_POSITIVE, "2.2250738585072014E-308"),
            (5.0e-324, "4.9E-324"),
            (f64::MAX, "1.7976931348623157E308"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
            (f64::NAN, "NaN"),
        ] {
            assert_eq!(float_text(f), s, "{f:e}");
        }
        assert_eq!(call(TEXT, &[Arg::Integer(-3)]), t("-3"));
        assert_eq!(call(TEXT, &[Arg::Text("x")]), t("x"));
        assert_eq!(call(TEXT, &[Arg::Null]), Out::Null);
    }

    #[test]
    fn integer_arithmetic_raises_on_overflow() {
        let f = |name: &str, args: &[Arg<'_>]| {
            (FUNCTIONS.iter().find(|f| f.name == name).unwrap().call)(args)
        };
        let big = Arg::Integer(i64::MAX);
        assert_eq!(
            f(ADD, &[big, Arg::Integer(1)]).unwrap_err().code,
            ARITHMETIC_ERROR
        );
        assert_eq!(
            f(SUB, &[Arg::Integer(i64::MIN), Arg::Integer(1)])
                .unwrap_err()
                .code,
            ARITHMETIC_ERROR
        );
        assert_eq!(
            f(MUL, &[big, Arg::Integer(2)]).unwrap_err().code,
            ARITHMETIC_ERROR
        );
        assert_eq!(
            f(NEG, &[Arg::Integer(i64::MIN)]).unwrap_err().code,
            ARITHMETIC_ERROR
        );
        assert_eq!(
            f(ADD, &[big, Arg::Real(1.0)]),
            Ok(Out::Real(i64::MAX as f64 + 1.0))
        );
        assert_eq!(
            f(SUB, &[Arg::Integer(2), Arg::Integer(5)]),
            Ok(Out::Integer(-3))
        );
        assert_eq!(f(MUL, &[Arg::Null, Arg::Integer(5)]), Ok(Out::Null));
        assert_eq!(f(NEG, &[Arg::Integer(5)]), Ok(Out::Integer(-5)));
        assert_eq!(f(ADD, &[Arg::Text("v"), Arg::Real(0.5)]), Ok(t("v0.5")));
        assert_eq!(f(ADD, &[Arg::Integer(1), Arg::Text("a")]), Ok(t("1a")));
        assert_eq!(
            raised("integer overflow"),
            Some((ARITHMETIC_ERROR, "long overflow"))
        );
    }

    #[test]
    fn a_power_is_the_base_multiplied_from_the_left() {
        let pow = |x: Arg<'_>, n: i64| call(POW, &[x, Arg::Integer(n)]);
        assert_eq!(pow(Arg::Real(3.0), 3), Out::Real(27.0));
        assert_eq!(pow(Arg::Integer(2), 1), Out::Real(2.0));
        assert_eq!(pow(Arg::Null, 2), Out::Null);
        // the same bits as a left fold of `*`, which is what the SQL of a chain of `*` gives
        for x in [0.1, 1.1, -2.5, 1e100, 1e-200, 3.0] {
            for n in 1..=16 {
                let want = (1..n).fold(x, |acc, _| acc * x);
                assert_eq!(pow(Arg::Real(x), n), Out::Real(want), "{x} ^ {n}");
            }
        }
        // an overflow is an infinity, as with `*`
        assert_eq!(pow(Arg::Real(1e200), 2), Out::Real(f64::INFINITY));
        let refused = (FUNCTIONS.iter().find(|f| f.name == POW).unwrap().call)(&[
            Arg::Real(2.0),
            Arg::Integer(17),
        ]);
        assert_eq!(refused.unwrap_err().code, SCALAR_REFUSED);
    }

    #[test]
    fn null_and_other_types_come_back_as_they_are() {
        assert_eq!(call(LOWER, &[Arg::Null]), Out::Null);
        assert_eq!(call(UPPER, &[Arg::Integer(3)]), Out::Integer(3));
    }

    #[test]
    fn names_are_unique_and_carry_the_prefix() {
        for (i, f) in FUNCTIONS.iter().enumerate() {
            assert!(f.name.starts_with("humemdb_"), "{}", f.name);
            assert!(
                FUNCTIONS[..i].iter().all(|g| g.name != f.name),
                "{}",
                f.name
            );
        }
    }

    /// A small generator of values, so that the reader is tried on many shapes without a crate.
    struct Gen(u64);

    impl Gen {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn text(&mut self) -> String {
            let pool = [
                'a', 'Z', '0', ' ', '"', '\\', '/', '\n', '\t', '\u{1}', 'é', '日', '😀', '\u{0}',
                '\u{7f}',
            ];
            (0..self.next() % 8)
                .map(|_| pool[(self.next() % pool.len() as u64) as usize])
                .collect()
        }

        fn value(&mut self, depth: u32) -> serde_json::Value {
            use serde_json::Value as V;
            match self.next() % if depth > 3 { 5 } else { 7 } {
                0 => V::Null,
                1 => V::Bool(self.next().is_multiple_of(2)),
                2 => V::from(self.next() as i64),
                3 => V::from((self.next() as i64 as f64) / 1000.0),
                4 => V::String(self.text()),
                5 => V::Array(
                    (0..self.next() % 4)
                        .map(|_| self.value(depth + 1))
                        .collect(),
                ),
                _ => V::Object(
                    (0..self.next() % 4)
                        .map(|_| (self.text(), self.value(depth + 1)))
                        .collect(),
                ),
            }
        }
    }

    fn same(mine: &json::Value, theirs: &serde_json::Value) -> bool {
        use serde_json::Value as V;
        match (mine, theirs) {
            (json::Value::Null, V::Null) => true,
            (json::Value::Bool(a), V::Bool(b)) => a == b,
            (json::Value::Int(a), V::Number(n)) => n.as_i64() == Some(*a),
            (json::Value::Real(a), V::Number(n)) => n.as_i64().is_none() && n.as_f64() == Some(*a),
            (json::Value::Text(a), V::String(b)) => a == b,
            (json::Value::List(a), V::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same(x, y))
            }
            (json::Value::Map(a), V::Object(b)) => {
                a.len() == b.len() && a.iter().all(|(k, v)| b.get(k).is_some_and(|w| same(v, w)))
            }
            _ => false,
        }
    }

    #[test]
    fn the_json_reader_reads_what_serde_json_reads() {
        let mut g = Gen(0x9E37_79B9_7F4A_7C15);
        for _ in 0..3000 {
            let v = g.value(0);
            // compact and pretty, so that the white space is read too
            for text in [
                serde_json::to_string(&v).unwrap(),
                serde_json::to_string_pretty(&v).unwrap(),
            ] {
                let mine = json::parse(&text).unwrap_or_else(|e| panic!("{e}: {text}"));
                assert!(same(&mine, &v), "{text}");
            }
        }
    }

    #[test]
    fn the_json_reader_refuses_what_serde_json_refuses() {
        for text in [
            "",
            "[",
            "[1,]",
            "{\"a\"}",
            "007",
            "+1",
            ".5",
            "1.",
            "1.e2",
            "{\"a\":}",
            "\"\\x\"",
            "\"\\u12\"",
            "1 2",
            "[1 2]",
            "tru",
            "\"a",
            "\"\\ud800\"",
            "\"\\udc00\"",
            "\"\\ud800\\u0041\"",
            "\"\\ud800x\"",
        ] {
            assert!(json::parse(text).is_err(), "{text}");
        }
        // a pair of surrogates is one character
        assert_eq!(
            json::parse("\"\\ud83d\\ude00\"").unwrap(),
            json::Value::Text("😀".into())
        );
    }

    #[test]
    fn a_repeated_key_keeps_its_first_value_as_json_extract_reads_it() {
        let m = json::parse("{\"a\":1,\"a\":2}").unwrap();
        assert_eq!(
            m,
            json::Value::Map([("a".to_owned(), json::Value::Int(1))].into())
        );
    }

    #[test]
    fn an_integer_and_a_real_are_equal_exactly() {
        let eq = |a: &str, b: &str| {
            json::equal(&json::parse(a).unwrap(), &json::parse(b).unwrap()).unwrap()
        };
        assert_eq!(eq("9007199254740993", "9007199254740992.0"), Some(false));
        assert_eq!(eq("9007199254740992", "9007199254740992.0"), Some(true));
        assert_eq!(eq("[1, 2]", "[1.0, 2]"), Some(true));
        assert_eq!(
            eq("9223372036854775807", "9223372036854775808.0"),
            Some(false)
        );
        assert_eq!(
            eq("-9223372036854775808", "-9223372036854775808.0"),
            Some(true)
        );
        assert_eq!(eq("[1, null]", "[1, 2]"), None);
        assert_eq!(eq("[1, null]", "[2, 2]"), Some(false));
    }

    #[test]
    fn a_text_of_a_megabyte_is_read_and_compared_in_a_moment() {
        let big = format!("[\"{}\", \"a\\nb\"]", "x".repeat(1 << 20));
        let escaped = format!("[\"{}\", \"a\\nb\"]", "\\u0078".repeat(1 << 18));
        let start = std::time::Instant::now();
        let (a, b) = (json::parse(&big).unwrap(), json::parse(&escaped).unwrap());
        assert_eq!(json::equal(&a, &a).unwrap(), Some(true));
        assert_eq!(json::equal(&a, &b).unwrap(), Some(false));
        assert!(start.elapsed().as_secs() < 5, "{:?}", start.elapsed());
    }

    #[test]
    fn nesting_beyond_the_limit_is_an_error_not_a_crash() {
        let nested = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
        // at the limit, on the stack of an ordinary thread of 2 MB
        let at_limit = nested(json::MAX_DEPTH);
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                let v = json::parse(&at_limit).unwrap();
                assert_eq!(json::equal(&v, &v).unwrap(), Some(true));
                drop(v);
                for n in [json::MAX_DEPTH + 1, 100_000, 5_000_000] {
                    assert!(json::parse(&nested(n)).is_err(), "{n}");
                }
                let braces = "{\"a\":".repeat(100_000) + "1" + &"}".repeat(100_000);
                assert!(json::parse(&braces).is_err());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    fn int(s: &str) -> Result<Option<i64>, String> {
        text_to_integer(s).map_err(|e| e.message)
    }

    fn float(s: &str) -> Result<Option<f64>, String> {
        text_to_float(s).map_err(|e| e.message)
    }

    /// The answers of Neo4j 2026.10.2, as recorded with `RETURN toInteger('...')`.
    #[test]
    fn to_integer_of_a_text_is_what_neo4j_gives() {
        for (s, want) in [
            ("42", Some(42)),
            ("42.9", Some(42)),
            ("-0.5", Some(0)),
            (" 42 ", Some(42)),
            ("\t5", Some(5)),
            ("5\n", Some(5)),
            ("\u{a0}5", Some(5)),
            ("+5", Some(5)),
            ("01", Some(1)),
            ("1.", Some(1)),
            (".5", Some(0)),
            ("+.5", Some(0)),
            ("1e3", Some(1000)),
            ("1E3", Some(1000)),
            ("1.5e3", Some(1500)),
            ("1e-3", Some(0)),
            ("0x1A", Some(26)),
            ("-0x1A", Some(-26)),
            ("0x7FFFFFFFFFFFFFFF", Some(i64::MAX)),
            ("0x8000000000000000", None),
            ("+0x1A", None),
            ("0X1A", None),
            ("0b11", None),
            ("9223372036854775807", Some(i64::MAX)),
            ("-9223372036854775808", Some(i64::MIN)),
            ("9223372036854775807.0", Some(i64::MAX)),
            ("-0", Some(0)),
            ("12abc", None),
            ("", None),
            ("  ", None),
            ("1 2", None),
            ("--5", None),
            ("+-5", None),
            ("1e", None),
            ("e5", None),
            (".", None),
            ("-", None),
            ("1,5", None),
            ("1d", None),
            ("NaN", None),
            ("Infinity", None),
            ("-Infinity", None),
            ("infinity", None),
            ("true", None),
            ("1\u{200b}", None),
        ] {
            assert_eq!(int(s), Ok(want), "toInteger({s:?})");
        }
        // outside the integers: Neo4j raises TypeError
        for s in [
            "9223372036854775808",
            "-9223372036854775809",
            "1e30",
            "9.3e18",
            "9223372036854775807.5",
            "123456789012345678901234567890",
            "1e400",
            "-1e400",
        ] {
            let e = text_to_integer(s).unwrap_err();
            assert_eq!(e.code, TYPE_ERROR, "toInteger({s:?})");
            assert!(e.message.contains("is too large"), "{}", e.message);
        }
    }

    #[test]
    fn to_float_of_a_text_is_what_neo4j_gives() {
        for (s, want) in [
            ("42", Some(42.0)),
            ("42.9", Some(42.9)),
            (" 42 ", Some(42.0)),
            ("+5", Some(5.0)),
            ("1e3", Some(1000.0)),
            ("1E3", Some(1000.0)),
            ("1.", Some(1.0)),
            (".5", Some(0.5)),
            ("1d", Some(1.0)),
            ("1f", Some(1.0)),
            ("0x1A", Some(26.0)),
            ("-0x1A", Some(-26.0)),
            ("0x8000000000000000", None),
            ("-0", Some(-0.0)),
            ("1e-400", Some(0.0)),
            ("4.9e-324", Some(5e-324)),
            ("9223372036854775807", Some(9.223372036854776e18)),
            ("12abc", None),
            ("", None),
            ("1e", None),
            ("inf", None),
            ("infinity", None),
            ("nan", None),
            ("0b11", None),
            ("true", None),
        ] {
            assert_eq!(float(s), Ok(want), "toFloat({s:?})");
        }
        // NaN and the infinities: refused, SQLite cannot hold them
        for s in [
            "NaN",
            "Infinity",
            "-Infinity",
            "+Infinity",
            " NaN ",
            "1e400",
            "-1e400",
        ] {
            assert_eq!(float(s), Err(TEXT_NON_FINITE_FIX.into()), "toFloat({s:?})");
        }
        // the forms that need much code to copy are refused with the fix, not answered wrongly
        for s in ["1_000", "٣", "0o7", "-0o17"] {
            assert_eq!(int(s), Err(TEXT_NUMBER_FIX.into()), "toInteger({s:?})");
        }
        for s in ["1_0", "0o7"] {
            assert_eq!(float(s), Err(TEXT_NUMBER_FIX.into()), "toFloat({s:?})");
        }
        // a text with an underscore that is no number stays null
        assert_eq!(int("a_b"), Ok(None));
        assert_eq!(float("_"), Ok(None));
    }

    #[test]
    fn to_integer_of_a_value_that_is_no_text() {
        assert_eq!(call(TO_INTEGER, &[Arg::Real(2.9)]), Out::Integer(2));
        assert_eq!(call(TO_INTEGER, &[Arg::Real(-2.9)]), Out::Integer(-2));
        assert_eq!(call(TO_INTEGER, &[Arg::Real(1e30)]), Out::Integer(i64::MAX));
        assert_eq!(
            call(TO_INTEGER, &[Arg::Real(-1e30)]),
            Out::Integer(i64::MIN)
        );
        assert_eq!(call(TO_INTEGER, &[Arg::Null]), Out::Null);
        assert_eq!(call(TO_FLOAT, &[Arg::Integer(3)]), Out::Real(3.0));
    }
}
