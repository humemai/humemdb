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

/// An argument, as SQLite passes it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Arg<'a> {
    Null,
    Integer(i64),
    Real(f64),
    Text(&'a str),
    Blob(&'a [u8]),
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
            Arg::Blob(b) => Out::Blob(b.into()),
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

/// `vector.similarity.cosine()`.
pub const VECTOR_COSINE: &str = "humemdb_vector_cosine";
/// `vector.similarity.euclidean()`.
pub const VECTOR_EUCLIDEAN: &str = "humemdb_vector_euclidean";
/// The blob that a list of numbers is stored as in a vector column, checked: `(list, dimensions)`.
pub const VECTOR_BLOB: &str = "humemdb_vector_blob";
/// The list, as JSON text, that a vector column holds: a blob is unpacked, text is passed on.
pub const VECTOR_TEXT: &str = "humemdb_vector_text";
/// A list as a vector column reads, for a comparison with one: a JSON list of numbers becomes the list of
/// its 32-bit floats (integer 1 equals float 1.0), anything else passes on.
pub const VECTOR_LIST: &str = "humemdb_vector_list";

/// A value that a sum or an average reads from a column of numbers: it passes when it is a number
/// or null, and raises Neo4j's `TypeError` when SQLite holds text or bytes there (#316).
pub const NUMBER_ONLY: &str = "humemdb_number_only";

/// Every function the SQL of a program may call.
pub const FUNCTIONS: &[Function] = &[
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
        call: |a| vector_blob(a[0], a[1]),
    },
    Function {
        name: VECTOR_TEXT,
        arity: 1,
        call: |a| {
            match a[0] {
            Arg::Blob(b) if b.len() % 4 != 0 => Err(Raised {
                code: ARGUMENT_ERROR,
                message: format!("a vector blob holds whole 32-bit floats, and this one is {} bytes: rewrite the value as a list of numbers", b.len()),
            }),
            Arg::Blob(b) => Ok(Out::Text(unpack(b))),
            Arg::Null => Ok(Out::Null),
            _ => Err(Raised {
                code: ARGUMENT_ERROR,
                message: "a vector column holds a float32 blob: write it as a list in Cypher, or bind a blob or call vec1_from_json('[...]') in SQL".into(),
            }),
        }
        },
    },
    Function {
        name: VECTOR_LIST,
        arity: 1,
        call: |a| {
            Ok(match a[0] {
                Arg::Text(t) => vector(t, false).map_or(Out::Text(t.to_owned()), |x| {
                    Out::Text(list_text(x.iter().map(|n| *n as f32)))
                }),
                Arg::Null => Out::Null,
                other => Out::from(other),
            })
        },
    },
    Function {
        name: NUMBER_ONLY,
        arity: 1,
        call: |a| match a[0] {
            Arg::Null | Arg::Integer(_) | Arg::Real(_) => Ok(a[0].into()),
            _ => Err(type_error(
                "sum() and avg() take numbers, and this column of numbers holds a value that is not one: correct the value in the table",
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

/// `/` as Neo4j computes it: an integer divisor of zero raises, whatever the dividend, two
/// integers give an integer, and a float divisor of zero gives an infinity, or NaN for a dividend
/// of zero.
/// `vector.similarity.cosine()` and `.euclidean()`: the score that a Neo4j vector index gives
/// (`(1 + cos) / 2`, and `1 / (1 + d^2)`), from two lists of numbers given as JSON text. The
/// elements are read as 32-bit floats, as vec1 stores them and as Neo4j's vectors are, and the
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

/// The elements of a vector column's value: a blob of packed 32-bit floats, or a JSON list.
fn elements(a: Arg<'_>, not_zero: bool) -> Option<Vec<f64>> {
    match a {
        Arg::Blob(b) => {
            let out: Vec<f64> = floats(b).map(f64::from).collect();
            let ok = b.len() % 4 == 0 && out.iter().all(|n| n.is_finite());
            (ok && !out.is_empty() && !(not_zero && out.iter().all(|n| *n == 0.0))).then_some(out)
        }
        Arg::Text(t) => vector(t, not_zero),
        _ => None,
    }
}

/// The 32-bit floats of a blob, in machine byte order, as `vec1` stores them.
fn floats(b: &[u8]) -> impl Iterator<Item = f32> + '_ {
    b.as_chunks::<4>().0.iter().map(|c| f32::from_ne_bytes(*c))
}

/// A blob of packed 32-bit floats as the JSON list of its elements.
fn unpack(b: &[u8]) -> String {
    list_text(floats(b))
}

/// The JSON list of some 32-bit floats, each as Rust prints it (`1.0`).
fn list_text(fs: impl Iterator<Item = f32>) -> String {
    let items: Vec<String> = fs.map(|f| format!("{f:?}")).collect();
    format!("[{}]", items.join(","))
}

/// The stored form of a list written to a vector column: a blob of `dimensions` 32-bit floats,
/// in the format of `vec1`. A value that is not a list of that length of finite numbers is
/// refused with the fix.
fn vector_blob(a: Arg<'_>, dimensions: Arg<'_>) -> Result<Out, Raised> {
    let refuse = |why: String| Raised {
        code: ARGUMENT_ERROR,
        message: format!("{why}: pass a list of the declared number of finite numbers"),
    };
    // an index with no declared dimensions takes any length
    let d = match dimensions {
        Arg::Integer(d) => Some(d),
        _ => None,
    };
    let text = match a {
        Arg::Null => return Ok(Out::Null),
        Arg::Blob(b) => {
            let n = b.len() / 4;
            let finite = floats(b).all(f32::is_finite);
            if b.len() % 4 != 0 || d.is_some_and(|d| n as i64 != d) || !finite {
                return Err(refuse(format!(
                    "a vector column takes {} bytes of finite 32-bit floats, and this value has {}",
                    d.map_or_else(|| "a multiple of 4".to_owned(), |d| (d * 4).to_string()),
                    b.len()
                )));
            }
            return Ok(Out::Blob(b.to_vec()));
        }
        Arg::Text(t) => t,
        _ => return Err(refuse("a vector column takes a list of numbers".into())),
    };
    let x = vector(text, false).ok_or_else(|| {
        refuse("the value is not a list of finite numbers, or it is empty".into())
    })?;
    if let Some(d) = d.filter(|d| *d != x.len() as i64) {
        return Err(refuse(format!(
            "the vector has {} elements and its index declares {d} (or vector(.., {d}, FLOAT32) does): pass a list of {d} numbers",
            x.len()
        )));
    }
    Ok(Out::Blob(
        x.iter().flat_map(|n| (*n as f32).to_ne_bytes()).collect(),
    ))
}

/// The elements of a JSON list of numbers as 32-bit floats, widened. `None` for anything else:
/// no list, no element, a value that is not a finite number, or (`not_zero`) all zeros.
fn vector(text: &str, not_zero: bool) -> Option<Vec<f64>> {
    let inner = text.trim().strip_prefix('[')?.strip_suffix(']')?;
    let mut out = Vec::new();
    for part in inner.split(',') {
        let n: f64 = part.trim().parse().ok()?;
        let n = f64::from(n as f32);
        if !n.is_finite() {
            return None;
        }
        out.push(n);
    }
    (!out.is_empty() && !(not_zero && out.iter().all(|n| *n == 0.0))).then_some(out)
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
}
