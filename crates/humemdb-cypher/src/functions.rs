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
/// Neo4j's code for an operand of the wrong type.
pub const TYPE_ERROR: &str = "Neo.ClientError.Statement.TypeError";

/// The code of a refusal that a function raises: [`crate::REFUSAL_PREFIX`] and the support matrix
/// id.
pub const SCALAR_REFUSED: &str = "HumemDB.Unsupported.read.functions.scalar";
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
    (code.starts_with("Neo.ClientError.") || code.starts_with(crate::REFUSAL_PREFIX))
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
/// Beside a `sum()` that is null: refuses when values were added, since their sum is NaN.
pub const SUM_NAN: &str = "humemdb_sum_nan";
/// Over an `avg()` and its `count()`: refuses a mean that is NaN or infinite.
pub const AVG: &str = "humemdb_avg";
/// Unary minus of a value that is not known to be a float.
pub const NEG: &str = "humemdb_neg";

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
