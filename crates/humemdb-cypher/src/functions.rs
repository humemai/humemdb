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

/// The error a function raises where Neo4j raises one: Neo4j's code, and a message.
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
];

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
