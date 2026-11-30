//! Cypher text in, checked against our limits, handed to one parser.
//!
//! This is the only module that names a parser crate. Every other module sees the [`Frontend`]
//! trait, [`Limits`], [`Span`] and [`SyntaxError`], so the parser can be replaced by writing one
//! more implementation of [`Frontend`]. The choice and its evidence are on the state page
//! (`docs/README.md`, parser row) and in `docs/research/cypher-architecture.md`.

use std::fmt;

/// A half-open range of byte offsets `[start, end)` into the query text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

impl Span {
    pub fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }

    /// The 1-based line and 1-based column (in characters) of `start` in `text`.
    pub fn line_column(&self, text: &str) -> (usize, usize) {
        let before = &text[..self.start.min(text.len())];
        let line = before.matches('\n').count() + 1;
        let line_start = before.rfind('\n').map_or(0, |i| i + 1);
        (line, before[line_start..].chars().count() + 1)
    }
}

/// Limits applied before the parser sees the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Longest query text accepted, in bytes. The longest statement of the agent corpus has
    /// 7,511 bytes.
    pub max_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self { max_bytes: 65_536 }
    }
}

/// A query the parser did not accept, or one over a limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyntaxError {
    /// Where the parser stopped, in bytes.
    pub span: Span,
    /// 1-based line of `span.start`.
    pub line: usize,
    /// 1-based column of `span.start`, in characters.
    pub column: usize,
    /// What was wrong, in one line.
    pub message: String,
}

impl SyntaxError {
    fn at(text: &str, span: Span, message: String) -> Self {
        let (line, column) = span.line_column(text);
        Self {
            span,
            line,
            column,
            message,
        }
    }
}

impl fmt::Display for SyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}: {}", self.line, self.column, self.message)
    }
}

impl std::error::Error for SyntaxError {}

/// A Cypher parser behind this crate's own types.
pub trait Frontend {
    /// The crate and version, for error reports and the parser harness.
    fn name(&self) -> &'static str;

    /// Accept or reject `text`. The limits have been checked already.
    fn check(&self, text: &str) -> Result<(), SyntaxError>;
}

/// [`decypher`](https://crates.io/crates/decypher), pinned to 0.4.1.
#[derive(Debug, Clone, Copy, Default)]
pub struct Decypher;

impl Frontend for Decypher {
    fn name(&self) -> &'static str {
        "decypher 0.4.1"
    }

    fn check(&self, text: &str) -> Result<(), SyntaxError> {
        decypher::parse(text).map(|_| ()).map_err(|e| {
            let span = e.span();
            SyntaxError::at(text, Span::new(span.start, span.end), e.kind().to_string())
        })
    }
}

/// Check `text` against `limits`, then with `frontend`.
pub fn check_with(frontend: &dyn Frontend, text: &str, limits: &Limits) -> Result<(), SyntaxError> {
    if text.len() > limits.max_bytes {
        return Err(SyntaxError::at(
            text,
            Span::new(limits.max_bytes, text.len()),
            format!(
                "the query has {} bytes, over the limit of {} (Limits::max_bytes)",
                text.len(),
                limits.max_bytes
            ),
        ));
    }
    frontend.check(text)
}

/// Check `text` with the default parser and limits.
pub fn check(text: &str) -> Result<(), SyntaxError> {
    check_with(&Decypher, text, &Limits::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_parses() {
        assert_eq!(
            check("MATCH (p:Person) WHERE p.age > $min RETURN p.name"),
            Ok(())
        );
    }

    #[test]
    fn a_misspelled_keyword_points_at_the_word() {
        let q = "MATCH (p:Person)\nRETRUN p.name";
        let e = check(q).unwrap_err();
        assert_eq!((e.span.start, e.line, e.column), (17, 2, 1), "{e}");
    }

    #[test]
    fn line_and_column_count_characters() {
        let q = "RETURN 'é' AS x,\n  $p";
        assert_eq!(
            Span::new(q.find('$').unwrap(), q.len()).line_column(q),
            (2, 3)
        );
        assert_eq!(Span::new(q.find(" AS").unwrap(), 0).line_column(q), (1, 11));
    }

    #[test]
    fn the_byte_limit_comes_before_the_parser() {
        let q = format!("RETURN {}", "1 + ".repeat(20_000) + "1");
        let e = check(&q).unwrap_err();
        assert!(e.message.contains("over the limit"), "{e}");
        assert_eq!(e.span.start, Limits::default().max_bytes);
        let wide = Limits { max_bytes: q.len() };
        if let Err(e) = check_with(&Decypher, &q, &wide) {
            assert!(!e.message.contains("over the limit"), "{e}");
        }
    }

    #[test]
    fn deep_nesting_is_an_error_and_not_a_crash() {
        let q = format!("RETURN {}1{}", "(".repeat(20_000), ")".repeat(20_000));
        let wide = Limits { max_bytes: q.len() };
        assert!(check_with(&Decypher, &q, &wide).is_err());
    }

    /// A stand-in parser, to show that callers depend on the trait only.
    struct RejectAll;
    impl Frontend for RejectAll {
        fn name(&self) -> &'static str {
            "reject-all"
        }
        fn check(&self, text: &str) -> Result<(), SyntaxError> {
            Err(SyntaxError::at(text, Span::new(0, 0), "no".into()))
        }
    }

    #[test]
    fn the_parser_can_be_swapped() {
        let e = check_with(&RejectAll, "RETURN 1", &Limits::default()).unwrap_err();
        assert_eq!((e.line, e.column, e.message.as_str()), (1, 1, "no"));
    }
}
