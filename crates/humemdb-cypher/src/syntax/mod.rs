//! Cypher text in, checked against our limits, handed to one parser, lowered into [`ast`].
//!
//! This is the only module that names a parser crate (in `from_decypher`). Every other module
//! sees the [`Frontend`] trait, [`Limits`], [`Span`], [`Error`] and the tree in [`ast`], so the
//! parser can be replaced by writing one more implementation of [`Frontend`]. The choice and its
//! evidence are on the state page (`docs/README.md`, parser row) and in
//! `docs/research/cypher-architecture.md`.

pub mod ast;
mod from_decypher;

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

/// A construct that parses but is outside the version 0 read subset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsupported {
    /// The id of its row in `docs/research/cypher-support-matrix.csv`, or the `ext.*` id of the
    /// agent corpus classifier when the matrix has no row.
    pub feature: &'static str,
    pub span: Span,
    pub line: usize,
    pub column: usize,
    /// What would make the statement work, when it is known.
    pub fix: Option<&'static str>,
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}: not supported: {}",
            self.line, self.column, self.feature
        )?;
        if let Some(fix) = self.fix {
            write!(f, " ({fix})")?;
        }
        Ok(())
    }
}

/// Why `parse` did not return a tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Syntax(SyntaxError),
    Unsupported(Unsupported),
}

impl Error {
    pub fn span(&self) -> Span {
        match self {
            Error::Syntax(e) => e.span,
            Error::Unsupported(e) => e.span,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Syntax(e) => e.fmt(f),
            Error::Unsupported(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

pub(crate) fn refuse(
    text: &str,
    feature: &'static str,
    span: Span,
    fix: Option<&'static str>,
) -> Error {
    let (line, column) = span.line_column(text);
    Error::Unsupported(Unsupported {
        feature,
        span,
        line,
        column,
        fix,
    })
}

/// A Cypher parser behind this crate's own types.
pub trait Frontend {
    /// The crate and version, for error reports and the parser harness.
    fn name(&self) -> &'static str;

    /// Parse `text` into this crate's tree. The limits have been checked already.
    fn parse(&self, text: &str) -> Result<ast::Query, Error>;
}

/// [`decypher`](https://crates.io/crates/decypher), pinned to 0.4.1.
#[derive(Debug, Clone, Copy, Default)]
pub struct Decypher;

impl Frontend for Decypher {
    fn name(&self) -> &'static str {
        "decypher 0.4.1"
    }

    fn parse(&self, text: &str) -> Result<ast::Query, Error> {
        let tree = decypher::parse(text).map_err(|e| {
            let span = e.span();
            Error::Syntax(SyntaxError::at(
                text,
                Span::new(span.start, span.end),
                e.kind().to_string(),
            ))
        })?;
        from_decypher::lower(&tree).map_err(|r| from_decypher::to_error(text, r))
    }
}

/// Parse `text` with `frontend`, after checking `limits`.
pub fn parse_with(
    frontend: &dyn Frontend,
    text: &str,
    limits: &Limits,
) -> Result<ast::Query, Error> {
    if text.len() > limits.max_bytes {
        return Err(Error::Syntax(SyntaxError::at(
            text,
            Span::new(limits.max_bytes, text.len()),
            format!(
                "the query has {} bytes, over the limit of {} (Limits::max_bytes)",
                text.len(),
                limits.max_bytes
            ),
        )));
    }
    frontend.parse(text)
}

/// Parse `text` with the default parser and limits.
pub fn parse(text: &str) -> Result<ast::Query, Error> {
    parse_with(&Decypher, text, &Limits::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    use ast::*;

    fn syntax_error(q: &str) -> SyntaxError {
        match parse(q) {
            Err(Error::Syntax(e)) => e,
            other => panic!("expected a syntax error, got {other:?}"),
        }
    }

    fn refused(q: &str) -> &'static str {
        match parse(q) {
            Err(Error::Unsupported(u)) => u.feature,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    fn clauses(q: &str) -> Vec<Clause> {
        parse(q).unwrap_or_else(|e| panic!("{q}: {e}")).clauses
    }

    #[test]
    fn a_read_parses() {
        assert!(parse("MATCH (p:Person) WHERE p.age > $min RETURN p.name").is_ok());
    }

    #[test]
    fn a_misspelled_keyword_points_at_the_word() {
        let q = "MATCH (p:Person)\nRETRUN p.name";
        let e = syntax_error(q);
        assert_eq!((e.span.start, e.line, e.column), (17, 2, 1), "{e}");
    }

    #[test]
    fn a_chain_keeps_direction_types_and_length() {
        let c = clauses("MATCH (a:Person {id: $id})-[r:KNOWS|LIKES]->(b)<-[:IN*1..3]-(c) RETURN b");
        let Clause::Match(m) = &c[0] else { panic!() };
        let p = &m.patterns[0];
        assert_eq!(p.start.label.as_ref().unwrap().text, "Person");
        assert!(matches!(&p.start.properties, Some(Properties::Map(e)) if e[0].0.text == "id"));
        let (r1, b) = &p.steps[0];
        assert_eq!(r1.direction, Direction::Out);
        assert_eq!(
            r1.types.iter().map(|t| t.text.as_str()).collect::<Vec<_>>(),
            ["KNOWS", "LIKES"]
        );
        assert_eq!(r1.variable.as_ref().unwrap().text, "r");
        assert!(b.label.is_none() && b.variable.as_ref().unwrap().text == "b");
        let (r2, _) = &p.steps[1];
        assert_eq!(
            (r2.direction, r2.length),
            (Direction::In, Some(Length { min: 1, max: 3 }))
        );
    }

    #[test]
    fn path_lengths_follow_cypher() {
        let len = |q: &str| {
            let c = clauses(q);
            let Clause::Match(m) = &c[0] else { panic!() };
            m.patterns[0].steps[0].0.length
        };
        assert_eq!(
            len("MATCH (a)-[*3]-(b) RETURN b"),
            Some(Length { min: 3, max: 3 })
        );
        assert_eq!(
            len("MATCH (a)-[*..4]-(b) RETURN b"),
            Some(Length { min: 1, max: 4 })
        );
        assert_eq!(len("MATCH (a)--(b) RETURN b"), None);
        assert_eq!(
            refused("MATCH (a)-[*]-(b) RETURN b"),
            "read.var_length.unbounded"
        );
        assert_eq!(
            refused("MATCH (a)-[*2..]-(b) RETURN b"),
            "read.var_length.unbounded"
        );
    }

    #[test]
    fn with_unwind_optional_and_order() {
        let c = clauses(
            "UNWIND $ids AS id MATCH (n:Doc {id: id}) OPTIONAL MATCH (n)-[:CITES]-(m) \
             WITH n, count(m) AS c WHERE c > 1 RETURN DISTINCT n.title AS t ORDER BY t DESC SKIP 1 LIMIT $k",
        );
        assert!(matches!(&c[0], Clause::Unwind(u) if u.variable.text == "id"));
        assert!(matches!(&c[1], Clause::Match(m) if !m.optional));
        assert!(matches!(&c[2], Clause::Match(m) if m.optional));
        let Clause::With(w) = &c[3] else {
            panic!("{c:?}")
        };
        assert!(w.where_clause.is_some());
        assert!(
            matches!(&w.items[1].expression.kind, ExprKind::Function { name, .. } if name.text == "count")
        );
        let Clause::Return(r) = &c[4] else { panic!() };
        assert!(r.distinct && r.order_by[0].descending && r.skip.is_some());
        assert!(matches!(&r.limit.as_ref().unwrap().kind, ExprKind::Parameter(p) if p == "k"));
        assert_eq!(r.items[0].text, "n.title");
    }

    #[test]
    fn a_comparison_chain_is_a_conjunction() {
        let c = clauses("MATCH (n) WHERE 1 < n.x <= 5 RETURN n");
        let Clause::Match(m) = &c[0] else { panic!() };
        let ExprKind::Binary(BinaryOp::And, l, r) = &m.where_clause.as_ref().unwrap().kind else {
            panic!("{:?}", m.where_clause)
        };
        assert!(matches!(l.kind, ExprKind::Binary(BinaryOp::Lt, ..)));
        assert!(matches!(r.kind, ExprKind::Binary(BinaryOp::Le, ..)));
    }

    #[test]
    fn expressions_of_version_0() {
        let c = clauses(
            "MATCH (n:Fact) WHERE n.name STARTS WITH 'a' AND n.tag IN ['x', 'y'] AND (n)-[:ABOUT]->() \
             AND n.c IS NOT NULL RETURN CASE WHEN n.c > 0.5 THEN 'high' ELSE 'low' END AS level, \
             n {.name, .*, score: n.c * 2, n}, elementId(n), [1, 2][0], count(*), collect(DISTINCT n.tag)",
        );
        let Clause::Return(r) = &c[1] else { panic!() };
        assert!(matches!(r.items[0].expression.kind, ExprKind::Case { .. }));
        assert!(
            matches!(&r.items[1].expression.kind, ExprKind::MapProjection { items, .. } if items.len() == 4)
        );
        assert!(
            matches!(&r.items[2].expression.kind, ExprKind::Function { name, .. } if name.text == "elementId")
        );
        assert!(matches!(r.items[3].expression.kind, ExprKind::Index(..)));
        assert!(matches!(r.items[4].expression.kind, ExprKind::CountStar));
        assert!(matches!(
            r.items[5].expression.kind,
            ExprKind::Function { distinct: true, .. }
        ));
        let Clause::Match(m) = &c[0] else { panic!() };
        let text = format!("{:?}", m.where_clause);
        for part in ["StartsWith", "In", "Pattern", "IsNull"] {
            assert!(text.contains(part), "{part}");
        }
    }

    #[test]
    fn a_namespaced_function_keeps_its_name() {
        let c = clauses("RETURN vector.similarity.cosine($a, $b) AS s");
        let Clause::Return(r) = &c[0] else { panic!() };
        assert!(matches!(&r.items[0].expression.kind,
            ExprKind::Function { name, arguments, .. } if name.text == "vector.similarity.cosine" && arguments.len() == 2));
    }

    #[test]
    fn refusals_name_the_matrix_row() {
        let cases = [
            ("MATCH (a) RETURN a UNION MATCH (b) RETURN b", "read.union"),
            ("MATCH (a) WHERE a.n =~ 'x.*' RETURN a", "read.where.regex"),
            ("MATCH p = (a)-->(b) RETURN p", "read.named_path"),
            (
                "MATCH p = shortestPath((a)-[*..5]-(b)) RETURN p",
                "read.shortest_path",
            ),
            ("MATCH (a:A:B) RETURN a", "read.match.multi_label"),
            ("RETURN [x IN [1, 2] | x * 2]", "read.list_comprehension"),
            (
                "MATCH (a) RETURN [(a)-->(b) | b.name]",
                "read.pattern_comprehension",
            ),
            ("RETURN all(x IN [1] WHERE x > 0)", "read.quantifier"),
            ("RETURN reduce(s = 0, x IN [1] | s + x)", "read.reduce"),
            (
                "MATCH (a) WHERE EXISTS { MATCH (a)-->() } RETURN a",
                "read.where.exists_subquery",
            ),
            ("CALL db.labels() YIELD label RETURN label", "read.call"),
            ("MATCH (a) WHERE a:Person RETURN a", "ext.label_predicate"),
            ("RETURN [1, 2, 3][0..1]", "ext.list_slice"),
            (
                // `CALL (a) { .. }` is newer Neo4j syntax that decypher 0.4.1 rejects
                "MATCH (a) CALL { WITH a RETURN 1 AS one } RETURN one",
                "ext.call_subquery",
            ),
            ("CREATE (n:Person {name: 'Ada'})", "write.create.node"),
            (
                "MATCH (a), (b) CREATE (a)-[:KNOWS]->(b)",
                "write.create.rel",
            ),
            ("MERGE (n:Person {id: 1})", "write.merge.node"),
            ("MATCH (n) SET n.x = 1 RETURN n", "write.set.property"),
            ("MATCH (n) SET n = {x: 1}", "write.set.replace"),
            ("MATCH (n) SET n:Done", "write.set.label"),
            ("MATCH (n) REMOVE n.x", "write.remove.property"),
            ("MATCH (n) DELETE n", "write.delete"),
            ("MATCH (n) DETACH DELETE n", "write.detach_delete"),
            (
                "MATCH (n) WITH n SET n.x = 1 WITH n RETURN n",
                "write.set.property",
            ),
            (
                "CREATE INDEX i IF NOT EXISTS FOR (n:Person) ON (n.name)",
                "ext.schema",
            ),
        ];
        for (q, id) in cases {
            assert_eq!(refused(q), id, "{q}");
        }
    }

    #[test]
    fn a_refusal_points_at_the_construct() {
        let q = "MATCH (a)\nWHERE a.name =~ 'A.*'\nRETURN a";
        let Err(Error::Unsupported(u)) = parse(q) else {
            panic!()
        };
        assert_eq!((u.line, u.column), (2, 7), "{u}");
        assert!(u.fix.unwrap().contains("STARTS WITH"));
    }

    #[test]
    fn forms_outside_opencypher_are_syntax_errors() {
        for q in [
            "MATCH (a:Person WHERE a.age > 3) RETURN a",
            "MATCH (a)-[r]->{1,3}(b) RETURN b",
            "RETURN 'a' || 'b'",
        ] {
            let e = syntax_error(q);
            assert!(e.message.contains("not openCypher"), "{q}: {e}");
        }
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
        let e = syntax_error(&q);
        assert!(e.message.contains("over the limit"), "{e}");
        assert_eq!(e.span.start, Limits::default().max_bytes);
        let wide = Limits { max_bytes: q.len() };
        if let Err(e) = parse_with(&Decypher, &q, &wide) {
            assert!(!e.to_string().contains("over the limit"), "{e}");
        }
    }

    #[test]
    fn deep_nesting_is_an_error_and_not_a_crash() {
        let q = format!("RETURN {}1{}", "(".repeat(20_000), ")".repeat(20_000));
        let wide = Limits { max_bytes: q.len() };
        assert!(parse_with(&Decypher, &q, &wide).is_err());
    }

    /// A stand-in parser, to show that callers depend on the trait only.
    struct RejectAll;
    impl Frontend for RejectAll {
        fn name(&self) -> &'static str {
            "reject-all"
        }
        fn parse(&self, text: &str) -> Result<Query, Error> {
            Err(Error::Syntax(SyntaxError::at(
                text,
                Span::new(0, 0),
                "no".into(),
            )))
        }
    }

    #[test]
    fn the_parser_can_be_swapped() {
        let Err(Error::Syntax(e)) = parse_with(&RejectAll, "RETURN 1", &Limits::default()) else {
            panic!()
        };
        assert_eq!((e.line, e.column, e.message.as_str()), (1, 1, "no"));
    }
}
