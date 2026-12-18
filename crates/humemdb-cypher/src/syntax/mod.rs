//! Cypher text in, checked against our limits, handed to one parser, lowered into [`ast`].
//!
//! This is the only module that names a parser crate (in `from_decypher`). Every other module
//! sees the [`Frontend`] trait, [`Limits`], [`Span`], [`Error`] and the tree in [`ast`], so the
//! parser can be replaced by writing one more implementation of [`Frontend`]. The choice and its
//! evidence are on the state page (`docs/README.md`, parser row) and in
//! `docs/research/cypher-architecture.md`.

pub mod ast;
mod from_decypher;

use std::borrow::Cow;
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
    /// Most clauses in one statement. The most in any statement of the conformance suites and
    /// the TCK is 13.
    pub max_clauses: usize,
    /// Most relationship patterns (hops) in one statement, over all its patterns. The most in
    /// any statement of the suites is 5. The memory and time that the compiler needs for a
    /// chain of hops grow faster than the chain: 300 hops take 0.9 s and 290 MB, 1,000 hops
    /// 9.6 s and 3.1 GB, 3,000 hops about 13 GB, all inside the byte limit.
    pub max_hops: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 65_536,
            max_clauses: 128,
            max_hops: 64,
        }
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
    /// What would make the statement work, when it is known. A fix that names the tables or
    /// columns of the mapping is built for the statement.
    pub fix: Option<Cow<'static, str>>,
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}: not supported: {}",
            self.line, self.column, self.feature
        )?;
        if let Some(fix) = &self.fix {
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
        fix: fix.map(Cow::Borrowed),
    })
}

/// [`refuse`] with a fix built for the statement.
pub(crate) fn refuse_with(text: &str, feature: &'static str, span: Span, fix: String) -> Error {
    let (line, column) = span.line_column(text);
    Error::Unsupported(Unsupported {
        feature,
        span,
        line,
        column,
        fix: Some(Cow::Owned(fix)),
    })
}

/// A Cypher parser behind this crate's own types.
pub trait Frontend {
    /// The crate and version, for error reports and the parser harness.
    fn name(&self) -> &'static str;

    /// Parse `text` into this crate's tree. The limits have been checked already.
    fn parse(&self, text: &str, limits: &Limits) -> Result<ast::Query, Error>;

    /// Parse a read or a schema command. A frontend without schema commands keeps this default.
    fn parse_statement(&self, text: &str, limits: &Limits) -> Result<ast::Statement, Error> {
        self.parse(text, limits).map(ast::Statement::Query)
    }
}

/// [`decypher`](https://crates.io/crates/decypher), pinned to 0.6.1.
#[derive(Debug, Clone, Copy, Default)]
pub struct Decypher;

impl Frontend for Decypher {
    fn name(&self) -> &'static str {
        "decypher 0.6.1"
    }

    fn parse(&self, text: &str, limits: &Limits) -> Result<ast::Query, Error> {
        let tree = decypher_tree(text, limits)?;
        from_decypher::lower(&tree).map_err(|r| from_decypher::to_error(text, r))
    }

    fn parse_statement(&self, text: &str, limits: &Limits) -> Result<ast::Statement, Error> {
        let tree = decypher_tree(text, limits)?;
        from_decypher::lower_statement(text, &tree).map_err(|r| from_decypher::to_error(text, r))
    }
}

fn decypher_tree(text: &str, limits: &Limits) -> Result<decypher::Query, Error> {
    let tree = decypher::parse(text).map_err(|e| {
        let span = e.span();
        Error::Syntax(SyntaxError::at(
            text,
            Span::new(span.start, span.end),
            e.kind().to_string(),
        ))
    })?;
    check_shape(text, &tree, limits)?;
    Ok(tree)
}

/// Counts what grows the work of the compiler faster than the text (clauses and hops), and finds
/// the first relationship that is written without a dash on both sides.
struct Shape<'t> {
    text: &'t str,
    clauses: usize,
    hops: usize,
    /// Byte offset of the first missing dash, and the byte range of its relationship.
    missing_dash: Option<(usize, usize, usize)>,
}

/// The dashes of the lexer of decypher: the ASCII one and its Unicode lookalikes.
fn is_dash(c: char) -> bool {
    matches!(
        c,
        '-' | '\u{AD}' | '\u{2010}'
            ..='\u{2015}' | '\u{2212}' | '\u{FE58}' | '\u{FE63}' | '\u{FF0D}'
    )
}

/// An arrowhead of the lexer of decypher on the left of a relationship.
fn is_left_head(c: char) -> bool {
    matches!(c, '<' | '\u{27E8}' | '\u{2329}' | '\u{FE64}' | '\u{FF1C}')
}

/// The offset of the first byte at or after `from` that is not a space or part of a comment
/// (`/* ... */`, `// ...` to the end of the line), as the parser skips them between the parts of an
/// arrow.
fn skip_trivia(text: &str, from: usize) -> usize {
    let mut at = from;
    loop {
        let rest = &text[at..];
        let trimmed = rest.trim_start();
        at += rest.len() - trimmed.len();
        if let Some(body) = trimmed.strip_prefix("/*") {
            at += 2 + body.find("*/").map_or(body.len(), |i| i + 2);
        } else if let Some(body) = trimmed.strip_prefix("//") {
            at += 2 + body.find('\n').map_or(body.len(), |i| i + 1);
        } else {
            return at;
        }
    }
}

/// Where the first dash is missing in the text of a relationship, `[<] - [detail] - [>]`, as a
/// byte offset into `rel`; `detail` is the range of its `[...]`.
///
/// The grammar of decypher 0.6.1 makes every part of the arrow optional, so it reads `(a)>(b)`,
/// `(a)->(b)` and `(a)-[r]>(b)` as relationships, and Neo4j gives a syntax error for each.
/// Checking the text once for every relationship replaces one check per shape. It can go when
/// decypher refuses them itself.
fn missing_dash(rel: &str, detail: Option<std::ops::Range<usize>>) -> Option<usize> {
    // The offset after the dash that starts at or after `from` (spaces skipped), or the offset
    // where the dash should have been.
    let dash_after = |from: usize| -> Result<usize, usize> {
        let at = skip_trivia(rel, from);
        match rel[at..].chars().next() {
            Some(c) if is_dash(c) => Ok(at + c.len_utf8()),
            _ => Err(at),
        }
    };
    let head = rel
        .chars()
        .next()
        .filter(|&c| is_left_head(c))
        .map_or(0, char::len_utf8);
    let first = match dash_after(head) {
        Ok(i) => i,
        Err(at) => return Some(at),
    };
    let second_from = match &detail {
        Some(d) => d.end,
        None => first,
    };
    dash_after(second_from).err()
}

impl<'t> Shape<'t> {
    fn new(text: &'t str) -> Self {
        Self {
            text,
            clauses: 0,
            hops: 0,
            missing_dash: None,
        }
    }
}

impl<'ast> decypher::ast::visit::Visit<'ast> for Shape<'_> {
    fn visit_match(&mut self, node: &'ast decypher::ast::clause::Match) {
        self.clauses += 1;
        decypher::ast::visit::walk_match(self, node);
    }
    fn visit_create(&mut self, node: &'ast decypher::ast::clause::Create) {
        self.clauses += 1;
        decypher::ast::visit::walk_create(self, node);
    }
    fn visit_merge(&mut self, node: &'ast decypher::ast::clause::Merge) {
        self.clauses += 1;
        decypher::ast::visit::walk_merge(self, node);
    }
    fn visit_delete(&mut self, node: &'ast decypher::ast::clause::Delete) {
        self.clauses += 1;
        decypher::ast::visit::walk_delete(self, node);
    }
    fn visit_set(&mut self, node: &'ast decypher::ast::clause::Set) {
        self.clauses += 1;
        decypher::ast::visit::walk_set(self, node);
    }
    fn visit_remove(&mut self, node: &'ast decypher::ast::clause::Remove) {
        self.clauses += 1;
        decypher::ast::visit::walk_remove(self, node);
    }
    fn visit_with(&mut self, node: &'ast decypher::ast::clause::With) {
        self.clauses += 1;
        decypher::ast::visit::walk_with(self, node);
    }
    fn visit_return(&mut self, node: &'ast decypher::ast::clause::Return) {
        self.clauses += 1;
        decypher::ast::visit::walk_return(self, node);
    }
    fn visit_unwind(&mut self, node: &'ast decypher::ast::clause::Unwind) {
        self.clauses += 1;
        decypher::ast::visit::walk_unwind(self, node);
    }
    fn visit_in_query_call(&mut self, node: &'ast decypher::ast::procedure::InQueryCall) {
        self.clauses += 1;
        decypher::ast::visit::walk_in_query_call(self, node);
    }
    fn visit_relationship_pattern(
        &mut self,
        node: &'ast decypher::ast::pattern::RelationshipPattern,
    ) {
        self.hops += 1;
        if self.missing_dash.is_none() {
            let (start, end) = (node.span.start, node.span.end);
            let detail = node
                .detail
                .as_ref()
                .map(|d| d.span.start - start..d.span.end - start);
            if let Some(at) = self
                .text
                .get(start..end)
                .and_then(|rel| missing_dash(rel, detail))
            {
                self.missing_dash = Some((start + at, start, end));
            }
        }
        decypher::ast::visit::walk_relationship_pattern(self, node);
    }
}

fn check_shape(text: &str, tree: &decypher::Query, limits: &Limits) -> Result<(), Error> {
    use decypher::ast::visit::Visit;
    let mut shape = Shape::new(text);
    shape.visit_query(tree);
    if let Some((at, start, end)) = shape.missing_dash {
        return Err(Error::Syntax(SyntaxError::at(
            text,
            Span::new(at, at + text[at..].chars().next().map_or(0, char::len_utf8)),
            format!(
                "the relationship `{}` needs a dash on both sides: write `-->`, `<--`, `--`, `-[:TYPE]->` or `<-[:TYPE]-`",
                &text[start..end]
            ),
        )));
    }
    let over = |what: &str, n: usize, max: usize, knob: &str| {
        Err(Error::Syntax(SyntaxError::at(
            text,
            Span::new(0, text.len()),
            format!(
                "the statement has {n} {what}, over the limit of {max} ({knob}); split it into several statements"
            ),
        )))
    };
    if shape.hops > limits.max_hops {
        return over("hops", shape.hops, limits.max_hops, "Limits::max_hops");
    }
    if shape.clauses > limits.max_clauses {
        return over(
            "clauses",
            shape.clauses,
            limits.max_clauses,
            "Limits::max_clauses",
        );
    }
    Ok(())
}

/// Parse a read or a schema command with `frontend`, after checking `limits`.
pub fn parse_statement_with(
    frontend: &dyn Frontend,
    text: &str,
    limits: &Limits,
) -> Result<ast::Statement, Error> {
    check_limits(text, limits)?;
    frontend.parse_statement(text, limits)
}

/// Parse a read or a schema command with the default parser and limits.
pub fn parse_statement(text: &str) -> Result<ast::Statement, Error> {
    parse_statement_with(&Decypher, text, &Limits::default())
}

fn check_limits(text: &str, limits: &Limits) -> Result<(), Error> {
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
    Ok(())
}

/// Parse `text` with `frontend`, after checking `limits`.
pub fn parse_with(
    frontend: &dyn Frontend,
    text: &str,
    limits: &Limits,
) -> Result<ast::Query, Error> {
    check_limits(text, limits)?;
    frontend.parse(text, limits)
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
    fn a_relationship_without_a_dash_is_a_syntax_error_at_the_missing_dash() {
        // `|` marks the byte where the first dash is missing.
        for marked in [
            "MATCH (a)|>(b) RETURN a",
            "MATCH (a)<|(b) RETURN a",
            "MATCH (a)-|(b) RETURN a",
            "MATCH (a)-|>(b) RETURN a",
            "MATCH (a)<-|(b) RETURN a",
            "MATCH (a)-[r]|>(b) RETURN a",
            "MATCH (a)<|[r]-(b) RETURN a",
            "MATCH (a)-[r]|(b) RETURN a",
            "MATCH (a)-[:T]->(b)|>(c) RETURN a",
            "MATCH (a)-->(b)-[:T]|>(c) RETURN a",
            "MATCH p = (a)|>(b) RETURN p",
            "MATCH (a) WHERE EXISTS { (a)|>(b) } RETURN a",
            "MATCH (a)\u{2014}|(b) RETURN a",
            "MATCH (a)-/* c */|>(b) RETURN a",
            "MATCH (a)-[:T]/* c */|>(b) RETURN a",
        ] {
            let q = marked.replace('|', "");
            let at = marked.find('|').unwrap();
            let e = syntax_error(&q);
            assert_eq!(e.span.start, at, "{q}: {e}");
            assert!(e.message.contains("dash on both sides"), "{q}: {e}");
        }
    }

    #[test]
    fn a_relationship_with_both_dashes_parses() {
        for rel in [
            "--",
            "-->",
            "<--",
            "<-->",
            "- -",
            "-/* c */-",
            "-[:T]/* c */->",
            "-[:T]// c\n->",
            "</* c */-/* c */-/* c */>",
            "-[r]-",
            "-[r]->",
            "<-[r]-",
            "<-[r]->",
            "-[:T*1..3]->",
            "\u{2014}\u{2014}",
        ] {
            let q = format!("MATCH (a){rel}(b) RETURN a");
            assert!(parse(&q).is_ok(), "{q}");
        }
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
        assert_eq!(p.start.labels[0].text, "Person");
        assert!(matches!(&p.start.properties, Some(Properties::Map(e)) if e[0].0.text == "id"));
        let (r1, b) = &p.steps[0];
        assert_eq!(r1.direction, Direction::Out);
        assert_eq!(
            r1.types.iter().map(|t| t.text.as_str()).collect::<Vec<_>>(),
            ["KNOWS", "LIKES"]
        );
        assert_eq!(r1.variable.as_ref().unwrap().text, "r");
        assert!(b.labels.is_empty() && b.variable.as_ref().unwrap().text == "b");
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
            (
                "MATCH p = allShortestPaths((a)-[*..5]-(b)) RETURN p",
                "read.all_shortest",
            ),
            ("CREATE p = (a)-[:R]->(b) RETURN a", "read.named_path"),
            ("MATCH (a:A|B) RETURN a", "read.match.multi_label"),
            ("RETURN [x IN [1, 2] | x * 2]", "read.list_comprehension"),
            (
                "MATCH (a) RETURN [(a)-->(b) | b.name]",
                "read.pattern_comprehension",
            ),
            ("RETURN all(x IN [1])", "read.quantifier"),
            ("RETURN reduce(s = 0, x IN [1] | s + x)", "read.reduce"),
            (
                "MATCH (a) WHERE EXISTS { MATCH (a)-->() } RETURN a",
                "read.where.exists_subquery",
            ),
            ("CALL db.labels() YIELD label RETURN label", "read.call"),
            ("MATCH (a) WHERE a:Person RETURN a", "ext.label_predicate"),
            ("RETURN [1, 2, 3][0..1]", "ext.list_slice"),
            (
                "MATCH (a) CALL { WITH a RETURN 1 AS one } RETURN one",
                "ext.call_subquery",
            ),
            (
                "MATCH (a) CALL (a) { RETURN a.x AS one } RETURN one",
                "ext.call_subquery",
            ),
            (
                "MATCH (n:Chunk) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS;",
                "ext.in_transactions",
            ),
            (
                "MATCH (n) CALL (n) { MATCH (m {k: '{'}) RETURN count(*) AS c } RETURN c",
                "ext.call_subquery",
            ),
            (
                "CREATE (n:Person {name: 'Ada'}) WITH n SET n.x = 1 WITH n RETURN n",
                "write.multipart",
            ),
            ("MERGE (n:Person) ON CREATE SET n:Admin", "write.set.label"),
            ("MATCH (n) SET n:Done", "write.set.label"),
            ("MATCH (n) REMOVE n:Done", "write.set.label"),
            ("MATCH (n) SET n.x = 1, n:Done", "write.set.label"),
            (
                "MATCH (n) WITH n SET n.x = 1 WITH n RETURN n",
                "write.multipart",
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

    fn schema(q: &str) -> Schema {
        match parse_statement(q) {
            Ok(Statement::Schema(s)) => s,
            other => panic!("{q}: expected a schema command, got {other:?}"),
        }
    }

    fn keys(s: &Schema) -> Vec<&str> {
        s.properties.iter().map(|p| p.text.as_str()).collect()
    }

    #[test]
    fn schema_commands_keep_label_type_and_keys() {
        let s = schema("CREATE INDEX entity_uuid IF NOT EXISTS FOR (n:Entity) ON (n.uuid)");
        assert_eq!(s.kind, SchemaKind::Index);
        assert_eq!(s.name.as_ref().unwrap().text, "entity_uuid");
        assert!(matches!(&s.target, SchemaTarget::Label(l) if l.text == "Entity"));
        assert_eq!(keys(&s), ["uuid"]);

        let s = schema(
            "CREATE INDEX entity_composite IF NOT EXISTS FOR (n :`__Entity__`) ON (n.name, n.user_id)",
        );
        assert!(matches!(&s.target, SchemaTarget::Label(l) if l.text == "__Entity__"));
        assert_eq!(keys(&s), ["name", "user_id"]);

        for q in [
            "CREATE INDEX created_at IF NOT EXISTS FOR ()-[e:RELATES_TO]-() ON (e.created_at)",
            "CREATE INDEX created_at IF NOT EXISTS FOR ()-[e:RELATES_TO]->() ON (e.created_at)",
            "CREATE RANGE INDEX created_at IF NOT EXISTS FOR ()<-[e:RELATES_TO]-() ON (e.created_at)",
        ] {
            let s = schema(q);
            assert!(
                matches!(&s.target, SchemaTarget::RelationshipType(t) if t.text == "RELATES_TO"),
                "{q}"
            );
            assert_eq!(keys(&s), ["created_at"], "{q}");
        }

        let s = schema("CREATE CONSTRAINT IF NOT EXISTS FOR (n:Entity) REQUIRE n.id IS UNIQUE;");
        assert_eq!((s.kind, s.name.is_none()), (SchemaKind::Unique, true));
        assert_eq!(keys(&s), ["id"]);
        let s =
            schema("create constraint c if not exists for (n:A) require (n.a, n.b) is node unique");
        assert_eq!(s.name.as_ref().unwrap().text, "c");
        assert_eq!(keys(&s), ["a", "b"]);
    }

    /// Read from the tree (#139): comments, case, quoting, and a trailing semicolon do not change
    /// what a command means, and a vector index covers one property.
    #[test]
    fn a_schema_command_reads_the_same_whatever_its_spelling() {
        let plain = schema("CREATE VECTOR INDEX v IF NOT EXISTS FOR (m:Memory) ON m.embedding");
        for spelled in [
            "create vector index v if not exists for (m:Memory) on (m.embedding);",
            "CREATE /* kind */ VECTOR INDEX `v` IF NOT EXISTS FOR (m:`Memory`) ON m.embedding // end",
            "CREATE VECTOR INDEX v\nIF NOT EXISTS\nFOR (m:Memory)\nON m.embedding",
        ] {
            let got = schema(spelled);
            let label = |s: &Schema| match &s.target {
                SchemaTarget::Label(n) => n.text.clone(),
                SchemaTarget::RelationshipType(n) => format!("[{}]", n.text),
            };
            assert_eq!(
                (
                    got.kind,
                    got.name.as_ref().map(|n| n.text.clone()),
                    label(&got)
                ),
                (
                    plain.kind,
                    plain.name.as_ref().map(|n| n.text.clone()),
                    label(&plain)
                ),
                "{spelled}"
            );
            assert_eq!(got.properties.len(), 1, "{spelled}");
        }
        for (q, row) in [
            (
                "CREATE VECTOR INDEX v IF NOT EXISTS FOR (m:Memory) ON (m.a, m.b)",
                "ext.schema",
            ),
            (
                "CREATE INDEX i IF NOT EXISTS FOR (m:A|B) ON (m.a)",
                "ext.schema",
            ),
            (
                "CREATE FULLTEXT INDEX i IF NOT EXISTS FOR (m:Memory) ON EACH [m.a] OPTIONS $o",
                "ext.schema",
            ),
            (
                "CREATE FULLTEXT INDEX i IF NOT EXISTS FOR (m:Memory) ON EACH [x.a]",
                "",
            ),
        ] {
            if row.is_empty() {
                assert!(matches!(parse_statement(q), Err(Error::Syntax(_))), "{q}");
            } else {
                match parse_statement(q) {
                    Err(Error::Unsupported(u)) => assert_eq!(u.feature, row, "{q}"),
                    other => panic!("{q}: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn schema_commands_outside_version_0_name_their_row() {
        let refused = |q: &str| match parse_statement(q) {
            Err(Error::Unsupported(u)) => {
                assert!(u.fix.is_some(), "{q}");
                u.feature
            }
            other => panic!("{q}: expected a refusal, got {other:?}"),
        };
        for (q, kind) in [
            (
                "DROP INDEX entity_id IF EXISTS",
                SchemaKind::DropIndex { if_exists: true },
            ),
            (
                "DROP CONSTRAINT entity_id IF EXISTS",
                SchemaKind::DropConstraint { if_exists: true },
            ),
            (
                "DROP INDEX vector",
                SchemaKind::DropIndex { if_exists: false },
            ),
            (
                "CREATE VECTOR INDEX entity IF NOT EXISTS FOR (m:__Entity__) ON m.embedding",
                SchemaKind::Vector,
            ),
            (
                "CREATE FULLTEXT INDEX s IF NOT EXISTS FOR (m:Memory) ON EACH [m.name, m.type]",
                SchemaKind::FullText,
            ),
        ] {
            assert_eq!(schema(q).kind, kind, "{q}");
        }
        let v = schema(
            "CREATE VECTOR INDEX e IF NOT EXISTS FOR (n:Entity) ON (n.embedding) OPTIONS \
             {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
        );
        assert_eq!(keys(&v), ["embedding"]);
        assert_eq!(
            v.options
                .iter()
                .map(|(k, v)| (k.text.as_str(), v.clone()))
                .collect::<Vec<_>>(),
            [
                ("vector.dimensions", SchemaValue::Integer(4)),
                (
                    "vector.similarity_function",
                    SchemaValue::String("cosine".into())
                )
            ]
        );
        for (q, id) in [
            ("DROP INDEX $name", "schema.drop.own"),
            (
                "CREATE VECTOR INDEX e IF NOT EXISTS FOR (n:E) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: toInteger($d)}}",
                "schema.index.vector_fulltext",
            ),
            (
                "SHOW VECTOR INDEXES YIELD name, options RETURN name AS name, options AS options",
                "schema.show",
            ),
            ("SHOW INDEXES YIELD name RETURN name", "schema.show"),
            (
                "CREATE TEXT INDEX t IF NOT EXISTS FOR (n:Entity) ON (n.id)",
                "ext.schema",
            ),
            (
                "CREATE POINT INDEX t IF NOT EXISTS FOR (n:Entity) ON (n.id)",
                "ext.schema",
            ),
            (
                "CREATE VECTOR INDEX i IF NOT EXISTS FOR (n:A) ON n.e WITH [n.p]",
                "schema.index.vector_fulltext",
            ),
            (
                "CREATE INDEX i IF NOT EXISTS FOR (n:Person) ON (n.name) OPTIONS {indexProvider: 'range-1.0'}",
                "schema.index.create",
            ),
        ] {
            assert_eq!(refused(q), id, "{q}");
        }
        assert!(matches!(
            parse_statement("CREATE CONSTRAINT IF NOT EXISTS ON (n:Entity) ASSERT n.id IS UNIQUE"),
            Err(Error::Syntax(_))
        ));
        // the graph schema constraints are read, with what they say (#511); a constraint without
        // IF NOT EXISTS is read too, and the compiler of schema commands refuses it
        for (q, kind, ty) in [
            (
                "CREATE CONSTRAINT FOR (n:Person) REQUIRE n.id IS NODE KEY",
                SchemaKind::Key,
                None,
            ),
            (
                "CREATE CONSTRAINT c IF NOT EXISTS FOR (n:Person) REQUIRE n.id IS NOT NULL",
                SchemaKind::NotNull,
                None,
            ),
            (
                "CREATE CONSTRAINT FOR (n:Person) REQUIRE n.id IS :: INTEGER",
                SchemaKind::Type,
                Some("INTEGER"),
            ),
            (
                "CREATE CONSTRAINT c FOR (n:Person) REQUIRE n.id IS UNIQUE",
                SchemaKind::Unique,
                None,
            ),
        ] {
            let s = schema(q);
            assert_eq!((s.kind, s.type_name.as_deref()), (kind, ty), "{q}");
        }
        assert!(!schema("CREATE CONSTRAINT c FOR (n:Person) REQUIRE n.id IS UNIQUE").if_not_exists);
        // a read is a read
        assert!(matches!(
            parse_statement("MATCH (n) RETURN n"),
            Ok(Statement::Query(_))
        ));
    }

    /// decypher 0.5.0 and later parse Cypher 25, which 0.4.1 answered with a syntax error at the first
    /// word it did not know. Each construct that is not built is now a syntax error that says
    /// what it is and what to write instead, and none is read as something else.
    #[test]
    fn cypher_25_constructs_are_named_and_not_built() {
        for (q, said) in [
            (
                "MATCH (n) RETURN n AS x NEXT MATCH (m) RETURN m AS y",
                "NEXT is Cypher 25",
            ),
            (
                "WHEN $x THEN RETURN 1 AS a ELSE RETURN 2 AS a",
                "WHEN is Cypher 25",
            ),
            (
                "MATCH (n) RETURN n.x AS x GROUP BY n.x",
                "GROUP BY is Cypher 25",
            ),
            ("MATCH (n) FINISH", "FINISH is not openCypher"),
            (
                "MATCH (n) RETURN s'hi {n.x}' AS s",
                "interpolated strings are Cypher 25",
            ),
            (
                "MATCH DIFFERENT RELATIONSHIPS (a)-->(b) RETURN a",
                "match modes",
            ),
            (
                "@Description(\"x\") MATCH (n) RETURN n",
                "a query annotation",
            ),
            (
                "RETURN 1 IS BEFORE 2 AS x",
                "IS BEFORE is Cypher 25, not openCypher; use <",
            ),
            (
                "RETURN 1 IS NOT BEFORE 2 AS x",
                "IS NOT BEFORE is Cypher 25, not openCypher; use >=",
            ),
            (
                "RETURN 1 IS AFTER 2 AS x",
                "IS AFTER is Cypher 25, not openCypher; use >",
            ),
            ("RETURN 1 IS NOT AFTER 2 AS x", "use <="),
            (
                "RETURN 1 IS SAME INSTANT 2 AS x",
                "IS SAME INSTANT is Cypher 25, not openCypher; use =",
            ),
            ("RETURN 1 IS NOT SAME INSTANT 2 AS x", "use <>"),
        ] {
            match parse(q) {
                Err(Error::Syntax(e)) => {
                    assert!(e.to_string().contains(said), "{q}: {e}");
                }
                other => panic!("{q}: expected a syntax error naming Cypher 25, got {other:?}"),
            }
        }
    }

    #[test]
    fn show_after_another_clause_is_located() {
        let q = "MATCH (n) SHOW FUNCTIONS YIELD name RETURN name";
        let Err(Error::Unsupported(u)) = parse(q) else {
            panic!("{q}: {:?}", parse(q))
        };
        assert_eq!(u.feature, "schema.show", "{u}");
        assert_eq!((u.line, u.column), (1, 11), "{u}");
    }

    #[test]
    fn vector_filter_properties_are_refused_with_the_fix() {
        let Err(Error::Unsupported(u)) =
            parse_statement("CREATE VECTOR INDEX i IF NOT EXISTS FOR (n:A) ON n.e WITH [n.p]")
        else {
            panic!()
        };
        assert!(u.fix.as_deref().unwrap().contains("WITH"), "{u}");
    }

    #[test]
    fn a_refusal_points_at_the_construct() {
        let q = "MATCH (a)\nWHERE a.name =~ 'A.*'\nRETURN a";
        let Err(Error::Unsupported(u)) = parse(q) else {
            panic!()
        };
        assert_eq!((u.line, u.column), (2, 7), "{u}");
        assert!(u.fix.as_deref().unwrap().contains("STARTS WITH"));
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
        let wide = Limits {
            max_bytes: q.len(),
            ..Limits::default()
        };
        if let Err(e) = parse_with(&Decypher, &q, &wide) {
            assert!(!e.to_string().contains("over the limit"), "{e}");
        }
    }

    #[test]
    fn a_long_chain_of_hops_or_clauses_is_refused_with_the_limit_and_a_fix() {
        let hops = |n: usize| format!("MATCH (n){}RETURN n", "-[]->()".repeat(n));
        let at = Limits::default().max_hops;
        assert!(parse_with(&Decypher, &hops(at), &Limits::default()).is_ok());
        let e = syntax_error(&hops(at + 1));
        assert!(
            e.message
                .contains("over the limit of 64 (Limits::max_hops)"),
            "{e}"
        );
        assert!(e.message.contains("split it"), "{e}");
        let with = |n: usize| format!("WITH 1 AS x {}RETURN x", "WITH x ".repeat(n));
        let at = Limits::default().max_clauses;
        // the first WITH and the RETURN count too
        assert!(parse_with(&Decypher, &with(at - 2), &Limits::default()).is_ok());
        let e = syntax_error(&with(at - 1));
        assert!(e.message.contains("Limits::max_clauses"), "{e}");
        let loose = Limits {
            max_hops: 1_000,
            ..Limits::default()
        };
        assert!(parse_with(&Decypher, &hops(at + 1), &loose).is_ok());
    }

    #[test]
    fn deep_nesting_is_an_error_and_not_a_crash() {
        let q = format!("RETURN {}1{}", "(".repeat(20_000), ")".repeat(20_000));
        let wide = Limits {
            max_bytes: q.len(),
            ..Limits::default()
        };
        assert!(parse_with(&Decypher, &q, &wide).is_err());
    }

    /// A stand-in parser, to show that callers depend on the trait only.
    struct RejectAll;
    impl Frontend for RejectAll {
        fn name(&self) -> &'static str {
            "reject-all"
        }
        fn parse(&self, text: &str, _limits: &Limits) -> Result<Query, Error> {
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
