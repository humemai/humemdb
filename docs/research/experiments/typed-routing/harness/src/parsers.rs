//! Parse one statement with one parser and print its tree back with brackets around every expression.

use std::ops::ControlFlow;

pub const PARSERS: [&str; 3] = ["sqlite3-parser", "sqlparser", "syntaqlite"];

/// `Ok(printed)`, or `Err(why the parser refused the text)`.
pub fn print(parser: &str, sql: &str) -> Result<String, String> {
    match parser {
        "sqlite3-parser" => lemon(sql),
        "sqlparser" => datafusion(sql),
        "syntaqlite" => syntaqlite(sql),
        _ => panic!("unknown parser {parser}"),
    }
}

fn lemon(sql: &str) -> Result<String, String> {
    use fallible_iterator::FallibleIterator as _;
    use sqlite3_parser::{Bump, lexer::sql::Parser};
    let bump = Bump::new();
    let mut p = Parser::new(&bump, sql.as_bytes());
    let mut out = Vec::new();
    loop {
        match p.next() {
            Ok(Some(c)) => out.push(c.to_string()),
            Ok(None) => break,
            Err(e) => return Err(e.to_string()),
        }
    }
    one(out)
}

fn one(mut v: Vec<String>) -> Result<String, String> {
    match v.len() {
        1 => Ok(v.remove(0)),
        n => Err(format!("{n} statements")),
    }
}

fn datafusion(sql: &str) -> Result<String, String> {
    use sqlparser::ast::{Expr, visit_expressions_mut};
    let d = sqlparser::dialect::SQLiteDialect {};
    let mut s = sqlparser::parser::Parser::parse_sql(&d, sql).map_err(|e| e.to_string())?;
    // post-order, so a bracket is not visited again
    let _ = visit_expressions_mut(&mut s, |e: &mut Expr| {
        let inner = std::mem::replace(e, Expr::Identifier("x".into()));
        *e = Expr::Nested(Box::new(inner));
        ControlFlow::<()>::Continue(())
    });
    one(s.iter().map(ToString::to_string).collect())
}

fn syntaqlite(sql: &str) -> Result<String, String> {
    use syntaqlite_syntax::{ParseOutcome, Parser, ParserConfig};
    let p = Parser::with_config(&ParserConfig::default().with_collect_node_extents(true));
    let mut session = p.parse(sql);
    let mut out = Vec::new();
    loop {
        match session.next() {
            ParseOutcome::Ok(st) => {
                let st = st.erase();
                let root = st.root_id();
                let printed = match st.node_range(root) {
                    Some(r) => format!(
                        "{}{}{}",
                        &sql[..r.start.as_usize()],
                        tree::render(&st, sql, root),
                        &sql[r.end.as_usize()..]
                    ),
                    None => {
                        SKIPPED.store(true, std::sync::atomic::Ordering::Relaxed);
                        sql.to_string()
                    }
                };
                out.push(printed);
            }
            ParseOutcome::Err(e) => return Err(e.message().to_string()),
            ParseOutcome::Done => break,
        }
    }
    one(out)
}

/// Set when syntaqlite's renderer left a part of a statement as it was written.
pub static SKIPPED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// syntaqlite has no printer. Operators are written again from their fields in the tree (operator,
/// negation, operands); every other node keeps its source text with its children replaced.
mod tree {
    use syntaqlite_syntax::any::{AnyNodeId, AnyParsedStatement};
    use syntaqlite_syntax::nodes::{BinaryOp, Expr, InExprSource, IsOp, LikeKeyword, UnaryOp};
    use syntaqlite_syntax::typed::GrammarNodeType;

    fn splice(st: &AnyParsedStatement<'_>, src: &str, id: AnyNodeId) -> String {
        let r = st.node_range(id).expect("extent");
        let (start, end) = (r.start.as_usize(), r.end.as_usize());
        let mut kids: Vec<(usize, usize, AnyNodeId)> = Vec::new();
        for k in st.child_node_ids(id) {
            if k.is_null() {
                continue;
            }
            if let Some(r) = st.node_range(k) {
                kids.push((r.start.as_usize(), r.end.as_usize(), k));
            }
        }
        kids.sort_by_key(|k| (k.0, k.1));
        let mut out = String::new();
        let mut at = start;
        for (a, b, k) in kids {
            if a < at || b > end {
                // this child keeps its source text: a part that is not checked
                super::SKIPPED.store(true, std::sync::atomic::Ordering::Relaxed);
                continue;
            }
            out.push_str(&src[at..a]);
            out.push_str(&render(st, src, k));
            at = b;
        }
        out.push_str(&src[at..end]);
        out
    }

    /// An expression's extent also covers the words of a rule that passes the expression up as it
    /// is (`WHERE x`, `ELSE x`, `FILTER (WHERE x)`). How many bytes of them are before and after it.
    fn clause_words(text: &str) -> (usize, usize) {
        let skip_space = |mut at: usize| {
            while text[at..].starts_with(|c: char| c.is_ascii_whitespace()) {
                at += 1;
            }
            at
        };
        let word = |at: usize, w: &str| {
            let end = at + w.len();
            (text.len() > end
                && text.as_bytes()[at..end].eq_ignore_ascii_case(w.as_bytes())
                && !text.as_bytes()[end].is_ascii_alphanumeric()
                && text.as_bytes()[end] != b'_')
                .then(|| skip_space(end))
        };
        for w in ["WHERE", "ON", "HAVING", "ELSE", "ESCAPE", "OFFSET", "LIMIT"] {
            if let Some(at) = word(0, w) {
                return (at, 0);
            }
        }
        if let Some(at) = word(0, "FILTER")
            && text[at..].starts_with('(')
            && let Some(at) = word(skip_space(at + 1), "WHERE")
        {
            return (at, 1);
        }
        (0, 0)
    }

    pub fn render(st: &AnyParsedStatement<'_>, src: &str, id: AnyNodeId) -> String {
        let Some(expr) = Expr::from_result(st, id) else {
            return splice(st, src, id);
        };
        // a column needs no bracket, and the names of `USING (a, b)` and `WITH c(n)` are column
        // nodes where SQL allows none
        if let Expr::ColumnRef(_) = expr {
            return splice(st, src, id);
        }
        let r = |e: Option<Expr<'_>>| {
            e.map(|e| render(st, src, e.node_id().into()))
                .unwrap_or_default()
        };
        let not = |n: bool| if n { "NOT " } else { "" };
        let text = match expr {
            Expr::BinaryExpr(n) => {
                let op = match n.op() {
                    BinaryOp::Plus => "+",
                    BinaryOp::Minus => "-",
                    BinaryOp::Star => "*",
                    BinaryOp::Slash => "/",
                    BinaryOp::Rem => "%",
                    BinaryOp::Lt => "<",
                    BinaryOp::Gt => ">",
                    BinaryOp::Le => "<=",
                    BinaryOp::Ge => ">=",
                    BinaryOp::Eq => "=",
                    BinaryOp::Ne => "!=",
                    BinaryOp::And => "AND",
                    BinaryOp::Or => "OR",
                    BinaryOp::BitAnd => "&",
                    BinaryOp::BitOr => "|",
                    BinaryOp::Lshift => "<<",
                    BinaryOp::Rshift => ">>",
                    BinaryOp::Concat => "||",
                    BinaryOp::Ptr => "->",
                    BinaryOp::Ptr2 => "->>",
                    BinaryOp::NeAngle => "<>",
                    BinaryOp::EqDouble => "==",
                };
                format!("{} {op} {}", r(n.left()), r(n.right()))
            }
            Expr::UnaryExpr(n) => {
                let op = match n.op() {
                    UnaryOp::Minus => "-",
                    UnaryOp::Plus => "+",
                    UnaryOp::BitNot => "~",
                    UnaryOp::Not => "NOT",
                };
                format!("{op} {}", r(n.operand()))
            }
            Expr::IsExpr(n) => {
                let l = r(n.left());
                match n.op() {
                    IsOp::Is => format!("{l} IS {}", r(n.right())),
                    IsOp::IsNot => format!("{l} IS NOT {}", r(n.right())),
                    IsOp::IsNull => format!("{l} ISNULL"),
                    IsOp::NotNull => format!("{l} NOTNULL"),
                    IsOp::NotNullSpaced => format!("{l} NOT NULL"),
                    IsOp::IsNotDistinct => format!("{l} IS NOT DISTINCT FROM {}", r(n.right())),
                    IsOp::IsDistinct => format!("{l} IS DISTINCT FROM {}", r(n.right())),
                }
            }
            Expr::BetweenExpr(n) => format!(
                "{} {}BETWEEN {} AND {}",
                r(n.operand()),
                not(n.negated()),
                r(n.low()),
                r(n.high())
            ),
            Expr::LikeExpr(n) => {
                let kw = match n.keyword() {
                    LikeKeyword::Like => "LIKE",
                    LikeKeyword::Glob => "GLOB",
                    LikeKeyword::Match => "MATCH",
                    LikeKeyword::Regexp => "REGEXP",
                };
                let esc = match n.escape() {
                    Some(e) => format!(" ESCAPE {}", r(Some(e))),
                    None => String::new(),
                };
                format!(
                    "{} {}{kw} {}{esc}",
                    r(n.operand()),
                    not(n.negated()),
                    r(n.pattern())
                )
            }
            Expr::InExpr(n) => match n.source() {
                Some(InExprSource::ExprList(list)) => {
                    let items: Vec<String> = list.iter().map(|e| r(Some(e))).collect();
                    format!(
                        "{} {}IN ({})",
                        r(n.operand()),
                        not(n.negated()),
                        items.join(", ")
                    )
                }
                _ => unworded(st, src, id),
            },
            Expr::CollateExpr(n) => format!("{} COLLATE {}", r(n.expr()), n.collation()),
            Expr::CastExpr(n) => format!("CAST({} AS {})", r(n.expr()), n.type_name()),
            _ => unworded(st, src, id),
        };
        let Some(r) = st.node_range(id) else {
            return format!("({text})");
        };
        let full = &src[r.start.as_usize()..r.end.as_usize()];
        let (before, after) = clause_words(full);
        format!("{}({text}){}", &full[..before], &full[full.len() - after..])
    }

    /// `splice` without the clause words, which `render` writes outside the bracket.
    fn unworded(st: &AnyParsedStatement<'_>, src: &str, id: AnyNodeId) -> String {
        let whole = splice(st, src, id);
        let (before, after) = clause_words(&whole);
        whole[before..whole.len() - after].to_string()
    }
}
