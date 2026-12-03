//! The `decypher` frontend: its tree lowered into [`ast`](super::ast), with refusals.
//!
//! The only file of the crate that names `decypher`. A construct outside the version 0 read
//! subset is refused here with the id of its row in `docs/research/cypher-support-matrix.csv`
//! (or the `ext.*` id that the agent corpus classifier uses when the matrix has no row), and a
//! form that `decypher` accepts but openCypher does not (GQL and newer Neo4j syntax) is a
//! syntax error, following the decision that the grammar is standard openCypher.

use super::ast::*;
use super::{Span, refuse};
use decypher::ast::clause as dc;
use decypher::ast::expr as de;
use decypher::ast::names as dn;
use decypher::ast::pattern as dp;
use decypher::ast::procedure as dpr;
use decypher::ast::query as dq;
use decypher::ast::schema as dsc;

/// Why a construct was not lowered.
pub(super) enum Refusal {
    /// A matrix or corpus id, where, and the fix when one is known.
    Feature(&'static str, Span, Option<&'static str>),
    /// Accepted by the parser crate, but not openCypher. The text names the openCypher form.
    NotOpenCypher(&'static str, Span),
}

type R<T> = Result<T, Refusal>;

const WRITE_FIX: Option<&str> = Some(
    "of the writes, CREATE, MERGE, SET, REMOVE, DELETE, and DETACH DELETE are built; write to the mapped table in SQL, in the same transaction if you like",
);
const MULTIPART_FIX: &str = "end the statement after its writes and an optional RETURN: split it into statements in one transaction block";

fn sp(s: decypher::Span) -> Span {
    Span::new(s.start, s.end)
}

fn name(s: &dn::SymbolicName) -> Name {
    Name {
        text: s.name.clone(),
        span: sp(s.span),
    }
}

fn var(v: &dn::Variable) -> Name {
    name(&v.name)
}

pub(super) fn lower(q: &decypher::Query) -> R<Query> {
    let mut clauses = Vec::new();
    match q.statements.as_slice() {
        [one] => body(&one.body, &mut clauses)?,
        [_, second, ..] => {
            return Err(Refusal::Feature(
                "read.union",
                body_span(&second.body),
                Some("send one statement at a time"),
            ));
        }
        [] => return Err(Refusal::NotOpenCypher("an empty query", sp(q.span))),
    }
    Ok(Query {
        clauses,
        span: sp(q.span),
    })
}

/// A read, or one of the schema commands that version 0 builds.
pub(super) fn lower_statement(text: &str, q: &decypher::Query) -> R<Statement> {
    match q.statements.as_slice() {
        [s] if matches!(&s.body, dq::QueryBody::SchemaCommand(c) if !is_administration(c)) => {
            schema(text).map(Statement::Schema)
        }
        _ => lower(q).map(Statement::Query),
    }
}

// -- schema commands ---------------------------------------------------------------------------
//
// decypher keeps neither the label nor the property keys of a schema command in its tree
// (`CreateIndex::target` is the variable, `kind` is always `None`), so the command is read from
// its tokens, which come from decypher's own lexer: comments, quoting and case are handled there.

const SCHEMA_FIX: Option<&str> = Some(
    "version 0 builds CREATE [FULLTEXT | VECTOR] INDEX ... IF NOT EXISTS FOR (n:Label) ON ..., \
     CREATE CONSTRAINT ... IF NOT EXISTS FOR (n:Label) REQUIRE n.key IS UNIQUE, and DROP INDEX or \
     DROP CONSTRAINT name [IF EXISTS]; create other indexes in SQL",
);

const NAME_FIX: &str = "write the name: a schema command takes no parameters, since SQLite \
                        cannot bind a name in a CREATE or a DROP";

/// A token of a schema command: its text (unquoted for a quoted name), whether it was quoted,
/// and where it is.
struct Tok {
    text: String,
    quoted: bool,
    span: Span,
}

impl Tok {
    fn is(&self, word: &str) -> bool {
        !self.quoted && self.text.eq_ignore_ascii_case(word)
    }
}

fn tokens(text: &str) -> Vec<Tok> {
    use decypher::cst::AstNode;
    use decypher::syntax::SyntaxKind as K;
    let parse = decypher::parse_cst(text);
    let mut out: Vec<Tok> = parse
        .tree()
        .syntax()
        .descendants_with_tokens()
        .filter_map(|e| e.into_token())
        .filter(|t| !matches!(t.kind(), K::WHITESPACE | K::COMMENT))
        .map(|t| {
            let r = t.text_range();
            let span = Span::new(usize::from(r.start()), usize::from(r.end()));
            let raw = t.text();
            match raw.strip_prefix('`').and_then(|s| s.strip_suffix('`')) {
                Some(inner) => Tok {
                    text: inner.replace("``", "`"),
                    quoted: true,
                    span,
                },
                None => Tok {
                    text: raw.to_owned(),
                    quoted: false,
                    span,
                },
            }
        })
        .collect();
    if out.last().is_some_and(|t| t.is(";")) {
        out.pop();
    }
    out
}

struct Cursor<'a> {
    toks: &'a [Tok],
    at: usize,
    end: Span,
}

impl Cursor<'_> {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn here(&self) -> Span {
        self.peek().map_or(self.end, |t| t.span)
    }

    fn eat(&mut self, word: &str) -> bool {
        if self.peek().is_some_and(|t| t.is(word)) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, word: &str) -> R<()> {
        if self.eat(word) {
            Ok(())
        } else {
            Err(Refusal::Feature("ext.schema", self.here(), SCHEMA_FIX))
        }
    }

    /// A name: quoted, or a word that is not one of the command's keywords.
    fn name(&mut self) -> R<Name> {
        match self.peek() {
            Some(t)
                if t.quoted
                    || t.text
                        .chars()
                        .next()
                        .is_some_and(|c| c.is_alphabetic() || c == '_') =>
            {
                let n = Name {
                    text: t.text.clone(),
                    span: t.span,
                };
                self.at += 1;
                Ok(n)
            }
            _ => Err(Refusal::Feature("ext.schema", self.here(), SCHEMA_FIX)),
        }
    }

    /// A literal value of `OPTIONS`: an integer, a string, or a boolean.
    fn value(&mut self, row: &'static str) -> R<SchemaValue> {
        let Some(t) = self.peek() else {
            return Err(Refusal::Feature("ext.schema", self.here(), SCHEMA_FIX));
        };
        let raw = t.text.as_str();
        let v = if let Ok(i) = raw.parse::<i64>() {
            SchemaValue::Integer(i)
        } else if !t.quoted
            && raw.len() >= 2
            && (raw.starts_with('\'') && raw.ends_with('\'')
                || raw.starts_with('"') && raw.ends_with('"'))
        {
            SchemaValue::String(
                raw[1..raw.len() - 1]
                    .replace("\\'", "'")
                    .replace("\\\"", "\"")
                    .replace("\\\\", "\\"),
            )
        } else if t.is("true") || t.is("false") {
            SchemaValue::Boolean(t.is("true"))
        } else {
            return Err(Refusal::Feature(
                row,
                t.span,
                Some(
                    "write each option as a literal: a schema command takes no parameters or \
                     expressions, since SQLite cannot bind them in a CREATE",
                ),
            ));
        };
        self.at += 1;
        Ok(v)
    }

    /// `v.key`, with `v` the variable of the `FOR` pattern.
    fn property(&mut self, var: &Name) -> R<Name> {
        let v = self.name()?;
        if v.text != var.text {
            return Err(Refusal::NotOpenCypher(
                "the property must belong to the variable of the FOR pattern",
                v.span,
            ));
        }
        self.expect(".")?;
        self.name()
    }
}

fn schema(text: &str) -> R<Schema> {
    let toks = tokens(text);
    let end = Span::new(text.len(), text.len());
    let span = match (toks.first(), toks.last()) {
        (Some(a), Some(b)) => Span::new(a.span.start, b.span.end),
        _ => end,
    };
    let mut c = Cursor {
        toks: &toks,
        at: 0,
        end,
    };
    if c.eat("DROP") {
        let constraint = if c.eat("INDEX") {
            false
        } else if c.eat("CONSTRAINT") {
            true
        } else {
            return Err(Refusal::Feature("ext.schema", c.here(), SCHEMA_FIX));
        };
        if c.peek().is_some_and(|t| t.is("$")) {
            return Err(Refusal::Feature(
                "schema.drop.own",
                c.here(),
                Some(NAME_FIX),
            ));
        }
        let name = c.name()?;
        let if_exists = c.eat("IF");
        if if_exists {
            c.expect("EXISTS")?;
        }
        if c.peek().is_some() {
            return Err(Refusal::Feature("ext.schema", c.here(), SCHEMA_FIX));
        }
        return Ok(Schema {
            kind: if constraint {
                SchemaKind::DropConstraint { if_exists }
            } else {
                SchemaKind::DropIndex { if_exists }
            },
            name: Some(name.clone()),
            target: SchemaTarget::Label(name),
            properties: Vec::new(),
            options: Vec::new(),
            span,
        });
    }
    c.expect("CREATE")?;
    let kind_word = c.here();
    let search_kind = if c.eat("FULLTEXT") {
        Some(SchemaKind::FullText)
    } else if c.eat("VECTOR") {
        Some(SchemaKind::Vector)
    } else {
        None
    };
    for (word, id, fix) in [
        (
            "TEXT",
            "ext.schema",
            "SQLite has one index kind; send CREATE INDEX (a range index)",
        ),
        (
            "POINT",
            "ext.schema",
            "point values are later; send CREATE INDEX on other properties",
        ),
        (
            "LOOKUP",
            "ext.schema",
            "label and type lookups need no index here: a label is a table",
        ),
    ] {
        if c.eat(word) {
            return Err(Refusal::Feature(id, kind_word, Some(fix)));
        }
    }
    if search_kind.is_none() {
        c.eat("RANGE");
    }
    let kind = if c.eat("INDEX") {
        search_kind.unwrap_or(SchemaKind::Index)
    } else if search_kind.is_none() && c.eat("CONSTRAINT") {
        SchemaKind::Unique
    } else {
        return Err(Refusal::Feature("ext.schema", c.here(), SCHEMA_FIX));
    };
    let row = match kind {
        SchemaKind::Index => "schema.index.create",
        SchemaKind::Unique => "schema.constraint.unique",
        _ => "schema.index.vector_fulltext",
    };
    if c.peek().is_some_and(|t| t.is("$")) {
        return Err(Refusal::Feature(row, c.here(), Some(NAME_FIX)));
    }
    let name = match c.peek() {
        Some(t) if t.is("IF") || t.is("FOR") || t.is("ON") => None,
        _ => Some(c.name()?),
    };
    let if_not_exists = c.eat("IF");
    if if_not_exists {
        c.expect("NOT")?;
        c.expect("EXISTS")?;
    }
    if c.peek().is_some_and(|t| t.is("ON")) && kind == SchemaKind::Unique {
        return Err(Refusal::NotOpenCypher(
            "CREATE CONSTRAINT ... ON ... ASSERT is the Neo4j 4 form; write FOR ... REQUIRE",
            c.here(),
        ));
    }
    if !if_not_exists {
        return Err(Refusal::Feature(
            row,
            span,
            Some(
                "add IF NOT EXISTS: without it Neo4j's error depends on what exists already, \
                 which compile() cannot see",
            ),
        ));
    }
    c.expect("FOR")?;
    c.expect("(")?;
    let (var, target) = if c.eat(")") {
        // ()-[r:TYPE]-() with any arrow heads
        while !c.eat("[") {
            if c.peek().is_none() {
                return Err(Refusal::Feature("ext.schema", c.here(), SCHEMA_FIX));
            }
            c.at += 1;
        }
        let var = c.name()?;
        c.expect(":")?;
        let t = c.name()?;
        c.expect("]")?;
        while !c.eat("(") {
            if c.peek().is_none() {
                return Err(Refusal::Feature("ext.schema", c.here(), SCHEMA_FIX));
            }
            c.at += 1;
        }
        c.expect(")")?;
        (var, SchemaTarget::RelationshipType(t))
    } else {
        let var = c.name()?;
        c.expect(":")?;
        let l = c.name()?;
        c.expect(")")?;
        (var, SchemaTarget::Label(l))
    };
    let mut properties = Vec::new();
    match kind {
        SchemaKind::Index => {
            c.expect("ON")?;
            c.expect("(")?;
            loop {
                properties.push(c.property(&var)?);
                if !c.eat(",") {
                    break;
                }
            }
            c.expect(")")?;
        }
        SchemaKind::Unique => {
            c.expect("REQUIRE")?;
            if c.eat("(") {
                loop {
                    properties.push(c.property(&var)?);
                    if !c.eat(",") {
                        break;
                    }
                }
                c.expect(")")?;
            } else {
                properties.push(c.property(&var)?);
            }
            c.expect("IS")?;
            let _ = c.eat("NODE") || c.eat("REL") || c.eat("RELATIONSHIP");
            if !c.eat("UNIQUE") {
                return Err(Refusal::Feature(
                    "ext.schema",
                    c.here(),
                    Some(
                        "only uniqueness constraints are built; keep NOT NULL, keys and types \
                         in the table definition",
                    ),
                ));
            }
        }
        SchemaKind::FullText => {
            c.expect("ON")?;
            c.expect("EACH")?;
            c.expect("[")?;
            loop {
                properties.push(c.property(&var)?);
                if !c.eat(",") {
                    break;
                }
            }
            c.expect("]")?;
        }
        SchemaKind::Vector => {
            c.expect("ON")?;
            if c.eat("(") {
                properties.push(c.property(&var)?);
                c.expect(")")?;
            } else {
                properties.push(c.property(&var)?);
            }
        }
        SchemaKind::DropIndex { .. } | SchemaKind::DropConstraint { .. } => {
            unreachable!("a DROP returned above")
        }
    }
    let mut options = Vec::new();
    if c.peek().is_some_and(|t| t.is("OPTIONS")) {
        if !matches!(kind, SchemaKind::FullText | SchemaKind::Vector) {
            return Err(Refusal::Feature(
                row,
                c.here(),
                Some("OPTIONS are not built; send the command without them"),
            ));
        }
        c.at += 1;
        c.expect("{")?;
        if !c.eat("}") {
            loop {
                let key = c.name()?;
                c.expect(":")?;
                if key.text == "indexConfig" {
                    c.expect("{")?;
                    if !c.eat("}") {
                        loop {
                            let k = c.name()?;
                            c.expect(":")?;
                            options.push((k, c.value(row)?));
                            if !c.eat(",") {
                                break;
                            }
                        }
                        c.expect("}")?;
                    }
                } else if key.text == "indexProvider" {
                    // the version of Neo4j's index; SQLite has one kind of each
                    c.value(row)?;
                } else {
                    return Err(Refusal::Feature(
                        row,
                        key.span,
                        Some(
                            "OPTIONS reads indexConfig (and ignores indexProvider); send the command without the rest",
                        ),
                    ));
                }
                if !c.eat(",") {
                    break;
                }
            }
            c.expect("}")?;
        }
    }
    if c.peek().is_some() {
        return Err(Refusal::Feature("ext.schema", c.here(), SCHEMA_FIX));
    }
    Ok(Schema {
        kind,
        name,
        target,
        properties,
        options,
        span,
    })
}

/// A command of the server (`SHOW`, users, databases), not an index or a constraint.
fn is_administration(c: &dsc::SchemaCommand) -> bool {
    matches!(c, dsc::SchemaCommand::Administration(_))
}

fn body_span(b: &dq::QueryBody) -> Span {
    match b {
        dq::QueryBody::SingleQuery(s) => single_span(s),
        _ => Span::default(),
    }
}

fn single_span(s: &dq::SingleQuery) -> Span {
    match &s.kind {
        dq::SingleQueryKind::SinglePart(p) => part_span(p),
        dq::SingleQueryKind::MultiPart(m) => m
            .parts
            .first()
            .map_or_else(|| part_span(&m.final_part), |p| sp(p.with.span)),
        dq::SingleQueryKind::Block(_) => Span::default(),
    }
}

fn part_span(p: &dq::SinglePartQuery) -> Span {
    match &p.body {
        dq::SinglePartBody::Return(r) => sp(r.span),
        _ => Span::default(),
    }
}

fn body(b: &dq::QueryBody, out: &mut Vec<Clause>) -> R<()> {
    match b {
        dq::QueryBody::SingleQuery(s) => single(s, out),
        dq::QueryBody::Composite(n) => composite(n, out),
        dq::QueryBody::Standalone(c) => {
            let items = match &c.yield_items {
                Some(dpr::YieldSpec::Items(i)) => Some(i),
                _ => None,
            };
            let mut call = call(&c.call, items, sp(c.span))?;
            if call.yields.is_empty() {
                // `YIELD *` or no `YIELD`: every field, in the procedure's order
                call.yields = ["node", "score"]
                    .map(|f| {
                        let n = Name {
                            text: f.into(),
                            span: call.span,
                        };
                        (n.clone(), n)
                    })
                    .to_vec();
            }
            let items = call
                .yields
                .iter()
                .map(|(_, v)| ProjectionItem {
                    expression: Expr {
                        kind: ExprKind::Variable(v.text.clone()),
                        span: v.span,
                    },
                    alias: None,
                    text: v.text.clone(),
                })
                .collect();
            let span = call.span;
            out.push(Clause::Call(call));
            out.push(Clause::Return(Projection {
                distinct: false,
                star: false,
                items,
                order_by: Vec::new(),
                skip: None,
                limit: None,
                where_clause: None,
                span,
            }));
            Ok(())
        }
        dq::QueryBody::SchemaCommand(dsc::SchemaCommand::Administration(a))
            if a.text.trim_start().to_ascii_uppercase().starts_with("SHOW") =>
        {
            Err(Refusal::Feature(
                "schema.show",
                sp(a.span),
                Some("read the SQLite catalog (sqlite_schema) instead"),
            ))
        }
        dq::QueryBody::SchemaCommand(_) => Err(Refusal::Feature(
            "ext.schema",
            Span::default(),
            Some("a schema command is not a query; compile() and syntax::parse_statement take it"),
        )),
        dq::QueryBody::Show(_) => Err(Refusal::Feature(
            "schema.show",
            Span::default(),
            Some("read the SQLite catalog (sqlite_schema) instead"),
        )),
        dq::QueryBody::Use(_) => Err(Refusal::NotOpenCypher(
            "USE is not openCypher; the mapping names the tables",
            Span::default(),
        )),
    }
}

/// `UNION`, `NEXT`, and `WHEN` around queries: only a lone query with none of them is built.
fn composite(n: &dq::NextStatement, out: &mut Vec<Clause>) -> R<()> {
    if let Some(d) = n.definitions.first() {
        return Err(Refusal::NotOpenCypher(
            "DEFINE FUNCTION and DEFINE PROCEDURE are Cypher 25, not openCypher",
            sp(d.span()),
        ));
    }
    match n.parts.as_slice() {
        [dq::RegularQuery::Union(u)] => match u.unions.first() {
            None => single(&u.single_query, out),
            Some(first) => Err(Refusal::Feature(
                "read.union",
                sp(first.span),
                Some("run each part as its own query"),
            )),
        },
        [dq::RegularQuery::When(w)] => Err(Refusal::NotOpenCypher(
            "WHEN is Cypher 25, not openCypher; run the branch you want as its own query",
            sp(w.span),
        )),
        _ => Err(Refusal::NotOpenCypher(
            "NEXT is Cypher 25, not openCypher; send one statement at a time",
            Span::default(),
        )),
    }
}

fn single(s: &dq::SingleQuery, out: &mut Vec<Clause>) -> R<()> {
    if s.use_clause.is_some() {
        return Err(Refusal::NotOpenCypher(
            "USE is not openCypher; the mapping names the tables",
            Span::default(),
        ));
    }
    match &s.kind {
        dq::SingleQueryKind::SinglePart(p) => single_part(p, out),
        dq::SingleQueryKind::Block(_) => Err(Refusal::NotOpenCypher(
            "a braced query is Cypher 25, not openCypher",
            Span::default(),
        )),
        dq::SingleQueryKind::MultiPart(m) => {
            for (i, part) in m.parts.iter().enumerate() {
                let reads = part
                    .clauses
                    .iter()
                    .filter(|c| matches!(c, dq::QueryClause::Reading(_)))
                    .count();
                let updates = part.clauses.len() - reads;
                let mut written = false;
                for c in &part.clauses {
                    match c {
                        dq::QueryClause::Reading(r) => out.push(reading(r)?),
                        dq::QueryClause::Updating(u) if !written => {
                            written = true;
                            // the clause's own refusal where it is not built, else what follows
                            // it; only a CREATE that opens the statement goes on to its `WITH`,
                            // and the writer says what it cannot do with the rest
                            match write(u) {
                                Err(refusal) => return Err(refusal),
                                Ok(clause @ Clause::Create(_))
                                    if i == 0 && reads == 0 && updates == 1 =>
                                {
                                    out.push(clause)
                                }
                                Ok(clause) => {
                                    return Err(Refusal::Feature(
                                        "write.multipart",
                                        writes_at(&clause).unwrap_or_default(),
                                        Some(MULTIPART_FIX),
                                    ));
                                }
                            }
                        }
                        dq::QueryClause::Updating(_) => {}
                    }
                }
                let w = &part.with;
                if w.group_by.is_some() {
                    return Err(Refusal::NotOpenCypher(
                        "GROUP BY is Cypher 25, not openCypher; group by what you project",
                        sp(w.span),
                    ));
                }
                out.push(Clause::With(projection(
                    w.distinct,
                    w.star,
                    &w.items,
                    w.order.as_ref(),
                    w.skip.as_ref(),
                    w.limit.as_ref(),
                    w.where_clause.as_ref(),
                    w.span,
                )?));
            }
            single_part(&m.final_part, out)
        }
    }
}

fn single_part(p: &dq::SinglePartQuery, out: &mut Vec<Clause>) -> R<()> {
    let mut first_write: Option<usize> = None;
    for c in &p.clauses {
        match c {
            dq::QueryClause::Reading(r) => {
                let clause = reading(r)?;
                // Cypher 25 lets a read follow a write; the older grammar filed it with the
                // reads before the write, which would run it first. Neither is built.
                if let Some(first) = first_write.and_then(|at| out.get(at)).and_then(writes_at) {
                    return Err(Refusal::Feature(
                        "write.multipart",
                        first,
                        Some(MULTIPART_FIX),
                    ));
                }
                out.push(clause);
            }
            dq::QueryClause::Updating(u) => {
                first_write.get_or_insert(out.len());
                out.push(write(u)?);
            }
        }
    }
    match &p.body {
        dq::SinglePartBody::Return(r) => {
            if r.group_by.is_some() {
                return Err(Refusal::NotOpenCypher(
                    "GROUP BY is Cypher 25, not openCypher; group by what you return",
                    sp(r.span),
                ));
            }
            out.push(Clause::Return(projection(
                r.distinct,
                r.star,
                &r.items,
                r.order.as_ref(),
                r.skip.as_ref(),
                r.limit.as_ref(),
                None,
                r.span,
            )?));
            Ok(())
        }
        dq::SinglePartBody::None => {
            if first_write.is_none() {
                return Err(Refusal::NotOpenCypher(
                    "a query without RETURN",
                    Span::default(),
                ));
            }
            Ok(())
        }
        dq::SinglePartBody::Finish(_) => Err(Refusal::NotOpenCypher(
            "FINISH is not openCypher; end the read with RETURN",
            Span::default(),
        )),
    }
}

/// Where a writing clause is.
fn writes_at(c: &Clause) -> Option<Span> {
    match c {
        Clause::Create(c) => Some(c.span),
        Clause::Merge(m) => Some(m.span),
        Clause::Set(s) => Some(s.span),
        Clause::Delete(d) => Some(d.span),
        _ => None,
    }
}

/// A writing clause that is built: `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`,
/// and `DETACH DELETE`. Every other one is refused.
fn write(u: &dq::UpdatingClause) -> R<Clause> {
    match u {
        dq::UpdatingClause::Create(c) => Ok(Clause::Create(Create {
            patterns: c
                .pattern
                .parts
                .iter()
                .map(pattern_part)
                .collect::<R<Vec<_>>>()?,
            span: sp(c.span),
        })),
        dq::UpdatingClause::Merge(m) => {
            let mut on_create = Vec::new();
            let mut on_match = Vec::new();
            for action in &m.actions {
                let items = if action.on_match {
                    &mut on_match
                } else {
                    &mut on_create
                };
                for item in &action.set_items {
                    items.push(set_item(item, sp(action.span))?);
                }
            }
            Ok(Clause::Merge(Box::new(Merge {
                pattern: pattern_part(&m.pattern)?,
                on_create,
                on_match,
                span: sp(m.span),
            })))
        }
        dq::UpdatingClause::Set(s) => Ok(Clause::Set(Set {
            items: s
                .items
                .iter()
                .map(|item| set_item(item, sp(s.span)))
                .collect::<R<Vec<_>>>()?,
            span: sp(s.span),
        })),
        dq::UpdatingClause::Remove(r) => Ok(Clause::Set(Set {
            items: r
                .items
                .iter()
                .map(|item| match item {
                    dc::RemoveItem::Property(property) => {
                        property_item(property, None, "write.remove.property", sp(r.span))
                    }
                    dc::RemoveItem::Labels { .. } => Err(Refusal::Feature(
                        "write.set.label",
                        sp(r.span),
                        Some(LABEL_FIX),
                    )),
                    _ => Err(Refusal::Feature(
                        "write.remove.property",
                        sp(r.span),
                        Some(DYNAMIC_KEY_FIX),
                    )),
                })
                .collect::<R<Vec<_>>>()?,
            span: sp(r.span),
        })),
        dq::UpdatingClause::Delete(d) => Ok(Clause::Delete(Delete {
            detach: d.detach,
            targets: d.targets.iter().map(expr).collect::<R<Vec<_>>>()?,
            span: sp(d.span),
        })),
        _ => Err(updating(u)),
    }
}

const LABEL_FIX: &str =
    "the label is the table: add a column and SET it, or write the row into the other table";
const DYNAMIC_KEY_FIX: &str = "write the property's name in the text, as in n.name";

fn set_item(item: &dc::SetItem, clause: Span) -> R<SetItem> {
    match item {
        dc::SetItem::Property {
            property,
            value,
            operator: dc::SetOperator::Assign,
        } => {
            let value = expr(value)?;
            property_item(property, Some(value), "write.set.property", clause)
        }
        dc::SetItem::Variable {
            variable,
            value,
            operator,
        } => {
            let value = expr(value)?;
            let variable = name(&variable.name);
            let span = Span::new(variable.span.start, value.span.end);
            Ok(SetItem::Map {
                variable,
                span,
                value,
                replace: matches!(operator, dc::SetOperator::Assign),
            })
        }
        dc::SetItem::Labels { .. } => {
            Err(Refusal::Feature("write.set.label", clause, Some(LABEL_FIX)))
        }
        _ => Err(Refusal::Feature(
            "write.set.property",
            clause,
            Some(DYNAMIC_KEY_FIX),
        )),
    }
}

/// An item that names one property of a variable.
fn property_item(
    property: &de::Expression,
    value: Option<Expr>,
    feature: &'static str,
    clause: Span,
) -> R<SetItem> {
    let property = expr(property)?;
    if let ExprKind::Property(base, key) = &property.kind
        && let ExprKind::Variable(variable) = &base.kind
    {
        let end = value.as_ref().map_or(property.span.end, |v| v.span.end);
        return Ok(SetItem::Property {
            variable: Name {
                text: variable.clone(),
                span: base.span,
            },
            key: key.clone(),
            value,
            span: Span::new(property.span.start, end),
        });
    }
    Err(Refusal::Feature(
        feature,
        clause,
        Some("name one property of a node or relationship variable, as in n.name"),
    ))
}

fn updating(u: &dq::UpdatingClause) -> Refusal {
    use dq::UpdatingClause as U;
    let (id, span) = match u {
        U::Create(c) => {
            let rel = c
                .pattern
                .parts
                .iter()
                .any(|p| has_chain(&p.anonymous.element));
            (
                if rel {
                    "write.create.rel"
                } else {
                    "write.create.node"
                },
                c.span,
            )
        }
        U::Merge(m) => (
            if has_chain(&m.pattern.anonymous.element) {
                "write.merge.rel"
            } else {
                "write.merge.node"
            },
            m.span,
        ),
        U::Delete(d) => (
            if d.detach {
                "write.detach_delete"
            } else {
                "write.delete"
            },
            d.span,
        ),
        U::Set(s) => (
            match s.items.first() {
                Some(dc::SetItem::Labels { .. }) => "write.set.label",
                Some(dc::SetItem::Variable {
                    operator: dc::SetOperator::Assign,
                    ..
                }) => "write.set.replace",
                _ => "write.set.property",
            },
            s.span,
        ),
        U::Remove(r) => (
            match r.items.first() {
                Some(dc::RemoveItem::Labels { .. }) => "write.set.label",
                _ => "write.remove.property",
            },
            r.span,
        ),
        U::Foreach(f) => {
            return Refusal::Feature(
                "ext.foreach",
                sp(f.span),
                Some("UNWIND the list and write per row"),
            );
        }
    };
    Refusal::Feature(id, sp(span), WRITE_FIX)
}

/// The search procedures, by Neo4j's names. Every other procedure is refused.
const SEARCH_PROCEDURES: [&str; 4] = [
    "db.index.fulltext.queryNodes",
    "db.index.vector.queryNodes",
    "db.index.fulltext.queryRelationships",
    "db.index.vector.queryRelationships",
];

fn call(p: &dpr::ProcedureInvocation, items: Option<&dpr::YieldItems>, span: Span) -> R<Call> {
    let f = &p.name;
    let procedure = Name {
        text: f
            .name
            .iter()
            .map(|n| n.name.as_str())
            .collect::<Vec<_>>()
            .join("."),
        span: sp(f.span),
    };
    if !SEARCH_PROCEDURES.contains(&procedure.text.as_str()) {
        return Err(Refusal::Feature(
            "read.call",
            span,
            Some(
                "only the search procedures db.index.fulltext.queryNodes and db.index.vector.queryNodes are built; read the SQLite catalog or run the procedure's work in SQL",
            ),
        ));
    }
    if p.implicit_arguments {
        return Err(Refusal::Feature(
            "read.call.search",
            span,
            Some(
                "write the arguments in parentheses, as in CALL db.index.vector.queryNodes('index', $k, $vector)",
            ),
        ));
    }
    let mut yields = Vec::new();
    let mut where_clause = None;
    if let Some(i) = items {
        for it in &i.items {
            let field = name(&it.procedure_field);
            let v = it.alias.as_ref().map_or_else(|| field.clone(), var);
            yields.push((field, v));
        }
        where_clause = i.where_clause.as_ref().map(expr).transpose()?;
    }
    Ok(Call {
        procedure,
        arguments: f.arguments.iter().map(expr).collect::<R<Vec<_>>>()?,
        yields,
        where_clause,
        span,
    })
}

fn has_chain(e: &dp::PatternElement) -> bool {
    match e {
        dp::PatternElement::Path { chains, .. } => !chains.is_empty(),
        _ => true,
    }
}

fn reading(r: &dq::ReadingClause) -> R<Clause> {
    match r {
        dq::ReadingClause::Match(m) => {
            if m.mode.is_some() {
                return Err(Refusal::NotOpenCypher(
                    "match modes (DIFFERENT RELATIONSHIPS, REPEATABLE ELEMENTS) are Cypher 25, not openCypher",
                    sp(m.span),
                ));
            }
            let patterns = m
                .pattern
                .parts
                .iter()
                .map(pattern_part)
                .collect::<R<Vec<_>>>()?;
            Ok(Clause::Match(Match {
                optional: m.optional,
                patterns,
                where_clause: m.where_clause.as_ref().map(expr).transpose()?,
                search: m.search.as_deref().map(search).transpose()?.map(Box::new),
                span: sp(m.span),
            }))
        }
        dq::ReadingClause::Unwind(u) => Ok(Clause::Unwind(Unwind {
            expression: expr(&u.expression)?,
            variable: var(&u.variable),
            span: sp(u.span),
        })),
        dq::ReadingClause::InQueryCall(c) => Ok(Clause::Call(call(
            &c.call,
            c.yield_items.as_ref(),
            sp(c.span),
        )?)),
        dq::ReadingClause::CallSubquery(c) => Err(match &c.in_transactions {
            Some(t) => Refusal::Feature(
                "ext.in_transactions",
                sp(t.span),
                Some("send the batches from the host, one transaction each"),
            ),
            None => Refusal::Feature(
                "ext.call_subquery",
                sp(c.span),
                Some("write the subquery as MATCH and WITH clauses"),
            ),
        }),
        dq::ReadingClause::LoadCsv(l) => Err(Refusal::Feature(
            "ext.load_csv",
            sp(l.span),
            Some("read the file in the host and send UNWIND $rows"),
        )),
    }
}

fn search(s: &dc::Search) -> R<SearchSubclause> {
    let index = match &s.index {
        dc::SearchIndex::Name(n) => Some(name(n)),
        dc::SearchIndex::Parameter(_) => None,
    };
    if s.analyzer.is_some() {
        return Err(Refusal::Feature(
            "read.search_clause",
            sp(s.span),
            Some(
                "a vector search takes no analyzer: write SEARCH n IN (VECTOR INDEX name FOR $vector WHERE ... LIMIT k)",
            ),
        ));
    }
    Ok(SearchSubclause {
        variable: var(&s.variable),
        vector: s.vector,
        index,
        query: expr(&s.query)?,
        filter: s.where_clause.as_ref().map(expr).transpose()?,
        skip: s.skip.as_ref().map(expr).transpose()?,
        limit: expr(&s.limit)?,
        score: s.score.as_ref().map(var),
        span: sp(s.span),
    })
}

/// An unbounded variable-length pattern. The bound that runs depends on the tables: the limit is
/// [`crate::plan::MAX_ALTERNATIVES`] branches for the whole `MATCH`, which `*1..5` stays within
/// even without a direction (62 branches over one table).
const UNBOUNDED_FIX: &str = "give an upper bound, as in *1..5: a MATCH has at most 64 branches, one for each path length and each combination of relationship types, directions, and tables";

fn pattern_part(p: &dp::PatternPart) -> R<PathPattern> {
    if let Some(s) = &p.selector {
        use dp::PathSelectorKind as K;
        return Err(match s.kind {
            K::ShortestPathFunction | K::AnyShortest | K::Shortest { .. } => Refusal::Feature(
                "read.shortest_path",
                sp(s.span),
                Some("match a bounded pattern, as in *1..5, and keep the shortest in the host"),
            ),
            K::AllShortestPathsFunction | K::AllShortest => Refusal::Feature(
                "read.all_shortest",
                sp(s.span),
                Some("match a bounded pattern, as in *1..5, and keep the shortest in the host"),
            ),
            _ => Refusal::NotOpenCypher(
                "path selectors are not openCypher; use shortestPath later",
                sp(s.span),
            ),
        });
    }
    if let Some(v) = &p.variable {
        return Err(Refusal::Feature(
            "read.named_path",
            sp(v.name.span),
            Some("return the nodes and relationships by their own variables"),
        ));
    }
    element(&p.anonymous.element, sp(p.span))
}

fn element(e: &dp::PatternElement, span: Span) -> R<PathPattern> {
    match e {
        dp::PatternElement::Path { start, chains } => {
            let start = node(start)?;
            let steps = chains
                .iter()
                .map(|c| Ok((relationship(&c.relationship)?, node(&c.node)?)))
                .collect::<R<Vec<_>>>()?;
            Ok(PathPattern { start, steps, span })
        }
        _ => Err(Refusal::NotOpenCypher(
            "parenthesized and quantified path patterns are not openCypher; use -[*m..n]->",
            span,
        )),
    }
}

fn properties(p: &dp::Properties) -> R<Properties> {
    Ok(match p {
        dp::Properties::Map(m) => Properties::Map(map_entries(m)?),
        dp::Properties::Parameter(p) => Properties::Parameter(name(&p.name)),
    })
}

fn map_entries(m: &de::MapLiteral) -> R<Vec<(Name, Expr)>> {
    m.entries
        .iter()
        .map(|(k, v)| Ok((name(&k.name), expr(v)?)))
        .collect()
}

fn node(n: &dp::NodePattern) -> R<NodePattern> {
    if let Some(w) = &n.where_clause {
        return Err(Refusal::NotOpenCypher(
            "WHERE inside a node pattern is not openCypher; move it to the MATCH",
            sp(w.span()),
        ));
    }
    let mut labels = Vec::new();
    for l in &n.labels {
        match l {
            dp::LabelExpression::Static(s) => labels.push(name(s)),
            dp::LabelExpression::Dynamic { span, .. } => {
                return Err(Refusal::Feature(
                    "ext.dynamic_label",
                    sp(*span),
                    Some("the label is the table: name it in the query text"),
                ));
            }
            _ => {
                return Err(Refusal::Feature(
                    "read.match.multi_label",
                    sp(n.span),
                    Some(
                        "write the labels a node must all carry as (n:A:B); `|`, `&`, `!`, and `%` are later",
                    ),
                ));
            }
        }
    }
    Ok(NodePattern {
        variable: n.variable.as_ref().map(var),
        labels,
        properties: n.properties.as_ref().map(properties).transpose()?,
        span: sp(n.span),
    })
}

fn rel_types(t: &dp::LabelExpression, out: &mut Vec<Name>) -> R<()> {
    match t {
        dp::LabelExpression::Static(s) => out.push(name(s)),
        dp::LabelExpression::Or { lhs, rhs, .. } => {
            rel_types(lhs, out)?;
            rel_types(rhs, out)?;
        }
        dp::LabelExpression::Group { inner, .. } => rel_types(inner, out)?,
        _ => {
            return Err(Refusal::NotOpenCypher(
                "a relationship type expression other than A|B is not openCypher",
                Span::default(),
            ));
        }
    }
    Ok(())
}

fn relationship(r: &dp::RelationshipPattern) -> R<RelationshipPattern> {
    if let Some(q) = &r.quantifier {
        return Err(Refusal::NotOpenCypher(
            "a quantifier {m,n} is not openCypher; use -[*m..n]->",
            sp(q.span),
        ));
    }
    let direction = match r.direction {
        dp::RelationshipDirection::Right => Direction::Out,
        dp::RelationshipDirection::Left => Direction::In,
        dp::RelationshipDirection::Both | dp::RelationshipDirection::Undirected => {
            Direction::Either
        }
    };
    let mut out = RelationshipPattern {
        variable: None,
        types: Vec::new(),
        direction,
        length: None,
        properties: None,
        span: sp(r.span),
    };
    if let Some(d) = &r.detail {
        if let Some(w) = &d.where_clause {
            return Err(Refusal::NotOpenCypher(
                "WHERE inside a relationship pattern is not openCypher; move it to the MATCH",
                sp(w.span()),
            ));
        }
        out.variable = d.variable.as_ref().map(var);
        if let Some(t) = &d.types {
            rel_types(t, &mut out.types)?;
        }
        out.properties = d.properties.as_ref().map(properties).transpose()?;
        if let Some(range) = &d.range {
            let Some(max) = range.end else {
                return Err(Refusal::Feature(
                    "read.var_length.unbounded",
                    sp(range.span),
                    Some(UNBOUNDED_FIX),
                ));
            };
            let min = range.start.unwrap_or(1);
            let bound = |v: i64| {
                u32::try_from(v).map_err(|_| {
                    Refusal::NotOpenCypher("a negative or huge path length", sp(range.span))
                })
            };
            out.length = Some(Length {
                min: bound(min)?,
                max: bound(max)?,
            });
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn projection(
    distinct: bool,
    star: bool,
    items: &[dc::ProjectionItem],
    order: Option<&dc::Order>,
    skip: Option<&de::Expression>,
    limit: Option<&de::Expression>,
    where_clause: Option<&de::Expression>,
    span: decypher::Span,
) -> R<Projection> {
    let items = items
        .iter()
        .map(|i| {
            Ok(ProjectionItem {
                expression: expr(&i.expression)?,
                alias: i.alias.as_ref().map(var),
                text: i.expression_text.clone(),
            })
        })
        .collect::<R<Vec<_>>>()?;
    let order_by = order
        .map(|o| {
            o.items
                .iter()
                .map(|s| {
                    Ok(SortItem {
                        expression: expr(&s.expression)?,
                        descending: matches!(s.direction, Some(dc::SortDirection::Descending)),
                    })
                })
                .collect::<R<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    Ok(Projection {
        distinct,
        star,
        items,
        order_by,
        skip: skip.map(expr).transpose()?,
        limit: limit.map(expr).transpose()?,
        where_clause: where_clause.map(expr).transpose()?,
        span: sp(span),
    })
}

fn boxed(e: &de::Expression) -> R<Box<Expr>> {
    expr(e).map(Box::new)
}

fn expr(e: &de::Expression) -> R<Expr> {
    use de::Expression as E;
    let span = sp(e.span());
    let kind = match e {
        E::Literal(l) => match l {
            de::Literal::Number {
                value: de::NumberLiteral::Integer(i),
                ..
            } => ExprKind::Integer(*i),
            de::Literal::Number {
                value: de::NumberLiteral::Float(f),
                ..
            } => ExprKind::Float(*f),
            de::Literal::String(s) => ExprKind::String(s.value.clone()),
            de::Literal::Boolean { value, .. } => ExprKind::Bool(*value),
            de::Literal::Null { .. } => ExprKind::Null,
            de::Literal::List(l) => {
                ExprKind::List(l.elements.iter().map(expr).collect::<R<Vec<_>>>()?)
            }
            de::Literal::Map(m) => ExprKind::Map(map_entries(m)?),
        },
        E::Variable(v) => ExprKind::Variable(v.name.name.clone()),
        E::Parameter(p) => ExprKind::Parameter(p.name.name.clone()),
        E::PropertyLookup { base, property, .. } => {
            ExprKind::Property(boxed(base)?, name(&property.name))
        }
        E::NodeLabels { .. } => {
            return Err(Refusal::Feature(
                "ext.label_predicate",
                span,
                Some("put the label in the pattern"),
            ));
        }
        E::BinaryOp { op, lhs, rhs, .. } => {
            use de::BinaryOperator as B;
            let op = match op {
                B::Add => BinaryOp::Add,
                B::Subtract => BinaryOp::Subtract,
                B::Multiply => BinaryOp::Multiply,
                B::Divide => BinaryOp::Divide,
                B::Modulo => BinaryOp::Modulo,
                B::Power => BinaryOp::Power,
                B::And => BinaryOp::And,
                B::Or => BinaryOp::Or,
                B::Xor => BinaryOp::Xor,
                B::Concat => {
                    return Err(Refusal::NotOpenCypher("|| is not openCypher; use +", span));
                }
            };
            ExprKind::Binary(op, boxed(lhs)?, boxed(rhs)?)
        }
        E::UnaryOp { op, operand, .. } => {
            let op = match op {
                de::UnaryOperator::Not => UnaryOp::Not,
                de::UnaryOperator::Negate => UnaryOp::Negate,
                de::UnaryOperator::Plus => UnaryOp::Plus,
            };
            ExprKind::Unary(op, boxed(operand)?)
        }
        E::Comparison { lhs, operators, .. } => return comparison(lhs, operators, span),
        E::ListIndex { list, index, .. } => ExprKind::Index(boxed(list)?, boxed(index)?),
        E::ListSlice { .. } => {
            return Err(Refusal::Feature(
                "ext.list_slice",
                span,
                Some("index single elements, as in list[0], or slice in the host"),
            ));
        }
        E::In { lhs, rhs, .. } => ExprKind::Binary(BinaryOp::In, boxed(lhs)?, boxed(rhs)?),
        E::IsNull {
            operand, negated, ..
        } => ExprKind::IsNull {
            negated: *negated,
            operand: boxed(operand)?,
        },
        E::Normalize { .. }
        | E::CaseOperand { .. }
        | E::MapComprehension(_)
        | E::InterpolatedString(_) => {
            return Err(Refusal::NotOpenCypher(
                "NORMALIZE, map comprehensions, and interpolated strings are Cypher 25, not openCypher",
                span,
            ));
        }
        E::IsNormalized { .. } | E::IsTyped { .. } => {
            return Err(Refusal::NotOpenCypher(
                "IS NORMALIZED and IS :: are not openCypher",
                span,
            ));
        }
        E::FunctionCall(f) => ExprKind::Function {
            name: Name {
                text: f
                    .name
                    .iter()
                    .map(|n| n.name.as_str())
                    .collect::<Vec<_>>()
                    .join("."),
                span: Span::new(
                    f.name.first().map_or(span.start, |n| n.span.start),
                    f.name.last().map_or(span.start, |n| n.span.end),
                ),
            },
            distinct: f.distinct,
            arguments: f.arguments.iter().map(expr).collect::<R<Vec<_>>>()?,
        },
        E::Trim {
            spec: None,
            character: None,
            source,
            ..
        } => ExprKind::Function {
            name: Name {
                text: "trim".into(),
                span: Span::new(span.start, span.start + 4),
            },
            distinct: false,
            arguments: vec![expr(source)?],
        },
        E::Trim { .. } => {
            return Err(Refusal::NotOpenCypher(
                "trim(BOTH|LEADING|TRAILING .. FROM ..) is not openCypher; use trim, ltrim or rtrim",
                span,
            ));
        }
        E::CountStar { .. } => ExprKind::CountStar,
        E::Case(c) => ExprKind::Case {
            subject: c.scrutinee.as_deref().map(boxed).transpose()?,
            branches: c
                .alternatives
                .iter()
                .map(|a| Ok((expr(&a.when)?, expr(&a.then)?)))
                .collect::<R<Vec<_>>>()?,
            otherwise: c.default.as_deref().map(boxed).transpose()?,
        },
        E::ListComprehension(_) => {
            return Err(Refusal::Feature(
                "read.list_comprehension",
                span,
                Some("UNWIND the list and collect() the values in a WITH"),
            ));
        }
        E::PatternComprehension(_) => {
            return Err(Refusal::Feature(
                "read.pattern_comprehension",
                span,
                Some("OPTIONAL MATCH the pattern and collect() in a WITH"),
            ));
        }
        E::All(f) | E::Any(f) | E::None(f) | E::Single(f) => {
            let kind = match e {
                E::All(_) => QuantKind::All,
                E::Any(_) => QuantKind::Any,
                E::None(_) => QuantKind::None,
                _ => QuantKind::Single,
            };
            let Some(predicate) = f.predicate.as_deref() else {
                return Err(Refusal::Feature(
                    "read.quantifier",
                    span,
                    Some("write the predicate: any(x IN list WHERE x > 0)"),
                ));
            };
            ExprKind::Quantifier {
                kind,
                variable: var(&f.variable),
                list: Box::new(expr(&f.collection)?),
                predicate: Box::new(expr(predicate)?),
            }
        }
        E::Reduce(_) => {
            return Err(Refusal::Feature(
                "read.reduce",
                span,
                Some("UNWIND the list and aggregate with sum() or collect()"),
            ));
        }
        E::Parenthesized { expression, .. } => return expr(expression),
        E::Pattern(p) => {
            let start = node(&p.start)?;
            let steps = p
                .chains
                .iter()
                .map(|c| Ok((relationship(&c.relationship)?, node(&c.node)?)))
                .collect::<R<Vec<_>>>()?;
            ExprKind::Pattern(PathPattern {
                start,
                steps,
                span: sp(p.span),
            })
        }
        E::Exists(_) => {
            return Err(Refusal::Feature(
                "read.where.exists_subquery",
                span,
                Some("write the pattern itself as the predicate"),
            ));
        }
        E::CountSubquery(_) => {
            return Err(Refusal::Feature(
                "ext.count_subquery",
                span,
                Some("OPTIONAL MATCH the pattern and count() in a WITH"),
            ));
        }
        E::CollectSubquery(_) => {
            return Err(Refusal::Feature(
                "ext.collect_subquery",
                span,
                Some("OPTIONAL MATCH the pattern and collect() in a WITH"),
            ));
        }
        E::MapProjection(m) => ExprKind::MapProjection {
            base: var(&m.base),
            items: m
                .items
                .iter()
                .map(|i| {
                    Ok(match i {
                        de::MapProjectionItem::AllProperties { .. } => {
                            MapProjectionItem::AllProperties
                        }
                        de::MapProjectionItem::PropertyLookup { property } => {
                            MapProjectionItem::Property(name(&property.name))
                        }
                        de::MapProjectionItem::Literal { key, value } => {
                            MapProjectionItem::Entry(name(&key.name), expr(value)?)
                        }
                        de::MapProjectionItem::Variable { variable } => {
                            MapProjectionItem::Variable(var(variable))
                        }
                    })
                })
                .collect::<R<Vec<_>>>()?,
        },
    };
    Ok(Expr { kind, span })
}

/// `a < b <= c` is `a < b AND b <= c`, as in Cypher.
fn comparison(
    lhs: &de::Expression,
    operators: &[(de::ComparisonOperator, Box<de::Expression>)],
    span: Span,
) -> R<Expr> {
    use de::ComparisonOperator as C;
    let mut left = expr(lhs)?;
    let mut acc: Option<Expr> = None;
    for (op, rhs) in operators {
        let right = expr(rhs)?;
        let op = match op {
            C::Eq => BinaryOp::Eq,
            C::Ne => BinaryOp::Ne,
            C::Lt => BinaryOp::Lt,
            C::Gt => BinaryOp::Gt,
            C::Le => BinaryOp::Le,
            C::Ge => BinaryOp::Ge,
            C::StartsWith => BinaryOp::StartsWith,
            C::EndsWith => BinaryOp::EndsWith,
            C::Contains => BinaryOp::Contains,
            C::RegexMatch => {
                return Err(Refusal::Feature(
                    "read.where.regex",
                    span,
                    Some("use STARTS WITH, ENDS WITH or CONTAINS"),
                ));
            }
        };
        let pair_span = Span::new(left.span.start, right.span.end);
        let pair = Expr {
            kind: ExprKind::Binary(op, Box::new(left), Box::new(right.clone())),
            span: pair_span,
        };
        acc = Some(match acc {
            None => pair,
            Some(prev) => Expr {
                span: Span::new(prev.span.start, pair_span.end),
                kind: ExprKind::Binary(BinaryOp::And, Box::new(prev), Box::new(pair)),
            },
        });
        left = right;
    }
    let mut out = acc.unwrap_or(left);
    out.span = span;
    Ok(out)
}

/// Convert a refusal into the crate's error type.
pub(super) fn to_error(text: &str, r: Refusal) -> super::Error {
    match r {
        Refusal::Feature(id, span, fix) => refuse(text, id, span, fix),
        Refusal::NotOpenCypher(what, span) => {
            super::Error::Syntax(super::SyntaxError::at(text, span, what.to_string()))
        }
    }
}
