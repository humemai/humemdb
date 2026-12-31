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
const MULTIPART_FIX: &str = "put a WITH between the write and this read, which runs it as one statement (WITH 1 AS one, or the variables that the rest uses), or split it into statements in one transaction block";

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
            return Err(Refusal::NotOpenCypher(
                "a second statement: send one statement at a time",
                body_span(&second.body),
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
        [s] => match &s.body {
            dq::QueryBody::SchemaCommand(c) if !is_administration(c) => {
                schema_command(text, c).map(Statement::Schema)
            }
            _ => lower(q).map(Statement::Query),
        },
        _ => lower(q).map(Statement::Query),
    }
}

// -- schema commands ---------------------------------------------------------------------------
//
// Read from decypher's tree: the label or type, the property keys, the name, `IF NOT EXISTS`, and
// the options are all there since 0.5.0 (0.4.1 kept neither the label nor the keys, so the command
// was read from its tokens, #139). What version 0 does not build is refused with its fix.

const SCHEMA_FIX: Option<&str> = Some(
    "version 0 builds CREATE [FULLTEXT | VECTOR] INDEX ... IF NOT EXISTS FOR (n:Label) ON ..., \
     CREATE CONSTRAINT ... IF NOT EXISTS FOR (n:Label) REQUIRE n.key IS UNIQUE, and DROP INDEX or \
     DROP CONSTRAINT name [IF EXISTS]; create other indexes in SQL",
);

const NAME_FIX: &str = "write the name: a schema command takes no parameters, since SQLite \
                        cannot bind a name in a CREATE or a DROP";

const OPTION_FIX: &str = "write each option as a literal: a schema command takes no parameters or \
                          expressions, since SQLite cannot bind them in a CREATE";

fn ext_schema(span: decypher::Span) -> Refusal {
    Refusal::Feature("ext.schema", sp(span), SCHEMA_FIX)
}

/// A property key of the command: `v.key`, with `v` the variable of the `FOR` pattern.
fn schema_property(e: &de::Expression, var: &str) -> R<Name> {
    match e {
        de::Expression::PropertyLookup { base, property, .. } => match base.as_ref() {
            de::Expression::Variable(v) if v.name.name == var => Ok(name(&property.name)),
            de::Expression::Variable(v) => Err(Refusal::NotOpenCypher(
                "the property must belong to the variable of the FOR pattern",
                sp(v.name.span),
            )),
            other => Err(ext_schema(other.span())),
        },
        other => Err(ext_schema(other.span())),
    }
}

/// A literal value of `OPTIONS`: an integer, a string, or a boolean.
fn schema_value(e: &de::Expression, row: &'static str) -> R<SchemaValue> {
    match e {
        de::Expression::Literal(de::Literal::Number {
            value: de::NumberLiteral::Integer(i),
            ..
        }) => Ok(SchemaValue::Integer(*i)),
        de::Expression::Literal(de::Literal::String(s)) => Ok(SchemaValue::String(s.value.clone())),
        de::Expression::Literal(de::Literal::Boolean { value, .. }) => {
            Ok(SchemaValue::Boolean(*value))
        }
        other => Err(Refusal::Feature(row, sp(other.span()), Some(OPTION_FIX))),
    }
}

/// The entries of `OPTIONS {indexConfig: {...}}`, keys as written; `indexProvider` is read and
/// ignored, and any other key is refused.
fn schema_options(options: &de::Expression, row: &'static str) -> R<Vec<(Name, SchemaValue)>> {
    let de::Expression::Literal(de::Literal::Map(map)) = options else {
        return Err(ext_schema(options.span()));
    };
    let mut out = Vec::new();
    for (key, value) in &map.entries {
        match key.name.name.as_str() {
            "indexConfig" => {
                let de::Expression::Literal(de::Literal::Map(config)) = value else {
                    return Err(ext_schema(value.span()));
                };
                for (k, v) in &config.entries {
                    out.push((name(&k.name), schema_value(v, row)?));
                }
            }
            // the version of Neo4j's index; SQLite has one kind of each
            "indexProvider" => {
                schema_value(value, row)?;
            }
            _ => {
                return Err(Refusal::Feature(
                    row,
                    sp(key.name.span),
                    Some(
                        "OPTIONS reads indexConfig (and ignores indexProvider); send the command without the rest",
                    ),
                ));
            }
        }
    }
    Ok(out)
}

fn schema_target(p: &dsc::SchemaPattern) -> R<(String, SchemaTarget)> {
    let [label] = p.labels.as_slice() else {
        return Err(ext_schema(p.span));
    };
    let var = p.variable.name.name.clone();
    Ok(match p.entity {
        dsc::SchemaEntity::Node => (var, SchemaTarget::Label(name(label))),
        dsc::SchemaEntity::Relationship => (var, SchemaTarget::RelationshipType(name(label))),
    })
}

/// The word after `CREATE`, which the tree does not keep a span for.
fn word_after_create(text: &str, span: decypher::Span) -> Span {
    let from = span.start.min(text.len());
    let rest = &text[from..];
    let create = rest
        .to_ascii_uppercase()
        .find("CREATE")
        .map_or(0, |i| i + 6);
    let skipped = rest[create..].len() - rest[create..].trim_start().len();
    let start = from + create + skipped;
    let len = text[start..]
        .find(|c: char| c.is_whitespace())
        .unwrap_or(text.len() - start);
    Span::new(start, start + len)
}

fn schema_command(text: &str, cmd: &dsc::SchemaCommand) -> R<Schema> {
    match cmd {
        dsc::SchemaCommand::DropIndex(d) => schema_drop(false, d.if_exists, &d.name, d.span),
        dsc::SchemaCommand::DropConstraint(d) => schema_drop(true, d.if_exists, &d.name, d.span),
        dsc::SchemaCommand::CreateIndex(c) => {
            use dsc::IndexKind as K;
            let kind = match c.kind {
                Some(K::Fulltext) => SchemaKind::FullText,
                Some(K::Vector) => SchemaKind::Vector,
                None | Some(K::Range) => SchemaKind::Index,
                Some(other) => {
                    let (id, fix) = match other {
                        K::Text => (
                            "ext.schema",
                            "SQLite has one index kind; send CREATE INDEX (a range index)",
                        ),
                        K::Point => (
                            "ext.schema",
                            "point values are later; send CREATE INDEX on other properties",
                        ),
                        K::Lookup => (
                            "ext.schema",
                            "label and type lookups need no index here: a label is a table",
                        ),
                        _ => ("ext.schema", SCHEMA_FIX.unwrap_or_default()),
                    };
                    return Err(Refusal::Feature(
                        id,
                        word_after_create(text, c.span),
                        Some(fix),
                    ));
                }
            };
            let row = match kind {
                SchemaKind::Index => "schema.index.create",
                _ => "schema.index.vector_fulltext",
            };
            if !c.with_properties.is_empty() {
                return Err(Refusal::Feature(
                    row,
                    sp(c.span),
                    Some(
                        "a vector index takes no filter properties here; drop the WITH [...] list and keep ON n.property",
                    ),
                ));
            }
            let (var, target) = schema_target(&c.pattern)?;
            schema_create(
                kind,
                row,
                c.name.as_ref(),
                c.if_not_exists,
                (&var, target),
                &c.properties,
                c.options.as_ref(),
                c.span,
            )
        }
        dsc::SchemaCommand::CreateConstraint(c) => {
            let row = "schema.constraint.unique";
            let (kind, type_name) = match &c.kind {
                dsc::ConstraintKind::Unique { .. } => (SchemaKind::Unique, None),
                dsc::ConstraintKind::Key { .. } => (SchemaKind::Key, None),
                dsc::ConstraintKind::NotNull => (SchemaKind::NotNull, None),
                dsc::ConstraintKind::PropertyType { type_name } => {
                    (SchemaKind::Type, Some(type_name.clone()))
                }
            };
            let (var, target) = schema_target(&c.pattern)?;
            let mut s = schema_create(
                kind,
                row,
                c.name.as_ref(),
                c.if_not_exists,
                (&var, target),
                &c.properties,
                c.options.as_ref(),
                c.span,
            )?;
            s.type_name = type_name;
            Ok(s)
        }
        dsc::SchemaCommand::Administration(a) => Err(ext_schema(a.span)),
    }
}

fn schema_drop(
    constraint: bool,
    if_exists: bool,
    n: &dsc::CommandName,
    span: decypher::Span,
) -> R<Schema> {
    let name = match n {
        dsc::CommandName::Name(n) => name(n),
        dsc::CommandName::Parameter(p) => {
            return Err(Refusal::Feature(
                "schema.drop.own",
                sp(p.span),
                Some(NAME_FIX),
            ));
        }
    };
    Ok(Schema {
        kind: if constraint {
            SchemaKind::DropConstraint { if_exists }
        } else {
            SchemaKind::DropIndex { if_exists }
        },
        name: Some(name.clone()),
        target: SchemaTarget::Label(name),
        properties: Vec::new(),
        options: Vec::new(),
        if_not_exists: false,
        type_name: None,
        span: sp(span),
    })
}

#[allow(clippy::too_many_arguments)]
fn schema_create(
    kind: SchemaKind,
    row: &'static str,
    command_name: Option<&dsc::CommandName>,
    if_not_exists: bool,
    (var, target): (&str, SchemaTarget),
    properties: &[de::Expression],
    options: Option<&de::Expression>,
    span: decypher::Span,
) -> R<Schema> {
    let name = match command_name {
        None => None,
        Some(dsc::CommandName::Name(n)) => Some(name(n)),
        Some(dsc::CommandName::Parameter(p)) => {
            return Err(Refusal::Feature(row, sp(p.span), Some(NAME_FIX)));
        }
    };
    let properties = properties
        .iter()
        .map(|e| schema_property(e, var))
        .collect::<R<Vec<_>>>()?;
    // a vector index covers one property
    if kind == SchemaKind::Vector && properties.len() != 1 {
        return Err(ext_schema(span));
    }
    let options = match options {
        None => Vec::new(),
        Some(_) if !matches!(kind, SchemaKind::FullText | SchemaKind::Vector) => {
            return Err(Refusal::Feature(
                row,
                sp(span),
                Some("OPTIONS are not built; send the command without them"),
            ));
        }
        Some(o) => schema_options(o, row)?,
    };
    Ok(Schema {
        kind,
        name,
        target,
        properties,
        options,
        if_not_exists,
        type_name: None,
        span: sp(span),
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
        dq::QueryBody::SingleQuery(s) => single(s, out, true),
        dq::QueryBody::Composite(n) => composite(n, out, true),
        dq::QueryBody::Standalone(c) => {
            let items = match &c.yield_items {
                Some(dpr::YieldSpec::Items(i)) => Some(i),
                _ => None,
            };
            let mut call = call(c.optional, &c.call, items, sp(c.span))?;
            if call.procedure.text == MERGE_RELATIONSHIP {
                return Err(Refusal::Feature(
                    "write.merge.rel",
                    call.span,
                    Some(
                        "MATCH or MERGE the two nodes first, then CALL apoc.merge.relationship(a, type, {}, {}, b) YIELD rel",
                    ),
                ));
            }
            if call.yields.is_empty() && call.procedure.text != "apoc.meta.data" {
                // `YIELD *` or no `YIELD`: every field, in the procedure's order
                // (`apoc.meta.data` has fields that are not built: it asks for a `YIELD`)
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
        dq::QueryBody::Show(show) => Err(Refusal::Feature(
            "schema.show",
            sp(show.span),
            Some("read the SQLite catalog (sqlite_schema) instead"),
        )),
        dq::QueryBody::Use(_) => Err(Refusal::NotOpenCypher(
            "USE is not openCypher; the mapping names the tables",
            Span::default(),
        )),
    }
}

/// `UNION`, `NEXT`, and `WHEN` around queries: of these only `UNION` is built, between reads.
fn composite(n: &dq::NextStatement, out: &mut Vec<Clause>, outer: bool) -> R<()> {
    if let Some(d) = n.definitions.first() {
        return Err(Refusal::NotOpenCypher(
            "DEFINE FUNCTION and DEFINE PROCEDURE are Cypher 25, not openCypher",
            sp(d.span()),
        ));
    }
    match n.parts.as_slice() {
        [dq::RegularQuery::Union(u)] => union(u, out, outer),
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

/// The parts of a `UNION`, with a [`Clause::Union`] between two of them.
fn union(u: &dq::UnionQuery, out: &mut Vec<Clause>, outer: bool) -> R<()> {
    let start = out.len();
    single(&u.single_query, out, outer && u.unions.is_empty())?;
    for next in &u.unions {
        if next.all != u.unions[0].all {
            return Err(Refusal::NotOpenCypher(
                "UNION and UNION ALL cannot be mixed in one statement",
                sp(next.span),
            ));
        }
        out.push(Clause::Union {
            all: next.all,
            span: sp(next.span),
        });
        single(&next.single_query, out, false)?;
    }
    let writes = out[start..].iter().any(|c| {
        matches!(
            c,
            Clause::Create(_) | Clause::Merge(_) | Clause::Set(_) | Clause::Delete(_)
        )
    });
    match u.unions.first() {
        Some(first) if writes => Err(Refusal::Feature(
            "read.union",
            sp(first.span),
            Some(
                "UNION takes parts that only read: send each part that writes as a statement of its own, in one transaction block",
            ),
        )),
        _ => Ok(()),
    }
}

fn single(s: &dq::SingleQuery, out: &mut Vec<Clause>, outer: bool) -> R<()> {
    if s.use_clause.is_some() {
        return Err(Refusal::NotOpenCypher(
            "USE is not openCypher; the mapping names the tables",
            Span::default(),
        ));
    }
    match &s.kind {
        dq::SingleQueryKind::SinglePart(p) => single_part(p, out, outer),
        dq::SingleQueryKind::Block(_) => Err(Refusal::NotOpenCypher(
            "a braced query is Cypher 25, not openCypher",
            Span::default(),
        )),
        dq::SingleQueryKind::MultiPart(m) => {
            for part in &m.parts {
                clauses_of(&part.clauses, out, outer)?;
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
            single_part(&m.final_part, out, outer)
        }
    }
}

/// The reading and writing clauses of one part of a query, up to its `WITH` or `RETURN`.
fn clauses_of(clauses: &[dq::QueryClause], out: &mut Vec<Clause>, outer: bool) -> R<()> {
    let mut first_write: Option<usize> = None;
    for c in clauses {
        match c {
            dq::QueryClause::Annotation(a) => return Err(annotation(a)),
            dq::QueryClause::Reading(r) => {
                let clause = match r {
                    dq::ReadingClause::CallSubquery(c)
                        if outer && !c.optional && c.in_transactions.is_none() =>
                    {
                        let mut clauses = Vec::new();
                        composite(&c.query, &mut clauses, false)?;
                        if clauses
                            .iter()
                            .any(|c| writes_at(c).is_some() || matches!(c, Clause::Call(_)))
                        {
                            return Err(Refusal::Feature(
                                "ext.call_subquery",
                                sp(c.span),
                                Some("use only reads ending in RETURN, without procedures"),
                            ));
                        }
                        Clause::Subquery {
                            clauses,
                            imports: match &c.scope {
                                None => Imports::With,
                                Some(dq::SubqueryScope::All) => Imports::All,
                                Some(dq::SubqueryScope::Variables(v)) => {
                                    Imports::Named(v.iter().map(var).collect())
                                }
                            },
                            span: sp(c.span),
                        }
                    }
                    dq::ReadingClause::InQueryCall(c)
                        if out.iter().any(|c| matches!(c, Clause::Subquery { .. })) =>
                    {
                        return Err(Refusal::Feature(
                            "ext.call_subquery",
                            sp(c.span),
                            Some("use procedures in a separate read"),
                        ));
                    }
                    _ => reading(r)?,
                };
                // the one procedure that writes: it goes on as a `MERGE`
                let clause = match clause {
                    Clause::Call(c) if c.procedure.text == MERGE_RELATIONSHIP => {
                        out.push(merge_call(c)?);
                        first_write.get_or_insert(out.len() - 1);
                        continue;
                    }
                    clause => clause,
                };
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
                if let Some(Clause::Subquery { span, .. }) =
                    out.iter().find(|c| matches!(c, Clause::Subquery { .. }))
                {
                    return Err(Refusal::Feature(
                        "ext.call_subquery",
                        *span,
                        Some("use CALL { } only in a read statement"),
                    ));
                }
                first_write.get_or_insert(out.len());
                out.push(write(u)?);
            }
        }
    }
    Ok(())
}

fn single_part(p: &dq::SinglePartQuery, out: &mut Vec<Clause>, outer: bool) -> R<()> {
    clauses_of(&p.clauses, out, outer)?;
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
            let writes = |c: &dq::QueryClause| matches!(c, dq::QueryClause::Updating(_));
            if !p.clauses.iter().any(writes) {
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
                call: None,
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

const MERGE_RELATIONSHIP: &str = "apoc.merge.relationship";

/// The arguments and the `YIELD` of `apoc.merge.relationship`.
const MERGE_CALL_FIX: &str = "write it as CALL apoc.merge.relationship(start, type, identProps, onCreateProps, end[, onMatchProps]) YIELD rel, with the two nodes as variables, identProps as a map written out, and no WHERE";

/// `CALL apoc.merge.relationship(start, type, identProps, onCreateProps, end, onMatchProps)` is
/// `MERGE (start)-[rel:type identProps]->(end) ON CREATE SET rel += onCreateProps ON MATCH SET
/// rel += onMatchProps`.
fn merge_call(c: Call) -> R<Clause> {
    let refused = |span: Span| Refusal::Feature("write.merge.rel", span, Some(MERGE_CALL_FIX));
    let span = c.span;
    if !(5..=6).contains(&c.arguments.len()) || c.where_clause.is_some() {
        return Err(refused(span));
    }
    let [(field, yielded)] = c.yields.as_slice() else {
        return Err(refused(span));
    };
    if field.text != "rel" {
        return Err(refused(field.span));
    }
    let mut arguments = c.arguments.into_iter();
    let mut next = || arguments.next();
    let (Some(start), Some(kind), Some(ident), Some(create), Some(end)) =
        (next(), next(), next(), next(), next())
    else {
        return Err(refused(span));
    };
    let node = |e: Expr| match e.kind {
        ExprKind::Variable(text) => Ok(NodePattern {
            variable: Some(Name { text, span: e.span }),
            labels: Vec::new(),
            properties: None,
            span: e.span,
        }),
        _ => Err(refused(e.span)),
    };
    let (start, end) = (node(start)?, node(end)?);
    let ExprKind::Map(ident_entries) = ident.kind else {
        return Err(refused(ident.span));
    };
    let item = |(key, value): (Name, Expr)| SetItem::Property {
        variable: yielded.clone(),
        span: key.span,
        key,
        value: Some(value),
    };
    let (mut on_create, mut create_map) = (Vec::new(), None);
    match create.kind {
        ExprKind::Map(entries) => on_create = entries.into_iter().map(item).collect(),
        _ => create_map = Some(create),
    }
    let on_match = match next() {
        None => Vec::new(),
        Some(e) => match e.kind {
            ExprKind::Map(entries) => {
                let named = |k: &Name| ident_entries.iter().any(|(i, _)| i.text == k.text);
                if let Some((key, _)) = entries.iter().find(|(k, _)| named(k)) {
                    return Err(Refusal::Feature(
                        "write.merge.rel",
                        key.span,
                        Some(
                            "onMatchProps of apoc.merge.relationship names a key of identProps, which would change what the call finds: leave it out of one of them",
                        ),
                    ));
                }
                entries.into_iter().map(item).collect()
            }
            _ => vec![SetItem::Map {
                variable: yielded.clone(),
                span: e.span,
                value: e,
                replace: false,
            }],
        },
    };
    let (types, type_value) = match kind.kind {
        ExprKind::String(ref text) if !text.is_empty() => (
            vec![Name {
                text: text.clone(),
                span: kind.span,
            }],
            None,
        ),
        ExprKind::String(_) | ExprKind::Null => return Err(refused(kind.span)),
        _ => (Vec::new(), Some(kind)),
    };
    Ok(Clause::Merge(Box::new(Merge {
        pattern: PathPattern {
            variable: None,
            shortest: false,
            start,
            steps: vec![(
                RelationshipPattern {
                    variable: Some(yielded.clone()),
                    types,
                    properties: Some(Properties::Map(ident_entries)),
                    direction: Direction::Out,
                    length: None,
                    span,
                },
                end,
            )],
            span,
        },
        on_create,
        on_match,
        call: Some(Box::new(MergeCall {
            type_value,
            create_map,
        })),
        span,
    })))
}

/// The procedures that are built, by Neo4j's names: the search procedures and three of APOC.
/// Every other procedure is refused.
const PROCEDURES: [&str; 7] = [
    MERGE_RELATIONSHIP,
    "apoc.algo.dijkstra",
    "apoc.meta.data",
    "db.index.fulltext.queryNodes",
    "db.index.vector.queryNodes",
    "db.index.fulltext.queryRelationships",
    "db.index.vector.queryRelationships",
];

fn call(
    optional: bool,
    p: &dpr::ProcedureInvocation,
    items: Option<&dpr::YieldItems>,
    span: Span,
) -> R<Call> {
    if optional {
        return Err(Refusal::Feature(
            "read.call",
            span,
            Some("write CALL without OPTIONAL: a call that yields no row drops the row"),
        ));
    }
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
    if !PROCEDURES.contains(&procedure.text.as_str()) {
        return Err(Refusal::Feature(
            "read.call",
            span,
            Some(
                "only the search procedures db.index.fulltext.queryNodes, db.index.vector.queryNodes and db.index.vector.queryRelationships, apoc.algo.dijkstra for a minimum total cost, apoc.merge.relationship, and apoc.meta.data for the schema are built: no other APOC or GDS procedure is; read the SQLite catalog or run the procedure's work in SQL",
            ),
        ));
    }
    if p.implicit_arguments && procedure.text == "apoc.meta.data" {
        return Err(Refusal::Feature(
            "read.call.apoc",
            span,
            Some("write the parentheses, as in CALL apoc.meta.data() YIELD label"),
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

fn annotation(a: &dc::Annotation) -> Refusal {
    Refusal::NotOpenCypher(
        "a query annotation (@Name(...)) is Cypher 25, not openCypher; leave it out",
        sp(a.span),
    )
}

fn reading(r: &dq::ReadingClause) -> R<Clause> {
    match r {
        dq::ReadingClause::Show(show) => Err(Refusal::Feature(
            "schema.show",
            sp(show.span),
            Some("read the SQLite catalog (sqlite_schema) instead"),
        )),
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
                .map(match_pattern_part)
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
            c.optional,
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
            Some(
                "a statement never reads a file: import it with the function import_file (Python and Rust) into a table or a label, or read it in the host and send UNWIND $rows",
            ),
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

fn pattern_part(p: &dp::PatternPart) -> R<PathPattern> {
    pattern_part_of(p, false)
}

/// A pattern of a `MATCH`, which may name its path and may be a `shortestPath()`.
fn match_pattern_part(p: &dp::PatternPart) -> R<PathPattern> {
    pattern_part_of(p, true)
}

const SHORTEST_FIX: &str = "write shortestPath((a)-[:TYPE*]->(b)), or match a bounded pattern, as in *1..5, and keep the shortest in the host";

fn pattern_part_of(p: &dp::PatternPart, reading: bool) -> R<PathPattern> {
    let mut shortest = false;
    if let Some(s) = &p.selector {
        use dp::PathSelectorKind as K;
        match s.kind {
            K::ShortestPathFunction if reading => shortest = true,
            K::ShortestPathFunction | K::AnyShortest | K::Shortest { .. } => {
                return Err(Refusal::Feature(
                    "read.shortest_path",
                    sp(s.span),
                    Some(SHORTEST_FIX),
                ));
            }
            K::AllShortestPathsFunction | K::AllShortest => {
                return Err(Refusal::Feature(
                    "read.all_shortest",
                    sp(s.span),
                    Some("match a bounded pattern, as in *1..5, and keep the shortest in the host"),
                ));
            }
            _ => {
                return Err(Refusal::NotOpenCypher(
                    "path selectors are not openCypher; use shortestPath",
                    sp(s.span),
                ));
            }
        }
    }
    let variable = match &p.variable {
        Some(v) if reading => Some(var(v)),
        Some(v) => {
            return Err(Refusal::Feature(
                "read.named_path",
                sp(v.name.span),
                Some("name the nodes and relationships by their own variables"),
            ));
        }
        None => None,
    };
    let mut out = element(&p.anonymous.element, sp(p.span))?;
    out.variable = variable;
    out.shortest = shortest;
    Ok(out)
}

fn element(e: &dp::PatternElement, span: Span) -> R<PathPattern> {
    match e {
        dp::PatternElement::Path { start, chains } => {
            let start = node(start)?;
            let steps = chains
                .iter()
                .map(|c| Ok((relationship(&c.relationship)?, node(&c.node)?)))
                .collect::<R<Vec<_>>>()?;
            Ok(PathPattern {
                variable: None,
                shortest: false,
                start,
                steps,
                span,
            })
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
            let min = range.start.unwrap_or(1);
            let bound = |v: i64| {
                u32::try_from(v).map_err(|_| {
                    Refusal::NotOpenCypher("a negative or huge path length", sp(range.span))
                })
            };
            out.length = Some(Length {
                min: bound(min)?,
                max: match range.end {
                    Some(max) => bound(max)?,
                    None => Length::UNBOUNDED,
                },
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
        E::Chronological { op, negated, .. } => {
            use de::ChronologicalOperator as C;
            let msg = match (op, *negated) {
                (C::Before, false) => "IS BEFORE is Cypher 25, not openCypher; use <",
                (C::Before, true) => "IS NOT BEFORE is Cypher 25, not openCypher; use >=",
                (C::After, false) => "IS AFTER is Cypher 25, not openCypher; use >",
                (C::After, true) => "IS NOT AFTER is Cypher 25, not openCypher; use <=",
                (C::SameInstant, false) => "IS SAME INSTANT is Cypher 25, not openCypher; use =",
                (C::SameInstant, true) => {
                    "IS NOT SAME INSTANT is Cypher 25, not openCypher; use <>"
                }
                (C::SameRepresentation, _) => {
                    "IS [NOT] SAME REPRESENTATION is Cypher 25, not openCypher; compare the components, as in a.year = b.year AND a.month = b.month"
                }
            };
            return Err(Refusal::NotOpenCypher(msg, span));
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
        E::ListComprehension(c) => ExprKind::ListComprehension {
            variable: var(&c.variable),
            list: Box::new(expr(&c.collection)?),
            predicate: c.filter.as_deref().map(boxed).transpose()?,
            projection: c.map.as_ref().map(boxed).transpose()?,
        },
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
            ExprKind::Pattern(Box::new(PathPattern {
                variable: None,
                shortest: false,
                start,
                steps,
                span: sp(p.span),
            }))
        }
        E::Exists(x) => subquery(&x.inner, false, span)?,
        E::CountSubquery(x) => subquery(&x.inner, true, span)?,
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

/// The inside of `EXISTS { }` or `COUNT { }`: patterns with an optional `WHERE`, with or
/// without `MATCH` before them. A subquery with more than that is refused.
fn subquery(inner: &de::ExistsInner, count: bool, span: Span) -> R<ExprKind> {
    let refused = || {
        let (id, fix) = if count {
            (
                "ext.count_subquery",
                "write COUNT { pattern WHERE predicate } with nothing else inside, or OPTIONAL MATCH the pattern and count() in a WITH",
            )
        } else {
            (
                "read.where.exists_subquery",
                "write EXISTS { pattern WHERE predicate } with nothing else inside: no RETURN, WITH, UNION, second MATCH, or write",
            )
        };
        Refusal::Feature(id, span, Some(fix))
    };
    let (parts, filter): (Vec<_>, _) = match inner {
        de::ExistsInner::Pattern(p, w) => {
            (p.parts.iter().map(pattern_part).collect(), w.as_deref())
        }
        de::ExistsInner::Query(q) => {
            let ([], [dq::RegularQuery::Union(u)]) = (&q.definitions[..], &q.parts[..]) else {
                return Err(refused());
            };
            let dq::SingleQueryKind::SinglePart(p) = &u.single_query.kind else {
                return Err(refused());
            };
            let (
                true,
                None,
                [dq::QueryClause::Reading(dq::ReadingClause::Match(m))],
                dq::SinglePartBody::None,
            ) = (
                u.unions.is_empty(),
                &u.single_query.use_clause,
                &p.clauses[..],
                &p.body,
            )
            else {
                return Err(refused());
            };
            if m.optional || m.mode.is_some() || m.search.is_some() {
                return Err(refused());
            }
            (
                m.pattern.parts.iter().map(pattern_part).collect(),
                m.where_clause.as_ref(),
            )
        }
    };
    Ok(ExprKind::Subquery {
        count,
        patterns: parts.into_iter().collect::<R<Vec<_>>>()?,
        where_clause: filter.map(boxed).transpose()?,
    })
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
