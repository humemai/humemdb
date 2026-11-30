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
use decypher::ast::query as dq;

/// Why a construct was not lowered.
pub(super) enum Refusal {
    /// A matrix or corpus id, where, and the fix when one is known.
    Feature(&'static str, Span, Option<&'static str>),
    /// Accepted by the parser crate, but not openCypher. The text names the openCypher form.
    NotOpenCypher(&'static str, Span),
}

type R<T> = Result<T, Refusal>;

const WRITE_FIX: Option<&str> = Some("writes are not built yet; write to the mapped table in SQL");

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
        [one] => body(one, &mut clauses)?,
        [_, second, ..] => {
            return Err(Refusal::Feature(
                "read.union",
                body_span(second),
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

fn body_span(b: &dq::QueryBody) -> Span {
    match b {
        dq::QueryBody::SingleQuery(s) => single_span(s),
        dq::QueryBody::Regular(r) => single_span(&r.single_query),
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
        dq::QueryBody::Regular(r) => match r.unions.first() {
            None => single(&r.single_query, out),
            Some(u) => Err(Refusal::Feature(
                "read.union",
                sp(u.span),
                Some("run each part as its own query"),
            )),
        },
        dq::QueryBody::Standalone(_) => Err(Refusal::Feature(
            "read.call",
            Span::default(),
            Some("procedures are refused; search procedures come with the search scope"),
        )),
        dq::QueryBody::SchemaCommand(_) => Err(Refusal::Feature(
            "ext.schema",
            Span::default(),
            Some("schema commands are not built yet (#84); create the index in SQL"),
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

fn single(s: &dq::SingleQuery, out: &mut Vec<Clause>) -> R<()> {
    if s.use_clause.is_some() {
        return Err(Refusal::NotOpenCypher(
            "USE is not openCypher; the mapping names the tables",
            Span::default(),
        ));
    }
    match &s.kind {
        dq::SingleQueryKind::SinglePart(p) => single_part(p, out),
        dq::SingleQueryKind::MultiPart(m) => {
            for part in &m.parts {
                for r in &part.reading_clauses {
                    out.push(reading(r)?);
                }
                if let Some(u) = part.updating_clauses.first() {
                    return Err(updating(u));
                }
                let w = &part.with;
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
    for r in &p.reading_clauses {
        out.push(reading(r)?);
    }
    match &p.body {
        dq::SinglePartBody::Return(r) => {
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
        dq::SinglePartBody::Updating { updating: u, .. } => Err(match u.first() {
            Some(u) => updating(u),
            None => Refusal::NotOpenCypher("a query without RETURN", Span::default()),
        }),
        dq::SinglePartBody::Finish(_) => Err(Refusal::NotOpenCypher(
            "FINISH is not openCypher; end the read with RETURN",
            Span::default(),
        )),
    }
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

fn has_chain(e: &dp::PatternElement) -> bool {
    match e {
        dp::PatternElement::Path { chains, .. } => !chains.is_empty(),
        _ => true,
    }
}

fn reading(r: &dq::ReadingClause) -> R<Clause> {
    match r {
        dq::ReadingClause::Match(m) => {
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
                span: sp(m.span),
            }))
        }
        dq::ReadingClause::Unwind(u) => Ok(Clause::Unwind(Unwind {
            expression: expr(&u.expression)?,
            variable: var(&u.variable),
            span: sp(u.span),
        })),
        dq::ReadingClause::InQueryCall(c) => Err(Refusal::Feature(
            "read.call",
            sp(c.span),
            Some("procedures are refused; search procedures come with the search scope"),
        )),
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

fn pattern_part(p: &dp::PatternPart) -> R<PathPattern> {
    if let Some(s) = &p.selector {
        use dp::PathSelectorKind as K;
        return Err(match s.kind {
            K::ShortestPathFunction | K::AnyShortest | K::Shortest { .. } => Refusal::Feature(
                "read.shortest_path",
                sp(s.span),
                Some("match a bounded pattern, as in *1..6, and keep the shortest in the host"),
            ),
            K::AllShortestPathsFunction | K::AllShortest => Refusal::Feature(
                "read.all_shortest",
                sp(s.span),
                Some("match a bounded pattern, as in *1..6, and keep the shortest in the host"),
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
                    Some("give an upper bound, at most 6, as in *1..6"),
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
        E::All(_) | E::Any(_) | E::None(_) | E::Single(_) => {
            return Err(Refusal::Feature(
                "read.quantifier",
                span,
                Some("UNWIND the list and test the rows with WHERE and count()"),
            ));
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
