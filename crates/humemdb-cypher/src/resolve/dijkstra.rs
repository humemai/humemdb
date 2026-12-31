//! `CALL apoc.algo.dijkstra(a, b, 'KNOWS>', 'weight') YIELD weight` (#1179,
//! `docs/research/weighted-path.md`). It is the one APOC procedure that is built.

use std::collections::BTreeSet;

use super::{Clause, Expr, Notice, RelChoice, Resolver, Type, VarId, VarKind};
use crate::Error;
use crate::mapping::ValueType;
use crate::syntax::{Span, ast};

/// The minimum total cost from one node of the row to another.
#[derive(Debug, Clone, PartialEq)]
pub struct Dijkstra {
    pub start: VarId,
    pub end: VarId,
    /// The relationship sources a path may take, each with the direction it takes them in.
    pub choices: Vec<RelChoice>,
    /// The property that holds the weight: a property of every source of `choices`.
    pub property: String,
    pub weight: VarId,
    /// The `WHERE` after `YIELD`.
    pub filter: Option<Expr>,
}

const FEATURE: &str = "read.call.apoc";
const FORM: &str = "write CALL apoc.algo.dijkstra(a, b, 'KNOWS>', 'weight') YIELD weight, with the nodes a and b of an earlier MATCH";
const NODE_FIX: &str = "give the start and the end as node variables of an earlier MATCH, as in MATCH (a:Person {id: $a}), (b:Person {id: $b}) CALL apoc.algo.dijkstra(a, b, 'KNOWS>', 'weight') YIELD weight";
const TYPES_FIX: &str = "write the relationship types and directions as a string literal: 'KNOWS>' follows, '<KNOWS' goes against, 'KNOWS' does both, and several are joined by |, as in 'KNOWS>|<LIKES'";
const PROPERTY_FIX: &str =
    "write the name of the weight property as a string literal, as in 'weight'";
const DEFAULT_FIX: &str = "leave out the default weight and the number of paths: give every relationship a weight, and the search gives one minimum";
const PATH_FIX: &str = "YIELD weight alone: the path of a minimum is not built yet (#1179)";

/// The types of `'T>|<U|V'`, each with whether it is followed and whether it is gone against.
pub(crate) fn types(text: &str) -> Option<Vec<(&str, bool, bool)>> {
    text.split('|')
        .map(|part| {
            let (name, out, back) = if let Some(name) = part.strip_prefix('<') {
                (name, false, true)
            } else if let Some(name) = part.strip_suffix('>') {
                (name, true, false)
            } else {
                (part, true, true)
            };
            (!name.trim().is_empty() && !name.contains(['<', '>'])).then_some((name, out, back))
        })
        .collect()
}

impl Resolver<'_> {
    pub(super) fn dijkstra_clause(&mut self, c: &ast::Call) -> Result<Clause, Error> {
        let given = c.arguments.len();
        if !(4..=6).contains(&given) {
            return Err(self.semantic(
                "SyntaxError",
                format!(
                    "Procedure call does not provide the required number of arguments: apoc.algo.dijkstra takes 4, given {given}"
                ),
                c.span,
            ));
        }
        if let Some(extra) = c.arguments.get(4) {
            return Err(self.refuse(FEATURE, extra.span, DEFAULT_FIX));
        }
        let start = self.path_end(&c.arguments[0])?;
        let end = self.path_end(&c.arguments[1])?;
        let text = |this: &Self, e: &ast::Expr, fix| match &e.kind {
            ast::ExprKind::String(s) => Ok(s.clone()),
            _ => Err(this.refuse(FEATURE, e.span, fix)),
        };
        let written = text(self, &c.arguments[2], TYPES_FIX)?;
        let property = text(self, &c.arguments[3], PROPERTY_FIX)?;
        let choices = self.path_choices(&written, &property, c.arguments[2].span)?;
        if c.yields.is_empty() {
            return Err(self.semantic(
                "SyntaxError",
                "Procedure call inside a query does not support naming results implicitly (name explicitly using `YIELD` instead)",
                c.span,
            ));
        }
        let mut weight = None;
        for (field, v) in &c.yields {
            match field.text.as_str() {
                "weight" if weight.is_none() => {}
                "path" => return Err(self.refuse(FEATURE, field.span, PATH_FIX)),
                other => {
                    return Err(self.semantic(
                        "SyntaxError",
                        format!("Unknown procedure output: `{other}`"),
                        field.span,
                    ));
                }
            }
            if self.scope.contains_key(&v.text) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Variable `{}` already declared", v.text),
                    v.span,
                ));
            }
            let id = self.push(&v.text, VarKind::Value(Type::Float), false);
            self.scope.insert(v.text.clone(), id);
            weight = Some(id);
        }
        let Some(weight) = weight else {
            return Err(self.refuse(FEATURE, c.span, FORM));
        };
        let filter = match &c.where_clause {
            Some(w) => {
                let f = self.expr(w, false)?;
                self.predicate(&f, w.span)?;
                Some(f)
            }
            None => None,
        };
        Ok(Clause::Dijkstra(Dijkstra {
            start,
            end,
            choices,
            property,
            weight,
            filter,
        }))
    }

    /// A start or an end: a node that an earlier clause bound.
    fn path_end(&self, e: &ast::Expr) -> Result<VarId, Error> {
        let ast::ExprKind::Variable(name) = &e.kind else {
            return Err(self.refuse(FEATURE, e.span, NODE_FIX));
        };
        let v = self.lookup(name, e.span)?;
        match self.vars[v].kind {
            VarKind::Node { .. } => Ok(v),
            _ => Err(self.refuse(FEATURE, e.span, NODE_FIX)),
        }
    }

    /// The sources of the listed types, each with `property` as a number.
    fn path_choices(
        &mut self,
        written: &str,
        property: &str,
        span: Span,
    ) -> Result<Vec<RelChoice>, Error> {
        let Some(wanted) = types(written) else {
            return Err(self.refuse(FEATURE, span, TYPES_FIX));
        };
        let mut chosen = BTreeSet::new();
        for (name, out, back) in wanted {
            let mut known = false;
            for (i, s) in self.m.relationships.iter().enumerate() {
                if s.rel_type != name {
                    continue;
                }
                known = true;
                if self.m.open_kind(i).is_some() {
                    return Err(self.refuse_with(
                        FEATURE,
                        span,
                        format!(
                            "the relationship type {name} is in the open graph, whose weights the search does not read: declare a table for it with CREATE REL TABLE, with the weight as a column"
                        ),
                    ));
                }
                let fault = match s.properties.iter().find(|p| p.name == property) {
                    None => Some("has no property"),
                    Some(p) => (!matches!(
                        p.value_type,
                        ValueType::Integer | ValueType::Float | ValueType::Any
                    ))
                    .then_some("does not declare as a number the property"),
                };
                if let Some(fault) = fault {
                    return Err(self.refuse_with(
                        FEATURE,
                        span,
                        format!(
                            "the relationship type {name} {fault} {property}: name a property that every listed type has, in a column declared as a number (INTEGER or REAL) or without a type"
                        ),
                    ));
                }
                if out {
                    chosen.insert((i, true));
                }
                if back {
                    chosen.insert((i, false));
                }
            }
            if !known {
                self.notices
                    .push(Notice::UnknownRelationshipType(name.to_owned()));
            }
        }
        Ok(chosen
            .into_iter()
            .map(|(source, forward)| RelChoice { source, forward })
            .collect())
    }
}
