//! `CALL page_rank('KNOWS') YIELD node, rank` and `CALL weakly_connected_components('KNOWS')
//! YIELD node, group_id` (#1369), by LadybugDB's names and columns.

use std::collections::BTreeSet;

use super::{Clause, Expr, Path, RelChoice, Resolver, Type, VarId, VarKind};
use crate::Error;
use crate::syntax::ast;

/// One of the two computations over the whole graph of some relationship types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Algorithm {
    PageRank,
    Components,
}

impl Algorithm {
    pub(crate) fn of(procedure: &str) -> Option<Self> {
        match procedure {
            "page_rank" => Some(Self::PageRank),
            "weakly_connected_components" => Some(Self::Components),
            _ => None,
        }
    }

    /// The name of the procedure.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::PageRank => "page_rank",
            Self::Components => "weakly_connected_components",
        }
    }

    /// The column beside `node`, and its type.
    fn output(self) -> (&'static str, Type) {
        match self {
            Self::PageRank => ("rank", Type::Float),
            Self::Components => ("group_id", Type::Integer),
        }
    }
}

/// The score or the group of each node of the row, which the `MATCH` before this clause binds.
#[derive(Debug, Clone, PartialEq)]
pub struct Graph {
    pub algorithm: Algorithm,
    pub node: VarId,
    /// The relationship sources of the listed types, each followed from its start.
    pub choices: Vec<RelChoice>,
    pub value: VarId,
    /// The `WHERE` after `YIELD`.
    pub filter: Option<Expr>,
}

const FEATURE: &str = "read.call.graph";

impl Resolver<'_> {
    /// The two clauses of a call: the `MATCH` of the nodes at either end of the listed types,
    /// and their values.
    pub(super) fn graph_clauses(
        &mut self,
        algorithm: Algorithm,
        c: &ast::Call,
    ) -> Result<[Clause; 2], Error> {
        let name = algorithm.name();
        let (output, value_type) = algorithm.output();
        let form = format!("write CALL {name}('KNOWS') YIELD node, {output}");
        let [argument] = &c.arguments[..] else {
            return Err(self.refuse_with(
                FEATURE,
                c.span,
                format!(
                    "{name} takes the relationship types alone, as one string, and no options: {form}"
                ),
            ));
        };
        let types_fix = format!(
            "write the relationship types as a string literal, several joined by |, as in CALL {name}('KNOWS|LIKES'): directions are not taken, each relationship counts from its start to its end"
        );
        let ast::ExprKind::String(written) = &argument.kind else {
            return Err(self.refuse_with(FEATURE, argument.span, types_fix));
        };
        let mut chosen = BTreeSet::new();
        for wanted in written.split('|') {
            if wanted.trim().is_empty() || wanted.contains(['<', '>']) {
                return Err(self.refuse_with(FEATURE, argument.span, types_fix));
            }
            let before = chosen.len();
            chosen.extend(
                (0..self.m.relationships.len())
                    .filter(|&i| self.m.relationships[i].rel_type == wanted),
            );
            if chosen.len() == before && !self.m.relationships.iter().any(|s| s.rel_type == wanted)
            {
                let types: BTreeSet<&str> = self
                    .m
                    .relationships
                    .iter()
                    .map(|s| s.rel_type.as_str())
                    .collect();
                return Err(self.refuse_with(
                    FEATURE,
                    argument.span,
                    format!(
                        "there is no relationship type {wanted}: name one of {}",
                        types.into_iter().collect::<Vec<_>>().join(", ")
                    ),
                ));
            }
        }
        let choices: Vec<RelChoice> = chosen
            .into_iter()
            .map(|source| RelChoice {
                source,
                forward: true,
            })
            .collect();
        let labels: BTreeSet<usize> = choices
            .iter()
            .flat_map(|c| {
                let (a, b) = self.end_labels(c);
                [a, b]
            })
            .flatten()
            .collect();
        if c.yields.is_empty() {
            return Err(self.semantic(
                "SyntaxError",
                "Procedure call inside a query does not support naming results implicitly (name explicitly using `YIELD` instead)",
                c.span,
            ));
        }
        let kind = VarKind::Node {
            labels: labels.into_iter().collect(),
        };
        let mut node = None;
        let mut value = None;
        for (field, v) in &c.yields {
            let kind = match field.text.as_str() {
                "node" if node.is_none() => kind.clone(),
                f if f == output && value.is_none() => VarKind::Value(value_type.clone()),
                other => {
                    return Err(self.semantic(
                        "SyntaxError",
                        format!("Unknown procedure output: `{other}`"),
                        field.span,
                    ));
                }
            };
            if self.scope.contains_key(&v.text) {
                return Err(self.semantic(
                    "SyntaxError",
                    format!("Variable `{}` already declared", v.text),
                    v.span,
                ));
            }
            let id = self.push(&v.text, kind, false);
            self.scope.insert(v.text.clone(), id);
            if field.text == "node" {
                node = Some(id);
            } else {
                value = Some(id);
            }
        }
        let node = match node {
            Some(n) => n,
            // not hidden: a hidden node that nothing reads counts against the product of the
            // patterns, and the values are joined to this one
            None => self.push(" node", kind, false),
        };
        let value = match value {
            Some(v) => v,
            None => self.push(" value", VarKind::Value(value_type), true),
        };
        let filter = match &c.where_clause {
            Some(w) => {
                let f = self.expr(w, false)?;
                self.predicate(&f, w.span)?;
                Some(f)
            }
            None => None,
        };
        let matched = Clause::Match {
            optional: false,
            paths: vec![Path {
                start: node,
                steps: Vec::new(),
                var: None,
                shortest: false,
            }],
            filter: None,
        };
        let computed = Clause::Graph(Graph {
            algorithm,
            node,
            choices,
            value,
            filter,
        });
        Ok([matched, computed])
    }
}
