//! The plan of `CALL page_rank` and `CALL weakly_connected_components` (#1369): a table function
//! that reads the whole graph, joined to the nodes by their states.

use super::{Layout, Plan, Planner, SExpr, SqlFn, col, eq, sorted};
use crate::Error;
use crate::resolve::{Algorithm, Graph};

const MAPPING_FIX: &str = "page_rank and weakly_connected_components follow relationships that hold the whole key of both node tables under a reference the database enforces, and the columns of those keys compare as they are: declare the relationship with CREATE REL TABLE, or with a foreign key to the primary key, and declare each reference column with the type of the key that it references";
const VECTOR_KEY_FIX: &str = "page_rank and weakly_connected_components do not read a node table whose key has a vector index: key it by another column";
/// The most `SELECT`s of one compound statement, as SQLite's default has it.
const MAX_SELECTS: usize = 500;
const SELECTS_FIX: &str = "list fewer relationship types: one call reads at most 500 relationship tables and 500 node tables";

/// The tables that the computation reads.
#[derive(Debug, Clone, PartialEq)]
pub struct Tables {
    pub algorithm: Algorithm,
    /// The number of key columns of a state.
    pub width: usize,
    /// Each node table, with its number and its key columns.
    pub nodes: Vec<(usize, String, Vec<String>)>,
    pub edges: Vec<super::ReachEdge>,
}

impl Planner<'_> {
    pub(super) fn graph(&mut self, rel: Plan, g: &Graph) -> Result<Plan, Error> {
        let Some((edges, width)) = self.reach_edges(g.node, g.node, &g.choices) else {
            return Err(self.refuse("read.call.graph", MAPPING_FIX));
        };
        // in the order of their labels, and not of the mapping, which numbers the groups
        let mut labels = self.labels(g.node).to_vec();
        labels.sort_by_key(|&l| (sorted(&self.m.nodes[l].labels), &self.m.nodes[l].table));
        // a key with a vector index reads as text, which is not the state of the stored key
        if labels.iter().any(|&l| {
            let n = &self.m.nodes[l];
            n.key.iter().any(|k| self.m.is_vector(&n.table, k))
        }) {
            return Err(self.refuse("read.call.graph", VECTOR_KEY_FIX));
        }
        let nodes: Vec<(usize, String, Vec<String>)> = labels
            .iter()
            .map(|&l| {
                let n = &self.m.nodes[l];
                (l, n.table.clone(), n.key.clone())
            })
            .collect();
        if edges.len() > MAX_SELECTS || nodes.len() > MAX_SELECTS {
            return Err(self.refuse("read.call.graph", SELECTS_FIX));
        }
        let mut rel = rel;
        if nodes.len() > 1
            && let SExpr::Column { alias, .. } = &self.cols[&g.node].id
        {
            compute_once(&mut rel, alias);
        }
        let state = SExpr::Call(SqlFn::State, self.state(g.node, width));
        // the computation runs on SQLite, which has its function
        self.walked = true;
        let alias = self.name("g");
        self.cols
            .insert(g.value, Layout::value(col(&alias, "value")));
        let on = eq(col(&alias, "state"), state);
        let joined = Plan::Filter {
            input: Box::new(Plan::Graph {
                input: Box::new(rel),
                tables: Box::new(Tables {
                    algorithm: g.algorithm,
                    width,
                    nodes,
                    edges,
                }),
                alias,
            }),
            predicate: on,
        };
        Ok(
            match g.filter.as_ref().map(|f| self.value(f)).transpose()? {
                Some(predicate) => Plan::Filter {
                    input: Box::new(joined),
                    predicate,
                },
                None => joined,
            },
        )
    }
}

/// Keep SQLite from flattening the union of several node tables, as `alias`, into the
/// statement: each of its parts would then have the table function to itself, and compute the
/// whole graph again. A `LIMIT` inside a join is what it does not flatten.
fn compute_once(plan: &mut Plan, alias: &str) {
    match plan {
        Plan::Derived { input, alias: a } if a == alias => {
            let union = std::mem::replace(input.as_mut(), Plan::Unit);
            **input = Plan::Limit {
                input: Box::new(union),
                skip: None,
                limit: Some(SExpr::Int(-1)),
            };
        }
        Plan::Join { left, right, .. } => {
            compute_once(left, alias);
            compute_once(right, alias);
        }
        Plan::Filter { input, .. } => compute_once(input, alias),
        _ => {}
    }
}
