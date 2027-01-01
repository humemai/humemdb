//! The plan of `CALL page_rank` and `CALL weakly_connected_components` (#1369): a table function
//! that reads the whole graph, joined to the nodes by their states.

use super::{Layout, Plan, Planner, SExpr, SqlFn, col, eq};
use crate::Error;
use crate::resolve::{Algorithm, Graph};

const MAPPING_FIX: &str = "page_rank and weakly_connected_components follow relationships that hold the whole key of both node tables under a reference the database enforces, and the columns of those keys compare as they are: declare the relationship with CREATE REL TABLE, or with a foreign key to the primary key, and declare each reference column with the type of the key that it references";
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
        let nodes: Vec<(usize, String, Vec<String>)> = self
            .labels(g.node)
            .iter()
            .map(|&l| {
                let n = &self.m.nodes[l];
                (l, n.table.clone(), n.key.clone())
            })
            .collect();
        if edges.len() > MAX_SELECTS || nodes.len() > MAX_SELECTS {
            return Err(self.refuse("read.call.graph", SELECTS_FIX));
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
