//! The plan of `CALL apoc.algo.dijkstra` (#1179): the check of the weights before the search, and
//! the search as a table function of each row.

use super::{
    Layout, Plan, Planner, ReachEdge, SEARCH_FAILED, SExpr, SqlFn, col, eq, key_column, sql_text,
};
use crate::Error;
use crate::dijkstra::MAX_KEY;
use crate::render::quote;
use crate::resolve::Dijkstra;

const MAPPING_FIX: &str = "apoc.algo.dijkstra follows relationships that hold the whole key of both node tables under a reference the database enforces, and the columns of those keys compare as they are: declare the relationship with CREATE REL TABLE, or with a foreign key to the primary key, and declare each reference column with the type of the key that it references";
const KEY_FIX: &str = "apoc.algo.dijkstra takes node tables with a key of at most 16 columns: give the table a shorter key";

/// The relationships that a search can take, and where their weights are.
#[derive(Debug, Clone, PartialEq)]
pub struct Neighbours {
    /// The number of key columns of a state.
    pub width: usize,
    /// Each step, with the column of its weight.
    pub edges: Vec<(ReachEdge, String)>,
}

impl Planner<'_> {
    pub(super) fn dijkstra(&mut self, rel: Plan, d: &Dijkstra) -> Result<Plan, Error> {
        let Some((edges, width)) = self.reach_edges(d.start, d.end, &d.choices) else {
            return Err(self.refuse("read.call.apoc", MAPPING_FIX));
        };
        if width > MAX_KEY {
            return Err(self.refuse("read.call.apoc", KEY_FIX));
        }
        let edges: Vec<(ReachEdge, String)> = edges
            .into_iter()
            .zip(&d.choices)
            .map(|(e, c)| {
                let column = self.m.relationships[c.source]
                    .properties
                    .iter()
                    .find(|p| p.name == d.property)
                    .expect("the resolver requires the property")
                    .column
                    .clone();
                (e, column)
            })
            .collect();
        for (e, weight) in &edges {
            let check = weight_check(e, weight);
            self.part_checks.push(check);
        }
        let mut args = self.state(d.start, width);
        args.extend(self.state(d.end, width));
        // the search runs on SQLite, which has its function
        self.walked = true;
        let alias = self.name("d");
        self.cols
            .insert(d.weight, Layout::value(col(&alias, "weight")));
        let found = Plan::Cheapest {
            input: Box::new(rel),
            neighbours: Box::new(Neighbours { width, edges }),
            args,
            alias,
        };
        Ok(
            match d.filter.as_ref().map(|f| self.value(f)).transpose()? {
                Some(predicate) => Plan::Filter {
                    input: Box::new(found),
                    predicate,
                },
                None => found,
            },
        )
    }

    /// The node `v` of the row as a state of the search: the number of its node table, and the
    /// columns of its key, `width` of them.
    fn state(&self, v: crate::resolve::VarId, width: usize) -> Vec<SExpr> {
        let labels = self.labels(v).to_vec();
        let (table, mut keys) = match labels[..] {
            [] => (SExpr::Null, Vec::new()),
            [label] => (SExpr::Int(label as i64), self.key_of_row(v, label).0),
            // the id is a list of the table and the key
            _ => {
                let id = self.cols[&v].id.clone();
                let name = SExpr::Call(SqlFn::JsonGet, vec![id.clone(), SExpr::Str("$[0]".into())]);
                let table = SExpr::Case {
                    subject: None,
                    branches: labels
                        .iter()
                        .map(|&l| {
                            let table = SExpr::Str(self.m.nodes[l].table.clone());
                            (eq(name.clone(), table), SExpr::Int(l as i64))
                        })
                        .collect(),
                    otherwise: None,
                };
                let longest = labels
                    .iter()
                    .map(|&l| self.m.nodes[l].key.len())
                    .max()
                    .unwrap_or(1);
                (
                    table,
                    (0..longest).map(|j| key_column(&id, j + 1)).collect(),
                )
            }
        };
        keys.resize(width, SExpr::Null);
        let mut out = vec![table];
        out.extend(keys);
        out
    }
}

/// One weight that no minimum can be taken over, anywhere in the table, fails the statement: the
/// search stops at the end, and would miss one past it. Text and blobs sort above every number.
fn weight_check(e: &ReachEdge, weight: &str) -> String {
    let (table, w) = (quote(&e.table), quote(weight));
    let bad = format!("{w} IS NULL OR {w} < 0 OR {w} >= 9e999");
    let ends = e
        .from
        .iter()
        .chain(&e.to)
        .map(|c| format!("{} IS NOT NULL", quote(c)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let message = format!(
        "apoc.algo.dijkstra: a relationship in the table {} has a weight that is not a finite number of 0 or more: find them with SELECT * FROM {table} WHERE {bad}, and give each such a number",
        e.table
    );
    format!(
        "SELECT {}, {} FROM {table} WHERE ({bad}) AND {ends} LIMIT 1",
        sql_text(SEARCH_FAILED),
        sql_text(&message)
    )
}
