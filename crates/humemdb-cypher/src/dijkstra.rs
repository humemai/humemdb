//! The minimum total cost between two nodes, which `CALL apoc.algo.dijkstra` asks for (#1179,
//! `docs/research/weighted-path.md`).
//!
//! The search is a Dijkstra loop that takes the relationships out of a node from a closure, so it
//! does no I/O itself. With the feature `sqlite`, [`register`] offers it to the compiled SQL as
//! the table-valued function [`FUNCTION`], which reads them with a prepared `SELECT`.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::hash::Hash;

#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "sqlite")]
pub use sqlite::register;

/// The table-valued function that runs the search: `humemdb_cheapest(neighbour_sql, start, end)`,
/// the statement that gives the relationships out of a node, and the states of the two ends, each
/// made by [`STATE`]. It has one row, `weight`, or none when the end is not reached.
///
/// `neighbour_sql` reads the state in `?1 .. ?N+1` and gives, for each relationship out of it,
/// the state at its other end and its weight: `N + 2` columns.
pub const FUNCTION: &str = "humemdb_cheapest";

/// The function that makes a state one value, `humemdb_state(t, k1, .., kN)`: the node table `t`
/// and the key of the node. It is null when `t` or `k1` is, as for a node that the row does not
/// hold.
pub const STATE: &str = "humemdb_state";

/// A weight that no minimum can be taken over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BadWeight {
    /// A weight is negative, or no finite number.
    Relationship,
    /// The weights of the cheapest path add up to infinity.
    Total,
}

impl std::fmt::Display for BadWeight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Relationship => {
                "apoc.algo.dijkstra: a weight is not a finite number of 0 or more"
            }
            Self::Total => {
                "apoc.algo.dijkstra: the weights of the cheapest path add up to infinity: divide every weight by the same number"
            }
        })
    }
}

impl std::error::Error for BadWeight {}

#[derive(Clone, Copy, PartialEq)]
struct Cost(f64);

impl Eq for Cost {}

impl Ord for Cost {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl PartialOrd for Cost {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// The lowest sum of weights from `start` to `end`, or `None` when no path leads there.
///
/// `neighbours` calls its second argument with the node at the other end and the weight of each
/// relationship out of the first. It is called at most once for a node, and never after `end`
/// has its cost. The queue gets an entry each time the cost of a node improves, so it holds at
/// most one entry for each relationship read.
pub fn cheapest<N, E>(
    start: N,
    end: &N,
    mut neighbours: impl FnMut(&N, &mut dyn FnMut(N, f64)) -> Result<(), E>,
) -> Result<Option<f64>, E>
where
    N: Clone + Eq + Hash,
    E: From<BadWeight>,
{
    // each node reached, with its best cost so far and whether that is the minimum
    let mut reached: Vec<(N, f64, bool)> = vec![(start.clone(), 0.0, false)];
    let mut numbers: HashMap<N, usize> = HashMap::from([(start, 0)]);
    let mut queue = BinaryHeap::from([Reverse((Cost(0.0), 0))]);
    let mut found: Vec<(N, f64)> = Vec::new();
    while let Some(Reverse((Cost(cost), at))) = queue.pop() {
        if reached[at].2 {
            continue;
        }
        reached[at].2 = true;
        if reached[at].0 == *end {
            return if cost.is_finite() {
                Ok(Some(cost))
            } else {
                Err(BadWeight::Total.into())
            };
        }
        let node = reached[at].0.clone();
        let mut bad = false;
        found.clear();
        neighbours(&node, &mut |next, weight| {
            bad |= !(weight.is_finite() && weight >= 0.0);
            found.push((next, weight));
        })?;
        if bad {
            return Err(BadWeight::Relationship.into());
        }
        for (next, weight) in found.drain(..) {
            let total = cost + weight;
            let number = match numbers.get(&next) {
                Some(&n) if reached[n].2 || total >= reached[n].1 => continue,
                Some(&n) => {
                    reached[n].1 = total;
                    n
                }
                None => {
                    numbers.insert(next.clone(), reached.len());
                    reached.push((next, total, false));
                    reached.len() - 1
                }
            };
            queue.push(Reverse((Cost(total), number)));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::{BadWeight, cheapest};

    type Edges = [(u32, u32, f64)];

    fn run(edges: &Edges, start: u32, end: u32) -> (Result<Option<f64>, BadWeight>, Vec<u32>) {
        let mut expanded = Vec::new();
        let answer = cheapest(start, &end, |&n, out| {
            expanded.push(n);
            for &(a, b, w) in edges.iter().filter(|e| e.0 == n) {
                assert_eq!(a, n);
                out(b, w);
            }
            Ok(())
        });
        (answer, expanded)
    }

    #[test]
    fn the_cheaper_way_beats_the_shorter_one() {
        let edges = [(1, 2, 9.0), (1, 3, 1.0), (3, 2, 1.0)];
        assert_eq!(run(&edges, 1, 2).0, Ok(Some(2.0)));
    }

    #[test]
    fn a_node_is_expanded_once_and_a_zero_cycle_ends() {
        let edges = [(1, 2, 0.0), (2, 1, 0.0), (2, 2, 0.0), (1, 2, 0.0)];
        let (answer, expanded) = run(&edges, 1, 9);
        assert_eq!(answer, Ok(None));
        assert_eq!(expanded, [1, 2]);
    }

    #[test]
    fn a_start_that_is_the_end_reads_nothing() {
        assert_eq!(run(&[(1, 1, 5.0)], 1, 1), (Ok(Some(0.0)), vec![]));
    }

    #[test]
    fn a_weight_without_a_minimum_is_an_error() {
        for w in [-1.0, f64::NAN, f64::INFINITY] {
            assert_eq!(run(&[(1, 2, w)], 1, 2).0, Err(BadWeight::Relationship));
        }
        let edges = [(1, 2, f64::MAX), (2, 3, f64::MAX)];
        assert_eq!(run(&edges, 1, 3).0, Err(BadWeight::Total));
    }
}
