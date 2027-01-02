//! PageRank and weakly connected components, which `CALL page_rank` and
//! `CALL weakly_connected_components` ask for (#1369, `docs/cypher.md`).
//!
//! The nodes are the numbers `0 .. n` and the relationships pairs of them, so the computation does
//! no I/O. With the feature `sqlite`, [`register`] offers it to the compiled SQL as the
//! table-valued function [`FUNCTION`], which reads the graph from the tables each time.

#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "sqlite")]
pub use sqlite::register;

/// The table-valued function: `humemdb_graph(algorithm, node_sql, edge_sql)`, with the name of
/// the procedure, the statement that gives the state of each node in order, and the one that
/// gives the states of both ends of each relationship. It has one row, `state, value`, for each
/// node, and an equality on `state` finds one.
pub const FUNCTION: &str = "humemdb_graph";

/// The damping factor, as Neo4j, LadybugDB, and networkx have it by default.
const DAMPING: f64 = 0.85;
/// PageRank ends when the scores, which add up to 1, change by less than this in one round.
const TOLERANCE: f64 = 1e-10;
/// A bound on the rounds. The change is at most `2 * DAMPING.powi(k)` after round `k`, which is
/// under [`TOLERANCE`] from round 146 on.
const ROUNDS: usize = 200;
/// The nodes or relationships of the components between two calls of `tick`.
const PART: usize = 1 << 16;

/// The score of each of `nodes` nodes; `edges` are `(to, from)`, sorted, so that the sums are
/// taken in one order and a graph has one answer. A node without a relationship out of it gives
/// its score to every node in equal parts. `tick` is called once a round, and stops it.
pub fn page_rank<E>(
    nodes: usize,
    edges: &[(u32, u32)],
    mut tick: impl FnMut(usize) -> Result<(), E>,
) -> Result<Vec<f64>, E> {
    let n = nodes as f64;
    let mut out = vec![0u32; nodes];
    for &(_, from) in edges {
        out[from as usize] += 1;
    }
    let mut rank = vec![1.0 / n; nodes];
    let mut share = vec![0.0; nodes];
    let mut next = vec![0.0; nodes];
    for _ in 0..ROUNDS {
        tick(nodes + edges.len())?;
        let mut dangling = 0.0;
        for i in 0..nodes {
            if out[i] == 0 {
                dangling += rank[i];
            } else {
                share[i] = DAMPING * rank[i] / f64::from(out[i]);
            }
        }
        next.fill((1.0 - DAMPING + DAMPING * dangling) / n);
        for &(to, from) in edges {
            next[to as usize] += share[from as usize];
        }
        let change: f64 = rank.iter().zip(&next).map(|(a, b)| (a - b).abs()).sum();
        std::mem::swap(&mut rank, &mut next);
        if change < TOLERANCE {
            break;
        }
    }
    Ok(rank)
}

/// The component of each node, whichever way its relationships point. The components are
/// numbered from 0 in the order of their first nodes.
pub fn components<E>(
    nodes: usize,
    edges: &[(u32, u32)],
    mut tick: impl FnMut(usize) -> Result<(), E>,
) -> Result<Vec<i64>, E> {
    fn root(parent: &mut [u32], mut i: u32) -> u32 {
        while parent[i as usize] != i {
            let up = parent[parent[i as usize] as usize];
            parent[i as usize] = up;
            i = up;
        }
        i
    }
    let mut parent: Vec<u32> = (0..nodes as u32).collect();
    for part in edges.chunks(PART) {
        tick(part.len())?;
        for &(a, b) in part {
            let (a, b) = (root(&mut parent, a), root(&mut parent, b));
            // the lower number stays the root, so that a root is the first node of its
            // component
            parent[a.max(b) as usize] = a.min(b);
        }
    }
    let mut group = vec![0; nodes];
    let mut found = 0;
    for i in 0..nodes {
        if i % PART == 0 {
            tick(PART.min(nodes - i))?;
        }
        let r = root(&mut parent, i as u32) as usize;
        group[i] = if r == i {
            found += 1;
            found - 1
        } else {
            group[r]
        };
    }
    Ok(group)
}

#[cfg(test)]
mod tests {
    use super::{components, page_rank};

    #[test]
    fn a_cycle_shares_the_score_and_isolated_nodes_are_their_own_groups() {
        let edges = [(0, 2), (1, 0), (2, 1)];
        let rank = page_rank(3, &edges, |_| Ok::<_, ()>(())).unwrap();
        assert!(
            rank.iter().all(|r| (r - 1.0 / 3.0).abs() < 1e-9),
            "{rank:?}"
        );
        let groups = components(5, &[(4, 1), (3, 2)], |_| Ok::<_, ()>(()));
        assert_eq!(groups, Ok(vec![0, 1, 2, 2, 1]));
        assert!(page_rank(0, &[], |_| Ok::<_, ()>(())).unwrap().is_empty());
    }

    #[test]
    fn a_tick_that_fails_stops_the_rounds() {
        assert_eq!(page_rank(2, &[(1, 0)], |_| Err("stop")), Err("stop"));
        assert_eq!(components(2, &[(1, 0)], |_| Err("stop")), Err("stop"));
    }
}
