//! [`Ids`], the rows of one node. A node may have very many, so a copy of the set costs nothing, and a row is added, taken out,
//! or looked for along one path of a tree: a treap whose paths are copied only where two copies of the set share them.

use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, LazyLock};

type Tree = Option<Arc<Row>>;

#[derive(Clone)]
struct Row {
    id: i64,
    /// above those of the rows below: random, so that the tree is shallow whatever the ids are
    rank: u32,
    /// the rows of this one and those below
    len: u32,
    left: Tree,
    right: Tree,
}

static RANKS: LazyLock<RandomState> = LazyLock::new(RandomState::new);

/// The rows of the trees that were looked at, on this thread: what a test of the work of a write counts.
#[cfg(test)]
pub(crate) mod visits {
    use std::cell::Cell;
    thread_local!(pub(crate) static SEEN: Cell<u64> = const { Cell::new(0) });
}

fn visit() {
    #[cfg(test)]
    visits::SEEN.set(visits::SEEN.get() + 1);
}

fn len(t: &Tree) -> u32 {
    t.as_ref().map_or(0, |r| r.len)
}

impl Row {
    fn count(&mut self) {
        self.len = 1 + len(&self.left) + len(&self.right);
    }
}

/// The rows below `id` and those above it; `id` is none of them.
fn split(t: Tree, id: i64) -> (Tree, Tree) {
    let Some(mut t) = t else { return (None, None) };
    visit();
    let row = Arc::make_mut(&mut t);
    if row.id < id {
        let (low, high) = split(row.right.take(), id);
        row.right = low;
        row.count();
        (Some(t), high)
    } else {
        let (low, high) = split(row.left.take(), id);
        row.left = high;
        row.count();
        (low, Some(t))
    }
}

/// One tree of two, where the rows of `low` are all below those of `high`.
fn merge(low: Tree, high: Tree) -> Tree {
    match (low, high) {
        (Some(mut low), Some(mut high)) => {
            visit();
            if low.rank >= high.rank {
                let row = Arc::make_mut(&mut low);
                row.right = merge(row.right.take(), Some(high));
                row.count();
                Some(low)
            } else {
                let row = Arc::make_mut(&mut high);
                row.left = merge(Some(low), row.left.take());
                row.count();
                Some(high)
            }
        }
        (low, high) => low.or(high),
    }
}

/// Adds a row that is not there.
fn insert(t: &mut Tree, mut new: Row) {
    match t {
        Some(t) if t.rank >= new.rank => {
            visit();
            let row = Arc::make_mut(t);
            row.len += 1;
            let below = if new.id < row.id {
                &mut row.left
            } else {
                &mut row.right
            };
            insert(below, new);
        }
        _ => {
            (new.left, new.right) = split(t.take(), new.id);
            new.count();
            *t = Some(Arc::new(new));
        }
    }
}

/// Takes out a row that is there.
fn remove(t: &mut Tree, id: i64) {
    let Some(arc) = t else { return };
    visit();
    let row = Arc::make_mut(arc);
    if row.id == id {
        *t = merge(row.left.take(), row.right.take());
        return;
    }
    row.len -= 1;
    let below = if id < row.id {
        &mut row.left
    } else {
        &mut row.right
    };
    remove(below, id);
}

/// The rows of one node, all those of one vector: at least one. A node of one row, which is almost every node, takes no memory
/// beyond its id.
#[derive(Clone)]
pub(crate) struct Ids(Held);

#[derive(Clone)]
enum Held {
    One(i64),
    /// two rows or more
    Many(Arc<Row>),
}

fn row(id: i64) -> Row {
    Row {
        id,
        rank: RANKS.hash_one(id) as u32,
        len: 1,
        left: None,
        right: None,
    }
}

impl Ids {
    pub(crate) fn one(id: i64) -> Self {
        Self(Held::One(id))
    }

    pub(crate) fn len(&self) -> usize {
        match &self.0 {
            Held::One(_) => 1,
            Held::Many(t) => t.len as usize,
        }
    }

    /// The smallest id.
    pub(crate) fn first(&self) -> i64 {
        match &self.0 {
            Held::One(id) => *id,
            Held::Many(t) => {
                let mut t = t;
                while let Some(left) = &t.left {
                    visit();
                    t = left;
                }
                t.id
            }
        }
    }

    /// Whether the node has this one row only.
    pub(crate) fn is_one(&self) -> bool {
        matches!(self.0, Held::One(_))
    }

    pub(crate) fn contains(&self, id: i64) -> bool {
        self.at_least(id) == Some(id)
    }

    /// From the smallest on.
    pub(crate) fn iter(&self) -> impl Iterator<Item = i64> + '_ {
        let (one, tree) = match &self.0 {
            Held::One(id) => (Some(*id), None),
            Held::Many(t) => (None, Some(t)),
        };
        // the rows that are still to come, each before those at its right; the next on top
        let mut next: Vec<&Row> = Vec::new();
        let mut down = tree;
        let rest = std::iter::from_fn(move || {
            while let Some(row) = down {
                visit();
                next.push(row);
                down = row.left.as_ref();
            }
            let row = next.pop()?;
            down = row.right.as_ref();
            Some(row.id)
        });
        one.into_iter().chain(rest)
    }

    /// The smallest id of the node that is `from` or more.
    fn at_least(&self, from: i64) -> Option<i64> {
        match &self.0 {
            Held::One(id) => Some(*id).filter(|&id| id >= from),
            Held::Many(t) => {
                let (mut t, mut found) = (Some(t), None);
                while let Some(row) = t {
                    visit();
                    t = if row.id >= from {
                        found = Some(row.id);
                        row.left.as_ref()
                    } else {
                        row.right.as_ref()
                    };
                }
                found
            }
        }
    }

    /// The ids that `others`, which is in order, has too, from the smallest on. Each of the two skips ahead to where the other
    /// is, so that many ids of one that the other lacks are not looked at one by one.
    pub(crate) fn among<'a>(&'a self, mut others: &'a [i64]) -> impl Iterator<Item = i64> + 'a {
        let mut from = i64::MIN;
        std::iter::from_fn(move || {
            loop {
                others = &others[others.partition_point(|&other| other < from)..];
                let (&other, rest) = others.split_first()?;
                from = self.at_least(other)?;
                if from == other {
                    others = rest;
                    return Some(other);
                }
            }
        })
    }

    /// Adds a row, where it is not there.
    pub(crate) fn add(&mut self, id: i64) {
        if self.contains(id) {
            return;
        }
        let mut tree = Some(match std::mem::replace(&mut self.0, Held::One(id)) {
            Held::One(one) => Arc::new(row(one)),
            Held::Many(t) => t,
        });
        insert(&mut tree, row(id));
        if let Some(tree) = tree {
            self.0 = Held::Many(tree);
        }
    }

    /// Takes out a row, where it is there and is not the only one.
    pub(crate) fn take_out(&mut self, id: i64) {
        if self.is_one() || !self.contains(id) {
            return;
        }
        let Held::Many(t) = std::mem::replace(&mut self.0, Held::One(id)) else {
            return;
        };
        let mut tree = Some(t);
        remove(&mut tree, id);
        if let Some(tree) = tree {
            self.0 = if tree.len == 1 {
                Held::One(tree.id)
            } else {
                Held::Many(tree)
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn all(ids: &Ids) -> Vec<i64> {
        ids.iter().collect()
    }

    #[test]
    fn the_rows_of_a_node_that_a_list_has_too() {
        let mut ids = Ids::one(i64::MIN);
        for id in [-3, 4, 5, 9, i64::MAX] {
            ids.add(id);
        }
        let among = |others: &[i64]| ids.among(others).collect::<Vec<_>>();
        assert_eq!(among(&[]), [0i64; 0]);
        assert_eq!(among(&[-4, 0, 6, 10]), [0i64; 0]);
        assert_eq!(among(&[-3, 0, 1, 5, 9, 11]), [-3, 5, 9]);
        assert_eq!(among(&[i64::MIN, 4, i64::MAX]), [i64::MIN, 4, i64::MAX]);
        assert_eq!(Ids::one(7).among(&[1, 7, 8]).collect::<Vec<_>>(), [7]);
    }

    /// As a set of the standard library does, and a copy stays as it was.
    #[test]
    fn rows_come_and_go_and_copies_stay() {
        let mut ids = Ids::one(0);
        let mut set = BTreeSet::from([0]);
        let mut copies = Vec::new();
        let mut x = 1u64;
        for step in 0..20_000 {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let id = (x >> 40) as i64 % 300;
            if (x >> 33) & 1 == 0 {
                ids.add(id);
                set.insert(id);
            } else if set.len() > 1 {
                ids.take_out(id);
                set.remove(&id);
            }
            assert_eq!(ids.len(), set.len());
            assert_eq!(ids.is_one(), set.len() == 1);
            assert_eq!(Some(&ids.first()), set.first());
            assert_eq!(ids.contains(id), set.contains(&id));
            if step % 997 == 0 {
                copies.push((ids.clone(), set.clone()));
            }
        }
        for (ids, set) in copies {
            assert_eq!(all(&ids), set.into_iter().collect::<Vec<_>>());
        }
    }

    /// One row joins or leaves along one path, however many there are, also while a copy is held.
    #[test]
    fn a_row_joins_and_leaves_along_one_path() {
        let mut ids = Ids::one(0);
        (1..100_000).for_each(|id| ids.add(id));
        let held = ids.clone();
        let before = visits::SEEN.get();
        for id in 100_000..100_100 {
            ids.add(id);
            ids.take_out(id - 50_000);
        }
        // a tree of that size is some 40 rows deep
        let seen = visits::SEEN.get() - before;
        assert!(seen < 100 * 500, "{seen}");
        assert_eq!((held.len(), ids.len()), (100_000, 100_000));
    }
}
