//! The graph in memory: for each slot, a node, its rows' ids, its code, and its links, in chunks of 1,024 slots, and [`Changes`]
//! to lay over it. The rows of one vector share one node: [`Ids`].
//!
//! A [`Store`] holds committed rows only. A writer never changes it in place while it works: its graph steps write [`Changes`], which
//! [`Store::apply`] moves into the store when they are committed. A [`View`] is the store with changes over it.

use std::collections::{BTreeSet, HashMap, HashSet, TryReserveError, VecDeque};
use std::hash::{BuildHasher, BuildHasherDefault, Hasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use hashbrown::HashTable;
use humemdb_vector_form::GraphSettings;
use parking_lot::Mutex;

use crate::graph::Coder;

/// The slot of the start point. It is part of the graph, holds no row, and is never a result.
pub(crate) const START: u32 = 0;
/// Slots are below this: a log entry marks a slot with the highest bit.
pub(crate) const SLOTS: u32 = 1 << 31;

const CHUNK: usize = 1024;

struct Chunk {
    used: Vec<bool>,
    /// the smallest id of the node's rows; the others are in [`Store::more`]
    ids: Vec<i64>,
    codes: Vec<u8>,
    /// `max_degree + 1` words per slot: the length, then the neighbors
    links: Vec<u32>,
}

/// The error of a reservation that failed, for a table that gives one of its own.
fn no_memory() -> TryReserveError {
    Vec::<u8>::new()
        .try_reserve(usize::MAX)
        .expect_err("more than a vector can hold")
}

/// A vector of `n` default values, or an error where the memory is not to be had (never an abort).
fn filled<T: Clone + Default>(n: usize) -> Result<Vec<T>, TryReserveError> {
    let mut v = Vec::new();
    v.try_reserve_exact(n)?;
    v.resize(n, T::default());
    Ok(v)
}

/// The rows of one node, all those of one vector: at least one. A node of one row, which is almost every node, takes no memory
/// beyond its id.
#[derive(Clone, Debug)]
pub(crate) struct Ids {
    first: i64,
    /// the others, each larger than `first`; `None` where there are none
    more: Option<Arc<BTreeSet<i64>>>,
}

impl Ids {
    pub(crate) fn one(id: i64) -> Self {
        Self {
            first: id,
            more: None,
        }
    }

    pub(crate) fn len(&self) -> usize {
        1 + self.more.as_ref().map_or(0, |m| m.len())
    }

    pub(crate) fn first(&self) -> i64 {
        self.first
    }

    /// Whether the node has this one row only.
    pub(crate) fn is_one(&self) -> bool {
        self.more.is_none()
    }

    /// From the smallest on.
    pub(crate) fn iter(&self) -> impl Iterator<Item = i64> + '_ {
        std::iter::once(self.first).chain(self.more.iter().flat_map(|m| m.iter().copied()))
    }

    /// The smallest id of the node that is `from` or more.
    fn at_least(&self, from: i64) -> Option<i64> {
        if from <= self.first {
            return Some(self.first);
        }
        self.more.as_ref()?.range(from..).next().copied()
    }

    /// The ids that `others`, which is in order, has too, from the smallest on. Each of the two skips ahead to where the other
    /// is, so that many ids of one that the other lacks are not looked at one by one.
    pub(crate) fn among<'a>(&'a self, mut others: &'a [i64]) -> impl Iterator<Item = i64> + 'a {
        let mut from = self.first;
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

    /// Adds a row that is not there.
    pub(crate) fn add(&mut self, mut id: i64) {
        if id < self.first {
            std::mem::swap(&mut id, &mut self.first);
        }
        Arc::make_mut(self.more.get_or_insert_default()).insert(id);
    }

    /// Takes out a row that is there, and is not the only one.
    pub(crate) fn take_out(&mut self, id: i64) {
        let Some(more) = &mut self.more else { return };
        let more = Arc::make_mut(more);
        if id == self.first {
            if let Some(next) = more.pop_first() {
                self.first = next;
            }
        } else {
            more.remove(&id);
        }
        if more.is_empty() {
            self.more = None;
        }
    }
}

/// One slot's node. `code` is shared between a change and the store it is applied to.
#[derive(Clone)]
pub(crate) struct Node {
    pub(crate) ids: Ids,
    pub(crate) code: Arc<[u8]>,
}

/// Which committed state a store holds. `incarnation` is 0 for a store that holds none, or that must be loaded again.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(crate) struct Stamp {
    pub(crate) incarnation: i64,
    /// counts the writes; a number is used again after a rollback, with another `token`
    pub(crate) seq: i64,
    pub(crate) token: i64,
}

/// The row ids that the latest writes changed.
#[derive(Default)]
pub(crate) struct History {
    /// complete for every write after this one
    since: i64,
    writes: VecDeque<(i64, i64)>,
}

impl History {
    pub(crate) fn from(seq: i64) -> Self {
        Self {
            since: seq,
            writes: VecDeque::new(),
        }
    }

    pub(crate) fn push(&mut self, seq: i64, id: i64, kept: usize) {
        self.writes.push_back((seq, id));
        while self.writes.len() > kept {
            if let Some((seq, _)) = self.writes.pop_front() {
                self.since = seq;
            }
        }
    }

    /// The rows written after `seq`, or `None` where that is no longer known.
    pub(crate) fn after(&self, seq: i64) -> Option<HashSet<i64>> {
        (seq >= self.since).then(|| {
            self.writes
                .iter()
                .filter(|w| w.0 > seq)
                .map(|w| w.1)
                .collect()
        })
    }
}

pub(crate) struct Store {
    pub(crate) stamp: Stamp,
    pub(crate) history: History,
    /// `None` until the graph has started
    pub(crate) coder: Option<Arc<Coder>>,
    code_bytes: usize,
    graph: GraphSettings,
    chunks: Vec<Chunk>,
    /// The slots of the nodes whose smallest id cannot be found from the slot number, found by that id, which `chunks` hold.
    mapped: HashTable<u32>,
    hasher: RandomState,
    /// Live nodes omitted from `mapped`.
    aligned_count: usize,
    /// for the slots of more than one row, the rows but the smallest, see [`Ids`]
    more: BySlot<Arc<BTreeSet<i64>>>,
    /// where those rows are: they are the rows in `more`
    others: HashMap<i64, u32>,
    /// slots below `end` that hold nothing
    free: BTreeSet<u32>,
    /// the first slot that was never used
    end: u32,
}

impl Store {
    pub(crate) fn new(code_bytes: usize, graph: GraphSettings) -> Self {
        Self {
            stamp: Stamp::default(),
            history: History::default(),
            coder: None,
            code_bytes,
            graph,
            chunks: Vec::new(),
            mapped: HashTable::new(),
            hasher: RandomState::new(),
            aligned_count: 0,
            more: BySlot::default(),
            others: HashMap::new(),
            free: BTreeSet::new(),
            end: START + 1,
        }
    }

    /// The most links a slot holds.
    pub(crate) fn max_degree(&self) -> usize {
        self.graph.max_degree.into()
    }

    pub(crate) fn build_list_size(&self) -> usize {
        self.graph.build_list_size.into()
    }

    /// The rows in the graph.
    pub(crate) fn len(&self) -> usize {
        self.nodes() + self.others.len()
    }

    /// The nodes, but for that of the start point.
    fn nodes(&self) -> usize {
        self.mapped.len() + self.aligned_count
    }

    /// The rows of a slot that holds a node.
    fn rows_of(&self, slot: u32) -> Option<Ids> {
        self.at(slot).map(|(c, i)| Ids {
            first: c.ids[i],
            more: self.more.get(&slot).cloned(),
        })
    }

    // Slots start at one. Sequential keys commonly start at zero or one.
    fn aligned(id: i64, slot: u32) -> bool {
        id == i64::from(slot) || id == i64::from(slot) - 1
    }

    /// Enters the smallest id of the node of `slot`, which `chunks` hold by now.
    fn enter(&mut self, id: i64, slot: u32) -> Result<(), TryReserveError> {
        if Self::aligned(id, slot) {
            self.aligned_count += 1;
            return Ok(());
        }
        let (chunks, hasher) = (&self.chunks, &self.hasher);
        let of =
            |&slot: &u32| hasher.hash_one(chunks[slot as usize / CHUNK].ids[slot as usize % CHUNK]);
        self.mapped.try_reserve(1, of).map_err(|_| no_memory())?;
        self.mapped.insert_unique(hasher.hash_one(id), slot, of);
        Ok(())
    }

    /// Takes out what [`Store::enter`] entered: before `chunks` change.
    fn leave_out(&mut self, id: i64, slot: u32) {
        if Self::aligned(id, slot) {
            self.aligned_count -= 1;
        } else if let Ok(entry) = self
            .mapped
            .find_entry(self.hasher.hash_one(id), |&s| s == slot)
        {
            entry.remove();
        }
    }

    /// Enters the rows of `slot`, but for those of the start point, which has none.
    fn remember(&mut self, ids: &Ids, slot: u32) -> Result<(), TryReserveError> {
        if slot == START {
            return Ok(());
        }
        self.enter(ids.first, slot)?;
        for id in ids.iter().skip(1) {
            self.others.try_reserve(1)?;
            self.others.insert(id, slot);
        }
        Ok(())
    }

    /// Takes out what [`Store::remember`] entered for `slot`. An id may move from one slot to another within some changes: only
    /// an entry that points here is taken out.
    fn forget(&mut self, slot: u32) {
        let Some(old) = self.rows_of(slot) else {
            return;
        };
        if slot == START {
            return;
        }
        self.leave_out(old.first, slot);
        for id in old.iter().skip(1) {
            if self.others.get(&id) == Some(&slot) {
                self.others.remove(&id);
            }
        }
    }

    fn set_more(
        &mut self,
        slot: u32,
        more: Option<Arc<BTreeSet<i64>>>,
    ) -> Result<(), TryReserveError> {
        match more {
            Some(more) => {
                self.more.try_reserve(1)?;
                self.more.insert(slot, more);
            }
            None => {
                self.more.remove(&slot);
            }
        }
        Ok(())
    }

    /// Adds a row to the node of `slot`, which is there and is not the start point: for a load.
    pub(crate) fn join(&mut self, slot: u32, mut id: i64) -> Result<(), TryReserveError> {
        if self.at(slot).is_none() || slot == START {
            return Ok(());
        }
        let (c, i) = (slot as usize / CHUNK, slot as usize % CHUNK);
        let first = self.chunks[c].ids[i];
        self.others.try_reserve(1)?;
        self.more.try_reserve(1)?;
        if id < first {
            self.leave_out(first, slot);
            self.chunks[c].ids[i] = id;
            self.enter(id, slot)?;
            id = first;
        }
        self.others.insert(id, slot);
        Arc::make_mut(self.more.entry(slot).or_default()).insert(id);
        Ok(())
    }

    fn lookup(&self, id: i64) -> Option<u32> {
        // A slot can be empty or reused. Verify both liveness and the full ID.
        if self.aligned_count != 0 && (0..i64::from(SLOTS)).contains(&id) {
            let at = id as u32;
            for slot in [at, at + 1] {
                if slot != START && self.at(slot).is_some_and(|(c, i)| c.ids[i] == id) {
                    return Some(slot);
                }
            }
        }
        let first = |&slot: &u32| self.at(slot).is_some_and(|(c, i)| c.ids[i] == id);
        self.mapped
            .find(self.hasher.hash_one(id), first)
            .or_else(|| self.others.get(&id))
            .copied()
    }

    fn at(&self, slot: u32) -> Option<(&Chunk, usize)> {
        let c = self.chunks.get(slot as usize / CHUNK)?;
        let i = slot as usize % CHUNK;
        c.used[i].then_some((c, i))
    }

    fn grow(&mut self, slot: u32) -> Result<(), TryReserveError> {
        while slot as usize / CHUNK >= self.chunks.len() {
            let chunk = Chunk {
                used: filled(CHUNK)?,
                ids: filled(CHUNK)?,
                codes: filled(CHUNK * self.code_bytes)?,
                links: filled(CHUNK * (self.max_degree() + 1))?,
            };
            self.chunks.try_reserve(1)?;
            self.chunks.push(chunk);
        }
        Ok(())
    }

    /// Moves committed changes in. On an error the store holds a part of them and is to be thrown away.
    pub(crate) fn apply(&mut self, changes: Changes) -> Result<(), TryReserveError> {
        let w = self.max_degree() + 1;
        for &slot in changes.nodes.keys().chain(changes.regrouped.keys()) {
            self.forget(slot);
        }
        for (slot, node) in &changes.nodes {
            match node {
                Some(node) => {
                    self.grow(*slot)?;
                    let (c, i) = (*slot as usize / CHUNK, *slot as usize % CHUNK);
                    let n = self.code_bytes;
                    let chunk = &mut self.chunks[c];
                    chunk.used[i] = true;
                    chunk.ids[i] = node.ids.first;
                    chunk.codes[i * n..][..n].copy_from_slice(&node.code);
                    chunk.links[i * w] = 0;
                    self.set_more(*slot, node.ids.more.clone())?;
                }
                None => {
                    if let Some(chunk) = self.chunks.get_mut(*slot as usize / CHUNK) {
                        chunk.used[*slot as usize % CHUNK] = false;
                        chunk.links[*slot as usize % CHUNK * w] = 0;
                    }
                    self.set_more(*slot, None)?;
                }
            }
        }
        for (slot, ids) in &changes.regrouped {
            if self.at(*slot).is_some() {
                self.chunks[*slot as usize / CHUNK].ids[*slot as usize % CHUNK] = ids.first;
                self.set_more(*slot, ids.more.clone())?;
                self.remember(ids, *slot)?;
            }
        }
        for (slot, node) in &changes.nodes {
            if let Some(node) = node {
                self.remember(&node.ids, *slot)?;
                for gap in self.end..*slot {
                    self.free.insert(gap);
                }
                self.end = self.end.max(*slot + 1);
                self.free.remove(slot);
            } else if *slot != START && *slot < self.end {
                self.free.insert(*slot);
            }
        }
        for (slot, links) in changes.links.into_iter().flat_map(Mutex::into_inner) {
            self.set_links(slot, &links);
        }
        Ok(())
    }

    /// Puts a saved row in its slot. The slots come in order, each one once.
    pub(crate) fn place(
        &mut self,
        slot: u32,
        id: i64,
        code: &[u8],
        links: impl Iterator<Item = u32>,
    ) -> Result<(), TryReserveError> {
        self.grow(slot)?;
        let (c, i) = (slot as usize / CHUNK, slot as usize % CHUNK);
        let (n, w) = (self.code_bytes, self.max_degree() + 1);
        let chunk = &mut self.chunks[c];
        chunk.used[i] = true;
        chunk.ids[i] = id;
        chunk.codes[i * n..][..n].copy_from_slice(code);
        let (held, row) = chunk.links[i * w..][..w]
            .split_first_mut()
            .expect("a row of links starts with their number");
        *held = 0;
        for (to, link) in row.iter_mut().zip(links) {
            *to = link;
            *held += 1;
        }
        self.remember(&Ids::one(id), slot)?;
        self.free.extend(self.end..slot);
        self.end = self.end.max(slot + 1);
        Ok(())
    }

    /// Sets the links of a slot that holds a row.
    pub(crate) fn set_links(&mut self, slot: u32, links: &[u32]) {
        if self.at(slot).is_none() {
            return;
        }
        let (most, w) = (self.max_degree(), self.max_degree() + 1);
        let row = &mut self.chunks[slot as usize / CHUNK].links[slot as usize % CHUNK * w..][..w];
        let n = links.len().min(most);
        row[0] = n as u32;
        row[1..=n].copy_from_slice(&links[..n]);
    }
}

/// Spreads the numbers of slots, which nobody outside chooses, over a hash table.
#[derive(Default, Clone, Copy)]
pub(crate) struct Spread(u64);

impl Hasher for Spread {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.write_u32(u32::from(*b));
        }
    }

    fn write_u32(&mut self, n: u32) {
        // the golden ratio in 64 bits; the table takes its place from the low bits, where the product is weakest
        let x = (self.0 ^ u64::from(n)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        self.0 = x ^ (x >> 32);
    }
}

type BySlot<T> = HashMap<u32, T, BuildHasherDefault<Spread>>;
pub(crate) type Slots = HashSet<u32, BuildHasherDefault<Spread>>;

/// The parts of the links that are locked apart.
const PARTS: usize = 32;

/// Slots that differ from a store: nodes that came, nodes that went (`None`), nodes whose rows changed, and link lists. Also what
/// one graph step wrote, so that it can be saved.
#[derive(Default)]
pub(crate) struct Changes {
    nodes: BySlot<Option<Node>>,
    /// the rows of the store's nodes that gained or lost some
    regrouped: BySlot<Ids>,
    /// The graph algorithms write lists through a shared reference, on several threads: a lock for each part of the slots.
    links: [Mutex<BySlot<Vec<u32>>>; PARTS],
    /// where a changed id is now
    ids: HashMap<i64, Option<u32>>,
    /// slots that the changes emptied and have not filled again
    freed: BTreeSet<u32>,
    /// no free slot of the store below this is left to fill, so that they are not all looked at again for each new row
    past: AtomicU32,
    end: u32,
    /// the rows of the store plus or minus the changes
    grown: isize,
    /// and its nodes
    grown_nodes: isize,
    /// slots written since [`Changes::take_touched`]; true where the node or its rows changed, not only its links
    touched: Mutex<BySlot<bool>>,
    /// the hashes of the vectors of the nodes made since then, see [`Changes::made`]
    made: BySlot<i64>,
    /// the rows that joined or left a node that stayed since then, in order: slot, id, and whether it joined
    moves: Vec<(u32, i64, bool)>,
}

/// What [`Changes::take_touched`] gives: what is to be saved.
#[derive(Default)]
pub(crate) struct Touched {
    /// the slots written, in order, and whether the node or its rows changed
    pub(crate) slots: Vec<(u32, bool)>,
    /// the new nodes: each is saved with all its rows
    pub(crate) made: BySlot<i64>,
    /// for the other nodes: slot, id, and whether the row joined or left
    pub(crate) moves: Vec<(u32, i64, bool)>,
}

impl Changes {
    pub(crate) fn put(&mut self, slot: u32, node: Node) {
        self.freed.remove(&slot);
        self.end = self.end.max(slot + 1);
        if slot != START {
            for id in node.ids.iter() {
                self.ids.insert(id, Some(slot));
            }
            self.grown += node.ids.len() as isize;
            self.grown_nodes += 1;
        }
        self.regrouped.remove(&slot);
        self.nodes.insert(slot, Some(node));
        self.touched.get_mut().insert(slot, true);
    }

    /// Notes the hash of the vector of a node that was just put: it is saved, so that a later row of that vector finds it.
    pub(crate) fn made(&mut self, slot: u32, hash: i64) {
        self.made.insert(slot, hash);
    }

    fn unmap(&mut self, id: i64, slot: u32) {
        if self.ids.get(&id).copied().unwrap_or(Some(slot)) == Some(slot) {
            self.ids.insert(id, None);
        }
    }

    /// Empties a slot whose node has the rows `ids`.
    pub(crate) fn remove(&mut self, slot: u32, ids: &Ids) {
        for id in ids.iter() {
            self.unmap(id, slot);
        }
        self.grown -= ids.len() as isize;
        self.grown_nodes -= 1;
        self.regrouped.remove(&slot);
        self.made.remove(&slot);
        self.nodes.insert(slot, None);
        self.links[slot as usize % PARTS].get_mut().remove(&slot);
        self.freed.insert(slot);
        self.touched.get_mut().insert(slot, true);
    }

    /// Changes the rows of the node that `slot` has, over `store`.
    fn regroup(&mut self, store: &Store, slot: u32, f: impl FnOnce(&mut Ids)) {
        match self.nodes.get_mut(&slot) {
            Some(Some(node)) => f(&mut node.ids),
            Some(None) => return,
            None => {
                let Some(mut ids) = self.regrouped.remove(&slot).or_else(|| store.rows_of(slot))
                else {
                    return;
                };
                f(&mut ids);
                self.regrouped.insert(slot, ids);
            }
        }
        self.touched.get_mut().insert(slot, true);
    }

    /// A row of a node that has more of them leaves it.
    pub(crate) fn leave(&mut self, store: &Store, slot: u32, id: i64) {
        self.regroup(store, slot, |ids| ids.take_out(id));
        self.unmap(id, slot);
        self.grown -= 1;
        self.moves.push((slot, id, false));
    }

    /// A row joins the node of its vector.
    pub(crate) fn join(&mut self, store: &Store, slot: u32, id: i64) {
        self.regroup(store, slot, |ids| ids.add(id));
        self.ids.insert(id, Some(slot));
        self.grown += 1;
        self.moves.push((slot, id, true));
    }

    /// The ids of the rows in the slots `written` as `store` holds them and as these changes have them. A slot whose rows are as
    /// `store` has them counts too: they may have been others in between.
    pub(crate) fn changed(
        &self,
        store: &Store,
        written: &BTreeSet<u32>,
    ) -> (HashSet<i64>, HashSet<i64>) {
        let (mut had, mut has) = (HashSet::new(), HashSet::new());
        for &slot in written.iter().filter(|slot| **slot != START) {
            if let Some(ids) = store.rows_of(slot) {
                had.extend(ids.iter());
            }
            if let Some(Some(node)) = self.nodes.get(&slot) {
                has.extend(node.ids.iter());
            }
        }
        (had, has)
    }

    pub(crate) fn set_links(&self, slot: u32, links: Vec<u32>) {
        self.links[slot as usize % PARTS].lock().insert(slot, links);
        self.touched.lock().entry(slot).or_insert(false);
    }

    /// Lays a slot as it is saved over `store`: its node, or none.
    pub(crate) fn load(&mut self, store: &Store, slot: u32, node: Option<Node>, links: Vec<u32>) {
        // the start point holds no row: its id is no row's
        if slot != START
            && let Some(old) = (View {
                store,
                changes: self,
            })
            .ids(slot)
        {
            self.remove(slot, &old);
        }
        if let Some(node) = node {
            self.put(slot, node);
            self.set_links(slot, links);
        }
    }

    /// What was written since the last call.
    pub(crate) fn take_touched(&mut self) -> Touched {
        let mut slots: Vec<(u32, bool)> =
            std::mem::take(self.touched.get_mut()).into_iter().collect();
        slots.sort_unstable();
        Touched {
            slots,
            made: std::mem::take(&mut self.made),
            moves: std::mem::take(&mut self.moves),
        }
    }
}

/// A store with changes over it: what one connection sees.
#[derive(Clone, Copy)]
pub(crate) struct View<'a> {
    pub(crate) store: &'a Store,
    pub(crate) changes: &'a Changes,
}

impl<'a> View<'a> {
    /// The first slot that was never used.
    pub(crate) fn end(self) -> u32 {
        self.store.end.max(self.changes.end)
    }

    /// The rows.
    pub(crate) fn len(self) -> usize {
        self.store.len().saturating_add_signed(self.changes.grown)
    }

    /// The nodes, but for that of the start point.
    pub(crate) fn nodes(self) -> usize {
        self.store
            .nodes()
            .saturating_add_signed(self.changes.grown_nodes)
    }

    pub(crate) fn code(self, slot: u32) -> Option<&'a [u8]> {
        match self.changes.nodes.get(&slot) {
            Some(node) => node.as_ref().map(|n| &*n.code),
            None => {
                let (c, i) = self.store.at(slot)?;
                let n = self.store.code_bytes;
                Some(&c.codes[i * n..][..n])
            }
        }
    }

    /// The rows of the node of a slot.
    pub(crate) fn ids(self, slot: u32) -> Option<Ids> {
        if let Some(ids) = self.changes.regrouped.get(&slot) {
            return Some(ids.clone());
        }
        match self.changes.nodes.get(&slot) {
            Some(node) => node.as_ref().map(|n| n.ids.clone()),
            None => self.store.rows_of(slot),
        }
    }

    pub(crate) fn slot_of(self, id: i64) -> Option<u32> {
        match self.changes.ids.get(&id) {
            Some(slot) => *slot,
            None => self.store.lookup(id),
        }
    }

    /// The links of a slot into `out`. A link may point at a slot that is empty by now or holds another row.
    pub(crate) fn links(self, slot: u32, out: &mut Vec<u32>) {
        out.clear();
        let changed = self.changes.links[slot as usize % PARTS].lock();
        if let Some(l) = changed.get(&slot) {
            out.extend_from_slice(l);
            return;
        }
        drop(changed);
        self.stored_links(slot, out);
    }

    /// Changes the links of a slot in one step for all threads, where `f` says that it changed them.
    pub(crate) fn edit_links(self, slot: u32, f: impl FnOnce(&mut Vec<u32>) -> bool) {
        let mut changed = self.changes.links[slot as usize % PARTS].lock();
        let wrote = match changed.get_mut(&slot) {
            Some(list) => f(list),
            None => {
                let mut list = Vec::new();
                self.stored_links(slot, &mut list);
                let wrote = f(&mut list);
                if wrote {
                    changed.insert(slot, list);
                }
                wrote
            }
        };
        drop(changed);
        if wrote {
            self.changes.touched.lock().entry(slot).or_insert(false);
        }
    }

    /// The links as the store has them, where the slot holds the store's row.
    fn stored_links(self, slot: u32, out: &mut Vec<u32>) {
        if !self.changes.nodes.contains_key(&slot)
            && let Some((c, i)) = self.store.at(slot)
        {
            let w = self.store.max_degree() + 1;
            let row = &c.links[i * w..][..w];
            out.extend_from_slice(&row[1..=(row[0] as usize).min(self.store.max_degree())]);
        }
    }

    /// A slot that holds nothing: the lowest one that was emptied, else a new one.
    pub(crate) fn free_slot(self) -> u32 {
        let emptied = self.changes.freed.first().copied();
        let past = self.changes.past.load(Ordering::Relaxed);
        let kept = self
            .store
            .free
            .range(past..)
            .copied()
            .find(|s| !self.changes.nodes.contains_key(s));
        self.changes
            .past
            .store(kept.unwrap_or(self.store.end), Ordering::Relaxed);
        match (emptied, kept) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => self.end(),
        }
    }
}

#[cfg(test)]
mod id_tests {
    use super::*;

    fn two_links() -> GraphSettings {
        GraphSettings {
            max_degree: 2,
            ..GraphSettings::default()
        }
    }

    #[test]
    fn sequential_ids_need_no_reverse_map_even_across_chunks() {
        for base in [0, 1] {
            let mut store = Store::new(1, two_links());
            store.place(START, 0, &[0], [].into_iter()).unwrap();
            for slot in 1..=CHUNK as u32 + 1 {
                let id = i64::from(slot) - 1 + base;
                store.place(slot, id, &[0], [].into_iter()).unwrap();
                assert_eq!(store.lookup(id), Some(slot));
            }
            assert_eq!(store.lookup(base - 1), None);
            assert_eq!(store.len(), CHUNK + 1);
            assert_eq!((store.mapped.capacity(), store.others.capacity()), (0, 0));
        }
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

    /// The rows of a node are found from each id, and the smallest is kept apart, whatever comes and goes.
    #[test]
    fn a_node_of_several_rows() {
        let mut store = Store::new(1, two_links());
        store.place(START, 0, &[0], [].into_iter()).unwrap();
        // 1 and 0 are found from the slot's number, 7 and -5 from the map
        store.place(1, 7, &[0], [].into_iter()).unwrap();
        for id in [1, 0, -5] {
            store.join(1, id).unwrap();
        }
        let all = |store: &Store| store.rows_of(1).unwrap().iter().collect::<Vec<_>>();
        assert_eq!(all(&store), [-5, 0, 1, 7]);
        assert_eq!((store.len(), store.others.len()), (4, 3));
        let mut held = vec![-5, 0, 1, 7];
        for gone in [-5, 1, 7] {
            let mut changes = Changes::default();
            changes.leave(&store, 1, gone);
            held.retain(|&id| id != gone);
            let view = View {
                store: &store,
                changes: &changes,
            };
            assert_eq!(view.slot_of(gone), None);
            assert_eq!(view.ids(1).unwrap().iter().collect::<Vec<_>>(), held);
            assert_eq!((view.len(), view.nodes()), (held.len(), 1));
            store.apply(changes).unwrap();
            assert_eq!(all(&store), held);
            assert_eq!(store.len(), held.len());
            assert!(held.iter().all(|&id| store.lookup(id) == Some(1)));
            assert_eq!(store.lookup(gone), None);
        }
        let mut changes = Changes::default();
        changes.remove(1, &Ids::one(0));
        store.apply(changes).unwrap();
        assert_eq!((store.len(), store.others.len()), (0, 0));
    }

    #[test]
    fn moved_ids_switch_between_direct_and_mapped_lookup() {
        let mut store = Store::new(1, two_links());
        store.place(START, 0, &[0], [].into_iter()).unwrap();
        let ids = [0, 2, i64::MAX, i64::MIN, -1, i64::from(SLOTS), 1];
        for (i, id) in ids.into_iter().enumerate() {
            store.place(i as u32 + 1, id, &[0], [].into_iter()).unwrap();
        }
        let mut slots: Vec<_> = (1..=ids.len() as u32).collect();
        for _ in 0..=ids.len() {
            let mut changes = Changes::default();
            for (&slot, id) in slots.iter().zip(ids) {
                assert_eq!(store.lookup(id), Some(slot));
                changes.remove(slot, &Ids::one(id));
            }
            assert_eq!(store.len(), ids.len());
            assert_eq!(store.lookup(3), None);
            assert_eq!(store.lookup(7), None);
            assert!(ids.iter().all(|&id| {
                View {
                    store: &store,
                    changes: &changes,
                }
                .slot_of(id)
                .is_none()
            }));

            slots.rotate_left(1);
            for (&slot, id) in slots.iter().zip(ids) {
                changes.put(
                    slot,
                    Node {
                        ids: Ids::one(id),
                        code: Arc::from([0]),
                    },
                );
            }
            store.apply(changes).unwrap();
        }
        let mut changes = Changes::default();
        for (&slot, id) in slots.iter().zip(ids) {
            changes.remove(slot, &Ids::one(id));
        }
        store.apply(changes).unwrap();
        assert_eq!(store.len(), 0);
        assert!(ids.iter().all(|&id| store.lookup(id).is_none()));
    }
}
