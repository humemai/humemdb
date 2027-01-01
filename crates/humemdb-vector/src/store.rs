//! The graph in memory: for each slot the row's id, its code, and its links, in chunks of 1,024 slots, and [`Changes`] to lay over it.
//!
//! A [`Store`] holds committed rows only. A writer never changes it in place while it works: its graph steps write [`Changes`], which
//! [`Store::apply`] moves into the store when they are committed. A [`View`] is the store with changes over it.

use std::collections::{BTreeSet, HashMap, HashSet, TryReserveError, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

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
    ids: Vec<i64>,
    codes: Vec<u8>,
    /// `max_degree + 1` words per slot: the length, then the neighbors
    links: Vec<u32>,
}

/// A vector of `n` default values, or an error where the memory is not to be had (never an abort).
fn filled<T: Clone + Default>(n: usize) -> Result<Vec<T>, TryReserveError> {
    let mut v = Vec::new();
    v.try_reserve_exact(n)?;
    v.resize(n, T::default());
    Ok(v)
}

/// One slot's row. `code` is shared between a change and the store it is applied to.
#[derive(Clone)]
pub(crate) struct Node {
    pub(crate) id: i64,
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
    /// Only IDs that cannot be found directly from the slot number.
    ids: HashMap<i64, u32>,
    /// Live rows omitted from the reverse map.
    aligned_count: usize,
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
            ids: HashMap::new(),
            aligned_count: 0,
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
        self.ids.len() + self.aligned_count
    }

    // Slots start at one. Sequential keys commonly start at zero or one.
    fn aligned(id: i64, slot: u32) -> bool {
        id == i64::from(slot) || id == i64::from(slot) - 1
    }

    fn remember(&mut self, id: i64, slot: u32) -> Result<(), TryReserveError> {
        if Self::aligned(id, slot) {
            self.aligned_count += 1;
        } else {
            self.ids.try_reserve(1)?;
            self.ids.insert(id, slot);
        }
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
        self.ids.get(&id).copied()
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
        for (slot, node) in &changes.nodes {
            // an id may move from one slot to another within the changes: only its own entry is taken out
            if let Some((c, i)) = self.at(*slot) {
                let old = c.ids[i];
                if *slot != START && Self::aligned(old, *slot) {
                    self.aligned_count -= 1;
                } else if self.ids.get(&old) == Some(slot) {
                    self.ids.remove(&old);
                }
            }
            match node {
                Some(node) => {
                    self.grow(*slot)?;
                    let (c, i) = (*slot as usize / CHUNK, *slot as usize % CHUNK);
                    let n = self.code_bytes;
                    let chunk = &mut self.chunks[c];
                    chunk.used[i] = true;
                    chunk.ids[i] = node.id;
                    chunk.codes[i * n..][..n].copy_from_slice(&node.code);
                    chunk.links[i * w] = 0;
                }
                None => {
                    if let Some(chunk) = self.chunks.get_mut(*slot as usize / CHUNK) {
                        chunk.used[*slot as usize % CHUNK] = false;
                        chunk.links[*slot as usize % CHUNK * w] = 0;
                    }
                }
            }
        }
        for (slot, node) in &changes.nodes {
            if let Some(node) = node {
                if *slot != START {
                    self.remember(node.id, *slot)?;
                }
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
        if slot != START {
            self.remember(id, slot)?;
        }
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

/// Slots that differ from a store: rows that came, rows that went (`None`), and link lists. Also what one graph step wrote, so that it
/// can be saved.
#[derive(Default)]
pub(crate) struct Changes {
    nodes: BySlot<Option<Node>>,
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
    /// slots written since [`Changes::take_touched`]; true where the row changed, not only its links
    touched: Mutex<BySlot<bool>>,
}

impl Changes {
    pub(crate) fn put(&mut self, slot: u32, node: Node) {
        self.freed.remove(&slot);
        self.end = self.end.max(slot + 1);
        if slot != START {
            self.ids.insert(node.id, Some(slot));
            self.grown += 1;
        }
        self.nodes.insert(slot, Some(node));
        self.touched.get_mut().insert(slot, true);
    }

    /// Empties a slot that held the row `id`.
    pub(crate) fn remove(&mut self, slot: u32, id: i64) {
        if self.ids.get(&id).copied().unwrap_or(Some(slot)) == Some(slot) {
            self.ids.insert(id, None);
        }
        self.grown -= 1;
        self.nodes.insert(slot, None);
        self.links[slot as usize % PARTS].get_mut().remove(&slot);
        self.freed.insert(slot);
        self.touched.get_mut().insert(slot, true);
    }

    /// The ids of the rows in the slots `written` as `store` holds them and as these changes have them. A slot whose row is as
    /// `store` has it counts too: the row may have been another in between.
    pub(crate) fn changed(
        &self,
        store: &Store,
        written: &BTreeSet<u32>,
    ) -> (HashSet<i64>, HashSet<i64>) {
        let (mut had, mut has) = (HashSet::new(), HashSet::new());
        for &slot in written.iter().filter(|slot| **slot != START) {
            had.extend(store.at(slot).map(|(c, i)| c.ids[i]));
            has.extend(
                self.nodes
                    .get(&slot)
                    .and_then(|node| node.as_ref())
                    .map(|n| n.id),
            );
        }
        (had, has)
    }

    pub(crate) fn set_links(&self, slot: u32, links: Vec<u32>) {
        self.links[slot as usize % PARTS].lock().insert(slot, links);
        self.touched.lock().entry(slot).or_insert(false);
    }

    /// Lays a slot as it is saved over `store`: its row, or none.
    pub(crate) fn load(&mut self, store: &Store, slot: u32, node: Option<Node>, links: Vec<u32>) {
        // the start point holds no row: its id is no row's
        if slot != START
            && let Some(old) = (View {
                store,
                changes: self,
            })
            .id(slot)
        {
            self.remove(slot, old);
        }
        if let Some(node) = node {
            self.put(slot, node);
            self.set_links(slot, links);
        }
    }

    /// The slots written since the last call, in order, and whether the row of each changed.
    pub(crate) fn take_touched(&self) -> Vec<(u32, bool)> {
        let mut t: Vec<(u32, bool)> = std::mem::take(&mut *self.touched.lock())
            .into_iter()
            .collect();
        t.sort_unstable();
        t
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

    pub(crate) fn len(self) -> usize {
        self.store.len().saturating_add_signed(self.changes.grown)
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

    pub(crate) fn id(self, slot: u32) -> Option<i64> {
        match self.changes.nodes.get(&slot) {
            Some(node) => node.as_ref().map(|n| n.id),
            None => self.store.at(slot).map(|(c, i)| c.ids[i]),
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
            assert_eq!(store.ids.capacity(), 0);
        }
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
                changes.remove(slot, id);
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
                        id,
                        code: Arc::from([0]),
                    },
                );
            }
            store.apply(changes).unwrap();
        }
        let mut changes = Changes::default();
        for (&slot, id) in slots.iter().zip(ids) {
            changes.remove(slot, id);
        }
        store.apply(changes).unwrap();
        assert_eq!(store.len(), 0);
        assert!(ids.iter().all(|&id| store.lookup(id).is_none()));
    }
}
