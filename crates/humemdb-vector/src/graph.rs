//! The graph algorithms of the crate `diskann` over [`View`]: insert, delete in place, and search, with 8-bit codes. And [`build`],
//! which puts the rows of a whole table into the graph on several threads.
//!
//! The shape of the accessors (which trait does what, the element wrapper of the prune view) follows `diskann-inmem` of DiskANN
//! (Copyright (c) Microsoft Corporation, MIT license).

use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};

use diskann::graph::adjacencylist::AdjacencyList;
use diskann::graph::ext::labeled::{Filtered, QueryLabelProvider, Unfiltered};
use diskann::graph::glue::{self, HybridPredicate};
use diskann::graph::search::Knn;
use diskann::graph::search::{AdaptiveL, InlineFilterSearch};
use diskann::graph::search_output_buffer::IdDistance;
use diskann::graph::{self, DiskANNIndex, InplaceDeleteMethod, SearchOutputBuffer, workingset};
use diskann::neighbor::Neighbor;
use diskann::provider::{self, DataProvider, DefaultContext, ElementStatus, NoopGuard};
use diskann::{ANNError, ANNResult};
use diskann_quantization::num::Positive;
use diskann_quantization::scalar::train::ScalarQuantizationParameters;
use diskann_quantization::scalar::{
    CompensatedCosineNormalized, CompensatedSquaredL2, CompensatedVector, CompensatedVectorRef,
    MutCompensatedVectorRef, ScalarQuantizer,
};
use diskann_quantization::{AsFunctor, CompressInto, distances};
use diskann_utils::Reborrow;
use diskann_utils::sampling::medoid::ComputeMedoid;
use diskann_utils::views::rowmajor;
use diskann_vector::DistanceFunction;
use diskann_vector::distance::Metric;
use parking_lot::lock_api::ArcRwLockReadGuard;
use parking_lot::{Mutex, RawRwLock, RwLock};

use crate::store::{Changes, Node, START, Store, View};

/// Links per node that the prune aims for, and the most a node holds (the values of the library's stream example).
pub(crate) const DEGREE: usize = 28;
pub(crate) const MAX_DEGREE: usize = 32;
/// Length of the search list while a row is inserted.
const BUILD_LIST: usize = 64;
const ALPHA: f32 = 1.2;
/// The range of the 8-bit codes, in standard deviations of the training rows.
const CODE_RANGE: f64 = 3.0;
const BITS: usize = 8;
/// Replacements of the in-place delete (the value of `diskann-inmem`).
const REPLACEMENTS: usize = 3;
/// The rows that a build inserts one after another before its threads start, so that there is a graph for them to walk. Rows that
/// are inserted side by side into an almost empty graph do not see each other.
const ALONE: u32 = 1_000;
const NONE: u32 = u32::MAX;
/// The most threads a build is ever given.
const MOST_THREADS: usize = 64;
/// How often a build inserts again the rows that no walk reaches.
const REPAIRS: usize = 2;

fn err<E: std::fmt::Display>(e: E) -> ANNError {
    ANNError::message(e.to_string())
}

/// Unit length for cosine; a zero vector stays zero.
pub(crate) fn prepare(mut v: Vec<f32>, cosine: bool) -> Vec<f32> {
    if cosine {
        let n = v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>().sqrt();
        if n > 0.0 {
            v.iter_mut().for_each(|x| *x = (f64::from(*x) / n) as f32);
        }
    }
    v
}

/// The bytes of one code.
pub(crate) fn code_bytes(dim: usize) -> usize {
    CompensatedVector::<BITS>::canonical_bytes(dim)
}

/// 8-bit scalar codes and the distance between them.
pub(crate) struct Coder {
    quantizer: ScalarQuantizer,
    cosine: bool,
    l2: CompensatedSquaredL2,
    cos: CompensatedCosineNormalized,
}

impl Coder {
    fn new(quantizer: ScalarQuantizer, cosine: bool) -> Self {
        let l2: CompensatedSquaredL2 = quantizer.as_functor();
        let cos: CompensatedCosineNormalized = quantizer.as_functor();
        Self {
            quantizer,
            cosine,
            l2,
            cos,
        }
    }

    /// Trains the codes on `sample`, rows of `dim` numbers that [`prepare`] made, and gives the start point of the graph: the sampled
    /// row closest to the mean of the sample, moved by one code step in every eighth number so that it is no real row.
    pub(crate) fn train(sample: &[f32], dim: usize, cosine: bool) -> ANNResult<(Self, Node)> {
        let view = rowmajor::Ref::try_from_data(sample, sample.len() / dim, dim).map_err(err)?;
        let range = Positive::<f64>::new(CODE_RANGE).map_err(err)?;
        let coder = Self::new(ScalarQuantizationParameters::new(range).train(view), cosine);
        let mut start = <f32 as ComputeMedoid>::compute_medoid(view);
        // `scale` spans the whole range of the codes
        let step = coder.quantizer.scale() / f32::from(u8::MAX);
        for (i, x) in start.iter_mut().enumerate().step_by(8) {
            *x += if i % 16 == 0 { step } else { -step };
        }
        let code = coder.encode(&start)?;
        Ok((coder, Node { id: 0, code }))
    }

    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let q = &self.quantizer;
        let mut b = q.scale().to_le_bytes().to_vec();
        b.push(u8::from(q.mean_norm().is_some()));
        b.extend(q.mean_norm().unwrap_or(0.0).to_le_bytes());
        b.extend(q.shift().iter().flat_map(|x| x.to_le_bytes()));
        b
    }

    pub(crate) fn from_bytes(b: &[u8], dim: usize, cosine: bool) -> ANNResult<Self> {
        if b.len() != 9 + 4 * dim {
            return Err(ANNError::message(
                "the stored quantizer is of another dimension",
            ));
        }
        let f = |at: usize| f32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]]);
        let shift = (0..dim).map(|i| f(9 + 4 * i)).collect();
        Ok(Self::new(
            ScalarQuantizer::new(f(0), shift, (b[4] == 1).then(|| f(5))),
            cosine,
        ))
    }

    fn dim(&self) -> usize {
        self.quantizer.dim()
    }

    #[cfg(test)]
    pub(crate) fn cosine(&self) -> bool {
        self.cosine
    }

    pub(crate) fn encode(&self, v: &[f32]) -> ANNResult<Arc<[u8]>> {
        if v.len() != self.dim() {
            return Err(ANNError::message("wrong dimension"));
        }
        let mut out = vec![0u8; code_bytes(self.dim())];
        let code = MutCompensatedVectorRef::<BITS>::from_canonical_back_mut(&mut out, self.dim())
            .map_err(err)?;
        self.quantizer.compress_into(v, code).map_err(err)?;
        Ok(out.into())
    }

    fn between(
        &self,
        x: CompensatedVectorRef<'_, BITS>,
        y: CompensatedVectorRef<'_, BITS>,
    ) -> Option<f32> {
        let d: distances::Result<f32> = if self.cosine {
            self.cos.evaluate_similarity(x, y)
        } else {
            self.l2.evaluate_similarity(x, y)
        };
        d.ok()
    }

    fn code<'a>(&self, c: &'a [u8]) -> Option<CompensatedVectorRef<'a, BITS>> {
        CompensatedVectorRef::<BITS>::from_canonical_back(c, self.dim()).ok()
    }
}

/// The store, held for reading while a graph call runs.
pub(crate) type Base = ArcRwLockReadGuard<RawRwLock, Store>;

/// What the library sees as its data: the store with one connection's changes.
struct Provider {
    base: Base,
    changes: Changes,
    coder: Arc<Coder>,
    /// the slot that is being deleted, or [`NONE`]
    deleted: AtomicU32,
    /// While [`build`] runs: the links of each slot, a lock for each, and the store holds the rows alone. `None` otherwise: the
    /// links are in the changes and the store.
    built: Option<Vec<Mutex<Vec<u32>>>>,
}

impl Provider {
    fn view(&self) -> View<'_> {
        View {
            store: &self.base,
            changes: &self.changes,
        }
    }

    /// Whether a list may point at this slot.
    fn linkable(&self, slot: u32) -> bool {
        self.view().code(slot).is_some() && self.deleted.load(Ordering::Relaxed) != slot
    }

    fn links(&self, slot: u32, out: &mut Vec<u32>) {
        match &self.built {
            Some(built) => {
                out.clear();
                if let Some(links) = built.get(slot as usize) {
                    out.extend_from_slice(&links.lock());
                }
            }
            None => self.view().links(slot, out),
        }
    }

    fn set_links(&self, slot: u32, links: &[u32]) {
        match &self.built {
            Some(built) => {
                if let Some(held) = built.get(slot as usize) {
                    let mut held = held.lock();
                    held.clear();
                    held.extend_from_slice(links);
                }
            }
            None => self.changes.set_links(slot, links.to_vec()),
        }
    }

    /// Appends what fits, never a neighbor twice. In one step for threads that append to the same slot.
    fn append(&self, slot: u32, neighbors: &[u32]) {
        let add = |list: &mut Vec<u32>| {
            let before = list.len();
            for &n in neighbors {
                if list.len() < MAX_DEGREE && !list.contains(&n) {
                    list.push(n);
                }
            }
            list.len() != before
        };
        match &self.built {
            Some(built) => {
                if let Some(held) = built.get(slot as usize) {
                    add(&mut held.lock());
                }
            }
            None => {
                let mut list = Vec::new();
                self.view().links(slot, &mut list);
                if add(&mut list) {
                    self.changes.set_links(slot, list);
                }
            }
        }
    }
}

impl DataProvider for Provider {
    type Context = DefaultContext;
    type InternalId = u32;
    type ExternalId = u32;
    type Error = ANNError;
    type Guard = NoopGuard<u32>;

    fn to_internal_id(&self, _: &DefaultContext, id: &u32) -> ANNResult<u32> {
        Ok(*id)
    }
}

impl<'v> provider::SetElement<&'v [u8]> for Provider {
    type SetError = ANNError;

    /// The code is in the changes already: the library only asks for the id.
    fn set_element(
        &self,
        _: &DefaultContext,
        id: &u32,
        _: &'v [u8],
    ) -> impl Future<Output = ANNResult<NoopGuard<u32>>> + Send {
        std::future::ready(Ok(NoopGuard::new(*id)))
    }
}

impl provider::Delete for Provider {
    fn delete(&self, _: &DefaultContext, id: &u32) -> impl Future<Output = ANNResult<()>> + Send {
        self.deleted.store(*id, Ordering::Relaxed);
        std::future::ready(Ok(()))
    }

    fn release(&self, _: &DefaultContext, _: u32) -> impl Future<Output = ANNResult<()>> + Send {
        std::future::ready(Ok(()))
    }

    fn status_by_internal_id(
        &self,
        _: &DefaultContext,
        id: u32,
    ) -> impl Future<Output = ANNResult<ElementStatus>> + Send {
        let s = if self.linkable(id) {
            ElementStatus::Valid
        } else {
            ElementStatus::Deleted
        };
        std::future::ready(Ok(s))
    }

    fn status_by_external_id(
        &self,
        context: &DefaultContext,
        id: &u32,
    ) -> impl Future<Output = ANNResult<ElementStatus>> + Send {
        self.status_by_internal_id(context, *id)
    }
}

/// Walks the graph for one query, or for one row that is being inserted: both as a code.
struct Search<'a> {
    p: &'a Provider,
    query: Arc<[u8]>,
    list: Vec<u32>,
}

impl<'a> Search<'a> {
    fn new(p: &'a Provider, query: Arc<[u8]>) -> Self {
        Self {
            p,
            query,
            list: Vec::with_capacity(MAX_DEGREE),
        }
    }

    fn distance(&self, slot: u32) -> Option<f32> {
        let code = self.p.coder.code(self.p.view().code(slot)?)?;
        self.p.coder.between(self.p.coder.code(&self.query)?, code)
    }
}

impl provider::HasId for Search<'_> {
    type Id = u32;
}

impl glue::SearchAccessor for Search<'_> {
    fn starting_points(&self) -> impl Future<Output = ANNResult<Vec<u32>>> + Send {
        std::future::ready(Ok(vec![START]))
    }

    fn start_point_distances<F>(&mut self, mut f: F) -> impl Future<Output = ANNResult<()>> + Send
    where
        F: FnMut(u32, f32) + Send,
    {
        let r = match self.distance(START) {
            Some(d) => {
                f(START, d);
                Ok(())
            }
            None => Err(ANNError::message("no start point")),
        };
        std::future::ready(r)
    }

    fn expand_beam<Itr, P, F>(
        &mut self,
        ids: Itr,
        mut pred: P,
        mut found: F,
    ) -> impl Future<Output = ANNResult<()>> + Send
    where
        Itr: Iterator<Item = u32> + Send,
        P: HybridPredicate<u32> + Send + Sync,
        F: FnMut(u32, f32) + Send,
    {
        let mut list = std::mem::take(&mut self.list);
        for i in ids {
            self.p.links(i, &mut list);
            // an empty slot is skipped before the library marks it as visited
            list.retain(|x| self.p.view().code(*x).is_some() && pred.eval_mut(x));
            for &x in &list {
                if let Some(d) = self.distance(x) {
                    found(x, d);
                }
            }
        }
        self.list = list;
        std::future::ready(Ok(()))
    }
}

/// The start point and the slot being deleted are walked through, never returned.
#[derive(Clone, Copy)]
struct Rows;

impl<'a, T> glue::SearchPostProcess<Search<'a>, T> for Rows {
    type Error = ANNError;

    fn post_process<I, B>(
        &self,
        accessor: &mut Search<'a>,
        _: T,
        candidates: I,
        output: &mut B,
    ) -> impl Future<Output = ANNResult<usize>> + Send
    where
        I: Iterator<Item = Neighbor<u32>> + Send,
        B: SearchOutputBuffer<u32> + Send + ?Sized,
    {
        let before = output.current_len();
        for n in candidates {
            let slot = *n.id();
            if slot == START || !accessor.p.linkable(slot) {
                continue;
            }
            if !output
                .push(Neighbor::new(slot, *n.distance()))
                .is_available()
            {
                break;
            }
        }
        std::future::ready(Ok(output.current_len() - before))
    }
}

struct Prune<'a> {
    p: &'a Provider,
}

/// A code, as the prune view hands it out.
#[derive(Clone, Copy)]
struct Element<'a>(&'a [u8]);

impl<'a> Reborrow<'a> for Element<'_> {
    type Target = Element<'a>;
    fn reborrow(&'a self) -> Self::Target {
        Element(self.0)
    }
}

struct Between<'a>(&'a Coder);

impl DistanceFunction<Element<'_>, Element<'_>, f32> for Between<'_> {
    fn evaluate_similarity(&self, x: Element<'_>, y: Element<'_>) -> f32 {
        let c = self.0;
        match (c.code(x.0), c.code(y.0)) {
            (Some(x), Some(y)) => c.between(x, y).unwrap_or(f32::MAX),
            _ => f32::MAX,
        }
    }
}

impl provider::HasId for Prune<'_> {
    type Id = u32;
}

impl glue::PruneAccessor for Prune<'_> {
    type Neighbors<'b>
        = Prune<'b>
    where
        Self: 'b;
    type ElementRef<'b> = Element<'b>;
    type View<'b>
        = &'b Self
    where
        Self: 'b;
    type Distance<'b>
        = Between<'b>
    where
        Self: 'b;

    fn neighbors(&mut self) -> Prune<'_> {
        Prune { p: self.p }
    }

    async fn fill<Itr>(&mut self, _: Itr) -> ANNResult<(&Self, Between<'_>)>
    where
        Itr: ExactSizeIterator<Item = u32> + Clone + Send + Sync,
    {
        let coder = &self.p.coder;
        Ok((self, Between(coder)))
    }
}

impl workingset::View<u32> for &Prune<'_> {
    type ElementRef<'b> = Element<'b>;
    type Element<'b>
        = Element<'b>
    where
        Self: 'b;

    fn get(&self, id: u32) -> Option<Element<'_>> {
        if !self.p.linkable(id) {
            return None;
        }
        self.p.view().code(id).map(Element)
    }
}

impl provider::NeighborAccessor for Prune<'_> {
    fn get_neighbors(
        &mut self,
        id: u32,
        out: &mut AdjacencyList<u32>,
    ) -> impl Future<Output = ANNResult<()>> + Send {
        let mut list = Vec::new();
        self.p.links(id, &mut list);
        out.clear();
        out.extend_from_slice(&list);
        std::future::ready(Ok(()))
    }
}

impl provider::NeighborAccessorMut for Prune<'_> {
    fn set_neighbors(
        &mut self,
        id: u32,
        neighbors: &[u32],
    ) -> impl Future<Output = ANNResult<()>> + Send {
        self.p.set_links(id, neighbors);
        std::future::ready(Ok(()))
    }

    fn append_vector(
        &mut self,
        id: u32,
        neighbors: &[u32],
    ) -> impl Future<Output = ANNResult<()>> + Send {
        self.p.append(id, neighbors);
        std::future::ready(Ok(()))
    }
}

#[derive(Clone)]
struct Strategy;

impl<'a, 'v> glue::InsertStrategy<'a, Provider, &'v [u8]> for Strategy {
    type SearchAccessor = Search<'a>;
    type SearchAccessorError = ANNError;
    type PruneStrategy = Strategy;

    fn insert_search_accessor(
        &'a self,
        p: &'a Provider,
        _: &'a DefaultContext,
        code: &'v [u8],
    ) -> ANNResult<Search<'a>> {
        Ok(Search::new(p, code.into()))
    }

    fn prune_strategy(&self) -> Strategy {
        Strategy
    }
}

impl glue::PruneStrategy<Provider> for Strategy {
    type PruneAccessor<'a> = Prune<'a>;
    type PruneAccessorError = ANNError;

    fn prune_accessor<'a>(
        &'a self,
        p: &'a Provider,
        _: &'a DefaultContext,
        _: usize,
    ) -> ANNResult<Prune<'a>> {
        Ok(Prune { p })
    }
}

impl<'a, 'v> glue::SearchStrategy<'a, Provider, &'v [f32]> for Strategy {
    type SearchAccessorError = ANNError;
    type SearchAccessor = Search<'a>;

    fn search_accessor(
        &'a self,
        p: &'a Provider,
        _: &'a DefaultContext,
        v: &'v [f32],
    ) -> ANNResult<Search<'a>> {
        Ok(Search::new(p, p.coder.encode(v)?))
    }
}

impl<'a> glue::DefaultPostProcessor<'a, Provider, &[f32], u32> for Strategy {
    type Processor = Rows;

    fn default_post_processor(&'a self) -> Rows {
        Rows
    }
}

/// The types that the library asks of a delete. The two-hop method that is used searches nothing, so none of the search parts is
/// ever called.
impl glue::InplaceDeleteStrategy<Provider> for Strategy {
    type DeleteElement<'a> = &'a [f32];
    type DeleteElementGuard = Vec<f32>;
    type DeleteElementError = ANNError;
    type PruneStrategy = Strategy;
    type DeleteSearchAccessor<'a> = Search<'a>;
    type SearchPostProcessor = Rows;
    type SearchStrategy = Strategy;

    fn prune_strategy(&self) -> Strategy {
        Strategy
    }

    fn search_strategy(&self) -> Strategy {
        Strategy
    }

    fn search_post_processor(&self) -> Rows {
        Rows
    }

    fn get_delete_element<'a>(
        &'a self,
        _: &'a Provider,
        _: &'a DefaultContext,
        _: u32,
    ) -> impl Future<Output = ANNResult<Vec<f32>>> + Send {
        std::future::ready(Err(ANNError::message(
            "the vector of a deleted row is not kept",
        )))
    }
}

/// Every future over a provider that works in memory is ready at the first poll: no runtime is started.
fn now<T>(f: impl Future<Output = ANNResult<T>>) -> ANNResult<T> {
    match pin!(f).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(x) => x,
        Poll::Pending => Err(ANNError::message("an in-memory future was not ready")),
    }
}

fn index(
    base: Base,
    changes: Changes,
    coder: Arc<Coder>,
    built: Option<Vec<Mutex<Vec<u32>>>>,
    // the threads that will call at the same time, for the library to keep their working memory
    threads: Option<NonZeroUsize>,
) -> ANNResult<DiskANNIndex<Provider>> {
    use graph::config::{Builder, MaxDegree};
    let metric = if coder.cosine {
        Metric::CosineNormalized
    } else {
        Metric::L2
    };
    let mut config = Builder::new(
        DEGREE,
        MaxDegree::new(MAX_DEGREE),
        BUILD_LIST,
        metric.into(),
    );
    config.alpha(ALPHA);
    // Fill a list up after a prune. Without it the rows of one vector point at little else than each other once rows around them are
    // deleted, and a walk finds only a few of them.
    config.saturate_after_prune(true);
    let provider = Provider {
        base,
        changes,
        coder,
        deleted: AtomicU32::new(NONE),
        built,
    };
    Ok(DiskANNIndex::new(
        config.build().map_err(err)?,
        provider,
        threads,
    ))
}

fn taken(mut index: DiskANNIndex<Provider>) -> Changes {
    std::mem::take(&mut index.provider_mut().changes)
}

/// Puts the row `id` with the vector `v` (made by [`prepare`]) into the graph of `store` plus `changes`, in place of the row's old node.
/// On an error `changes` is left empty: it is to be thrown away with whatever memory it was over.
pub(crate) fn insert(
    store: &Arc<RwLock<Store>>,
    changes: &mut Changes,
    coder: &Arc<Coder>,
    id: i64,
    v: &[f32],
) -> ANNResult<()> {
    remove(store, changes, coder, id)?;
    let code = coder.encode(v)?;
    let base = store.read_arc_recursive();
    let slot = View {
        store: &base,
        changes,
    }
    .free_slot();
    changes.put(
        slot,
        Node {
            id,
            code: code.clone(),
        },
    );
    let index = index(base, std::mem::take(changes), coder.clone(), None, None)?;
    now(index.insert(&Strategy, &DefaultContext, &slot, &*code))?;
    *changes = taken(index);
    Ok(())
}

/// Takes the row `id` out of the graph, if it is in it, with the library's in-place delete.
pub(crate) fn remove(
    store: &Arc<RwLock<Store>>,
    changes: &mut Changes,
    coder: &Arc<Coder>,
    id: i64,
) -> ANNResult<()> {
    let base = store.read_arc_recursive();
    let Some(slot) = (View {
        store: &base,
        changes,
    })
    .slot_of(id) else {
        return Ok(());
    };
    let index = index(base, std::mem::take(changes), coder.clone(), None, None)?;
    now(index.inplace_delete(
        Strategy,
        &DefaultContext,
        &slot,
        REPLACEMENTS,
        InplaceDeleteMethod::TwoHopAndOneHop,
    ))?;
    *changes = taken(index);
    changes.remove(slot, id);
    Ok(())
}

/// Tells the other threads to stop when its own unwinds.
struct StopsOnPanic<'a>(&'a AtomicBool);

impl Drop for StopsOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::Relaxed);
        }
    }
}

/// Which slots a walk from the start point reaches.
struct Reached<'a> {
    built: &'a [Mutex<Vec<u32>>],
    seen: Vec<bool>,
    todo: Vec<u32>,
}

impl<'a> Reached<'a> {
    fn new(built: &'a [Mutex<Vec<u32>>]) -> ANNResult<Self> {
        let mut seen = Vec::new();
        seen.try_reserve_exact(built.len()).map_err(err)?;
        seen.resize(built.len(), false);
        // a slot is put on the list once, when it is first seen
        let mut todo = Vec::new();
        todo.try_reserve_exact(built.len()).map_err(err)?;
        let mut reached = Self { built, seen, todo };
        reached.from(START);
        Ok(reached)
    }

    /// Marks `slot` and all that is reached from it.
    fn from(&mut self, slot: u32) {
        let Some(seen) = self.seen.get_mut(slot as usize) else {
            return;
        };
        if std::mem::replace(seen, true) {
            return;
        }
        self.todo.push(slot);
        while let Some(slot) = self.todo.pop() {
            for &n in self.built[slot as usize].lock().iter() {
                if let Some(seen) = self.seen.get_mut(n as usize)
                    && !std::mem::replace(seen, true)
                {
                    self.todo.push(n);
                }
            }
        }
    }

    fn holds(&self, slot: u32) -> bool {
        self.seen.get(slot as usize).copied().unwrap_or(false)
    }

    fn lost(&self) -> ANNResult<Vec<u32>> {
        let lost = (0..).zip(&self.seen).filter(|(_, seen)| !**seen);
        let mut out = Vec::new();
        out.try_reserve_exact(lost.clone().count()).map_err(err)?;
        for (slot, _) in lost {
            out.push(slot);
        }
        Ok(out)
    }

    /// Gives each slot that is still not reached a link from one that is and has room: from a neighbor of its own where one does,
    /// so that a walk to its place finds it. No link is taken away, so nothing that was reached is lost.
    fn link_the_lost(&mut self) -> ANNResult<()> {
        let room = |reached: &Self, slot: u32| {
            reached.holds(slot) && reached.built[slot as usize].lock().len() < MAX_DEGREE
        };
        let mut next = 0;
        for slot in self.lost()? {
            // reached by now through one that was linked before it
            if self.holds(slot) {
                continue;
            }
            let own = self.built[slot as usize]
                .lock()
                .iter()
                .copied()
                .find(|&n| room(self, n));
            let from = own.or_else(|| {
                let end = self.built.len() as u32;
                let found = (0..end).map(|i| (next + i) % end).find(|&n| room(self, n));
                next = found.unwrap_or(next);
                found
            });
            if let Some(from) = from {
                self.built[from as usize].lock().push(slot);
                self.from(slot);
            }
        }
        Ok(())
    }
}

/// Calls `f` for each slot of `from..to` on the calling thread and `threads - 1` others, until all are done, one fails or panics,
/// or `stop_asked`, which only the calling thread calls, says so.
fn each(
    from: u32,
    to: u32,
    threads: usize,
    stop_asked: &mut dyn FnMut() -> bool,
    f: impl Fn(u32) -> ANNResult<()> + Sync,
) -> ANNResult<()> {
    // no more threads than there are slots
    let threads = threads.min(to.saturating_sub(from) as usize);
    let next = AtomicU32::new(from);
    let stop = AtomicBool::new(false);
    let work = |asked: &mut dyn FnMut() -> bool| -> ANNResult<()> {
        let _stops = StopsOnPanic(&stop);
        while !stop.load(Ordering::Relaxed) {
            if asked() {
                stop.store(true, Ordering::Relaxed);
                return Err(ANNError::message("interrupted"));
            }
            let slot = next.fetch_add(1, Ordering::Relaxed);
            if slot >= to {
                break;
            }
            f(slot).inspect_err(|_| stop.store(true, Ordering::Relaxed))?;
        }
        Ok(())
    };
    std::thread::scope(|s| {
        // a thread that cannot be had is done without
        let others: Vec<_> = (1..threads)
            .filter_map(|_| {
                std::thread::Builder::new()
                    .spawn_scoped(s, || work(&mut || false))
                    .ok()
            })
            .collect();
        let mut done = work(stop_asked);
        for other in others {
            // joined here, a panic of a thread is an error and goes no further
            let other = other.join().unwrap_or_else(|_| {
                Err(ANNError::message("a thread that built the graph panicked"))
            });
            done = done.and(other);
        }
        done
    })
}

/// Builds the links of a `store` that holds its rows and no links yet, on up to `threads` threads. `stop_asked` is called between
/// rows, on the calling thread. On an error the store is to be thrown away.
pub(crate) fn build(
    store: &Arc<RwLock<Store>>,
    coder: &Arc<Coder>,
    threads: usize,
    stop_asked: &mut dyn FnMut() -> bool,
) -> ANNResult<()> {
    let base = store.read_arc();
    let end = View {
        store: &base,
        changes: &Changes::default(),
    }
    .end();
    // every list at its full size now, so that no list grows while the threads run
    let mut built = Vec::new();
    built.try_reserve_exact(end as usize).map_err(err)?;
    for _ in 0..end {
        let mut links = Vec::new();
        links.try_reserve_exact(MAX_DEGREE).map_err(err)?;
        built.push(Mutex::new(links));
    }
    let threads = threads.clamp(1, MOST_THREADS);
    let mut index = index(
        base,
        Changes::default(),
        coder.clone(),
        Some(built),
        NonZeroUsize::new(threads),
    )?;
    let insert = |slot: u32| {
        let code = index.provider().view().code(slot);
        let code = code.ok_or_else(|| ANNError::message("a row of the build has no code"))?;
        now(index.insert(&Strategy, &DefaultContext, &slot, code))
    };
    let alone = end.min(START + 1 + ALONE);
    each(START + 1, alone, 1, stop_asked, insert)?;
    each(alone, end, threads, stop_asked, insert)?;
    // Two threads that rewrite one list can lose a link, and so can a prune among many copies of a vector. A row that lost all
    // links to it would never be found: it is inserted again.
    for _ in 0..REPAIRS {
        let built = index.provider().built.as_deref().unwrap_or_default();
        let lost = Reached::new(built)?.lost()?;
        if lost.is_empty() {
            break;
        }
        each(0, lost.len() as u32, 1, stop_asked, |i| {
            insert(lost[i as usize])
        })?;
    }
    // what the inserts did not mend is linked by hand
    let built = index.provider_mut().built.take().unwrap_or_default();
    Reached::new(&built)?.link_the_lost()?;
    drop(index);
    let mut store = store.write();
    for (slot, links) in (0..).zip(built) {
        store.set_links(slot, &links.into_inner());
    }
    Ok(())
}

#[derive(Debug)]
struct Allowed<'a> {
    ids: &'a HashSet<i64>,
    /// the id of each slot, read before the walk
    p: ProviderRef<'a>,
}

#[derive(Clone, Copy)]
struct ProviderRef<'a>(&'a Provider);

impl std::fmt::Debug for ProviderRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Provider")
    }
}

impl QueryLabelProvider<u32> for Allowed<'_> {
    fn is_match(&self, slot: u32) -> bool {
        slot != START
            && self
                .p
                .0
                .view()
                .id(slot)
                .is_some_and(|id| self.ids.contains(&id))
    }
}

/// The ids of up to `list` rows near `v` (made by [`prepare`]), found by the graph with a search list of that length. With `allowed`,
/// only those rows.
pub(crate) fn search(
    base: Base,
    changes: &mut Changes,
    coder: &Arc<Coder>,
    v: &[f32],
    list: usize,
    allowed: Option<&HashSet<i64>>,
) -> ANNResult<Vec<i64>> {
    let index = index(base, std::mem::take(changes), coder.clone(), None, None)?;
    let mut slots = vec![0u32; list];
    let mut far = vec![0.0f32; list];
    let mut out = IdDistance::new(&mut slots, &mut far);
    let knn = Knn::new(list, Some(1)).map_err(err)?;
    let p = index.provider();
    match allowed {
        Some(ids) => {
            // the walk goes over every row and collects the allowed ones; its list widens with the share it rejects (the sample and
            // the scale of the library's benchmarks)
            let labels = Allowed {
                ids,
                p: ProviderRef(p),
            };
            let strategy = Filtered::new(Strategy, &labels);
            let adaptive = AdaptiveL::new(100, 16.0).map_err(err)?;
            now(index.search_with(
                InlineFilterSearch::new(knn, Some(adaptive)),
                &strategy,
                glue::Pipeline::new(Unfiltered, Rows),
                &DefaultContext,
                v,
                &mut out,
            ))?;
        }
        None => {
            now(index.search(knn, &Strategy, &DefaultContext, v, &mut out))?;
        }
    }
    let n = out.current_len();
    let ids = slots[..n].iter().filter_map(|&s| p.view().id(s)).collect();
    *changes = taken(index);
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_slot_is_done_once() {
        let done = Mutex::new(Vec::new());
        each(5, 500, 4, &mut || false, |slot| {
            done.lock().push(slot);
            Ok(())
        })
        .unwrap();
        let mut done = done.into_inner();
        done.sort_unstable();
        assert_eq!(done, (5..500).collect::<Vec<_>>());
    }

    #[test]
    fn an_error_or_a_panic_on_any_thread_is_the_error_of_all() {
        for panics in [false, true] {
            let caller = std::thread::current().id();
            // each of the four takes one slot and waits there for the others, so that three threads fail for sure
            let all = std::sync::Barrier::new(4);
            let got = each(0, 4, 4, &mut || false, |slot| {
                all.wait();
                if std::thread::current().id() != caller {
                    assert!(!panics, "slot {slot}");
                    return Err(ANNError::message("failed"));
                }
                Ok(())
            });
            assert!(got.is_err(), "panics: {panics}");
        }
    }

    #[test]
    fn every_slot_is_reached_after_linking_the_lost() {
        // 1 and 2 hang on the start; 3 to 5 point at each other and at 1, and nothing points at them; 6 is alone
        let lists: [&[u32]; 7] = [&[1], &[2], &[], &[1, 4], &[5], &[3], &[]];
        let built: Vec<_> = lists.iter().map(|l| Mutex::new(l.to_vec())).collect();
        assert_eq!(Reached::new(&built).unwrap().lost().unwrap(), [3, 4, 5, 6]);
        Reached::new(&built).unwrap().link_the_lost().unwrap();
        assert!(Reached::new(&built).unwrap().lost().unwrap().is_empty());
        // from its own neighbor
        assert_eq!(*built[1].lock(), [2, 3]);
    }

    #[test]
    fn a_stop_that_is_asked_for_ends_it() {
        let mut calls = 0;
        let got = each(
            0,
            u32::MAX - 8,
            4,
            &mut || {
                calls += 1;
                calls > 100
            },
            |_| Ok(()),
        );
        assert!(got.is_err());
    }
}
