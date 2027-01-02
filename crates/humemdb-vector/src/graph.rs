//! The graph algorithms of the crate `diskann` over [`View`]: [`write`] and search, over the codes of a [`Coder`]. And
//! [`build`], which puts the rows of a whole table into the graph on several threads.
//!
//! The shape of the accessors (which trait does what, the element wrapper of the prune view) follows `diskann-inmem` of DiskANN
//! (Copyright (c) Microsoft Corporation, MIT license).

use std::collections::{HashMap, HashSet};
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
use diskann_quantization::CompressInto;
use diskann_quantization::algorithms::Transform;
use diskann_quantization::algorithms::transforms::NullTransform;
use diskann_quantization::bits::{Representation, Unsigned};
use diskann_quantization::distances;
use diskann_quantization::minmax::{Data, DataMutRef, DataRef, MinMaxQuantizer};
use diskann_quantization::num::Positive;
use diskann_quantization::spherical::iface;
use diskann_utils::Reborrow;
use diskann_vector::distance::{Distance, Metric};
use diskann_vector::{DistanceFunction, PreprocessedDistanceFunction, UnalignedSlice};
use half::f16;
use humemdb_vector_form as form;
use parking_lot::lock_api::ArcRwLockReadGuard;
use parking_lot::{Mutex, RawRwLock, RwLock};

use crate::ids::Ids;
use crate::spherical::{self, Spherical};
use crate::store::{Changes, Node, SLOTS, START, Slots, Store, View};

/// The links per node that the prune aims for, of the `max_degree` a node holds: 28 of 32 (the values of the library's stream
/// example).
fn pruned_degree(max_degree: usize) -> usize {
    max_degree * 7 / 8
}
const ALPHA: f32 = 1.2;
/// The share of a vector's own range that its codes span: all of it.
const GRID_SCALE: f32 = 1.0;
/// The rows around the middle of the sample whose mean is the start point.
const AROUND: usize = 8;
/// Replacements of the in-place delete (the value of `diskann-inmem`).
const REPLACEMENTS: usize = 3;
/// The rows that a build inserts one after another before its threads start, so that there is a graph for them to walk. Rows that
/// are inserted side by side into an almost empty graph do not see each other.
const ALONE: u32 = 1_000;
/// The new rows for each thread below which a write uses fewer threads: to start one takes about as long as to insert a few rows.
const TOGETHER: usize = 4;
/// The error of a graph that has no slot left.
pub(crate) const FULL: &str = "an index holds at most 2147483647 rows";
/// The largest number, up or down, that is coded: the library's distances multiply two of them, once for each dimension, in
/// `f32`.
const LARGEST: f64 = 1e15;
/// How far from zero a vector without a direction is coded: 1 + sqrt(2), so that its squared distance from any row of length 1 is 2
/// or more, which is a cosine distance of 1.
const NOWHERE: f64 = 1.0 + std::f64::consts::SQRT_2;
/// The largest number of a code of [`CodeBits::Half`], up or down.
pub(crate) const LARGEST_HALF: f32 = f16::MAX.to_f32_const();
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

/// What the graph walks for each vector, of the width that `quantization_bits` names: at 1 and 2 bits for each number a
/// spherical code, whose quantizer is trained on rows of the index, at 4 and 8 a MinMax code, which also holds its own range and
/// compensation terms, and at 16 and 32 the numbers themselves, as float16 or float32. The original vectors still determine the
/// reported distances.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodeBits {
    One = 1,
    Two = 2,
    Four = 4,
    Eight = 8,
    Half = 16,
    Full = 32,
}

impl CodeBits {
    pub(crate) fn from_width(bits: u8) -> Option<Self> {
        match bits {
            1 => Some(Self::One),
            2 => Some(Self::Two),
            4 => Some(Self::Four),
            8 => Some(Self::Eight),
            // the library's distances read the numbers as they lie in memory, and the file holds them little-endian
            16 if cfg!(target_endian = "little") => Some(Self::Half),
            32 if cfg!(target_endian = "little") => Some(Self::Full),
            _ => None,
        }
    }

    /// Whether the codes need a quantizer that is trained on rows.
    pub(crate) fn trained(self) -> bool {
        matches!(self, Self::One | Self::Two)
    }

    pub(crate) fn code_bytes(self, dim: usize) -> usize {
        match self {
            Self::One | Self::Two => spherical::code_bytes(self as usize, dim),
            Self::Four => Data::<4>::canonical_bytes(dim),
            Self::Eight => Data::<8>::canonical_bytes(dim),
            Self::Half => dim * size_of::<f16>(),
            Self::Full => dim * size_of::<f32>(),
        }
    }
}

/// The codes of the rows and the distance between them: spherical codes, MinMax codes, each with a range of its own, or the
/// numbers themselves, which are kept as they are, or rounded to float16, with nothing of the `center` and `scale` below. Only the
/// spherical ones are [trained](Coder::train); for the others a row of any size is coded as well as the first. The codes are of a row minus a `center`, one point of the data: the distances are sums of `f32`
/// products, which keep little of the difference between rows that are far from zero and close to each other. And they are of it times
/// `scale`, which makes the usual distance 1: the library tells no numbers apart that are within 1e-8, and its products must not
/// overflow. A row more than [`LARGEST`] times as far out as is usual is coded as one that is not so far.
///
/// For cosine the rows are of length 1, and their squared l2 distance is twice the cosine distance: the order is the same. The product
/// of two codes would lose the difference between rows that point almost the same way. A zero vector has no direction and is at cosine
/// distance 1 from every row, but halfway in l2, before rows that are nearer: it is coded as a point [`NOWHERE`] out, on the side
/// opposite the center.
pub(crate) struct Coder {
    quantizer: MinMaxQuantizer,
    bits: CodeBits,
    dim: usize,
    cosine: bool,
    center: Vec<f32>,
    scale: f64,
    /// what a zero vector is coded as
    nowhere: Vec<f32>,
    /// the library's squared l2 distance of two codes of [`CodeBits::Full`]
    full: Distance<f32, f32>,
    /// that of two codes of [`CodeBits::Half`]
    half: Distance<f16, f16>,
    /// for the widths that are [trained](CodeBits::trained), once they are
    spherical: Option<Spherical>,
}

/// A search's or an insert's vector, ready to be compared with codes.
pub(crate) enum Query {
    /// coded as a row is
    Code(Arc<[u8]>),
    /// spherical codes only: finer than a row's code
    Spherical(iface::QueryComputer),
}

impl Coder {
    pub(crate) fn new(
        dim: usize,
        cosine: bool,
        center: Vec<f32>,
        scale: f64,
        bits: CodeBits,
    ) -> ANNResult<Self> {
        if center.len() != dim {
            return Err(err("a center of other dimensions"));
        }
        let width = NonZeroUsize::new(dim).ok_or_else(|| err("no dimensions"))?;
        let quantizer = MinMaxQuantizer::new(
            Transform::Null(NullTransform::new(width)),
            Positive::new(GRID_SCALE).map_err(err)?,
        );
        let mut nowhere = prepare(center.iter().map(|x| -x).collect(), true);
        if nowhere.iter().all(|x| *x == 0.0) {
            nowhere[0] = 1.0;
        }
        nowhere
            .iter_mut()
            .for_each(|x| *x = (f64::from(*x) * NOWHERE) as f32);
        Ok(Self {
            quantizer,
            bits,
            dim,
            cosine,
            center,
            scale,
            nowhere,
            full: Distance::new(Metric::L2, Some(dim)),
            half: Distance::new(Metric::L2, Some(dim)),
            spherical: None,
        })
    }

    /// The coder with a quantizer that is trained on `sample`, different rows that [`prepare`] made, which are overwritten. Only
    /// for the widths that are [trained](CodeBits::trained).
    pub(crate) fn train(mut self, mut sample: Vec<f32>) -> ANNResult<Self> {
        for row in sample.chunks_exact_mut(self.dim) {
            let moved = self.bounded(row);
            row.copy_from_slice(&moved);
        }
        self.spherical = Some(Spherical::train(&sample, self.bits as usize, self.dim)?);
        Ok(self)
    }

    /// The coder with the quantizer that [`Coder::quantizer`] gave.
    pub(crate) fn load(mut self, saved: &[u8]) -> ANNResult<Self> {
        self.spherical = Some(Spherical::load(saved, self.bits as usize, self.dim)?);
        Ok(self)
    }

    /// The trained quantizer, as it is saved.
    pub(crate) fn quantizer(&self) -> ANNResult<Option<Vec<u8>>> {
        self.spherical.as_ref().map(Spherical::save).transpose()
    }

    fn spherical(&self) -> ANNResult<&Spherical> {
        self.spherical
            .as_ref()
            .ok_or_else(|| err("the quantizer is not trained"))
    }

    pub(crate) fn scale(&self) -> f64 {
        self.scale
    }

    /// A row, which [`prepare`] made, moved and scaled: what a MinMax or a spherical code is made of.
    pub(crate) fn moved(&self, v: &[f32]) -> Vec<f32> {
        let v = if self.cosine && v.iter().all(|x| *x == 0.0) {
            &self.nowhere
        } else {
            v
        };
        v.iter()
            .zip(&self.center)
            .map(|(x, c)| {
                let x = (f64::from(*x) - f64::from(*c)) * self.scale;
                x.clamp(-LARGEST, LARGEST) as f32
            })
            .collect()
    }

    /// [`Coder::moved`] and, for spherical codes, [within](spherical::within) the radius they have.
    fn bounded(&self, v: &[f32]) -> Vec<f32> {
        let mut moved = self.moved(v);
        spherical::within(&mut moved);
        moved
    }

    /// Whether the code of `v` would be that of a point nearer the center: every vector that is farther out in the same
    /// direction gets it, so a walk by it can leave out the nearest rows. Only spherical codes.
    pub(crate) fn clips(&self, v: &[f32]) -> bool {
        self.bits.trained() && spherical::outside(&self.moved(v))
    }

    /// Whether the mean of rows that are `moved`, at `mean`, is farther from that of the training rows than `spread`, the
    /// squared distance of those rows from their own mean. Never for codes that are not trained.
    pub(crate) fn left_behind(&self, mean: &[f32], spread: f64) -> ANNResult<bool> {
        match &self.spherical {
            Some(s) => Ok(s.squared_from_mean(mean)? > spread),
            None => Ok(false),
        }
    }

    /// `v`, which [`prepare`] made, to find the nearest rows of.
    pub(crate) fn query(&self, v: &[f32]) -> ANNResult<Query> {
        if !self.bits.trained() {
            return Ok(Query::Code(self.encode(v)?));
        }
        if v.len() != self.dim {
            return Err(ANNError::message("wrong dimension"));
        }
        Ok(Query::Spherical(self.spherical()?.query(&self.bounded(v))?))
    }

    /// From a query to a code.
    #[inline]
    pub(crate) fn far(&self, query: &Query, code: &[u8]) -> Option<f32> {
        match query {
            Query::Code(q) => self.distance(q, code),
            Query::Spherical(q) => q.evaluate_similarity(iface::Opaque::new(code)).ok(),
        }
    }

    pub(crate) fn center(&self) -> &[f32] {
        &self.center
    }

    #[cfg(test)]
    pub(crate) fn cosine(&self) -> bool {
        self.cosine
    }

    pub(crate) fn encode(&self, v: &[f32]) -> ANNResult<Arc<[u8]>> {
        if v.len() != self.dim {
            return Err(ANNError::message("wrong dimension"));
        }
        // a zero vector of cosine is coded as a point of its own, by the codes that are no numbers too
        let v = if self.cosine && v.iter().all(|x| *x == 0.0) {
            &self.nowhere
        } else {
            v
        };
        match self.bits {
            CodeBits::One | CodeBits::Two => {
                let mut code = vec![0; self.bits.code_bytes(self.dim)];
                self.spherical()?.encode(&mut code, &self.bounded(v))?;
                Ok(code.into())
            }
            CodeBits::Four => self.compress::<4>(&self.moved(v)),
            CodeBits::Eight => self.compress::<8>(&self.moved(v)),
            // the code is the vector rounded to float16. No row holds a number beyond its range, which the write refuses, and a
            // query that does is not walked. The start point, which is moved off the rows by a little, is kept within it
            CodeBits::Half => {
                let v: Vec<f32> = v
                    .iter()
                    .map(|x| x.clamp(-LARGEST_HALF, LARGEST_HALF))
                    .collect();
                let mut code = form::float16(&v).map_err(err)?;
                // the byte that marks a float16 vector among the values of a column
                code.pop();
                Ok(code.into())
            }
            // the code is the vector itself, with nothing taken off it or clipped
            CodeBits::Full => Ok(v.iter().flat_map(|x| x.to_le_bytes()).collect()),
        }
    }

    fn compress<const BITS: usize>(&self, v: &[f32]) -> ANNResult<Arc<[u8]>>
    where
        Unsigned: Representation<BITS>,
    {
        let mut out = vec![0u8; Data::<BITS>::canonical_bytes(self.dim)];
        let code = DataMutRef::<BITS>::from_canonical_front_mut(&mut out, self.dim).map_err(err)?;
        self.quantizer.compress_into(v, code).map_err(err)?;
        Ok(out.into())
    }

    /// The library's `MinMaxL2Squared`, but for one thing: that uses the instructions of the CPU that the program is compiled for,
    /// which is any x86-64 for a wheel, and this those of the CPU it runs on.
    fn distance(&self, x: &[u8], y: &[u8]) -> Option<f32> {
        if self.bits == CodeBits::Full {
            let bytes = self.bits.code_bytes(self.dim);
            if x.len() != bytes || y.len() != bytes {
                return None;
            }
            // SAFETY: each slice holds `dim` numbers of 4 bytes, which need not be aligned, and any bytes are a number
            let [x, y] =
                [x, y].map(|c| unsafe { UnalignedSlice::new(c.as_ptr().cast(), self.dim) });
            return Some(self.full.call_unaligned(x, y));
        }
        if self.bits == CodeBits::Half {
            let bytes = self.bits.code_bytes(self.dim);
            if x.len() != bytes || y.len() != bytes {
                return None;
            }
            // SAFETY: each slice holds `dim` numbers of 2 bytes, which need not be aligned, and any bytes are a number
            let [x, y] =
                [x, y].map(|c| unsafe { UnalignedSlice::new(c.as_ptr().cast(), self.dim) });
            return Some(self.half.call_unaligned(x, y));
        }
        // The SIMD targets are implemented for concrete widths.
        macro_rules! product {
            ($bits:literal) => {{
                let x = DataRef::<$bits>::from_canonical_front(x, self.dim).ok()?;
                let y = DataRef::<$bits>::from_canonical_front(y, self.dim).ok()?;
                let dot: distances::MathematicalResult<u32> =
                    diskann_wide::arch::dispatch2(distances::InnerProduct, x.vector(), y.vector());
                (dot.ok()?.into_inner() as f32, x.meta(), y.meta())
            }};
        }
        let (product, x, y) = match self.bits {
            CodeBits::One | CodeBits::Two => return self.spherical.as_ref()?.between(x, y),
            CodeBits::Four => product!(4),
            CodeBits::Eight => product!(8),
            CodeBits::Half | CodeBits::Full => return None,
        };
        let product = (x.a * y.a) * product + x.n * y.b + y.n * x.b + (x.b * y.b) * self.dim as f32;
        Some(-2.0 * product + x.norm_squared + y.norm_squared)
    }
}

/// The start point of a graph, from `sample`, different rows of `dim` numbers that [`prepare`] made, and the middle distance of the
/// sample from it. The point is the mean of the rows [`AROUND`] the middle of the sample, where the middle is that of each dimension by
/// itself, so that one row far from the rest does not move it. Where that mean is a row of the sample, more rows are taken in until it
/// is none, and where the sample has no more, the mean is moved by a small part of the usual distance until it is none: a row that is
/// deleted leaves no copy behind.
pub(crate) fn middle(sample: &[f32], dim: usize, cosine: bool) -> ANNResult<(Vec<f32>, f64)> {
    let rows = sample.len() / dim;
    if rows == 0 {
        return Err(err("no sample"));
    }
    let mut column = vec![0.0f32; rows];
    let each: Vec<f32> = (0..dim)
        .map(|d| {
            for (x, row) in column.iter_mut().zip(sample.chunks_exact(dim)) {
                *x = row[d];
            }
            *column.select_nth_unstable_by(rows / 2, f32::total_cmp).1
        })
        .collect();
    let off = |row: &[f32], from: &[f32]| -> f64 {
        row.iter()
            .zip(from)
            .map(|(x, m)| (f64::from(*x) - f64::from(*m)).powi(2))
            .sum()
    };
    let mut near: Vec<(f64, &[f32])> = sample
        .chunks_exact(dim)
        .map(|r| (off(r, &each), r))
        .collect();
    near.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut sum = vec![0.0f64; dim];
    let mut point = Vec::new();
    for (i, (_, row)) in near.iter().enumerate() {
        sum.iter_mut()
            .zip(*row)
            .for_each(|(s, x)| *s += f64::from(*x));
        if i + 1 < AROUND.min(rows) {
            continue;
        }
        let mean = sum.iter().map(|s| (s / (i + 1) as f64) as f32).collect();
        point = prepare(mean, cosine);
        if sample.chunks_exact(dim).all(|r| r != point) {
            break;
        }
    }
    let usual = |point: &[f32]| {
        let mut far: Vec<f64> = near.iter().map(|(_, r)| off(r, point)).collect();
        far.select_nth_unstable_by(rows / 2, f64::total_cmp)
            .1
            .sqrt()
    };
    let is_row = |point: &[f32]| sample.chunks_exact(dim).any(|r| r == point);
    if is_row(&point) {
        let mean = point.clone();
        let mut step = match usual(&mean) {
            d if d > 0.0 => d * 1e-3,
            _ => 1e-3,
        };
        // one dimension after another, to both sides, further each time, which also gets past the rounding of large numbers. A
        // cosine sample of one dimension may have no other point: the tries have an end
        for i in 0..64 {
            let mut moved = mean.clone();
            let side = if i % 2 == 0 { 1.0 } else { -1.0 };
            moved[i / 2 % dim] += (side * step) as f32;
            point = prepare(moved, cosine);
            if !is_row(&point) {
                break;
            }
            step *= 1.5;
        }
    }
    let usual = usual(&point);
    Ok((point, usual))
}

/// The store, held for reading while a graph call runs.
pub(crate) type Base = ArcRwLockReadGuard<RawRwLock, Store>;

/// What the library sees as its data: the store with one connection's changes.
struct Provider {
    base: Base,
    changes: Changes,
    coder: Arc<Coder>,
    /// the slots that are being deleted: no list may point at them any more
    deleted: Slots,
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
        self.view().code(slot).is_some() && !self.deleted.contains(&slot)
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
        let most = self.base.max_degree();
        let add = |list: &mut Vec<u32>| {
            let before = list.len();
            for &n in neighbors {
                if list.len() < most && !list.contains(&n) {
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
            None => self.view().edit_links(slot, add),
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
    /// [`write`] has noted it, with all others that go.
    fn delete(&self, _: &DefaultContext, _: &u32) -> impl Future<Output = ANNResult<()>> + Send {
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

/// One byte of each cache line that `code` lies on, wherever it starts.
fn lines(code: &[u8]) -> impl Iterator<Item = &u8> {
    code.iter().step_by(64).chain(code.last())
}

/// Asks the CPU for a code that a walk compares soon: the codes of a large index are far more than its caches hold, and a walk
/// goes to them in no order that the CPU could guess.
fn fetch(code: &[u8]) {
    for byte in lines(code) {
        let at = std::ptr::from_ref(byte).cast::<i8>();
        // not the library's on x86-64: that does nothing in a program that is compiled for any x86-64, which a wheel is
        #[cfg(target_arch = "x86_64")]
        // SAFETY: every x86-64 has SSE, and the hint reads nothing
        unsafe {
            std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(at);
        }
        #[cfg(not(target_arch = "x86_64"))]
        // SAFETY: `at` points to a byte of `code`
        unsafe {
            diskann_vector::prefetch_cache_line(at);
        }
    }
}

/// Walks the graph for one query, or for one row that is being inserted: both as a code.
struct Search<'a> {
    p: &'a Provider,
    query: Query,
    list: Vec<u32>,
}

impl<'a> Search<'a> {
    fn new(p: &'a Provider, query: Query) -> Self {
        Self {
            p,
            query,
            list: Vec::with_capacity(p.base.max_degree()),
        }
    }

    fn distance(&self, slot: u32) -> Option<f32> {
        self.p.coder.far(&self.query, self.p.view().code(slot)?)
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
            // all of them before the first is compared: the CPU fetches many at once
            let view = self.p.view();
            list.iter().filter_map(|&x| view.code(x)).for_each(fetch);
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
        c.distance(x.0, y.0).unwrap_or(f32::MAX)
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
        Ok(Search::new(p, Query::Code(code.into())))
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
        Ok(Search::new(p, p.coder.query(v)?))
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
    let metric = Metric::L2;
    let max_degree = base.max_degree();
    let mut config = Builder::new(
        pruned_degree(max_degree),
        MaxDegree::new(max_degree),
        base.build_list_size(),
        metric.into(),
    );
    config.alpha(ALPHA);
    // Fill a list up after a prune. Without it rows of nearly one vector point at little else than each other once rows around them
    // are deleted, and a walk finds only a few of them.
    config.saturate_after_prune(true);
    let provider = Provider {
        base,
        changes,
        coder,
        deleted: Slots::default(),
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

/// A node to be made: the rows of one vector that no node has, their code, and the hash by which a later row of it finds them.
pub(crate) struct New {
    pub(crate) ids: Ids,
    pub(crate) code: Arc<[u8]>,
    pub(crate) hash: i64,
}

/// Brings the graph of `store` plus `changes` up to date: the rows `gone` leave it, and the rows `written` leave the nodes that had
/// them, to join a node of their vector (`join`: slot and id) or one of their own (`new`). A node that loses its last row is taken out
/// with the library's in-place delete, and the new ones are put in: on up to `threads` threads. `stop_asked` is called between rows,
/// on the calling thread. Gives the number of the rows `gone` that were there. On an error `changes` is left empty: it is to be thrown
/// away with whatever memory it was over.
#[allow(clippy::too_many_arguments)]
pub(crate) fn write(
    store: &Arc<RwLock<Store>>,
    changes: &mut Changes,
    coder: &Arc<Coder>,
    gone: &[i64],
    written: &[i64],
    join: &[(u32, i64)],
    new: Vec<New>,
    threads: usize,
    stop_asked: &mut dyn FnMut() -> bool,
) -> ANNResult<usize> {
    let threads = threads
        .min((gone.len() + written.len()) / TOGETHER)
        .clamp(1, MOST_THREADS);
    let mut index = index(
        store.read_arc_recursive(),
        std::mem::take(changes),
        coder.clone(),
        None,
        NonZeroUsize::new(threads),
    )?;
    let view = index.provider().view();
    let there = |&id: &i64| view.slot_of(id).map(|slot| (slot, id));
    let mut leaving: Vec<(u32, i64)> = gone.iter().filter_map(there).collect();
    let taken_out = leaving.len();
    leaving.extend(written.iter().filter_map(there));
    // the nodes that lose all their rows, in the order in which they lose their first, and the rows that leave the others
    let mut count: HashMap<u32, usize> = HashMap::new();
    for &(slot, _) in &leaving {
        *count.entry(slot).or_default() += 1;
    }
    // a node that a row joins has a row that stays
    let mut old: Vec<(u32, Ids)> = Vec::new();
    let mut left = Vec::new();
    for &(slot, id) in &leaving {
        match view.ids(slot) {
            Some(ids) if count.get(&slot) == Some(&ids.len()) => {
                if id == ids.first() {
                    old.push((slot, ids));
                }
            }
            _ => left.push((slot, id)),
        }
    }
    let provider = index.provider_mut();
    let base = &provider.base;
    for (slot, id) in left {
        provider.changes.leave(base, slot, id);
    }
    // A few at a time, side by side: what takes the place of a link to one of them is none of the others. With more at once, all that is
    // around a node could go together, and the node and what is behind it would be cut off.
    for old in old.chunks(threads * TOGETHER) {
        index.provider_mut().deleted = old.iter().map(|o| o.0).collect();
        each(0, old.len() as u32, threads, stop_asked, |i| {
            now(index.inplace_delete(
                Strategy,
                &DefaultContext,
                &old[i as usize].0,
                REPLACEMENTS,
                InplaceDeleteMethod::TwoHopAndOneHop,
            ))
        })?;
        let p = index.provider_mut();
        // the slots may take new rows
        p.deleted = Slots::default();
        for (slot, ids) in old {
            p.changes.remove(*slot, ids);
        }
    }
    let provider = index.provider_mut();
    for &(slot, id) in join {
        provider.changes.join(&provider.base, slot, id);
    }
    let held = provider.view().nodes() as u32;
    let mut slots = Vec::with_capacity(new.len());
    for New { ids, code, hash } in new {
        let slot = index.provider().view().free_slot();
        if slot >= SLOTS {
            return Err(err(FULL));
        }
        let changes = &mut index.provider_mut().changes;
        let named = ids.first();
        changes.put(slot, Node { ids, named, code });
        changes.made(slot, hash);
        slots.push(slot);
    }
    let insert = |slot: u32| {
        let code = index.provider().view().code(slot);
        let code = code.ok_or_else(|| ANNError::message("a new row has no code"))?;
        now(index.insert(&Strategy, &DefaultContext, &slot, code))
    };
    let end = slots.len() as u32;
    let alone = ALONE.saturating_sub(held).min(end);
    each(0, alone, 1, stop_asked, |i| insert(slots[i as usize]))?;
    each(alone, end, threads, stop_asked, |i| {
        insert(slots[i as usize])
    })?;
    if threads > 1 {
        // Two threads that rewrite one list can lose a link: a row that none of its neighbors points at is inserted again.
        let p = index.provider();
        let (mut own, mut theirs) = (Vec::new(), Vec::new());
        for &slot in &slots {
            if stop_asked() {
                return Err(ANNError::message("interrupted"));
            }
            p.links(slot, &mut own);
            let known = own.iter().any(|&n| {
                p.links(n, &mut theirs);
                theirs.contains(&slot)
            });
            if !known {
                insert(slot)?;
            }
        }
    }
    *changes = taken(index);
    Ok(taken_out)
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
    /// the most links a list holds
    max_degree: usize,
    seen: Vec<bool>,
    todo: Vec<u32>,
}

impl<'a> Reached<'a> {
    fn new(built: &'a [Mutex<Vec<u32>>], max_degree: usize) -> ANNResult<Self> {
        let mut seen = Vec::new();
        seen.try_reserve_exact(built.len()).map_err(err)?;
        seen.resize(built.len(), false);
        // a slot is put on the list once, when it is first seen
        let mut todo = Vec::new();
        todo.try_reserve_exact(built.len()).map_err(err)?;
        let mut reached = Self {
            built,
            max_degree,
            seen,
            todo,
        };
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
            reached.holds(slot) && reached.built[slot as usize].lock().len() < reached.max_degree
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
    let max_degree = base.max_degree();
    // every list at its full size now, so that no list grows while the threads run
    let mut built = Vec::new();
    built.try_reserve_exact(end as usize).map_err(err)?;
    for _ in 0..end {
        let mut links = Vec::new();
        links.try_reserve_exact(max_degree).map_err(err)?;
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
    // Two threads that rewrite one list can lose a link, and so can a prune among many rows of nearly one vector. A row that lost
    // all links to it would never be found: it is inserted again.
    for _ in 0..REPAIRS {
        let built = index.provider().built.as_deref().unwrap_or_default();
        let lost = Reached::new(built, max_degree)?.lost()?;
        if lost.is_empty() {
            break;
        }
        each(0, lost.len() as u32, 1, stop_asked, |i| {
            insert(lost[i as usize])
        })?;
    }
    // what the inserts did not mend is linked by hand
    let built = index.provider_mut().built.take().unwrap_or_default();
    Reached::new(&built, max_degree)?.link_the_lost()?;
    drop(index);
    let mut store = store.write();
    for (slot, links) in (0..).zip(built) {
        store.set_links(slot, &links.into_inner());
    }
    Ok(())
}

/// The rows that a search may answer with.
#[derive(Clone, Copy)]
pub(crate) enum Of<'a> {
    These(&'a [i64]),
    AllBut(&'a HashSet<i64>),
}

/// One bit for each slot: whether the walk may answer with its row.
#[derive(Debug)]
struct Allowed(Vec<u64>);

impl Allowed {
    /// `None` where that is every row.
    fn new(view: View<'_>, of: Of<'_>) -> Option<Self> {
        let words = view.end() as usize / 64 + 1;
        match of {
            Of::These(ids) => {
                let mut bits = vec![0; words];
                for slot in ids.iter().filter_map(|id| view.slot_of(*id)) {
                    bits[slot as usize / 64] |= 1 << (slot % 64);
                }
                Some(Self(bits))
            }
            Of::AllBut(ids) => {
                // a node is left out where all its rows are
                let mut out: HashMap<u32, usize> = HashMap::new();
                for slot in ids.iter().filter_map(|id| view.slot_of(*id)) {
                    *out.entry(slot).or_default() += 1;
                }
                let mut bits = Vec::new();
                for (slot, n) in out {
                    if view.ids(slot).is_some_and(|ids| ids.len() == n) {
                        bits.resize(words, u64::MAX);
                        bits[slot as usize / 64] &= !(1 << (slot % 64));
                    }
                }
                (!bits.is_empty()).then_some(Self(bits))
            }
        }
    }
}

impl Allowed {
    /// The allowed rows that are in the graph.
    fn count(&self) -> usize {
        self.0.iter().map(|w| w.count_ones() as usize).sum()
    }
}

impl QueryLabelProvider<u32> for Allowed {
    fn is_match(&self, slot: u32) -> bool {
        self.0
            .get(slot as usize / 64)
            .is_some_and(|w| w >> (slot % 64) & 1 == 1)
    }
}

/// How many times its list a walk with a filter may grow to where it meets few allowed rows.
const WIDEST: f64 = 16.0;

/// One in this many places of a walk's list for the allowed rows, see [`walked`].
const EXPECTED: usize = 4;

/// The longest list that [`walked`] makes of a shorter one: the library takes memory for about 46 rows for each place before it starts.
const LONGEST: usize = 20_000;

/// The length of the search list of a walk among `len` rows that collects only the `allowed` ones, for `list` rows to look at: about a
/// quarter of those are then expected in it, and more of them are met on the way. Shorter, it misses rows that are near, the more the
/// fewer are allowed.
fn walked(list: usize, len: usize, allowed: usize) -> usize {
    let wide = list.saturating_mul(len) / allowed.saturating_mul(EXPECTED).max(1);
    wide.min(len + 1).min(LONGEST).max(list)
}

/// The codes that [`compare`] asks the CPU for at once.
const AHEAD: usize = 16;

/// A node that may answer a search: how far its code is from the query, and its rows, of which the caller takes those it may.
pub(crate) struct Found {
    pub(crate) far: f32,
    pub(crate) ids: Ids,
}

/// The nodes of the rows `ids` that look nearest to `v` (made by [`prepare`]), as [`search`] gives them, by comparing the code of
/// each: `list` of them, and those that look as far as the last.
pub(crate) fn compare(
    view: View<'_>,
    coder: &Coder,
    v: &[f32],
    list: usize,
    ids: &[i64],
) -> ANNResult<Vec<Found>> {
    let query = coder.query(v)?;
    let mut found: Vec<Found> = Vec::with_capacity(ids.len().min(view.nodes()));
    // the nodes of several rows that were met
    let mut seen = Slots::default();
    for ids in ids.chunks(AHEAD) {
        let mut codes: [Option<(&[u8], Ids)>; AHEAD] = std::array::from_fn(|_| None);
        let mut n = 0;
        for &id in ids {
            let Some(slot) = view.slot_of(id) else {
                continue;
            };
            let Some((code, rows)) = view.code(slot).zip(view.ids(slot)) else {
                continue;
            };
            if rows.is_one() || seen.insert(slot) {
                fetch(code);
                codes[n] = Some((code, rows));
                n += 1;
            }
        }
        for (code, ids) in codes.into_iter().take(n).flatten() {
            if let Some(far) = coder.far(&query, code) {
                found.push(Found { far, ids });
            }
        }
    }
    if (1..found.len()).contains(&list) {
        let last = found
            .select_nth_unstable_by(list - 1, |a, b| a.far.total_cmp(&b.far))
            .1
            .far;
        found.retain(|f| f.far <= last);
    }
    found.sort_unstable_by(|a, b| a.far.total_cmp(&b.far));
    Ok(found)
}

/// Up to `list` nodes near `v` (made by [`prepare`]), found by the graph with a search list of that length, or of a longer one where
/// only few rows are allowed: the nearest by their codes first.
pub(crate) fn search(
    base: Base,
    changes: &mut Changes,
    coder: &Arc<Coder>,
    v: &[f32],
    list: usize,
    of: Of<'_>,
) -> ANNResult<Vec<Found>> {
    let index = index(base, std::mem::take(changes), coder.clone(), None, None)?;
    // a walk returns nodes, of which there may be far fewer than rows: no more places than for each and the start point
    let list = list.min(index.provider().view().nodes() + 1);
    let mut slots = vec![0u32; list];
    let mut far = vec![0.0f32; list];
    let mut out = IdDistance::new(&mut slots, &mut far);
    let p = index.provider();
    match Allowed::new(p.view(), of) {
        // a filter that selects only rows without a vector
        Some(labels) if matches!(of, Of::These(_)) && labels.count() == 0 => {}
        Some(labels) => {
            // the walk goes over every row and collects the allowed ones. Its list is made for the share that is allowed in the whole
            // index; near `v` it can be far smaller, which the library finds out from the first rows it meets
            let walk = match of {
                Of::These(_) => walked(list, p.view().nodes(), labels.count()),
                Of::AllBut(_) => list,
            };
            let knn = Knn::new(walk, Some(1)).map_err(err)?;
            let more = (WIDEST * list as f64 / walk as f64).max(1.0);
            let adaptive = AdaptiveL::new(100, more).map_err(err)?;
            let strategy = Filtered::new(Strategy, &labels);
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
            let knn = Knn::new(list, Some(1)).map_err(err)?;
            now(index.search(knn, &Strategy, &DefaultContext, v, &mut out))?;
        }
    }
    let n = out.current_len();
    let found = far[..n]
        .iter()
        .zip(&slots)
        .filter_map(|(&far, &s)| {
            Some(Found {
                far,
                ids: p.view().ids(s)?,
            })
        })
        .collect();
    *changes = taken(index);
    Ok(found)
}

#[cfg(test)]
mod tests {
    use humemdb_vector_form::GraphSettings;

    use super::*;

    #[test]
    fn the_walk_widens_with_the_share_that_is_left_out() {
        assert_eq!(walked(201, 1_000_000, 1_000_000), 201);
        assert_eq!(walked(201, 1_000_000, 500_000), 201);
        assert_eq!(walked(201, 1_000_000, 50_000), 1_005);
        // never longer than the index, nor than the memory for it is worth, and never shorter than what is looked at
        assert_eq!(walked(201, 1_000, 1), 1_001);
        assert_eq!(walked(201, 10_000_000, 201), LONGEST);
        assert_eq!(walked(30_001, 10_000_000, 50_000), 30_001);
        assert_eq!(walked(201, 100, 0), 201);
        assert_eq!(walked(usize::MAX, 10, 1), usize::MAX);
    }

    /// Only the allowed rows that have a place in the graph count: a filter also selects rows without a vector.
    #[test]
    fn allowed_rows_without_a_vector_do_not_count() {
        assert_eq!(Allowed(vec![0b1011, 0, 1 << 63]).count(), 4);
    }

    #[test]
    fn the_start_point_is_no_row_of_the_sample() {
        // the mean of the eight in the middle is 100, the median itself
        let near = [-4.0, -3.0, -2.0, -1.0, 0.0, 1.0, 2.0, 7.0].map(|x| 100.0 + x);
        let far = (0..300).map(|i| if i % 2 == 0 { -1000.0 } else { 1200.0 } + i as f32);
        let sample: Vec<f32> = near.into_iter().chain(far).collect();
        let (point, _) = middle(&sample, 1, false).unwrap();
        assert!(!sample.contains(&point[0]), "{point:?}");
    }

    #[test]
    fn the_start_point_is_no_row_even_where_every_mean_is_one() {
        // the mean of each even number of the nearest rows is 1 or -1, of each odd number 0
        let near = (1..=3).map(|i| i as f32);
        let far = (4..=128).map(|i| (2 * i) as f32);
        let sample: Vec<f32> = [0.0]
            .into_iter()
            .chain(near.chain(far).flat_map(|x| [x, -x]))
            .collect();
        let (point, _) = middle(&sample, 1, false).unwrap();
        assert!(!sample.contains(&point[0]), "{point:?}");
    }

    #[test]
    fn the_distance_of_two_codes_is_the_one_of_the_library() {
        use diskann_quantization::minmax::MinMaxL2Squared;
        use diskann_vector::PureDistanceFunction;
        for bits in [CodeBits::Four, CodeBits::Eight] {
            for dim in [1, 7, 31, 32, 33, 384, 1536] {
                let coder = Coder::new(dim, false, vec![0.0; dim], 1.0, bits).unwrap();
                let codes: Vec<_> = (0..20)
                    .map(|r| {
                        let v: Vec<f32> = (0..dim)
                            .map(|d| ((r * 7919 + d * 104_729) % 1009) as f32 / 500.0 - 1.0)
                            .collect();
                        coder.encode(&v).unwrap()
                    })
                    .collect();
                for x in &codes {
                    for y in &codes {
                        macro_rules! evaluate {
                            ($bits:literal) => {{
                                let of =
                                    |c| DataRef::<$bits>::from_canonical_front(c, dim).unwrap();
                                MinMaxL2Squared::evaluate(of(x), of(y))
                            }};
                        }
                        let library: distances::Result<f32> = match bits {
                            CodeBits::Four => evaluate!(4),
                            CodeBits::Eight => evaluate!(8),
                            _ => unreachable!("no MinMax code"),
                        };
                        assert_eq!(coder.distance(x, y), library.ok(), "{bits:?}, {dim}");
                    }
                }
            }
        }
    }

    #[test]
    fn every_cache_line_of_a_code_is_asked_for() {
        let bytes = [0u8; 1024];
        let line = |b: &u8| std::ptr::from_ref(b).addr() / 64;
        for start in 0..64 {
            for len in (0..=200).chain([788, 900]) {
                let code = &bytes[start..start + len];
                let mut asked: Vec<usize> = lines(code).map(line).collect();
                asked.dedup();
                let mut all: Vec<usize> = code.iter().map(line).collect();
                all.dedup();
                assert_eq!(asked, all, "{start} {len}");
            }
        }
    }

    #[test]
    fn numbers_of_any_size_have_a_distance() {
        for x in [1e-40f32, 1e-20, 1.0, 1e17, 9e17] {
            for dim in [2, 1024] {
                let v = |n: f32| {
                    let mut v = vec![0.0; dim];
                    v[1] = -n * x;
                    v
                };
                let coder = Coder::new(
                    dim,
                    false,
                    vec![1e-45; dim],
                    1.0 / f64::from(x),
                    CodeBits::Eight,
                )
                .unwrap();
                let code = [0.0, 0.5, 1.0].map(|n| coder.encode(&v(n)).unwrap());
                let d = [0, 1, 2].map(|i| coder.distance(&code[2], &code[i]).unwrap());
                assert!(d[0] > d[1] && d[1] > d[2] && d[0] < 1.1, "{x} {dim}: {d:?}");
            }
        }
        // far beyond what is usual
        let coder = Coder::new(1024, false, vec![0.0; 1024], 1e40, CodeBits::Eight).unwrap();
        let mut v = vec![0.0; 1024];
        v[0] = -9e17;
        let code = coder.encode(&v).unwrap();
        assert!(coder.distance(&code, &code).unwrap().is_finite());
    }

    #[test]
    fn a_graph_without_a_free_slot_takes_no_row() {
        let coder = Arc::new(Coder::new(2, false, vec![0.0; 2], 1.0, CodeBits::Eight).unwrap());
        let store = Arc::new(RwLock::new(Store::new(
            CodeBits::Eight.code_bytes(2),
            GraphSettings::default(),
        )));
        let mut changes = Changes::default();
        let code = coder.encode(&[1.0, 2.0]).unwrap();
        let ids = Ids::one(1);
        changes.put(
            SLOTS - 1,
            Node {
                ids,
                named: 1,
                code,
            },
        );
        let new = vec![New {
            ids: Ids::one(2),
            code: coder.encode(&[1.0, 1.0]).unwrap(),
            hash: 0,
        }];
        let e = write(
            &store,
            &mut changes,
            &coder,
            &[],
            &[2],
            &[],
            new,
            1,
            &mut || false,
        )
        .unwrap_err();
        assert!(e.to_string().contains(FULL), "{e}");
    }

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
        assert_eq!(
            Reached::new(&built, 32).unwrap().lost().unwrap(),
            [3, 4, 5, 6]
        );
        Reached::new(&built, 32).unwrap().link_the_lost().unwrap();
        assert!(Reached::new(&built, 32).unwrap().lost().unwrap().is_empty());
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
