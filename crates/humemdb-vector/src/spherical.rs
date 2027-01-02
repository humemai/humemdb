//! DiskANN3's spherical codes, which a [`Coder`](crate::graph::Coder) of 1 or 2 bits makes: a code keeps the direction of a row
//! from the mean of the rows that the quantizer was trained on, turned so that every dimension says about as much, and its
//! distance from that mean beside it. What is coded is a row as the coder moves and scales it, and codes are compared by squared
//! l2 for both metrics.
//!
//! The quantizer is trained, unlike the other codes. It is saved with the index, and trained again where the rows have moved
//! away from it, see `crate::sqlite::index`.

use diskann::{ANNError, ANNResult};
use diskann_quantization::algorithms::transforms::{TargetDim, TransformKind};
use diskann_quantization::alloc::{GlobalAllocator, Poly, ScopedAllocator};
use diskann_quantization::spherical::{PreScale, SphericalQuantizer, SupportedMetric, iface};
use diskann_utils::views::rowmajor;
use rand::{SeedableRng, rngs::StdRng};

/// Seed of the quantizer's random signs: the same rows give the same codes.
const SEED: u64 = 0x4875_6d65_6d44_4221;

/// How far from zero, in usual distances of a row from the center, a row is coded at most. A row farther out is coded as one at
/// this distance in the same direction: a code keeps its squared distance from the mean as a float16, which ends at 65,504.
const RADIUS: f64 = 64.0;

/// The bytes beside the bits of a code: two corrections as float16 and the sum of its numbers as 16 bits.
const BESIDE: usize = 6;

fn err<E: std::fmt::Display>(e: E) -> ANNError {
    ANNError::message(e.to_string())
}

pub(crate) fn code_bytes(bits: usize, dim: usize) -> usize {
    (bits * dim).div_ceil(8) + BESIDE
}

/// The most dimensions a code of `bits` bits can have: it keeps the sum of its numbers in 16 bits.
pub(crate) fn max_dimensions(bits: usize) -> usize {
    usize::from(u16::MAX) / ((1 << bits) - 1)
}

/// Brings `v` within [`RADIUS`] of zero.
pub(crate) fn within(v: &mut [f32]) {
    let length = v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>().sqrt();
    if length > RADIUS {
        let shorter = RADIUS / length;
        v.iter_mut()
            .for_each(|x| *x = (f64::from(*x) * shorter) as f32);
    }
}

pub(crate) struct Spherical {
    quantizer: Poly<dyn iface::Quantizer>,
    /// what a search's query is turned into: finer than the codes of the rows, which loses far less
    layout: iface::QueryLayout,
}

impl Spherical {
    fn of(quantizer: Poly<dyn iface::Quantizer>, bits: usize, dim: usize) -> ANNResult<Self> {
        // what was saved is what this index asks for
        if quantizer.nbits() != bits
            || quantizer.full_dim() != dim
            || quantizer.bytes() != code_bytes(bits, dim)
            || quantizer.metric() != SupportedMetric::SquaredL2
        {
            return Err(err("a saved quantizer of another kind"));
        }
        let layout = if bits == 1 {
            iface::QueryLayout::FourBitTransposed
        } else {
            iface::QueryLayout::FullPrecision
        };
        Ok(Self { quantizer, layout })
    }

    /// The quantizer for `rows`, vectors of `dim` numbers one after another, as the coder moves and scales them, [`within`].
    pub(crate) fn train(rows: &[f32], bits: usize, dim: usize) -> ANNResult<Self> {
        if dim > max_dimensions(bits) {
            return Err(err(format!(
                "quantization_bits = {bits} takes vectors of at most {} numbers",
                max_dimensions(bits)
            )));
        }
        let rows = rowmajor::Ref::try_from_data(rows, rows.len() / dim, dim)
            .map_err(|_| err("no sample"))?;
        let quantizer = SphericalQuantizer::train(
            rows,
            // two Hadamard transforms over the head and the tail: any number of dimensions, which the code keeps
            TransformKind::DoubleHadamard {
                target_dim: TargetDim::Same,
            },
            SupportedMetric::SquaredL2,
            PreScale::ReciprocalMeanNorm,
            &mut StdRng::seed_from_u64(SEED),
            GlobalAllocator,
        )
        .map_err(err)?;
        let quantizer = match bits {
            1 => quantizer.as_quantizer::<1>(),
            2 => quantizer.as_quantizer::<2>(),
            _ => return Err(err("no spherical code of this width")),
        }
        .map_err(err)?;
        Self::of(quantizer, bits, dim)
    }

    pub(crate) fn load(saved: &[u8], bits: usize, dim: usize) -> ANNResult<Self> {
        let quantizer =
            iface::try_deserialize::<GlobalAllocator, _>(saved, GlobalAllocator).map_err(err)?;
        Self::of(quantizer, bits, dim)
    }

    pub(crate) fn save(&self) -> ANNResult<Vec<u8>> {
        Ok(self
            .quantizer
            .serialize(GlobalAllocator)
            .map_err(err)?
            .to_vec())
    }

    /// The code of a row, which is [`within`].
    pub(crate) fn encode(&self, out: &mut [u8], row: &[f32]) -> ANNResult<()> {
        self.quantizer
            .compress(row, iface::OpaqueMut::new(out), ScopedAllocator::global())
            .map_err(err)
    }

    /// A query, which is [`within`], ready to be compared with the codes of rows.
    pub(crate) fn query(&self, v: &[f32]) -> ANNResult<iface::QueryComputer> {
        self.quantizer
            .fused_query_computer(
                v,
                self.layout,
                false,
                GlobalAllocator,
                ScopedAllocator::global(),
            )
            .map_err(err)
    }

    /// An estimate of the squared distance of two rows from their codes, which can be below zero, the more so the fewer the
    /// bits: that of a code from itself is.
    #[inline]
    pub(crate) fn between(&self, x: &[u8], y: &[u8]) -> Option<f32> {
        self.quantizer
            .distance_computer_ref()
            .evaluate(iface::Opaque::new(x), iface::Opaque::new(y))
            .ok()
    }

    /// The squared distance of `v`, a point among the rows as the coder moves them, from the mean of the training rows.
    pub(crate) fn squared_from_mean(&self, v: &[f32]) -> ANNResult<f64> {
        self.quantizer
            .centroid_squared_distance(v)
            .map(f64::from)
            .map_err(err)
    }
}
