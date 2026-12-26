//! The distance of two vectors, in doubles: the last word on the order of the rows, and what `vector_distance` answers.

use diskann_vector::distance::{Distance, Metric};

/// The sums over the pairs of numbers of two vectors of what `f` makes of each pair. Eight sums run side by side, which the compiler
/// turns into vector instructions; one running sum it may not.
fn sums<const N: usize>(a: &[f32], b: &[f32], f: impl Fn(f64, f64) -> [f64; N]) -> [f64; N] {
    let ((a, a_rest), (b, b_rest)) = (a.as_chunks::<8>(), b.as_chunks::<8>());
    let mut held = [[0.0f64; 8]; N];
    for (x, y) in a.iter().zip(b) {
        for lane in 0..8 {
            let found = f(f64::from(x[lane]), f64::from(y[lane]));
            for (sum, v) in held.iter_mut().zip(found) {
                sum[lane] += v;
            }
        }
    }
    let mut out = held.map(|sum| sum.iter().sum());
    for (x, y) in a_rest.iter().zip(b_rest) {
        for (sum, v) in out.iter_mut().zip(f(f64::from(*x), f64::from(*y))) {
            *sum += v;
        }
    }
    out
}

/// `1 - cos`; 1 where either vector is all zeros.
pub fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let [dot, aa, bb] = sums(a, b, |x, y| [x * y, x * x, y * y]);
    if aa == 0.0 || bb == 0.0 {
        1.0
    } else {
        1.0 - dot / (aa * bb).sqrt()
    }
}

/// The square of the Euclidean distance.
pub fn squared_l2(a: &[f32], b: &[f32]) -> f64 {
    let [sum] = sums(a, b, |x, y| [(x - y) * (x - y)]);
    sum
}

/// The negative inner product.
pub fn negative_inner_product(a: &[f32], b: &[f32]) -> f64 {
    let [sum] = sums(a, b, |x, y| [x * y]);
    -sum
}

/// A quick look at a row of a comparison of all rows: the library's distances in `f32`, which use what this CPU has. It only says
/// that a row is too far to be an answer; every other row gets its distance in doubles.
pub(crate) struct Glance {
    cosine: bool,
    distance: Distance<f32, f32>,
}

impl Glance {
    pub(crate) fn new(cosine: bool, dimensions: usize) -> Self {
        let metric = if cosine { Metric::Cosine } else { Metric::L2 };
        Glance {
            cosine,
            distance: Distance::new(metric, Some(dimensions)),
        }
    }

    /// Whether `b` is farther from `a` than `worst`, by more than the rounding of `f32` can be wrong (under `1e-3` of a cosine or of
    /// a squared distance at 4,096 numbers). A value that overflowed says nothing, nor does the cosine distance 1, which also
    /// stands for a length too small for an `f32`.
    pub(crate) fn beyond(&self, a: &[f32], b: &[f32], worst: f64) -> bool {
        let near = f64::from(self.distance.call(a, b));
        if self.cosine {
            near.is_finite() && near != 1.0 && near > worst + 1e-3
        } else {
            near.is_finite() && near > worst * worst * 1.001 + 1e-30
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vector(seed: u32, n: usize, scale: f32) -> Vec<f32> {
        let mut x = seed;
        (0..n)
            .map(|_| {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                ((x >> 8) as f32 / 8_388_608.0 - 1.0) * scale
            })
            .collect()
    }

    /// No row that is nearer than the worst answer is passed over, also where `f32` underflows or overflows.
    #[test]
    fn a_glance_never_passes_over_a_nearer_row() {
        for n in [1, 3, 8, 17, 768, 4096] {
            for (i, scale) in [1.0, 1e-3, 1e-15, 1e-19, 1e-23, 1e-40, 1e15, 1e19, 1e30]
                .into_iter()
                .enumerate()
            {
                let (a, b) = (vector(1, n, scale), vector(i as u32 + 2, n, scale));
                let d = cosine(&a, &b);
                assert!(
                    !Glance::new(true, n).beyond(&a, &b, d),
                    "cosine {n} {scale}"
                );
                let d = squared_l2(&a, &b).sqrt();
                assert!(!Glance::new(false, n).beyond(&a, &b, d), "l2 {n} {scale}");
            }
        }
        let (a, b) = (vector(1, 768, 1.0), vector(2, 768, 1.0));
        assert!(Glance::new(true, 768).beyond(&a, &b, cosine(&a, &b) - 0.01));
        assert!(Glance::new(false, 768).beyond(&a, &b, squared_l2(&a, &b).sqrt() - 0.1));
    }
}
