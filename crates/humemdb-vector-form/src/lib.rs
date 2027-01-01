//! The stored form of a vector: which blobs are vectors, and of which numbers. A crate of its own, since the vector index and the
//! Cypher compiler both need it, and neither depends on the other.
//!
//! | type | bytes of `n` numbers |
//! |---|---|
//! | `float32` | `4n`: the numbers, little-endian |
//! | `float16` | `2n + 1`: the numbers, little-endian, then the byte 5 |
//!
//! The form of `float16` is libSQL's. Its length is odd, so no blob can be read as the other type.

use std::fmt;
use std::ops::RangeInclusive;

use half::f16;
use half::slice::HalfFloatSliceExt;

/// The last byte of a `float16` vector.
const FLOAT16: u8 = 5;

/// What a blob that is no vector is told.
pub const FORMS: &str = "a vector blob is 4 bytes for each number (float32), or 2 bytes for each number and one last byte 5 (float16)";

/// The largest dimension accepted by a vector index.
pub const MAX_VECTOR_DIMENSIONS: usize = 4096;

/// How the graph of a vector index is made, from `CREATE VECTOR INDEX` on. The index keeps it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GraphSettings {
    /// bits for each number of the codes that the graph walks: 1, 2, 4, or 8 for MinMax codes, 16 or 32 for the numbers
    /// themselves, as float16 or float32
    pub quantization_bits: u8,
    /// the most links a vector holds
    pub max_degree: u16,
    /// the length of the search list while a vector is inserted
    pub build_list_size: u16,
}

impl GraphSettings {
    /// The widths that `quantization_bits` takes.
    pub const QUANTIZATION_BITS: [u8; 6] = [1, 2, 4, 8, 16, 32];
    /// The values that `max_degree` takes.
    pub const MAX_DEGREES: RangeInclusive<u16> = 8..=512;
    /// The values that `build_list_size` takes.
    pub const BUILD_LIST_SIZES: RangeInclusive<u16> = 8..=4096;

    /// Whether every setting has a value it takes.
    pub fn is_valid(&self) -> bool {
        Self::QUANTIZATION_BITS.contains(&self.quantization_bits)
            && Self::MAX_DEGREES.contains(&self.max_degree)
            && Self::BUILD_LIST_SIZES.contains(&self.build_list_size)
    }
}

impl Default for GraphSettings {
    fn default() -> Self {
        Self {
            quantization_bits: 8,
            max_degree: 32,
            build_list_size: 64,
        }
    }
}

/// Read a SQL column declaration `vector(N)` or `halfvec(N)`, case-insensitively.
/// Only decimal dimensions in 1..=4096 are valid. Other types and malformed
/// declarations return `None`.
pub fn declaration(ty: &str) -> Option<(VectorType, usize)> {
    let (name, size) = ty.trim().strip_suffix(')')?.split_once('(')?;
    let vector_type = match name.trim().to_ascii_lowercase().as_str() {
        "vector" => VectorType::Float32,
        "halfvec" => VectorType::Float16,
        _ => return None,
    };
    let size = size.trim();
    if !size.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = size.parse().ok()?;
    (1..=MAX_VECTOR_DIMENSIONS)
        .contains(&n)
        .then_some((vector_type, n))
}

/// A sized vector column created by HumemDB. The BLOB prefix gives the column
/// binary affinity in SQLite and in the analytical copy. A bare vector(N) in
/// an existing SQLite file has no precision constraint.
pub fn stored_declaration(ty: &str) -> Option<(VectorType, usize)> {
    declaration(ty.strip_prefix("BLOB ")?)
}

/// The numbers that a vector index holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorType {
    #[default]
    Float32,
    Float16,
}

impl VectorType {
    pub fn name(self) -> &'static str {
        match self {
            VectorType::Float32 => "float32",
            VectorType::Float16 => "float16",
        }
    }

    /// The type that a statement names, in any case of letters.
    pub fn named(name: &str) -> Option<VectorType> {
        [VectorType::Float32, VectorType::Float16]
            .into_iter()
            .find(|t| t.name().eq_ignore_ascii_case(name))
    }

    /// The bytes of a vector of `n` numbers.
    pub fn bytes(self, n: usize) -> usize {
        match self {
            VectorType::Float32 => 4 * n,
            VectorType::Float16 => 2 * n + 1,
        }
    }

    /// The type of the vector `b`; `None` where it is no vector.
    pub fn of(b: &[u8]) -> Option<VectorType> {
        match b {
            [_, .., FLOAT16] if b.len() % 2 == 1 => Some(VectorType::Float16),
            [_, ..] if b.len() % 4 == 0 => Some(VectorType::Float32),
            _ => None,
        }
    }

    /// The SQL condition that the blob `column` is a vector of this type, of `n` numbers where that is known: what [`VectorType::of`]
    /// tells of its bytes.
    pub fn sql(self, column: &str, n: Option<usize>) -> String {
        let length = match (self, n) {
            (_, Some(n)) => format!("length({column}) = {}", self.bytes(n)),
            (VectorType::Float32, None) => {
                format!("length({column}) > 0 AND length({column}) % 4 = 0")
            }
            (VectorType::Float16, None) => {
                format!("length({column}) > 1 AND length({column}) % 2 = 1")
            }
        };
        match self {
            VectorType::Float32 => length,
            VectorType::Float16 => format!("{length} AND substr({column}, -1) = x'05'"),
        }
    }

    /// The numbers as a blob of this type.
    pub fn encode(self, v: &[f32]) -> Result<Vec<u8>, NotFloat16> {
        match self {
            VectorType::Float32 => Ok(float32(v)),
            VectorType::Float16 => float16(v),
        }
    }
}

/// The numbers as a `float32` blob, whatever they are.
pub fn float32(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

/// The numbers as a `float16` blob, each rounded to the nearest that there is, and to the even one of two that are as near.
pub fn float16(v: &[f32]) -> Result<Vec<u8>, NotFloat16> {
    let mut half = vec![f16::ZERO; v.len()];
    half.convert_from_f32_slice(v);
    if let Some(at) = half.iter().position(|x| !x.is_finite()) {
        return Err(NotFloat16(v[at]));
    }
    let mut b = Vec::with_capacity(VectorType::Float16.bytes(v.len()));
    b.extend(half.iter().flat_map(|x| x.to_le_bytes()));
    b.push(FLOAT16);
    Ok(b)
}

/// The count of numbers of the vector `b`; `None` where it is no vector.
pub fn dimensions(b: &[u8]) -> Option<usize> {
    VectorType::of(b).map(|t| match t {
        VectorType::Float32 => b.len() / 4,
        VectorType::Float16 => b.len() / 2,
    })
}

/// The numbers of the vector `b`, of either type, which may be infinite or NaN; `None` where it is no vector.
pub fn decode(b: &[u8]) -> Option<Vec<f32>> {
    Some(match VectorType::of(b)? {
        VectorType::Float32 => {
            let numbers = b.as_chunks::<4>().0;
            numbers.iter().map(|x| f32::from_le_bytes(*x)).collect()
        }
        VectorType::Float16 => {
            let numbers = b.as_chunks::<2>().0;
            let half: Vec<f16> = numbers.iter().map(|x| f16::from_le_bytes(*x)).collect();
            let mut v = vec![0.0; half.len()];
            half.convert_to_f32_slice(&mut v);
            v
        }
    })
}

/// A number that no `float16` holds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NotFloat16(pub f32);

impl fmt::Display for NotFloat16 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let x = self.0;
        if x.is_finite() {
            write!(
                f,
                "{x} is too large for a float16 vector, whose largest number is 65504: scale the vector, or use a float32 index"
            )
        } else {
            write!(
                f,
                "a float16 vector holds finite numbers, and this one has {x}"
            )
        }
    }
}

impl std::error::Error for NotFloat16 {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_vector_columns_have_a_precision_and_dimension() {
        assert_eq!(
            declaration("VECTOR(4096)"),
            Some((VectorType::Float32, 4096))
        );
        assert_eq!(
            declaration(" HalfVec ( 1 ) "),
            Some((VectorType::Float16, 1))
        );
        for ty in [
            "vector",
            "vector()",
            "vector(0)",
            "vector(4097)",
            "halfvec(-1)",
            "halfvec(+1)",
            "vector(1,2)",
            "vector(1) extra",
            "vector(1 2)",
            "blob(3)",
        ] {
            assert_eq!(declaration(ty), None, "{ty}");
        }
    }

    fn half(v: &[f32]) -> Vec<u8> {
        float16(v).unwrap()
    }

    /// The bytes that Python's `struct.pack('<e', x)` gives.
    #[test]
    fn a_float16_vector_has_the_bytes_that_python_gives() {
        let tiny = f32::powi(2.0, -24);
        for (x, bytes) in [
            (0.0, [0x00, 0x00]),
            (-0.0, [0x00, 0x80]),
            (1.0, [0x00, 0x3c]),
            (-2.0, [0x00, 0xc0]),
            (0.1, [0x66, 0x2e]),
            (1.0 / 3.0, [0x55, 0x35]),
            (65504.0, [0xff, 0x7b]),
            (-65504.0, [0xff, 0xfb]),
            // rounds down to the largest
            (65519.0, [0xff, 0x7b]),
            // two neighbours are as near: the even one
            (1.0 + 1.0 / 2048.0, [0x00, 0x3c]),
            (1.0 + 3.0 / 2048.0, [0x02, 0x3c]),
            // the smallest normal number, the largest and the smallest below it
            (f32::powi(2.0, -14), [0x00, 0x04]),
            (f32::powi(2.0, -14) - tiny, [0xff, 0x03]),
            (tiny, [0x01, 0x00]),
            (tiny / 2.0, [0x00, 0x00]),
            (tiny * 0.75, [0x01, 0x00]),
            (1e-30, [0x00, 0x00]),
        ] {
            // alone, and in each place of a slice that is converted with other instructions
            for n in [1, 8, 19] {
                let b = half(&vec![x; n]);
                assert_eq!(b.len(), 2 * n + 1);
                assert_eq!(b[2 * n], 5);
                assert!(
                    b[..2 * n].as_chunks::<2>().0.iter().all(|c| *c == bytes),
                    "{x}: {b:?}"
                );
            }
        }
    }

    #[test]
    fn every_float16_reads_back_and_encodes_to_itself() {
        let all: Vec<u16> = (0..=u16::MAX).filter(|x| x & 0x7c00 != 0x7c00).collect();
        let mut b: Vec<u8> = all.iter().flat_map(|x| x.to_le_bytes()).collect();
        b.push(5);
        let v = decode(&b).unwrap();
        assert!(
            v.iter()
                .zip(&all)
                .all(|(x, h)| *x == f16::from_bits(*h).to_f32_const())
        );
        assert_eq!(half(&v), b);
    }

    #[test]
    fn what_no_float16_holds_is_refused() {
        for (x, says) in [
            (65520.0, "65520 is too large"),
            (-65520.0, "-65520 is too large"),
            (1e30, "too large"),
            (f32::NAN, "NaN"),
            (f32::INFINITY, "inf"),
            (f32::NEG_INFINITY, "-inf"),
        ] {
            for n in [0, 9] {
                let mut v = vec![1.0; n];
                v.push(x);
                let e = float16(&v).unwrap_err().to_string();
                assert!(e.contains(says), "{e}");
            }
        }
    }

    #[test]
    fn the_length_and_the_last_byte_tell_the_type() {
        for (b, t, n) in [
            (&[][..], None, None),
            (&[5], None, None),
            (&[0, 60], None, None),
            (&[0, 60, 5], Some(VectorType::Float16), Some(1)),
            (&[0, 60, 4], None, None),
            (&[0, 0, 0, 5], Some(VectorType::Float32), Some(1)),
            (&[0, 0, 0, 0, 5], Some(VectorType::Float16), Some(2)),
            (&[0, 0, 0, 0, 0, 5], None, None),
        ] {
            assert_eq!((VectorType::of(b), dimensions(b)), (t, n), "{b:?}");
            assert_eq!(decode(b).map(|v| v.len()), n, "{b:?}");
        }
        for t in [VectorType::Float32, VectorType::Float16] {
            let b = t.encode(&[0.5, -1.5, 3.0]).unwrap();
            assert_eq!(b.len(), t.bytes(3));
            assert_eq!(VectorType::of(&b), Some(t));
            assert_eq!(decode(&b).unwrap(), [0.5, -1.5, 3.0]);
            assert_eq!(VectorType::named(&t.name().to_uppercase()), Some(t));
        }
        assert_eq!(VectorType::named("int8"), None);
    }
}
