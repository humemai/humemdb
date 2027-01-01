//! The stored form of a vector: which blobs are vectors, and of which numbers. A crate of its own, since the vector index and the
//! Cypher compiler both need it, and neither depends on the other.
//!
//! | type | bytes of `n` numbers |
//! |---|---|
//! | `float32` | `4n`: the numbers, little-endian |
//! | `float16` | `2n + 1`: the numbers, little-endian, then the byte 5 |
//! | `int8` | `n` bytes in two's complement, then the tail |
//! | `uint8` | `n` bytes, then the tail |
//! | `bit` | `n / 8` bytes, the first number in the highest bit of the first byte, then the tail |
//!
//! The tail makes the length odd: one byte where the numbers take an even count of bytes, else a zero byte and one byte. The last
//! byte is 6 or 7 for `int8`, 8 or 9 for `uint8`, and 10 or 11 for `bit` (the second of each after a zero byte).
//!
//! The form of `float16` is libSQL's. A blob of float32 has an even length and the others an odd one, and their last bytes differ,
//! so no blob can be read as another type.

use std::fmt;
use std::ops::RangeInclusive;

use half::f16;
use half::slice::HalfFloatSliceExt;

/// The last byte of a `float16` vector.
const FLOAT16: u8 = 5;

/// What a blob that is no vector is told.
pub const FORMS: &str = "a vector blob is 4 bytes for each number (float32), 2 bytes for each number and one last byte 5 (float16), or what vector_int8(), vector_uint8(), or vector_bit() returns";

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

/// Read a SQL column declaration `vector(N)`, `halfvec(N)`, `i8vec(N)`, `u8vec(N)`, or `bitvec(N)`, case-insensitively.
/// Only decimal dimensions in 1..=4096 are valid, and for `bitvec` a multiple of 8.
/// No name holds `int`: SQLite would give such a column integer affinity. Other types and malformed
/// declarations return `None`.
pub fn declaration(ty: &str) -> Option<(VectorType, usize)> {
    let (name, size) = ty.trim().strip_suffix(')')?.split_once('(')?;
    let vector_type = match name.trim().to_ascii_lowercase().as_str() {
        "vector" => VectorType::Float32,
        "halfvec" => VectorType::Float16,
        "i8vec" => VectorType::Int8,
        "u8vec" => VectorType::Uint8,
        "bitvec" => VectorType::Bit,
        _ => return None,
    };
    let size = size.trim();
    if !size.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = size.parse().ok()?;
    ((1..=MAX_VECTOR_DIMENSIONS).contains(&n) && vector_type.takes(n)).then_some((vector_type, n))
}

/// A sized vector column created by HumemDB. The BLOB prefix gives the column
/// binary affinity in SQLite and in the analytical copy. A bare vector(N) in
/// an existing SQLite file has no precision constraint.
pub fn stored_declaration(ty: &str) -> Option<(VectorType, usize)> {
    declaration(ty.strip_prefix("BLOB ")?)
}

/// The numbers that a vector column or index holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorType {
    #[default]
    Float32,
    Float16,
    Int8,
    Uint8,
    Bit,
}

impl VectorType {
    pub const ALL: [VectorType; 5] = [
        VectorType::Float32,
        VectorType::Float16,
        VectorType::Int8,
        VectorType::Uint8,
        VectorType::Bit,
    ];

    pub fn name(self) -> &'static str {
        match self {
            VectorType::Float32 => "float32",
            VectorType::Float16 => "float16",
            VectorType::Int8 => "int8",
            VectorType::Uint8 => "uint8",
            VectorType::Bit => "bit",
        }
    }

    /// The type that a statement names, in any case of letters.
    pub fn named(name: &str) -> Option<VectorType> {
        Self::ALL
            .into_iter()
            .find(|t| t.name().eq_ignore_ascii_case(name))
    }

    /// The SQL function that makes a blob of this type.
    pub fn function(self) -> &'static str {
        match self {
            VectorType::Float32 => "vector_from_json",
            VectorType::Float16 => "vector16",
            VectorType::Int8 => "vector_int8",
            VectorType::Uint8 => "vector_uint8",
            VectorType::Bit => "vector_bit",
        }
    }

    /// Whether a vector of this type can have `n` numbers: bits fill whole bytes.
    pub fn takes(self, n: usize) -> bool {
        self != VectorType::Bit || n.is_multiple_of(8)
    }

    /// The last byte of a blob of `int8`, `uint8`, or `bit` with no zero byte before it.
    fn tag(self) -> Option<u8> {
        match self {
            VectorType::Float32 | VectorType::Float16 => None,
            VectorType::Int8 => Some(6),
            VectorType::Uint8 => Some(8),
            VectorType::Bit => Some(10),
        }
    }

    /// The bytes of the numbers of a blob of `int8`, `uint8`, or `bit`, without the tail.
    fn payload(self, b: &[u8]) -> &[u8] {
        match b {
            [numbers @ .., 0, last] if last % 2 == 1 => numbers,
            [numbers @ .., _] => numbers,
            [] => b,
        }
    }

    /// The bytes of a vector of `n` numbers.
    pub fn bytes(self, n: usize) -> usize {
        match self {
            VectorType::Float32 => 4 * n,
            VectorType::Float16 => 2 * n + 1,
            VectorType::Int8 | VectorType::Uint8 => (n + 1) | 1,
            VectorType::Bit => (n.div_ceil(8) + 1) | 1,
        }
    }

    /// The type of the vector `b`; `None` where it is no vector.
    pub fn of(b: &[u8]) -> Option<VectorType> {
        match b {
            [_, ..] if b.len() % 4 == 0 => Some(VectorType::Float32),
            _ if b.len() % 2 == 0 => None,
            [_, .., FLOAT16] => Some(VectorType::Float16),
            // an even count of bytes, then the tag
            [_, .., last] if last % 2 == 0 => {
                Self::ALL.into_iter().find(|t| t.tag() == Some(*last))
            }
            // an odd count, a zero byte, then the tag and 1
            [_, .., 0, last] => Self::ALL.into_iter().find(|t| t.tag() == Some(*last - 1)),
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
            (_, None) => format!("length({column}) > 1 AND length({column}) % 2 = 1"),
        };
        let last = format!("substr({column}, -1)");
        let Some(tag) = self.tag() else {
            return match self {
                VectorType::Float32 => length,
                _ => format!("{length} AND {last} = x'05'"),
            };
        };
        let even = format!("{last} = x'{tag:02x}'");
        let odd = format!(
            "{last} = x'{:02x}' AND substr({column}, -2, 1) = x'00'",
            tag + 1
        );
        // one and two bytes of numbers make blobs of one length, which the tail tells apart
        match n.map(|n| if self == VectorType::Bit { n / 8 } else { n }) {
            Some(bytes) if bytes % 2 == 0 => format!("{length} AND {even}"),
            Some(_) => format!("{length} AND {odd}"),
            None => format!("{length} AND ({even} OR {odd})"),
        }
    }

    /// The numbers as a blob of this type. `int8`, `uint8`, and `bit` take only numbers that they hold as they are.
    /// The numbers are looked at as they are given, before any is narrowed to 32 bits.
    pub fn encode<T: Copy + Into<f64>>(self, v: &[T]) -> Result<Vec<u8>, Unheld> {
        let wide = || v.iter().map(|x| (*x).into());
        let narrow = || wide().map(|x| x as f32).collect::<Vec<f32>>();
        let exact = |low: f64, high: f64| {
            let unheld = wide().find(|x| !(x.fract() == 0.0 && (low..=high).contains(x)));
            unheld.map_or(Ok(()), |x| Err(Unheld::Number(self, x)))
        };
        Ok(match self {
            VectorType::Float32 => float32(&narrow()),
            VectorType::Float16 => float16(&narrow())?,
            VectorType::Int8 => {
                exact(-128.0, 127.0)?;
                self.packed(wide().map(|x| (x as i8) as u8).collect())
            }
            VectorType::Uint8 => {
                exact(0.0, 255.0)?;
                self.packed(wide().map(|x| x as u8).collect())
            }
            VectorType::Bit => {
                exact(0.0, 1.0)?;
                if !self.takes(v.len()) {
                    return Err(Unheld::Bits(v.len()));
                }
                let byte = |bits: &[T]| {
                    let one = |x: &T| u8::from((*x).into() == 1.0);
                    bits.iter().fold(0u8, |b, x| (b << 1) | one(x))
                };
                self.packed(v.chunks(8).map(byte).collect())
            }
        })
    }

    /// The blob of `int8`, `uint8`, or `bit` over the bytes of the numbers, which stay as they are.
    pub fn packed(self, mut numbers: Vec<u8>) -> Vec<u8> {
        let tag = self.tag().expect("int8, uint8, or bit");
        if numbers.len() % 2 == 1 {
            numbers.extend([0, tag + 1]);
        } else {
            numbers.push(tag);
        }
        numbers
    }
}

/// The numbers as a `float32` blob, whatever they are.
pub fn float32(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

/// The numbers as a `float16` blob, each rounded to the nearest that there is, and to the even one of two that are as near.
pub fn float16(v: &[f32]) -> Result<Vec<u8>, Unheld> {
    let mut half = vec![f16::ZERO; v.len()];
    half.convert_from_f32_slice(v);
    if let Some(at) = half.iter().position(|x| !x.is_finite()) {
        return Err(Unheld::Number(VectorType::Float16, v[at].into()));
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
        VectorType::Int8 | VectorType::Uint8 => t.payload(b).len(),
        VectorType::Bit => 8 * t.payload(b).len(),
    })
}

/// The numbers of the vector `b`, of either type, which may be infinite or NaN; `None` where it is no vector.
pub fn decode(b: &[u8]) -> Option<Vec<f32>> {
    let t = VectorType::of(b)?;
    Some(match t {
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
        VectorType::Int8 => t.payload(b).iter().map(|x| f32::from(*x as i8)).collect(),
        VectorType::Uint8 => t.payload(b).iter().map(|x| f32::from(*x)).collect(),
        VectorType::Bit => {
            let bits = |x: &u8| {
                let x = *x;
                (0..8).rev().map(move |i| f32::from((x >> i) & 1))
            };
            t.payload(b).iter().flat_map(bits).collect()
        }
    })
}

/// What a type cannot hold.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Unheld {
    /// A number that the type does not hold.
    Number(VectorType, f64),
    /// A count of bits that does not fill whole bytes.
    Bits(usize),
}

impl fmt::Display for Unheld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Unheld::Bits(n) => write!(
                f,
                "a bit vector has a multiple of 8 numbers, and this one has {n}"
            ),
            Unheld::Number(VectorType::Float16, x) if x.is_finite() => write!(
                f,
                "{x} is too large for a float16 vector, whose largest number is 65504: scale the vector, or use a float32 index"
            ),
            Unheld::Number(VectorType::Int8, x) => write!(
                f,
                "an int8 vector holds whole numbers from -128 to 127, and this one has {x}: nothing is rounded"
            ),
            Unheld::Number(VectorType::Uint8, x) => write!(
                f,
                "a uint8 vector holds whole numbers from 0 to 255, and this one has {x}: nothing is rounded"
            ),
            Unheld::Number(VectorType::Bit, x) => write!(
                f,
                "a bit vector holds 0 and 1, and this one has {x}: nothing is rounded"
            ),
            Unheld::Number(t, x) => write!(
                f,
                "a {} vector holds finite numbers, and this one has {x}",
                t.name()
            ),
        }
    }
}

impl std::error::Error for Unheld {}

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
        assert_eq!(VectorType::named("int4"), None);
    }

    #[test]
    fn int8_uint8_and_bit_vectors_keep_the_bytes_of_their_numbers() {
        use VectorType::{Bit, Int8, Uint8};
        for (t, numbers, blob) in [
            (Int8, vec![-128.0, 127.0], vec![0x80, 0x7f, 6]),
            (Int8, vec![-1.0], vec![0xff, 0, 7]),
            (Uint8, vec![0.0, 255.0], vec![0, 255, 8]),
            (Uint8, vec![1.0, 2.0, 3.0], vec![1, 2, 3, 0, 9]),
            (
                Bit,
                [[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0], [0.0; 8]].concat(),
                vec![0x81, 0, 10],
            ),
            (Bit, vec![1.0; 8], vec![0xff, 0, 11]),
        ] {
            assert_eq!(t.encode(&numbers).unwrap(), blob);
            assert_eq!(blob.len(), t.bytes(numbers.len()));
            assert_eq!(VectorType::of(&blob), Some(t));
            assert_eq!(dimensions(&blob), Some(numbers.len()));
            assert_eq!(decode(&blob).unwrap(), numbers);
        }
        // every length, and numbers that look like a tail
        for t in [Int8, Uint8] {
            for n in 1..20 {
                for x in [0.0, 5.0, 6.0, 7.0, 9.0, 11.0] {
                    let v = vec![x; n];
                    assert_eq!(decode(&t.encode(&v).unwrap()).unwrap(), v, "{t:?} {n} {x}");
                }
            }
        }
        for (t, x) in [
            (Int8, 128.0),
            (Int8, 0.5),
            (Int8, f32::NAN),
            (Uint8, -1.0),
            (Bit, 2.0),
        ] {
            assert!(t.encode(&[x; 8]).is_err(), "{t:?} {x}");
        }
        // a number that is whole only once it is narrowed
        for t in [Int8, Uint8, Bit] {
            assert!(t.encode(&[1.000_000_001_f64; 8]).is_err(), "{t:?}");
        }
        assert_eq!(Bit.encode(&[1.0; 9]), Err(Unheld::Bits(9)));
        assert_eq!(declaration("bitvec(16)"), Some((Bit, 16)));
        assert_eq!(declaration("bitvec(12)"), None);
    }
}
