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
//! | `sq8`, `sq4`, `sq2` | `n`, `n / 2`, or `n / 4` bytes of codes, the first in the highest bits; the two ends of the vector's range as float32, little-endian; then the tail |
//!
//! The codes of `sq8`, `sq4`, and `sq2` are scalar quantization with a range for each vector: a code of `w` bits is
//! `round((x - low) / (high - low) * (2^w - 1))`. `low` and `high` read back exactly, so that what is read back is stored as the
//! same bytes. In `sq8` they are the smallest and the largest number of the vector. In `sq4` and `sq2` they are chosen for each
//! vector to lower the squared error, as in optimized scalar quantization: a number outside the range takes the code of the end.
//! The search of `sq2` does not start from the smallest and the largest number (see `fitted`).
//!
//! The tail makes the length odd: one byte where the numbers take an even count of bytes, else a zero byte and one byte. The last
//! byte is 6 or 7 for `int8`, 8 or 9 for `uint8`, 10 or 11 for `bit`, 12 or 13 for `sq8`, 14 or 15 for `sq4`, and 16 or 17 for `sq2`
//! (the second of each after a zero byte).
//!
//! The form of `float16` is libSQL's. A blob of float32 has an even length and the others an odd one, and their last bytes differ,
//! so no blob can be read as another type.
//!
//! `docs/vector-formats.md` specifies these bytes and how they are written, for other programs, and `golden/vectors.json` holds
//! examples of them. A change here is a change there.

use std::fmt;
use std::ops::RangeInclusive;

use half::f16;
use half::slice::HalfFloatSliceExt;

/// The last byte of a `float16` vector.
const FLOAT16: u8 = 5;

/// What a blob that is no vector is told.
pub const FORMS: &str = "a vector blob is 4 bytes for each number (float32), 2 bytes for each number and one last byte 5 (float16), or what vector_int8(), vector_uint8(), vector_bit(), vector_sq8(), vector_sq4(), or vector_sq2() returns";

/// The bytes of the two ends of the range of an `sq8`, `sq4`, or `sq2` vector.
const RANGE: usize = 8;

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

/// Read a SQL column declaration `vector(N)`, `halfvec(N)`, `i8vec(N)`, `u8vec(N)`, `bitvec(N)`, `sq8vec(N)`, `sq4vec(N)`, or
/// `sq2vec(N)`, case-insensitively. Only decimal dimensions in 1..=4096 are valid, for `bitvec` a multiple of 8, for `sq2vec`
/// a multiple of 4, and for `sq4vec` an even one.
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
        "sq8vec" => VectorType::Sq8,
        "sq4vec" => VectorType::Sq4,
        "sq2vec" => VectorType::Sq2,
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
    Sq8,
    Sq4,
    Sq2,
}

impl VectorType {
    pub const ALL: [VectorType; 8] = [
        VectorType::Float32,
        VectorType::Float16,
        VectorType::Int8,
        VectorType::Uint8,
        VectorType::Bit,
        VectorType::Sq8,
        VectorType::Sq4,
        VectorType::Sq2,
    ];

    pub fn name(self) -> &'static str {
        match self {
            VectorType::Float32 => "float32",
            VectorType::Float16 => "float16",
            VectorType::Int8 => "int8",
            VectorType::Uint8 => "uint8",
            VectorType::Bit => "bit",
            VectorType::Sq8 => "sq8",
            VectorType::Sq4 => "sq4",
            VectorType::Sq2 => "sq2",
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
            VectorType::Sq8 => "vector_sq8",
            VectorType::Sq4 => "vector_sq4",
            VectorType::Sq2 => "vector_sq2",
        }
    }

    /// Whether a vector of this type can have `n` numbers: numbers of less than 8 bits fill whole bytes.
    pub fn takes(self, n: usize) -> bool {
        n.is_multiple_of(self.per_byte())
    }

    /// The count of numbers in one byte; 1 for a type of 8 bits or more.
    pub fn per_byte(self) -> usize {
        match self {
            VectorType::Bit => 8,
            VectorType::Sq2 => 4,
            VectorType::Sq4 => 2,
            _ => 1,
        }
    }

    /// The bits of a code of `sq8`, `sq4`, or `sq2`; `None` for the other types.
    pub fn code_bits(self) -> Option<u32> {
        match self {
            VectorType::Sq8 => Some(8),
            VectorType::Sq4 => Some(4),
            VectorType::Sq2 => Some(2),
            _ => None,
        }
    }

    /// The last byte of a blob with a tail and no zero byte before it.
    fn tag(self) -> Option<u8> {
        match self {
            VectorType::Float32 | VectorType::Float16 => None,
            VectorType::Int8 => Some(6),
            VectorType::Uint8 => Some(8),
            VectorType::Bit => Some(10),
            VectorType::Sq8 => Some(12),
            VectorType::Sq4 => Some(14),
            VectorType::Sq2 => Some(16),
        }
    }

    /// The bytes of a blob of a type with a tail, without the tail.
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
            VectorType::Sq8 | VectorType::Sq4 | VectorType::Sq2 => {
                (n.div_ceil(self.per_byte()) + RANGE + 1) | 1
            }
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
        // codes come with their range, and at least one byte of them
        .filter(|t| t.code_bits().is_none() || t.holds_codes(t.payload(b)))
    }

    /// Whether the payload of `sq8`, `sq4`, or `sq2` is codes and a range as `encode` writes them: two finite numbers, the
    /// smaller first, and a code for each of the two (only codes of 0 where they are one number). With anything else, what is
    /// read back could be stored as other numbers.
    fn holds_codes(self, payload: &[u8]) -> bool {
        let Some(w) = self.code_bits() else {
            return false;
        };
        let Some((codes, [a, b, c, d, e, f, g, h])) = payload.split_last_chunk::<RANGE>() else {
            return false;
        };
        let low = f32::from_le_bytes([*a, *b, *c, *d]);
        let high = f32::from_le_bytes([*e, *f, *g, *h]);
        let top = u8::MAX >> (8 - w);
        let each = || {
            let in_byte = |&byte: &u8| (0..8).step_by(w as usize).map(move |at| (byte >> at) & top);
            codes.iter().flat_map(in_byte)
        };
        let has = |code: u8| each().any(|c| c == code);
        let ends = if low == high {
            codes.iter().all(|byte| *byte == 0)
        } else {
            low < high && has(0) && has(top)
        };
        // `encode` writes no -0
        let negative_zero = [low, high].map(f32::to_bits).contains(&(-0.0f32).to_bits());
        if codes.is_empty() || !low.is_finite() || !high.is_finite() || negative_zero || !ends {
            return false;
        }
        // Where a step is not well over the gap between float32 numbers, several codes stand for one number, and only the one
        // that `encode` writes for it keeps its bytes.
        let top = u32::from(top);
        let close = close(low, high, top);
        let written = |code: u8| step(number_of(code.into(), low, high, top), low, high, top).0;
        // looked at in place: this runs before the size of a blob is checked
        !close || each().all(|code| written(code) == code)
    }

    /// The SQL condition that the blob `column` is a vector of this type, of `n` numbers where that is known: what [`VectorType::of`]
    /// tells of its bytes.
    pub fn sql(self, column: &str, n: Option<usize>) -> String {
        let length = match (self, n) {
            (_, Some(n)) => format!("length({column}) = {}", self.bytes(n)),
            (VectorType::Float32, None) => {
                format!("length({column}) > 0 AND length({column}) % 4 = 0")
            }
            // codes come with their range
            (t, None) if t.code_bits().is_some() => {
                format!(
                    "length({column}) > {} AND length({column}) % 2 = 1",
                    RANGE + 1
                )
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
        // the range of `sq8`, `sq4`, and `sq2` is an even count of bytes, which changes nothing here
        match n.map(|n| n / self.per_byte()) {
            Some(bytes) if bytes % 2 == 0 => format!("{length} AND {even}"),
            Some(_) => format!("{length} AND {odd}"),
            None => format!("{length} AND ({even} OR {odd})"),
        }
    }

    /// The numbers as a blob of this type. `int8`, `uint8`, and `bit` take only numbers that they hold as they are; `sq8`,
    /// `sq4`, and `sq2` round each finite number to a code.
    /// The numbers are looked at as they are given, before any is narrowed to 32 bits. An empty list is no vector of any type.
    pub fn encode<T: Copy + Into<f64>>(self, v: &[T]) -> Result<Vec<u8>, Unheld> {
        let wide = || v.iter().map(|x| (*x).into());
        let narrow = || wide().map(|x| x as f32).collect::<Vec<f32>>();
        let exact = |low: f64, high: f64| {
            let unheld = wide().find(|x| !(x.fract() == 0.0 && (low..=high).contains(x)));
            unheld.map_or(Ok(()), |x| Err(Unheld::Number(self, x)))
        };
        if v.is_empty() {
            return Err(match self.code_bits() {
                Some(_) => Unheld::Codes(self, 0),
                None => Unheld::Empty,
            });
        }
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
            VectorType::Sq8 | VectorType::Sq4 | VectorType::Sq2 => {
                if !self.takes(v.len()) {
                    return Err(Unheld::Codes(self, v.len()));
                }
                self.quantized(&narrow())?
            }
        })
    }

    /// The blob of `sq8`, `sq4`, or `sq2` of these numbers, whose count fills whole bytes.
    fn quantized(self, v: &[f32]) -> Result<Vec<u8>, Unheld> {
        if let Some(x) = v.iter().find(|x| !x.is_finite()) {
            return Err(Unheld::Number(self, (*x).into()));
        }
        let w = self.code_bits().expect("sq8, sq4, or sq2");
        let top = (1u32 << w) - 1;
        let (min, max) = ends(v);
        // A fitted range gains nothing in recall at 8 bits. Nothing is left to gain where the whole range loses nothing, as with
        // numbers that were read back, which keep their bytes this way; other numbers fail this at one of the first of them.
        if w == 8 || v.iter().all(|x| step(*x, min, max, top).1 == *x) {
            return Ok(self.scaled(v));
        }
        let Some(Fitted { low, high, clear }) = fitted(v, min, max, top) else {
            return Ok(self.scaled(v));
        };
        let codes: Vec<u8> = v.iter().map(|x| step(*x, low, high, top).0).collect();
        let stands = |code: &u8| number_of((*code).into(), low, high, top);
        // Codes that reach both ends of a range that is not close are what reading back and writing gives again. Their error is
        // looked at where the search leaves a doubt that it is less than that of the whole range.
        if !close(low, high, top) && codes.contains(&0) && codes.contains(&(top as u8)) {
            let better = clear || {
                let fitted = codes.iter().map(stands);
                let whole = v.iter().map(|x| step(*x, min, max, top).1);
                squared_error(v, fitted) < squared_error(v, whole)
            };
            return Ok(if better {
                self.ranged(&codes, low, high)
            } else {
                self.scaled(v)
            });
        }
        // Else the numbers that the codes stand for, over their own whole range, where that loses less than the whole range of `v`.
        let near = self.scaled(&codes.iter().map(stands).collect::<Vec<f32>>());
        let whole = self.scaled(v);
        let error = |blob: &[u8]| squared_error(v, self.dequantized(self.payload(blob)));
        Ok(if error(&near) < error(&whole) {
            near
        } else {
            whole
        })
    }

    /// The blob of these finite numbers, with codes over the range from the smallest to the largest.
    fn scaled(self, v: &[f32]) -> Vec<u8> {
        let w = self.code_bits().expect("sq8, sq4, or sq2");
        let top = (1u32 << w) - 1;
        let (low, high) = ends(v);
        let codes: Vec<u8> = v.iter().map(|x| step(*x, low, high, top).0).collect();
        self.ranged(&codes, low, high)
    }

    /// The blob of these codes, one in each byte of `codes`, over the range from `low` to `high`.
    fn ranged(self, codes: &[u8], low: f32, high: f32) -> Vec<u8> {
        let w = self.code_bits().expect("sq8, sq4, or sq2");
        // 8 bits fill the byte at once
        let byte = |codes: &[u8]| {
            let push = |b: u8, code: &u8| b.checked_shl(w).unwrap_or(0) | code;
            codes.iter().fold(0u8, push)
        };
        let mut out = Vec::with_capacity(self.bytes(codes.len()));
        out.extend(codes.chunks(self.per_byte()).map(byte));
        out.extend(low.to_le_bytes());
        out.extend(high.to_le_bytes());
        self.packed(out)
    }

    /// The numbers that the codes and the range in `payload` stand for.
    fn dequantized(self, payload: &[u8]) -> Vec<f32> {
        let w = self.code_bits().expect("sq8, sq4, or sq2");
        let top = (1u32 << w) - 1;
        let (codes, [a, b, c, d, e, f, g, h]) = payload
            .split_last_chunk::<RANGE>()
            .expect("codes and a range");
        let low = f32::from_le_bytes([*a, *b, *c, *d]);
        let high = f32::from_le_bytes([*e, *f, *g, *h]);
        // every search that compares rows reads them here: the number of each code is worked out once
        let mut table = [0.0f32; 256];
        for (code, x) in (0..=top).zip(&mut table) {
            *x = number_of(code, low, high, top);
        }
        let number = |code: u8| table[usize::from(code)];
        let mut numbers = Vec::with_capacity(codes.len() * self.per_byte());
        match w {
            8 => numbers.extend(codes.iter().map(|b| number(*b))),
            4 => {
                for b in codes {
                    numbers.extend_from_slice(&[b >> 4, b & 15].map(number));
                }
            }
            _ => {
                for b in codes {
                    let four = [b >> 6, (b >> 4) & 3, (b >> 2) & 3, b & 3];
                    numbers.extend_from_slice(&four.map(number));
                }
            }
        }
        numbers
    }

    /// The blob of a type with a tail over the bytes of the numbers, which stay as they are.
    pub fn packed(self, mut numbers: Vec<u8>) -> Vec<u8> {
        let tag = self.tag().expect("a type with a tail");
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

/// The bits of a float vector as a `bit` blob, as SQL's `binary_quantize` gives them: each number is rounded to float32, and its
/// bit is 1 where that is above zero. A number that is not finite as a float32 is refused.
pub fn binary_quantize<T: Copy + Into<f64>>(v: &[T]) -> Result<Vec<u8>, Unheld> {
    let bit = |x: &T| {
        let wide: f64 = (*x).into();
        let x = wide as f32;
        if !x.is_finite() {
            return Err(Unheld::Number(VectorType::Float32, wide));
        }
        Ok(u8::from(x > 0.0))
    };
    let bits: Vec<u8> = v.iter().map(bit).collect::<Result<_, _>>()?;
    VectorType::Bit.encode(&bits)
}

/// The count of numbers of the vector `b`; `None` where it is no vector.
pub fn dimensions(b: &[u8]) -> Option<usize> {
    VectorType::of(b).map(|t| match t {
        VectorType::Float32 => b.len() / 4,
        VectorType::Float16 => b.len() / 2,
        VectorType::Int8 | VectorType::Uint8 => t.payload(b).len(),
        VectorType::Bit => 8 * t.payload(b).len(),
        VectorType::Sq8 | VectorType::Sq4 | VectorType::Sq2 => {
            t.per_byte() * (t.payload(b).len() - RANGE)
        }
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
        VectorType::Sq8 | VectorType::Sq4 | VectorType::Sq2 => t.dequantized(t.payload(b)),
    })
}

/// The number that a code from 0 to `top` stands for; the ends read back exactly.
fn number_of(code: u32, low: f32, high: f32, top: u32) -> f32 {
    if code == top {
        return high;
    }
    let step = (f64::from(high) - f64::from(low)) / f64::from(top);
    (f64::from(low) + f64::from(code) * step) as f32
}

/// The code of the step from `low` to `high` that is nearest to `x`, and the number it stands for.
fn step(x: f32, low: f32, high: f32, top: u32) -> (u8, f32) {
    let width = f64::from(high) - f64::from(low);
    let code = if width > 0.0 {
        // the cast takes a number outside the range to 0 or 255
        (((f64::from(x) - f64::from(low)) / width * f64::from(top)).round() as u8).min(top as u8)
    } else {
        0
    };
    (code, number_of(code.into(), low, high, top))
}

fn squared_error(a: &[f32], b: impl IntoIterator<Item = f32>) -> f64 {
    let square = |(x, y): (&f32, f32)| (f64::from(*x) - f64::from(y)).powi(2);
    a.iter().zip(b).map(square).sum()
}

/// Whether a step of the range is not well over the gap between float32 numbers, so that several codes can stand for one number.
fn close(low: f32, high: f32, top: u32) -> bool {
    let far = low.abs().max(high.abs());
    (f64::from(high) - f64::from(low)) / f64::from(top) < 2.0 * f64::from(far.next_up() - far)
}

/// The smallest and the largest of the numbers, and 0 for -0, which is what a code of 0 reads back as.
fn ends(v: &[f32]) -> (f32, f32) {
    let low = v.iter().copied().reduce(f32::min).unwrap_or_default();
    let high = v.iter().copied().reduce(f32::max).unwrap_or_default();
    (low + 0.0, high + 0.0)
}

/// A range that the search has found.
struct Fitted {
    low: f32,
    high: f32,
    /// whether its squared error is less than that of the whole range for certain, and not only by what the histogram and
    /// float64 arithmetic say, which know nothing of the rounding of the numbers of the codes to float32
    clear: bool,
}

/// The most numbers that the search looks at one by one. Of more, it looks at a histogram, which says little of few.
const FEW: usize = 64;

/// A range for `v`, whose ends are `min` and `max` and differ, with codes up to `top` that may have less squared error than
/// those of the whole range: from a start, round each number to a code, then fit the range to the codes by least squares, and
/// again. `None` where nothing is found to be better than the whole range.
///
/// A narrower start leaves out a share of the numbers at each end. `sq4` searches from the whole range and from the range
/// without 1% at each end. `sq2` searches only from the range without 2% at each end, and takes the whole range only as the
/// error to beat (and as the start where 2% of the numbers is less than half a number, up to 25 of them). The least squared
/// error alone is a poor guide there: where a few dimensions are large in every vector of a model, the search from the whole
/// range can put the high end at another height in each vector, and that height then decides the ranking (#1405).
///
/// Where there are more than [`FEW`] numbers, the rounds look at a histogram of them, so that a round costs one look-up for
/// each code: a bin takes one code as a whole.
fn fitted(v: &[f32], min: f32, max: f32, top: u32) -> Option<Fitted> {
    let min = f64::from(min);
    let width = f64::from(max) - min;
    let n = v.len() as f64;
    let last = v.len() - 1;
    // the count of numbers that the narrower range leaves out at each end
    let share = if top == 3 { 0.02 } else { 0.01 };
    let narrow = (last as f64 * share).round() as usize;
    // the search is over the numbers moved to 0..=1
    let moved = |x: &f32| (f64::from(*x) - min) / width;
    let found = if v.len() <= FEW {
        let unit: Vec<f32> = v.iter().map(|x| moved(x) as f32).collect();
        let sum: f32 = unit.iter().sum();
        let mut sorted = unit.clone();
        let mut nth = |k: usize| f64::from(*sorted.select_nth_unstable_by(k, f32::total_cmp).1);
        let narrower = (narrow > 0).then(|| (nth(narrow), nth(last - narrow)));
        search(n, f64::from(sum), top, narrower, |low, high| {
            let sums = sums(&unit, low as f32, high as f32, top as f32).map(f64::from);
            // sums in float32: a thousandth and a little for each number covers what they round
            (sums, 1e-3 * sums[0] + 1e-10 * n)
        })
    } else {
        let bins = v.len().next_power_of_two().clamp(256, 1024);
        // at `i`: the count and the sum of the numbers in the bins before bin `i`
        let mut before = vec![(0u32, 0.0f64); bins + 1];
        let mut squares = 0.0;
        for x in v {
            let unit = moved(x);
            let bin = &mut before[((unit * bins as f64) as usize).min(bins - 1) + 1];
            bin.0 += 1;
            bin.1 += unit;
            squares += unit * unit;
        }
        for i in 1..=bins {
            before[i].0 += before[i - 1].0;
            before[i].1 += before[i - 1].1;
        }
        // the number that has `k` numbers before it in order, placed inside its bin
        let nth = |k: usize| {
            let i = before.partition_point(|(count, _)| *count as usize <= k);
            let (first, end) = (before[i - 1].0, before[i].0);
            let inside = (k as f64 - f64::from(first) + 0.5) / f64::from(end - first);
            ((i - 1) as f64 + inside) / bins as f64
        };
        let narrower = (narrow > 0).then(|| (nth(narrow), nth(last - narrow)));
        search(n, before[bins].1, top, narrower, |low, high| {
            let size = (high - low) / f64::from(top);
            let [mut error, mut codes, mut code_squares, mut products] = [squares, 0.0, 0.0, 0.0];
            let (mut count, mut total, mut doubtful) = (0, 0.0, 0);
            for code in 0..=top {
                // the bin edge nearest to halfway to the next code; the last code takes the rest
                let halfway = low + (f64::from(code) + 0.5) * size;
                let end = if code == top {
                    bins
                } else {
                    let bin = ((halfway * bins as f64) as usize).min(bins - 1);
                    doubtful += before[bin + 1].0 - before[bin].0;
                    ((halfway * bins as f64 + 0.5) as usize).min(bins)
                };
                let (here, s) = (f64::from(before[end].0 - count), before[end].1 - total);
                (count, total) = before[end];
                let code = f64::from(code);
                let number = low + code * size;
                error += number * (number * here - 2.0 * s);
                codes += code * here;
                code_squares += code * code * here;
                products += code * s;
            }
            (
                [error, codes, code_squares, products],
                f64::from(doubtful) * size / bins as f64,
            )
        })
    };
    let (best, least, whole) = found;
    let back = |x: f64| (min + x * width).clamp(f32::MIN.into(), f32::MAX.into()) as f32;
    (best != (0.0, 1.0)).then(|| {
        // The rounding moves a number by at most a gap between float32 numbers at the ends, and so the square root of a sum of
        // squared errors by that times the root of the count: 4 of them cover both ranges and their ends. The sums of the
        // histogram themselves are good to far less than 1e-12 for each number, and those in float32 to what `over` counts.
        let far = min.abs().max((min + width).abs()) as f32;
        let rounding = 4.0 * f64::from(far.next_up() - far) / width * n.sqrt();
        let noise = 1e-12 * n;
        Fitted {
            low: back(best.0) + 0.0,
            high: back(best.1) + 0.0,
            clear: (least + noise).max(0.0).sqrt() + rounding < (whole - noise).max(0.0).sqrt(),
        }
    })
}

/// The rounds of [`fitted`], over `n` numbers in 0..=1 that add up to `sum`, from the whole range and from `narrower`, and of
/// 2 bits from `narrower` alone where there is one. `sums`
/// gives, for the codes of the steps from `low` to `high`, the squared error and the sums of the codes, of their squares, and
/// of their products with the numbers, and by how much the error can be over the true one. Returns the best range found, its
/// error, and the least error that the whole range can have.
fn search(
    n: f64,
    sum: f64,
    top: u32,
    narrower: Option<(f64, f64)>,
    sums: impl Fn(f64, f64) -> ([f64; 4], f64),
) -> ((f64, f64), f64, f64) {
    let (mut least, mut best) = (f64::INFINITY, (0.0, 1.0));
    // the least error that the whole range can have
    let mut whole = None;
    let from_whole = top != 3 || narrower.is_none();
    if !from_whole {
        let ([error, ..], over) = sums(0.0, 1.0);
        (least, whole) = (error, Some(error - over));
    }
    let starts = [from_whole.then_some((0.0, 1.0)), narrower];
    for (mut low, mut high) in starts.into_iter().flatten() {
        let mut previous = f64::INFINITY;
        for _ in 0..6 {
            let ([error, codes, code_squares, products], over) = sums(low, high);
            whole.get_or_insert(error - over);
            if error < least {
                (least, best) = (error, (low, high));
            }
            let spread = code_squares - codes * codes / n;
            // stop where a further round gains less than a thousandth
            if error >= previous * 0.999 || spread <= 0.0 {
                break;
            }
            previous = error;
            let size = ((products - codes * sum / n) / spread).max(0.0);
            low = (sum - size * codes) / n;
            high = low + size * f64::from(top);
        }
    }
    (best, least, whole.unwrap_or_default())
}

/// For the codes up to `top` of the steps from `low` to `high` that are nearest to each number: the squared error, and the
/// sums of the codes, of their squares, and of their products with the numbers.
fn sums(v: &[f32], low: f32, high: f32, top: f32) -> [f32; 4] {
    // 8 sums side by side, which the compiler turns into vector instructions
    const LANES: usize = 8;
    // adding and taking off 2^23 rounds a number from 0 to `top` to a whole one
    const ROUND: f32 = 8_388_608.0;
    let size = (high - low) / top;
    let per = if size > 0.0 { size.recip() } else { 0.0 };
    let mut sums = [[0.0f32; LANES]; 4];
    let mut add = |numbers: &[f32; LANES]| {
        for (i, x) in numbers.iter().enumerate() {
            let code = (((x - low) * per).max(0.0).min(top) + ROUND) - ROUND;
            let off = x - low - code * size;
            sums[0][i] += off * off;
            sums[1][i] += code;
            sums[2][i] += code * code;
            sums[3][i] += code * x;
        }
    };
    let (whole, rest) = v.as_chunks::<LANES>();
    whole.iter().for_each(&mut add);
    // the last numbers, filled up with `low`, whose code is 0 and which is off by nothing
    if !rest.is_empty() {
        let mut filled = [low; LANES];
        filled[..rest.len()].copy_from_slice(rest);
        add(&filled);
    }
    sums.map(|lanes| lanes.iter().sum())
}

/// What a type cannot hold.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Unheld {
    /// A number that the type does not hold.
    Number(VectorType, f64),
    /// A list of no numbers, for a type without codes.
    Empty,
    /// A count of bits that does not fill whole bytes.
    Bits(usize),
    /// A count of numbers of `sq8`, `sq4`, or `sq2` that is 0 or does not fill whole bytes.
    Codes(VectorType, usize),
}

impl fmt::Display for Unheld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Unheld::Empty => write!(f, "a vector has at least one number"),
            Unheld::Bits(n) => write!(
                f,
                "a bit vector has a multiple of 8 numbers, and this one has {n}"
            ),
            Unheld::Codes(t, n) => write!(
                f,
                "a {} vector has a multiple of {} numbers, and this one has {n}",
                t.name(),
                t.per_byte()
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

    #[test]
    fn sq_vectors_hold_codes_and_the_range_of_each_vector() {
        use VectorType::{Sq2, Sq4, Sq8};
        let range = |low: f32, high: f32| [low.to_le_bytes(), high.to_le_bytes()].concat();
        for (t, numbers, codes, tail) in [
            (Sq8, vec![-1.0, 1.0], vec![0x00, 0xff], vec![12]),
            (Sq4, vec![0.0, 15.0, 3.0, 5.0], vec![0x0f, 0x35], vec![14]),
            (Sq2, vec![0.0, 1.0, 2.0, 3.0], vec![0x1b], vec![0, 17]),
        ] {
            let (low, high) = (
                numbers.iter().copied().fold(f32::MAX, f32::min),
                numbers.iter().copied().fold(f32::MIN, f32::max),
            );
            let blob = [codes, range(low, high), tail].concat();
            assert_eq!(t.encode(&numbers).unwrap(), blob);
            assert_eq!(blob.len(), t.bytes(numbers.len()));
            assert_eq!(VectorType::of(&blob), Some(t));
            assert_eq!(dimensions(&blob), Some(numbers.len()));
            assert_eq!(decode(&blob).unwrap(), numbers);
        }
        // what is read back is stored as the same bytes, whatever the numbers are
        let mut state = 1u32;
        let mut next = move || {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 8) as f32 / (1u32 << 24) as f32
        };
        for t in [Sq8, Sq4, Sq2] {
            for n in [4, 8, 12, 64] {
                for (shift, scale) in [
                    (-0.5, 1.0),
                    (0.0, 1e-3),
                    (1000.0, 1.0),
                    (-0.5, 1e30),
                    (0.0, 0.0),
                ] {
                    let v: Vec<f32> = (0..n).map(|_| (next() + shift) * scale).collect();
                    let blob = t.encode(&v).unwrap();
                    assert_eq!(
                        (VectorType::of(&blob), blob.len()),
                        (Some(t), t.bytes(n)),
                        "{t:?} {n}"
                    );
                    let back = decode(&blob).unwrap();
                    assert_eq!(back.len(), n);
                    assert_eq!(t.encode(&back).unwrap(), blob, "{t:?} {v:?}");
                }
            }
            // numbers at the ends of float32, and -0
            for v in [
                [f32::MIN, f32::MAX, 0.0, 1.0],
                [-1e30, 1e-30, 0.0, -0.0],
                [-0.0, -0.0, 0.0, 0.0],
            ] {
                let blob = t.encode(&v).unwrap();
                let back = decode(&blob).unwrap();
                assert!(back.iter().all(|x| x.is_finite()), "{back:?}");
                assert_eq!(t.encode(&back).unwrap(), blob, "{t:?} {v:?}");
            }
            for x in [f64::NAN, f64::INFINITY, 1e39] {
                assert!(t.encode(&[x; 4]).is_err(), "{t:?} {x}");
            }
        }
        // sq4 and sq2 choose a range that loses less than the whole one where numbers have tails; sq8 keeps the whole range
        for t in [Sq2, Sq4, Sq8] {
            let v: Vec<f32> = (0..256)
                .map(|_| next() + next() + next() + next())
                .collect();
            let blob = t.encode(&v).unwrap();
            let back = decode(&blob).unwrap();
            let whole = decode(&t.scaled(&v)).unwrap();
            if t == Sq8 {
                assert_eq!(back, whole);
            } else {
                assert!(
                    squared_error(&v, back.iter().copied())
                        < squared_error(&v, whole.iter().copied()),
                    "{t:?}"
                );
            }
            assert_eq!(t.encode(&back).unwrap(), blob, "{t:?}");
        }
        // of 2 bits, a few numbers that are large in every vector of a model are cut off at much the same height in each, and
        // not kept in some vectors and cut in others (#1405)
        for _ in 0..200 {
            let mut v: Vec<f32> = (0..768)
                .map(|_| (next() + next() + next() + next() - 2.0) * 0.5)
                .collect();
            [v[5], v[100], v[700]] = [5.1, 4.4, 4.2];
            let back = decode(&Sq2.encode(&v).unwrap()).unwrap();
            let high = back.iter().copied().fold(f32::MIN, f32::max);
            assert!(high < 1.5, "{high}");
        }
        // many numbers just by the middle between two codes, which the histogram of the search may put on the wrong side: what
        // is chosen still loses no more than the whole range
        let tied = [&[0.0f32, 1.0][..], &[0.535; 53], &[0.234; 3], &[0.320; 8]].concat();
        let back = decode(&Sq4.encode(&tied).unwrap()).unwrap();
        let whole = decode(&Sq4.scaled(&tied)).unwrap();
        assert!(
            squared_error(&tied, back.iter().copied())
                <= squared_error(&tied, whole.iter().copied())
        );
        // numbers so close to one another that rounding a fitted range to float32 loses more than the range gains
        let close_by = [0, 5816, 1940, 5815].map(|gaps| f32::from_bits(1.0f32.to_bits() + gaps));
        let back = decode(&Sq2.encode(&close_by).unwrap()).unwrap();
        let whole = decode(&Sq2.scaled(&close_by)).unwrap();
        assert!(
            squared_error(&close_by, back.iter().copied())
                <= squared_error(&close_by, whole.iter().copied())
        );
        // skewed numbers, and ranges of a few float32 steps, where several codes stand for one number
        for t in [Sq4, Sq2] {
            for i in 0..2000 {
                let spread = [1u32, 2, 3, 5, 16, 40, 1000][i % 7];
                let base = [1.0f32, -1.0, 1000.0, 1.999_999_6][i / 7 % 4];
                let narrow: Vec<f32> = (0..16)
                    .map(|_| {
                        f32::from_bits(base.to_bits() + (next() * next() * spread as f32) as u32)
                    })
                    .collect();
                let skewed: Vec<f32> = (0..16).map(|_| next().powi(8) - 0.01).collect();
                for v in [narrow, skewed] {
                    let blob = t.encode(&v).unwrap();
                    assert_eq!(VectorType::of(&blob), Some(t), "{t:?} {v:?}");
                    let back = decode(&blob).unwrap();
                    assert_eq!(t.encode(&back).unwrap(), blob, "{t:?} {v:?}");
                }
            }
        }
        assert_eq!(Sq4.encode(&[1.0; 3]), Err(Unheld::Codes(Sq4, 3)));
        assert_eq!(Sq2.encode(&[1.0; 6]), Err(Unheld::Codes(Sq2, 6)));
        assert_eq!(declaration("sq8vec(3)"), Some((Sq8, 3)));
        assert_eq!(declaration("sq4vec(3)"), None);
        assert_eq!(declaration("sq2vec(6)"), None);
        // a range and no codes is no vector
        assert_eq!(VectorType::of(&[0, 0, 0, 0, 0, 0, 0, 0, 12]), None);
        // nor are codes with a range that is none, whatever numbers they would read as
        for (low, high) in [
            (f32::NAN, 1.0),
            (0.0, f32::INFINITY),
            (f32::NEG_INFINITY, 0.0),
            (1.0, 0.0),
        ] {
            let blob = [vec![0xff, 0xff], range(low, high), vec![12]].concat();
            assert_eq!(VectorType::of(&blob), None, "{low} {high}");
        }
        // two codes that stand for one number, of which only the one that is written for it is taken
        let low = 1.0f32;
        let high = low.next_up();
        let blob = [vec![0x01, 0xff], range(low, high), vec![14]].concat();
        assert_eq!(VectorType::of(&blob), None);
        let blob = Sq4.encode(&[low, low, high, high]).unwrap();
        assert_eq!(VectorType::of(&blob), Some(Sq4));
        // a -0 for an end, which would be written as 0
        for high in [f32::from_bits(1), 1.0] {
            let blob = [vec![0x0f, 0x0f], range(-0.0, high), vec![14]].concat();
            assert_eq!(VectorType::of(&blob), None, "{high}");
        }
        // codes that never reach an end of their range, and codes of one number that are not 0
        for (codes, low, high) in [(0x18, 0.0, 3.0), (0x1b, 1.0, 1.0)] {
            let blob = [vec![codes], range(low, high), vec![0, 17]].concat();
            assert_eq!(VectorType::of(&blob), None, "{codes:x} {low} {high}");
        }
        assert_eq!(Sq8.encode(&[] as &[f32]), Err(Unheld::Codes(Sq8, 0)));
    }
}
