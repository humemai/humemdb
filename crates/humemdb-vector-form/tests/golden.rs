//! The golden vectors of `docs/vector-formats.md`, for other programs that write and read these blobs. `golden/vectors.json`
//! holds what this crate gives; this test fails where the two differ. To write the file again after a change:
//!
//! ```text
//! HUMEMDB_GOLDEN=write cargo test -p humemdb-vector-form --test golden
//! ```

use humemdb_vector_form::{VectorType, binary_quantize, decode};
use serde_json::{Value, json};

const PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/golden/vectors.json");

/// Numbers from -1 to 1 with three decimals, the same on every run.
struct Random(u32);

impl Random {
    fn next(&mut self) -> f64 {
        self.0 = self.0.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        f64::from((self.0 >> 8) % 2001) / 1000.0 - 1.0
    }

    /// Of `n` numbers, mostly near 0: each the sum of four.
    fn bell(&mut self, n: usize) -> Vec<f64> {
        let mut one = || (0..4).map(|_| self.next()).sum::<f64>();
        (0..n).map(|_| (one() * 250.0).round() / 1000.0).collect()
    }
}

/// The numbers to store: a name, the type, and the numbers.
fn cases() -> Vec<(String, VectorType, Vec<f64>)> {
    use VectorType::{Bit, Float16, Float32, Int8, Sq2, Sq4, Sq8, Uint8};
    let mut random = Random(1);
    let mut out = Vec::new();
    let mut add = |name: &str, t: VectorType, v: Vec<f64>| out.push((name.to_owned(), t, v));

    add("plain", Float32, vec![0.1, -2.5, 3.0]);
    add(
        "negative zero and extremes",
        Float32,
        vec![-0.0, f32::MAX.into(), 1e-45],
    );
    add("plain", Float16, vec![0.1, -2.0, 65504.0]);
    add(
        "ties, subnormals, negative zero",
        Float16,
        vec![
            1.00048828125,
            1.00146484375,
            5.960464477539063e-8,
            -0.0,
            65519.0,
        ],
    );
    add("one number", Float16, vec![1.0]);
    add("even count of bytes", Int8, vec![-128.0, 127.0]);
    add("odd count of bytes", Int8, vec![-1.0, -0.0, 5.0]);
    add("one number", Int8, vec![6.0]);
    add("even count of bytes", Uint8, vec![0.0, 255.0]);
    add("odd count of bytes", Uint8, vec![7.0]);
    add(
        "one byte",
        Bit,
        vec![1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 1.0],
    );
    add(
        "two bytes",
        Bit,
        [[1.0; 8], [0.0, 1.0, 0.0, 1.0, 0.0, 1.0, 0.0, 1.0]].concat(),
    );

    for (t, w) in [(Sq8, "sq8"), (Sq4, "sq4"), (Sq2, "sq2")] {
        let n = t.per_byte();
        add("constant", t, vec![0.25; 2 * n]);
        add(
            "all zero, some negative",
            t,
            [vec![-0.0; n], vec![0.0; n]].concat(),
        );
        add(
            "negative zero as the smallest",
            t,
            [vec![-0.0; n], vec![1.0; n]].concat(),
        );
        add(
            "smallest dimension",
            t,
            [-1.5, 2.0, 0.5, 0.25][..n.max(1)].to_vec(),
        );
        add(
            "numbers at the ends of float32",
            t,
            vec![f32::MIN.into(), f32::MAX.into(), 0.0, 1.0],
        );
        let close =
            [0, 5816, 1940, 5815].map(|gaps| f64::from(f32::from_bits(1.0f32.to_bits() + gaps)));
        add("numbers a few float32 steps apart", t, close.to_vec());
        let closer = [0, 1, 2, 3, 3, 2, 0, 1]
            .map(|gaps| f64::from(f32::from_bits(1000.0f32.to_bits() + gaps)));
        add(
            &format!("numbers one float32 step apart ({w})"),
            t,
            closer.to_vec(),
        );
    }
    let wide = |v: [f32; 4]| v.map(f64::from).to_vec();
    add(
        "no better range than the whole",
        Sq2,
        vec![0.0, 0.5, 1.0, 2.25],
    );
    add(
        "no better range than the whole",
        Sq4,
        wide([1.0, 1.0000014, 1.0000039, 1.0000012]),
    );
    add(
        "close range, the whole range loses no more",
        Sq2,
        wide([1.0000005, 1.0, 1.0000004, 1.0000002]),
    );
    add(
        "close range, the whole range loses no more",
        Sq4,
        wide([1000.00134, 1000.00073, 1000.00134, 1000.0001]),
    );
    add("odd count of bytes", Sq8, vec![-1.0, 0.3, 1.0]);
    add(
        "halfway between codes",
        Sq8,
        vec![0.0, 0.5, 1.5, 2.5, 254.5, 255.0],
    );
    add(
        "large outliers",
        Sq8,
        vec![0.01, -0.02, 0.03, 1000.0, -0.01, 0.0, 0.02, -1e6],
    );
    add("more than 64 numbers", Sq8, random.bell(65));
    add("already on the steps", Sq4, vec![0.0, 15.0, 3.0, 5.0]);
    add("already on the steps", Sq2, vec![0.0, 1.0, 2.0, 3.0]);

    for (t, counts) in [
        (Sq4, &[6, 16, 50, 52, 64, 66, 128, 300][..]),
        (Sq2, &[8, 12, 24, 28, 64, 68, 128, 300][..]),
    ] {
        for &n in counts {
            add(&format!("{n} numbers"), t, random.bell(n));
        }
        for n in [16, 128] {
            let mut v = random.bell(n);
            [v[1], v[5], v[11]] = [5.1, 4.4, -4.2];
            add(&format!("large outliers, {n} numbers"), t, v);
        }
        let skewed: Vec<f64> = (0..16)
            .map(|_| ((random.next().abs().powi(8) - 0.01) * 1000.0).round() / 1000.0)
            .collect();
        add("skewed numbers", t, skewed);
        let tied = [&[0.0, 1.0][..], &[0.535; 53], &[0.234; 3], &[0.320; 8]].concat();
        let tied = tied[..tied.len() / 4 * 4].to_vec();
        add("many numbers by the middle between two codes", t, tied);
    }
    add(
        "more than 1024 bins' worth of numbers",
        Sq2,
        random.bell(1028),
    );
    out
}

/// Numbers that a type does not take.
fn refused() -> Vec<(&'static str, VectorType, Vec<f64>)> {
    use VectorType::{Bit, Float16, Int8, Sq2, Sq4, Sq8, Uint8};
    let mut out = vec![
        ("rounds to infinity in float16", Float16, vec![65520.0]),
        ("not whole", Int8, vec![0.5]),
        ("out of range", Int8, vec![128.0]),
        ("whole only as float32", Int8, vec![1.000000001]),
        ("negative", Uint8, vec![-1.0]),
        ("not a bit", Bit, vec![2.0; 8]),
        ("not a multiple of 8", Bit, vec![1.0; 9]),
        ("not finite as float32", Sq8, vec![1e39]),
        ("odd count", Sq4, vec![1.0; 3]),
        ("25 numbers", Sq2, vec![1.0; 25]),
        ("26 numbers", Sq2, vec![1.0; 26]),
    ];
    out.extend(VectorType::ALL.map(|t| ("no numbers", t, vec![])));
    out
}

/// Numbers for `binary_quantize`, some of which it refuses.
fn quantized_to_bits() -> Vec<(&'static str, Vec<f64>)> {
    let ones = |first: f64, n: usize| [vec![first], vec![1.0; n - 1]].concat();
    vec![
        (
            "above zero, zero, and below",
            vec![1.5, 0.0, -0.0, -2.0, 0.25, -0.25, 3.0, -3.0],
        ),
        (
            "rounded to float32 first",
            vec![1e-46, -1e-46, 1e-45, -1e-45, 1e-46, 1.0, -1.0, 1e38],
        ),
        ("two bytes", [[1.0; 8], [-1.0; 8]].concat()),
        ("not finite as float32", ones(1e39, 8)),
        ("not finite as float32, below zero", ones(-1e39, 8)),
        ("not a multiple of 8", ones(1.0, 9)),
        ("no numbers", vec![]),
    ]
}

/// Bytes that are no vector.
fn no_vectors() -> Vec<(&'static str, Vec<u8>)> {
    let sq = |codes: &[u8], low: f32, high: f32, tail: &[u8]| {
        [codes, &low.to_le_bytes(), &high.to_le_bytes(), tail].concat()
    };
    let up = 1.0f32.next_up();
    vec![
        ("empty", vec![]),
        ("one byte", vec![6]),
        ("even length, not a multiple of 4", vec![0, 6]),
        ("unknown last byte", vec![0, 0, 4]),
        ("unknown last byte after a zero", vec![1, 0, 19]),
        ("odd tag with no zero byte before it", vec![1, 1, 7]),
        ("a range and no codes", sq(&[], 0.0, 0.0, &[12])),
        ("low above high", sq(&[0xff, 0x00], 1.0, 0.0, &[12])),
        ("low is NaN", sq(&[0x00, 0xff], f32::NAN, 1.0, &[12])),
        (
            "high is infinite",
            sq(&[0x00, 0xff], 0.0, f32::INFINITY, &[12]),
        ),
        ("low is negative zero", sq(&[0x0f, 0x0f], -0.0, 1.0, &[14])),
        (
            "high is negative zero",
            sq(&[0x0f, 0x0f], -1.0, -0.0, &[14]),
        ),
        ("no code at the top", sq(&[0x18], 0.0, 3.0, &[0, 17])),
        ("no code 0", sq(&[0x7b], 0.0, 3.0, &[0, 17])),
        (
            "one number, a code that is not 0",
            sq(&[0x1b], 1.0, 1.0, &[0, 17]),
        ),
        (
            "not the code that is written for its number",
            sq(&[0x01, 0xff], 1.0, up, &[14]),
        ),
    ]
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// A list with one entry on each line.
fn lines(entries: &[Value]) -> String {
    let lines: Vec<String> = entries.iter().map(|e| format!("    {e}")).collect();
    format!("[\n{}\n  ]", lines.join(",\n"))
}

fn golden() -> String {
    let cases: Vec<Value> = cases()
        .into_iter()
        .map(|(name, t, numbers)| {
            let what = format!("{} {name}", t.name());
            let blob = t.encode(&numbers).unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(VectorType::of(&blob), Some(t), "{what}");
            let read = decode(&blob).expect("a vector");
            assert_eq!(t.encode(&read).unwrap(), blob, "{what}: read and stored again");
            let read: Vec<f64> = read.into_iter().map(f64::from).collect();
            json!({"name": name, "type": t.name(), "numbers": numbers, "blob": hex(&blob), "read": read})
        })
        .collect();
    let refused: Vec<Value> = refused()
        .into_iter()
        .map(|(name, t, numbers)| {
            assert!(t.encode(&numbers).is_err(), "{name}");
            json!({"name": name, "type": t.name(), "numbers": numbers})
        })
        .collect();
    let bits: Vec<Value> = quantized_to_bits()
        .into_iter()
        .map(|(name, numbers)| {
            let blob = binary_quantize(&numbers).ok().map(|b| hex(&b));
            json!({"name": name, "numbers": numbers, "blob": blob})
        })
        .collect();
    let no_vectors: Vec<Value> = no_vectors()
        .into_iter()
        .map(|(name, blob)| {
            assert_eq!(VectorType::of(&blob), None, "{name}");
            json!({"name": name, "blob": hex(&blob)})
        })
        .collect();
    format!(
        "{{\n  \"cases\": {},\n  \"refused\": {},\n  \"no_vectors\": {},\n  \"binary_quantize\": {}\n}}\n",
        lines(&cases),
        lines(&refused),
        lines(&no_vectors),
        lines(&bits)
    )
}

#[test]
fn the_golden_vectors_are_what_the_crate_gives() {
    let now = golden();
    if std::env::var("HUMEMDB_GOLDEN").is_ok_and(|v| v == "write") {
        std::fs::write(PATH, &now).unwrap();
    }
    let file = std::fs::read_to_string(PATH).unwrap().replace("\r\n", "\n");
    let differs = file.lines().zip(now.lines()).position(|(a, b)| a != b);
    assert!(
        file == now,
        "golden/vectors.json differs from what the crate gives, first at line {:?}",
        differs.map(|at| at + 1)
    );
}
