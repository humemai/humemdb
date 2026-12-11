//! What the recall test and the timing test of filtered vector search (#160) share: the generated
//! vectors (clusters of random directions, 768 dimensions), the queries, and the random generator.
#![allow(dead_code)]

pub const DIM: usize = 768;
pub const CLUSTERS: usize = 100;

pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }

    pub fn gauss(&mut self) -> f64 {
        let (a, b) = (self.next(), self.next());
        (-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()
    }
}

/// `n` vectors of a mixture of clusters, which an IVF index can use, and the held-out queries.
pub fn vectors(n: usize, queries: usize) -> (Vec<Vec<f32>>, Vec<Vec<f32>>) {
    let mut rng = Rng(160);
    let centers: Vec<Vec<f64>> = (0..CLUSTERS)
        .map(|_| (0..DIM).map(|_| rng.gauss()).collect())
        .collect();
    let point = |rng: &mut Rng| -> Vec<f32> {
        let c = &centers[(rng.next() * CLUSTERS as f64) as usize % CLUSTERS];
        c.iter().map(|x| (x + 0.7 * rng.gauss()) as f32).collect()
    };
    let rows = (0..n).map(|_| point(&mut rng)).collect();
    let queries = (0..queries).map(|_| point(&mut rng)).collect();
    (rows, queries)
}

/// The float32 blob of a vector, as the column stores it (#484): packed little-endian floats.
pub fn blob(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

pub fn json(v: &[f32]) -> String {
    format!(
        "[{}]",
        v.iter()
            .map(|x| x.to_string())
            .collect::<Vec<_>>()
            .join(",")
    )
}
