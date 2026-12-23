//! The generator of `tests/differential.rs` (included by `build.rs`), with stand-ins for the few
//! `humemdb` types it uses.
#![allow(dead_code, clippy::all)]

use rusqlite::{Connection, types::Value as Sql};

#[derive(Clone, Debug)]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i64),
    Real(f64),
    Text(String),
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::Text(s.into())
    }
}
impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::Text(s)
    }
}

pub fn sql(v: &Value) -> Sql {
    match v {
        Value::Null => Sql::Null,
        Value::Boolean(b) => Sql::Integer(i64::from(*b)),
        Value::Integer(i) => Sql::Integer(*i),
        Value::Real(f) => Sql::Real(*f),
        Value::Text(s) => Sql::Text(s.clone()),
    }
}

struct Database(Connection);

impl Database {
    fn execute(&self, text: &str, params: &[Value]) -> rusqlite::Result<usize> {
        self.0
            .execute(text, rusqlite::params_from_iter(params.iter().map(sql)))
    }
}

fn int(i: i64) -> Value {
    Value::Integer(i)
}

include!(concat!(env!("OUT_DIR"), "/gen.rs"));

/// `n` statements of seed `seed` with their parameters, and the database they read.
pub fn statements(seed: u64, n: usize) -> (Connection, Vec<(String, Vec<Value>)>) {
    let db = Database(Connection::open_in_memory().unwrap());
    db.0.execute_batch(FUZZ_SCHEMA).unwrap();
    db.0.execute_batch(WORDS_SCHEMA).unwrap();
    let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    fuzz_data(&db, &mut g, 40);
    let out = (0..n).map(|_| statement(&mut g)).collect();
    (db.0, out)
}
