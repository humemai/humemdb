//! How rows get into HumemDB (humemai/humemdb#751, "To measure before building it"): the form of the insert, and the
//! moment the indexes are built. Measurement harness, not published; it changes no product code.
//!
//! Q1  rows one by one through one prepared statement (`rows`: `Transaction::query_many`, which is `executemany`) against
//!     one `INSERT ... SELECT ... FROM json_each(?)` (`json`), for seven data models at 1,000, 10,000 and 100,000 rows.
//! Q2  secondary indexes, the FTS5 index and the vector index built during the load or after it, on an empty table and
//!     on a table that already holds 10 times as many rows as the load (keep the index, or drop it and build it again).
//!
//! Usage: load-forms run  <work-dir> <out.jsonl> <profile: smoke|full> <reps>
//!        load-forms cell <work-dir> <model> <n> <base-rows> <arm> <rep> <order>   (one run in its own process; the driver calls it)
//!        load-forms base <work-dir> <model> <base-rows>                          (the file a Q2 "existing table" run starts from)
//!
//! A run is one process: it makes the file (schema, and for Q2 existing a copy of the base file), makes the rows in memory
//! (not timed), times `BEGIN` .. load .. index work .. `COMMIT` as one block, reads the process's peak resident memory
//! (`VmHWM`), then checks the file (row count, a content hash of every row, and what the indexes answer) and reads its size.
//! The input of every arm is the same rows as `Vec<Vec<Value>>`, as an `executemany` caller holds them; whatever one form
//! needs on top (JSON text of the rows, hex of a blob) is made inside the timed block. Durability is HumemDB's default
//! (`Durability::Relaxed`: WAL, `synchronous=NORMAL`, no sync at commit), page checksums on (the default), foreign keys on.
//! `run` writes one JSON line per run; `summarize.py` reads them.

use humemdb::{Database, Transaction, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const SEED: u64 = 0x5EED_0751_2026_1219;
/// Persons that the relationship rows may point at (foreign keys on).
const PERSONS: usize = 100_000;
const DIM: usize = 1536;
/// One `json_each` statement carries at most this many bytes of JSON (SQLite's string limit is 1e9 bytes).
const JSON_CHUNK_BYTES: usize = 256 << 20;
/// Rows per `query_many` call of the `rows-vec1json` arm (what the Python `executemany` does, #757).
const ROW_CHUNK: usize = 10_000;

// ---------------------------------------------------------------------------------------------------------------------
// deterministic data

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// A hash of the row number and a field tag: every value of every row is a pure function of these.
fn h(tag: u64, i: u64) -> u64 {
    mix(SEED ^ tag.wrapping_mul(0xD6E8_FEB8_6659_FD93) ^ i.wrapping_mul(0xA076_1D64_78BD_642F))
}

fn unit(tag: u64, i: u64) -> f64 {
    (h(tag, i) >> 11) as f64 / (1u64 << 53) as f64
}

const SYL: [&str; 16] = [
    "ba", "ke", "di", "mo", "nu", "ra", "se", "ti", "lo", "pu", "fa", "ge", "hi", "jo", "wu", "za",
];

/// The vocabulary: word `w` is three syllables (six letters).
fn word(w: u64) -> String {
    format!(
        "{}{}{}",
        SYL[(w & 15) as usize],
        SYL[((w >> 4) & 15) as usize],
        SYL[((w >> 8) & 15) as usize]
    )
}

/// `count` words, drawn with a skew so that low words are common (4,000 words in all).
fn words(tag: u64, i: u64, count: usize) -> String {
    let mut s = String::with_capacity(count * 7);
    for k in 0..count as u64 {
        let u = unit(tag, i * 1000 + k);
        if k > 0 {
            s.push(' ');
        }
        s.push_str(&word((4000.0 * u * u) as u64));
    }
    s
}

fn vector(i: u64) -> Vec<u8> {
    let mut b = Vec::with_capacity(DIM * 4);
    for k in 0..DIM as u64 {
        let x = (unit(7, i * DIM as u64 + k) * 2.0 - 1.0) as f32;
        b.extend_from_slice(&x.to_ne_bytes());
    }
    b
}

fn floats(b: &[u8]) -> impl Iterator<Item = f32> + '_ {
    b.as_chunks::<4>().0.iter().map(|c| f32::from_ne_bytes(*c))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Model {
    Table,
    Doc,
    Rel,
    Vec,
    Fts,
    Ts,
    Kv,
}

impl Model {
    fn parse(s: &str) -> R<Model> {
        Ok(match s {
            "table" => Model::Table,
            "doc" => Model::Doc,
            "rel" => Model::Rel,
            "vec" => Model::Vec,
            "fts" => Model::Fts,
            "ts" => Model::Ts,
            "kv" => Model::Kv,
            _ => return Err(format!("unknown model {s}").into()),
        })
    }
    fn name(self) -> &'static str {
        match self {
            Model::Table => "table",
            Model::Doc => "doc",
            Model::Rel => "rel",
            Model::Vec => "vec",
            Model::Fts => "fts",
            Model::Ts => "ts",
            Model::Kv => "kv",
        }
    }
}

/// Row `i` of a model, as the values an `executemany` caller passes (the column order of `insert_sql`).
fn row(m: Model, i: u64) -> Vec<Value> {
    match m {
        Model::Table => vec![
            Value::Integer(i as i64),
            Value::Integer((h(1, i) % 1000) as i64),
            Value::Real((h(2, i) % 1_000_000) as f64 / 1000.0),
            Value::Text(format!("name-{:08x}", h(3, i) as u32)),
            Value::Text(words(4, i, 5)),
        ],
        Model::Doc => {
            let kinds = ["click", "view", "buy"];
            vec![Value::Text(format!(
                "{{\"user\":\"u{}\",\"kind\":\"{}\",\"n\":{},\"score\":{},\"tags\":[\"web\",\"t{}\"],\"body\":\"{}\"}}",
                h(1, i) % 1000,
                kinds[(h(2, i) % 3) as usize],
                h(3, i) % 100_000,
                (h(4, i) % 1_000_000) as f64 / 1000.0,
                h(5, i) % 4,
                words(6, i, 45)
            ))]
        }
        Model::Rel => {
            let src = i % PERSONS as u64;
            let dst = (src * 7919 + 13 + i / PERSONS as u64) % PERSONS as u64;
            vec![
                Value::Integer(src as i64),
                Value::Integer(dst as i64),
                Value::Real((h(1, i) % 1000) as f64 / 10.0),
            ]
        }
        Model::Vec => vec![Value::Integer(i as i64), Value::Blob(vector(i))],
        Model::Fts => {
            vec![Value::Integer(i as i64), Value::Text(words(8, i, 150))]
        }
        Model::Ts => vec![
            Value::Text(format!("s{:03}", i % 100)),
            Value::Integer(1_767_225_600 + (i / 100) as i64 * 10),
            Value::Real((h(1, i) % 100_000) as f64 / 100.0),
        ],
        Model::Kv => {
            let k = format!("user:{:016x}", h(1, i));
            let mut v = Vec::with_capacity(100);
            for j in 0..13u64 {
                v.extend_from_slice(&h(2, i * 16 + j).to_ne_bytes());
            }
            v.truncate(100);
            vec![
                Value::Text("app".into()),
                Value::Blob(k.into_bytes()),
                Value::Blob(v),
                Value::Null,
            ]
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// schema and statements

fn schema(m: Model, q2: bool) -> &'static str {
    match m {
        Model::Table => {
            "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER NOT NULL, x REAL NOT NULL, s TEXT NOT NULL, t TEXT NOT NULL)"
        }
        Model::Doc => {
            "CREATE TABLE doc(id INTEGER PRIMARY KEY, doc TEXT NOT NULL CHECK (json_valid(doc)))"
        }
        Model::Rel => {
            "CREATE TABLE person(id INTEGER PRIMARY KEY); \
             CREATE TABLE knows(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id), \
             weight REAL NOT NULL, PRIMARY KEY (src, dst))"
        }
        Model::Vec => "CREATE TABLE vec(id INTEGER PRIMARY KEY, embedding BLOB NOT NULL)",
        Model::Fts if q2 => "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        Model::Fts => "CREATE VIRTUAL TABLE ft USING fts5(body, tokenize = 'porter unicode61')",
        Model::Ts => {
            "CREATE TABLE point(series TEXT NOT NULL, ts INTEGER NOT NULL, value REAL NOT NULL, PRIMARY KEY (series, ts)) WITHOUT ROWID"
        }
        Model::Kv => {
            "CREATE TABLE kv(ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
        }
    }
}

const KV_UPSERT: &str =
    "ON CONFLICT (ns, k) DO UPDATE SET v = excluded.v, expires = excluded.expires";

/// The statement of the `rows` arm: one row per call.
fn insert_sql(m: Model, q2: bool) -> String {
    match m {
        Model::Table => "INSERT INTO t(id, n, x, s, t) VALUES (?, ?, ?, ?, ?)".into(),
        Model::Doc => "INSERT INTO doc(doc) VALUES (?)".into(),
        Model::Rel => "INSERT INTO knows(src, dst, weight) VALUES (?, ?, ?)".into(),
        Model::Vec => "INSERT INTO vec(id, embedding) VALUES (?, ?)".into(),
        Model::Fts if q2 => "INSERT INTO note(id, body) VALUES (?, ?)".into(),
        Model::Fts => "INSERT INTO ft(rowid, body) VALUES (?, ?)".into(),
        Model::Ts => "INSERT INTO point(series, ts, value) VALUES (?, ?, ?)".into(),
        Model::Kv => format!("INSERT INTO kv(ns, k, v, expires) VALUES (?, ?, ?, ?) {KV_UPSERT}"),
    }
}

/// The statement of the `json` arm: all rows of a chunk in one text parameter, each row a JSON array (a document is the
/// document itself), read with `json_each`. A blob has no JSON form: a vector is an array of numbers, a key-value cell is hex.
fn json_sql(m: Model, q2: bool) -> String {
    let c = |k: usize| format!("j.value ->> '$[{k}]'");
    match m {
        Model::Table => format!(
            "INSERT INTO t(id, n, x, s, t) SELECT {}, {}, {}, {}, {} FROM json_each(?1) AS j",
            c(0),
            c(1),
            c(2),
            c(3),
            c(4)
        ),
        Model::Doc => "INSERT INTO doc(doc) SELECT j.value FROM json_each(?1) AS j".into(),
        Model::Rel => format!(
            "INSERT INTO knows(src, dst, weight) SELECT {}, {}, {} FROM json_each(?1) AS j",
            c(0),
            c(1),
            c(2)
        ),
        Model::Vec => format!(
            "INSERT INTO vec(id, embedding) SELECT {}, vec1_from_json(j.value -> '$[1]') FROM json_each(?1) AS j",
            c(0)
        ),
        Model::Fts if q2 => format!(
            "INSERT INTO note(id, body) SELECT {}, {} FROM json_each(?1) AS j",
            c(0),
            c(1)
        ),
        Model::Fts => format!(
            "INSERT INTO ft(rowid, body) SELECT {}, {} FROM json_each(?1) AS j",
            c(0),
            c(1)
        ),
        Model::Ts => format!(
            "INSERT INTO point(series, ts, value) SELECT {}, {}, {} FROM json_each(?1) AS j",
            c(0),
            c(1),
            c(2)
        ),
        Model::Kv => format!(
            "INSERT INTO kv(ns, k, v, expires) SELECT {}, unhex({}), unhex({}), NULL FROM json_each(?1) AS j WHERE true {KV_UPSERT}",
            c(0),
            c(1),
            c(2)
        ),
    }
}

/// The vector of the `rows-vec1json` arm: JSON text made by the caller, turned into a blob by `vec1_from_json`.
const VEC_JSON_ROW_SQL: &str = "INSERT INTO vec(id, embedding) VALUES (?, vec1_from_json(?))";

fn push_scalar(out: &mut Vec<u8>, v: &Value, m: Model, col: usize) -> R<()> {
    match v {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Integer(i) => serde_json::to_writer(&mut *out, i)?,
        Value::Real(f) => serde_json::to_writer(&mut *out, f)?,
        Value::Text(s) => serde_json::to_writer(&mut *out, s)?,
        Value::Blob(b) if m == Model::Vec && col == 1 => {
            out.push(b'[');
            for (k, f) in floats(b).enumerate() {
                if k > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, &f)?;
            }
            out.push(b']');
        }
        Value::Blob(b) => {
            out.push(b'"');
            for byte in b {
                write!(out, "{byte:02x}")?;
            }
            out.push(b'"');
        }
        other => return Err(format!("no JSON form for {other:?}").into()),
    }
    Ok(())
}

/// JSON text of `rows`: an array of rows. A document is written as it is.
fn json_array(m: Model, rows: &[Vec<Value>]) -> R<String> {
    let mut out: Vec<u8> = Vec::with_capacity(rows.len() * 64);
    out.push(b'[');
    for (r, row) in rows.iter().enumerate() {
        if r > 0 {
            out.push(b',');
        }
        if m == Model::Doc {
            let Value::Text(d) = &row[0] else {
                return Err("document row".into());
            };
            out.extend_from_slice(d.as_bytes());
            continue;
        }
        out.push(b'[');
        for (k, v) in row.iter().enumerate() {
            if k > 0 {
                out.push(b',');
            }
            push_scalar(&mut out, v, m, k)?;
        }
        out.push(b']');
    }
    out.push(b']');
    Ok(String::from_utf8(out)?)
}

/// The rows per `json_each` statement: all of them, unless the text would pass `JSON_CHUNK_BYTES`.
fn json_chunk_rows(m: Model, n: usize) -> usize {
    let per_row = match m {
        Model::Vec => DIM * 17,
        _ => 1024,
    };
    (JSON_CHUNK_BYTES / per_row).clamp(1, n.max(1))
}

// ---------------------------------------------------------------------------------------------------------------------
// indexes (Q2)

/// What an index is for each Q2 model. `table` and `doc`: plain SQLite indexes; `fts`: `CREATE FULLTEXT INDEX`;
/// `vec`: `CREATE VECTOR INDEX`.
const FTS_TABLE: &str = "humemdb_fts_note_body";
const VEC_TABLE: &str = "humemdb_vec_vi";

fn index_ddl(m: Model) -> Vec<(&'static str, &'static str)> {
    // (language, statement): "sql" through execute, "cypher" through cypher
    match m {
        Model::Table => vec![
            ("sql", "CREATE INDEX t_n ON t(n)"),
            ("sql", "CREATE INDEX t_s ON t(s)"),
            ("sql", "CREATE INDEX t_x ON t(x)"),
        ],
        Model::Doc => vec![
            (
                "sql",
                "CREATE INDEX doc_user ON doc(json_extract(doc, '$.user'))",
            ),
            (
                "sql",
                "CREATE INDEX doc_kind ON doc(json_extract(doc, '$.kind'))",
            ),
        ],
        Model::Fts => vec![(
            "cypher",
            "CREATE FULLTEXT INDEX note_body IF NOT EXISTS FOR (n:note) ON EACH [n.body]",
        )],
        Model::Vec => vec![(
            "sql",
            "CREATE VECTOR INDEX vi ON vec(embedding) WITH (metric = 'cosine', dimensions = 1536)",
        )],
        _ => vec![],
    }
}

fn index_drop(m: Model) -> Vec<(&'static str, &'static str)> {
    match m {
        Model::Table => vec![
            ("sql", "DROP INDEX t_n"),
            ("sql", "DROP INDEX t_s"),
            ("sql", "DROP INDEX t_x"),
        ],
        Model::Doc => vec![
            ("sql", "DROP INDEX doc_user"),
            ("sql", "DROP INDEX doc_kind"),
        ],
        Model::Fts => vec![("cypher", "DROP INDEX note_body")],
        Model::Vec => vec![("cypher", "DROP INDEX vi")],
        _ => vec![],
    }
}

fn run_ddl(tx: &Transaction<'_>, list: &[(&str, &str)]) -> R<()> {
    for (lang, sql) in list {
        match *lang {
            "sql" => {
                tx.execute(sql, &[])?;
            }
            _ => {
                tx.cypher(sql, &[])?;
            }
        }
    }
    Ok(())
}

/// The command of the engine that builds or compacts the search index in bulk, for `during+cmd`.
fn bulk_command(m: Model) -> Option<String> {
    match m {
        Model::Fts => Some(format!(
            "INSERT INTO {FTS_TABLE}({FTS_TABLE}) VALUES ('optimize')"
        )),
        Model::Vec => Some(format!(
            "INSERT INTO {VEC_TABLE}(cmd, arg) VALUES ('rebuild', '{{index:\"flat\", distance:\"cos\"}}')"
        )),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// one run

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    /// Q1: rows one by one through one prepared statement.
    Rows,
    /// Q1: one `INSERT ... SELECT` over `json_each`.
    Json,
    /// Q1, vectors only: one row per call, the vector as JSON text and `vec1_from_json` (how the docs write it).
    RowsVec1Json,
}

struct Arm {
    step: Step,
    /// Q2: index DDL runs before the load (`during`), after it (`after`), or the index is on the base file (`keep`).
    index: IndexWhen,
    /// Q2 existing table: drop the index first, build it again after the load (`drop`).
    drop_first: bool,
    /// Q2: run the bulk command of the index after the load (`during+cmd`).
    cmd: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IndexWhen {
    None,
    Before,
    After,
    OnBase,
}

fn arm_of(name: &str) -> R<Arm> {
    let base = |step| Arm {
        step,
        index: IndexWhen::None,
        drop_first: false,
        cmd: false,
    };
    Ok(match name {
        "rows" | "rows2" => base(Step::Rows),
        "json" => base(Step::Json),
        "rows-vec1json" => base(Step::RowsVec1Json),
        "during" | "during2" => Arm {
            index: IndexWhen::Before,
            ..base(Step::Rows)
        },
        "after" => Arm {
            index: IndexWhen::After,
            ..base(Step::Rows)
        },
        "during+cmd" => Arm {
            index: IndexWhen::Before,
            cmd: true,
            ..base(Step::Rows)
        },
        "keep" | "keep2" => Arm {
            index: IndexWhen::OnBase,
            ..base(Step::Rows)
        },
        "drop" => Arm {
            index: IndexWhen::OnBase,
            drop_first: true,
            ..base(Step::Rows)
        },
        _ => return Err(format!("unknown arm {name}").into()),
    })
}

fn load(tx: &Transaction<'_>, m: Model, q2: bool, step: Step, rows: &[Vec<Value>]) -> R<usize> {
    let mut chunks = 1;
    match step {
        Step::Rows => {
            tx.query_many(&insert_sql(m, q2), rows)?;
        }
        Step::Json => {
            let per = json_chunk_rows(m, rows.len());
            chunks = rows.len().div_ceil(per).max(1);
            let sql = json_sql(m, q2);
            for part in rows.chunks(per) {
                tx.execute(&sql, &[Value::Text(json_array(m, part)?)])?;
            }
        }
        Step::RowsVec1Json => {
            chunks = rows.len().div_ceil(ROW_CHUNK).max(1);
            for part in rows.chunks(ROW_CHUNK) {
                let batch: Vec<Vec<Value>> = part
                    .iter()
                    .map(|r| {
                        let mut t: Vec<u8> = Vec::new();
                        push_scalar(&mut t, &r[1], Model::Vec, 1).unwrap();
                        vec![r[0].clone(), Value::Text(String::from_utf8(t).unwrap())]
                    })
                    .collect();
                tx.query_many(VEC_JSON_ROW_SQL, &batch)?;
            }
        }
    }
    Ok(chunks)
}

fn vm_kib(field: &str) -> R<u64> {
    std::fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|l| {
            l.strip_prefix(field)?
                .strip_prefix(':')?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .ok_or_else(|| format!("no {field} in /proc/self/status").into())
}

fn size_of(path: &Path) -> u64 {
    ["", "-wal", "-shm"]
        .iter()
        .map(|s| {
            std::fs::metadata(format!("{}{s}", path.display()))
                .map(|m| m.len())
                .unwrap_or(0)
        })
        .sum()
}

fn fnv(hash: &mut u64, bytes: &[u8]) {
    for b in bytes {
        *hash ^= *b as u64;
        *hash = hash.wrapping_mul(0x0100_0000_01B3);
    }
}

fn feed(hash: &mut u64, c: humemdb::CellRef<'_>) {
    use humemdb::CellRef::*;
    match c {
        Null => fnv(hash, b"\x00"),
        Integer(i) => {
            fnv(hash, b"\x01");
            fnv(hash, &i.to_le_bytes())
        }
        Real(f) => {
            fnv(hash, b"\x02");
            fnv(hash, &f.to_le_bytes())
        }
        Text(s) => {
            fnv(hash, b"\x03");
            fnv(hash, s.as_bytes());
            fnv(hash, b"\x00")
        }
        Blob(b) => {
            fnv(hash, b"\x04");
            fnv(hash, &(b.len() as u64).to_le_bytes());
            fnv(hash, b)
        }
        _ => fnv(hash, b"\x05"),
    }
}

/// (rows, hash) of every row of a table, read in key order in pieces; the hash is the same whatever order the rows were written in.
fn content(db: &Database, m: Model, q2: bool) -> R<(i64, u64)> {
    let (table, cols, keyed) = match m {
        Model::Table => ("t", "id, n, x, s, t", true),
        Model::Doc => ("doc", "id, json(doc)", true),
        Model::Rel => ("knows", "rowid, src, dst, weight", true),
        Model::Vec => ("vec", "id, embedding", true),
        Model::Fts if q2 => ("note", "id, body", true),
        Model::Fts => ("ft", "rowid, body", true),
        Model::Ts => ("point", "series, ts, value", false),
        Model::Kv => ("kv", "ns, k, v, expires", false),
    };
    let (mut hash, mut n) = (0xCBF2_9CE4_8422_2325u64, 0i64);
    if keyed {
        let key = cols.split(',').next().unwrap();
        let mut last = i64::MIN;
        loop {
            let rows = db.query(
                &format!(
                    "SELECT {key}, {cols} FROM {table} WHERE {key} > ? ORDER BY {key} LIMIT 2000"
                ),
                &[Value::Integer(last)],
            )?;
            if rows.is_empty() {
                break;
            }
            for r in rows.iter() {
                for k in 1..r.len() {
                    feed(&mut hash, r.get(k));
                }
                n += 1;
                if let humemdb::CellRef::Integer(i) = r.get(0) {
                    last = i;
                }
            }
        }
    } else {
        let rows = db.query(&format!("SELECT {cols} FROM {table} ORDER BY {cols}"), &[])?;
        for r in rows.iter() {
            for k in 0..r.len() {
                feed(&mut hash, r.get(k));
            }
            n += 1;
        }
    }
    Ok((n, hash))
}

fn one_int(db: &Database, sql: &str) -> R<i64> {
    let rows = db.query(sql, &[])?;
    match rows.iter().next().map(|r| r.get(0)) {
        Some(humemdb::CellRef::Integer(i)) => Ok(i),
        other => Err(format!("{sql}: not an integer: {other:?}").into()),
    }
}

/// What the indexes of a Q2 file answer, as one string: the same on every arm of a cell, or the arms did different work.
fn index_check(db: &Database, m: Model, q2: bool) -> R<String> {
    if !q2 {
        return Ok(String::new());
    }
    Ok(match m {
        Model::Table => format!(
            "n={} s={} x={} idx={}",
            one_int(db, "SELECT count(*) FROM t INDEXED BY t_n WHERE n >= 0")?,
            one_int(db, "SELECT count(*) FROM t INDEXED BY t_s WHERE s >= ''")?,
            one_int(db, "SELECT count(*) FROM t INDEXED BY t_x WHERE x >= 0")?,
            one_int(
                db,
                "SELECT count(*) FROM sqlite_schema WHERE type = 'index' AND name LIKE 't\\_%' ESCAPE '\\'"
            )?
        ),
        Model::Doc => format!(
            "user={} kind={}",
            one_int(
                db,
                "SELECT count(*) FROM doc INDEXED BY doc_user WHERE json_extract(doc, '$.user') >= ''"
            )?,
            one_int(
                db,
                "SELECT count(*) FROM doc INDEXED BY doc_kind WHERE json_extract(doc, '$.kind') >= ''"
            )?
        ),
        Model::Fts => {
            let mut hits = Vec::new();
            for w in [3u64, 10, 50, 300, 2000] {
                hits.push(one_int(
                    db,
                    &format!(
                        "SELECT count(*) FROM {FTS_TABLE} WHERE {FTS_TABLE} MATCH '{}'",
                        word(w)
                    ),
                )?);
            }
            format!("hits={hits:?}")
        }
        Model::Vec => {
            let mut top = Vec::new();
            for q in [1_000_000_001u64, 1_000_000_002, 1_000_000_003] {
                let rows = db.query(
                    "SELECT id FROM vec ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 5",
                    &[Value::Blob(vector(q))],
                )?;
                top.push(
                    rows.iter()
                        .map(|r| format!("{:?}", r.get(0)))
                        .collect::<Vec<_>>()
                        .join("/"),
                );
            }
            format!(
                "indexed={} top={}",
                one_int(db, &format!("SELECT count(*) FROM {VEC_TABLE}"))?,
                top.join(";")
            )
        }
        _ => String::new(),
    })
}

fn q2_models() -> [Model; 4] {
    [Model::Table, Model::Doc, Model::Fts, Model::Vec]
}

fn cell(
    work: &Path,
    m: Model,
    n: usize,
    base_rows: usize,
    arm_name: &str,
    rep: usize,
    order: usize,
) -> R<()> {
    let arm = arm_of(arm_name)?;
    let q2 = arm.index != IndexWhen::None || arm.cmd;
    let path = work.join(format!("run-{}.db", std::process::id()));
    let cleanup = |p: &Path| {
        for s in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{s}", p.display()));
        }
    };
    cleanup(&path);
    // the file: made from scratch (Q1, Q2 empty) or copied from the base file (Q2 existing, untimed)
    if base_rows > 0 {
        std::fs::copy(base_path(work, m, base_rows), &path)?;
    }
    let db = Database::open(&path)?;
    if base_rows == 0 {
        db.execute_batch(schema(m, q2))?;
        if m == Model::Rel {
            let persons: Vec<Vec<Value>> = (0..PERSONS as i64)
                .map(|i| vec![Value::Integer(i)])
                .collect();
            db.transaction(|tx| tx.query_many("INSERT INTO person(id) VALUES (?)", &persons))?;
        }
    }
    let first = base_rows as u64;
    let rows: Vec<Vec<Value>> = (first..first + n as u64).map(|i| row(m, i)).collect();
    let rss_input = vm_kib("VmRSS")?;
    let t0 = Instant::now();
    let chunks = db.transaction(|tx| -> humemdb::Result<usize> {
        let go = || -> R<usize> {
            if arm.index == IndexWhen::Before {
                run_ddl(tx, &index_ddl(m))?;
            }
            if arm.drop_first {
                run_ddl(tx, &index_drop(m))?;
            }
            let chunks = load(tx, m, q2, arm.step, &rows)?;
            if arm.drop_first || arm.index == IndexWhen::After {
                run_ddl(tx, &index_ddl(m))?;
            }
            if arm.cmd {
                let sql = bulk_command(m).ok_or("no bulk command for this model")?;
                tx.execute(&sql, &[])?;
            }
            Ok(chunks)
        };
        go().map_err(|e| humemdb::Error::Misuse(e.to_string().into()))
    })?;
    let ms = t0.elapsed().as_secs_f64() * 1000.0;
    let peak = vm_kib("VmHWM")?;
    drop(rows);
    let bytes_open = size_of(&path);
    let (count, hash) = content(&db, m, q2)?;
    let check = index_check(&db, m, q2)?;
    let expect = (base_rows + n) as i64;
    if count != expect {
        return Err(format!("row count {count}, expected {expect}").into());
    }
    drop(db);
    let bytes_final = size_of(&path);
    cleanup(&path);
    println!(
        "{{\"kind\":\"run\",\"q\":\"{}\",\"model\":\"{}\",\"n\":{n},\"base\":{base_rows},\"arm\":\"{arm_name}\",\"rep\":{rep},\"order\":{order},\
         \"ms\":{ms:.3},\"peak_kib\":{peak},\"rss_input_kib\":{rss_input},\"bytes_open\":{bytes_open},\"bytes_final\":{bytes_final},\
         \"rows\":{count},\"hash\":\"{hash:016x}\",\"check\":{},\"chunks\":{chunks},\"durability\":\"relaxed\"}}",
        if q2 { "q2" } else { "q1" },
        m.name(),
        serde_json::to_string(&check)?
    );
    Ok(())
}

fn base_path(work: &Path, m: Model, rows: usize) -> PathBuf {
    work.join("base").join(format!("{}-{rows}.db", m.name()))
}

/// The file of a Q2 "existing table" run: `rows` rows with every index of the model (rows first, then the indexes).
fn build_base(work: &Path, m: Model, rows: usize) -> R<()> {
    let path = base_path(work, m, rows);
    std::fs::create_dir_all(path.parent().unwrap())?;
    for s in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{s}", path.display()));
    }
    let db = Database::open(&path)?;
    db.execute_batch(schema(m, true))?;
    let all: Vec<Vec<Value>> = (0..rows as u64).map(|i| row(m, i)).collect();
    db.transaction(|tx| -> humemdb::Result<()> {
        let go = || -> R<()> {
            // loaded first and indexed after: building the base is not what is measured, and a vector index kept during a
            // load of 100,000 rows takes minutes (the measurement of Q2 itself)
            load(tx, m, true, Step::Rows, &all)?;
            run_ddl(tx, &index_ddl(m))?;
            Ok(())
        };
        go().map_err(|e| humemdb::Error::Misuse(e.to_string().into()))
    })?;
    drop(db);
    for s in ["-wal", "-shm"] {
        if std::fs::metadata(format!("{}{s}", path.display())).is_ok() {
            return Err(format!("{} has a {s} file left after close", path.display()).into());
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------------------------------
// the plan and the driver

struct Cell {
    model: Model,
    n: usize,
    base: usize,
    /// In this order; the second entry of the first pair is the control (`rows2`, `during2`, `keep2`).
    arms: Vec<&'static str>,
}

fn plan(profile: &str) -> R<Vec<Cell>> {
    let smoke = profile == "smoke";
    if !smoke && profile != "full" {
        return Err("profile is smoke or full".into());
    }
    let mut cells = Vec::new();
    // Q1: every model at three sizes (smoke: 100, 500, 1,000)
    let sizes: [usize; 3] = if smoke {
        [100, 500, 1000]
    } else {
        [1000, 10_000, 100_000]
    };
    for m in [
        Model::Table,
        Model::Doc,
        Model::Rel,
        Model::Vec,
        Model::Fts,
        Model::Ts,
        Model::Kv,
    ] {
        for n in sizes {
            let mut arms = vec!["rows", "json", "rows2"];
            if m == Model::Vec {
                arms.push("rows-vec1json");
            }
            cells.push(Cell {
                model: m,
                n,
                base: 0,
                arms,
            });
        }
    }
    // Q2, empty table: during against after (and the bulk command), at two sizes
    let (empty, existing): ([usize; 2], [usize; 2]) = if smoke {
        ([200, 1000], [100, 200])
    } else {
        ([10_000, 100_000], [1000, 10_000])
    };
    for m in q2_models() {
        // a vector index kept during the load costs about n squared (10,000 rows 10 s, 20,000 35 s, 40,000 167 s on a
        // loaded laptop), so 100,000 rows would take about 15 minutes a run: the vector cells stop at 10,000
        let empty = if m == Model::Vec && !smoke {
            [1000, 10_000]
        } else {
            empty
        };
        for n in empty {
            let mut arms = vec!["during", "after", "during2"];
            if bulk_command(m).is_some() {
                arms.insert(2, "during+cmd");
            }
            cells.push(Cell {
                model: m,
                n,
                base: 0,
                arms,
            });
        }
        // Q2, existing table of 10 times the rows: keep the index, or drop it and build it again
        for n in existing {
            cells.push(Cell {
                model: m,
                n,
                base: n * 10,
                arms: vec!["keep", "drop", "keep2"],
            });
        }
    }
    Ok(cells)
}

fn driver(work: &Path, out: &Path, profile: &str, reps: usize) -> R<()> {
    std::fs::create_dir_all(work)?;
    let exe = std::env::current_exe()?;
    let cells = plan(profile)?;
    let mut f = std::fs::File::create(out)?;
    writeln!(
        f,
        "{{\"kind\":\"start\",\"profile\":\"{profile}\",\"reps\":{reps}}}"
    )?;
    for c in &cells {
        let q = if c.arms.contains(&"rows") { "q1" } else { "q2" };
        let arms: Vec<String> = c.arms.iter().map(|a| format!("\"{a}\"")).collect();
        writeln!(
            f,
            "{{\"kind\":\"plan\",\"q\":\"{q}\",\"model\":\"{}\",\"n\":{},\"base\":{},\"arms\":[{}]}}",
            c.model.name(),
            c.n,
            c.base,
            arms.join(",")
        )?;
    }
    let mut bases: Vec<(Model, usize)> = cells
        .iter()
        .filter(|c| c.base > 0)
        .map(|c| (c.model, c.base))
        .collect();
    bases.sort_by_key(|(m, b)| (m.name(), *b));
    bases.dedup();
    for (m, b) in &bases {
        let st = Command::new(&exe)
            .args([
                "base",
                &work.display().to_string(),
                m.name(),
                &b.to_string(),
            ])
            .status()?;
        if !st.success() {
            return Err(format!("base {} {b} failed", m.name()).into());
        }
        eprintln!("base {} {b} built", m.name());
    }
    for rep in 0..reps {
        for c in &cells {
            // the order of the arms rotates with the repetition, so that no arm always goes first or last
            let k = c.arms.len();
            for pos in 0..k {
                let arm = c.arms[(pos + rep) % k];
                let o = Command::new(&exe)
                    .args([
                        "cell",
                        &work.display().to_string(),
                        c.model.name(),
                        &c.n.to_string(),
                        &c.base.to_string(),
                        arm,
                        &rep.to_string(),
                        &pos.to_string(),
                    ])
                    .output()?;
                if !o.status.success() {
                    return Err(format!(
                        "cell {} n={} base={} arm={arm} failed: {}",
                        c.model.name(),
                        c.n,
                        c.base,
                        String::from_utf8_lossy(&o.stderr)
                    )
                    .into());
                }
                f.write_all(&o.stdout)?;
                f.flush()?;
                let line = String::from_utf8_lossy(&o.stdout);
                let ms = line
                    .split("\"ms\":")
                    .nth(1)
                    .and_then(|t| t.split(',').next())
                    .unwrap_or("?");
                eprintln!(
                    "rep {rep} {} n={} base={} {arm}: {ms} ms",
                    c.model.name(),
                    c.n,
                    c.base
                );
            }
        }
    }
    writeln!(f, "{{\"kind\":\"done\"}}")?;
    Ok(())
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    let arg = |i: usize| {
        a.get(i)
            .map(String::as_str)
            .ok_or_else(|| format!("missing argument {i}"))
    };
    match arg(1)? {
        "run" => driver(
            Path::new(arg(2)?),
            Path::new(arg(3)?),
            arg(4)?,
            arg(5)?.parse()?,
        ),
        "cell" => cell(
            Path::new(arg(2)?),
            Model::parse(arg(3)?)?,
            arg(4)?.parse()?,
            arg(5)?.parse()?,
            arg(6)?,
            arg(7)?.parse()?,
            arg(8)?.parse()?,
        ),
        "base" => build_base(Path::new(arg(2)?), Model::parse(arg(3)?)?, arg(4)?.parse()?),
        other => Err(format!("unknown command {other}").into()),
    }
}
