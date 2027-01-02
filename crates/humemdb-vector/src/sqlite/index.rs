//! The saved index and the memory copy: loading it, what one connection sees of it, and the write of its rows.
//!
//! Tables, with `P` for `humemdb_vector_<name>`: `P_meta(k, v)`, where a trigger leaves the id of a written row for the
//! function that it calls; `P_code(slot, id, code)` and `P_link(slot, links)`, the graph, whose nodes are the different vectors:
//! the rows of one vector share a node, `P_code` names one of them and `P_same(n, slot, id)` the others, and by `P_hash(slot, hash)`,
//! of the vector's bytes, a row that is written finds the node of its vector;
//! `P_log(seq, token, slots, gone, members)`, one entry for the rows that were put into the graph together, once it has started: `seq`
//! counts the written rows. The last entry names the state of the
//! index: a rollback or a savepoint takes entries away, and a number that is used again comes with another random `token`. An entry
//! without `slots` says that the graph was written as a whole. A slot of an entry is marked where its node was made or taken out;
//! a row that joined or left a node that stayed is in `members` as a number, its `n` in `P_same` or minus the slot where `P_code`
//! names it, and never its id. And `P_first(id, v)`, the vectors counted before the graph starts, by row id.
//! `P_wait(id, writes)` has the rows that the open transaction wrote, how many times it wrote each, and that are not in the graph yet: they are put there as it commits, or
//! before that where a search had to compare many of them.
//! Nothing but `P_code`, `P_same`, and `P_first` names a row once a transaction has ended, so that a row that is deleted leaves nothing behind.
//!
//! `P_meta` also keeps, once the graph has started, the `center` and `scale` that codes are made with and, for codes of 1 and 2
//! bits, the trained `quantizer` (the mean of its training rows is part of it, so a trace of rows that were deleted since stays
//! in it, as in `center`). Where the rows have moved away from those it was trained on, the graph is made anew with all three,
//! see [`retrain`], in the transaction that wrote the rows.
//!
//! The memory copy takes committed writes only: it is brought up to date through a connection of its own, which sees nothing else.
//! What a writer's open transaction has written is read from the tables and laid over it.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use half::f16;
use humemdb_vector_form::{self as form, GraphSettings, VectorType};
use parking_lot::{Mutex, MutexGuard, RwLock};
use rusqlite::types::{ToSql, ValueRef};
use rusqlite::{
    Connection, Error, OpenFlags, OptionalExtension, Result, TransactionState, ffi, params,
};

use super::write::listen;
use super::{Metric, Session, Tuning, Used, check_name, fail, quoted};
use crate::graph::{self, CodeBits, Coder, prepare};
use crate::ids::Ids;
use crate::spherical;
use crate::store::{Changes, History, Node, SLOTS, START, Stamp, Store, Touched, View};

/// The graph starts at this many vectors that are clearly apart, see [`apart_from_all`].
const START_AT: usize = 256;
/// The rows that the start point is taken from, and that say whether the rows have moved from those of a quantizer.
const SAMPLE: usize = 1_000;
/// The rows that a quantizer is trained on, at most.
const TRAINING: usize = 25_000;
/// And the most bytes that the numbers of those rows take: of vectors of more than 2,621 numbers fewer rows are taken.
const TRAINING_BYTES: usize = 256 << 20;
/// The written rows after which a quantizer is looked at again, at least, and one in this many rows of an index that has more.
const LOOK_EVERY: (u64, u64) = (64, 5);
/// The most threads that build a graph.
const THREADS: usize = 8;
/// Writes whose changed rows are kept, on disk and in memory, for a connection that is behind.
const KEPT: i64 = 10_000;

const PREFIX: &str = "humemdb_vector_";
/// The format of an index of codes that are not [trained](CodeBits::trained). Formats 2 to 5, of 0.12.0 and before, have a node
/// for each row.
const FORMAT: i64 = 6;
/// The format of an index of trained codes: 1 and 2 bits, which format 6 coded as MinMax codes.
const TRAINED_FORMAT: i64 = 7;

/// The one format of an index of codes of `bits` that this version reads and writes.
pub(super) fn format_of(bits: u8) -> i64 {
    if CodeBits::from_width(bits).is_some_and(CodeBits::trained) {
        TRAINED_FORMAT
    } else {
        FORMAT
    }
}

/// The settings that a `meta` table writes down, each only where it is not the default. `None` where a value is none that a
/// setting takes.
fn settings_of(
    bits: Option<i64>,
    max_degree: Option<i64>,
    build_list_size: Option<i64>,
) -> Option<GraphSettings> {
    let default = GraphSettings::default();
    let graph = GraphSettings {
        quantization_bits: bits.map_or(Some(default.quantization_bits), |v| v.try_into().ok())?,
        max_degree: max_degree.map_or(Some(default.max_degree), |v| v.try_into().ok())?,
        build_list_size: build_list_size
            .map_or(Some(default.build_list_size), |v| v.try_into().ok())?,
    };
    graph.is_valid().then_some(graph)
}
/// The rows of the graph that are looked at for each written row, for one that the table no longer has, see [`sweep`].
const SWEEP: u32 = 8;

/// The start of the names of an index's tables and triggers. SQLite's names do not tell letter cases apart.
pub(super) fn prefix(name: &str) -> String {
    format!("{PREFIX}{}", name.to_ascii_lowercase())
}

/// Refuses vectors that codes of this width cannot be made of.
pub(super) fn fits_codes(bits: CodeBits, dimensions: usize) -> Result<()> {
    if bits.trained() && dimensions > spherical::max_dimensions(bits as usize) {
        return Err(fail(format!(
            "quantization_bits = {} takes vectors of at most {} numbers, not {dimensions}",
            bits as usize,
            spherical::max_dimensions(bits as usize)
        )));
    }
    Ok(())
}

/// What an index is over.
pub(super) struct Meta {
    pub(super) p: String,
    pub(super) table: String,
    pub(super) column: String,
    pub(super) key: String,
    /// where another table gives the rows their integers: that table, whose key `key` then is, and the column of `table` it holds
    pub(super) keys: Option<(String, String)>,
    /// 0 until the first vector is there, where the index was made without them
    pub(super) dimensions: usize,
    pub(super) metric: Metric,
    /// that of the vectors in the column
    vector_type: VectorType,
    pub(super) graph: GraphSettings,
    bits: CodeBits,
}

impl Meta {
    pub(super) fn read(conn: &Connection, name: &str) -> Result<Meta> {
        check_name(name)?;
        let p = prefix(name);
        let missing = |e: Error| {
            // anything else, a locked file for one, is SQLite's own error
            if e.to_string().contains("no such table") {
                fail(format!("no index '{name}' ({e})"))
            } else {
                e
            }
        };
        let mut q = conn
            .prepare_cached(&format!("SELECT k, v FROM main.{p}_meta WHERE k IN ('table', 'column', 'key', 'keys', 'keyed', 'dimensions', 'metric', 'type', 'format', 'bits', 'max_degree', 'build_list_size')"))
            .map_err(missing)?;
        let mut rows = q.query([])?;
        let (mut table, mut column, mut key, mut dimensions, mut metric) =
            (None, None, None, 0i64, None);
        let mut format = 0i64;
        let (mut bits, mut max_degree, mut build_list_size) = (None, None, None);
        let (mut keys, mut keyed) = (None, None);
        let mut vector_type = None;
        // a statement that was prepared before the table went finds that out here
        while let Some(r) = rows.next().map_err(missing)? {
            match r.get::<_, String>(0)?.as_str() {
                "format" => format = r.get(1)?,
                "bits" => bits = Some(r.get(1)?),
                "max_degree" => max_degree = Some(r.get(1)?),
                "build_list_size" => build_list_size = Some(r.get(1)?),
                "table" => table = Some(r.get::<_, String>(1)?),
                "column" => column = Some(r.get::<_, String>(1)?),
                "key" => key = Some(r.get::<_, String>(1)?),
                "keys" => keys = Some(r.get::<_, String>(1)?),
                "keyed" => keyed = Some(r.get::<_, String>(1)?),
                "dimensions" => dimensions = r.get(1)?,
                "type" => vector_type = Some(VectorType::named(r.get_ref(1)?.as_str()?)),
                _ => metric = Some(r.get::<_, String>(1)?),
            }
        }
        if format > TRAINED_FORMAT {
            return Err(fail(format!(
                "index '{name}' was written in format {format} by a newer humemdb-vector; this one reads formats up to {TRAINED_FORMAT}: update it"
            )));
        }
        let current = bits
            .and_then(|b: i64| u8::try_from(b).ok())
            .map_or(FORMAT, format_of);
        if (1..current).contains(&format) {
            return Err(fail(format!(
                "index '{name}' was made in format {format} by an older version: drop the index and create it again"
            )));
        }
        let vector_type = vector_type.flatten();
        let metric = match metric.as_deref() {
            Some("cosine") => Some(Metric::Cosine),
            Some("l2") => Some(Metric::L2),
            _ => None,
        };
        match (
            table,
            column,
            key,
            usize::try_from(dimensions),
            metric.zip(vector_type),
            settings_of(bits, max_degree, build_list_size)
                .and_then(|g| Some((g, CodeBits::from_width(g.quantization_bits)?))),
        ) {
            (
                Some(table),
                Some(column),
                Some(key),
                Ok(dimensions),
                Some((metric, vector_type)),
                Some((graph, bits)),
            ) if format == current => {
                let meta = Meta {
                    p,
                    table,
                    column,
                    key,
                    keys: keys.zip(keyed),
                    dimensions,
                    metric,
                    vector_type,
                    graph,
                    bits,
                };
                meta.follows(conn, name)?;
                Ok(meta)
            }
            _ => Err(fail(format!("the meta table of index '{name}' is damaged"))),
        }
    }

    /// The index follows its table while its triggers are as they were made: a table that was dropped or made anew takes them
    /// with it, and SQLite rewrites their text when the table or a column they name is renamed.
    fn follows(&self, conn: &Connection, name: &str) -> Result<()> {
        let p = &self.p;
        let triggers = ["insert", "update", "delete"].map(|t| format!("{p}_{t}"));
        let there: bool = conn
            .prepare_cached(&format!(
                "SELECT count(*) = 3 FROM main.sqlite_schema AS s JOIN main.{p}_meta AS m ON m.k = 'trigger:' || s.name AND m.v = s.sql \
                 WHERE s.type = 'trigger' AND s.name IN (?1, ?2, ?3) AND s.tbl_name = ?4 COLLATE NOCASE"
            ))?
            .query_row(params![triggers[0], triggers[1], triggers[2], self.followed()], |r| r.get(0))?;
        if there {
            return Ok(());
        }
        Err(fail(format!(
            "index '{name}' no longer follows the table '{}' (the table or its column was dropped, renamed, or made anew): drop the index and create it again",
            self.followed()
        )))
    }

    /// The table that the triggers are on.
    fn followed(&self) -> &str {
        self.keys.as_ref().map_or(&self.table, |k| &k.0)
    }

    pub(super) fn cosine(&self) -> bool {
        self.metric == Metric::Cosine
    }

    /// The numbers of a value of the column, which has the type of the index; `None` for NULL.
    pub(super) fn floats(&self, v: ValueRef<'_>) -> Result<Option<Vec<f32>>> {
        let bytes = match v {
            ValueRef::Null => return Ok(None),
            ValueRef::Blob(b) => b,
            _ => return Err(self.refused()),
        };
        match (self.vector_type, VectorType::of(bytes)) {
            (index, Some(given)) if index != given => Err(fail(format!(
                "the vector column has an index of {} vectors, and this is a {} one: {}",
                index.name(),
                given.name(),
                match index {
                    VectorType::Float32 =>
                        "write the float32 vector, or vector_from_json(vector_to_json(?))"
                            .to_owned(),
                    VectorType::Float16 => "write it with vector16(?)".to_owned(),
                    t => format!("write it with {}(?)", t.function()),
                }
            ))),
            _ => {
                let v = self.numbers(bytes)?;
                self.codable(&v)?;
                Ok(Some(v))
            }
        }
    }

    /// Whether the codes cannot hold the numbers of `query`: a walk by a query that was clipped to their range can leave out the
    /// nearest rows. Of the queries of cosine, which are of length 1, none is.
    pub(super) fn beyond_codes(&self, query: &[f32]) -> bool {
        self.bits == CodeBits::Half
            && !self.cosine()
            && query.iter().any(|x| x.abs() > graph::LARGEST_HALF)
    }

    /// Refuses a row whose code cannot hold its numbers: 16-bit codes of an l2 index, which keeps the vectors at their length.
    fn codable(&self, v: &[f32]) -> Result<()> {
        if self.bits != CodeBits::Half || self.cosine() {
            return Ok(());
        }
        // what rounds to no float16
        match v.iter().find(|x| !f16::from_f32(**x).is_finite()) {
            None => Ok(()),
            Some(x) => Err(fail(format!(
                "{x} is too large for the 16-bit codes of this index, whose largest number is {}: scale the vectors, or create \
                 the index with quantization_bits = 32 or 8",
                graph::LARGEST_HALF
            ))),
        }
    }

    fn refused(&self) -> Error {
        let t = self.vector_type;
        let numbers = match t {
            VectorType::Float32 => "32-bit floats",
            VectorType::Float16 => "16-bit floats and a last byte 5",
            VectorType::Int8 => "int8 numbers",
            VectorType::Uint8 => "uint8 numbers",
            VectorType::Bit => "bits",
            VectorType::Sq8 => "sq8 numbers",
            VectorType::Sq4 => "sq4 numbers",
            VectorType::Sq2 => "sq2 numbers",
        };
        let (holds, length) = match self.dimensions {
            0 => (String::new(), ""),
            d => (
                format!(
                    "{} bytes ({d} {}) of ",
                    t.bytes(d),
                    match t {
                        VectorType::Float32 | VectorType::Float16 => "floats",
                        _ => "numbers",
                    }
                ),
                " of that length",
            ),
        };
        let write = match t {
            VectorType::Float32 => "vector_from_json('[...]') or bind a float32 blob",
            VectorType::Float16 => "vector16(?), from a JSON array or a float32 blob",
            VectorType::Int8 => "vector_int8(?), from a JSON array or its bytes",
            VectorType::Uint8 => "vector_uint8(?), from a JSON array or its bytes",
            VectorType::Bit => "vector_bit(?), from a JSON array or its packed bytes",
            VectorType::Sq8 => "vector_sq8(?), from a JSON array or a float32 blob",
            VectorType::Sq4 => "vector_sq4(?), from a JSON array or a float32 blob",
            VectorType::Sq2 => "vector_sq2(?), from a JSON array or a float32 blob",
        };
        fail(format!(
            "the vector column holds {holds}finite {numbers}, as a blob: write it with {write}{length}"
        ))
    }

    /// The numbers of a vector of either type, of the dimensions of the index.
    pub(super) fn numbers(&self, bytes: &[u8]) -> Result<Vec<f32>> {
        // first: a blob of another length may be large
        if form::dimensions(bytes) != Some(self.dimensions) {
            return Err(self.refused());
        }
        let v = form::decode(bytes)
            .filter(|v| v.iter().all(|x| x.is_finite()))
            .ok_or_else(|| self.refused())?;
        // distances in the graph are sums of `f32` squares (cosine vectors are made of length 1 before that)
        if !self.cosine() && v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>() > LONGEST_SQUARED
        {
            return Err(fail("a vector of length over 1e18 is too long for l2"));
        }
        Ok(v)
    }

    /// Takes the dimensions from the row `id`, or from any row, where the index has none yet.
    fn measure(&mut self, conn: &Connection, id: Option<i64>) -> Result<()> {
        let (vector, key, from) = self.parts();
        let one = id.map_or(String::new(), |id| format!("AND {key} = {id}"));
        let dimensions = conn
            .query_row(
                &format!(
                    "SELECT {vector} FROM {from} WHERE typeof({vector}) = 'blob' {one} LIMIT 1"
                ),
                [],
                |r| Ok(form::dimensions(r.get_ref(0)?.as_blob()?)),
            )
            .optional()?;
        // a blob that is no vector is refused where it is read
        self.dimensions = dimensions.flatten().unwrap_or(0);
        if self.dimensions > 0 {
            fits_codes(self.bits, self.dimensions)?;
            conn.execute(
                &format!(
                    "INSERT INTO main.{}_meta(k, v) VALUES('dimensions', ?1)",
                    self.p
                ),
                [self.dimensions as i64],
            )?;
        }
        Ok(())
    }

    /// The vector, the row's integer, and the tables they are read from. The columns are written with their table: a bare
    /// double-quoted name that is no column reads as a string.
    fn parts(&self) -> (String, String, String) {
        let (t, c, k) = (quoted(&self.table), quoted(&self.column), quoted(&self.key));
        match &self.keys {
            None => (format!("t.{c}"), format!("t.{k}"), format!("main.{t} AS t")),
            Some((keys, keyed)) => (
                format!("t.{c}"),
                format!("k.{k}"),
                format!(
                    "main.{} AS k JOIN main.{t} AS t ON t.{} = k.\"key\"",
                    quoted(keys),
                    quoted(keyed)
                ),
            ),
        }
    }

    pub(super) fn row_sql(&self) -> String {
        let (vector, id, from) = self.parts();
        format!("SELECT {vector} FROM {from} WHERE {id} = ?1")
    }

    /// Whether the table holds a vector under `id`.
    pub(super) fn there(&self, conn: &Connection, id: i64) -> Result<bool> {
        let (vector, key, from) = self.parts();
        conn.prepare_cached(&format!(
            "SELECT EXISTS (SELECT 1 FROM {from} WHERE {key} = ?1 AND {vector} IS NOT NULL)"
        ))?
        .query_row([id], |r| r.get(0))
    }

    pub(super) fn rows_sql(&self) -> String {
        let (vector, id, from) = self.parts();
        format!("SELECT {id}, {vector} FROM {from} WHERE {vector} IS NOT NULL")
    }

    fn row(&self, conn: &Connection, id: i64) -> Result<Option<Vec<f32>>> {
        let v = conn
            .prepare_cached(&self.row_sql())?
            .query_row([id], |r| self.floats(r.get_ref(0)?))
            .optional()?;
        Ok(v.flatten())
    }

    /// The vector of a row as numbers and as it is stored.
    fn row_and_bytes(&self, conn: &Connection, id: i64) -> Result<Option<(Vec<f32>, Vec<u8>)>> {
        let v = conn
            .prepare_cached(&self.row_sql())?
            .query_row([id], |r| {
                let value = r.get_ref(0)?;
                Ok(match self.floats(value)? {
                    Some(v) => Some((v, value.as_blob()?.to_vec())),
                    None => None,
                })
            })
            .optional()?;
        Ok(v.flatten())
    }

    /// Whether the row holds the vector of these bytes; `None` where it is not there.
    fn holds(&self, conn: &Connection, id: i64, bytes: &[u8]) -> Result<Option<bool>> {
        conn.prepare_cached(&self.row_sql())?
            .query_row([id], |r| {
                Ok(match r.get_ref(0)? {
                    ValueRef::Null => None,
                    v => Some(matches!(v, ValueRef::Blob(b) if b == bytes)),
                })
            })
            .optional()
            .map(Option::flatten)
    }
}

/// The state of the index that `conn` sees, and whether its graph has started.
pub(super) fn state(conn: &Connection, p: &str) -> Result<(Stamp, bool)> {
    conn.prepare_cached(&format!(
        "SELECT (SELECT v FROM main.{p}_meta WHERE k = 'incarnation'), ifnull(l.seq, 0), ifnull(l.token, 0), \
         EXISTS (SELECT 1 FROM main.{p}_meta WHERE k = 'center') \
         FROM (SELECT 1) LEFT JOIN (SELECT seq, token FROM main.{p}_log ORDER BY seq DESC LIMIT 1) AS l"
    ))?
    .query_row([], |r| Ok((Stamp { incarnation: r.get(0)?, seq: r.get(1)?, token: r.get(2)? }, r.get(3)?)))
}

fn words(b: &[u8]) -> impl Iterator<Item = u32> {
    b.as_chunks::<4>().0.iter().map(|c| u32::from_le_bytes(*c))
}

fn bytes(w: &[u32]) -> Vec<u8> {
    w.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn memory(e: std::collections::TryReserveError) -> Error {
    Error::SqliteFailure(
        ffi::Error::new(ffi::SQLITE_NOMEM),
        Some(format!("vector index: no memory for the graph ({e})")),
    )
}

/// The codes of an index whose graph has started.
fn coder(conn: &Connection, meta: &Meta) -> Result<Option<Arc<Coder>>> {
    let center: Option<Vec<u8>> = conn
        .prepare_cached(&format!(
            "SELECT v FROM main.{}_meta WHERE k = 'center'",
            meta.p
        ))?
        .query_row([], |r| r.get(0))
        .optional()?;
    let scale: Option<f64> = conn
        .prepare_cached(&format!(
            "SELECT v FROM main.{}_meta WHERE k = 'scale'",
            meta.p
        ))?
        .query_row([], |r| r.get(0))
        .optional()?;
    let Some((center, scale)) = center.zip(scale) else {
        return Ok(None);
    };
    let center = form::decode(&center).unwrap_or_default();
    let mut coder =
        Coder::new(meta.dimensions, meta.cosine(), center, scale, meta.bits).map_err(fail)?;
    if meta.bits.trained() {
        let saved: Vec<u8> = conn
            .prepare_cached(&format!(
                "SELECT v FROM main.{}_meta WHERE k = 'quantizer'",
                meta.p
            ))?
            .query_row([], |r| r.get(0))?;
        coder = coder.load(&saved).map_err(fail)?;
    }
    Ok(Some(Arc::new(coder)))
}

/// The whole index as `conn` sees it.
pub(super) fn load(conn: &Connection, meta: &Meta) -> Result<Store> {
    let p = &meta.p;
    let (stamp, _) = state(conn, p)?;
    let n = meta.bits.code_bytes(meta.dimensions);
    let mut store = Store::new(n, meta.graph);
    let mut q = conn.prepare_cached(&format!(
        "SELECT c.slot, c.id, c.code, l.links FROM main.{p}_code AS c LEFT JOIN main.{p}_link AS l USING (slot) ORDER BY c.slot"
    ))?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        let code = r.get_ref(2)?.as_blob()?;
        if code.len() != n {
            return Err(fail("a saved code of another dimension"));
        }
        let links = r.get_ref(3)?.as_blob_or_null()?.unwrap_or_default();
        store
            .place(r.get(0)?, r.get(1)?, code, words(links))
            .map_err(memory)?;
    }
    let mut q = conn.prepare_cached(&format!("SELECT n, slot, id FROM main.{p}_same"))?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        let id = r.get(2)?;
        store.join(r.get(1)?, id).map_err(memory)?;
        store.set_member(r.get(0)?, id).map_err(memory)?;
    }
    store.coder = coder(conn, meta)?;
    store.history = History::from(stamp.seq);
    store.stamp = stamp;
    Ok(store)
}

/// What the log entries after a state of a store changed.
struct Since {
    changes: Changes,
    /// the rows that left a node or were in one that was written, and the rows that are in their places
    had: HashSet<i64>,
    has: HashSet<i64>,
    /// how many rows the entries took out
    gone: usize,
}

/// Marks, among the slots of a log entry, one whose node was made or taken out.
const WRITTEN: u32 = SLOTS;

/// The log entries after `seq` as `conn` sees them, laid over `store`. `None` where the log does not reach back that far, is not
/// the one `store` was read from (a backup was restored over the file), or the graph was written as a whole: everything is to be
/// loaded. The work is that of the entries: of a node that stayed, only the rows that joined or left it are read.
fn since(conn: &Connection, meta: &Meta, store: &Store, seq: i64) -> Result<Option<Since>> {
    let p = &meta.p;
    // Entries go from the oldest on, and with a rollback from the newest on: while this one is there, so are all after it. A store from
    // before the first entry has no graph.
    let token: Option<i64> = conn
        .prepare_cached(&format!("SELECT token FROM main.{p}_log WHERE seq = ?1"))?
        .query_row([seq], |r| r.get(0))
        .optional()?;
    if token != Some(store.stamp.token) {
        return Ok(None);
    }
    let mut slots = BTreeSet::new();
    let mut written = BTreeSet::new();
    let mut members = BTreeSet::new();
    let mut gone = 0;
    let mut q = conn.prepare_cached(&format!(
        "SELECT slots, gone, members FROM main.{p}_log WHERE seq > ?1 ORDER BY seq"
    ))?;
    let mut rows = q.query([seq])?;
    while let Some(r) = rows.next()? {
        let Some(b) = r.get_ref(0)?.as_blob_or_null()? else {
            return Ok(None);
        };
        for word in words(b) {
            slots.insert(word & !WRITTEN);
            if word & WRITTEN != 0 {
                written.insert(word & !WRITTEN);
            }
        }
        gone += r.get::<_, i64>(1)? as usize;
        let numbers = r.get_ref(2)?.as_blob_or_null()?.unwrap_or_default();
        members.extend(
            numbers
                .as_chunks::<8>()
                .0
                .iter()
                .map(|n| i64::from_le_bytes(*n)),
        );
    }
    let mut changes = Changes::default();
    let (mut had, mut has) = (HashSet::new(), HashSet::new());
    let mut q = conn.prepare_cached(&format!(
        "SELECT c.id, c.code, l.links FROM main.{p}_code AS c LEFT JOIN main.{p}_link AS l USING (slot) WHERE c.slot = ?1"
    ))?;
    let mut same = conn.prepare_cached(&format!("SELECT id FROM main.{p}_same WHERE slot = ?1"))?;
    let mut links_of =
        conn.prepare_cached(&format!("SELECT links FROM main.{p}_link WHERE slot = ?1"))?;
    for slot in slots {
        // only its links changed, or rows of it, which are taken one by one below
        let view = View {
            store,
            changes: &changes,
        };
        if !written.contains(&slot) && view.code(slot).is_some() {
            let links = links_of
                .query_row([slot], |r| {
                    Ok(words(r.get_ref(0)?.as_blob()?).collect::<Vec<_>>())
                })
                .optional()?;
            if let Some(links) = links {
                changes.set_links(slot, links);
                continue;
            }
        }
        written.insert(slot);
        if slot != START
            && let Some(ids) = store.rows_of(slot)
        {
            had.extend(ids.iter());
        }
        let row = q
            .query_row([slot], |r| {
                let named = r.get(0)?;
                let node = Node {
                    ids: Ids::one(named),
                    named,
                    code: r.get_ref(1)?.as_blob()?.into(),
                };
                Ok((
                    node,
                    r.get_ref(2)?
                        .as_blob_or_null()?
                        .map(|b| words(b).collect::<Vec<_>>())
                        .unwrap_or_default(),
                ))
            })
            .optional()?;
        match row {
            Some((mut node, links)) if node.code.len() == meta.bits.code_bytes(meta.dimensions) => {
                let mut others = same.query([slot])?;
                while let Some(r) = others.next()? {
                    node.ids.add(r.get(0)?);
                }
                if slot != START {
                    has.extend(node.ids.iter());
                }
                changes.load(store, slot, Some(node), links);
            }
            Some(_) => return Err(fail("a saved code of another dimension")),
            None => changes.load(store, slot, None, Vec::new()),
        }
    }

    // the rows that the numbers stand for, as the store has them and as they are now: an id and its slot
    let (mut before, mut after) = (HashSet::new(), HashSet::new());
    let mut member =
        conn.prepare_cached(&format!("SELECT id, slot FROM main.{p}_same WHERE n = ?1"))?;
    let mut named =
        conn.prepare_cached(&format!("SELECT id FROM main.{p}_code WHERE slot = ?1"))?;
    for number in members {
        let (old, new) = if number > 0 {
            let old = store.member(number);
            let old = old.and_then(|id| Some((id, store.lookup(id)?)));
            let new: Option<(i64, u32)> = member
                .query_row([number], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            changes.member(number, new.map(|n| n.0));
            (old, new)
        } else {
            let slot = u32::try_from(-number).map_err(fail)?;
            let old = store.named(slot).map(|id| (id, slot));
            let new: Option<i64> = named.query_row([slot], |r| r.get(0)).optional()?;
            if let Some(id) = new {
                changes.rename(slot, id);
            }
            (old, new.map(|id| (id, slot)))
        };
        before.extend(old);
        after.extend(new);
    }
    had.extend(before.iter().map(|r| r.0));
    has.extend(after.iter().map(|r| r.0));
    // joins first: no node that stays is left without a row on the way
    for &(id, slot) in after.difference(&before) {
        if !written.contains(&slot) {
            changes.join(store, slot, id);
        }
    }
    for &(id, slot) in before.difference(&after) {
        if !written.contains(&slot) {
            changes.leave(store, slot, id);
        }
    }
    // these are saved already
    changes.take_touched();
    Ok(Some(Since {
        changes,
        had,
        has,
        gone,
    }))
}

/// By process too: a child of a fork must not use the reader connection that its parent opened.
type Registry = HashMap<(u32, PathBuf, (u64, u64), String), Weak<Shared>>;
static SHARED: LazyLock<Mutex<Registry>> = LazyLock::new(Default::default);

/// Held from before a `fork` until after it, in the parent and in the child: see [`lock_for_fork`].
pub struct ForkLock(#[allow(dead_code)] MutexGuard<'static, Registry>);

/// For a process that calls `fork`: a child that inherits the lock of the memory copies held by a thread it does not have would wait
/// for it for ever.
pub fn lock_for_fork() -> ForkLock {
    ForkLock(SHARED.lock())
}

/// Whether the database of `conn` is a file. One in memory has a name that is no file, or none.
fn on_file(conn: &Connection) -> bool {
    conn.path()
        .is_some_and(|p| !p.is_empty() && Path::new(p).is_file())
}

/// Which file is at `path`: another one that takes its place gets a memory copy of its own.
#[cfg(unix)]
fn file(path: &Path) -> Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(path).map_err(fail)?;
    Ok((m.dev(), m.ino()))
}

/// Windows does not let an open database file be replaced.
#[cfg(not(unix))]
fn file(_: &Path) -> Result<(u64, u64)> {
    Ok((0, 0))
}

/// What [`Shared::catch_up`] takes in.
enum Newer {
    All(Box<Store>),
    Writes(Box<Since>, Stamp),
}

/// The one memory copy of an index in this process.
pub(super) struct Shared {
    pub(super) store: Arc<RwLock<Store>>,
    /// brings the copy up to date: it sees committed writes only
    pub(super) reader: Mutex<Connection>,
}

impl Shared {
    pub(super) fn of(conn: &Connection, meta: &Meta) -> Result<Arc<Shared>> {
        let path = conn
            .path()
            .filter(|p| !p.is_empty())
            .ok_or_else(|| fail("the database must be a file"))?;
        let path = std::fs::canonicalize(path).map_err(fail)?;
        let mut all = SHARED.lock();
        let key = (
            std::process::id(),
            path.clone(),
            file(&path)?,
            meta.p.clone(),
        );
        if let Some(s) = all.get(&key).and_then(Weak::upgrade) {
            return Ok(s);
        }
        // not read-only, so that the last connection to close cleans up the log of the file as usual
        let reader = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        reader.busy_timeout(Duration::ZERO)?;
        reader.execute_batch("PRAGMA query_only = ON")?;
        let store = Store::new(meta.bits.code_bytes(meta.dimensions), meta.graph);
        let s = Arc::new(Shared {
            store: Arc::new(RwLock::new(store)),
            reader: Mutex::new(reader),
        });
        all.retain(|_, s| s.strong_count() > 0);
        all.insert(key, Arc::downgrade(&s));
        Ok(s)
    }

    /// Takes in what has been committed. Where that fails (the file is locked, the index is not committed yet, no memory) the copy
    /// stays behind, which every user of it allows for.
    pub(super) fn catch_up(&self, p: &str) {
        // only this function changes what the store holds, under the lock of `reader`; `forget` alone takes its stamp away
        let reader = self.reader.lock();
        let held = self.store.read().stamp;
        if reader.execute_batch("BEGIN").is_err() {
            return;
        }
        let new = self.newer(&reader, p, held);
        // before the store is locked for writing, which waits for the walks: no commit waits for them through this transaction
        let _ = reader.execute_batch("COMMIT");
        match new {
            Ok(None) => {}
            Ok(Some(new)) => {
                let mut store = self.store.write();
                if store.stamp != held {
                    return;
                }
                match new {
                    Newer::All(loaded) => *store = *loaded,
                    Newer::Writes(since, stamp) => {
                        let Since {
                            changes,
                            had,
                            has,
                            gone,
                        } = *since;
                        if store.apply(changes).is_err() {
                            store.stamp = Stamp::default();
                            return;
                        }
                        // A row that came and went between two of these calls was never in the copy, and its id is nowhere
                        // any more: a connection that is behind then compares every row.
                        if gone > had.difference(&has).count() {
                            store.history = History::from(stamp.seq);
                        } else {
                            for &id in had.union(&has) {
                                store.history.push(stamp.seq, id, KEPT as usize);
                            }
                        }
                        store.stamp = stamp;
                    }
                }
            }
            Err(_) => self.forget(),
        }
    }

    /// What `reader` sees that the store, at `held`, does not hold.
    fn newer(&self, reader: &Connection, p: &str, held: Stamp) -> Result<Option<Newer>> {
        // the metric and the dimensions are those of the data that is read here, not of the caller's transaction
        // an index that is not committed yet, or a locked file
        let Ok(meta) = Meta::read(reader, p.strip_prefix(PREFIX).unwrap_or(p)) else {
            return Ok(None);
        };
        let Ok((stamp, _)) = state(reader, p) else {
            return Ok(None);
        };
        if stamp == held {
            return Ok(None);
        }
        if stamp.incarnation == held.incarnation && stamp.seq > held.seq {
            // recursive: a `forget` that waits must not stop this transaction from ending
            let found = since(reader, &meta, &self.store.read_recursive(), held.seq)?;
            if let Some(found) = found {
                return Ok(Some(Newer::Writes(Box::new(found), stamp)));
            }
        }
        Ok(Some(Newer::All(Box::new(load(reader, &meta)?))))
    }

    /// The copy is loaded again the next time: after any error of a graph call.
    pub(super) fn forget(&self) {
        self.store.write().stamp = Stamp::default();
    }
}

/// What a writer has laid over the memory copy, or over a copy of its own.
pub(super) struct Open {
    /// `None`: over the shared copy
    pub(super) own: Option<Arc<RwLock<Store>>>,
    /// the changes are all of those after this write of the store below
    pub(super) since: i64,
    pub(super) changes: Changes,
    /// the state that the two together are
    pub(super) stamp: Stamp,
}

impl Open {
    /// Whether what a connection holds is of use: it still is the state `stamp` over `store` (its own writes, nothing rolled back
    /// since), and `store`, the shared copy, has not taken all of it in yet.
    pub(super) fn is(&self, stamp: Stamp, store: &Store) -> bool {
        self.stamp == stamp
            && store.stamp != stamp
            && (self.own.is_some()
                || (store.stamp.incarnation == stamp.incarnation
                    && self.since <= store.stamp.seq
                    && store.stamp.seq <= stamp.seq))
    }

    /// The changes that make `store`, which is at or behind `stamp`, what `conn` sees. `None` where only a load of the whole index
    /// does.
    pub(super) fn over(
        conn: &Connection,
        meta: &Meta,
        store: &Store,
        stamp: Stamp,
    ) -> Result<Option<Open>> {
        if store.stamp.incarnation != stamp.incarnation || store.stamp.seq > stamp.seq {
            return Ok(None);
        }
        let since_seq = store.stamp.seq;
        let changes = if store.stamp == stamp {
            Changes::default()
        } else {
            match since(conn, meta, store, since_seq)? {
                Some(since) => since.changes,
                None => return Ok(None),
            }
        };
        Ok(Some(Open {
            own: None,
            since: since_seq,
            changes,
            stamp,
        }))
    }
}

/// The connection's handle on an index, and its memory copy brought up to date.
pub(super) fn used<'a>(
    conn: &Connection,
    meta: &Meta,
    used: &'a mut HashMap<String, Used>,
) -> Result<&'a mut Used> {
    // the shared copy is read through a connection of its own, which an exclusive lock shuts out: every write would load the
    // whole graph
    let exclusive: bool = conn
        .prepare_cached("SELECT locking_mode = 'exclusive' FROM temp.pragma_locking_mode('main')")?
        .query_row([], |r| r.get(0))?;
    if exclusive {
        return Err(fail(
            "an index cannot be used with PRAGMA locking_mode = EXCLUSIVE",
        ));
    }
    if !used.contains_key(&meta.p) {
        let shared = Shared::of(conn, meta)?;
        used.insert(meta.p.clone(), Used { shared, open: None });
    }
    let u = used.get_mut(&meta.p).ok_or_else(|| fail("no index"))?;
    u.shared.catch_up(&meta.p);
    Ok(u)
}

/// Notes the row that the trigger left in the meta table as one that waits for [`flush`], and refuses a vector that the index cannot
/// hold. With NULL for a row the table is looked at as a whole, to start the graph. Called inside the write that changed the row.
pub(super) fn write_row(conn: &Connection, session: &Session, name: &str) -> Result<()> {
    if conn.transaction_state(Some("main"))? != TransactionState::Write {
        return Err(fail(format!(
            "index '{name}' is written only by its triggers, in the main database"
        )));
    }
    let mut meta = Meta::read(conn, name)?;
    let id: Option<i64> = conn
        .prepare_cached(&format!(
            "DELETE FROM main.{}_meta WHERE k = 'row' RETURNING v",
            meta.p
        ))?
        .query_row([], |r| r.get(0))
        .optional()?
        .ok_or_else(|| {
            fail(format!(
                "the written table has an index '{name}' of an attached database: an index is written only in the main database"
            ))
        })?;
    if meta.dimensions == 0 {
        meta.measure(conn, id)?;
    }
    let Some(id) = id else {
        let (stamp, _) = state(conn, &meta.p)?;
        // in memory no graph is started, but each vector that the table holds is looked at, and a wrong one refused
        let open = start(conn, &meta, stamp, None, session.tuning)?;
        if open.is_some() {
            used(conn, &meta, &mut session.used.lock())?.open = open;
            listen(conn)?;
        }
        return Ok(());
    };
    meta.row(conn, id)?;
    // In memory every search compares all rows. A copy of a file there has the graph of the file, which nothing would keep in step.
    if !on_file(conn) {
        return match state(conn, &meta.p)? {
            (_, true) => Err(fail("the database must be a file")),
            _ => Ok(()),
        };
    }
    conn.prepare_cached(&format!(
        "INSERT INTO main.{}_wait(id, writes) VALUES(?1, 1) ON CONFLICT(id) DO UPDATE SET writes = writes + 1",
        meta.p
    ))?
    .execute([id])?;
    if session.wait(conn, name)? {
        flush(conn, session, name)?;
    }
    Ok(())
}

/// The rows that wait for the end of the transaction that wrote them.
pub(super) fn waiting(conn: &Connection, meta: &Meta) -> Result<Vec<i64>> {
    conn.prepare_cached(&format!("SELECT id FROM main.{}_wait ORDER BY id", meta.p))?
        .query_map([], |r| r.get(0))?
        .collect()
}

/// Puts the rows that wait into the graph as the table has them now, all together: the node of each is made, replaced, or taken out.
/// Before the graph has started they are counted, and they may start it.
pub(super) fn flush(conn: &Connection, session: &Session, name: &str) -> Result<()> {
    // An index that was dropped, or that no longer follows its table, which its searches and writes refuse: what waits stays there.
    let meta = match Meta::read(conn, name) {
        Ok(meta) => meta,
        Err(Error::UserFunctionError(_)) => return Ok(()),
        // an interrupt, or a file that cannot be read
        Err(e) => return Err(e),
    };
    let ids = waiting(conn, &meta)?;
    if ids.is_empty() {
        return Ok(());
    }
    let writes: i64 = conn
        .prepare_cached(&format!("SELECT sum(writes) FROM main.{}_wait", meta.p))?
        .query_row([], |r| r.get(0))?;
    conn.prepare_cached(&format!("DELETE FROM main.{}_wait", meta.p))?
        .execute([])?;
    let mut held = session.used.lock();
    let u = used(conn, &meta, &mut held)?;
    let (stamp, started) = state(conn, &meta.p)?;
    if started {
        return put(conn, &meta, u, stamp, &ids, writes as u64, session.tuning);
    }
    // the vectors that were counted for these rows go with them, and vectors of their own come anew
    uncount(conn, &meta, &ids)?;
    for id in ids {
        if let Some(v) = meta.row(conn, id)? {
            let v = prepare(v, meta.cosine());
            u.open = start(conn, &meta, stamp, Some((id, &v)), session.tuning)?;
            // over all rows of the table, these too
            if u.open.is_some() {
                break;
            }
        }
    }
    Ok(())
}

/// Takes out of `first` the rows `ids`, and each row that REPLACE took out of the table without a trigger.
fn uncount(conn: &Connection, meta: &Meta, ids: &[i64]) -> Result<()> {
    let counted: Vec<i64> = conn
        .prepare_cached(&format!("SELECT id FROM main.{}_first", meta.p))?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_>>()?;
    let mut remove =
        conn.prepare_cached(&format!("DELETE FROM main.{}_first WHERE id = ?1", meta.p))?;
    for other in counted {
        if ids.binary_search(&other).is_ok() || !meta.there(conn, other)? {
            remove.execute([other])?;
        }
    }
    Ok(())
}

/// A row can leave the table without a trigger: REPLACE on a unique column removes the row that is in the way, and runs no delete
/// trigger unless the connection that writes has `recursive_triggers`. So for each write the next [`SWEEP`] rows of the graph are
/// looked at, first those that `P_code` names, by slot, then those of `P_same`, by number: the rows that are gone stay at most
/// about a seventh of those that are there. Gives those that are gone.
fn sweep(conn: &Connection, meta: &Meta, view: View<'_>, writes: u64) -> Result<Vec<i64>> {
    let p = &meta.p;
    let saved = |k: &str| -> Result<i64> {
        conn.prepare_cached(&format!("SELECT v FROM main.{p}_meta WHERE k = ?1"))?
            .query_row([k], |r| r.get(0))
            .optional()
            .map(|v| v.unwrap_or(0))
    };
    // the next slot, and once all were looked at, the number of the last row of `P_same`: neither names a row
    let mut next = saved("swept")?;
    let mut at = saved("swept_same")?;
    let mut gone = Vec::new();
    // all but the start point
    let slots = i64::from(view.end() - START - 1);
    // no row twice for one write
    let rows = slots as u64 + (view.len() - view.nodes()) as u64;
    let mut looks = writes.saturating_mul(SWEEP.into()).min(rows);
    let mut named =
        conn.prepare_cached(&format!("SELECT id FROM main.{p}_code WHERE slot = ?1"))?;
    let mut others = conn.prepare_cached(&format!(
        "SELECT n, id FROM main.{p}_same WHERE n > ?1 ORDER BY n LIMIT ?2"
    ))?;
    while looks > 0 {
        if next < slots {
            let id: Option<i64> = named
                .query_row([i64::from(START) + 1 + next], |r| r.get(0))
                .optional()?;
            if let Some(id) = id
                && !meta.there(conn, id)?
            {
                gone.push(id);
            }
            (looks, next) = (looks - 1, next + 1);
            continue;
        }
        let limit = looks.min(SWEEP.into());
        let found: Vec<(i64, i64)> = others
            .query_map(params![at, limit as i64], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_>>()?;
        for &(n, id) in &found {
            if !meta.there(conn, id)? {
                gone.push(id);
            }
            at = n;
        }
        looks -= found.len() as u64;
        if (found.len() as u64) < limit {
            (next, at) = (0, 0);
        }
    }
    conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO main.{p}_meta(k, v) VALUES('swept', ?1), ('swept_same', ?2)"
    ))?
    .execute([next, at])?;
    Ok(gone)
}

/// The FNV-1a hash of a vector's bytes. It is saved, so that it must stay the same from one version to the next.
fn hash_of(bytes: &[u8]) -> i64 {
    let h = bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3)
    });
    h.cast_signed()
}

/// The slot of the node of the vector of these bytes, by a row of it that is none of `written`, which are being written anew.
/// The rows that are gone on the way are put into `gone`, so that no later write looks at them again.
fn node_of(
    conn: &Connection,
    meta: &Meta,
    view: View<'_>,
    bytes: &[u8],
    written: &[i64],
    gone: &mut Vec<i64>,
) -> Result<Option<u32>> {
    let slots: Vec<u32> = conn
        .prepare_cached(&format!(
            "SELECT slot FROM main.{}_hash WHERE hash = ?1",
            meta.p
        ))?
        .query_map([hash_of(bytes)], |r| r.get(0))?
        .collect::<Result<_>>()?;
    for slot in slots {
        let Some(ids) = view.ids(slot) else { continue };
        for id in ids.iter() {
            if written.binary_search(&id).is_ok() {
                continue;
            }
            match meta.holds(conn, id, bytes)? {
                Some(true) => return Ok(Some(slot)),
                // another vector with the same hash
                Some(false) => break,
                // the row is gone: the next one of the node says what it holds
                None => gone.push(id),
            }
        }
    }
    Ok(None)
}

/// Where a written row goes: to the node of a slot, or to a new one, by its number.
#[derive(Clone, Copy)]
enum To {
    Node(u32),
    New(usize),
}

/// Brings the graph, which is at `stamp`, up to what the table holds for the rows `ids`, which are in order, and saves what that
/// changed.
fn put(
    conn: &Connection,
    meta: &Meta,
    u: &mut Used,
    stamp: Stamp,
    ids: &[i64],
    writes: u64,
    tuning: Tuning,
) -> Result<()> {
    let shared = u.shared.clone();
    let held = {
        let base = shared.store.read();
        match u.open.take().filter(|o| o.is(stamp, &base)) {
            Some(open) => Some(open),
            None => Open::over(conn, meta, &base, stamp)?,
        }
    };
    let mut open = match held {
        Some(open) => open,
        // nothing to lay over the shared copy: a copy of this connection's own
        None => {
            let own = Arc::new(RwLock::new(load(conn, meta)?));
            Open {
                own: Some(own),
                since: stamp.seq,
                changes: Changes::default(),
                stamp,
            }
        }
    };
    let store = open.own.clone().unwrap_or_else(|| shared.store.clone());
    let coder = match store.read().coder.clone() {
        Some(c) => c,
        None => coder(conn, meta)?.ok_or_else(|| fail("the graph has not started"))?,
    };
    let mut written = Vec::with_capacity(ids.len());
    let mut gone = Vec::new();
    let mut join = Vec::new();
    let mut new: Vec<graph::New> = Vec::new();
    // the first row of each vector that was met here, by its hash, and where it goes
    let mut met: HashMap<i64, Vec<(i64, To)>> = HashMap::new();
    for &id in ids {
        let Some((v, bytes)) = meta.row_and_bytes(conn, id)? else {
            gone.push(id);
            continue;
        };
        written.push(id);
        let hash = hash_of(&bytes);
        let mut to = None;
        for &(row, at) in met.get(&hash).into_iter().flatten() {
            if meta.holds(conn, row, &bytes)? == Some(true) {
                to = Some(at);
                break;
            }
        }
        match to {
            Some(To::Node(slot)) => join.push((slot, id)),
            Some(To::New(i)) => new[i].ids.add(id),
            None => {
                let view = View {
                    store: &store.read(),
                    changes: &open.changes,
                };
                let to = match node_of(conn, meta, view, &bytes, ids, &mut gone)? {
                    Some(slot) => {
                        join.push((slot, id));
                        To::Node(slot)
                    }
                    None => {
                        let code = coder.encode(&prepare(v, meta.cosine())).map_err(fail)?;
                        let ids = Ids::one(id);
                        new.push(graph::New { ids, code, hash });
                        To::New(new.len() - 1)
                    }
                };
                met.entry(hash).or_default().push((id, to));
            }
        }
    }
    {
        // the copy is let go before the graph is written: a write that fails takes it for itself
        let view = View {
            store: &store.read(),
            changes: &open.changes,
        };
        gone.extend(sweep(conn, meta, view, writes)?);
    }
    // a row that was written and is gone is found by both
    gone.sort_unstable();
    gone.dedup();
    let done = graph::write(
        &store,
        &mut open.changes,
        &coder,
        &gone,
        &written,
        &join,
        new,
        threads(tuning),
        &mut || conn.is_interrupted(),
    );
    let gone = done.map_err(|e| {
        shared.forget();
        of_graph(conn, e)
    })?;
    let touched = open.changes.take_touched();
    if touched.slots.is_empty() {
        u.open = Some(open);
        return Ok(());
    }
    let (slots, members) = save(
        conn,
        &meta.p,
        View {
            store: &store.read(),
            changes: &open.changes,
        },
        &touched,
    )?;
    let seq = stamp.seq + ids.len() as i64;
    // a write of more rows than are kept is one that a copy behind it loads as a whole
    let kept = ids.len() as i64 <= KEPT;
    let slots = kept.then(|| bytes(&slots));
    let members: Option<Vec<u8>> = (kept && !members.is_empty())
        .then(|| members.iter().flat_map(|n| n.to_le_bytes()).collect());
    let token = log(conn, &meta.p, seq, slots, gone, members)?;
    conn.prepare_cached(&format!("DELETE FROM main.{}_log WHERE seq <= ?1", meta.p))?
        .execute([seq - KEPT])?;
    open.stamp = Stamp {
        seq,
        token,
        ..stamp
    };
    let rows = View {
        store: &store.read(),
        changes: &open.changes,
    }
    .nodes();
    u.open = match retrain(
        conn,
        meta,
        &coder,
        rows,
        ids.len() as u64,
        open.stamp,
        tuning,
    )? {
        Some(anew) => anew,
        None => Some(open),
    };
    Ok(())
}

/// After `written` more rows of a graph of `rows` nodes at `stamp`: where that is time to look, and the mean of the rows is
/// farther from that of the rows that `coder` was trained on than the rows are from their own mean, the graph is made anew
/// from the table, center, scale, and quantizer too. New codes alone would not do: the links that were made by codes that say
/// little of the rows lead nowhere in particular. `None` where the graph is left as it is; else what [`start`] gives.
fn retrain(
    conn: &Connection,
    meta: &Meta,
    coder: &Coder,
    rows: usize,
    written: u64,
    stamp: Stamp,
    tuning: Tuning,
) -> Result<Option<Option<Open>>> {
    if !meta.bits.trained() {
        return Ok(None);
    }
    let p = &meta.p;
    let mut count = conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO main.{p}_meta(k, v) VALUES('changed', ?1)"
    ))?;
    let changed: u64 = conn
        .prepare_cached(&format!("SELECT v FROM main.{p}_meta WHERE k = 'changed'"))?
        .query_row([], |r| r.get::<_, i64>(0))
        .optional()?
        .unwrap_or(0) as u64
        + written;
    if changed < LOOK_EVERY.0.max(rows as u64 / LOOK_EVERY.1) {
        count.execute([changed as i64])?;
        return Ok(None);
    }
    count.execute([0])?;
    // a quantizer is trained on no fewer rows than a graph starts with
    // and on no fewer vectors that are apart: where the table holds fewer, the graph stays as it is
    if rows < START_AT
        || !moved_away(conn, meta, coder)?
        || first_apart(conn, meta)?.ids.len() < START_AT
    {
        return Ok(None);
    }
    for table in ["code", "link", "same", "hash"] {
        conn.execute(&format!("DELETE FROM main.{p}_{table}"), [])?;
    }
    // without `center` there is no graph, and `start` makes one
    conn.execute(
        &format!("DELETE FROM main.{p}_meta WHERE k IN ('center', 'scale', 'quantizer')"),
        [],
    )?;
    start(conn, meta, stamp, None, tuning).map(Some)
}

/// Whether the mean of [`SAMPLE`] rows of the graph, spread over its slots, is farther from that of the rows that `coder` was
/// trained on than they are from it.
fn moved_away(conn: &Connection, meta: &Meta, coder: &Coder) -> Result<bool> {
    let p = &meta.p;
    let last: i64 = conn
        .prepare_cached(&format!("SELECT ifnull(max(slot), 0) FROM main.{p}_code"))?
        .query_row([], |r| r.get(0))?;
    let first = i64::from(START) + 1;
    let slots = (last - i64::from(START)).max(0) as usize;
    let take = slots.min(SAMPLE);
    // the next slot that holds a node: after deletes many hold none, and those can be every one that a fixed stride names
    let mut named = conn.prepare_cached(&format!(
        "SELECT slot, id FROM main.{p}_code WHERE slot >= ?1 ORDER BY slot LIMIT 1"
    ))?;
    let mut seen = 0;
    let (mut mean, mut squares, mut n) = (vec![0.0f64; meta.dimensions], 0.0f64, 0usize);
    // in u64: a row's number times the slots can be more than a usize of 32 bits holds
    let bound = |i: usize| (i as u64 * slots as u64 / take as u64) as usize;
    for i in 0..take {
        let (from, to) = (bound(i), bound(i + 1));
        let slot = first + (from + (i.wrapping_mul(2_654_435_761) >> 16) % (to - from)) as i64;
        let next: Option<(i64, i64)> = named
            .query_row([slot], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        if let Some((slot, id)) = next
            && slot > seen
            && let Some(v) = meta.row(conn, id)?
        {
            seen = slot;
            for (sum, x) in mean.iter_mut().zip(coder.moved(&prepare(v, meta.cosine()))) {
                *sum += f64::from(x);
                squares += f64::from(x).powi(2);
            }
            n += 1;
        }
    }
    if n == 0 {
        return Ok(false);
    }
    mean.iter_mut().for_each(|x| *x /= n as f64);
    let spread = squares / n as f64 - mean.iter().map(|x| x * x).sum::<f64>();
    let mean: Vec<f32> = mean.iter().map(|&x| x as f32).collect();
    coder.left_behind(&mean, spread).map_err(fail)
}

/// Saves what the codes of the graph are made with.
fn keep_coder(conn: &Connection, p: &str, coder: &Coder) -> Result<()> {
    let mut keep = conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO main.{p}_meta(k, v) VALUES(?1, ?2)"
    ))?;
    keep.execute(params!["center", form::float32(coder.center())])?;
    keep.execute(params!["scale", coder.scale()])?;
    if let Some(quantizer) = coder.quantizer().map_err(fail)? {
        keep.execute(params!["quantizer", quantizer])?;
    }
    Ok(())
}

/// Writes the entry of the log that takes the index to `seq`, and gives its token.
fn log(
    conn: &Connection,
    p: &str,
    seq: i64,
    slots: Option<Vec<u8>>,
    gone: usize,
    members: Option<Vec<u8>>,
) -> Result<i64> {
    conn.prepare_cached(&format!(
        "INSERT INTO main.{p}_log(seq, token, slots, gone, members) VALUES(?1, random(), ?2, ?3, ?4) RETURNING token"
    ))?
    .query_row(params![seq, slots, gone as i64, members], |r| r.get(0))
}

fn threads(tuning: Tuning) -> usize {
    match tuning.build_threads {
        0 => std::thread::available_parallelism().map_or(1, |n| n.get().min(THREADS)),
        n => n,
    }
}

/// An error of the graph; an interrupt as SQLite says it of its own statements.
fn of_graph(conn: &Connection, e: impl std::fmt::Display) -> Error {
    if conn.is_interrupted() {
        Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_INTERRUPT), None)
    } else {
        fail(e)
    }
}

/// Writes what was touched as the view has it, and gives what the log says of it: the slots, marked where their node was made or
/// taken out, and the numbers of the rows that joined or left a node.
fn save(
    conn: &Connection,
    p: &str,
    view: View<'_>,
    touched: &Touched,
) -> Result<(Vec<u32>, Vec<i64>)> {
    let prepared = |sql: &str| conn.prepare_cached(&sql.replace("P_", &format!("main.{p}_")));
    let run = |sql: &str, with: &[&dyn ToSql]| prepared(sql)?.execute(with);
    let mut members: Vec<i64> = Vec::new();
    let add = |members: &mut Vec<i64>, slot: u32, id: i64| -> Result<()> {
        let n = prepared("INSERT INTO P_same(slot, id) VALUES(?1, ?2) RETURNING n")?
            .query_row(params![slot, id], |r| r.get(0))?;
        members.push(n);
        Ok(())
    };
    let clear = |members: &mut Vec<i64>, slot: u32| -> Result<()> {
        let mut q = prepared("DELETE FROM P_same WHERE slot = ?1 RETURNING n")?;
        let mut rows = q.query([slot])?;
        while let Some(r) = rows.next()? {
            members.push(r.get(0)?);
        }
        Ok(())
    };
    let mut slots = Vec::with_capacity(touched.slots.len());
    let mut list = Vec::new();
    for &(slot, row_changed) in &touched.slots {
        let Some((ids, code)) = view.ids(slot).zip(view.code(slot)) else {
            for table in ["code", "link", "hash"] {
                run(&format!("DELETE FROM P_{table} WHERE slot = ?1"), &[&slot])?;
            }
            clear(&mut members, slot)?;
            slots.push(slot | WRITTEN);
            continue;
        };
        let hash = touched.made.get(&slot);
        let written = hash.is_some() || row_changed && slot == START;
        slots.push(if written { slot | WRITTEN } else { slot });
        if written {
            run(
                "INSERT OR REPLACE INTO P_code(slot, id, code) VALUES(?1, ?2, ?3)",
                &[&slot, &ids.first(), &code],
            )?;
        }
        if let Some(hash) = hash {
            run(
                "INSERT OR REPLACE INTO P_hash(slot, hash) VALUES(?1, ?2)",
                &[&slot, hash],
            )?;
            clear(&mut members, slot)?;
            for id in ids.iter().skip(1) {
                add(&mut members, slot, id)?;
            }
        }
        view.links(slot, &mut list);
        run(
            "INSERT OR REPLACE INTO P_link(slot, links) VALUES(?1, ?2)",
            &[&slot, &bytes(&list)],
        )?;
    }
    // the nodes that were there before, one row at a time: a node may have very many
    for &(slot, id, joined) in &touched.moves {
        if touched.made.contains_key(&slot) || view.code(slot).is_none() {
            continue;
        }
        if joined {
            add(&mut members, slot, id)?;
            continue;
        }
        let n: Option<i64> =
            prepared("DELETE FROM P_same WHERE slot = ?1 AND id = ?2 RETURNING n")?
                .query_row(params![slot, id], |r| r.get(0))
                .optional()?;
        match n {
            Some(n) => members.push(n),
            // it is the one that `P_code` names: another takes its place
            None => {
                let (n, next): (i64, i64) = prepared(
                    "DELETE FROM P_same WHERE n = (SELECT n FROM P_same WHERE slot = ?1 ORDER BY id LIMIT 1) RETURNING n, id",
                )?
                .query_row([slot], |r| Ok((r.get(0)?, r.get(1)?)))?;
                run("UPDATE P_code SET id = ?2 WHERE slot = ?1", &[&slot, &next])?;
                members.extend([n, -i64::from(slot)]);
            }
        }
    }
    Ok((slots, members))
}

fn hash(v: &[f32]) -> u64 {
    let mut h = DefaultHasher::new();
    for x in v {
        x.to_bits().hash(&mut h);
    }
    h.finish()
}

/// The largest squared length of an l2 vector: the square of the distance of two such is within `f32`.
const LONGEST_SQUARED: f64 = 1e36;

/// Whether `v` is far enough from each of `others`, vectors of its length one after another, to count for the start of the graph:
/// a graph started on rows that are nearly the same has little to go by. For cosine, a distance over 0.0001. For l2, where there
/// is no scale but that of the numbers: a distance over a thousandth of the middle distance from `v` to the others, which one row
/// far out does not move, and over a hundred-thousandth of the length, below which `f32` numbers hold little but rounding.
fn apart_from_all(others: &[f32], v: &[f32], cosine: bool) -> bool {
    let square = |a: &[f32]| a.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>();
    let between: Vec<f64> = others
        .chunks_exact(v.len())
        .map(|o| {
            o.iter()
                .zip(v)
                .map(|(a, b)| (f64::from(*a) - f64::from(*b)).powi(2))
                .sum()
        })
        .collect();
    if cosine {
        // of unit vectors, twice the cosine distance
        return between.iter().all(|d| *d > 2e-4);
    }
    let mut sorted = between.clone();
    let usual = if sorted.is_empty() {
        0.0
    } else {
        let half = (sorted.len() - 1) / 2;
        *sorted.select_nth_unstable_by(half, f64::total_cmp).1
    };
    let length = square(v);
    between
        .iter()
        .zip(others.chunks_exact(v.len()))
        .all(|(d, o)| *d > 1e-6 * usual && *d > 1e-10 * length.max(square(o)))
}

/// The first vectors of the table that are apart, no more than a graph starts with, their rows, and the number of rows with
/// a vector.
struct Apart {
    vectors: Vec<f32>,
    ids: Vec<i64>,
    rows_held: usize,
}

fn first_apart(conn: &Connection, meta: &Meta) -> Result<Apart> {
    let cosine = meta.cosine();
    let mut apart = Apart {
        vectors: Vec::new(),
        ids: Vec::new(),
        rows_held: 0,
    };
    let mut q = conn.prepare(&meta.rows_sql())?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        let Some(v) = meta.floats(r.get_ref(1)?)? else {
            continue;
        };
        apart.rows_held += 1;
        if apart.ids.len() < START_AT {
            let v = prepare(v, cosine);
            if apart_from_all(&apart.vectors, &v, cosine) {
                apart.vectors.extend(v);
                apart.ids.push(r.get(0)?);
            }
        }
    }
    Ok(apart)
}

/// Whether the row at `at` is the one that a quantizer is trained on of its interval of `every` rows. Its place in the interval
/// differs from one interval to the next, so that rows which come at a stride are not all passed over, and is the same each time.
fn taken(at: usize, every: usize) -> bool {
    let (at, every) = (at as u64, every as u64);
    ((at / every).wrapping_mul(2_654_435_761) >> 16) % every == at % every
}

/// Before the graph has started: counts `vector`, a row that was just written, or looks at the table; starts the graph once the table
/// holds [`START_AT`] vectors that are apart. The vectors counted so far are kept in `first`, so that a write compares with them and
/// looks at the table only when they are enough.
fn start(
    conn: &Connection,
    meta: &Meta,
    stamp: Stamp,
    row: Option<(i64, &[f32])>,
    tuning: Tuning,
) -> Result<Option<Open>> {
    let (p, cosine) = (&meta.p, meta.cosine());
    if let Some((id, v)) = row {
        let mut q = conn.prepare_cached(&format!("SELECT v FROM main.{p}_first"))?;
        let mut rows = q.query([])?;
        let mut others = Vec::new();
        while let Some(r) = rows.next()? {
            let b = r.get_ref(0)?.as_blob()?;
            others.extend(form::decode(b).unwrap_or_default());
        }
        if !apart_from_all(&others, v, cosine) {
            return Ok(None);
        }
        if others.len() / v.len() + 1 < START_AT {
            keep(conn, p, id, v)?;
            return Ok(None);
        }
    }
    let Apart {
        vectors: first,
        ids: first_ids,
        rows_held,
    } = first_apart(conn, meta)?;
    let counted = first_ids.len();
    conn.execute(&format!("DELETE FROM main.{p}_first"), [])?;
    // no vector at all: the index may not have its dimensions yet
    if counted == 0 || !on_file(conn) {
        return Ok(None);
    }
    if counted < START_AT {
        for (v, id) in first.chunks_exact(meta.dimensions).zip(first_ids) {
            keep(conn, p, id, v)?;
        }
        return Ok(None);
    }

    // the sample: the first vectors that are apart, and rows spread over the table, none twice
    let mut seen: HashSet<u64> = first.chunks_exact(meta.dimensions).map(hash).collect();
    let mut sample = first;
    let wanted = if meta.bits.trained() {
        TRAINING.min(TRAINING_BYTES / (meta.dimensions * size_of::<f32>())) - START_AT
    } else {
        SAMPLE
    };
    let every = rows_held.div_ceil(wanted).max(1);
    let mut q = conn.prepare(&meta.rows_sql())?;
    let mut rows = q.query([])?;
    let trained = meta.bits.trained();
    let mut at = 0usize;
    while let Some(r) = rows.next()? {
        let Some(v) = meta.floats(r.get_ref(1)?)? else {
            continue;
        };
        let take = if trained {
            taken(at, every)
        } else {
            at.is_multiple_of(every)
        };
        if take {
            let v = prepare(v, meta.cosine());
            if seen.insert(hash(&v)) {
                sample.extend(v);
            }
        }
        at += 1;
    }
    drop(rows);

    let (middle, usual) = graph::middle(&sample, meta.dimensions, cosine).map_err(fail)?;
    let scale = 1.0 / usual;
    let mut coder =
        Coder::new(meta.dimensions, cosine, middle.clone(), scale, meta.bits).map_err(fail)?;
    if meta.bits.trained() {
        coder = coder.train(sample).map_err(fail)?;
    }
    let coder = Arc::new(coder);
    let start = Node {
        ids: Ids::one(0),
        named: 0,
        code: coder.encode(&middle).map_err(fail)?,
    };
    let store = Arc::new(RwLock::new(Store::new(
        meta.bits.code_bytes(meta.dimensions),
        meta.graph,
    )));
    let mut changes = Changes::default();
    changes.put(START, start);
    store
        .write()
        .apply(std::mem::take(&mut changes))
        .map_err(memory)?;
    // the rows as codes, in parts so that the changes never hold much; the vectors are not kept. What the graph does not change
    // is saved at once: a node and the hash of its vector, and the other rows of it
    let mut node_row = conn.prepare(&format!(
        "INSERT OR REPLACE INTO main.{p}_code(slot, id, code) VALUES(?1, ?2, ?3)"
    ))?;
    let mut hash_row = conn.prepare(&format!(
        "INSERT OR REPLACE INTO main.{p}_hash(slot, hash) VALUES(?1, ?2)"
    ))?;
    let mut same_row = conn.prepare(&format!(
        "INSERT INTO main.{p}_same(slot, id) VALUES(?1, ?2)"
    ))?;
    let mut rows = q.query([])?;
    let mut slot = START;
    // the node of each vector, by its hash, or by the next number that is free where two vectors have one hash
    let mut nodes: HashMap<i64, u32> = HashMap::new();
    // the rows that the changes hold: a copy is held there too, so the parts are counted in rows and not in nodes
    let mut staged = 0;
    while let Some(r) = rows.next()? {
        if staged == 4096 {
            store
                .write()
                .apply(std::mem::take(&mut changes))
                .map_err(memory)?;
            staged = 0;
        }
        let id: i64 = r.get(0)?;
        let value = r.get_ref(1)?;
        let Some(v) = meta.floats(value)? else {
            continue;
        };
        let bytes = value.as_blob()?;
        let hash = hash_of(bytes);
        staged += 1;
        let mut key = hash;
        let found = loop {
            let Some(&node) = nodes.get(&key) else {
                break None;
            };
            let first = View {
                store: &store.read(),
                changes: &changes,
            }
            .ids(node)
            .map(|ids| ids.first());
            if let Some(first) = first
                && meta.holds(conn, first, bytes)? == Some(true)
            {
                break Some(node);
            }
            key = key.wrapping_add(1);
        };
        if let Some(node) = found {
            changes.join(&store.read(), node, id);
            same_row.execute(params![node, id])?;
            continue;
        }
        let code = coder.encode(&prepare(v, meta.cosine())).map_err(fail)?;
        slot += 1;
        if slot >= SLOTS {
            return Err(fail(graph::FULL));
        }
        node_row.execute(params![slot, id, &*code])?;
        hash_row.execute(params![slot, hash])?;
        let node = Node {
            ids: Ids::one(id),
            named: id,
            code,
        };
        changes.put(slot, node);
        nodes.insert(key, slot);
    }
    drop(rows);
    drop(nodes);
    store
        .write()
        .apply(std::mem::take(&mut changes))
        .map_err(memory)?;
    graph::build(&store, &coder, threads(tuning), &mut || {
        conn.is_interrupted()
    })
    .map_err(|e| of_graph(conn, e))?;

    {
        let store = store.read();
        let view = View {
            store: &store,
            changes: &changes,
        };
        // the links of all, and the start point, which is not saved yet
        let all = Touched {
            slots: (START..view.end()).map(|s| (s, s == START)).collect(),
            ..Touched::default()
        };
        save(conn, p, view, &all)?;
    }
    keep_coder(conn, p, &coder)?;
    let token = log(conn, p, stamp.seq + 1, None, 0, None)?;
    let stamp = Stamp {
        seq: stamp.seq + 1,
        token,
        ..stamp
    };
    {
        let mut s = store.write();
        s.coder = Some(coder);
        s.stamp = stamp;
        s.history = History::from(stamp.seq);
    }
    Ok(Some(Open {
        own: Some(store),
        since: stamp.seq,
        changes,
        stamp,
    }))
}

fn keep(conn: &Connection, p: &str, id: i64, v: &[f32]) -> Result<()> {
    conn.prepare_cached(&format!("INSERT INTO main.{p}_first(id, v) VALUES(?1, ?2)"))?
        .execute(params![id, form::float32(v)])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::taken;

    #[test]
    fn one_row_of_each_interval_is_taken_at_every_place_in_it() {
        for every in [1usize, 2, 3, 4, 7, 16] {
            let mut places = vec![0; every];
            for interval in 0..1_000 {
                let mut rows =
                    (interval * every..(interval + 1) * every).filter(|&at| taken(at, every));
                places[rows.next().unwrap() % every] += 1;
                assert_eq!(rows.next(), None, "{every}");
            }
            // no place is passed over, and none gets much less than its share
            assert!(
                places.iter().all(|&n| n > 500 / every),
                "{every}: {places:?}"
            );
        }
    }
}
