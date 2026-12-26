//! The saved index and the memory copy: loading it, what one connection sees of it, and the write of one row.
//!
//! Tables, with `P` for `humemdb_vector_<name>`: `P_meta(k, v)`; `P_code(slot, id, code)` and `P_link(slot, links)`, the graph;
//! `P_log(seq, token, slots, id)`, one entry for each write of a row once the graph has started. The last entry names the state of the
//! index: a rollback or a savepoint takes entries away, and a number that is used again comes with another random `token`. An entry
//! without `slots` says that the graph was written as a whole. And `P_first(n, v)`, the vectors counted before the graph starts.
//!
//! The memory copy takes committed writes only: it is brought up to date through a connection of its own, which sees nothing else.
//! What a writer's open transaction has written is read from the tables and laid over it.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use rusqlite::types::ValueRef;
use rusqlite::{
    Connection, Error, OpenFlags, OptionalExtension, Result, TransactionState, ffi, params,
};

use super::{Metric, Session, Tuning, Used, check_name, fail, quoted};
use crate::graph::{self, Coder, MAX_DEGREE, code_bytes, prepare};
use crate::store::{Changes, History, Node, START, Stamp, Store, View};

/// The graph starts at this many vectors that are clearly apart, see [`apart`]. The codes get their range from them.
const START_AT: usize = 256;
/// The rows that the codes are trained on, and the start point is picked from.
const SAMPLE: usize = 1_000;
/// The most threads that build a graph.
const THREADS: usize = 8;
/// Writes whose changed rows are kept, on disk and in memory, for a connection that is behind.
const KEPT: i64 = 10_000;

/// The start of the names of an index's tables and triggers. SQLite's names do not tell letter cases apart.
pub(super) fn prefix(name: &str) -> String {
    format!("humemdb_vector_{}", name.to_ascii_lowercase())
}

/// What an index is over.
pub(super) struct Meta {
    pub(super) p: String,
    pub(super) table: String,
    pub(super) column: String,
    pub(super) key: String,
    pub(super) dimensions: usize,
    pub(super) metric: Metric,
}

impl Meta {
    pub(super) fn read(conn: &Connection, name: &str) -> Result<Meta> {
        check_name(name)?;
        let p = prefix(name);
        let mut q = conn
            .prepare_cached(&format!("SELECT k, v FROM main.{p}_meta WHERE k IN ('table', 'column', 'key', 'dimensions', 'metric')"))
            .map_err(|e| {
                // anything else, a locked file for one, is SQLite's own error
                if e.to_string().contains("no such table") {
                    fail(format!("no index '{name}' ({e})"))
                } else {
                    e
                }
            })?;
        let mut rows = q.query([])?;
        let (mut table, mut column, mut key, mut dimensions, mut metric) =
            (None, None, None, 0i64, None);
        while let Some(r) = rows.next()? {
            match r.get::<_, String>(0)?.as_str() {
                "table" => table = Some(r.get::<_, String>(1)?),
                "column" => column = Some(r.get::<_, String>(1)?),
                "key" => key = Some(r.get::<_, String>(1)?),
                "dimensions" => dimensions = r.get(1)?,
                _ => metric = Some(r.get::<_, String>(1)?),
            }
        }
        let metric = match metric.as_deref() {
            Some("cosine") => Some(Metric::Cosine),
            Some("l2") => Some(Metric::L2),
            _ => None,
        };
        match (table, column, key, usize::try_from(dimensions), metric) {
            (Some(table), Some(column), Some(key), Ok(dimensions @ 1..), Some(metric)) => {
                let meta = Meta {
                    p,
                    table,
                    column,
                    key,
                    dimensions,
                    metric,
                };
                meta.follows(conn, name)?;
                Ok(meta)
            }
            _ => Err(fail(format!("the meta table of index '{name}' is damaged"))),
        }
    }

    /// Without its triggers on its table the index does not follow it: the table was dropped, renamed, or made anew.
    fn follows(&self, conn: &Connection, name: &str) -> Result<()> {
        let triggers = ["insert", "update", "delete"].map(|t| format!("{}_{t}", self.p));
        let there: bool = conn
            .prepare_cached(
                "SELECT count(*) = 3 FROM main.sqlite_schema WHERE type = 'trigger' AND name IN (?1, ?2, ?3) \
                 AND tbl_name = ?4 COLLATE NOCASE",
            )?
            .query_row(params![triggers[0], triggers[1], triggers[2], self.table], |r| r.get(0))?;
        if there {
            return Ok(());
        }
        Err(fail(format!(
            "index '{name}' no longer follows the table '{}' (dropped or renamed): drop the index and create it again",
            self.table
        )))
    }

    pub(super) fn cosine(&self) -> bool {
        self.metric == Metric::Cosine
    }

    /// The numbers of a vector value; `None` for NULL.
    pub(super) fn floats(&self, v: ValueRef<'_>) -> Result<Option<Vec<f32>>> {
        let bytes = match v {
            ValueRef::Null => return Ok(None),
            ValueRef::Blob(b) if b.len() == 4 * self.dimensions => b,
            ValueRef::Blob(b) => {
                return Err(fail(format!(
                    "a vector of {} bytes in a column of {} floats",
                    b.len(),
                    self.dimensions
                )));
            }
            _ => return Err(fail("a vector is a blob of f32 numbers")),
        };
        let v: Vec<f32> = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|b| f32::from_le_bytes(*b))
            .collect();
        if v.iter().any(|x| !x.is_finite()) {
            return Err(fail("a vector holds finite numbers"));
        }
        Ok(Some(v))
    }

    // the columns are written with their table: a bare double-quoted name that is no column reads as a string
    pub(super) fn row_sql(&self) -> String {
        let (t, c, k) = (quoted(&self.table), quoted(&self.column), quoted(&self.key));
        format!("SELECT t.{c} FROM main.{t} AS t WHERE t.{k} = ?1")
    }

    pub(super) fn rows_sql(&self) -> String {
        let (t, c, k) = (quoted(&self.table), quoted(&self.column), quoted(&self.key));
        format!("SELECT t.{k}, t.{c} FROM main.{t} AS t WHERE t.{c} IS NOT NULL")
    }

    fn row(&self, conn: &Connection, id: i64) -> Result<Option<Vec<f32>>> {
        let v = conn
            .prepare_cached(&self.row_sql())?
            .query_row([id], |r| self.floats(r.get_ref(0)?))
            .optional()?;
        Ok(v.flatten())
    }
}

/// The state of the index that `conn` sees, and whether its graph has started.
pub(super) fn state(conn: &Connection, p: &str) -> Result<(Stamp, bool)> {
    conn.prepare_cached(&format!(
        "SELECT (SELECT v FROM main.{p}_meta WHERE k = 'incarnation'), ifnull(l.seq, 0), ifnull(l.token, 0), \
         EXISTS (SELECT 1 FROM main.{p}_meta WHERE k = 'quantizer') \
         FROM (SELECT 1) LEFT JOIN (SELECT seq, token FROM main.{p}_log ORDER BY seq DESC LIMIT 1) AS l"
    ))?
    .query_row([], |r| Ok((Stamp { incarnation: r.get(0)?, seq: r.get(1)?, token: r.get(2)? }, r.get(3)?)))
}

fn words(b: &[u8]) -> Vec<u32> {
    b.as_chunks::<4>()
        .0
        .iter()
        .map(|c| u32::from_le_bytes(*c))
        .collect()
}

fn bytes(w: &[u32]) -> Vec<u8> {
    w.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn memory(e: std::collections::TryReserveError) -> rusqlite::Error {
    fail(format!("no memory for the graph ({e})"))
}

fn coder(conn: &Connection, meta: &Meta) -> Result<Option<Arc<Coder>>> {
    let b: Option<Vec<u8>> = conn
        .prepare_cached(&format!(
            "SELECT v FROM main.{}_meta WHERE k = 'quantizer'",
            meta.p
        ))?
        .query_row([], |r| r.get(0))
        .optional()?;
    b.map(|b| {
        Coder::from_bytes(&b, meta.dimensions, meta.cosine())
            .map(Arc::new)
            .map_err(fail)
    })
    .transpose()
}

/// The whole index as `conn` sees it.
pub(super) fn load(conn: &Connection, meta: &Meta) -> Result<Store> {
    let p = &meta.p;
    let (stamp, _) = state(conn, p)?;
    let n = code_bytes(meta.dimensions);
    let mut store = Store::new(n, MAX_DEGREE);
    let mut changes = Changes::default();
    let empty = Store::new(n, MAX_DEGREE);
    let mut q = conn.prepare_cached(&format!(
        "SELECT c.slot, c.id, c.code, l.links FROM main.{p}_code AS c LEFT JOIN main.{p}_link AS l USING (slot) ORDER BY c.slot"
    ))?;
    let mut rows = q.query([])?;
    let mut held = 0;
    while let Some(r) = rows.next()? {
        let code = r.get_ref(2)?.as_blob()?;
        if code.len() != n {
            return Err(fail("a saved code of another dimension"));
        }
        let node = Node {
            id: r.get(1)?,
            code: code.into(),
        };
        let links = r
            .get_ref(3)?
            .as_blob_or_null()?
            .map(words)
            .unwrap_or_default();
        changes.load(&empty, r.get(0)?, Some(node), links);
        held += 1;
        // in parts, so that the changes never hold a second copy of a large graph
        if held % 4096 == 0 {
            store.apply(std::mem::take(&mut changes)).map_err(memory)?;
        }
    }
    store.apply(changes).map_err(memory)?;
    store.coder = coder(conn, meta)?;
    store.history = History::from(stamp.seq);
    store.stamp = stamp;
    Ok(store)
}

/// The changes of some log entries, and for each entry its number and the row it wrote.
type Since = (Changes, Vec<(i64, i64)>);

/// The slots of the log entries after `seq` as `conn` sees them, laid over `store`, and the rows that each entry wrote. `None` where
/// the log does not reach back that far, is not the one `store` was read from (a backup was restored over the file), or the graph was
/// written as a whole: everything is to be loaded.
fn since(conn: &Connection, meta: &Meta, store: &Store, seq: i64) -> Result<Option<Since>> {
    let p = &meta.p;
    if seq > 0 {
        let token: Option<i64> = conn
            .prepare_cached(&format!("SELECT token FROM main.{p}_log WHERE seq = ?1"))?
            .query_row([seq], |r| r.get(0))
            .optional()?;
        if token != Some(store.stamp.token) {
            return Ok(None);
        }
    }
    let mut slots = BTreeSet::new();
    let mut ids = Vec::new();
    let mut next = seq + 1;
    let mut q = conn.prepare_cached(&format!(
        "SELECT seq, slots, id FROM main.{p}_log WHERE seq > ?1 ORDER BY seq"
    ))?;
    let mut rows = q.query([seq])?;
    while let Some(r) = rows.next()? {
        let at: i64 = r.get(0)?;
        let Some(b) = r.get_ref(1)?.as_blob_or_null()? else {
            return Ok(None);
        };
        if at != next {
            return Ok(None);
        }
        next += 1;
        slots.extend(words(b));
        ids.push((at, r.get(2)?));
    }
    let mut changes = Changes::default();
    let mut q = conn.prepare_cached(&format!(
        "SELECT c.id, c.code, l.links FROM main.{p}_code AS c LEFT JOIN main.{p}_link AS l USING (slot) WHERE c.slot = ?1"
    ))?;
    for slot in slots {
        let row = q
            .query_row([slot], |r| {
                let node = Node {
                    id: r.get(0)?,
                    code: r.get_ref(1)?.as_blob()?.into(),
                };
                Ok((
                    node,
                    r.get_ref(2)?
                        .as_blob_or_null()?
                        .map(words)
                        .unwrap_or_default(),
                ))
            })
            .optional()?;
        match row {
            Some((node, links)) if node.code.len() == code_bytes(meta.dimensions) => {
                changes.load(store, slot, Some(node), links);
            }
            Some(_) => return Err(fail("a saved code of another dimension")),
            None => changes.load(store, slot, None, Vec::new()),
        }
    }
    // these are saved already
    changes.take_touched();
    Ok(Some((changes, ids)))
}

type Registry = HashMap<(PathBuf, String), Weak<Shared>>;
static SHARED: LazyLock<Mutex<Registry>> = LazyLock::new(Default::default);

/// The one memory copy of an index in this process.
pub(super) struct Shared {
    pub(super) store: Arc<RwLock<Store>>,
    /// brings the copy up to date: it sees committed writes only
    reader: Mutex<Connection>,
}

impl Shared {
    fn of(conn: &Connection, meta: &Meta) -> Result<Arc<Shared>> {
        let path = conn
            .path()
            .filter(|p| !p.is_empty())
            .ok_or_else(|| fail("the database must be a file"))?;
        let path = std::fs::canonicalize(path).map_err(fail)?;
        let mut all = SHARED.lock();
        let key = (path.clone(), meta.p.clone());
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
        let store = Store::new(code_bytes(meta.dimensions), MAX_DEGREE);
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
    fn catch_up(&self, meta: &Meta) {
        let reader = self.reader.lock();
        if reader.execute_batch("BEGIN").is_ok() {
            if self.take_in(&reader, meta).is_err() {
                self.forget();
            }
            let _ = reader.execute_batch("COMMIT");
        }
    }

    fn take_in(&self, reader: &Connection, meta: &Meta) -> Result<()> {
        // an index that is not committed yet, or a locked file
        let Ok((stamp, _)) = state(reader, &meta.p) else {
            return Ok(());
        };
        let held = self.store.read().stamp;
        if stamp == held {
            return Ok(());
        }
        if stamp.incarnation == held.incarnation && stamp.seq > held.seq {
            // only this function changes the store, under the lock of `reader`
            let found = since(reader, meta, &self.store.read(), held.seq)?;
            if let Some((changes, ids)) = found {
                let mut store = self.store.write();
                store.apply(changes).map_err(memory)?;
                for (seq, id) in ids {
                    store.history.push(seq, id, KEPT as usize);
                }
                store.stamp = stamp;
                return Ok(());
            }
        }
        let loaded = load(reader, meta)?;
        *self.store.write() = loaded;
        Ok(())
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
                Some((changes, _)) => changes,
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
    if !used.contains_key(&meta.p) {
        let shared = Shared::of(conn, meta)?;
        used.insert(meta.p.clone(), Used { shared, open: None });
    }
    let u = used.get_mut(&meta.p).ok_or_else(|| fail("no index"))?;
    u.shared.catch_up(meta);
    Ok(u)
}

/// The row `id` of the index's table as it is now is put into the index: its node is made, replaced, or taken out. With no `id` the
/// table is looked at as a whole, to start the graph. Called inside the write that changed the row.
pub(super) fn write_row(
    conn: &Connection,
    session: &Session,
    name: &str,
    id: Option<i64>,
) -> Result<()> {
    if conn.transaction_state(Some("main"))? != TransactionState::Write {
        return Err(fail("only the triggers of an index call this function"));
    }
    let meta = Meta::read(conn, name)?;
    let vector = match id {
        Some(id) => meta.row(conn, id)?.map(|v| prepare(v, meta.cosine())),
        None => None,
    };
    let mut held = session.used.lock();
    let u = used(conn, &meta, &mut held)?;
    let (stamp, started) = state(conn, &meta.p)?;
    if !started {
        if id.is_none() || vector.is_some() {
            u.open = start(conn, &meta, stamp, vector.as_deref(), session.tuning)?;
        }
        return Ok(());
    }
    let Some(id) = id else { return Ok(()) };

    let shared = u.shared.clone();
    let held = {
        let base = shared.store.read();
        match u.open.take().filter(|o| o.is(stamp, &base)) {
            Some(open) => Some(open),
            None => Open::over(conn, &meta, &base, stamp)?,
        }
    };
    let mut open = match held {
        Some(open) => open,
        // nothing to lay over the shared copy: a copy of this connection's own
        None => {
            let own = Arc::new(RwLock::new(load(conn, &meta)?));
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
        None => coder(conn, &meta)?.ok_or_else(|| fail("no quantizer"))?,
    };
    let done = match &vector {
        Some(v) => graph::insert(&store, &mut open.changes, &coder, id, v),
        None => graph::remove(&store, &mut open.changes, &coder, id),
    };
    if let Err(e) = done {
        shared.forget();
        return Err(fail(e));
    }
    let touched = open.changes.take_touched();
    if touched.is_empty() {
        u.open = Some(open);
        return Ok(());
    }
    save(
        conn,
        &meta.p,
        View {
            store: &store.read(),
            changes: &open.changes,
        },
        &touched,
    )?;
    let slots: Vec<u32> = touched.iter().map(|t| t.0).collect();
    let token: i64 = conn
        .prepare_cached(&format!(
            "INSERT INTO main.{}_log(seq, token, slots, id) VALUES(?1, random(), ?2, ?3) RETURNING token",
            meta.p
        ))?
        .query_row(params![stamp.seq + 1, bytes(&slots), id], |r| r.get(0))?;
    conn.prepare_cached(&format!("DELETE FROM main.{}_log WHERE seq <= ?1", meta.p))?
        .execute([stamp.seq + 1 - KEPT])?;
    open.stamp = Stamp {
        seq: stamp.seq + 1,
        token,
        ..stamp
    };
    u.open = Some(open);
    Ok(())
}

/// Writes the rows of the touched slots as the view has them.
fn save(conn: &Connection, p: &str, view: View<'_>, touched: &[(u32, bool)]) -> Result<()> {
    let mut code = conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO main.{p}_code(slot, id, code) VALUES(?1, ?2, ?3)"
    ))?;
    let mut link = conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO main.{p}_link(slot, links) VALUES(?1, ?2)"
    ))?;
    let mut list = Vec::new();
    for &(slot, row_changed) in touched {
        match (view.id(slot), view.code(slot)) {
            (Some(id), Some(c)) => {
                if row_changed {
                    code.execute(params![slot, id, c])?;
                }
                view.links(slot, &mut list);
                link.execute(params![slot, bytes(&list)])?;
            }
            _ => {
                conn.prepare_cached(&format!("DELETE FROM main.{p}_code WHERE slot = ?1"))?
                    .execute([slot])?;
                conn.prepare_cached(&format!("DELETE FROM main.{p}_link WHERE slot = ?1"))?
                    .execute([slot])?;
            }
        }
    }
    Ok(())
}

fn hash(v: &[f32]) -> u64 {
    let mut h = DefaultHasher::new();
    for x in v {
        x.to_bits().hash(&mut h);
    }
    h.finish()
}

/// Whether two vectors that [`prepare`] made are far enough from each other to count for the start of the graph: codes trained on
/// rows that are nearly the same get a range far too narrow for what comes later. For cosine, a distance over 0.0001. For l2, where
/// there is no scale but that of the numbers, a distance over a thousandth of the longer vector.
fn apart(a: &[f32], b: &[f32], cosine: bool) -> bool {
    let (mut d, mut x, mut y) = (0.0f64, 0.0f64, 0.0f64);
    for (a, b) in a.iter().zip(b) {
        let (a, b) = (f64::from(*a), f64::from(*b));
        d += (a - b) * (a - b);
        x += a * a;
        y += b * b;
    }
    if cosine {
        // of unit vectors, twice the cosine distance
        d > 2e-4
    } else {
        d > 1e-6 * x.max(y)
    }
}

/// Before the graph has started: counts `vector`, a row that was just written, or looks at the table; starts the graph once the table
/// holds [`START_AT`] vectors that are apart. The vectors counted so far are kept in `first`, so that a write compares with them and
/// looks at the table only when they are enough.
fn start(
    conn: &Connection,
    meta: &Meta,
    stamp: Stamp,
    vector: Option<&[f32]>,
    tuning: Tuning,
) -> Result<Option<Open>> {
    let (p, cosine) = (&meta.p, meta.cosine());
    if let Some(v) = vector {
        let mut q = conn.prepare_cached(&format!("SELECT v FROM main.{p}_first"))?;
        let mut rows = q.query([])?;
        let mut counted = 0;
        let mut other = Vec::with_capacity(v.len());
        while let Some(r) = rows.next()? {
            other.clear();
            let b = r.get_ref(0)?.as_blob()?;
            other.extend(b.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)));
            if !apart(&other, v, cosine) {
                return Ok(None);
            }
            counted += 1;
        }
        if counted + 1 < START_AT {
            keep(conn, p, v)?;
            return Ok(None);
        }
    }
    // the first vectors of the table that are apart, and the number of its rows with a vector
    let mut first: Vec<f32> = Vec::new();
    let mut counted = 0;
    let mut rows_held = 0usize;
    {
        let mut q = conn.prepare(&meta.rows_sql())?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let Some(v) = meta.floats(r.get_ref(1)?)? else {
                continue;
            };
            rows_held += 1;
            if counted < START_AT {
                let v = prepare(v, cosine);
                if first
                    .chunks_exact(meta.dimensions)
                    .all(|c| apart(c, &v, cosine))
                {
                    first.extend(v);
                    counted += 1;
                }
            }
        }
    }
    conn.execute(&format!("DELETE FROM main.{p}_first"), [])?;
    if counted < START_AT {
        for v in first.chunks_exact(meta.dimensions) {
            keep(conn, p, v)?;
        }
        return Ok(None);
    }

    // the sample: the first vectors that are apart, and rows spread over the table, none twice
    let mut seen: HashSet<u64> = first.chunks_exact(meta.dimensions).map(hash).collect();
    let mut sample = first;
    let every = rows_held.div_ceil(SAMPLE).max(1);
    let mut q = conn.prepare(&meta.rows_sql())?;
    let mut rows = q.query([])?;
    let mut at = 0usize;
    while let Some(r) = rows.next()? {
        let Some(v) = meta.floats(r.get_ref(1)?)? else {
            continue;
        };
        if at.is_multiple_of(every) {
            let v = prepare(v, meta.cosine());
            if seen.insert(hash(&v)) {
                sample.extend(v);
            }
        }
        at += 1;
    }
    drop(rows);

    let (coder, start) = Coder::train(&sample, meta.dimensions, meta.cosine()).map_err(fail)?;
    let coder = Arc::new(coder);
    let store = Arc::new(RwLock::new(Store::new(
        code_bytes(meta.dimensions),
        MAX_DEGREE,
    )));
    let mut changes = Changes::default();
    changes.put(START, start);
    store
        .write()
        .apply(std::mem::take(&mut changes))
        .map_err(memory)?;
    // the rows as codes, in parts so that the changes never hold much; the vectors are not kept
    let mut rows = q.query([])?;
    let mut slot = START;
    while let Some(r) = rows.next()? {
        let id: i64 = r.get(0)?;
        let Some(v) = meta.floats(r.get_ref(1)?)? else {
            continue;
        };
        let code = coder.encode(&prepare(v, meta.cosine())).map_err(fail)?;
        slot += 1;
        changes.put(slot, Node { id, code });
        if slot.is_multiple_of(4096) {
            store
                .write()
                .apply(std::mem::take(&mut changes))
                .map_err(memory)?;
        }
    }
    drop(rows);
    store
        .write()
        .apply(std::mem::take(&mut changes))
        .map_err(memory)?;
    let threads = match tuning.build_threads {
        0 => std::thread::available_parallelism().map_or(1, |n| n.get().min(THREADS)),
        n => n,
    };
    graph::build(&store, &coder, threads, &mut || conn.is_interrupted()).map_err(|e| {
        if conn.is_interrupted() {
            // as SQLite says it of its own statements
            Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_INTERRUPT), None)
        } else {
            fail(e)
        }
    })?;

    {
        let store = store.read();
        let view = View {
            store: &store,
            changes: &changes,
        };
        let all: Vec<(u32, bool)> = (START..view.end()).map(|s| (s, true)).collect();
        save(conn, p, view, &all)?;
    }
    conn.execute(
        &format!("INSERT INTO main.{p}_meta(k, v) VALUES('quantizer', ?1)"),
        [coder.to_bytes()],
    )?;
    let token: i64 = conn.query_row(
        &format!("INSERT INTO main.{p}_log(seq, token) VALUES(?1, random()) RETURNING token"),
        [stamp.seq + 1],
        |r| r.get(0),
    )?;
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

fn keep(conn: &Connection, p: &str, v: &[f32]) -> Result<()> {
    let b: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
    conn.prepare_cached(&format!("INSERT INTO main.{p}_first(v) VALUES(?1)"))?
        .execute([b])?;
    Ok(())
}
