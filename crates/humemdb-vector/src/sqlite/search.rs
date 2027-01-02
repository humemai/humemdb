//! `humemdb_vector_search(name, query, k [, allowed])`: the rows nearest to `query`, nearest first, as `rowid` and `distance`.
//!
//! The graph, or a comparison of every row, gives the rows to look at; their distances come from the vectors in the user's table as
//! the connection sees them, so a row that is gone, or not there yet, is never an answer.

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::{BinaryHeap, HashSet};
use std::ffi::{CStr, c_int};
use std::marker::PhantomData;
use std::sync::Arc;

use humemdb_vector_form as form;
use rusqlite::types::ValueRef;
use rusqlite::vtab::{
    Context, Filters, IndexConstraintOp, IndexInfo, Module, VTab, VTabConfig, VTabConnection,
    VTabCursor,
};
use rusqlite::{Connection, Error, OptionalExtension, Result, Statement, ffi};

use super::index::{self, Meta, Open};
use super::{Metric, SEARCH_LIST_SIZE, Session, fail, functions};
use crate::distance::{self, Glance};
use crate::graph::{self, Found, Of, prepare};
use crate::ids::Ids;
use crate::store::{Changes, START, View};

const FUNCTION: &str = "humemdb_vector_search";

pub(super) fn register(conn: &Connection, session: Arc<Session>) -> Result<()> {
    const MODULE: Module<SearchTable> = Module::eponymous_only_module();
    conn.create_module(FUNCTION, &MODULE, Some(Aux(session)))
}

struct Aux(Arc<Session>);

// a panic in a search leaves nothing half done: the mutex of the session is released, and its cache is taken out before use
impl std::panic::RefUnwindSafe for Aux {}

/// The rows that wait for the end of a transaction, above which a search asks the next write to put them into the graph.
const MANY: usize = 1_000;

/// The first column that is an argument: column 0 is `distance`.
const FIRST: c_int = 1;
const ARGUMENTS: c_int = 4;

#[repr(C)]
struct SearchTable {
    base: ffi::sqlite3_vtab,
    db: *mut ffi::sqlite3,
    session: Arc<Session>,
}

// SAFETY: SQLite uses a table from one thread at a time, with its connection
unsafe impl Send for SearchTable {}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTab for SearchTable {
    type Aux = Aux;
    type Cursor<'vtab> = Cursor<'vtab>;

    fn connect(
        db: &mut VTabConnection,
        aux: Option<&Aux>,
        _: &str,
        _: &str,
        _: &str,
        _: &[&str],
    ) -> Result<(Cow<'static, CStr>, Self)> {
        let session = aux.ok_or_else(|| fail("no session"))?.0.clone();
        // the answers depend on what is in memory: not for triggers and views of a schema that is not trusted
        db.config(VTabConfig::DirectOnly)?;
        // SAFETY: the handle is kept for the life of the table, which is the connection's
        let db = unsafe { db.handle() };
        // SAFETY: the module was registered with the session of this connection
        unsafe { session.keep(db) }?;
        let columns =
            c"CREATE TABLE x(distance REAL, name HIDDEN, query HIDDEN, k HIDDEN, allowed HIDDEN)";
        Ok((
            Cow::Borrowed(columns),
            Self {
                base: ffi::sqlite3_vtab::default(),
                db,
                session,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        let mut found: [Option<usize>; ARGUMENTS as usize] = [None; ARGUMENTS as usize];
        for (i, c) in info.constraints().enumerate() {
            let at = c.column() - FIRST;
            if (0..ARGUMENTS).contains(&at)
                && c.operator() == IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ
            {
                if !c.is_usable() {
                    return Ok(false);
                }
                found[at as usize] = Some(i);
            }
        }
        let mut mask = 0;
        let mut next = 0;
        for (at, i) in found.iter().enumerate() {
            if let Some(i) = i {
                next += 1;
                mask |= 1 << at;
                let mut usage = info.constraint_usage(*i);
                usage.set_argv_index(next);
                usage.set_omit(true);
            }
        }
        if mask & 0b111 != 0b111 {
            return Err(Error::ModuleError(format!(
                "{FUNCTION} takes a name, a query, k, and optionally the allowed ids"
            )));
        }
        info.set_idx_num(mask);
        info.set_estimated_cost(1000.0);
        Ok(true)
    }

    fn open(&self) -> Result<Cursor<'_>> {
        Ok(Cursor {
            base: ffi::sqlite3_vtab_cursor::default(),
            table: self,
            found: Vec::new(),
            at: 0,
            of: PhantomData,
        })
    }
}

impl Drop for SearchTable {
    fn drop(&mut self) {
        self.session.let_go();
    }
}

#[repr(C)]
struct Cursor<'vtab> {
    base: ffi::sqlite3_vtab_cursor,
    table: *const SearchTable,
    found: Vec<(f64, i64)>,
    at: usize,
    of: PhantomData<&'vtab SearchTable>,
}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTabCursor for Cursor<'_> {
    fn filter(&mut self, mask: c_int, _: Option<&CStr>, args: &Filters<'_>) -> Result<()> {
        self.found.clear();
        self.at = 0;
        let name: String = args.get(0)?;
        let query: Option<Vec<u8>> = args.get(1)?;
        let k: i64 = args.get(2)?;
        let allowed: Option<Vec<u8>> = if mask & 0b1000 != 0 {
            args.get(3)?
        } else {
            None
        };
        let k = usize::try_from(k).map_err(|_| fail("k is not negative"))?;
        let allowed = allowed.map(|a| functions::ids(&a)).transpose()?;
        // a list that is NULL, a permission list that came out empty-handed for one, allows no row
        if mask & 0b1000 != 0 && allowed.is_none() {
            return Ok(());
        }
        let Some(query) = query else { return Ok(()) };
        // SAFETY: the cursor lives no longer than its table (`'vtab`), and the handle is the connection that runs this statement
        let (table, conn) = unsafe { (&*self.table, Connection::from_handle((*self.table).db)?) };
        let session = &table.session;
        self.found = session.with(&conn, |conn| {
            search(conn, session, &name, &query, k, allowed.as_deref())
        })?;
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.at += 1;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.at >= self.found.len()
    }

    fn column(&self, ctx: &mut Context, column: c_int) -> Result<()> {
        match (column, self.found.get(self.at)) {
            (0, Some((distance, _))) => ctx.set_result(distance),
            _ => ctx.set_result(Option::<i64>::None),
        }
    }

    fn rowid(&self) -> Result<i64> {
        self.found
            .get(self.at)
            .map(|f| f.1)
            .ok_or_else(|| fail("no row"))
    }
}

fn distance(a: &[f32], b: &[f32], metric: Metric) -> f64 {
    match metric {
        Metric::Cosine => distance::cosine(a, b),
        Metric::L2 => distance::squared_l2(a, b).sqrt(),
    }
}

/// Which rows of a node a search still reads: the allowed ones, but for those that were read already.
#[derive(Clone, Copy, Default)]
struct Wanted<'a> {
    /// in order
    allowed: Option<&'a [i64]>,
    written: Option<&'a HashSet<i64>>,
}

impl<'a> Wanted<'a> {
    /// From the smallest on. With a filter, the rows of the node that are not allowed are skipped, not looked at one by one.
    fn of<'i>(self, ids: &'i Ids) -> impl Iterator<Item = i64> + 'i
    where
        'a: 'i,
    {
        let all = self.allowed.is_none().then(|| ids.iter());
        let among = self.allowed.map(|a| ids.among(a));
        all.into_iter()
            .flatten()
            .chain(among.into_iter().flatten())
            .filter(move |id| self.written.is_none_or(|w| !w.contains(id)))
    }
}

/// The `k` nearest of the rows offered to it.
struct Nearest<'a> {
    query: &'a [f32],
    meta: &'a Meta,
    k: usize,
    glance: Glance,
    /// the farthest on top, as the distance's bits (no distance is negative enough for the order of the bits to differ)
    held: BinaryHeap<(Far, i64)>,
    /// how many more rows of those that the graph found may be read
    left: usize,
}

#[derive(Clone, Copy, PartialEq)]
struct Far(f64);

impl Eq for Far {}

impl Ord for Far {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl PartialOrd for Far {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Nearest<'_> {
    /// Whether the row is one of the `k` nearest so far.
    fn offer(&mut self, id: i64, v: ValueRef<'_>) -> Result<bool> {
        Ok(self.measure(id, v)?.is_some_and(|m| m.1))
    }

    /// The distance of the row and whether it is one of the `k` nearest so far; `None` where it is farther than all of them,
    /// which is seen without it, or holds no vector.
    fn measure(&mut self, id: i64, v: ValueRef<'_>) -> Result<Option<(f64, bool)>> {
        let Some(v) = self.meta.floats(v)? else {
            return Ok(None);
        };
        // most rows are too far, which is quick to see
        if self.held.len() >= self.k
            && let Some((worst, _)) = self.held.peek()
            && self.glance.beyond(self.query, &v, worst.0)
        {
            return Ok(None);
        }
        let at = distance(self.query, &v, self.meta.metric);
        Ok(Some((at, self.hold(at, id))))
    }

    /// Whether the row at this distance is one of the `k` nearest so far.
    fn hold(&mut self, at: f64, id: i64) -> bool {
        self.held.push((Far(at), id));
        self.held.len() <= self.k || self.held.pop().is_some_and(|out| out.1 != id)
    }

    /// The rows of these ids that are there.
    fn read(&mut self, conn: &Connection, ids: impl IntoIterator<Item = i64>) -> Result<()> {
        let mut q = conn.prepare_cached(&self.meta.row_sql())?;
        for id in ids {
            q.query_row([id], |r| self.offer(id, r.get_ref(0)?))
                .optional()?;
        }
        Ok(())
    }

    /// Offers the rows of one node that are `wanted`, from the smallest id on, until `most` of them are there or `left` allows no
    /// more, and with `near_only` until one is none of the nearest. They hold one vector, which is read once: of the others it is
    /// only asked whether they are there. Gives how many were there, and whether one of them is one of the `k` nearest so far.
    fn offer_node(
        &mut self,
        conn: &Connection,
        q: &mut Statement<'_>,
        ids: &Ids,
        wanted: Wanted<'_>,
        most: usize,
        near_only: bool,
    ) -> Result<(usize, bool)> {
        let (mut there, mut taken) = (0, false);
        // the distance of the node, once a row of it was read; `None` in it where that is farther than all the nearest
        let mut read: Option<Option<f64>> = None;
        for id in wanted.of(ids) {
            if self.left == 0 || there >= most {
                break;
            }
            let near = match read {
                None => {
                    let Some(m) = q
                        .query_row([id], |r| self.measure(id, r.get_ref(0)?))
                        .optional()?
                    else {
                        // a row that is gone says nothing about the next
                        continue;
                    };
                    read = Some(m.map(|m| m.0));
                    m.is_some_and(|m| m.1)
                }
                Some(at) => {
                    if !self.meta.there(conn, id)? {
                        continue;
                    }
                    at.is_some_and(|at| self.hold(at, id))
                }
            };
            // only a row that is there takes one of the `left`
            self.left -= 1;
            there += 1;
            taken |= near;
            if near_only && !near {
                break;
            }
        }
        Ok((there, taken))
    }

    /// The first `n` rows that are there of those that the graph found, all of them offered: no node that is none of the nearest
    /// stops it early. Each row of a node is one of the `n`.
    fn read_first(
        &mut self,
        conn: &Connection,
        found: Vec<Found>,
        n: usize,
        wanted: Wanted<'_>,
    ) -> Result<()> {
        let mut q = conn.prepare_cached(&self.meta.row_sql())?;
        let mut read = 0;
        for node in found {
            if read >= n || self.left == 0 {
                break;
            }
            read += self
                .offer_node(conn, &mut q, &node.ids, wanted, n - read, false)?
                .0;
        }
        Ok(())
    }

    /// The rows that the graph found, the nearest by their codes first, until so many in a row are none of the nearest that the rest,
    /// which look farther still, are not worth reading: half of `k`, and at least `miss_floor`.
    fn read_nearest(
        &mut self,
        conn: &Connection,
        found: Vec<Found>,
        miss_floor: usize,
        wanted: Wanted<'_>,
    ) -> Result<()> {
        let limit = miss_floor.max(self.k / 2);
        let mut q = conn.prepare_cached(&self.meta.row_sql())?;
        let (mut idle, mut last) = (0, f32::NEG_INFINITY);
        for Found { far, ids } in found {
            // rows of the same code are read all: nothing but the vector tells which is nearer. So are those whose codes are at no
            // distance, which the rounding of `f32` can put a little below zero, in any order
            if self.left == 0 || self.held.len() >= self.k && idle >= limit && far > last.max(0.0) {
                break;
            }
            last = far;
            match self.offer_node(conn, &mut q, &ids, wanted, self.k, true)? {
                (_, true) => idle = 0,
                (0, false) => {}
                (_, false) => idle += 1,
            }
        }
        Ok(())
    }

    fn found(self) -> Vec<(f64, i64)> {
        self.held
            .into_sorted_vec()
            .into_iter()
            .map(|(d, id)| (d.0, id))
            .collect()
    }
}

thread_local! {
    static COMPARED_ALL: Cell<u64> = const { Cell::new(0) };
}

/// The searches on this thread that compared every row. For tests: a graph that is never walked gives right answers too.
pub fn compared_all() -> u64 {
    COMPARED_ALL.get()
}

/// Compares every row, or every allowed one.
fn exact(
    conn: &Connection,
    mut nearest: Nearest<'_>,
    allowed: Option<&[i64]>,
) -> Result<Vec<(f64, i64)>> {
    COMPARED_ALL.set(COMPARED_ALL.get() + 1);
    match allowed {
        Some(ids) => nearest.read(conn, ids.iter().copied())?,
        None => {
            let mut q = conn.prepare_cached(&nearest.meta.rows_sql())?;
            let mut rows = q.query([])?;
            while let Some(r) = rows.next()? {
                nearest.offer(r.get(0)?, r.get_ref(1)?)?;
            }
        }
    }
    Ok(nearest.found())
}

/// Rows to read: those written since the connection's view and those that wait for the end of its transaction, all of them, and those that the graph finds, the nearest by their codes
/// first.
struct Candidates {
    written: HashSet<i64>,
    found: Vec<Found>,
    /// the most rows of `found` that are read: a node has one or more
    most: usize,
}

/// Where the caller set how many rows are rescored: the number of rows up to which every row is compared instead. A walk for a
/// quarter of the rows or more, and then rescoring what it returns, saves nothing over reading them all.
fn read_all_up_to(k: usize, oversampling: Option<usize>) -> usize {
    oversampling.map_or(0, |n| n.saturating_mul(k).saturating_mul(4))
}

/// The length of the list of a search for `k`, as [`super::Tuning::search_list_size`] says. It is never below `k`, nor below the rows
/// that the caller has rescored.
fn list_length(list_size: Option<usize>, k: usize, oversampling: Option<usize>) -> usize {
    // unset, three rows are looked at for each asked for: the farther down a row is in the answer, the easier the graph misses it
    let length = list_size.map_or_else(|| SEARCH_LIST_SIZE.max(k.saturating_mul(3)), |n| n.max(k));
    length.max(oversampling.map_or(0, |n| n.saturating_mul(k)))
}

/// `None` where every row is to be compared.
fn candidates(
    conn: &Connection,
    session: &Session,
    name: &str,
    meta: &Meta,
    query: &[f32],
    k: usize,
    allowed: Option<&[i64]>,
) -> Result<Option<Candidates>> {
    let waiting = index::waiting(conn, meta)?;
    if waiting.len() > MANY
        && let Some(hurry) = session.waiting.lock().get_mut(name)
    {
        *hurry = true;
    }
    let (stamp, started) = index::state(conn, &meta.p)?;
    if !started {
        return Ok(None);
    }
    let mut held = session.used.lock();
    let u = index::used(conn, meta, &mut held)?;
    let shared = u.shared.clone();
    // held from here through the walk: the copy does not move under it
    let mut base = shared.store.read_arc();
    let mut written = HashSet::new();
    let mut taken = u.open.take().filter(|o| o.is(stamp, &base));
    let mut own;
    let mut fresh;
    // the rows written since what this connection sees, where the copy is ahead of it
    let mut ahead = 0;
    let changes: &mut Changes = match &mut taken {
        Some(open) => {
            if let Some(store) = &open.own {
                base = store.read_arc();
            }
            &mut open.changes
        }
        None if base.stamp.incarnation == stamp.incarnation && base.stamp.seq > stamp.seq => {
            // the copy is ahead of what this connection sees: the rows written since are compared in the connection's own view
            let Some(ids) = base.history.after(stamp.seq) else {
                return Ok(None);
            };
            ahead = ids.len();
            written = ids;
            own = Changes::default();
            &mut own
        }
        None => {
            let Some(open) = Open::over(conn, meta, &base, stamp)? else {
                return Ok(None);
            };
            fresh = open.changes;
            &mut fresh
        }
    };
    let Some(coder) = base.coder.clone() else {
        return Ok(None);
    };
    let len = (View {
        store: &base,
        changes,
    })
    .len();
    // a `k` of the size of the index asks for every row anyway, and so does rescoring a large part of it; below, the search list
    // is never longer than the index
    let limit = k.max(read_all_up_to(k, session.tuning.oversampling));
    // the newer copy has up to `ahead` rows more or fewer than this connection sees: where that
    // decides which way the search goes, its own rows are counted, so that one view of the database
    // is searched one way
    let (least, most) = (len.saturating_sub(ahead), len.saturating_add(ahead));
    // the rows that wait are compared by themselves
    let left = allowed.map(|ids| {
        let wait = waiting.iter().filter(|id| ids.binary_search(id).is_ok());
        ids.len() - wait.count()
    });
    let few = |len| left.is_some_and(|n| n <= compared(session.tuning.compare_up_to, len));
    let seen = if least <= limit && limit < most || few(least) != few(most) {
        conn.query_row(
            // but for the start point of the graph, which holds no row
            &format!(
                "SELECT (SELECT count(*) FROM main.{p}_code WHERE slot <> ?1) + (SELECT count(*) FROM main.{p}_same)",
                p = meta.p
            ),
            [START],
            |r| r.get::<_, i64>(0),
        )? as usize
    } else {
        len
    };
    if seen <= limit {
        u.open = taken;
        return Ok(None);
    }
    let v = prepare(query.to_vec(), meta.cosine());
    // every row is compared for a query that no code can hold
    if coder.clips(&v) {
        u.open = taken;
        return Ok(None);
    }
    let list = list_length(
        session.tuning.search_list_size,
        k,
        session.tuning.oversampling,
    )
    .min(len);
    // a length that was set is the most rows that are looked at. Unset, the place that the walk has for the start point goes to
    // one row more where the start point did not take it
    let most_found = if session.tuning.search_list_size.is_some() {
        list
    } else {
        list.saturating_add(1)
    };
    // the graph has these as they were, or not at all: it is asked for others
    written.extend(waiting);
    let asked: Vec<i64>;
    let of = match allowed {
        Some(ids) if written.is_empty() => Of::These(ids),
        Some(ids) => {
            asked = ids
                .iter()
                .copied()
                .filter(|id| !written.contains(id))
                .collect();
            Of::These(&asked)
        }
        None => Of::AllBut(&written),
    };
    let found = match of {
        Of::These(ids) if few(seen) => {
            let view = View {
                store: &base,
                changes,
            };
            let found = graph::compare(view, &coder, &v, most_found, ids);
            // `forget` waits for every reader
            drop(base);
            found
        }
        // the walk has one place more, since the start point takes one and is no answer
        _ => graph::search(base, changes, &coder, &v, list.saturating_add(1), of),
    };
    match found {
        Ok(mut found) => {
            u.open = taken;
            // a length that was set holds also for rows whose codes tie, which the comparison keeps all of, and for the rows of
            // the nodes, which have one or more each
            let mut most = usize::MAX;
            if session.tuning.search_list_size.is_some() {
                found.truncate(most_found);
                most = most_found;
            }
            Ok(Some(Candidates {
                written,
                found,
                most,
            }))
        }
        // the copy is thrown away, and this search compares every row
        Err(_) => {
            shared.forget();
            Ok(None)
        }
    }
}

/// How many allowed rows are compared one by one in an index of `len` rows, where `up_to` are in one of a million. The work of a walk grows
/// as the share of the allowed rows falls, so the number at which both are the same grows with the root of the rows.
fn compared(up_to: usize, len: usize) -> usize {
    (up_to as f64 * (len as f64 / 1e6).sqrt().max(1.0)) as usize
}

fn search(
    conn: &Connection,
    session: &Session,
    name: &str,
    query: &[u8],
    k: usize,
    allowed: Option<&[i64]>,
) -> Result<Vec<(f64, i64)>> {
    let meta = Meta::read(conn, name)?;
    // a statement that stays on a row keeps one view of the database for all that is read below
    let mut pin = conn.prepare_cached(&format!("SELECT v FROM main.{}_meta", meta.p))?;
    let mut pinned = pin.query([])?;
    pinned.next()?;
    // no vector has been written yet
    if meta.dimensions == 0 {
        return Ok(Vec::new());
    }
    // of either type, whatever that of the index is
    let given = form::dimensions(query).ok_or_else(|| {
        fail(format!(
            "{}, and the query of {} bytes is neither",
            form::FORMS,
            query.len()
        ))
    })?;
    if given != meta.dimensions {
        return Err(fail(format!(
            "the query vector has {given} floats, and the column holds vectors of {}",
            meta.dimensions
        )));
    }
    let query = meta.numbers(query)?;
    if k == 0 {
        return Ok(Vec::new());
    }
    let nearest = || Nearest {
        query: &query,
        meta: &meta,
        k,
        glance: Glance::new(meta.cosine(), meta.dimensions),
        held: BinaryHeap::new(),
        left: usize::MAX,
    };
    // no more rows than are read from the table anyway
    let anyway = list_length(
        session.tuning.search_list_size,
        k,
        session.tuning.oversampling,
    );
    let anyway = anyway.max(read_all_up_to(k, session.tuning.oversampling));
    if allowed.is_some_and(|a| a.len() <= anyway) || meta.beyond_codes(&query) {
        return exact(conn, nearest(), allowed);
    }
    let Some(mut rows) = candidates(conn, session, name, &meta, &query, k, allowed)? else {
        return exact(conn, nearest(), allowed);
    };
    if let Some(a) = allowed {
        rows.written.retain(|id| a.binary_search(id).is_ok());
    }
    let mut near = nearest();
    near.left = rows.most;
    near.read(conn, rows.written.iter().copied())?;
    // a node also has rows that were read just now, or that are not allowed
    let wanted = Wanted {
        allowed,
        written: Some(&rows.written),
    };
    let found = match session.tuning.oversampling {
        None => {
            near.read_nearest(conn, rows.found, session.tuning.miss_floor, wanted)?;
            near.found()
        }
        // 0 is no rescoring: the codes pick the `k` rows, which are read for their distances, as for 1
        Some(n) => {
            // rows that tie for the last place of a comparison of codes are all found, more than the list is long
            near.read_first(conn, rows.found, n.max(1).saturating_mul(k), wanted)?;
            near.found()
        }
    };
    // a walk can end short: then every row is compared
    if found.len() < k {
        return exact(conn, nearest(), allowed);
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::super::{Tuning, add, create_index, create_index_with};
    use super::*;
    use humemdb_vector_form::GraphSettings;

    // Fix the candidate order independently of graph construction. ID 1 is the closest,
    // IDs 2 through 11 fill the heap, and the remaining IDs are farther away.
    fn rescore(k: usize, floor: usize, candidates: Vec<(f32, i64)>) -> Vec<i64> {
        with_rows(k, |db, mut nearest| {
            nearest
                .read_nearest(db, nodes(candidates), floor, Wanted::default())
                .unwrap();
            nearest.found().into_iter().map(|(_, id)| id).collect()
        })
    }

    /// One node of one row for each.
    fn nodes(candidates: Vec<(f32, i64)>) -> Vec<Found> {
        let node = |(far, id)| Found {
            far,
            ids: Ids::one(id),
        };
        candidates.into_iter().map(node).collect()
    }

    fn with_rows<T>(k: usize, f: impl FnOnce(&Connection, Nearest<'_>) -> T) -> T {
        with_graph(k, GraphSettings::default(), f)
    }

    fn with_graph<T>(
        k: usize,
        graph: GraphSettings,
        f: impl FnOnce(&Connection, Nearest<'_>) -> T,
    ) -> T {
        let db = Connection::open_in_memory().unwrap();
        add(&db, Arc::new(Session::new(Tuning::default()))).unwrap();
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
            .unwrap();
        for id in 1..=201 {
            let v = [id as f32, 0.0]
                .into_iter()
                .flat_map(f32::to_le_bytes)
                .collect::<Vec<_>>();
            db.execute("INSERT INTO t VALUES (?1, ?2)", (id, v))
                .unwrap();
        }
        create_index_with(&db, "i", "t", "v", 2, Metric::L2, graph).unwrap();
        let meta = Meta::read(&db, "i").unwrap();
        let nearest = Nearest {
            query: &[0.0, 0.0],
            meta: &meta,
            k,
            glance: Glance::new(false, 2),
            held: BinaryHeap::new(),
            left: usize::MAX,
        };
        f(&db, nearest)
    }

    /// Row `id` is at distance `id`, and the codes put the rows in another order.
    fn coded_order() -> Vec<(f32, i64)> {
        [5, 999, 3, 4, 9, 2, 1]
            .into_iter()
            .enumerate()
            .map(|(i, id)| (i as f32, id))
            .collect()
    }

    #[test]
    fn the_list_is_never_shorter_than_k_or_the_rows_to_rescore() {
        assert_eq!(list_length(None, 10, None), 200);
        assert_eq!(list_length(None, 100, None), 300);
        for n in [0, 1, 20] {
            assert_eq!(list_length(None, 10, Some(n)), 200, "{n}");
        }
        assert_eq!(list_length(None, 10, Some(30)), 300);
        assert_eq!(list_length(None, 10, Some(usize::MAX)), usize::MAX);
        // a set length is kept, also where it is below three rows for each asked for
        assert_eq!(list_length(Some(40), 10, None), 40);
        assert_eq!(list_length(Some(120), 100, None), 120);
        assert_eq!(list_length(Some(1), 10, None), 10);
        assert_eq!(list_length(Some(40), 10, Some(8)), 80);
        assert_eq!(list_length(Some(500), 10, Some(8)), 500);
    }

    /// The rows that the graph gives a search, which are all that it may read from the table.
    #[test]
    fn a_shorter_list_gives_fewer_rows_to_read_and_each_connection_has_its_own() {
        let path = std::env::temp_dir().join(format!("humemdb-vector-list-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let open = |search_list_size| {
            let conn = Connection::open(&path).unwrap();
            let session = Arc::new(Session::new(Tuning {
                compare_up_to: 100,
                search_list_size,
                ..Tuning::default()
            }));
            add(&conn, session.clone()).unwrap();
            (conn, session)
        };
        let (short, of_short) = open(Some(20));
        short
            .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
            .unwrap();
        for id in 1..=1_000_i64 {
            let v: Vec<u8> = [(id % 40) as f32, (id / 40) as f32]
                .iter()
                .flat_map(|x| x.to_le_bytes())
                .collect();
            short
                .execute("INSERT INTO t VALUES (?1, ?2)", (id, v))
                .unwrap();
        }
        // rows of different vectors, far from the query and all at one distance from it, which codes of 32 bits keep: they tie
        let far = (-325..=325_i32).flat_map(|x| {
            let y = f64::from(325 * 325 - x * x).sqrt();
            let both = if y == 0.0 { vec![y] } else { vec![y, -y] };
            both.into_iter()
                .filter(|y| y.fract() == 0.0)
                .map(move |y| [(20 + x) as f32, 12.0 + y as f32])
        });
        for (id, v) in (1_001..=1_050_i64).zip(far) {
            let v: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
            short
                .execute("INSERT INTO t VALUES (?1, ?2)", (id, v))
                .unwrap();
        }
        let graph = GraphSettings {
            quantization_bits: 32,
            ..GraphSettings::default()
        };
        create_index_with(&short, "i", "t", "v", 2, Metric::L2, graph).unwrap();
        short.execute_batch("COMMIT").unwrap();
        let found = |conn: &Connection, session: &Session, allowed: Option<&[i64]>| {
            let meta = Meta::read(conn, "i").unwrap();
            let rows = candidates(conn, session, "i", &meta, &[20.0, 12.0], 10, allowed);
            rows.unwrap().unwrap().found.len()
        };
        let (unset, of_unset) = open(None);
        let same: Vec<i64> = (1_001..=1_050).collect();
        assert_eq!(found(&short, &of_short, Some(&same)), 20);
        assert_eq!(found(&unset, &of_unset, Some(&same)), 50);
        // and no more rows than that are read of the nodes, which may have several each
        let most = |conn: &Connection, session: &Session| {
            let meta = Meta::read(conn, "i").unwrap();
            let rows = candidates(conn, session, "i", &meta, &[20.0, 12.0], 10, None);
            rows.unwrap().unwrap().most
        };
        assert_eq!(most(&short, &of_short), 20);
        assert_eq!(most(&unset, &of_unset), usize::MAX);
        let (long, of_long) = open(Some(600));
        let allowed: Vec<i64> = (1..=1_000).filter(|id| id % 2 == 0).collect();
        let few: Vec<i64> = allowed[..90].to_vec();
        // in turn, over one memory copy of the index
        for _ in 0..2 {
            for (conn, session, length) in [
                (&short, &of_short, 20),
                (&long, &of_long, 600),
                (&unset, &of_unset, 200),
            ] {
                // the walk, which keeps the start point's place to itself where the length was set
                let most = length + usize::from(session.tuning.search_list_size.is_none());
                let n = found(conn, session, None);
                assert!((length..=most).contains(&n), "{n} of {length}");
                // the walk with a filter
                let n = found(conn, session, Some(&allowed));
                assert!(n <= most && n >= 10, "{n} of {length}");
                // the comparison of the codes of the allowed rows
                let n = found(conn, session, Some(&few));
                assert!(n >= length.min(90) && n < 90.min(length) + 10, "{n}");
            }
        }
        // as many allowed rows as the list is long are all read, with no look at their codes
        let all_read = |conn: &Connection, session: &Session| {
            let before = compared_all();
            let query: Vec<u8> = [20.0_f32, 12.0]
                .iter()
                .flat_map(|x| x.to_le_bytes())
                .collect();
            search(conn, session, "i", &query, 10, Some(&few)).unwrap();
            compared_all() > before
        };
        assert!(all_read(&unset, &of_unset));
        assert!(!all_read(&short, &of_short));
        drop((short, unset, long));
        std::fs::remove_file(path).unwrap();
    }

    /// Nodes of rows 1 to 4, 5 to 10, and 11.
    fn grouped() -> Vec<Found> {
        [1..=4, 5..=10, 11..=11]
            .into_iter()
            .map(|rows: std::ops::RangeInclusive<i64>| {
                let mut ids = Ids::one(*rows.start());
                rows.skip(1).for_each(|id| ids.add(id));
                Found { far: 0.0, ids }
            })
            .collect()
    }

    #[test]
    fn no_more_rows_of_the_nodes_are_read_than_the_list_allows() {
        let read = |k, left, first: Option<usize>| {
            with_rows(k, |db, mut nearest| {
                nearest.left = left;
                match first {
                    Some(n) => nearest
                        .read_first(db, grouped(), n, Wanted::default())
                        .unwrap(),
                    None => nearest
                        .read_nearest(db, grouped(), 20, Wanted::default())
                        .unwrap(),
                }
                nearest.found().into_iter().map(|f| f.1).collect::<Vec<_>>()
            })
        };
        let rows = |last| (1..=last).collect::<Vec<i64>>();
        for first in [None, Some(100)] {
            assert_eq!(read(100, 7, first), rows(7));
            assert_eq!(read(100, 100, first), rows(11));
            assert_eq!(read(100, 0, first), rows(0));
        }
        // a rescoring of `n` rows ends within a node too
        assert_eq!(read(100, usize::MAX, Some(6)), rows(6));
        // of a node no more than `k` rows are read, and one that is none of the nearest is the last: 4, 1, and 1 here
        assert_eq!(read(4, 6, None), rows(4));
    }

    /// The rows of a node hold one vector, which is read once: here they do not, and are all at the distance of the first.
    #[test]
    fn the_vector_of_a_node_is_read_once() {
        for first in [None, Some(100)] {
            let found = with_rows(100, |db, mut nearest| {
                let n = grouped();
                match first {
                    Some(m) => nearest.read_first(db, n, m, Wanted::default()).unwrap(),
                    None => nearest.read_nearest(db, n, 20, Wanted::default()).unwrap(),
                }
                nearest.found()
            });
            let at: Vec<f64> = found.iter().map(|f| f.0).collect();
            assert_eq!(at, [[1.0; 4].as_slice(), &[5.0; 6], &[11.0]].concat());
        }
    }

    /// A row that REPLACE took out of the table without a trigger is still a row of its node: it takes none of the reads.
    #[test]
    fn a_row_of_a_node_that_is_gone_takes_none_of_the_reads() {
        for first in [None, Some(1)] {
            let found = with_rows(1, |db, mut nearest| {
                nearest.left = 1;
                let mut ids = Ids::one(0);
                ids.add(3);
                let found = vec![Found { far: 0.0, ids }];
                match first {
                    Some(n) => nearest.read_first(db, found, n, Wanted::default()).unwrap(),
                    None => nearest
                        .read_nearest(db, found, 20, Wanted::default())
                        .unwrap(),
                }
                nearest.found()
            });
            assert_eq!(found, [(3.0, 3)], "{first:?}");
        }
    }

    /// The rows to rescore are the first by their codes, copies and all: a node counts with each of its rows, also with those
    /// beyond `k`, which are at the distance of the first.
    #[test]
    fn the_copies_of_a_node_fill_the_rows_to_rescore() {
        let found = with_rows(1, |db, mut nearest| {
            let mut copies = Ids::one(5);
            copies.add(6);
            let found = [copies, Ids::one(1)].map(|ids| Found { far: 0.0, ids });
            nearest
                .read_first(db, found.into(), 2, Wanted::default())
                .unwrap();
            nearest.found()
        });
        assert_eq!(found, [(5.0, 5)]);
    }

    #[test]
    fn a_set_number_of_candidates_is_rescored_without_an_early_stop() {
        let first = |k, n| {
            with_rows(k, |db, mut nearest| {
                nearest
                    .read_first(db, nodes(coded_order()), n, Wanted::default())
                    .unwrap();
                nearest.found().into_iter().map(|f| f.1).collect::<Vec<_>>()
            })
        };
        // 999 is no row, and does not count
        assert_eq!(first(2, 2), [3, 5]);
        assert_eq!(first(2, 4), [3, 4]);
        assert_eq!(first(2, 6), [1, 2]);
        assert_eq!(first(2, usize::MAX), [1, 2]);
        // every miss of `miss_floor` and more is read on
        assert_eq!(
            with_rows(1, |db, mut nearest| {
                let late = (2..=100).chain([1]).enumerate();
                let late = late.map(|(i, id)| (i as f32, id)).collect();
                nearest
                    .read_first(db, nodes(late), 100, Wanted::default())
                    .unwrap();
                nearest.found()[0].1
            }),
            1
        );
    }

    #[test]
    fn the_first_rows_by_their_codes_give_way_to_nearer_written_ones() {
        let picked = |k, written: &[i64]| {
            with_rows(k, |db, mut nearest| {
                nearest.read(db, written.iter().copied()).unwrap();
                nearest
                    .read_first(db, nodes(coded_order()), k, Wanted::default())
                    .unwrap();
                nearest.found()
            })
        };
        // the three that come first by their codes, nearest first
        assert_eq!(picked(3, &[]), [(3.0, 3), (4.0, 4), (5.0, 5)]);
        // rows written since have no codes: they are placed by their distances
        assert_eq!(picked(3, &[1]), [(1.0, 1), (3.0, 3), (4.0, 4)]);
        assert_eq!(picked(3, &[1, 2]), [(1.0, 1), (2.0, 2), (3.0, 3)]);
        assert_eq!(picked(3, &[100]), [(3.0, 3), (4.0, 4), (5.0, 5)]);
        assert_eq!(picked(9, &[100]).last(), Some(&(100.0, 100)));
    }

    #[test]
    fn miss_floor_stops_before_a_late_neighbor() {
        let candidates = |misses: i64| {
            (2..=11 + misses)
                .chain([1])
                .enumerate()
                .map(|(i, id)| (i as f32, id))
                .collect()
        };
        let default = Tuning::default().miss_floor;
        assert_eq!(default, 20);
        assert_eq!(rescore(10, default, candidates(19))[0], 1);
        assert_eq!(rescore(10, default, candidates(20))[0], 2);
        assert_eq!(rescore(10, 5, candidates(5))[0], 2);
        assert_eq!(rescore(10, 1, candidates(4))[0], 1);
        assert_eq!(rescore(10, 201, candidates(190))[0], 1);
    }

    #[test]
    fn rescoring_keeps_the_late_neighbor_tied_at_the_fifth_miss() {
        // After filling the heap, IDs 12 through 16 all miss. ID 1 ties the
        // last code distance, so even the shorter rule must read its vector.
        let mut candidates: Vec<_> = (2..=16).map(|id| (id as f32, id)).collect();
        candidates.push((16.0, 1));
        let exact: Vec<_> = (1..=10).collect();
        for floor in [5, Tuning::default().miss_floor] {
            assert_eq!(rescore(10, floor, candidates.clone()), exact);
        }
        candidates.last_mut().unwrap().0 = 17.0;
        assert_eq!(
            rescore(10, 5, candidates.clone()),
            (2..=11).collect::<Vec<_>>()
        );
        assert_eq!(rescore(10, Tuning::default().miss_floor, candidates), exact);
    }

    #[test]
    fn rescoring_keeps_ties_and_resets_after_a_hit() {
        let tied = |last| vec![(0.0, 2), (1.0, 3), (last, 1)];
        assert_eq!(rescore(1, 1, tied(1.0)), [1]);
        assert_eq!(rescore(1, 1, tied(2.0)), [2]);
        assert_eq!(rescore(1, 1, vec![(-2.0, 2), (-1.0, 3), (0.0, 1)]), [1]);
        let candidates = vec![(0.0, 3), (1.0, 4), (2.0, 2), (3.0, 5), (4.0, 1)];
        assert_eq!(rescore(1, 2, candidates), [1]);
    }

    #[test]
    fn more_rows_are_compared_in_a_larger_index() {
        assert_eq!(compared(40_000, 1_000), 40_000);
        assert_eq!(compared(40_000, 1_000_000), 40_000);
        assert_eq!(compared(40_000, 4_000_000), 80_000);
        assert_eq!(compared(40_000, 100_000_000), 400_000);
        assert_eq!(compared(0, 100_000_000), 0);
        assert_eq!(compared(usize::MAX, 1_000), usize::MAX);
    }

    /// A transaction that sees as many rows as are compared all goes on comparing them all when
    /// another connection has written one more and the shared copy holds it.
    #[test]
    fn a_copy_ahead_of_the_snapshot_does_not_change_which_way_it_is_searched() {
        let path =
            std::env::temp_dir().join(format!("humemdb-vector-ahead-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let open = || {
            let conn = Connection::open(&path).unwrap();
            conn.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
                .unwrap();
            let session = Arc::new(Session::new(Tuning::default()));
            add(&conn, session.clone()).unwrap();
            (conn, session)
        };
        let insert = |conn: &Connection, id: i64| {
            let v: Vec<u8> = [(id % 20) as f32, (id / 20) as f32]
                .iter()
                .flat_map(|x| x.to_le_bytes())
                .collect();
            conn.execute("INSERT INTO t(id, v) VALUES(?1, ?2)", (id, v))
                .unwrap();
        };
        let walks = |conn: &Connection, session: &Session| {
            let meta = Meta::read(conn, "i").unwrap();
            candidates(conn, session, "i", &meta, &[1.0, 1.0], 300, None)
                .unwrap()
                .is_some()
        };
        let (reader, own) = open();
        reader
            .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
            .unwrap();
        (1..=300).for_each(|id| insert(&reader, id));
        create_index(&reader, "i", "t", "v", 2, Metric::L2).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        assert!(!walks(&reader, &own));
        let (writer, other) = open();
        insert(&writer, 301);
        assert!(walks(&writer, &other), "the shared copy now holds 301 rows");
        assert!(!walks(&reader, &own), "the transaction still sees 300");
        reader.execute_batch("COMMIT").unwrap();
        drop((reader, writer));
        std::fs::remove_file(path).unwrap();
    }
}
