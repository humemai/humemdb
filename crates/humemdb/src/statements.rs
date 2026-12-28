//! The prepared statements of one connection, kept by the text of their SQL (#161).
//!
//! `rusqlite`'s own cache (`prepare_cached`) trims the text, hashes it with SipHash-like cost,
//! allocates an `Arc<str>` for the key on every call, and hashes again when the statement goes
//! back. A trivial call spent about 6 percent of its instructions there. This cache finds a text
//! with one multiplicative hash of its bytes, lends the statement out of its slot, and puts it
//! back into the same slot by number: a call that hits allocates nothing, hashes once, and
//! changes no table. (A first version took the statement out of a map and inserted it again; with
//! more texts in the map that cost about 300 instructions more per call, from the hash and the
//! moves of the entry.)
//!
//! A `rusqlite::Statement` borrows its connection, which a struct that holds both cannot say.
//! The statements here are held as `Statement<'static>`, and the module keeps that sound by three
//! rules, each checked or arranged here:
//!
//! 1. The cache is dropped before the connection it belongs to: [`Statements`] is a field that
//!    comes before the connection in its struct (the caller's duty, stated on [`Statements::take`]).
//! 2. The connection does not move while the cache holds a statement: the address of the
//!    `rusqlite::Connection` seen at the first use is kept, and a different address on a later
//!    call empties the cache first (a statement of a moved connection is dropped, never run;
//!    dropping one only finalizes the SQLite statement).
//! 3. A statement is lent only while the cache is borrowed for the call, and is gone from its
//!    slot while it is lent, so no two users share it.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

use rusqlite::{Connection, Statement};

/// A multiplicative hash of the bytes of a short text, in the manner of rustc's `FxHasher`.
#[derive(Default)]
pub(crate) struct Fx(u64);

const SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;

impl Fx {
    fn add(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(SEED);
    }
}

impl Hasher for Fx {
    fn write(&mut self, bytes: &[u8]) {
        let mut rest = bytes;
        while let Some((chunk, tail)) = rest.split_first_chunk::<8>() {
            self.add(u64::from_le_bytes(*chunk));
            rest = tail;
        }
        if !rest.is_empty() {
            let mut last = [0u8; 8];
            last[..rest.len()].copy_from_slice(rest);
            self.add(u64::from_le_bytes(last) ^ ((rest.len() as u64) << 56));
        }
    }

    fn write_u8(&mut self, i: u8) {
        self.add(u64::from(i));
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// What a caller found out about a statement and wrote down with [`Statements::mark`]: the
/// statement was prepared (or prepared again by SQLite) when the schema cookie of the database
/// was `schema`, and had been prepared again `reprepares` times then, by SQLite's own counter.
/// SQLite compares the cookie of the statement with the file's at the start of every run and
/// prepares the statement again when they differ, so a run that ends with the same count ran
/// under the cookie `schema`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    pub(crate) schema: i64,
    pub(crate) reprepares: i32,
}

/// One text and its statement. The statement is `None` while it is lent.
struct Slot {
    vector_schema: Option<(i64, i64)>,
    key: Box<str>,
    st: Option<Statement<'static>>,
    /// The names of the columns of the statement, as an `Arc` that every result shares, and the
    /// count of times SQLite prepared the statement again when they were read. Taken out while
    /// the statement is lent.
    columns: Option<(i32, Arc<[String]>)>,
    /// See [`Checked`]; gone with the slot, so a statement that is prepared anew has none.
    checked: Option<Checked>,
    /// Whether the statement reads a table, which makes SQLite compare the schema cookie when
    /// it runs (a statement over no table, such as `SELECT NULL WHERE 0`, does not). Found
    /// once, by `EXPLAIN`, the first time the text is marked.
    reads_a_table: Option<bool>,
}

/// The slots, and which text is in which: a text is found with one hash, and a statement that
/// goes back is put into its slot by number, with no second hash and no table change.
#[derive(Default)]
struct Inner {
    index: HashMap<Box<str>, usize, BuildHasherDefault<Fx>>,
    slots: Vec<Option<Slot>>,
    /// Numbers of `slots` that hold `None`.
    free: Vec<usize>,
    /// Where the search for a text to drop starts, so that the same one is not always dropped.
    hand: usize,
    /// Counts the times the cache was emptied: a statement lent before knows its number is stale.
    epoch: u64,
}

impl Inner {
    fn clear(&mut self) {
        self.index.clear();
        self.slots.clear();
        self.free.clear();
        self.epoch += 1;
    }

    /// Make room for one more text: drop a statement that is not lent and is not `except`. False
    /// when every statement is lent.
    fn evict(&mut self, except: &str) -> bool {
        let n = self.slots.len();
        for step in 0..n {
            let i = (self.hand + step) % n;
            if let Some(slot) = &self.slots[i]
                && slot.st.is_some()
                && *slot.key != *except
            {
                self.remove(i);
                self.hand = i + 1;
                return true;
            }
        }
        false
    }

    fn remove(&mut self, i: usize) {
        if let Some(slot) = self.slots[i].take() {
            self.index.remove(&slot.key);
            self.free.push(i);
        }
    }
}

/// The statements of one connection, at most `capacity` of them.
pub(crate) struct Statements {
    inner: RefCell<Inner>,
    capacity: usize,
    /// The address of the `rusqlite::Connection` that the statements in `inner` borrow.
    anchor: Cell<*const Connection>,
}

// SAFETY: a `Statements` belongs to one connection, in the same struct, and is used by the one
// thread that holds that connection (the pool lends it to one at a time). A statement refers to
// its connection's SQLite handle only, which SQLite (built threadsafe, `rusqlite`'s default) lets
// a thread use after another has; the pointers inside are that handle, the connection's address
// (compared, never followed), and the statements. `rusqlite::Connection` is `Send` for the same
// reason, and `Statement` is not only because it borrows the connection.
unsafe impl Send for Statements {}

/// A statement lent by [`Statements::take`]: it goes back to its slot when dropped, unless it was
/// told not to ([`Held::discard`]), or the cache was emptied meanwhile.
pub(crate) struct Held<'c> {
    cache: &'c Statements,
    /// The slot it came out of and the epoch of that, or the text of a statement that was
    /// prepared for this call (it gets a slot when it goes back, if its text has none).
    from: Origin,
    st: Option<Statement<'static>>,
    keep: bool,
    /// The slot's names of the columns while this is lent, see [`Slot`].
    columns: Option<(i32, Arc<[String]>)>,
    /// What the slot had written down when this was lent.
    checked: Option<Checked>,
}

enum Origin {
    Slot(usize, u64),
    New(Box<str>, Option<(i64, i64)>),
}

impl Statements {
    pub(crate) fn new(capacity: usize) -> Statements {
        Statements {
            inner: RefCell::new(Inner::default()),
            capacity,
            anchor: Cell::new(std::ptr::null()),
        }
    }

    /// The statement for `sql`: the one kept from an earlier call, or one prepared on `conn` now.
    ///
    /// `self` must be dropped before `conn` is closed: keep the two in one struct, with the cache
    /// declared first. `conn` must stay where it is for as long as the cache holds a statement;
    /// a call that finds it elsewhere empties the cache.
    pub(crate) fn take<'c>(
        &'c self,
        conn: &'c Connection,
        sql: &str,
    ) -> rusqlite::Result<Held<'c>> {
        self.take_with(conn, sql, || Ok(std::borrow::Cow::Borrowed(sql)))
    }

    // Schema changes can make a previously ordinary column a vector. Invalidate
    // on DDL, rather than looking up the schema on every ordinary write.
    pub(crate) fn before_schema_change(&self, sql: &str) {
        if matches!(
            crate::writing_word(sql).as_deref(),
            Some("CREATE" | "DROP" | "ALTER" | "ATTACH" | "DETACH" | "ROLLBACK")
        ) {
            self.inner.borrow_mut().clear();
        }
    }

    /// Apply schema-dependent SQL extensions only on a cache miss. A changed
    /// statement must be compiled again if a table is replaced or shadowed.
    pub(crate) fn take_with<'c, 's>(
        &'c self,
        conn: &'c Connection,
        sql: &'s str,
        rewrite: impl FnOnce() -> rusqlite::Result<std::borrow::Cow<'s, str>>,
    ) -> rusqlite::Result<Held<'c>> {
        let schema = || -> rusqlite::Result<(i64, i64)> {
            let version = |sql| conn.prepare_cached(sql)?.query_row([], |r| r.get(0));
            Ok((
                version("PRAGMA main.schema_version")?,
                version("PRAGMA temp.schema_version")?,
            ))
        };
        let here: *const Connection = conn;
        let mut inner = self.inner.borrow_mut();
        if self.anchor.get() != here {
            // moved (or the first call): nothing kept may be run against this connection
            inner.clear();
            self.anchor.set(here);
        }
        let epoch = inner.epoch;
        let hit = inner.index.get(sql).copied();
        if let Some(i) = hit
            && let Some(old) = inner.slots[i].as_ref().and_then(|slot| slot.vector_schema)
            && old != schema()?
        {
            inner.remove(i);
        }
        if let Some(i) = hit
            && let Some(slot) = &mut inner.slots[i]
            && let Some(st) = slot.st.take()
        {
            // outside a transaction this run commits: without its earlier steps, the progress check is not asked
            // after that commit because of them ([`rusqlite::StatementStatus::VmStep`] adds up over runs)
            if conn.is_autocommit() {
                st.reset_status(rusqlite::StatementStatus::VmStep);
            }
            return Ok(Held {
                cache: self,
                from: Origin::Slot(i, epoch),
                st: Some(st),
                keep: true,
                columns: slot.columns.take(),
                checked: slot.checked,
            });
        }
        drop(inner);
        crate::one_statement(sql)?;
        let text = rewrite()?;
        let vector_schema = if matches!(text, std::borrow::Cow::Owned(_)) {
            Some(schema()?)
        } else {
            None
        };
        let st = conn.prepare(&text)?;
        // SAFETY: the statement is kept only in `self.inner` and in a `Held` that borrows `self`;
        // by the rules in the module documentation, `conn` is alive and in place whenever one of
        // them is run, and the slots are dropped before `conn` is closed.
        let st: Statement<'static> = unsafe { std::mem::transmute::<Statement<'c>, _>(st) };
        Ok(Held {
            cache: self,
            from: Origin::New(Box::from(sql), vector_schema),
            st: Some(st),
            keep: true,
            columns: None,
            checked: None,
        })
    }

    /// Write down for the statement of `sql`, when it is held and not lent, that a run which
    /// ended with `reprepares` ran under the schema cookie `schema`, which the caller has
    /// checked. Nothing is written for a statement that reads no table: SQLite does not compare
    /// the cookie for it, so a later run would say nothing.
    pub(crate) fn mark(&self, conn: &Connection, sql: &str, schema: i64, reprepares: i32) {
        let mut inner = self.inner.borrow_mut();
        let Some(&i) = inner.index.get(sql) else {
            return;
        };
        let Some(slot) = &mut inner.slots[i] else {
            return;
        };
        if slot.st.is_none() {
            return;
        }
        let reads = *slot
            .reads_a_table
            .get_or_insert_with(|| reads_a_table(conn, sql));
        if reads {
            slot.checked = Some(Checked { schema, reprepares });
        }
    }

    /// The statements held now (not the ones lent).
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inner
            .borrow()
            .slots
            .iter()
            .flatten()
            .filter(|s| s.st.is_some())
            .count()
    }
}

/// Whether `sql` opens a transaction on the main database that checks its schema cookie: SQLite
/// writes a `Transaction` instruction with its fifth operand set for every statement that opens
/// a table of that database.
fn reads_a_table(conn: &Connection, sql: &str) -> bool {
    let Ok(mut st) = conn.prepare(&format!("EXPLAIN {sql}")) else {
        return false;
    };
    // the placeholders of `sql` stay unbound, which `EXPLAIN` does not mind
    let mut rows = st.raw_query();
    while let Ok(Some(r)) = rows.next() {
        let op: rusqlite::Result<(String, i64, i64)> = (|| Ok((r.get(1)?, r.get(2)?, r.get(6)?)))();
        if matches!(op, Ok((ref name, 0, p5)) if name == "Transaction" && p5 != 0) {
            return true;
        }
    }
    false
}

impl Held<'_> {
    /// The names of the columns, as one `Arc` that is made again only when SQLite has prepared
    /// the statement again since (which is the one thing that changes them): a call that
    /// collected them anew made an allocation, a copy of every name, and a free, and was 12
    /// percent of the cycles of a trivial call (#347).
    pub(crate) fn column_names(&mut self) -> Arc<[String]> {
        let count = self.get_status(rusqlite::StatementStatus::RePrepare);
        if let Some((at, names)) = &self.columns
            && *at == count
        {
            return names.clone();
        }
        let names: Arc<[String]> = self.column_names_iter().map(str::to_owned).collect();
        self.columns = Some((count, names.clone()));
        names
    }

    fn column_names_iter(&self) -> impl Iterator<Item = &str> {
        Statement::column_names(self.st.as_ref().expect("held until dropped"))
    }

    /// What was written down for this statement by [`Statements::mark`] before it was lent.
    pub(crate) fn checked(&self) -> Option<Checked> {
        self.checked
    }

    /// Finalize the statement when this is dropped, instead of keeping it.
    pub(crate) fn discard(&mut self) {
        self.keep = false;
    }
}

impl std::ops::Deref for Held<'_> {
    type Target = Statement<'static>;
    fn deref(&self) -> &Self::Target {
        self.st.as_ref().expect("held until dropped")
    }
}

impl std::ops::DerefMut for Held<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.st.as_mut().expect("held until dropped")
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let Some(mut st) = self.st.take() else { return };
        let Ok(mut inner) = self.cache.inner.try_borrow_mut() else {
            return;
        };
        let from = std::mem::replace(&mut self.from, Origin::Slot(0, 0));
        match from {
            // its own slot, still the same cache: back in, with no hash
            Origin::Slot(i, epoch) if epoch == inner.epoch => {
                if self.keep {
                    // its values would stay bound, and a text or a blob in them would stay in memory
                    st.clear_bindings();
                    if let Some(slot) = &mut inner.slots[i] {
                        slot.st = Some(st);
                        slot.columns = self.columns.take();
                    }
                } else {
                    inner.remove(i);
                }
            }
            // the cache was emptied while it was lent: it is dropped, never kept
            Origin::Slot(..) => {}
            Origin::New(key, vector_schema) => {
                if !self.keep {
                    return;
                }
                st.clear_bindings();
                // another user of the same text put its statement back first: that one stays
                if inner.index.contains_key(&*key) {
                    return;
                }
                if inner.index.len() >= self.cache.capacity && !inner.evict(&key) {
                    return;
                }
                let slot = Some(Slot {
                    vector_schema,
                    key: key.clone(),
                    st: Some(st),
                    columns: self.columns.take(),
                    checked: None,
                    reads_a_table: None,
                });
                let i = match inner.free.pop() {
                    Some(i) => {
                        inner.slots[i] = slot;
                        i
                    }
                    None => {
                        inner.slots.push(slot);
                        inner.slots.len() - 1
                    }
                };
                inner.index.insert(key, i);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)")
            .unwrap();
        c
    }

    fn ask(cache: &Statements, c: &Connection, sql: &str) -> i64 {
        let mut st = cache.take(c, sql).unwrap();
        st.query_row([], |r| r.get(0)).unwrap()
    }

    fn run(cache: &Statements, c: &Connection, sql: &str, p: impl rusqlite::Params) -> usize {
        let mut st = cache.take(c, sql).unwrap();
        st.execute(p).unwrap()
    }

    #[test]
    fn a_statement_goes_back_and_comes_out_again() {
        let c = conn();
        let cache = Statements::new(4);
        assert_eq!(cache.len(), 0);
        assert_eq!(
            run(&cache, &c, "INSERT INTO t VALUES (?1, ?2)", (1, "a")),
            1
        );
        assert_eq!(cache.len(), 1);
        // the same text finds it: the map does not grow, and the values bound before are gone
        assert_eq!(
            run(&cache, &c, "INSERT INTO t VALUES (?1, ?2)", (2, "b")),
            1
        );
        assert_eq!(cache.len(), 1);
        let n: i64 = c
            .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 2);
    }

    #[test]
    fn a_statement_in_use_is_not_in_the_map_and_a_second_user_gets_its_own() {
        let c = conn();
        let cache = Statements::new(4);
        let mut first = cache.take(&c, "SELECT ?1").unwrap();
        assert_eq!(cache.len(), 0);
        let mut second = cache.take(&c, "SELECT ?1").unwrap();
        let a: i64 = first.query_row([1], |r| r.get(0)).unwrap();
        let b: i64 = second.query_row([2], |r| r.get(0)).unwrap();
        assert_eq!((a, b), (1, 2));
        drop(first);
        drop(second);
        // both went back under one text: one entry
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn a_discarded_statement_is_not_kept() {
        let c = conn();
        let cache = Statements::new(4);
        let mut st = cache.take(&c, "SELECT 1").unwrap();
        st.discard();
        drop(st);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn the_cache_holds_at_most_its_capacity() {
        let c = conn();
        let cache = Statements::new(3);
        for i in 0..10 {
            let sql = format!("SELECT {i}");
            let mut st = cache.take(&c, &sql).unwrap();
            let _: i64 = st.query_row([], |r| r.get(0)).unwrap();
        }
        assert_eq!(cache.len(), 3);
        // what it holds still runs
        for i in 0..10 {
            let sql = format!("SELECT {i}");
            let mut st = cache.take(&c, &sql).unwrap();
            let got: i64 = st.query_row([], |r| r.get(0)).unwrap();
            assert_eq!(got, i);
        }
        assert_eq!(cache.len(), 3);
    }

    #[test]
    fn a_kept_statement_is_prepared_again_by_sqlite_after_a_schema_change() {
        let c = conn();
        let cache = Statements::new(4);
        c.execute("INSERT INTO t VALUES (1, 'x')", []).unwrap();
        {
            let st = cache.take(&c, "SELECT * FROM t").unwrap();
            let cols = st.column_count();
            assert_eq!(cols, 2);
        }
        c.execute_batch("ALTER TABLE t ADD COLUMN c INTEGER")
            .unwrap();
        let mut st = cache.take(&c, "SELECT * FROM t").unwrap();
        // SQLite prepares the statement again on its own when it runs
        let mut rows = st.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.as_ref().column_count(), 3);
    }

    fn reprepares(cache: &Statements, c: &Connection, sql: &str) -> (Option<Checked>, i32) {
        let mut st = cache.take(c, sql).unwrap();
        let mut rows = st.query([]).unwrap();
        while rows.next().unwrap().is_some() {}
        drop(rows);
        (
            st.checked(),
            st.get_status(rusqlite::StatementStatus::RePrepare),
        )
    }

    #[test]
    fn a_marked_statement_shows_when_sqlite_prepared_it_again() {
        let c = conn();
        let cache = Statements::new(4);
        let sql = "SELECT count(*) FROM t";
        assert_eq!(reprepares(&cache, &c, sql), (None, 0));
        // marked with what the caller found: the cookie, and the count after the run
        cache.mark(&c, sql, 7, 0);
        let (checked, n) = reprepares(&cache, &c, sql);
        assert_eq!(
            checked,
            Some(Checked {
                schema: 7,
                reprepares: 0
            })
        );
        assert_eq!(n, 0);
        // a change of schema, from this handle: the next run prepares the statement again
        c.execute_batch("ALTER TABLE t ADD COLUMN c INTEGER")
            .unwrap();
        let (checked, n) = reprepares(&cache, &c, sql);
        assert_eq!(n, 1, "SQLite counts its own reprepare");
        assert_ne!(checked.unwrap().reprepares, n);
    }

    #[test]
    fn a_statement_over_no_table_is_never_marked() {
        let c = conn();
        let cache = Statements::new(4);
        for sql in ["SELECT NULL WHERE 0", "SELECT 1"] {
            reprepares(&cache, &c, sql);
            cache.mark(&c, sql, 7, 0);
            assert_eq!(reprepares(&cache, &c, sql).0, None, "{sql}");
        }
        // a lent statement and a text that is not held are left alone
        let held = cache.take(&c, "SELECT count(*) FROM t").unwrap();
        cache.mark(&c, "SELECT count(*) FROM t", 7, 0);
        cache.mark(&c, "SELECT count(*) FROM never_held", 7, 0);
        drop(held);
        assert_eq!(reprepares(&cache, &c, "SELECT count(*) FROM t").0, None);
    }

    #[test]
    fn a_statement_prepared_anew_has_no_mark() {
        let c = conn();
        let cache = Statements::new(1);
        let sql = "SELECT count(*) FROM t";
        reprepares(&cache, &c, sql);
        cache.mark(&c, sql, 7, 0);
        assert!(reprepares(&cache, &c, sql).0.is_some());
        // another text takes its slot (capacity 1), and the text comes back as a new statement
        reprepares(&cache, &c, "SELECT count(a) FROM t");
        assert_eq!(reprepares(&cache, &c, sql).0, None);
    }

    #[test]
    fn the_names_of_the_columns_are_one_arc_until_sqlite_prepares_the_statement_again() {
        let c = conn();
        let cache = Statements::new(4);
        let sql = "SELECT * FROM t";
        let first = cache.take(&c, sql).unwrap().column_names();
        assert_eq!(&*first, ["a", "b"]);
        let again = cache.take(&c, sql).unwrap().column_names();
        assert!(
            Arc::ptr_eq(&first, &again),
            "made anew for the same statement"
        );
        // a text that is not kept makes its own
        let mut other = cache.take(&c, "SELECT b FROM t").unwrap();
        assert_eq!(&*other.column_names(), ["b"]);
        drop(other);
        // a schema change: the names of `SELECT *` follow it, when the statement runs again
        c.execute_batch("ALTER TABLE t ADD COLUMN c INTEGER")
            .unwrap();
        {
            let mut st = cache.take(&c, sql).unwrap();
            let mut rows = st.query([]).unwrap();
            while rows.next().unwrap().is_some() {}
        }
        let after = cache.take(&c, sql).unwrap().column_names();
        assert_eq!(&*after, ["a", "b", "c"]);
        assert!(!Arc::ptr_eq(&first, &after));
        // and the next call finds those names
        let next = cache.take(&c, sql).unwrap().column_names();
        assert!(Arc::ptr_eq(&after, &next));
    }

    #[test]
    fn a_connection_found_elsewhere_empties_the_cache_and_is_not_trusted() {
        let c1 = conn();
        let c2 = conn();
        let cache = Statements::new(4);
        run(&cache, &c1, "INSERT INTO t VALUES (1, 'a')", []);
        assert_eq!(cache.len(), 1);
        // the same cache offered another connection (what a moved connection looks like)
        run(&cache, &c2, "INSERT INTO t VALUES (7, 'z')", []);
        let n1: i64 = c1
            .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap();
        let n2: i64 = c2
            .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            (n1, n2),
            (1, 1),
            "the statement of c1 was not run on c2 or the other way"
        );
    }

    #[test]
    fn a_discarded_hit_frees_its_slot_and_the_slot_is_used_again() {
        let c = conn();
        let cache = Statements::new(2);
        drop(cache.take(&c, "SELECT 1").unwrap());
        drop(cache.take(&c, "SELECT 2").unwrap());
        assert_eq!(cache.len(), 2);
        // a hit that is discarded leaves nothing behind
        let mut st = cache.take(&c, "SELECT 1").unwrap();
        st.discard();
        drop(st);
        assert_eq!(cache.len(), 1);
        // and its slot takes the next text, so the slots do not grow past the capacity
        for i in 3..20 {
            let sql = format!("SELECT {i}");
            let mut st = cache.take(&c, &sql).unwrap();
            let got: i64 = st.query_row([], |r| r.get(0)).unwrap();
            assert_eq!(got, i);
        }
        assert_eq!(cache.len(), 2);
        assert!(cache.inner.borrow().slots.len() <= 3);
    }

    #[test]
    fn a_statement_lent_when_the_cache_is_emptied_is_dropped_not_kept() {
        let c1 = conn();
        let c2 = conn();
        let cache = Statements::new(4);
        ask(&cache, &c1, "SELECT 1");
        let lent = cache.take(&c1, "SELECT 1").unwrap();
        // another connection empties the cache while the statement is out
        ask(&cache, &c2, "SELECT 2");
        drop(lent);
        assert_eq!(
            cache.len(),
            1,
            "only the statement of the second connection"
        );
        // the text is prepared again on the connection that asks now
        let mut st = cache.take(&c2, "SELECT 1").unwrap();
        let got: i64 = st.query_row([], |r| r.get(0)).unwrap();
        assert_eq!(got, 1);
    }

    #[test]
    fn a_full_cache_of_lent_statements_keeps_nothing_new() {
        let c = conn();
        let cache = Statements::new(2);
        ask(&cache, &c, "SELECT 1");
        ask(&cache, &c, "SELECT 2");
        let a = cache.take(&c, "SELECT 1").unwrap();
        let b = cache.take(&c, "SELECT 2").unwrap();
        // both slots are out: a third text runs, and is not kept
        ask(&cache, &c, "SELECT 3");
        drop((a, b));
        assert_eq!(cache.len(), 2);
        let before = cache.inner.borrow().slots.len();
        ask(&cache, &c, "SELECT 1");
        assert_eq!(cache.inner.borrow().slots.len(), before);
    }

    #[test]
    fn the_hash_tells_short_texts_apart() {
        use std::hash::BuildHasher;
        let b = BuildHasherDefault::<Fx>::default();
        let mut seen = std::collections::HashSet::new();
        for t in [
            "",
            "a",
            "b",
            "select ?",
            "select 1",
            "select ?1",
            "SELECT ?",
            "insert",
            "inserts",
            "x".repeat(8).as_str(),
            "x".repeat(9).as_str(),
            "x".repeat(16).as_str(),
        ] {
            assert!(seen.insert(b.hash_one(t)), "{t:?}");
        }
    }
}
