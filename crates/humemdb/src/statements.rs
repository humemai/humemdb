//! The prepared statements of one connection, kept by the text of their SQL (#161).
//!
//! `rusqlite`'s own cache (`prepare_cached`) trims the text, hashes it with SipHash-like cost,
//! allocates an `Arc<str>` for the key on every call, and hashes again when the statement goes
//! back. A trivial call spent about 6 percent of its instructions there. This cache takes the
//! statement out of a map keyed by the text (one multiplicative hash of the bytes) and puts it
//! back under the same boxed key, so a call that hits allocates nothing.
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
//! 3. A statement is lent only while the cache is borrowed for the call, and is gone from the
//!    map while it is lent, so no two users share it.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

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

type Map = HashMap<Box<str>, Statement<'static>, BuildHasherDefault<Fx>>;

/// The statements of one connection, at most `capacity` of them.
pub(crate) struct Statements {
    map: RefCell<Map>,
    capacity: usize,
    /// The address of the `rusqlite::Connection` that the statements in `map` borrow.
    anchor: Cell<*const Connection>,
}

// SAFETY: a `Statements` belongs to one connection, in the same struct, and is used by the one
// thread that holds that connection (the pool lends it to one at a time). A statement refers to
// its connection's SQLite handle only, which SQLite (built threadsafe, `rusqlite`'s default) lets
// a thread use after another has; the pointers inside are that handle, the connection's address
// (compared, never followed), and the statements. `rusqlite::Connection` is `Send` for the same
// reason, and `Statement` is not only because it borrows the connection.
unsafe impl Send for Statements {}

/// A statement lent by [`Statements::take`]: it goes back under its text when dropped, unless it
/// was told not to ([`Held::discard`]) or the cache is full of other texts and drops it.
pub(crate) struct Held<'c> {
    cache: &'c Statements,
    key: Option<Box<str>>,
    st: Option<Statement<'static>>,
    keep: bool,
}

impl Statements {
    pub(crate) fn new(capacity: usize) -> Statements {
        Statements {
            map: RefCell::new(Map::default()),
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
        let here: *const Connection = conn;
        let mut map = self.map.borrow_mut();
        if self.anchor.get() != here {
            // moved (or the first call): nothing in the map may be run against this connection
            map.clear();
            self.anchor.set(here);
        }
        if let Some((key, st)) = map.remove_entry(sql) {
            return Ok(Held {
                cache: self,
                key: Some(key),
                st: Some(st),
                keep: true,
            });
        }
        drop(map);
        let st = conn.prepare(sql)?;
        // SAFETY: the statement is kept only in `self.map` and in a `Held` that borrows `self`;
        // by the rules in the module documentation, `conn` is alive and in place whenever one of
        // them is run, and the map is dropped before `conn` is closed.
        let st: Statement<'static> = unsafe { std::mem::transmute::<Statement<'c>, _>(st) };
        Ok(Held {
            cache: self,
            key: Some(Box::from(sql)),
            st: Some(st),
            keep: true,
        })
    }

    /// The statements held now.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.map.borrow().len()
    }
}

impl Held<'_> {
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
        if !self.keep {
            return;
        }
        // its values would stay bound, and a text or a blob in them would stay in memory
        st.clear_bindings();
        let Ok(mut map) = self.cache.map.try_borrow_mut() else {
            return;
        };
        let key = self.key.take();
        if map.len() >= self.cache.capacity
            && !key.as_deref().is_some_and(|k| map.contains_key(k))
            && let Some(old) = map.keys().next().cloned()
        {
            // full of other texts: one of them goes, whichever the map shows first
            map.remove(&old);
        }
        if let Some(key) = key {
            map.insert(key, st);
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
