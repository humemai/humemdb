//! `humemdb_vector_row(name)`: what the triggers of an index call for each row of theirs that changed. The trigger first leaves the
//! row's id in the meta table of the index, as `row`, and the function takes it from there. A trigger names only tables of its own
//! database, so the id of a row in an attached one, a copy of this file too, is never found in `main`, and the write is refused.
//!
//! And `humemdb_vector_transaction`, a table without rows: SQLite tells it of the commit and the rollback of a transaction that wrote
//! to it. As the commit begins, the rows that wait are put into the graph (SQLite's full-text search writes its terms at the same
//! moment), and at the end what the connection held for that transaction goes. It is a table apart, since a rollback can come from within a
//! statement of the function, and rusqlite lends a table to one call at a time.

use std::borrow::Cow;
use std::ffi::CStr;
use std::marker::PhantomData;
use std::sync::Arc;

use rusqlite::functions::FunctionFlags;
use rusqlite::types::{Null, ValueRef};
use rusqlite::vtab::{
    Context, CreateVTab, Filters, IndexInfo, Inserts, Module, TransactionVTab, UpdateVTab, Updates,
    VTab, VTabConnection, VTabCursor, VTabKind,
};
use rusqlite::{Connection, Error, OptionalExtension, Result, ffi};

use super::{ROW, Session, fail, index};

/// Has the connection hear of the end of its transaction.
pub(super) fn listen(conn: &Connection) -> Result<()> {
    refuse_shadows(conn)?;
    conn.execute(
        "INSERT INTO main.humemdb_vector_transaction(humemdb_listens) VALUES(NULL)",
        [],
    )
    .map(drop)
}

/// SQLite reads a table or view that has the name of a module of this crate in place of the module.
/// The transaction's is written to in `main` only, so a temporary table does not stand in for it.
pub(super) fn refuse_shadows(conn: &Connection) -> Result<()> {
    let taken: Option<String> = conn
        .prepare_cached(
            "SELECT name FROM main.sqlite_schema WHERE type IN ('table', 'view') \
             AND name COLLATE NOCASE IN ('humemdb_vector_transaction', 'humemdb_vector_search') \
             UNION ALL SELECT name FROM temp.sqlite_schema WHERE type IN ('table', 'view') \
             AND name = 'humemdb_vector_search' COLLATE NOCASE",
        )?
        .query_row([], |r| r.get(0))
        .optional()?;
    match taken {
        Some(name) => Err(fail(format!(
            "'{name}' is the name of a part of the vector index: rename that table or view"
        ))),
        None => Ok(()),
    }
}

pub(super) fn register(conn: &Connection, session: Arc<Session>) -> Result<()> {
    const MODULE: Module<Transaction> = Module::update_module_with_tx();
    conn.create_module(
        "humemdb_vector_transaction",
        &MODULE,
        Some(Aux(session.clone())),
    )?;
    // a schema that is not trusted may still call it: it only brings an index up to what its table holds
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS;
    conn.create_scalar_function(ROW, 1, flags, move |ctx| {
        let name: String = ctx.get(0)?;
        // SAFETY: the connection that runs this statement, used only inside this call
        let conn = unsafe { ctx.get_connection() }?;
        let done = session.with(&conn, |conn| index::write_row(conn, &session, &name));
        done.map(|()| Null).map_err(|e| match e {
            // rusqlite gives a function's error its code or its message: a full disk stays one
            Error::SqliteFailure(e, Some(_)) if e.extended_code.get() != ffi::SQLITE_ERROR => {
                Error::SqliteFailure(e, None)
            }
            e => e,
        })
    })
}

struct Aux(Arc<Session>);

// what the connection held is checked against the database before its next use
impl std::panic::RefUnwindSafe for Aux {}

#[repr(C)]
struct Transaction {
    base: ffi::sqlite3_vtab,
    db: *mut ffi::sqlite3,
    session: Arc<Session>,
}

// SAFETY: SQLite uses a table from one thread at a time, with its connection
unsafe impl Send for Transaction {}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTab for Transaction {
    type Aux = Aux;
    type Cursor<'vtab> = Nothing<'vtab>;

    fn connect(
        db: &mut VTabConnection,
        aux: Option<&Aux>,
        _: &str,
        _: &str,
        _: &str,
        _: &[&str],
    ) -> Result<(Cow<'static, CStr>, Self)> {
        let session = aux.ok_or_else(|| fail("no session"))?.0.clone();
        // SAFETY: the handle is kept for the life of the table, which is the connection's
        let db = unsafe { db.handle() };
        // SAFETY: the module was registered with the session of this connection
        unsafe { session.keep(db) }?;
        Ok((
            Cow::Borrowed(c"CREATE TABLE x(humemdb_listens)"),
            Self {
                base: ffi::sqlite3_vtab::default(),
                db,
                session,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        info.set_estimated_cost(1.0);
        Ok(true)
    }

    fn open(&self) -> Result<Nothing<'_>> {
        Ok(Nothing {
            base: ffi::sqlite3_vtab_cursor::default(),
            of: PhantomData,
        })
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        self.session.let_go();
    }
}

impl CreateVTab for Transaction {
    const KIND: VTabKind = VTabKind::Eponymous;
}

impl UpdateVTab for Transaction {
    fn delete(&mut self, _: ValueRef<'_>) -> Result<()> {
        Ok(())
    }

    fn insert(&mut self, _: &Inserts<'_>) -> Result<i64> {
        Ok(0)
    }

    fn update(&mut self, _: &Updates<'_>) -> Result<()> {
        Ok(())
    }
}

impl TransactionVTab for Transaction {
    /// The commit begins: the last moment to write. An error here rolls the transaction back.
    fn sync(&mut self) -> Result<()> {
        let names: Vec<String> = self.session.waiting.lock().keys().cloned().collect();
        if names.is_empty() {
            return Ok(());
        }
        // SAFETY: the connection of this table, which is committing; its statements end before this call does
        let conn = unsafe { Connection::from_handle(self.db) }?;
        let last = conn.last_insert_rowid();
        let done = self.session.with(&conn, |conn| {
            names
                .iter()
                .try_for_each(|name| index::flush(conn, &self.session, name))
        });
        // the row that the user inserted, not the last one of the tables of an index
        // SAFETY: the same connection
        unsafe { ffi::sqlite3_set_last_insert_rowid(self.db, last) };
        done
    }

    fn commit(&mut self) -> Result<()> {
        self.session.end_of_transaction();
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        self.session.end_of_transaction();
        Ok(())
    }
}

/// The table holds no rows.
#[repr(C)]
struct Nothing<'vtab> {
    base: ffi::sqlite3_vtab_cursor,
    of: PhantomData<&'vtab Transaction>,
}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTabCursor for Nothing<'_> {
    fn filter(&mut self, _: std::ffi::c_int, _: Option<&CStr>, _: &Filters<'_>) -> Result<()> {
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        Ok(())
    }

    fn eof(&self) -> bool {
        true
    }

    fn column(&self, _: &mut Context, _: std::ffi::c_int) -> Result<()> {
        Ok(())
    }

    fn rowid(&self) -> Result<i64> {
        Ok(0)
    }
}
