//! `humemdb_vector_row(name, id, whole)`: the table that the triggers of an index write to. A row there puts the row `id` of the
//! index's table, as it is now, into the index; `whole` asks to look at the table as a whole. Nothing is stored in it. SQLite tells
//! it of the commit and the rollback of a transaction that wrote to it, and what the connection held for that transaction goes.

use std::borrow::Cow;
use std::ffi::CStr;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use rusqlite::vtab::{
    Context, CreateVTab, Filters, IndexInfo, Inserts, Module, TransactionVTab, UpdateVTab, Updates,
    VTab, VTabConfig, VTabConnection, VTabCursor, VTabKind,
};
use rusqlite::{Connection, Result, ffi, types::ValueRef};

use super::{Session, fail, index};

pub(super) fn register(conn: &Connection, table: &str, session: Arc<Session>) -> Result<()> {
    const MODULE: Module<WriteTable> = Module::update_module_with_tx();
    conn.create_module(table, &MODULE, Some(Aux(session)))
}

struct Aux(Arc<Session>);

// a panic in a write fails its statement, and what the connection held is checked against the database before its next use
impl std::panic::RefUnwindSafe for Aux {}

#[repr(C)]
struct WriteTable {
    base: ffi::sqlite3_vtab,
    db: *mut ffi::sqlite3,
    session: Arc<Session>,
}

// SAFETY: SQLite uses a table from one thread at a time, with its connection
unsafe impl Send for WriteTable {}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTab for WriteTable {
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
        // a schema that is not trusted may still write to it: it only brings an index up to what its table holds
        db.config(VTabConfig::Innocuous)?;
        // SAFETY: the handle is kept for the life of the table, which is the connection's
        let db = unsafe { db.handle() };
        Ok((
            Cow::Borrowed(c"CREATE TABLE x(name, id, whole, incarnation)"),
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

impl CreateVTab for WriteTable {
    const KIND: VTabKind = VTabKind::Eponymous;
}

impl UpdateVTab for WriteTable {
    fn delete(&mut self, _: ValueRef<'_>) -> Result<()> {
        Err(fail("only the triggers of an index write to this table"))
    }

    fn insert(&mut self, args: &Inserts<'_>) -> Result<i64> {
        // the first two are the rowids, then the columns
        let name: String = args.get(2)?;
        let id: Option<i64> = args.get(3)?;
        let whole: Option<i64> = args.get(4)?;
        let of: Option<i64> = args.get(5)?;
        if id.is_none() && whole.is_none() {
            return Err(fail("a row of an index has an id"));
        }
        // SAFETY: the handle is the connection that runs this statement, used only inside this call
        let conn = unsafe { Connection::from_handle(self.db) }?;
        // a panic must not cross into SQLite
        catch_unwind(AssertUnwindSafe(|| {
            index::write_row(
                &conn,
                &self.session,
                &name,
                id.filter(|_| whole.is_none()),
                of,
            )
        }))
        .map_err(|_| fail("the write of the index panicked"))??;
        Ok(0)
    }

    fn update(&mut self, _: &Updates<'_>) -> Result<()> {
        Err(fail("only the triggers of an index write to this table"))
    }
}

impl TransactionVTab for WriteTable {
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
    of: PhantomData<&'vtab WriteTable>,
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
