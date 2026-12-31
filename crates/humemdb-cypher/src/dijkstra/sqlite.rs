//! The search as the table-valued function [`FUNCTION`](super::FUNCTION).

use std::borrow::Cow;
use std::ffi::{CStr, c_int};
use std::marker::PhantomData;

use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;
use rusqlite::vtab::{
    Context, Filters, IndexConstraintOp, IndexInfo, Module, VTab, VTabConfig, VTabConnection,
    VTabCursor,
};
use rusqlite::{Connection, Error, Result, ffi};

use super::{BadWeight, FUNCTION, STATE, cheapest};

/// The statement, the start, and the end.
const ARGUMENTS: usize = 3;

/// Put [`FUNCTION`] and [`STATE`] on a connection. The search reads only, on that connection, so
/// it sees the open transaction. A view or a trigger cannot call it.
pub fn register(conn: &Connection) -> Result<()> {
    const MODULE: Module<Table> = Module::eponymous_only_module();
    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    conn.create_scalar_function(STATE, -1, flags, |ctx| {
        // a node that the row does not hold, as after an OPTIONAL MATCH that found nothing
        if ctx.len() < 2 || (0..2).any(|i| ctx.get_raw(i) == ValueRef::Null) {
            return Ok(None);
        }
        let mut state = Vec::new();
        for i in 0..ctx.len() {
            Key::of(ctx.get_raw(i)).write(&mut state);
        }
        Ok(Some(state))
    })?;
    conn.create_module(FUNCTION, &MODULE, None)
}

#[repr(C)]
struct Table {
    base: ffi::sqlite3_vtab,
    db: *mut ffi::sqlite3,
}

// SAFETY: SQLite uses a table from one thread at a time, with its connection
unsafe impl Send for Table {}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTab for Table {
    type Aux = ();
    type Cursor<'vtab> = Cursor<'vtab>;

    fn connect(
        db: &mut VTabConnection,
        _: Option<&()>,
        _: &str,
        _: &str,
        _: &str,
        _: &[&str],
    ) -> Result<(Cow<'static, CStr>, Self)> {
        // it prepares the text it is given: not for the views and triggers of a schema
        db.config(VTabConfig::DirectOnly)?;
        // SAFETY: the handle is kept for the life of the table, which is the connection's
        let db = unsafe { db.handle() };
        let columns = c"CREATE TABLE x(weight REAL, statement HIDDEN, start HIDDEN, stop HIDDEN)";
        Ok((
            Cow::Borrowed(columns),
            Self {
                base: ffi::sqlite3_vtab::default(),
                db,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        let mut found = [None; ARGUMENTS];
        for (i, c) in info.constraints().enumerate() {
            // column 0 is `weight`
            let at = usize::try_from(c.column() - 1)
                .ok()
                .filter(|&a| a < ARGUMENTS);
            if let Some(at) = at
                && c.operator() == IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ
            {
                if !c.is_usable() {
                    return Ok(false);
                }
                found[at] = Some(i);
            }
        }
        if found.iter().any(Option::is_none) {
            return Err(failed(format!(
                "{FUNCTION} takes a statement, the state of the start, and the state of the end"
            )));
        }
        for (at, i) in found.iter().flatten().enumerate() {
            let mut usage = info.constraint_usage(*i);
            usage.set_argv_index(at as c_int + 1);
            usage.set_omit(true);
        }
        info.set_estimated_cost(1000.0);
        info.set_estimated_rows(1);
        Ok(true)
    }

    fn open(&self) -> Result<Cursor<'_>> {
        Ok(Cursor {
            base: ffi::sqlite3_vtab_cursor::default(),
            db: self.db,
            weight: None,
            of: PhantomData,
        })
    }
}

fn failed(message: String) -> Error {
    Error::ModuleError(message)
}

impl From<BadWeight> for Error {
    fn from(e: BadWeight) -> Self {
        failed(e.to_string())
    }
}

/// A value of a key, as the columns of the edges and the nodes hold it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Key {
    Null,
    Integer(i64),
    Real(u64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

impl Key {
    fn of(v: ValueRef<'_>) -> Self {
        match v {
            ValueRef::Null => Self::Null,
            ValueRef::Integer(i) => Self::Integer(i),
            // SQLite finds 1.0 equal to 1, in a column without a type too
            ValueRef::Real(r) if r as i64 as f64 == r && r < i64::MAX as f64 => {
                Self::Integer(r as i64)
            }
            ValueRef::Real(r) => Self::Real(r.to_bits()),
            ValueRef::Text(t) => Self::Text(t.to_vec()),
            ValueRef::Blob(b) => Self::Blob(b.to_vec()),
        }
    }

    /// Append the value to a state: its type, its length, and its bytes.
    fn write(&self, state: &mut Vec<u8>) {
        let (of, bytes): (u8, Vec<u8>) = match self {
            Self::Null => (0, Vec::new()),
            Self::Integer(i) => (1, i.to_le_bytes().to_vec()),
            Self::Real(r) => (2, r.to_le_bytes().to_vec()),
            Self::Text(t) => (3, t.clone()),
            Self::Blob(b) => (4, b.clone()),
        };
        state.push(of);
        state.extend((bytes.len() as u64).to_le_bytes());
        state.extend(bytes);
    }

    /// The values of a state, or `None` when `state` is not one.
    fn read(mut state: &[u8]) -> Option<Vec<Self>> {
        let mut out = Vec::new();
        while let Some((&of, rest)) = state.split_first() {
            let (length, rest) = rest.split_first_chunk::<8>()?;
            let length = usize::try_from(u64::from_le_bytes(*length)).ok()?;
            let (bytes, rest) = rest.split_at_checked(length)?;
            out.push(match of {
                0 => Self::Null,
                1 => Self::Integer(i64::from_le_bytes(bytes.try_into().ok()?)),
                2 => Self::Real(u64::from_le_bytes(bytes.try_into().ok()?)),
                3 => Self::Text(bytes.to_vec()),
                4 => Self::Blob(bytes.to_vec()),
                _ => return None,
            });
            state = rest;
        }
        Some(out)
    }

    fn value(&self) -> ValueRef<'_> {
        match self {
            Self::Null => ValueRef::Null,
            Self::Integer(i) => ValueRef::Integer(*i),
            Self::Real(r) => ValueRef::Real(f64::from_bits(*r)),
            Self::Text(t) => ValueRef::Text(t),
            Self::Blob(b) => ValueRef::Blob(b),
        }
    }
}

#[repr(C)]
struct Cursor<'vtab> {
    base: ffi::sqlite3_vtab_cursor,
    db: *mut ffi::sqlite3,
    weight: Option<f64>,
    of: PhantomData<&'vtab Table>,
}

fn search(conn: &Connection, sql: &str, start: Vec<Key>, end: &[Key]) -> Result<Option<f64>> {
    let width = start.len();
    let mut lookup = conn.prepare(sql)?;
    // a statement without the columns of a neighbour, such as COMMIT, is not run
    if !lookup.readonly() || lookup.column_count() != width + 1 || lookup.parameter_count() > width
    {
        return Err(failed(format!(
            "{FUNCTION}: the statement reads the {width} values of a state and gives a state and a weight"
        )));
    }
    cheapest(start, &end.to_vec(), |node: &Vec<Key>, out| {
        for (i, k) in node.iter().take(lookup.parameter_count()).enumerate() {
            lookup.raw_bind_parameter(i + 1, k.value())?;
        }
        // each step of the lookup counts for the progress handler and sees an interrupt, so a
        // limit of the statement stops the search
        let mut rows = lookup.raw_query();
        while let Some(r) = rows.next()? {
            let next = (0..width)
                .map(|i| r.get_ref(i).map(Key::of))
                .collect::<Result<Vec<_>>>()?;
            let weight = match r.get_ref(width)? {
                ValueRef::Integer(i) => i as f64,
                ValueRef::Real(w) => w,
                _ => return Err(BadWeight::Relationship.into()),
            };
            out(next, weight);
        }
        Ok(())
    })
}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTabCursor for Cursor<'_> {
    fn filter(&mut self, _: c_int, _: Option<&CStr>, args: &Filters<'_>) -> Result<()> {
        self.weight = None;
        let sql: String = args.get(0)?;
        let start: Option<Vec<u8>> = args.get(1)?;
        let end: Option<Vec<u8>> = args.get(2)?;
        // a null state is a node that the row does not hold
        let (Some(start), Some(end)) = (start, end) else {
            return Ok(());
        };
        let (Some(start), Some(end)) = (Key::read(&start), Key::read(&end)) else {
            return Err(failed(format!("{FUNCTION}: a state is made by {STATE}")));
        };
        if start.is_empty() || start.len() != end.len() {
            return Err(failed(format!(
                "{FUNCTION}: the two states have the same number of values"
            )));
        }
        // SAFETY: the cursor lives no longer than its table (`'vtab`), and the handle is the
        // connection that runs this statement
        let conn = unsafe { Connection::from_handle(self.db)? };
        self.weight = search(&conn, &sql, start, &end)?;
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.weight = None;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.weight.is_none()
    }

    fn column(&self, ctx: &mut Context, column: c_int) -> Result<()> {
        match column {
            0 => ctx.set_result(self.weight),
            _ => ctx.set_result(Option::<i64>::None),
        }
    }

    fn rowid(&self) -> Result<i64> {
        Ok(1)
    }
}
