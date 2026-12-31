//! The search as the table-valued function [`FUNCTION`](super::FUNCTION).

use std::borrow::Cow;
use std::ffi::{CStr, c_int};
use std::marker::PhantomData;

use rusqlite::types::{Value, ValueRef};
use rusqlite::vtab::{
    Context, Filters, IndexConstraintOp, IndexInfo, Module, VTab, VTabConfig, VTabConnection,
    VTabCursor,
};
use rusqlite::{Connection, Error, Result, ffi};

use super::{BadWeight, FUNCTION, MAX_KEY, cheapest};

/// The arguments of the widest search: the statement, and two states.
const ARGUMENTS: usize = 1 + 2 * (1 + MAX_KEY);

/// Put [`FUNCTION`] on a connection. It reads only, on that connection, so it sees the open
/// transaction. A view or a trigger cannot call it.
pub fn register(conn: &Connection) -> Result<()> {
    const MODULE: Module<Table> = Module::eponymous_only_module();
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
        let hidden: String = (0..ARGUMENTS).map(|i| format!(", a{i} HIDDEN")).collect();
        let columns = std::ffi::CString::new(format!("CREATE TABLE x(weight REAL{hidden})"))?;
        Ok((
            Cow::Owned(columns),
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
            let at = usize::try_from(c.column() - 1).ok().filter(|&a| a < ARGUMENTS);
            if let Some(at) = at
                && c.operator() == IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ
            {
                if !c.is_usable() {
                    return Ok(false);
                }
                found[at] = Some(i);
            }
        }
        let given = found.iter().take_while(|f| f.is_some()).count();
        // the statement, and two states of a table number and a key each
        if given < 5 || given % 2 == 0 || found[given..].iter().any(Option::is_some) {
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
            lookup.raw_bind_parameter(i + 1, rusqlite::types::ToSqlOutput::Borrowed(k.value()))?;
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
        let values: Vec<Value> = (0..args.len())
            .map(|i| args.get(i))
            .collect::<Result<_>>()?;
        let Some(Value::Text(sql)) = values.first() else {
            return Err(failed(format!("{FUNCTION}: the statement is a text")));
        };
        let state = |v: &[Value]| -> Vec<Key> { v.iter().map(|v| Key::of(v.into())).collect() };
        let half = (values.len() - 1) / 2;
        let (start, end) = (state(&values[1..=half]), state(&values[1 + half..]));
        // a node that the row does not hold, as after an OPTIONAL MATCH that found nothing
        if [&start, &end]
            .iter()
            .any(|s| s[..2].contains(&Key::Null))
        {
            return Ok(());
        }
        // SAFETY: the cursor lives no longer than its table (`'vtab`), and the handle is the
        // connection that runs this statement
        let conn = unsafe { Connection::from_handle(self.db)? };
        self.weight = search(&conn, sql, start, &end)?;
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
