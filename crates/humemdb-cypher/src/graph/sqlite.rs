//! The computation as the table-valued function [`FUNCTION`](super::FUNCTION).

use std::borrow::Cow;
use std::collections::HashMap;
use std::ffi::{CStr, c_int};
use std::marker::PhantomData;

use rusqlite::types::{Value, ValueRef};
use rusqlite::vtab::{
    Context, Filters, IndexConstraintOp, IndexInfo, Module, VTab, VTabConfig, VTabConnection,
    VTabCursor,
};
use rusqlite::{Connection, Error, Result, ffi};

use super::{FUNCTION, components, page_rank};

/// The columns `value` and `state`, and then the three arguments.
const STATE_COLUMN: c_int = 1;
const ARGUMENTS: usize = 3;

/// The work between two looks for a limit, in nodes and relationships.
const TICK_EVERY: usize = 1 << 20;
/// A statement of more instructions than SQLite runs between two calls of a progress handler, so
/// that running it asks for an interrupt, a time limit, and the caller's own check.
const TICK: &str = "WITH RECURSIVE c(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM c WHERE i < 5000) SELECT count(*) FROM c";

/// Put [`FUNCTION`] on a connection. It reads only, on that connection, so it sees the open
/// transaction. A view or a trigger cannot call it. It needs the function
/// [`crate::dijkstra::STATE`] for its statements.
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
        let columns = c"CREATE TABLE x(value, state, algorithm HIDDEN, nodes HIDDEN, edges HIDDEN)";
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
        let mut state = None;
        for (i, c) in info.constraints().enumerate() {
            if c.operator() != IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ {
                continue;
            }
            if c.column() == STATE_COLUMN {
                if c.is_usable() {
                    state = Some(i);
                }
            } else if let Some(at) = usize::try_from(c.column() - STATE_COLUMN - 1)
                .ok()
                .filter(|&a| a < ARGUMENTS)
            {
                if !c.is_usable() {
                    return Ok(false);
                }
                found[at] = Some(i);
            }
        }
        if found.iter().any(Option::is_none) {
            return Err(failed(format!(
                "{FUNCTION} takes an algorithm, a statement of the nodes, and one of the relationships"
            )));
        }
        for (at, i) in found.iter().flatten().chain(state.iter()).enumerate() {
            let mut usage = info.constraint_usage(*i);
            usage.set_argv_index(at as c_int + 1);
            usage.set_omit(true);
        }
        info.set_idx_num(c_int::from(state.is_some()));
        // a look-up by state costs next to nothing and a scan very much, so that SQLite reads
        // the node first and asks for its state, and does not scan the scores once per node
        let (cost, rows) = if state.is_some() {
            (1.0, 1)
        } else {
            (1e12, 1_000_000)
        };
        info.set_estimated_cost(cost);
        info.set_estimated_rows(rows);
        Ok(true)
    }

    fn open(&self) -> Result<Cursor<'_>> {
        Ok(Cursor {
            base: ffi::sqlite3_vtab_cursor::default(),
            db: self.db,
            computed: None,
            at: 0,
            end: 0,
            of: PhantomData,
        })
    }
}

fn failed(message: String) -> Error {
    Error::ModuleError(message)
}

/// The answer for one graph.
struct Computed {
    arguments: [String; ARGUMENTS],
    states: Vec<Vec<u8>>,
    numbers: HashMap<Vec<u8>, u32>,
    values: Vec<Value>,
}

/// Looks for a limit each [`TICK_EVERY`] of work.
struct Ticker<'a> {
    conn: &'a Connection,
    work: usize,
    looked: bool,
}

impl Ticker<'_> {
    fn add(&mut self, work: usize) -> Result<()> {
        self.work += work;
        if self.work >= TICK_EVERY {
            self.work = 0;
            self.looked = true;
            self.look()?;
        }
        Ok(())
    }

    /// One more look after work that was long enough for one.
    fn finish(&self) -> Result<()> {
        if self.looked { self.look() } else { Ok(()) }
    }

    fn look(&self) -> Result<()> {
        self.conn.prepare_cached(TICK)?.query_row([], |_| Ok(()))
    }
}

/// A statement of the function's own caller that reads `columns` columns and writes nothing.
fn reads<'c>(conn: &'c Connection, sql: &str, columns: usize) -> Result<rusqlite::Statement<'c>> {
    let statement = conn.prepare(sql)?;
    // a statement such as COMMIT has no column, and is not run
    if !statement.readonly()
        || statement.column_count() < columns
        || statement.parameter_count() > 0
    {
        return Err(failed(format!(
            "{FUNCTION}: a statement reads states and takes no parameters"
        )));
    }
    Ok(statement)
}

fn compute(conn: &Connection, arguments: [String; ARGUMENTS]) -> Result<Computed> {
    let [algorithm, node_sql, edge_sql] = &arguments;
    let mut ticker = Ticker {
        conn,
        work: 0,
        looked: false,
    };
    let mut states: Vec<Vec<u8>> = Vec::new();
    let mut numbers: HashMap<Vec<u8>, u32> = HashMap::new();
    let mut statement = reads(conn, node_sql, 1)?;
    let mut rows = statement.raw_query();
    while let Some(r) = rows.next()? {
        let state = match r.get_ref(0)? {
            ValueRef::Blob(state) => state.to_vec(),
            // the table of a row without a key: two such rows cannot be told apart
            ValueRef::Text(table) => {
                return Err(failed(format!(
                    "{algorithm}: a node of the table {} has NULL in its key: give every node a key",
                    String::from_utf8_lossy(table)
                )));
            }
            _ => continue,
        };
        if numbers.contains_key(&state) {
            continue;
        }
        let number = u32::try_from(states.len())
            .map_err(|_| failed(format!("{FUNCTION}: more than 4294967295 nodes")))?;
        numbers.insert(state.clone(), number);
        states.push(state);
    }
    let mut edges: Vec<(u32, u32)> = Vec::new();
    let mut statement = reads(conn, edge_sql, 2)?;
    let mut rows = statement.raw_query();
    while let Some(r) = rows.next()? {
        let end = |i| -> Result<Option<u32>> {
            let state = r.get_ref(i)?.as_blob_or_null()?;
            Ok(state.and_then(|s| numbers.get(s).copied()))
        };
        // a relationship that refers to a node which does not exist is not in the graph
        if let (Some(from), Some(to)) = (end(0)?, end(1)?) {
            edges.push((to, from));
        }
    }
    ticker.add(edges.len())?;
    let values: Vec<Value> = match algorithm.as_str() {
        _ if states.is_empty() => Vec::new(),
        "page_rank" => {
            // one order of the sums; the groups need none
            edges.sort_unstable();
            page_rank(states.len(), &edges, |work| ticker.add(work))?
                .into_iter()
                .map(Value::Real)
                .collect()
        }
        "weakly_connected_components" => components(states.len(), &edges, |work| ticker.add(work))?
            .into_iter()
            .map(Value::Integer)
            .collect(),
        other => return Err(failed(format!("{FUNCTION}: no algorithm {other}"))),
    };
    // a limit that passed during the last of the work stops the statement too
    ticker.finish()?;
    Ok(Computed {
        arguments,
        states,
        numbers,
        values,
    })
}

#[repr(C)]
struct Cursor<'vtab> {
    base: ffi::sqlite3_vtab_cursor,
    db: *mut ffi::sqlite3,
    /// Kept while the statement runs: it asks once for each node.
    computed: Option<Computed>,
    at: usize,
    end: usize,
    of: PhantomData<&'vtab Table>,
}

// SAFETY: `base` is the first field, and the methods do what the module's contract asks
unsafe impl VTabCursor for Cursor<'_> {
    fn filter(&mut self, by_state: c_int, _: Option<&CStr>, args: &Filters<'_>) -> Result<()> {
        (self.at, self.end) = (0, 0);
        // compared where they are: a look-up for each node must not copy the statements
        let same = self.computed.as_ref().is_some_and(|c| {
            args.iter()
                .zip(&c.arguments)
                .all(|(given, kept)| given.as_str().is_ok_and(|g| g == kept))
        });
        if !same {
            let arguments = [args.get(0)?, args.get(1)?, args.get(2)?];
            // SAFETY: the cursor lives no longer than its table (`'vtab`), and the handle is
            // the connection that runs this statement
            let conn = unsafe { Connection::from_handle(self.db)? };
            self.computed = Some(compute(&conn, arguments)?);
        }
        let computed = self.computed.as_ref().expect("computed above");
        if by_state == 0 {
            self.end = computed.states.len();
        } else if let Some(state) = args.get::<Option<Vec<u8>>>(ARGUMENTS)?
            && let Some(&number) = computed.numbers.get(&state)
        {
            (self.at, self.end) = (number as usize, number as usize + 1);
        }
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.at += 1;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.at >= self.end
    }

    fn column(&self, ctx: &mut Context, column: c_int) -> Result<()> {
        let computed = self.computed.as_ref().expect("a row was computed");
        match column {
            0 => ctx.set_result(&computed.values[self.at]),
            STATE_COLUMN => ctx.set_result(&computed.states[self.at]),
            _ => ctx.set_result(Option::<i64>::None),
        }
    }

    fn rowid(&self) -> Result<i64> {
        Ok(self.at as i64 + 1)
    }
}
