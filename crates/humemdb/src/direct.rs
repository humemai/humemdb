//! The direct path of a `CREATE` of nodes of one table (#575): the plan is
//! [`humemdb_cypher::write::Direct`]. Every value is checked first against what its column stores
//! unchanged; the rows go in through one prepared insert in the savepoint of the statement; the
//! type each stored value reads back as is compared with the type that was given (SQLite's column
//! affinity can change it), and a table that refers to the new key is asked for a row that names
//! it. Whatever is in doubt, including an error of SQLite, rolls the savepoint back and returns
//! `None`: the runner then runs the steps of the program, which give the error or the rows. So
//! this path never raises an error of its own and never decides that a row is allowed that the
//! steps would refuse.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use humemdb_cypher::Program;
use humemdb_cypher::write::{
    Counters, Direct, DirectBatch, DirectColumn, DirectSource, Relate, Upsert, Want,
};
use rusqlite::types::ValueRef;

use crate::statements::Held;
use crate::value::Value;
use crate::{Connection, Given, Result, Rows, notice};

/// The value as SQLite stores it, when the column keeps it as it is.
fn cell(v: &Value, want: Want) -> Option<ValueRef<'_>> {
    Some(match (v, want) {
        (Value::Integer(i), Want::Integer | Want::Any) => ValueRef::Integer(*i),
        (Value::Real(f), Want::Float | Want::Any) if f.is_finite() => ValueRef::Real(*f),
        (Value::Text(t), Want::Text | Want::Any) => ValueRef::Text(t.as_bytes()),
        (Value::Blob(b), Want::Blob | Want::Any) => ValueRef::Blob(b),
        _ => return None,
    })
}

fn class(v: &ValueRef<'_>) -> u8 {
    match v {
        ValueRef::Integer(_) => 0,
        ValueRef::Real(_) => 1,
        ValueRef::Text(_) => 2,
        _ => 3,
    }
}

fn tag(v: &ValueRef<'_>) -> &'static str {
    match v {
        ValueRef::Integer(_) => "integer",
        ValueRef::Real(_) => "real",
        ValueRef::Text(_) => "text",
        _ => "blob",
    }
}

/// The values of one statement that are the same on every row, and the list of rows.
struct Gathered<'g> {
    consts: Vec<Option<Cow<'g, Value>>>,
    list: Option<Cow<'g, Value>>,
    count: usize,
}

/// Read the parameters a plan's values come from: `None` when an `UNWIND` has no list, or an
/// empty one, which the steps answer.
fn gather<'g>(
    columns: &[DirectColumn],
    unwind: Option<&str>,
    given: &'g Given<'_>,
) -> Option<Gathered<'g>> {
    let consts = columns
        .iter()
        .map(|c| match &c.source {
            DirectSource::Param(name) | DirectSource::Entry(name, _) => given.get(name),
            _ => None,
        })
        .collect();
    let list = unwind.and_then(|n| given.get(n));
    let count = match (unwind, list.as_deref()) {
        (None, _) => 1,
        (Some(_), Some(Value::List(v))) if !v.is_empty() => v.len(),
        _ => return None,
    };
    Some(Gathered {
        consts,
        list,
        count,
    })
}

impl Gathered<'_> {
    /// Every value of every row, each as its column stores it unchanged; `None` at the first one
    /// that is not (a null, another type, a missing key), before anything is written.
    fn cells<'v>(&'v self, columns: &'v [DirectColumn]) -> Option<Vec<ValueRef<'v>>> {
        let rows: &[Value] = match self.list.as_deref() {
            Some(Value::List(v)) => v,
            _ => &[],
        };
        let mut cells = Vec::with_capacity(self.count * columns.len());
        for r in 0..self.count {
            for (i, c) in columns.iter().enumerate() {
                cells.push(fetch(c, self.consts[i].as_deref(), rows, r)?);
            }
        }
        Some(cells)
    }
}

fn fetch<'v>(
    c: &'v DirectColumn,
    constant: Option<&'v Value>,
    rows: &'v [Value],
    r: usize,
) -> Option<ValueRef<'v>> {
    match &c.source {
        DirectSource::Int(v) if matches!(c.want, Want::Integer | Want::Any) => {
            Some(ValueRef::Integer(*v))
        }
        DirectSource::Float(v) if matches!(c.want, Want::Float | Want::Any) => {
            Some(ValueRef::Real(*v))
        }
        DirectSource::Str(s) if matches!(c.want, Want::Text | Want::Any) => {
            Some(ValueRef::Text(s.as_bytes()))
        }
        DirectSource::Param(_) => cell(constant?, c.want),
        DirectSource::Entry(_, key) => match constant? {
            Value::Map(m) => cell(m.get(key)?, c.want),
            _ => None,
        },
        DirectSource::Field(key) => match rows.get(r)? {
            Value::Map(m) => cell(m.get(key)?, c.want),
            _ => None,
        },
        _ => None,
    }
}

/// Whether a stored value is the given one, as Cypher compares: the same type and the same bytes.
fn same(stored: ValueRef<'_>, given: ValueRef<'_>) -> bool {
    match (stored, given) {
        (ValueRef::Integer(a), ValueRef::Integer(b)) => a == b,
        (ValueRef::Real(a), ValueRef::Real(b)) => a.to_bits() == b.to_bits(),
        (ValueRef::Text(a), ValueRef::Text(b)) => a == b,
        (ValueRef::Blob(a), ValueRef::Blob(b)) => a == b,
        _ => false,
    }
}

/// A key of one row as bytes, for telling whether a list holds it twice.
fn key_bytes(v: &ValueRef<'_>, out: &mut Vec<u8>) {
    let bytes: Vec<u8>;
    let (tag, body): (u8, &[u8]) = match v {
        ValueRef::Integer(i) => {
            bytes = i.to_le_bytes().to_vec();
            (0, &bytes)
        }
        ValueRef::Real(f) => {
            // 0.0 and -0.0 are one key to SQLite
            bytes = (if *f == 0.0 { 0.0f64 } else { *f })
                .to_bits()
                .to_le_bytes()
                .to_vec();
            (1, &bytes)
        }
        ValueRef::Text(t) => (2, t),
        ValueRef::Blob(b) => (3, b),
        ValueRef::Null => (4, &[]),
    };
    out.push(tag);
    out.extend((body.len() as u64).to_le_bytes());
    out.extend(body);
}

/// One prepared write of the direct path, with the variant that reads back the types.
struct Writing<'c> {
    plain: Option<Held<'c>>,
    checked: Option<Held<'c>>,
}

/// Whether a table can be asked for a column's values by an index, or has no rows to ask.
const INDEXED: &str = "SELECT EXISTS (SELECT 1 FROM temp.pragma_index_list(?1, 'main') AS il, \
    temp.pragma_index_info(il.name, 'main') AS ii WHERE NOT il.partial AND ii.seqno = 0 \
    AND ii.name = ?2 COLLATE NOCASE) OR EXISTS (SELECT 1 FROM temp.pragma_table_info(?1, 'main') \
    WHERE pk = 1 AND name = ?2 COLLATE NOCASE AND upper(type) = 'INTEGER' \
    AND (SELECT count(*) FROM temp.pragma_table_info(?1, 'main') WHERE pk > 0) = 1)";

impl Connection {
    /// Whether a table that refers to the nodes of a batch has rows, and then whether an index
    /// answers for its column: `None` when there is nothing to ask.
    fn batch_index(&self, b: &DirectBatch) -> rusqlite::Result<Option<bool>> {
        let empty = self
            .statements
            .take(&self.conn, &b.any)?
            .query([])?
            .next()?
            .is_none();
        if empty {
            return Ok(None);
        }
        if b.empty_only {
            return Ok(Some(false));
        }
        self.statements
            .take(&self.conn, INDEXED)?
            .query_row([&b.holder, &b.column], |r| r.get(0))
            .map(Some)
    }

    /// Whether `batch_clear` can answer for these tables: asked before the first row is written, so
    /// that a batch that has to take the steps is not written and rolled back first.
    fn batch_askable(&self, batch: &[DirectBatch]) -> rusqlite::Result<bool> {
        for b in batch {
            if self.batch_index(b)? == Some(false) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether no row of a table that refers to the nodes of a batch names any of their `keys`,
    /// one statement for each table that has rows. A table that has rows and no index on the
    /// column is not asked (the statement would read all of it), and nor is a key that JSON does
    /// not carry as it is: `false`, a doubt, and the caller falls back.
    fn batch_clear(&self, batch: &[DirectBatch], keys: &[ValueRef<'_>]) -> rusqlite::Result<bool> {
        if batch.is_empty() {
            return Ok(true);
        }
        let mut list = String::from("[");
        for (i, k) in keys.iter().enumerate() {
            if i > 0 {
                list.push(',');
            }
            match k {
                ValueRef::Integer(n) => list.push_str(&n.to_string()),
                ValueRef::Text(t) => match std::str::from_utf8(t) {
                    Ok(s) => list.push_str(&serde_json::to_string(s).unwrap_or_default()),
                    Err(_) => return Ok(false),
                },
                _ => return Ok(false),
            }
        }
        list.push(']');
        for b in batch {
            match self.batch_index(b)? {
                None => continue,
                // a table that refers to itself can have its first rows from this batch
                Some(false) => return Ok(false),
                Some(true) => {}
            }
            let mut st = self.statements.take(&self.conn, &b.sql)?;
            if st.query([&list])?.next()?.is_some() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Connection {
    /// Write one row with `plain`, or, where a column could change a value, with `checked`, whose
    /// types are compared with those given. `Ok(None)` is a doubt: the caller rolls back.
    fn write_row<'c>(
        &'c self,
        slot: &mut Writing<'c>,
        (plain, checked): (&str, &str),
        bind: &[ValueRef<'_>],
        values: usize,
        careful: bool,
    ) -> rusqlite::Result<Option<usize>> {
        if !careful {
            if slot.plain.is_none() {
                slot.plain = Some(self.statements.take(&self.conn, plain)?);
            }
            let st = slot.plain.as_mut().expect("taken above");
            for (i, c) in bind.iter().enumerate() {
                st.raw_bind_parameter(i + 1, *c)?;
            }
            return Ok(Some(st.raw_execute()?));
        }
        if slot.checked.is_none() {
            slot.checked = Some(self.statements.take(&self.conn, checked)?);
        }
        let st = slot.checked.as_mut().expect("taken above");
        for (i, c) in bind.iter().enumerate() {
            st.raw_bind_parameter(i + 1, *c)?;
        }
        let mut found = st.raw_query();
        let mut n = 0;
        while let Some(got) = found.next()? {
            for (i, c) in bind[..values].iter().enumerate() {
                if got.get_ref(i)?.as_str()? != tag(c) {
                    return Ok(None);
                }
            }
            n += 1;
        }
        Ok(Some(n))
    }
}

impl Connection {
    /// Insert the new nodes of a relate plan, row by row in the order of the pattern, and then
    /// ask that no row names one of their keys yet: the relationship of the statement is written
    /// after. `false` is a doubt.
    fn write_nodes(
        &self,
        p: &Relate,
        cells: &[ValueRef<'_>],
        count: usize,
    ) -> rusqlite::Result<bool> {
        if p.nodes.is_empty() {
            return Ok(true);
        }
        for node in &p.nodes {
            if let (true, Some(batch)) = (count > 1, &node.batch)
                && !self.batch_askable(batch)?
            {
                return Ok(false);
            }
        }
        let width = p.columns.len();
        let mut slots: Vec<Writing<'_>> = p
            .nodes
            .iter()
            .map(|_| Writing {
                plain: None,
                checked: None,
            })
            .collect();
        for row in cells.chunks(width) {
            let mut at = p.width;
            for (i, node) in p.nodes.iter().enumerate() {
                // two nodes with one insert share its statement: a second one of the same text
                // would be prepared again on every call
                let first = p.nodes[..i].iter().position(|n| n.insert == node.insert);
                let slot = &mut slots[first.unwrap_or(i)];
                let bind = &row[at..at + node.columns.len()];
                at += bind.len();
                let careful = bind
                    .iter()
                    .zip(&node.columns)
                    .any(|(c, col)| !col.affinity.keeps(class(c)));
                let sql = (node.insert.as_str(), node.checked.as_str());
                if self.write_row(slot, sql, bind, bind.len(), careful)? != Some(1) {
                    return Ok(false);
                }
            }
        }
        let mut at = p.width;
        for node in &p.nodes {
            if count == 1 {
                let key: Vec<ValueRef<'_>> = node.key.iter().map(|&k| cells[at + k]).collect();
                for sql in &node.referring {
                    let mut st = self.statements.take(&self.conn, sql)?;
                    if st
                        .query(rusqlite::params_from_iter(&key))?
                        .next()?
                        .is_some()
                    {
                        return Ok(false);
                    }
                }
            } else if let (Some(batch), [key]) = (&node.batch, node.key.as_slice()) {
                let keys: Vec<ValueRef<'_>> =
                    cells.chunks(width).map(|row| row[at + key]).collect();
                if !self.batch_clear(batch, &keys)? {
                    return Ok(false);
                }
            }
            at += node.columns.len();
        }
        Ok(true)
    }
}

impl Connection {
    /// Run `program` by its direct plan: its rows when it ran, `None` when nothing is written and
    /// the steps must run.
    pub(crate) fn run_direct(
        &self,
        program: &Program,
        d: &Direct,
        given: &Given<'_>,
    ) -> Result<Option<Rows>> {
        #[cfg(feature = "failpoints")]
        if !crate::failpoints::direct_on() {
            return Ok(None);
        }
        crate::failpoints::hit("program.step")?;
        // every row is checked before any is written, and the values are kept for the insert
        let Some(gathered) = gather(&d.columns, d.unwind.as_deref(), given) else {
            return Ok(None);
        };
        let width = d.columns.len();
        let count = gathered.count;
        let Some(cells) = gathered.cells(&d.columns) else {
            return Ok(None);
        };
        if !d.referring.is_empty() && count > 1 && d.batch.is_none() {
            return Ok(None);
        }
        let shadowed = self
            .statements
            .take(&self.conn, &d.shadow)?
            .query([])?
            .next()?
            .is_some();
        if shadowed {
            return Ok(None);
        }
        let done = (|| -> rusqlite::Result<bool> {
            if let (true, Some(batch)) = (count > 1, &d.batch)
                && !self.batch_askable(batch)?
            {
                return Ok(false);
            }
            let mut plain = self.statements.take(&self.conn, &d.insert)?;
            let mut checked = None;
            for row in cells.chunks(width) {
                // a column that could change a value (a number into a text column, a real that
                // holds an integer into an integer column) has the type read back
                let careful = row
                    .iter()
                    .zip(&d.columns)
                    .any(|(c, col)| !col.affinity.keeps(class(c)));
                if !careful {
                    for (i, c) in row.iter().enumerate() {
                        plain.raw_bind_parameter(i + 1, *c)?;
                    }
                    plain.raw_execute()?;
                    continue;
                }
                if checked.is_none() {
                    checked = Some(self.statements.take(&self.conn, &d.checked)?);
                }
                let st = checked.as_mut().expect("taken above");
                for (i, c) in row.iter().enumerate() {
                    st.raw_bind_parameter(i + 1, *c)?;
                }
                let mut found = st.raw_query();
                let mut inserted = false;
                while let Some(got) = found.next()? {
                    for (i, c) in row.iter().enumerate() {
                        if got.get_ref(i)?.as_str()? != tag(c) {
                            return Ok(false);
                        }
                    }
                    inserted = true;
                }
                if !inserted {
                    return Ok(false);
                }
            }
            if count == 1 {
                for sql in &d.referring {
                    let key = d.key.iter().map(|&k| cells[k]);
                    let mut st = self.statements.take(&self.conn, sql)?;
                    if st.query(rusqlite::params_from_iter(key))?.next()?.is_some() {
                        return Ok(false);
                    }
                }
            } else if let (Some(batch), [key]) = (&d.batch, d.key.as_slice()) {
                let keys: Vec<ValueRef<'_>> = cells.chunks(width).map(|row| row[*key]).collect();
                if !self.batch_clear(batch, &keys)? {
                    return Ok(false);
                }
            }
            Ok(true)
        })();
        if !matches!(done, Ok(true)) {
            // an error that SQLite answered with a rollback of the whole transaction (a full disk)
            // has no savepoint left to go back to: the error of the insert is the one to give
            if let Err(e) = self.conn.execute_batch("ROLLBACK TO humemdb_program") {
                return Err(done.err().unwrap_or(e).into());
            }
            // a call that the caller cancelled (a progress handler, an interrupt) stays cancelled:
            // the steps are not run in its place
            if let Err(e @ rusqlite::Error::SqliteFailure(f, _)) = done
                && f.code == rusqlite::ErrorCode::OperationInterrupted
            {
                return Err(e.into());
            }
            return Ok(None);
        }
        #[cfg(feature = "failpoints")]
        crate::failpoints::direct_ran();
        let n = count as u64;
        let mut out = Rows::with_columns(program.column_names.clone());
        out.notices = program.notes.iter().map(notice).collect();
        out.counters = Some(Counters {
            nodes_created: n,
            properties_set: n * d.columns.len() as u64,
            ..Counters::default()
        });
        out.types = Some(program.column_types.clone());
        Ok(Some(out))
    }
}

impl Connection {
    /// Run `program` by its upsert plan (a `MERGE` on a key, or a `MATCH` by key with `SET`): its
    /// rows when it ran, `None` when nothing is written and the steps must run. Every value is
    /// checked first; each row is found by its key, and inserted or updated through one prepared
    /// statement; whatever is in doubt, an error of SQLite included, rolls the savepoint back.
    pub(crate) fn run_upsert(
        &self,
        program: &Program,
        u: &Upsert,
        given: &Given<'_>,
    ) -> Result<Option<Rows>> {
        #[cfg(feature = "failpoints")]
        if !crate::failpoints::direct_on() {
            return Ok(None);
        }
        crate::failpoints::hit("program.step")?;
        let Some(gathered) = gather(&u.columns, u.unwind.as_deref(), given) else {
            return Ok(None);
        };
        let width = u.columns.len();
        let count = gathered.count;
        let Some(cells) = gathered.cells(&u.columns) else {
            return Ok(None);
        };
        if count > 1 {
            // a key that the list holds twice: the steps tell whether the rows agree
            let mut seen = HashSet::with_capacity(count);
            let mut bytes = Vec::new();
            for row in cells.chunks(width) {
                bytes.clear();
                for &k in &u.key {
                    key_bytes(&row[k], &mut bytes);
                }
                if !seen.insert(bytes.clone()) {
                    return Ok(None);
                }
            }
            // a batch of new nodes into a table that others refer to is checked by the steps
            if u.create.is_some() && !u.referring.is_empty() && u.batch.is_none() {
                return Ok(None);
            }
        }
        let asks = |sql: &str| -> rusqlite::Result<bool> {
            Ok(self
                .statements
                .take(&self.conn, sql)?
                .query([])?
                .next()?
                .is_some())
        };
        if asks(&u.shadow)?
            || u.null_key
                .as_deref()
                .map(asks)
                .transpose()?
                .unwrap_or(false)
        {
            return Ok(None);
        }
        // `Some((rows made, properties set, rows removed))` when every row ran
        let done = (|| -> rusqlite::Result<Option<(u64, u64, u64)>> {
            let mut find = self.statements.take(&self.conn, &u.find)?;
            let fresh = |n: usize| -> Vec<Writing<'_>> {
                (0..n)
                    .map(|_| Writing {
                        plain: None,
                        checked: None,
                    })
                    .collect()
            };
            let mut inserting = Writing {
                plain: None,
                checked: None,
            };
            let mut created_set = fresh(u.on_created.len());
            let mut found_set = fresh(u.on_found.len());
            let mut removing = Writing {
                plain: None,
                checked: None,
            };
            let (mut made, mut properties, mut removed) = (0u64, 0u64, 0u64);
            let mut made_keys: Vec<ValueRef<'_>> = Vec::new();
            let mut bind: Vec<ValueRef<'_>> = Vec::new();
            for row in cells.chunks(width) {
                let mut hits = 0;
                {
                    let key = u.key.iter().map(|&k| row[k]);
                    let mut found = find.query(rusqlite::params_from_iter(key))?;
                    while let Some(r) = found.next()? {
                        hits += 1;
                        for (j, &k) in u.key.iter().enumerate() {
                            if !same(r.get_ref(j)?, row[k]) {
                                return Ok(None);
                            }
                        }
                    }
                }
                // a row that the key found goes by its key, when no row of another table names it
                if let (1, Some(sql)) = (hits, &u.delete) {
                    for lookup in &u.referring {
                        let key = u.key.iter().map(|&k| row[k]);
                        let mut st = self.statements.take(&self.conn, lookup)?;
                        if st.query(rusqlite::params_from_iter(key))?.next()?.is_some() {
                            return Ok(None);
                        }
                    }
                    bind.clear();
                    bind.extend(u.key.iter().map(|&k| row[k]));
                    let n = self.write_row(&mut removing, (sql, sql), &bind, 0, false)?;
                    if n != Some(1) {
                        return Ok(None);
                    }
                    removed += 1;
                    continue;
                }
                let careful = |values: &[usize]| {
                    values
                        .iter()
                        .any(|&v| !u.columns[v].affinity.keeps(class(&row[v])))
                };
                let (update, slots) = match (hits, &u.create) {
                    (0, None) => continue,
                    (0, Some(create)) => {
                        if let (true, 0, Some(batch)) = (count > 1, made, &u.batch)
                            && !self.batch_askable(batch)?
                        {
                            return Ok(None);
                        }
                        bind.clear();
                        bind.extend(create.values.iter().map(|&v| row[v]));
                        let n = self.write_row(
                            &mut inserting,
                            (&create.insert, &create.checked),
                            &bind,
                            bind.len(),
                            careful(&create.values),
                        )?;
                        if n != Some(1) {
                            return Ok(None);
                        }
                        made += 1;
                        if let (true, [key]) = (count > 1, u.node_key.as_slice()) {
                            made_keys.push(row[*key]);
                        }
                        for sql in u.referring.iter().filter(|_| count == 1) {
                            let key = u.node_key.iter().map(|&k| row[k]);
                            let mut st = self.statements.take(&self.conn, sql)?;
                            if st.query(rusqlite::params_from_iter(key))?.next()?.is_some() {
                                return Ok(None);
                            }
                        }
                        properties += create.values.len() as u64;
                        (&u.on_created, &mut created_set)
                    }
                    (1, _) => (&u.on_found, &mut found_set),
                    _ => return Ok(None),
                };
                for (update, slot) in update.iter().zip(slots.iter_mut()) {
                    bind.clear();
                    bind.extend(update.values.iter().map(|&v| row[v]));
                    bind.extend(u.key.iter().map(|&k| row[k]));
                    let n = self.write_row(
                        slot,
                        (&update.sql, &update.checked),
                        &bind,
                        update.values.len(),
                        careful(&update.values),
                    )?;
                    if n != Some(1) {
                        return Ok(None);
                    }
                    properties += update.values.len() as u64;
                }
            }
            // a batch of new nodes: the tables that refer to them are asked once for all the keys
            if let (true, Some(batch)) = (!made_keys.is_empty(), &u.batch)
                && !self.batch_clear(batch, &made_keys)?
            {
                return Ok(None);
            }
            Ok(Some((made, properties, removed)))
        })();
        let Ok(Some((made, properties, removed))) = done else {
            // an error that SQLite answered with a rollback of the whole transaction (a full disk)
            // has no savepoint left to go back to: the error of the write is the one to give
            if let Err(e) = self.conn.execute_batch("ROLLBACK TO humemdb_program") {
                return Err(done.err().unwrap_or(e).into());
            }
            // a call that the caller cancelled (a progress handler, an interrupt) stays cancelled:
            // the steps are not run in its place
            if let Err(e @ rusqlite::Error::SqliteFailure(f, _)) = done
                && f.code == rusqlite::ErrorCode::OperationInterrupted
            {
                return Err(e.into());
            }
            return Ok(None);
        };
        #[cfg(feature = "failpoints")]
        crate::failpoints::direct_ran();
        let mut out = Rows::with_columns(program.column_names.clone());
        out.notices = program.notes.iter().map(notice).collect();
        if made > 0 {
            let mut own: Vec<String> = Vec::new();
            for n in &u.notices {
                if !own.contains(n) {
                    own.push(n.clone());
                }
            }
            out.notices.extend(own);
        }
        out.counters = Some(Counters {
            nodes_created: made,
            nodes_deleted: removed,
            properties_set: properties,
            ..Counters::default()
        });
        out.types = Some(program.column_types.clone());
        Ok(Some(out))
    }
}

impl Connection {
    /// Run `program` by its relate plan (a `CREATE` or `MERGE` of a relationship between two
    /// nodes found by their keys, or a `CREATE` that makes one or both of them too): its rows
    /// when it ran, `None` when nothing is written and the steps must run. Every value is checked
    /// before the first write; whatever is in doubt, an error of SQLite included, rolls the
    /// savepoint back.
    pub(crate) fn run_relate(
        &self,
        program: &Program,
        p: &Relate,
        given: &Given<'_>,
    ) -> Result<Option<Rows>> {
        #[cfg(feature = "failpoints")]
        if !crate::failpoints::direct_on() {
            return Ok(None);
        }
        crate::failpoints::hit("program.step")?;
        let Some(gathered) = gather(&p.columns, p.unwind.as_deref(), given) else {
            return Ok(None);
        };
        let width = p.columns.len();
        let count = gathered.count;
        let Some(cells) = gathered.cells(&p.columns) else {
            return Ok(None);
        };
        // as in `run_direct`: a batch of new nodes that other tables may refer to
        if count > 1
            && p.nodes
                .iter()
                .any(|n| !n.referring.is_empty() && (n.batch.is_none() || n.key.len() != 1))
        {
            return Ok(None);
        }
        if let Some((named, on_create)) = p.once.filter(|_| gathered.count > 1) {
            // the names of the relationships, each with the bytes of the first row that has it
            let mut seen = HashMap::with_capacity(gathered.count);
            for row in cells.chunks(width) {
                let (mut name, mut given) = (Vec::new(), Vec::new());
                for v in &row[..named] {
                    key_bytes(v, &mut given);
                    // `find` takes 1 and 1.0 as one value, so they name one relationship
                    let v = match *v {
                        ValueRef::Real(f)
                            if f.fract() == 0.0
                                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0)
                                    .contains(&f) =>
                        {
                            ValueRef::Integer(f as i64)
                        }
                        v => v,
                    };
                    key_bytes(&v, &mut name);
                }
                if let Some(first) = seen.insert(name, given.clone())
                    && (on_create || first != given)
                {
                    return Ok(None);
                }
            }
        }
        for sql in &p.doubts {
            let mut st = self.statements.take(&self.conn, sql)?;
            if st.query([])?.next()?.is_some() {
                return Ok(None);
            }
        }
        // the number of relationships made, when every row ran
        let done = (|| -> rusqlite::Result<Option<u64>> {
            // a matched node that is not there, before a new node could take its key
            for (end, sql) in &p.present {
                let mut st = self.statements.take(&self.conn, sql)?;
                for row in cells.chunks(width) {
                    if st.query([row[*end]])?.next()?.is_none() {
                        return Ok(None);
                    }
                }
            }
            if !self.write_nodes(p, &cells, count)? {
                return Ok(None);
            }
            let mut find = p
                .find
                .as_deref()
                .map(|sql| self.statements.take(&self.conn, sql))
                .transpose()?;
            let mut insert = Writing {
                plain: None,
                checked: None,
            };
            let mut made = 0;
            for row in cells.chunks(width) {
                let row = &row[..p.width];
                if let Some(find) = &mut find {
                    let count = find.parameter_count();
                    for (i, c) in row.iter().take(count).enumerate() {
                        find.raw_bind_parameter(i + 1, *c)?;
                    }
                    let mut found = find.raw_query();
                    let mut hits = 0;
                    while let Some(r) = found.next()? {
                        // a relationship without a key cannot be addressed: the steps say so
                        for i in 0..r.as_ref().column_count() {
                            if matches!(r.get_ref(i)?, ValueRef::Null) {
                                return Ok(None);
                            }
                        }
                        hits += 1;
                    }
                    match hits {
                        0 => {}
                        1 => continue,
                        _ => return Ok(None),
                    }
                }
                // the two keys are compared, not stored: the node's own value is written
                let careful = row
                    .iter()
                    .zip(&p.columns)
                    .skip(2)
                    .any(|(c, col)| !col.affinity.keeps(class(c)));
                let checked = p.checked.as_deref().filter(|_| careful);
                let n = match checked {
                    None => self.write_row(&mut insert, (&p.insert, &p.insert), row, 0, false)?,
                    Some(checked) => {
                        if insert.checked.is_none() {
                            insert.checked = Some(self.statements.take(&self.conn, checked)?);
                        }
                        let st = insert.checked.as_mut().expect("taken above");
                        for (i, c) in row.iter().enumerate() {
                            st.raw_bind_parameter(i + 1, *c)?;
                        }
                        let mut found = st.raw_query();
                        let mut n = 0;
                        while let Some(got) = found.next()? {
                            for (i, c) in row[2..].iter().enumerate() {
                                if got.get_ref(i)?.as_str()? != tag(c) {
                                    return Ok(None);
                                }
                            }
                            n += 1;
                        }
                        Some(n)
                    }
                };
                match n {
                    // a node that the pattern names is not there: with a new node in the same
                    // statement, the steps make neither
                    Some(0) if p.nodes.is_empty() => {}
                    Some(1) => made += 1,
                    _ => return Ok(None),
                }
            }
            Ok(Some(made))
        })();
        let Ok(Some(made)) = done else {
            // as in `run_upsert`
            if let Err(e) = self.conn.execute_batch("ROLLBACK TO humemdb_program") {
                return Err(done.err().unwrap_or(e).into());
            }
            if let Err(e @ rusqlite::Error::SqliteFailure(f, _)) = done
                && f.code == rusqlite::ErrorCode::OperationInterrupted
            {
                return Err(e.into());
            }
            return Ok(None);
        };
        #[cfg(feature = "failpoints")]
        crate::failpoints::direct_ran();
        let mut out = Rows::with_columns(program.column_names.clone());
        out.notices = program.notes.iter().map(notice).collect();
        if made > 0 {
            for n in &p.notices {
                if !out.notices.contains(n) {
                    out.notices.push(n.clone());
                }
            }
        }
        out.counters = Some(Counters {
            nodes_created: (count * p.nodes.len()) as u64,
            relationships_created: made,
            properties_set: made * (p.width as u64 - 2) + (count * (width - p.width)) as u64,
            ..Counters::default()
        });
        out.types = Some(program.column_types.clone());
        Ok(Some(out))
    }
}
