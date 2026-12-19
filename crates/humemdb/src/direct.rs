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

use humemdb_cypher::Program;
use humemdb_cypher::write::{Counters, Direct, DirectSource, Want};
use rusqlite::types::ValueRef;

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
        // the values that are the same on every row, and the list of rows
        let consts: Vec<Option<Cow<'_, Value>>> = d
            .columns
            .iter()
            .map(|c| match &c.source {
                DirectSource::Param(name) => given.get(name),
                DirectSource::Entry(name, _) => given.get(name),
                _ => None,
            })
            .collect();
        let list = match &d.unwind {
            Some(name) => match given.get(name).as_deref() {
                // the list is read again below; this only finds out that it is one
                Some(Value::List(v)) if !v.is_empty() => Some(v.len()),
                _ => return Ok(None),
            },
            None => None,
        };
        let list_cow = d.unwind.as_ref().and_then(|n| given.get(n));
        let rows: &[Value] = match list_cow.as_deref() {
            Some(Value::List(v)) => v,
            _ => &[],
        };
        let count = list.unwrap_or(1);
        let fetch = |r: usize, i: usize| -> Option<ValueRef<'_>> {
            let c = &d.columns[i];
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
                DirectSource::Param(_) => cell(consts[i].as_deref()?, c.want),
                DirectSource::Entry(_, key) => match consts[i].as_deref()? {
                    Value::Map(m) => cell(m.get(key)?, c.want),
                    _ => None,
                },
                DirectSource::Field(key) => match rows.get(r)? {
                    Value::Map(m) => cell(m.get(key)?, c.want),
                    _ => None,
                },
                _ => None,
            }
        };
        // every row is checked before any is written, and the values are kept for the insert
        let width = d.columns.len();
        let mut cells: Vec<ValueRef<'_>> = Vec::with_capacity(count * width);
        for r in 0..count {
            for i in 0..width {
                match fetch(r, i) {
                    Some(c) => cells.push(c),
                    None => return Ok(None),
                }
            }
        }
        if !d.referring.is_empty() && count > 1 {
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
                        plain.raw_bind_parameter(
                            i + 1,
                            rusqlite::types::ToSqlOutput::Borrowed(*c),
                        )?;
                    }
                    plain.raw_execute()?;
                    continue;
                }
                if checked.is_none() {
                    checked = Some(self.statements.take(&self.conn, &d.checked)?);
                }
                let st = checked.as_mut().expect("taken above");
                for (i, c) in row.iter().enumerate() {
                    st.raw_bind_parameter(i + 1, rusqlite::types::ToSqlOutput::Borrowed(*c))?;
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
                    let key = d
                        .key
                        .iter()
                        .map(|&k| rusqlite::types::ToSqlOutput::Borrowed(cells[k]));
                    let mut st = self.statements.take(&self.conn, sql)?;
                    if st.query(rusqlite::params_from_iter(key))?.next()?.is_some() {
                        return Ok(false);
                    }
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
