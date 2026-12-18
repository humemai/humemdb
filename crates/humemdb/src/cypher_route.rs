//! A Cypher read on the analytical copy (#49, feature `analytics`).
//!
//! There is no second renderer. The SQL that Cypher compiles to for SQLite goes through the router
//! of SQL reads (`routing.rs`), which runs it on DuckDB only when every token of it keeps SQLite's
//! meaning (the closed list, #616), and otherwise says why it ran on SQLite. One mechanism, one list:
//! a form that the list does not prove stays on SQLite, and the DuckDB text is never rendered for a
//! statement that stays there, because there is none.
//!
//! What differs from a SQL read is only the form of the statement:
//!
//! * the compiled SQL numbers its placeholders (`?2`), which the router refuses; they are written as
//!   `?` in the order they occur, with the values in that order;
//! * the rows come back as SQLite's values and are made into a Cypher result (the column names and
//!   types of the program, booleans, notices);
//! * a program with a parameter check, a vector bind, or a node or relationship column is not routed:
//!   the runner applies those, not the SQL.
//!
//! Only a program with `Program::scan` set is looked at by the automatic choice, so a lookup pays one
//! flag of its cached program and nothing else.

use std::borrow::Cow;
use std::sync::Arc;

use humemdb_cypher::{Access, CopyRead, Program, Step};

use crate::{
    Connection, Database, Engine, Error, Ran, Result, Routed, Rows, Type, Value, bind_values,
    value_type,
};

/// The statement and values for the router, or the reason that the program is not routed.
pub(crate) type Input = std::result::Result<(String, Vec<Value>), Cow<'static, str>>;

/// `sql` with each `?N` written as `?`, and the numbers `N - 1` in the order of the placeholders.
/// `None` when a placeholder has no number or one past `n`. Quoted names and strings are left as
/// they are.
pub(crate) fn positional(sql: &str, n: usize) -> Option<(String, Vec<usize>)> {
    let mut out = String::with_capacity(sql.len());
    let mut order = Vec::new();
    let mut quote: Option<char> = None;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match quote {
            Some(q) => {
                out.push(c);
                if c == q {
                    quote = None;
                }
            }
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                out.push(c);
            }
            None if c == '?' => {
                let mut num = 0usize;
                let mut digits = 0;
                while let Some(d) = chars.peek().and_then(|d| d.to_digit(10)) {
                    num = num.checked_mul(10)?.checked_add(d as usize)?;
                    digits += 1;
                    chars.next();
                }
                if digits == 0 || num == 0 || num > n {
                    return None;
                }
                order.push(num - 1);
                out.push('?');
            }
            None => out.push(c),
        }
    }
    Some((out, order))
}

impl Connection {
    /// What the router needs to run `program` on the copy, made on this connection (the clock and
    /// the literals of the statement are read here).
    pub(crate) fn route_input(&self, program: &Program, params: &[(&str, Value)]) -> Result<Input> {
        let [Step::Query { .. }] = program.steps.as_slice() else {
            return Ok(Err("the program is not one query".into()));
        };
        let Some(CopyRead { sql, binds }) = &program.copy else {
            return Ok(Err("the read has no form for the copy".into()));
        };
        if program.access != Access::ReadOnly {
            return Ok(Err("the program is not a read".into()));
        }
        if program.parameters.iter().any(|p| p.check.is_some()) {
            return Ok(Err(
                "a parameter has a check that only the runner applies, which the copy does not run"
                    .into(),
            ));
        }
        if program.columns.iter().any(|c| c.entity.is_some()) {
            return Ok(Err(
                "the result has a node or relationship column, which is read from the SQLite row"
                    .into(),
            ));
        }
        if binds.iter().any(|b| b.vector.is_some()) {
            return Ok(Err("a vector parameter is bound as a blob".into()));
        }
        let Some((sql, order)) = positional(sql, binds.len()) else {
            return Ok(Err("a placeholder of the compiled SQL has no number".into()));
        };
        let given = self.collect_params(program, params)?;
        // a parameter that is not given is an error, not a null
        if let Some(p) = program
            .parameters
            .iter()
            .find(|p| given.get(&p.name).is_none())
        {
            return Err(Error::ParameterMissing(p.name.clone()));
        }
        let values = bind_values(&given, binds);
        let values = order
            .into_iter()
            .map(|i| Value::from_sql((&values[i]).into()))
            .collect();
        Ok(Ok((sql, values)))
    }
}

/// The rows of the copy as the Cypher result of `program`, or `None` when a value would be read
/// differently from SQLite's (JSON text, a datetime key).
fn decode(program: &Program, rows: &Rows) -> Option<Rows> {
    let mut out = Rows::with_columns(program.column_names.clone());
    for row in rows.iter() {
        for (cell, ty) in row.iter().zip(program.column_types.iter()) {
            let v = match (cell.to_value(), ty) {
                (Value::Integer(n), Type::Boolean) => Value::Boolean(n != 0),
                (Value::Text(t), ty) if ty.is_json() || t.contains('\u{1}') => return None,
                (v, _) => v,
            };
            out.push_value(v).ok()?;
        }
        out.end_row().ok()?;
    }
    out.notices = program.notes.iter().map(crate::notice).collect();
    out.types = Some(program.column_types.clone());
    Some(out)
}

impl Database {
    /// A read that could be heavy: the copy when the router can show that its answer is SQLite's
    /// (and, with `automatic`, when it pays), else SQLite, with the reason.
    pub(crate) fn cypher_heavy(
        &self,
        query: &str,
        params: &[(&str, Value)],
        program: &Arc<Program>,
        input: Input,
        automatic: bool,
    ) -> Result<Routed> {
        let why = match input {
            Ok((sql, values)) => match self.try_copy(&sql, &values, automatic) {
                Ok((rows, reason)) => match decode(program, &rows) {
                    Some(rows) => {
                        return Ok(Routed {
                            rows,
                            engine: Engine::DuckDb,
                            reason,
                        });
                    }
                    None => Cow::Borrowed(
                        "a value of the copy's answer is read differently in a Cypher result",
                    ),
                },
                Err(why) => why,
            },
            Err(why) => why,
        };
        Ok(Routed {
            rows: self.cypher_sqlite(query, params)?,
            engine: Engine::Sqlite,
            reason: why,
        })
    }

    /// [`Database::cypher`] on SQLite, whatever the features and the size of the read.
    fn cypher_sqlite(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows> {
        let sh = &*self.shared;
        if !self.writer_has_local()
            && let Some(reader) = self.reader()?
        {
            reader.route_off.set(true);
            let out = reader.cypher(sh, query, params, true, None);
            reader.route_off.set(false);
            if let Ran::Rows(rows) = out? {
                return Ok(rows);
            }
        }
        self.on_writer(|c| c.cypher(sh, query, params, false, None)?.rows())
    }

    /// Run one Cypher read on the engine named, for tests and benchmarks, as [`Database::query_on`]
    /// does for SQL: with [`Engine::DuckDb`] the copy answers when the router can show that its
    /// answer is SQLite's, however little it is worth; otherwise SQLite runs it and
    /// [`Routed::reason`] says why. A statement that is not a read is an error.
    pub fn cypher_on(
        &self,
        query: &str,
        params: &[(&str, Value)],
        engine: Engine,
    ) -> Result<Routed> {
        crate::check_params(params)?;
        let sh = &*self.shared;
        let made = |c: &Connection| -> Result<(Arc<Program>, Input)> {
            let version = c.mapping_version()?;
            let types = params
                .iter()
                .map(|(n, v)| ((*n).to_owned(), value_type(v)))
                .collect();
            let program = Arc::new(c.compile(sh, query, &types, version, false)?);
            if program.access != Access::ReadOnly {
                return Err(Error::Misuse("cypher_on runs a read only".into()));
            }
            let input = c.route_input(&program, params)?;
            Ok((program, input))
        };
        // a statement that is not a read is refused whatever the engine
        let (program, input) = if !self.writer_has_local()
            && let Some(reader) = self.reader()?
        {
            made(&reader)?
        } else {
            self.on_writer(|c| made(c))?
        };
        if engine == Engine::Sqlite {
            return Ok(Routed {
                rows: self.cypher_sqlite(query, params)?,
                engine,
                reason: "SQLite was asked for".into(),
            });
        }
        self.cypher_heavy(query, params, &program, input, false)
    }
}

#[cfg(test)]
mod tests {
    use super::positional;

    #[test]
    fn numbered_placeholders_become_positional_in_the_order_they_occur() {
        assert_eq!(
            positional("SELECT ?2, ?1, ?2 FROM t WHERE a = ?3", 3),
            Some(("SELECT ?, ?, ? FROM t WHERE a = ?".into(), vec![1, 0, 1, 2]))
        );
    }

    #[test]
    fn a_question_mark_in_a_quote_is_text_and_a_bad_number_is_refused() {
        assert_eq!(
            positional("SELECT '?1', \"a?2\", ?1 FROM t", 1),
            Some(("SELECT '?1', \"a?2\", ? FROM t".into(), vec![0]))
        );
        assert_eq!(positional("SELECT 'it''s ?1', ?1", 1).unwrap().1, vec![0]);
        for bad in [
            "SELECT ?",
            "SELECT ?0",
            "SELECT ?2",
            "SELECT ?99999999999999999999",
        ] {
            assert_eq!(positional(bad, 1), None, "{bad}");
        }
    }
}
