//! A Cypher read on the analytical copy (#49, feature `analytics`).
//!
//! One list decides. A read that could be heavy has a second text for DuckDB, made once with its
//! program (`humemdb_cypher::Program::copy`, from a plan that reads each column as the copy holds
//! it, with a join that has no condition written `CROSS JOIN`); no other text is made for a read, and
//! none for a lookup, a walk from one node, or any read that neither aggregates nor joins three
//! tables or more. That text
//! goes through the router of SQL reads (`routing.rs`), which runs it on DuckDB only when it can show
//! that it keeps SQLite's meaning (#616, #857), and otherwise says why it ran on SQLite.
//!
//! What differs from a SQL read is the form of the statement:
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
//!
//! After the copy answered, the mapping version is read again: when it is not the program's (another
//! connection changed the mapping, or the first call set the copy up, which changes the schema
//! version itself) the rows are thrown away, the read is compiled again and tried once more, and a
//! second change runs it on SQLite.

use std::borrow::Cow;
use std::sync::Arc;

use humemdb_cypher::{Access, CopyRead, Program, Step, TAG_MARK};

use crate::{
    Connection, Database, Engine, Error, MappingVersion, Ran, Result, Routed, Rows, Type, Value,
    bind_values, value_type,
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
        for p in &program.parameters {
            if let Some(v) = given.get(&p.name) {
                crate::value::check_read_bytes(p, &v)?;
            }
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
                (Value::Text(t), ty) if ty.is_json() || t.contains(['\u{1}', TAG_MARK]) => {
                    return None;
                }
                (v, _) => v,
            };
            out.push_value(v).ok()?;
        }
        out.end_row().ok()?;
    }
    out.truncated |= rows.truncated;
    out.notices = program.notes.iter().map(crate::notice).collect();
    out.types = Some(program.column_types.clone());
    out.from_copy = true;
    Some(out)
}

impl Database {
    /// A read that could be heavy: the copy when the router can show that its answer is SQLite's
    /// (and, with `automatic`, when it pays), else SQLite, with the reason. `version` is the mapping
    /// that `program` was compiled under. The first call sets the copy up, which changes the schema
    /// version itself, and another connection may change the mapping at any time: when the mapping
    /// is not the program's after the copy answered, the rows are thrown away and the read is
    /// compiled again and tried once more, and a second change runs it on SQLite.
    pub(crate) fn cypher_heavy(
        &self,
        query: &str,
        params: &[(&str, Value)],
        mut version: MappingVersion,
        mut program: Arc<Program>,
        mut input: Input,
        automatic: bool,
    ) -> Result<Routed> {
        let mut why: Cow<'static, str> = "the mapping changed while the read was routed".into();
        // what the choice noted when it left the read to SQLite, with the text it noted it for (#748)
        let mut missed: Option<(crate::routing::Note, String)> = None;
        for attempt in 0..2 {
            let (sql, values) = match &input {
                Ok(statement) => statement,
                Err(refused) => {
                    why = refused.clone();
                    break;
                }
            };
            // a yes of the check that no statement answered with an error: a compile goes on without a part it could
            // not read. It also leaves no note of before for the choice
            if crate::routing::take_note() == Some(crate::routing::Note::Stopped) {
                return Err(crate::interrupted());
            }
            let first =
                self.quick_or_copy(sql, values, automatic, || self.cypher_sqlite(query, params))?;
            match first {
                crate::routing::First::Quick(rows) => {
                    return Ok(Routed {
                        rows,
                        engine: Engine::Sqlite,
                        reason: crate::routing::QUICK.into(),
                    });
                }
                crate::routing::First::Copy(Err(refused)) => {
                    why = refused;
                    let noted = crate::routing::take_note();
                    if noted == Some(crate::routing::Note::Stopped) {
                        return Err(crate::interrupted());
                    }
                    missed = noted.map(|n| (n, sql.clone()));
                    break;
                }
                crate::routing::First::Copy(Ok((rows, reason))) => {
                    // the check said yes on the way, and the copy answered all the same
                    if crate::routing::take_note() == Some(crate::routing::Note::Stopped) {
                        return Err(crate::interrupted());
                    }
                    if self.mapping_now()?.accepts_rows_from(version) {
                        match decode(&program, &rows) {
                            Some(rows) => {
                                return Ok(Routed {
                                    rows,
                                    engine: Engine::DuckDb,
                                    reason,
                                });
                            }
                            None => {
                                why = "a value of the copy's answer is read differently in a Cypher result".into();
                                break;
                            }
                        }
                    }
                }
            }
            if attempt == 0 {
                (version, program, input) = self.heavy_input(query, params)?;
            }
        }
        let started = std::time::Instant::now();
        let rows = self.cypher_sqlite(query, params)?;
        if crate::routing::take_note() == Some(crate::routing::Note::Stopped) {
            return Err(crate::interrupted());
        }
        if let Some((noted, sql)) = missed {
            self.observe_sqlite(&sql, Some(noted), started.elapsed().as_nanos() as f64);
        }
        Ok(Routed {
            rows,
            engine: Engine::Sqlite,
            reason: why,
        })
    }

    /// The mapping version now, on a reader or the writer.
    fn mapping_now(&self) -> Result<MappingVersion> {
        if !self.writer_has_local()
            && let Some(reader) = self.reader()?
        {
            return reader.mapping_version(&self.shared);
        }
        self.on_writer(|c| c.mapping_version(&self.shared))
    }

    /// The program of a read compiled now, with the mapping version it was compiled under and what
    /// the router needs; an error when it is not a read.
    fn heavy_input(
        &self,
        query: &str,
        params: &[(&str, Value)],
    ) -> Result<(MappingVersion, Arc<Program>, Input)> {
        let sh = &*self.shared;
        let made = |c: &Connection| -> Result<(MappingVersion, Arc<Program>, Input)> {
            let version = c.mapping_version(sh)?;
            let types = params
                .iter()
                .map(|(n, v)| ((*n).to_owned(), value_type(v)))
                .collect();
            let program = Arc::new(c.compile(sh, query, &types, version, false)?);
            if program.access != Access::ReadOnly {
                return Err(Error::Misuse("a Cypher read on the copy is a read".into()));
            }
            let input = c.route_input(&program, params)?;
            Ok((version, program, input))
        };
        if !self.writer_has_local()
            && let Some(reader) = self.reader()?
        {
            return made(&reader);
        }
        self.on_writer(|c| made(c))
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
        let query = crate::without_mark(query);
        crate::check_params(params)?;
        for (name, v) in params {
            crate::value::check_parameter(name, v)?;
        }
        // the read starts here: what a statement before it noted on this thread is not its own
        crate::routing::note(None);
        // a statement that is not a read is refused whatever the engine
        let (version, program, mut input) = self.heavy_input(query, params)?;
        // with DuckDB off no program has a form for the copy: the reason is the option, not the query
        if !self.shared.duckdb
            && let Err(why) = self.copy_home()
        {
            input = Err(why.into());
        }
        if engine == Engine::Sqlite {
            return Ok(Routed {
                rows: self.cypher_sqlite(query, params)?,
                engine,
                reason: "SQLite was asked for".into(),
            });
        }
        self.cypher_heavy(query, params, version, program, input, false)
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
