//! The vector indexes of a file that HumemDB 0.6 or 0.7 made, which were tables of SQLite's `vec1`
//! extension. HumemDB no longer has it, so they are made again as indexes of `humemdb-vector` when
//! the file is opened, once, in one transaction (#1079).

use humemdb_cypher::{OLD_VECTOR_PREFIX, Step, vector_index_again};
use rusqlite::ErrorCode;

use crate::vector_sql::quote_ident;
use crate::{Connection, Error, Result, Shared, catalog, failpoints, make_vector_index};

/// An old index: its name, its table, the text of its delete trigger, and whether the table is one of
/// `vec1`. Another table by now, which has the name, is a person's own.
type OldIndex = (String, String, Option<String>, bool);

/// The old indexes that are not converted yet, with the trigger that says which key they follow.
const OLD: &str = "SELECT o.name, o.object, s.sql, (SELECT t.sql FROM main.humemdb_objects AS t \
    WHERE t.name = o.name AND t.object = o.object || '_delete') FROM main.humemdb_objects AS o \
    JOIN main.sqlite_schema AS s ON s.type = 'table' AND s.name = o.object \
    WHERE o.kind = 'VECTOR' AND o.type = 'table' AND o.object GLOB ?1 || '*'";

impl Connection {
    /// Make the old vector indexes of the file again. A read-only file stays as it is, and its
    /// indexes are refused by name ([`humemdb_cypher::mapping::Mapping::check_search`]). So is an
    /// index that cannot be made again, over vectors kept as JSON text for one: its objects are
    /// removed all the same, since its triggers would fail every write of the table. An empty table
    /// keeps the name of its `vec1` table, so that `DROP INDEX` changes the schema as for any index.
    pub(crate) fn convert_old_vectors(&self, sh: &Shared) -> Result<()> {
        if self.conn.is_readonly("main")? || self.old_vectors()?.is_empty() {
            return Ok(());
        }
        self.internally(|| {
            self.conn.execute_batch("BEGIN IMMEDIATE")?;
            let done = self
                .convert(sh)
                .and_then(|()| Ok(self.conn.execute_batch("COMMIT")?));
            if done.is_err() && !self.conn.is_autocommit() {
                // the first error is the one to report
                let _ = self.conn.execute_batch("ROLLBACK");
            }
            done
        })
    }

    fn old_vectors(&self) -> Result<Vec<OldIndex>> {
        let recorded: bool = self.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE name = 'humemdb_objects')",
            [],
            |r| r.get(0),
        )?;
        if !recorded {
            return Ok(Vec::new());
        }
        let mut st = self.conn.prepare(OLD)?;
        let mut rows = st.query([OLD_VECTOR_PREFIX])?;
        let mut old = Vec::new();
        while let Some(r) = rows.next()? {
            let (table, sql): (String, String) = (r.get(1)?, r.get(2)?);
            if sql != not_converted(&table) {
                old.push((r.get(0)?, table, r.get(3)?, catalog::is_vec1(&sql)));
            }
        }
        Ok(old)
    }

    fn convert(&self, sh: &Shared) -> Result<()> {
        // another process may have done it before this one had the write lock
        let old = self.old_vectors()?;
        // the indexes whose key table is not as recorded, which are not made again
        let mut taken = Vec::new();
        for (name, table, _, vec1) in &old {
            if self.detach_old(name, table, *vec1)? {
                taken.push(name);
            }
            if *vec1 {
                self.remove_old(table)?;
            }
        }
        failpoints::hit("vectors.removed")?;
        // a declared mapping may leave the table out or not fit the file: then the inferred one says
        // what the key of the table is
        let mut mappings = Vec::new();
        for declared in [sh.declared.as_ref(), None] {
            match catalog::mapping(&self.conn, declared, sh.open_graph) {
                Ok(m) => mappings.push(m),
                Err(e @ Error::Sqlite(_)) => return Err(e),
                Err(_) => {}
            }
        }
        for (name, table, trigger, _) in old.iter().filter(|o| o.3) {
            self.conn.execute_batch("SAVEPOINT humemdb_convert")?;
            let made = match mappings
                .iter()
                .filter(|_| !taken.contains(&name))
                .filter_map(|m| vector_index_again(m, name))
                .find(|(key, _)| same_key(key, trigger.as_deref()))
            {
                Some((_, steps)) => self.make_again(name, &steps),
                None => Ok(false),
            }?;
            if !made {
                self.conn.execute_batch(&format!(
                    "ROLLBACK TO humemdb_convert; {}",
                    not_converted(table)
                ))?;
            }
            self.conn.execute_batch("RELEASE humemdb_convert")?;
        }
        failpoints::hit("vectors.made")
    }

    /// Remove the triggers and the key table of an old index, and its record where its table is no
    /// longer the index's. The key table is the index's own only as the record has it. So are the
    /// triggers where another table has the index's name, but for the name of the table that they
    /// are on, which SQLite rewrites; they write to the `vec1` table where there is one.
    ///
    /// Whether a table has the name of the key table and is not as recorded: it leaves the record,
    /// so that `DROP INDEX` does not take it. A trigger that is not as recorded, and still writes to
    /// the table of the index, stays in the record, so that `DROP INDEX` removes it.
    fn detach_old(&self, name: &str, table: &str, vec1: bool) -> Result<bool> {
        let objects: Vec<(String, String)> = self
            .conn
            .prepare(
                "SELECT o.type, o.object FROM main.humemdb_objects AS o \
                 JOIN main.sqlite_schema AS s ON s.type = o.type AND s.name = o.object \
                 WHERE o.name = ?1 AND o.kind = 'VECTOR' AND o.object <> ?2 \
                 AND CASE o.type WHEN 'trigger' THEN ?3 OR substr(s.sql, instr(s.sql, ' BEGIN ')) \
                 = substr(o.sql, instr(o.sql, ' BEGIN ')) \
                 ELSE s.sql = replace(o.sql, 'CREATE TABLE IF NOT EXISTS ', 'CREATE TABLE ') END",
            )?
            .query_map((name, table, vec1), |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (kind, object) in objects {
            let kind = if kind == "trigger" {
                "TRIGGER"
            } else {
                "TABLE"
            };
            self.conn
                .execute_batch(&format!("DROP {kind} main.{}", quote_ident(&object)))?;
        }
        let taken = self.conn.execute(
            "DELETE FROM main.humemdb_objects WHERE name = ?1 AND kind = 'VECTOR' \
             AND type = 'table' AND object <> ?2 AND EXISTS (SELECT 1 FROM main.sqlite_schema AS s \
             WHERE s.type <> 'trigger' AND s.name = humemdb_objects.object COLLATE NOCASE)",
            [name, table],
        )?;
        if !vec1 {
            self.conn.execute(
                "DELETE FROM main.humemdb_objects WHERE name = ?1 AND kind = 'VECTOR' \
                 AND NOT (type = 'trigger' AND EXISTS (SELECT 1 FROM main.sqlite_schema AS s \
                 WHERE s.type = 'trigger' AND s.name = humemdb_objects.object \
                 AND instr(substr(s.sql, instr(s.sql, ' BEGIN ')), ?2)))",
                [name, table],
            )?;
        }
        Ok(taken > 0)
    }

    /// Remove the `vec1` table of an old index. SQLite cannot drop a virtual table whose module it
    /// does not have, so its row is deleted from the schema, and its own tables, which are ordinary
    /// ones, are dropped.
    fn remove_old(&self, table: &str) -> Result<()> {
        self.conn.execute_batch("PRAGMA writable_schema = ON")?;
        let deleted = self.conn.execute(
            "DELETE FROM main.sqlite_schema WHERE type = 'table' AND name = ?1",
            [table],
        );
        // RESET turns it off and reads the schema again
        self.conn.execute_batch("PRAGMA writable_schema = RESET")?;
        deleted?;
        for own in ["config", "base", "idx", "model", "meta"] {
            self.conn.execute_batch(&format!(
                "DROP TABLE IF EXISTS main.{}",
                quote_ident(&format!("{table}_{own}"))
            ))?;
        }
        Ok(())
    }

    /// Whether the index is made: not where the table holds what is no vector, a person's table has
    /// the name of one of its own, or another index has its name.
    fn make_again(&self, name: &str, steps: &[Step]) -> rusqlite::Result<bool> {
        self.conn.execute(
            "DELETE FROM main.humemdb_objects WHERE name = ?1 AND kind = 'VECTOR'",
            [name],
        )?;
        for step in steps {
            let done = match step {
                Step::Execute { sql, .. } => self.conn.execute_batch(sql),
                // `make_vector_index` takes an index of this name for the one that is asked for
                Step::CreateVectorIndex(new) => {
                    match humemdb_vector::has_index(&self.conn, &new.index) {
                        Ok(true) => return Ok(false),
                        Ok(false) => make_vector_index(&self.conn, new),
                        Err(e) => Err(e),
                    }
                }
                other => unreachable!("not a step of an index: {other:?}"),
            };
            match done {
                Ok(()) => {}
                Err(rusqlite::Error::UserFunctionError(_)) => return Ok(false),
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if matches!(e.code, ErrorCode::Unknown | ErrorCode::ConstraintViolation) =>
                {
                    return Ok(false);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }
}

/// The statement, and SQLite's text of it, of the table that stands for an index that is not made again.
fn not_converted(table: &str) -> String {
    format!("CREATE TABLE {}(not_converted)", quote_ident(table))
}

/// Whether the old index had the key column `key`: each delete trigger of 0.6 and 0.7 takes a row out
/// by the old value of its key. A file can be opened first without the declared mapping that its
/// index was made with, and an index by another key would give other rows under that mapping.
fn same_key(key: &str, trigger: Option<&str>) -> bool {
    trigger.is_some_and(|t| t.contains(&format!("old.{}", quote_ident(key))))
}
