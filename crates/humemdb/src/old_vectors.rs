//! The vector indexes of a file that HumemDB 0.6 or 0.7 made, which were tables of SQLite's `vec1`
//! extension. HumemDB no longer has it, so they are made again as indexes of `humemdb-vector` when
//! the file is opened, once, in one transaction (#1079).

use humemdb_cypher::{OLD_VECTOR_PREFIX, Step, vector_index_again};
use rusqlite::ErrorCode;

use crate::vector_sql::quote_ident;
use crate::{Connection, Error, Result, Shared, catalog, failpoints, make_vector_index};

/// An old index: its name, its table, and the text of its delete trigger.
type OldIndex = (String, String, Option<String>);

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
            // only a table of `vec1` is removed: another one of the name is a person's own
            if catalog::is_vec1(&r.get::<_, String>(2)?) {
                old.push((r.get(0)?, r.get(1)?, r.get(3)?));
            }
        }
        Ok(old)
    }

    fn convert(&self, sh: &Shared) -> Result<()> {
        // another process may have done it before this one had the write lock
        let old = self.old_vectors()?;
        for (name, table, _) in &old {
            self.remove_old(name, table)?;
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
        for (name, table, trigger) in &old {
            self.conn.execute_batch("SAVEPOINT humemdb_convert")?;
            let made = match mappings
                .iter()
                .filter_map(|m| vector_index_again(m, name))
                .find(|(key, _)| same_key(key, trigger.as_deref()))
            {
                Some((_, steps)) => self.make_again(name, &steps),
                None => Ok(false),
            }?;
            if !made {
                self.conn.execute_batch(&format!(
                    "ROLLBACK TO humemdb_convert; CREATE TABLE main.{}(not_converted)",
                    quote_ident(table)
                ))?;
            }
            self.conn.execute_batch("RELEASE humemdb_convert")?;
        }
        failpoints::hit("vectors.made")
    }

    /// Remove the triggers, the key table, and the `vec1` table of an old index. SQLite cannot drop
    /// a virtual table whose module it does not have, so its row is deleted from the schema, and its
    /// own tables, which are ordinary ones, are dropped.
    fn remove_old(&self, name: &str, table: &str) -> Result<()> {
        let objects: Vec<(String, String)> = self
            .conn
            .prepare(
                "SELECT type, object FROM main.humemdb_objects WHERE name = ?1 AND kind = 'VECTOR' \
                 AND object <> ?2",
            )?
            .query_map([name, table], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (kind, object) in objects {
            let kind = if kind == "trigger" {
                "TRIGGER"
            } else {
                "TABLE"
            };
            self.conn.execute_batch(&format!(
                "DROP {kind} IF EXISTS main.{}",
                quote_ident(&object)
            ))?;
        }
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

    /// Whether the index is made: not where the table holds what is no vector, or another index has
    /// its name.
    fn make_again(&self, name: &str, steps: &[Step]) -> rusqlite::Result<bool> {
        self.conn.execute(
            "DELETE FROM main.humemdb_objects WHERE name = ?1 AND kind = 'VECTOR'",
            [name],
        )?;
        for step in steps {
            let done = match step {
                Step::Execute { sql, .. } => self.conn.execute_batch(sql),
                // the names `a-b` and `a_2db` were two tables of `vec1` and are one index now
                Step::CreateVectorIndex(new)
                    if humemdb_vector::has_index(&self.conn, &new.index)? =>
                {
                    return Ok(false);
                }
                Step::CreateVectorIndex(new) => make_vector_index(&self.conn, new),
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

/// Whether the old index had the key column `key`: each delete trigger of 0.6 and 0.7 takes a row out
/// by the old value of its key. A file can be opened first without the declared mapping that its
/// index was made with, and an index by another key would give other rows under that mapping.
fn same_key(key: &str, trigger: Option<&str>) -> bool {
    trigger.is_some_and(|t| t.contains(&format!("old.{}", quote_ident(key))))
}
