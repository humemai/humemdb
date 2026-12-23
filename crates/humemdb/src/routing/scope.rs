//! Names, per `SELECT`: the sources of its `FROM`, the names of its result columns, and the scope
//! around it.
use std::collections::HashMap;

use rusqlite::{Connection, OptionalExtension as _};

use super::types::{Ex, column};
use crate::analytics::Ty;

#[derive(Debug, Clone)]
pub struct Source {
    /// The alias, or the table's name; `None` for a subquery without one.
    pub name: Option<String>,
    pub cols: Vec<Col>,
    /// A source whose columns are not known (a table function, a name that is no table).
    pub open: bool,
}

#[derive(Debug, Clone)]
pub struct Alias {
    pub name: String,
    pub ex: Ex,
    /// The item is one call of `count`, `sum`, or `avg`.
    pub counts: bool,
    /// The item is the column of the same name (`SELECT age AS age`).
    pub same: bool,
}

#[derive(Debug, Default)]
pub struct Scope<'a> {
    pub sources: Vec<Source>,
    pub aliases: Vec<Alias>,
    pub parent: Option<&'a Scope<'a>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clause {
    Select,
    From,
    Where,
    Group,
    Having,
    /// A term of `ORDER BY` that is one name.
    OrderTerm,
    /// A name inside a larger `ORDER BY` expression.
    OrderExpr,
}

impl<'a> Scope<'a> {
    pub fn column(&self, table: Option<&str>, name: &str) -> Option<&Col> {
        self.sources
            .iter()
            .filter(|s| table.is_none() || s.name.as_deref() == table)
            .find_map(|s| s.cols.iter().find(|c| c.name == name))
    }

    /// Whether some source of this scope, or of one around it, may hold names that are not known.
    pub fn open(&self) -> bool {
        self.sources.iter().any(|s| s.open) || self.parent.is_some_and(Scope::open)
    }
}

/// The tables of a schema, each with its own columns.
#[derive(Debug, Clone)]
pub struct Col {
    /// Lowercase.
    pub name: String,
    pub ex: Ex,
    /// The copy holds the values as SQLite does (`Ty::faithful`); true for a computed column.
    pub faithful: bool,
}

#[derive(Debug, Default)]
pub struct Catalog {
    pub tables: HashMap<String, Vec<Col>>,
    pub collation: bool,
}

impl Catalog {
    pub fn read(c: &Connection) -> rusqlite::Result<Catalog> {
        let collation = c
            .query_row(
                "SELECT 1 FROM main.sqlite_schema WHERE instr(lower(sql), 'collate') > 0 LIMIT 1",
                [],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        let mut tables: HashMap<String, Vec<Col>> = HashMap::new();
        let mut st = c.prepare(
            "SELECT lower(s.name), lower(p.name), coalesce(p.type, '') FROM main.sqlite_schema s \
             JOIN pragma_table_xinfo(s.name) p WHERE s.type = 'table' AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
             AND p.hidden IN (0, 2, 3)",
        )?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let declared: String = r.get(2)?;
            tables.entry(r.get(0)?).or_default().push(Col {
                name: r.get(1)?,
                ex: column(&declared),
                faithful: Ty::faithful(&declared),
            });
        }
        Ok(Catalog { tables, collation })
    }
}
