//! The tables of a schema, each with its own columns.
use std::collections::HashMap;

use rusqlite::{Connection, OptionalExtension as _};

use crate::types::{Ex, column};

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
                faithful: crate::today::faithful(&declared),
            });
        }
        Ok(Catalog { tables, collation })
    }
}
