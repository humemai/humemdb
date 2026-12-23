//! Names, per `SELECT`: the sources of its `FROM`, the names of its result columns, and the scope around
//! it. A column's type is its own table's declaration, as far as the copy enforces it.
use std::collections::HashMap;

use super::types::{Ex, T};
use crate::analytics::Ty;

#[derive(Debug, Clone)]
pub struct Source {
    /// The alias, or the table's name; `None` for a subquery without one.
    pub name: Option<String>,
    pub cols: Vec<Col>,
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
    /// While an `ON` condition is typed: the sources that are joined by then.
    pub joined: Option<std::ops::Range<usize>>,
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

impl Scope<'_> {
    /// The columns called `name`, in the sources called `table` when one is given.
    pub fn columns<'s>(
        &'s self,
        table: Option<&'s str>,
        name: &'s str,
    ) -> impl Iterator<Item = (&'s Source, &'s Col)> {
        self.sources
            .iter()
            .filter(move |s| table.is_none() || s.name.as_deref() == table)
            .flat_map(move |s| {
                s.cols
                    .iter()
                    .filter(move |c| c.name == name)
                    .map(move |c| (s, c))
            })
    }

    /// Whether a source that an `ON` condition cannot see yet has a column of that name: SQLite reads it,
    /// DuckDB does not and may find the name further out.
    pub fn joined_later(&self, table: Option<&str>, name: &str) -> bool {
        self.joined.as_ref().is_some_and(|joined| {
            self.sources.iter().enumerate().any(|(i, s)| {
                !joined.contains(&i)
                    && (table.is_none() || s.name.as_deref() == table)
                    && s.cols.iter().any(|c| c.name == name)
            })
        })
    }

    /// Whether some scope around this one has a column of that name.
    pub fn outside_has(&self, name: &str) -> bool {
        self.parent
            .is_some_and(|p| p.columns(None, name).next().is_some() || p.outside_has(name))
    }
}

#[derive(Debug, Clone)]
pub struct Col {
    /// Lowercase.
    pub name: String,
    pub ex: Ex,
    /// The copy holds the values as SQLite does (`Ty::faithful`); true for a computed column.
    pub faithful: bool,
}

/// The tables of a schema, each with its own columns.
#[derive(Debug, Default)]
pub struct Catalog {
    pub tables: HashMap<String, Vec<Col>>,
}

impl Catalog {
    /// Add a column of a table; the names are lowercase.
    pub fn add(&mut self, table: String, name: String, declared: &str) {
        let faithful = Ty::faithful(declared);
        // what `analytics.rs` (`convert`) accepts when it builds or catches up the copy
        let t = match Ty::of(declared) {
            _ if !faithful => T::Unknown,
            Ty::Int => T::Integer,
            Ty::Real => T::Real,
            Ty::Text => T::Text,
            Ty::Blob => T::Blob,
            Ty::Date => T::Unknown,
        };
        self.tables.entry(table).or_default().push(Col {
            name,
            ex: Ex::new(t),
            faithful,
        });
    }
}
