//! Names, per `SELECT`: the sources of its `FROM`, the names of its result columns, and the scope around
//! it. A column's type is its own table's declaration, as far as the copy enforces it.
use std::collections::HashMap;

use super::types::{Ex, T};
use crate::analytics::Ty;

#[derive(Debug, Clone)]
pub struct Source {
    /// The alias, the table's name, or the name generated for a subquery without one.
    pub name: String,
    pub cols: Vec<Col>,
    /// A table or view of the schema, under its own name or an alias: what `main.name.column` can mean.
    pub table: bool,
}

/// What one part of the statement holds, for the rules on integer sums (#738, #768) and products (#823).
#[derive(Debug, Clone, Copy, Default)]
pub struct Seen {
    /// A `sum` of integers.
    pub int_sum: bool,
    /// A call of an aggregate.
    pub aggregate: bool,
    /// `AND`, `OR`, `BETWEEN`, a NULL operand, or a divisor that may be zero: DuckDB may decide the
    /// expression without its other parts.
    pub folds: bool,
    /// A `*` of two operands.
    pub product: bool,
    /// A `min` or `max`, which DuckDB may know from the table's statistics without reading a row.
    pub extreme: bool,
    /// A `+`, `-`, or `*` of two operands, or a subquery.
    pub arithmetic: bool,
    /// A name that stands for arithmetic: a result name, or a column of a subquery.
    pub named: bool,
    /// A `CASE` or `coalesce`, which DuckDB may know the value of.
    pub choice: bool,
    /// A window function.
    pub window: bool,
    /// A compound `SELECT`.
    pub compound: bool,
}

impl Seen {
    pub fn add(&mut self, other: Seen) {
        self.int_sum |= other.int_sum;
        self.aggregate |= other.aggregate;
        self.folds |= other.folds;
        self.product |= other.product;
        self.extreme |= other.extreme;
        self.arithmetic |= other.arithmetic;
        self.named |= other.named;
        self.choice |= other.choice;
        self.window |= other.window;
        self.compound |= other.compound;
    }
}

/// A result column with a name of its own, as a later clause of the same `SELECT` may use it.
#[derive(Debug, Clone)]
pub struct Alias {
    pub name: String,
    pub ex: Ex,
    /// The text of its expression, which is what a use of the name becomes.
    pub sql: String,
    pub seen: Seen,
    /// The column number, from 1: what `ORDER BY name` and `GROUP BY name` become.
    pub position: usize,
    /// Whether the text may be written a second time: not with a `?`, which is positional, nor when it is
    /// a constant integer, which the rules on products read from the tree.
    pub copies: bool,
    /// The columns its expression names outside an aggregate, as `Walk::loose` holds them: a use of the name
    /// names them again.
    pub loose: Vec<(usize, String)>,
}

#[derive(Debug, Default)]
pub struct Scope<'a> {
    pub sources: Vec<Source>,
    pub aliases: Vec<Alias>,
    /// The result names of this `SELECT` while `FROM` and the result columns are typed, before `aliases` is filled.
    pub pending: Vec<String>,
    pub parent: Option<&'a Scope<'a>>,
    /// While an `ON` condition is typed: the sources that are joined by then.
    pub joined: Option<std::ops::Range<usize>>,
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
            .filter(move |s| table.is_none_or(|t| s.name == t))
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
                    && table.is_none_or(|t| s.name == t)
                    && s.cols.iter().any(|c| c.name == name)
            })
        })
    }
}

#[derive(Debug, Clone)]
pub struct Col {
    /// Lowercase.
    pub name: String,
    pub ex: Ex,
    /// The copy holds the values as SQLite does (`Ty::faithful`); true for a computed column.
    pub faithful: bool,
    /// The column's declared collation is `BINARY`, the only one DuckDB compares by; true for a computed column.
    pub binary: bool,
    /// What a column of a subquery holds; nothing for a column of a table.
    pub seen: Seen,
}

/// The tables of a schema, each with its own columns.
#[derive(Debug, Default)]
pub struct Catalog {
    pub tables: HashMap<String, Vec<Col>>,
}

impl Catalog {
    /// Add a column of a table; the names are lowercase.
    pub fn add(&mut self, table: String, name: String, declared: &str, binary: bool) {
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
            binary,
            seen: Seen::default(),
        });
    }
}
