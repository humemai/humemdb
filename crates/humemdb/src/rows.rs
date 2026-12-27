//! The rows of a statement, kept as one flat buffer of cells (#331).
//!
//! A result used to be a `Vec<Vec<Value>>`: one allocation for each row and one `String` for each
//! text value. A [`Rows`] holds every value of the result in one `Vec` of 16-byte cells, row after
//! row, and every text value in one string, so a read allocates a handful of times however many
//! rows it has. A cell is a number, a null, a boolean, or the offset and length of a text, a date,
//! or a datetime in that string; a blob, a list, a map, or an entity stays a boxed [`Value`]. A
//! `Rows` is moved by value through every layer of a call (a memmove each), so it is kept near the
//! size the old one had: the string is boxed, made when the first text arrives, and the counts are
//! 32 bits.

use std::fmt;

use std::sync::Arc;

use rusqlite::types::ValueRef;

use crate::value::Value;
use crate::{Counters, Error, Result, Type};

/// The most text that one result holds, and the most rows: cells keep a 32-bit offset and length
/// (a cell stays 16 bytes). SQLite's own limit for one value is 1 GB by default.
const ARENA_LIMIT: usize = u32::MAX as usize;

/// [`Rows::copied`] of a row that is cut at its end; with a size limit, a row of 4 GiB always is.
const TOO_LARGE: u32 = u32::MAX;

/// One value of a result: a number or a null in the cell itself, text as a range of the result's
/// string, and a value that has parts (list, map, entity) or bytes boxed.
#[derive(Debug, Clone)]
enum Cell {
    Null,
    Boolean(bool),
    Integer(i64),
    Real(f64),
    Text(u32, u32),
    Date(u32, u32),
    DateTime(u32, u32),
    Boxed(Box<Value>),
}

/// A value of a [`Rows`], borrowed from it. The same cases as [`Value`], with text as `&str`
/// and bytes as `&[u8]`; a list, a map, or an entity is [`CellRef::Other`] and holds the
/// [`Value`] itself.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CellRef<'a> {
    Null,
    Boolean(bool),
    Integer(i64),
    Real(f64),
    Text(&'a str),
    Blob(&'a [u8]),
    /// A date, as ISO-8601 text.
    Date(&'a str),
    /// A date and time, as ISO-8601 text.
    DateTime(&'a str),
    /// A list, map, or entity.
    Other(&'a Value),
}

impl CellRef<'_> {
    /// The owned [`Value`] this stands for.
    pub fn to_value(&self) -> Value {
        match *self {
            CellRef::Null => Value::Null,
            CellRef::Boolean(b) => Value::Boolean(b),
            CellRef::Integer(i) => Value::Integer(i),
            CellRef::Real(f) => Value::Real(f),
            CellRef::Text(s) => Value::Text(s.to_owned()),
            CellRef::Blob(b) => Value::Blob(b.to_vec()),
            CellRef::Date(s) => Value::Date(s.to_owned()),
            CellRef::DateTime(s) => Value::DateTime(s.to_owned()),
            CellRef::Other(v) => v.clone(),
        }
    }

    /// The value as JSON, as [`Value::to_json`] writes it.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            CellRef::Other(v) => v.to_json(),
            other => other.to_value().to_json(),
        }
    }
}

impl<'a> From<&'a Value> for CellRef<'a> {
    fn from(v: &'a Value) -> CellRef<'a> {
        match v {
            Value::Null => CellRef::Null,
            Value::Boolean(b) => CellRef::Boolean(*b),
            Value::Integer(i) => CellRef::Integer(*i),
            Value::Real(f) => CellRef::Real(*f),
            Value::Text(s) => CellRef::Text(s),
            Value::Blob(b) => CellRef::Blob(b),
            Value::Date(s) => CellRef::Date(s),
            Value::DateTime(s) => CellRef::DateTime(s),
            other => CellRef::Other(other),
        }
    }
}

impl PartialEq<Value> for CellRef<'_> {
    fn eq(&self, other: &Value) -> bool {
        CellRef::from(other) == *self
    }
}

/// The rows of a statement.
///
/// The values are in one buffer, so there is no `Vec` of rows to hand out: [`Rows::row`] and
/// [`Rows::iter`] lend a [`Row`] and [`Row::get`] a [`CellRef`], and [`Rows::to_values`] makes the
/// owned `Vec<Vec<Value>>` for a caller that wants one.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Rows {
    pub columns: Arc<[String]>,
    /// For Cypher: the labels, relationship types, and properties that the mapping does not
    /// have, which match nothing (as Neo4j notifies them). For a write, also the column
    /// defaults that show as properties and the triggers of the tables it wrote.
    pub notices: Vec<String>,
    /// For a Cypher write: what it changed. `None` for every other statement.
    pub counters: Option<Counters>,
    /// For Cypher: the type of each column, from the compiled program. A date or a datetime
    /// comes as ISO-8601 text in a [`Type::Date`], [`Type::DateTime`], or
    /// [`Type::LocalDateTime`] column, and inside a
    /// map as `{"$date": text}` or `{"$datetime": text}`. Empty for SQL. Read with
    /// [`Rows::types`]: a SQL result holds none, where an empty `Arc` would be an allocation and
    /// a free for every call (#347).
    pub(crate) types: Option<Arc<[Type]>>,
    /// For SQL that starts with `INSERT`, `UPDATE`, `DELETE`, or `REPLACE`: the rows it
    /// changed (SQLite's `sqlite3_changes`). `None` for other statements.
    pub changes: Option<u64>,
    /// For the same statements: SQLite's `sqlite3_last_insert_rowid` on the writer after it.
    pub last_insert_rowid: Option<i64>,
    /// A limit of [`crate::Limits`] cut rows from the end of the result.
    pub truncated: bool,
    /// The bytes of the rows, counted where [`crate::Limits::bytes`] limits them.
    size: u64,
    /// The bytes of text and blobs copied for the row being built, or [`TOO_LARGE`] once they pass
    /// that limit: no more are copied.
    copied: u32,
    /// The values, row after row, `width` of each.
    cells: Vec<Cell>,
    /// Every text, date, and datetime of the result, one after the other; `None` until the
    /// first text that is not empty.
    #[allow(clippy::box_collection)]
    // a `String` inline is 16 bytes more in every move of a `Rows`
    text: Option<Box<String>>,
    width: u32,
    count: u32,
    /// Whether the DuckDB copy answered ([`Rows::engine`]). Set only where its rows are handed out, so
    /// a read that falls back to SQLite leaves it unset.
    pub(crate) from_copy: bool,
}

/// One row of a [`Rows`], borrowed from it.
#[derive(Clone, Copy)]
pub struct Row<'a> {
    rows: &'a Rows,
    at: usize,
}

impl Rows {
    /// An empty result with these columns.
    pub(crate) fn with_columns(columns: Arc<[String]>) -> Rows {
        let width = columns.len();
        // every field is named: `..Rows::default()` would make an empty `Arc` of names, and one of
        // types, which is an allocation each, and free the first at once (#347)
        Rows {
            columns,
            notices: Vec::new(),
            counters: None,
            types: None,
            changes: None,
            last_insert_rowid: None,
            truncated: false,
            size: 0,
            copied: 0,
            // room for the first row, so that a result of one row (an agent's usual) allocates
            // once for its values
            cells: Vec::with_capacity(width),
            text: None,
            width: u32::try_from(width).unwrap_or(u32::MAX),
            count: 0,
            from_copy: false,
        }
    }

    /// The bytes of the rows as [`crate::Limits::bytes`] counts them; 0 where that limit was not
    /// set.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The engine that answered, `"sqlite"` or `"duckdb"`, for the Python package's `engine`. In
    /// Rust, [`Database::query_routed`](crate::Database) says it with the reason.
    #[doc(hidden)]
    pub fn engine(&self) -> &'static str {
        if self.from_copy { "duckdb" } else { "sqlite" }
    }

    /// For Cypher: the type of each column, from the compiled program; empty for SQL.
    pub fn types(&self) -> &[Type] {
        self.types.as_deref().unwrap_or(&[])
    }

    /// How many rows there are.
    pub fn len(&self) -> usize {
        self.count as usize
    }

    /// Whether there are no rows.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Row `i`. Panics when there is no such row, as indexing a slice does: [`Rows::get`] is the
    /// call that answers `None`.
    pub fn row(&self, i: usize) -> Row<'_> {
        match self.get(i) {
            Some(row) => row,
            None => panic!("row {i} of a result of {} rows", self.len()),
        }
    }

    /// Row `i`, or `None` past the last.
    pub fn get(&self, i: usize) -> Option<Row<'_>> {
        (i < self.len()).then_some(Row {
            rows: self,
            at: i * self.width(),
        })
    }

    /// Every row, in order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = Row<'_>> + '_ {
        (0..self.len()).map(|i| self.row(i))
    }

    /// The value in column `column` of every row from row `from` on.
    pub fn column(&self, column: usize, from: usize) -> impl Iterator<Item = CellRef<'_>> + '_ {
        (from.min(self.len())..self.len()).map(move |i| self.cell(i * self.width() + column))
    }

    /// The rows as owned values, one `Vec` for each row.
    pub fn to_values(&self) -> Vec<Vec<Value>> {
        self.iter().map(|r| r.to_values()).collect()
    }

    fn width(&self) -> usize {
        self.width as usize
    }

    fn cell(&self, at: usize) -> CellRef<'_> {
        match &self.cells[at] {
            Cell::Null => CellRef::Null,
            Cell::Boolean(b) => CellRef::Boolean(*b),
            Cell::Integer(i) => CellRef::Integer(*i),
            Cell::Real(f) => CellRef::Real(*f),
            Cell::Text(o, l) => CellRef::Text(self.str(*o, *l)),
            Cell::Date(o, l) => CellRef::Date(self.str(*o, *l)),
            Cell::DateTime(o, l) => CellRef::DateTime(self.str(*o, *l)),
            Cell::Boxed(v) => CellRef::from(&**v),
        }
    }

    fn str(&self, offset: u32, len: u32) -> &str {
        match &self.text {
            Some(text) => &text[offset as usize..(offset + len) as usize],
            None => "",
        }
    }

    /// Where `add` more bytes go in a buffer that holds `used`, or the error that names the fix.
    fn span(used: usize, add: usize) -> Result<(u32, u32)> {
        match fits(used, add) {
            true => Ok((used as u32, add as u32)),
            false => Err(Error::ResultTooLarge(crate::Message::with_fix(
                "the result holds more than 4 GiB of text or bytes: ",
                "add LIMIT, or read it in ranges",
            ))),
        }
    }

    fn push_text(&mut self, s: &str) -> Result<(u32, u32)> {
        if s.is_empty() {
            return Ok((0, 0));
        }
        let text = self.text.get_or_insert_with(Default::default);
        let span = Rows::span(text.len(), s.len())?;
        text.push_str(s);
        Ok(span)
    }

    /// Add the next value of the row being built, as SQLite stored it. Text that is not valid
    /// UTF-8 is read with U+FFFD for its invalid bytes (as `String::from_utf8_lossy` does).
    #[inline]
    pub(crate) fn push_sql(&mut self, v: ValueRef<'_>) -> Result<()> {
        let cell = match v {
            ValueRef::Null => Cell::Null,
            ValueRef::Integer(i) => Cell::Integer(i),
            ValueRef::Real(f) => Cell::Real(f),
            ValueRef::Text(t) if self.fits(t.len()) => {
                let (o, l) = self.push_sql_text(t)?;
                Cell::Text(o, l)
            }
            ValueRef::Blob(b) if self.fits(b.len()) => {
                Cell::Boxed(Box::new(Value::Blob(b.to_vec())))
            }
            // the row is cut at its end
            ValueRef::Text(_) | ValueRef::Blob(_) => Cell::Null,
        };
        self.cells.push(cell);
        Ok(())
    }

    /// Whether a text or blob of `len` bytes can still be part of the result, before it is
    /// copied. Where not, the row being built is cut.
    #[inline]
    fn fits(&mut self, len: usize) -> bool {
        let bytes = crate::limits::active().bytes;
        if bytes != usize::MAX {
            let len = u32::try_from(len).unwrap_or(u32::MAX);
            self.copied = self.copied.saturating_add(len);
            if self.truncated || u64::from(self.copied) > (bytes as u64).saturating_sub(self.size) {
                self.copied = TOO_LARGE;
            }
        }
        self.copied != TOO_LARGE
    }

    fn push_sql_text(&mut self, t: &[u8]) -> Result<(u32, u32)> {
        match std::str::from_utf8(t) {
            Ok(s) => self.push_text(s),
            Err(_) => self.push_text(&String::from_utf8_lossy(t)),
        }
    }

    /// Add the next value of the row being built: what has parts is boxed, the rest goes in a
    /// cell.
    pub(crate) fn push_value(&mut self, v: Value) -> Result<()> {
        let cell = match v {
            Value::Null => Cell::Null,
            Value::Boolean(b) => Cell::Boolean(b),
            Value::Integer(i) => Cell::Integer(i),
            Value::Real(f) => Cell::Real(f),
            Value::Text(s) => {
                let (o, l) = self.push_text(&s)?;
                Cell::Text(o, l)
            }
            Value::Date(s) => {
                let (o, l) = self.push_text(&s)?;
                Cell::Date(o, l)
            }
            Value::DateTime(s) => {
                let (o, l) = self.push_text(&s)?;
                Cell::DateTime(o, l)
            }
            other => Cell::Boxed(Box::new(other)),
        };
        self.cells.push(cell);
        Ok(())
    }

    /// End the row being built: it must have one value for each column.
    #[inline]
    ///
    /// `false` when a limit of [`crate::Limits`] cut the row: it is dropped, as every row after
    /// it, and a producer that only reads can stop.
    pub(crate) fn end_row(&mut self) -> Result<bool> {
        debug_assert_eq!(self.cells.len(), (self.count as usize + 1) * self.width());
        let limits = crate::limits::active();
        if (self.truncated || limits.rows != usize::MAX || limits.bytes != usize::MAX)
            && !self.within(limits.rows, limits.bytes)
        {
            self.cut();
            return Ok(false);
        }
        match self.count.checked_add(1) {
            Some(count) => {
                self.count = count;
                Ok(true)
            }
            None => Err(Error::ResultTooLarge(crate::Message::with_fix(
                "the result has more than 4 billion rows: ",
                "add LIMIT, or read it in ranges",
            ))),
        }
    }

    /// Whether the row just built is within the limits; its bytes are counted where there is a
    /// limit of them.
    fn within(&mut self, rows: usize, bytes: usize) -> bool {
        if self.truncated || self.copied == TOO_LARGE || self.len() >= rows {
            return false;
        }
        if bytes == usize::MAX {
            return true;
        }
        let row = &self.cells[self.len() * self.width()..];
        let size = row.iter().map(|cell| match cell {
            Cell::Text(_, len) | Cell::Date(_, len) | Cell::DateTime(_, len) => *len as usize,
            Cell::Boxed(v) => value_size(v),
            _ => 8,
        });
        let size = size.fold(self.size, |all, one| all.saturating_add(one as u64));
        if size > bytes as u64 {
            return false;
        }
        self.size = size;
        self.copied = 0;
        true
    }

    /// Drop the row just built, and remember that the result was cut.
    fn cut(&mut self) {
        let start = self.len() * self.width();
        let text_from = self.cells[start..].iter().find_map(|cell| match cell {
            Cell::Text(at, len) | Cell::Date(at, len) | Cell::DateTime(at, len) if *len > 0 => {
                Some(*at as usize)
            }
            _ => None,
        });
        if let (Some(at), Some(text)) = (text_from, &mut self.text) {
            text.truncate(at);
        }
        self.cells.truncate(start);
        self.truncated = true;
    }
}

/// The bytes of a value as [`crate::Limits::bytes`] counts them.
fn value_size(v: &Value) -> usize {
    match v {
        Value::Text(s) | Value::Date(s) | Value::DateTime(s) => s.len(),
        Value::Blob(b) => b.len(),
        Value::List(items) => items.iter().map(value_size).sum(),
        Value::Map(map) => map_size(map),
        // as the map it stands for, `Entity::to_map`, without making one
        Value::Entity(e) => {
            let properties: usize = e.properties().map(|(k, v)| k.len() + value_size(v)).sum();
            let tag = match e.rel_type() {
                Some(t) => "_type".len() + t.len(),
                None => "_labels".len() + e.labels().iter().map(String::len).sum::<usize>(),
            };
            properties + tag
        }
        _ => 8,
    }
}

fn map_size(map: &std::collections::BTreeMap<String, Value>) -> usize {
    map.iter().map(|(k, v)| k.len() + value_size(v)).sum()
}

/// Whether `add` more bytes fit after `used` in a buffer that cells address with 32 bits.
fn fits(used: usize, add: usize) -> bool {
    used.checked_add(add).is_some_and(|end| end <= ARENA_LIMIT)
}

impl PartialEq for Rows {
    fn eq(&self, other: &Rows) -> bool {
        self.columns == other.columns
            && self.notices == other.notices
            && self.counters == other.counters
            && self.types() == other.types()
            && self.changes == other.changes
            && self.last_insert_rowid == other.last_insert_rowid
            && self.truncated == other.truncated
            && self.len() == other.len()
            && self.iter().zip(other.iter()).all(|(a, b)| a == b)
    }
}

impl<'a> IntoIterator for &'a Rows {
    type Item = Row<'a>;
    type IntoIter = Box<dyn ExactSizeIterator<Item = Row<'a>> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

impl<'a> Row<'a> {
    /// How many values the row has: one for each column.
    pub fn len(&self) -> usize {
        self.rows.width()
    }

    /// Whether the row has no values.
    pub fn is_empty(&self) -> bool {
        self.rows.width == 0
    }

    /// The value in column `i`. Panics past the last column, as indexing a slice does.
    pub fn get(&self, i: usize) -> CellRef<'a> {
        assert!(
            i < self.rows.width(),
            "column {i} of a row of {} values",
            self.rows.width()
        );
        self.rows.cell(self.at + i)
    }

    /// The values, in column order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = CellRef<'a>> + use<'a> {
        let (rows, at) = (self.rows, self.at);
        (0..rows.width()).map(move |i| rows.cell(at + i))
    }

    /// The row as owned values.
    pub fn to_values(&self) -> Vec<Value> {
        self.iter().map(|c| c.to_value()).collect()
    }
}

impl PartialEq for Row<'_> {
    fn eq(&self, other: &Row<'_>) -> bool {
        self.len() == other.len() && self.iter().zip(other.iter()).all(|(a, b)| a == b)
    }
}

impl PartialEq<Vec<Value>> for Row<'_> {
    fn eq(&self, other: &Vec<Value>) -> bool {
        self.len() == other.len() && self.iter().zip(other).all(|(a, b)| a == *b)
    }
}

impl fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A text or blob that alone would pass the byte limit is not copied (#998).
    #[test]
    fn a_value_over_the_byte_limit_is_not_copied() {
        let limits = crate::Limits {
            bytes: Some(100),
            ..Default::default()
        };
        let _scope = limits.enter();
        let big = vec![b'x'; 1 << 20];
        let mut r = Rows::with_columns(vec!["a".into(), "b".into()].into());
        for value in [ValueRef::Text(&big), ValueRef::Blob(&big)] {
            r.push_sql(ValueRef::Text(b"kept until the cut")).unwrap();
            r.push_sql(value).unwrap();
            assert!(!r.end_row().unwrap());
            assert!(r.truncated && r.is_empty());
            assert!(r.text.as_ref().is_none_or(|t| t.capacity() < 1000));
        }
    }

    fn filled() -> Rows {
        let mut r = Rows::with_columns(vec!["a".into(), "b".into(), "c".into()].into());
        r.push_sql(ValueRef::Integer(7)).unwrap();
        r.push_sql(ValueRef::Text(b"hello")).unwrap();
        r.push_sql(ValueRef::Null).unwrap();
        r.end_row().unwrap();
        r.push_sql(ValueRef::Real(1.5)).unwrap();
        r.push_sql(ValueRef::Text(b"")).unwrap();
        r.push_sql(ValueRef::Blob(&[0, 255, 1])).unwrap();
        r.end_row().unwrap();
        r.push_value(Value::Date("2026-01-31".into())).unwrap();
        r.push_value(Value::DateTime("2026-01-31T09:30:00".into()))
            .unwrap();
        r.push_value(Value::List(vec![
            Value::Integer(1),
            Value::Text("x".into()),
        ]))
        .unwrap();
        r.end_row().unwrap();
        r
    }

    #[test]
    fn a_row_holds_what_was_pushed_whatever_the_offsets() {
        let r = filled();
        assert_eq!(r.len(), 3);
        assert_eq!(
            r.to_values(),
            vec![
                vec![Value::Integer(7), Value::Text("hello".into()), Value::Null],
                vec![
                    Value::Real(1.5),
                    Value::Text(String::new()),
                    Value::Blob(vec![0, 255, 1])
                ],
                vec![
                    Value::Date("2026-01-31".into()),
                    Value::DateTime("2026-01-31T09:30:00".into()),
                    Value::List(vec![Value::Integer(1), Value::Text("x".into())]),
                ],
            ]
        );
        // the text of the later rows starts after the earlier ones in the one string
        assert_eq!(r.row(2).get(0), CellRef::Date("2026-01-31"));
        assert_eq!(r.row(0).get(1), CellRef::Text("hello"));
        assert_eq!(r.row(1).get(1), CellRef::Text(""));
        assert_eq!(r.row(0).get(2), CellRef::Null);
        assert_eq!(
            r.text.as_deref().map(String::as_str),
            Some("hello2026-01-312026-01-31T09:30:00")
        );
    }

    #[test]
    fn a_cell_is_16_bytes_and_rows_stay_small() {
        assert_eq!(std::mem::size_of::<Cell>(), 16);
        // moved by value through each layer of a call: the size the old `Rows` had, 176, plus the
        // boxed string and the two counts
        assert!(
            std::mem::size_of::<Rows>() <= 192,
            "{}",
            std::mem::size_of::<Rows>()
        );
    }

    #[test]
    fn invalid_utf8_reads_as_replacement_characters() {
        let mut r = Rows::with_columns(vec!["t".into()].into());
        r.push_sql(ValueRef::Text(&[b'a', 0xff, b'b'])).unwrap();
        r.end_row().unwrap();
        assert_eq!(r.row(0).get(0), CellRef::Text("a\u{fffd}b"));
        assert_eq!(
            r.row(0).get(0).to_value(),
            Value::from_sql(ValueRef::Text(&[b'a', 0xff, b'b']))
        );
    }

    #[test]
    fn column_and_rows_past_the_end() {
        let r = filled();
        assert_eq!(r.column(0, 1).count(), 2);
        assert_eq!(r.column(0, 9).count(), 0);
        assert!(r.get(3).is_none());
        let empty = Rows::with_columns(vec!["a".into()].into());
        assert!(empty.is_empty());
        assert_eq!(empty.iter().count(), 0);
    }

    #[test]
    fn equality_is_by_value_not_by_how_a_text_was_stored() {
        let mut a = Rows::with_columns(vec!["t".into()].into());
        a.push_sql(ValueRef::Text(b"x")).unwrap();
        a.end_row().unwrap();
        let mut b = Rows::with_columns(vec!["t".into()].into());
        b.push_value(Value::Text("x".into())).unwrap();
        b.end_row().unwrap();
        assert_eq!(a, b);
        b.push_value(Value::Null).unwrap();
        b.end_row().unwrap();
        assert_ne!(a, b);
    }

    #[test]
    fn more_than_4_gib_is_an_error_that_names_the_fix() {
        assert!(fits(0, ARENA_LIMIT));
        assert!(fits(ARENA_LIMIT - 1, 1));
        assert!(!fits(ARENA_LIMIT, 1));
        assert!(!fits(usize::MAX, 2));
        let e = Rows::span(ARENA_LIMIT - 2, 3).unwrap_err();
        assert!(matches!(e, Error::ResultTooLarge(_)));
        assert!(e.to_string().contains("add LIMIT"), "{e}");
    }

    #[test]
    #[should_panic(expected = "row 1 of a result of 0 rows")]
    fn row_past_the_end_panics_with_its_index() {
        Rows::default().row(1);
    }
}
