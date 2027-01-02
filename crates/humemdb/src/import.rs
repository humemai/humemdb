//! Import a CSV, JSON Lines, or JSON array file into a table, documents, graph nodes, or graph
//! relationships (#751). Rows that a caller already holds in typed columns (the Arrow data of the
//! Python package, #943) come in through [`RowSource`]: their types are known, so they are read
//! once, and everything after the reading is the same code.
//!
//! The file is read twice, in chunks, so memory does not grow with it. The first pass keeps no
//! row. It reads column names and, for a new table only, infers the types of its values so that
//! a column is a number only if every value in the file is one. The second pass inserts the rows
//! through one prepared statement, in chunks, all inside one savepoint. A widening plan (start
//! with integers, rewrite the table when a text value comes) would need a rewrite of the table
//! and its indexes, and the second read of a file comes from the page cache.
//!
//! SQL and Cypher cannot read a file: this function is the only way in, and a path is never
//! part of a statement.

use std::cell::{Cell as StdCell, RefCell};
use std::collections::HashMap;
use std::fs::File;
use std::hash::Hasher;
use std::io::{BufRead, BufReader, Read, Seek};
use std::path::Path;
use std::rc::Rc;

use humemdb_cypher::graph_schema::{self, Declared};
use humemdb_cypher::mapping::RECORD_TABLE;
use humemdb_cypher::traversal::ident as cypher_name;
use humemdb_vector_form::{self as form, VectorType};
use serde::de::DeserializeSeed;

use crate::{Error, OwnedTransaction, Result, Transaction, Value};

/// Rows per chunk, and bytes per chunk, as in the `executemany` of the Python package.
const CHUNK_ROWS: usize = 10_000;
const CHUNK_BYTES: usize = 4 << 20;
/// What one record of a file may hold, and how many columns a table is made with (SQLite's own
/// limit): the memory of an import is bounded by these and the chunk, not by the file.
const MAX_RECORD: usize = 64 << 20;
const MAX_COLUMNS: usize = 2000;
/// The bytes before an element of a JSON array (the comma and white space after the one before)
/// are counted with it, so the cap on an element leaves this much for them: a legal element is
/// never refused, and a longer one is stopped at most this much late.
const SEPARATOR_SLACK: usize = 1 << 20;

/// The format of a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Comma separated, a header on the first line, `"` quotes, a doubled `"` inside quotes.
    Csv,
    /// One JSON object per line.
    JsonLines,
    /// One JSON array of objects.
    JsonArray,
}

impl Format {
    /// The name used by the Python client and the server.
    #[doc(hidden)]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::JsonLines => "jsonl",
            Self::JsonArray => "json",
        }
    }

    /// The format that a file name's extension says.
    pub fn from_path(path: &Path) -> Result<Format> {
        match path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("csv") => Ok(Format::Csv),
            Some("jsonl" | "ndjson") => Ok(Format::JsonLines),
            Some("json") => Ok(Format::JsonArray),
            _ => Err(Error::Misuse(crate::Message::with_fix(
                format!(
                    "cannot tell the format of {} from its name: ",
                    path.display()
                ),
                "pass format='csv', 'jsonl', or 'json'",
            ))),
        }
    }
}

/// What a duplicate key does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnConflict {
    /// The import fails and names the line.
    #[default]
    Fail,
    /// The row is skipped.
    Ignore,
    /// The columns of the file are written over the row that has the key (an upsert: the row
    /// keeps its identity, its relationships, and the columns the file does not have).
    Replace,
}

/// What the file holds.
#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    /// The rows of a table.
    Table { name: String, key: Option<String> },
    /// One JSON document per row, in the column `doc`.
    Documents { name: String },
    /// The nodes of a label (a table with the label's name).
    Node { label: String, key: Option<String> },
    /// The relationships of a type: a table with the columns `src` and `dst`.
    Relationship {
        name: String,
        source: Option<String>,
        target: Option<String>,
        source_key: String,
        target_key: String,
    },
}

/// The arguments of an import.
#[derive(Debug, Clone, PartialEq)]
pub struct ImportOptions {
    pub kind: Kind,
    /// `None`: from the extension of the file name.
    pub format: Option<Format>,
    pub on_conflict: OnConflict,
}

/// The named arguments of the Python and HTTP imports.
#[doc(hidden)]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportArgs {
    pub table: Option<String>,
    pub documents: Option<String>,
    pub node: Option<String>,
    pub relationship: Option<String>,
    pub key: Option<String>,
    pub source: Option<String>,
    pub target: Option<String>,
    pub source_key: Option<String>,
    pub target_key: Option<String>,
    pub format: Option<String>,
    pub on_conflict: Option<String>,
}

impl ImportArgs {
    pub fn options(self) -> std::result::Result<ImportOptions, String> {
        let Self {
            table,
            documents,
            node,
            relationship,
            key,
            source,
            target,
            source_key,
            target_key,
            format,
            on_conflict,
        } = self;
        let wrong = |m: &str| m.to_owned();
        let named = [&table, &documents, &node, &relationship]
            .iter()
            .filter(|n| n.is_some())
            .count();
        if named != 1 {
            return Err(wrong(
                "name what is imported with exactly one of table=, documents=, node=, or relationship=",
            ));
        }
        if key.is_some() && table.is_none() && node.is_none() {
            return Err(wrong("key= is for table= and node="));
        }
        if (source.is_some() || target.is_some() || source_key.is_some() || target_key.is_some())
            && relationship.is_none()
        {
            return Err(wrong(
                "source=, target=, source_key=, and target_key= are for relationship=",
            ));
        }
        let kind = if let Some(name) = table {
            Kind::Table { name, key }
        } else if let Some(name) = documents {
            Kind::Documents { name }
        } else if let Some(label) = node {
            Kind::Node { label, key }
        } else {
            Kind::Relationship {
                name: relationship.unwrap_or_default(),
                source,
                target,
                source_key: source_key.unwrap_or_else(|| "src".to_owned()),
                target_key: target_key.unwrap_or_else(|| "dst".to_owned()),
            }
        };

        let format = match format.as_deref() {
            None => None,
            Some("csv") => Some(Format::Csv),
            Some("jsonl") => Some(Format::JsonLines),
            Some("json") => Some(Format::JsonArray),
            Some(other) => {
                return Err(wrong(&format!(
                    "format= is 'csv', 'jsonl', or 'json', not '{other}'"
                )));
            }
        };
        let on_conflict = match on_conflict.as_deref() {
            None | Some("fail") => OnConflict::Fail,
            Some("ignore") => OnConflict::Ignore,
            Some("replace") => OnConflict::Replace,
            Some(other) => {
                return Err(wrong(&format!(
                    "on_conflict= is 'fail', 'ignore', or 'replace', not '{other}'"
                )));
            }
        };
        Ok(ImportOptions {
            kind,
            format,
            on_conflict,
        })
    }
}

/// What an import did.
#[derive(Debug, Clone, PartialEq)]
pub struct Imported {
    /// The table that holds the rows.
    pub name: String,
    /// The import made the table.
    pub created: bool,
    /// Rows the file holds.
    pub rows: u64,
    /// Rows that `on_conflict='ignore'` skipped.
    pub skipped: u64,
    /// The columns of the file as the table declares them: its name and SQL type.
    pub columns: Vec<(String, String)>,
    /// The statement that made the table.
    pub statement: Option<String>,
}

/// The type of a column of a [`RowSource`], and the [`Value`] each of its rows holds (or
/// [`Value::Null`], in any column).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    /// Nothing but nulls.
    Null,
    /// [`Value::Boolean`].
    Boolean,
    /// [`Value::Integer`].
    Integer,
    /// [`Value::Real`].
    Float,
    /// [`Value::Real`] that holds a 32-bit float: a text column and a document take the shortest
    /// decimal that reads back as that float (`0.1`, not `0.10000000149011612`).
    Float32,
    /// [`Value::Text`].
    Text,
    /// [`Value::Blob`].
    Bytes,
    /// [`Value::Blob`] of packed 32-bit floats.
    Vector,
    /// [`Value::Date`], in the stored form (docs/dates.md).
    Date,
    /// [`Value::DateTime`] in UTC, in the stored form.
    DateTime,
    /// [`Value::DateTime`] with no offset, in the stored form.
    LocalDateTime,
}

/// Rows with named and typed columns, read once, one row at a time.
pub trait RowSource {
    /// The columns, the same for the whole read.
    fn columns(&self) -> &[(String, ColumnType)];
    /// The next row, one value for each column, or `None` after the last one.
    fn next_row(&mut self) -> Result<Option<Vec<Value>>>;
}

/// Reopen a local path to check that it still names the same file. An upload has only
/// a private handle, which is rewound for each pass.
#[derive(Clone, Copy)]
enum Input<'a> {
    Path(&'a Path),
    Upload(&'a File),
}

impl<'a> Input<'a> {
    fn open(self) -> Result<(File, Stamp)> {
        let Self::Upload(upload) = self else {
            return open(self.name());
        };
        let read = |e| data(format!("cannot read the upload: {e}"));
        let mut file = upload.try_clone().map_err(read)?;
        file.rewind().map_err(read)?;
        let meta = file.metadata().map_err(read)?;
        if !meta.is_file() {
            return Err(not_regular(self.name()));
        }
        Ok((file, stamp_of(&meta)))
    }

    fn name(self) -> &'a Path {
        match self {
            Self::Path(path) => path,
            Self::Upload(_) => Path::new("the upload"),
        }
    }
}

/// Where the rows of one import come from.
enum Source<'a> {
    /// A file, and a call between its two passes (a test changes the file there).
    File(Input<'a>, &'a dyn Fn()),
    Rows(&'a mut dyn RowSource),
}

// ---------------------------------------------------------------------------------------------
// the host: a transaction of either kind

pub(crate) trait Host {
    fn query(&self, sql: &str, params: &[Value]) -> Result<crate::Rows>;
    fn execute(&self, sql: &str) -> Result<()>;
    fn cypher(&self, query: &str) -> Result<()>;
    fn many(&self, sql: &str, batch: &[Vec<Value>]) -> Result<u64>;
    fn begin_call(&self) -> Result<()>;
    fn end_call(&self, keep: bool) -> Result<()>;
    /// Where the first pass, which runs no SQL, sees a Ctrl-C (the check of `Options::progress`).
    fn poll(&self) -> Result<()>;
    /// The type of the vectors of an index, by its name in `humemdb-vector`.
    fn vector_type(&self, index: &str) -> Result<VectorType>;
}

macro_rules! host {
    ($t:ty) => {
        impl Host for $t {
            fn query(&self, sql: &str, params: &[Value]) -> Result<crate::Rows> {
                crate::limits::uncut(|| <$t>::query(self, sql, params))
            }
            fn execute(&self, sql: &str) -> Result<()> {
                <$t>::execute(self, sql, &[]).map(|_| ())
            }
            fn cypher(&self, query: &str) -> Result<()> {
                <$t>::cypher(self, query, &[]).map(|_| ())
            }
            fn many(&self, sql: &str, batch: &[Vec<Value>]) -> Result<u64> {
                Ok(<$t>::query_many(self, sql, batch)?.0.unwrap_or(0))
            }
            fn begin_call(&self) -> Result<()> {
                <$t>::begin_call(self)
            }
            fn end_call(&self, keep: bool) -> Result<()> {
                <$t>::end_call(self, keep)
            }
            fn poll(&self) -> Result<()> {
                <$t>::poll_progress(self)
            }
            fn vector_type(&self, index: &str) -> Result<VectorType> {
                <$t>::vector_type(self, index)
            }
        }
    };
}
host!(Transaction<'_>);
host!(OwnedTransaction);

/// Run an import under a savepoint: a failed import undoes only itself.
pub(crate) fn import_file<H: Host>(
    h: &H,
    path: &Path,
    options: &ImportOptions,
) -> Result<Imported> {
    run(h, Source::File(Input::Path(path), &|| {}), options)
}

/// An upload has no path from which to infer the format.
pub(crate) fn import_upload<H: Host>(
    h: &H,
    file: &File,
    options: &ImportOptions,
) -> Result<Imported> {
    if options.format.is_none() {
        return Err(Error::Misuse(
            "an upload needs format=csv, jsonl, or json".into(),
        ));
    }
    run(h, Source::File(Input::Upload(file), &|| {}), options)
}

/// [`import_file`] of the rows of a [`RowSource`].
pub(crate) fn import_rows<H: Host>(
    h: &H,
    rows: &mut dyn RowSource,
    options: &ImportOptions,
) -> Result<Imported> {
    run(h, Source::Rows(rows), options)
}

fn run<H: Host>(h: &H, source: Source<'_>, options: &ImportOptions) -> Result<Imported> {
    h.begin_call()?;
    let out = body(h, source, options);
    let ended = h.end_call(out.is_ok());
    match out {
        Ok(v) => ended.map(|()| v),
        Err(e) => Err(e),
    }
}

// ---------------------------------------------------------------------------------------------
// cells and types

#[derive(Debug, Clone, PartialEq)]
enum Cell {
    Null,
    Bool(bool),
    Int(i64),
    /// A decimal or exponent number: its value and the text the file wrote (`1.0`, `1e300`), which
    /// a text column keeps.
    Float(f64, String),
    /// A JSON key that this object does not have: not `null`, which writes NULL. A new row takes
    /// the column's DEFAULT for it, and `on_conflict='replace'` leaves the stored value alone.
    Missing,
    /// A JSON string.
    Text(String),
    /// The text of a CSV field, which has no type of its own.
    Csv(String),
    /// A JSON array or object, as JSON text.
    Json(String),
    /// Bytes, or a vector, of a [`RowSource`].
    Blob(Vec<u8>),
}

/// The type of the values of a column in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ty {
    Bool,
    Int,
    /// An integer that a REAL cannot hold exactly (more than 2^53).
    BigInt,
    Float,
    Text,
    // of a [`RowSource`] only: a file has no such values
    Blob,
    Date,
    DateTime,
    LocalDateTime,
}

fn int_ty(i: i64) -> Ty {
    if i.unsigned_abs() > 1 << 53 {
        Ty::BigInt
    } else {
        Ty::Int
    }
}

impl Ty {
    fn merge(a: Option<Ty>, b: Option<Ty>) -> Option<Ty> {
        match (a, b) {
            (None, x) | (x, None) => x,
            (Some(x), Some(y)) if x == y => Some(x),
            (Some(Ty::Int), Some(Ty::Float)) | (Some(Ty::Float), Some(Ty::Int)) => Some(Ty::Float),
            (Some(Ty::Int), Some(Ty::BigInt)) | (Some(Ty::BigInt), Some(Ty::Int)) => {
                Some(Ty::BigInt)
            }
            _ => Some(Ty::Text),
        }
    }
}

/// An integer as written by a program: no sign but `-`, no leading zero (`007` is text), not
/// `-0`, and it fits 64 bits (a longer one stays text, so no digit is lost).
fn csv_int(s: &str) -> Option<i64> {
    let digits = s.strip_prefix('-').unwrap_or(s);
    let ok = !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && (digits == "0" || !digits.starts_with('0'))
        && s != "-0";
    if ok { s.parse().ok() } else { None }
}

/// A decimal or exponent number in the same canonical form, and finite (`nan`, `inf`, and
/// `1e999` are text).
fn csv_float(s: &str) -> Option<f64> {
    let body = s.strip_prefix('-').unwrap_or(s);
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(i) => (&body[..i], Some(&body[i + 1..])),
        None => (body, None),
    };
    let (whole, fraction) = match mantissa.split_once('.') {
        Some((w, f)) => (w, Some(f)),
        None => (mantissa, None),
    };
    let whole_ok = whole == "0" || (!whole.starts_with('0') && !whole.is_empty());
    let digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
    let exp_ok = exponent.is_none_or(|e| digits(e.strip_prefix(['+', '-']).unwrap_or(e)));
    let frac_ok = fraction.is_none_or(digits);
    if whole_ok && digits(whole) && frac_ok && exp_ok && (fraction.is_some() || exponent.is_some())
    {
        s.parse::<f64>().ok().filter(|f| f.is_finite())
    } else {
        None
    }
}

fn kind_of(c: &Cell) -> Option<Ty> {
    match c {
        Cell::Null | Cell::Missing => None,
        Cell::Bool(_) => Some(Ty::Bool),
        Cell::Int(i) => Some(int_ty(*i)),
        Cell::Float(..) => Some(Ty::Float),
        Cell::Text(_) | Cell::Json(_) => Some(Ty::Text),
        Cell::Blob(_) => Some(Ty::Blob),
        Cell::Csv(s) => Some(if let Some(i) = csv_int(s) {
            int_ty(i)
        } else if csv_float(s).is_some() {
            Ty::Float
        } else {
            Ty::Text
        }),
    }
}

/// How a column of the table takes a value, from the type it declares (SQLite's affinity rules
/// for the names).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Want {
    Int,
    Real,
    Text,
    Bool,
    /// A `BLOB` column: bytes, or a JSON array of numbers, which `vector_from_json` makes a
    /// vector of. Any other text is stored as its UTF-8 bytes (#952).
    Blob,
    /// A `BLOB` column with a vector index: a vector only, stored in the type of the index.
    Vector(VectorType),
    /// No declared type, or one with no rule here: the value as it comes.
    Any,
}

/// A declared type, in upper case, that holds bytes: `BLOB`, and the names that a graph reads as
/// bytes (not Oracle's `BINARY_FLOAT` and `BINARY_DOUBLE`, which are numbers).
fn bytes_decl(d: &str) -> bool {
    d.contains("BLOB")
        || (["BYTEA", "BINARY"].iter().any(|b| d.contains(b))
            && !["FLOA", "DOUB"].iter().any(|n| d.contains(n)))
}

fn want_of(decl: &str) -> Want {
    if let Some((ty, _)) = humemdb_vector_form::stored_declaration(decl) {
        return Want::Vector(ty);
    }
    let d = decl.to_ascii_uppercase();
    if d.contains("BOOL") {
        Want::Bool
    } else if d.contains("INT") {
        Want::Int
    } else if d.contains("CHAR") || d.contains("CLOB") || d.contains("TEXT") {
        Want::Text
    } else if bytes_decl(&d) {
        Want::Blob
    } else if d.contains("REAL") || d.contains("FLOA") || d.contains("DOUB") {
        Want::Real
    } else {
        Want::Any
    }
}

/// The advice for a cell that a column with a vector index does not take.
const VECTOR_CELL_FIX: &str = "give a JSON array of numbers, or bytes";

fn coerce(cell: Cell, want: Want) -> std::result::Result<Value, String> {
    // the common cases move the text and do not copy it
    match (cell, want) {
        (Cell::Csv(s) | Cell::Text(s) | Cell::Json(s), Want::Text) => Ok(Value::Text(s)),
        (Cell::Text(s) | Cell::Json(s), Want::Any) => Ok(Value::Text(s)),
        (Cell::Int(i), Want::Int | Want::Any) => Ok(Value::Integer(i)),
        (Cell::Blob(b), Want::Blob | Want::Vector(_) | Want::Any) => Ok(Value::Blob(b)),
        (Cell::Text(s) | Cell::Csv(s) | Cell::Json(s), Want::Blob) => Ok(match numbers(&s) {
            Some(vector) => Value::Text(vector),
            None => Value::Blob(s.into_bytes()),
        }),
        (Cell::Blob(_), _) => Err("bytes and vectors go into a BLOB column".to_owned()),
        (cell, want) => coerce_other(cell, want),
    }
}

/// A JSON array of numbers, which is a vector in a `BLOB` column, as `vector_from_json` takes it:
/// not empty (`[]` is text), and with no white space (it skips only some).
fn numbers(s: &str) -> Option<String> {
    let array = s.trim_start().starts_with('[')
        && serde_json::from_str::<Vec<f64>>(s).is_ok_and(|v| !v.is_empty());
    array.then(|| s.split_ascii_whitespace().collect())
}

/// The double that is written with the digits of the shortest decimal of a 32-bit float.
fn shortest(f: f32) -> f64 {
    f.to_string().parse().unwrap_or_else(|_| f64::from(f))
}

fn coerce_other(cell: Cell, want: Want) -> std::result::Result<Value, String> {
    if matches!(cell, Cell::Json(_)) && matches!(want, Want::Int | Want::Real | Want::Bool) {
        return Err("a JSON array or object does not fit a number or boolean column".to_owned());
    }
    let text = |c: &Cell| match c {
        Cell::Text(s) | Cell::Csv(s) | Cell::Json(s) => Some(s.clone()),
        _ => None,
    };
    Ok(match (&cell, want) {
        (Cell::Null | Cell::Missing, _) => Value::Null,
        (Cell::Int(i), Want::Int | Want::Any) => Value::Integer(*i),
        (Cell::Float(f, _), Want::Int) => {
            if f.fract() == 0.0
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(f)
            {
                Value::Integer(*f as i64)
            } else {
                return Err(format!("{f} is not an integer"));
            }
        }
        (Cell::Bool(b), Want::Int) => Value::Integer(i64::from(*b)),
        (Cell::Int(i), Want::Real) => Value::Real(*i as f64),
        (Cell::Float(f, _), Want::Real | Want::Any) => Value::Real(*f),
        (Cell::Bool(b), Want::Bool | Want::Any) => Value::Boolean(*b),
        (Cell::Int(i), Want::Bool) if *i == 0 || *i == 1 => Value::Boolean(*i == 1),
        (Cell::Int(i), Want::Text) => Value::Text(i.to_string()),
        // the text of the file: `1.0` stays `1.0`, and `1e300` is not written out in 301 digits
        // (a row source has no text of its own: the shortest that reads back as the float)
        (Cell::Float(f, raw), Want::Text) if raw.is_empty() => Value::Text(format!("{f:?}")),
        (Cell::Float(_, raw), Want::Text) => Value::Text(raw.clone()),
        (Cell::Bool(b), Want::Text) => Value::Text(b.to_string()),
        (Cell::Text(s) | Cell::Json(s), Want::Text | Want::Any) => Value::Text(s.clone()),
        (Cell::Csv(s), Want::Text) => Value::Text(s.clone()),
        (Cell::Csv(s), Want::Any) => match (csv_int(s), csv_float(s)) {
            (Some(i), _) => Value::Integer(i),
            (_, Some(f)) => Value::Real(f),
            _ => Value::Text(s.clone()),
        },
        (Cell::Text(s) | Cell::Csv(s), Want::Int) => match s.parse::<i64>() {
            Ok(i) => Value::Integer(i),
            Err(_) => return Err(format!("`{s}` is not an integer")),
        },
        (Cell::Text(s) | Cell::Csv(s), Want::Real) => match s.parse::<f64>() {
            Ok(f) if f.is_finite() => Value::Real(f),
            _ => return Err(format!("`{s}` is not a number")),
        },
        (Cell::Text(s) | Cell::Csv(s), Want::Bool) => match s.to_ascii_lowercase().as_str() {
            "true" | "1" => Value::Boolean(true),
            "false" | "0" => Value::Boolean(false),
            _ => return Err(format!("`{s}` is not true or false")),
        },
        (Cell::Json(s), Want::Vector(_)) => Value::Text(s.clone()),
        (Cell::Text(s) | Cell::Csv(s), Want::Vector(_)) if s.trim_start().starts_with('[') => {
            Value::Text(numbers(s).unwrap_or_else(|| s.clone()))
        }
        (_, Want::Vector(_)) => {
            return Err(format!("the column stores vectors: {VECTOR_CELL_FIX}"));
        }
        (_, Want::Blob) => {
            return Err(
                "a BLOB column takes text, bytes, or a JSON array of numbers (a vector)".to_owned(),
            );
        }
        _ => match text(&cell) {
            Some(s) => Value::Text(s),
            None => return Err("the value does not fit the type of the column".to_owned()),
        },
    })
}

// ---------------------------------------------------------------------------------------------
// reading a file

/// Where a row is in the file, for an error.
#[derive(Debug, Clone, Copy)]
struct Pos {
    n: u64,
    /// What `n` counts: a line, an element of an array, or a row.
    unit: &'static str,
}

impl std::fmt::Display for Pos {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.unit, self.n)
    }
}

enum Rec {
    Csv(Vec<Option<String>>),
    /// A JSON object as `(key, value)` in the order of the file (a repeated key once, at its
    /// first place, with its last value).
    Obj(Vec<(String, Cell)>),
    /// A JSON object for a documents table: kept whole, as the text of a document ([`canonical`]).
    Doc(String),
}

/// A JSON value read as it is written. With the `raw_value` feature on, `serde_json::Value`
/// takes an object whose first key is its private marker for a raw value, and turns it into
/// that value (a document `{"a": {"$serde_json::private::RawValue": "0"}}` would change), so the
/// import builds its `Value`s through this type, which treats every key as a key.
pub(crate) struct Plain(pub(crate) serde_json::Value);

impl<'de> serde::Deserialize<'de> for Plain {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        use serde::de::{MapAccess, SeqAccess, Visitor};
        use serde_json::Value as J;
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Plain;
            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a JSON value")
            }
            fn visit_bool<E>(self, v: bool) -> std::result::Result<Plain, E> {
                Ok(Plain(J::Bool(v)))
            }
            fn visit_i64<E>(self, v: i64) -> std::result::Result<Plain, E> {
                Ok(Plain(J::from(v)))
            }
            fn visit_u64<E>(self, v: u64) -> std::result::Result<Plain, E> {
                Ok(Plain(J::from(v)))
            }
            fn visit_f64<E>(self, v: f64) -> std::result::Result<Plain, E> {
                Ok(Plain(J::from(v)))
            }
            fn visit_str<E>(self, v: &str) -> std::result::Result<Plain, E> {
                Ok(Plain(J::String(v.to_owned())))
            }
            fn visit_unit<E>(self) -> std::result::Result<Plain, E> {
                Ok(Plain(J::Null))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Plain, A::Error> {
                let mut out = Vec::new();
                while let Some(Plain(v)) = seq.next_element()? {
                    out.push(v);
                }
                Ok(Plain(J::Array(out)))
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Plain, A::Error> {
                let mut out = serde_json::Map::new();
                while let Some((k, Plain(v))) = map.next_entry::<String, Plain>()? {
                    out.insert(k, v);
                }
                Ok(Plain(J::Object(out)))
            }
        }
        d.deserialize_any(V)
    }
}

/// What a JSON error says. The reader of a table row captures each value's text with `RawValue`,
/// which refuses an object whose first key is serde_json's private marker: said plainly here
/// instead of as "unsupported nesting" (a document keeps such a key; see [`Plain`]).
fn json_message(e: &serde_json::Error) -> String {
    if e.to_string().contains("nesting of RawValue") {
        format!(
            "{e}: a value has the key `$serde_json::private::RawValue`, which a table row cannot hold; import the file as documents"
        )
    } else {
        e.to_string()
    }
}

/// One JSON object read in file order. A number is read from its text, so an integer beyond 64
/// bits stays text in both directions (serde_json alone would turn it into a float).
struct Ordered {
    // JSON Lines owns the line until the row is complete. A streaming array cannot borrow it.
    from_line: bool,
    names_only: bool,
}

fn raw_cell(raw: &str, names_only: bool) -> std::result::Result<Cell, String> {
    // An existing table supplies the types. Still validate every value in discovery,
    // including overwritten keys, invalid escapes, nested objects and non-finite floats.
    // Only the key and its presence survive this pass.
    if names_only && raw.starts_with('"') && !raw.contains('\\') {
        serde_json::from_str::<&str>(raw).map_err(|e| e.to_string())?;
        return Ok(Cell::Null);
    }
    Ok(match raw.as_bytes().first() {
        Some(b'n') => Cell::Null,
        Some(b't') => Cell::Bool(true),
        Some(b'f') => Cell::Bool(false),
        Some(b'"') => Cell::Text(serde_json::from_str::<String>(raw).map_err(|e| e.to_string())?),
        Some(b'-' | b'0'..=b'9') => {
            if raw.bytes().all(|c| c.is_ascii_digit() || c == b'-') && raw != "-0" {
                if names_only {
                    return Ok(Cell::Null);
                }
                raw.parse::<i64>()
                    .map_or_else(|_| Cell::Text(raw.to_owned()), Cell::Int)
            } else {
                match raw.parse::<f64>() {
                    Ok(x) if names_only && x.is_finite() => Cell::Null,
                    Ok(x) if x.is_finite() => Cell::Float(x, raw.to_owned()),
                    _ => return Err(format!("the number {raw} is out of range")),
                }
            }
        }
        _ => Cell::Json(canonical(raw)?),
    })
}

/// A JSON text written compact, with the keys of each object in alphabetical order (a repeated key
/// keeps its last value) and every number as the file wrote it: an integer beyond 64 bits keeps
/// its digits, `1.0` stays `1.0`, and `1e300` stays `1e300`. `serde_json::Value` would turn the
/// first into a float and print the other two as numbers of its own. The text is valid JSON that
/// serde_json has already read once, so this only walks it.
pub(crate) fn canonical(raw: &str) -> std::result::Result<String, String> {
    #[derive(Debug)]
    enum J {
        /// `null`, a boolean, a number as written, or a string already quoted.
        Lit(String),
        Arr(Vec<J>),
        Obj(std::collections::BTreeMap<String, J>),
    }
    // serde_json refuses a text nested deeper than 128; this is the same guard for a caller that
    // did not run it first
    const DEPTH: usize = 128;
    fn blank(raw: &str, at: &mut usize) {
        while raw.as_bytes().get(*at).is_some_and(u8::is_ascii_whitespace) {
            *at += 1;
        }
    }
    fn quoted(raw: &str, at: &mut usize) -> std::result::Result<String, String> {
        let b = raw.as_bytes();
        let start = *at;
        *at += 1;
        while let Some(&c) = b.get(*at) {
            match c {
                b'\\' => *at += 2,
                b'"' => {
                    *at += 1;
                    return serde_json::from_str::<String>(&raw[start..*at])
                        .map_err(|e| e.to_string());
                }
                _ => *at += 1,
            }
        }
        Err("a string is not closed".to_owned())
    }
    fn value(raw: &str, at: &mut usize, depth: usize) -> std::result::Result<J, String> {
        if depth > DEPTH {
            return Err("a value is nested more than 128 deep".to_owned());
        }
        let b = raw.as_bytes();
        blank(raw, at);
        match b.get(*at) {
            Some(b'{') => {
                *at += 1;
                let mut out = std::collections::BTreeMap::new();
                loop {
                    blank(raw, at);
                    match b.get(*at) {
                        Some(b'}') => {
                            *at += 1;
                            return Ok(J::Obj(out));
                        }
                        Some(b',') => *at += 1,
                        Some(b'"') => {
                            let key = quoted(raw, at)?;
                            blank(raw, at);
                            if b.get(*at) != Some(&b':') {
                                return Err("an object key has no value".to_owned());
                            }
                            *at += 1;
                            out.insert(key, value(raw, at, depth + 1)?);
                        }
                        _ => return Err("an object is not closed".to_owned()),
                    }
                }
            }
            Some(b'[') => {
                *at += 1;
                let mut out = Vec::new();
                loop {
                    blank(raw, at);
                    match b.get(*at) {
                        Some(b']') => {
                            *at += 1;
                            return Ok(J::Arr(out));
                        }
                        Some(b',') => *at += 1,
                        None => return Err("an array is not closed".to_owned()),
                        Some(_) => out.push(value(raw, at, depth + 1)?),
                    }
                }
            }
            Some(b'"') => {
                let text = quoted(raw, at)?;
                serde_json::to_string(&text)
                    .map(J::Lit)
                    .map_err(|e| e.to_string())
            }
            Some(_) => {
                let start = *at;
                while b
                    .get(*at)
                    .is_some_and(|c| !matches!(c, b',' | b']' | b'}') && !c.is_ascii_whitespace())
                {
                    *at += 1;
                }
                Ok(J::Lit(raw[start..*at].to_owned()))
            }
            None => Err("a value is missing".to_owned()),
        }
    }
    fn write(j: &J, out: &mut String) {
        match j {
            J::Lit(s) => out.push_str(s),
            J::Arr(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write(item, out);
                }
                out.push(']');
            }
            J::Obj(map) => {
                out.push('{');
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::to_string(k).unwrap_or_default());
                    out.push(':');
                    write(v, out);
                }
                out.push('}');
            }
        }
    }
    let mut at = 0;
    let parsed = value(raw, &mut at, 0)?;
    let mut out = String::with_capacity(raw.len());
    write(&parsed, &mut out);
    Ok(out)
}

impl<'de> DeserializeSeed<'de> for Ordered {
    type Value = Option<Rec>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        d: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        use serde::de::{IgnoredAny, MapAccess, SeqAccess, Visitor};
        use serde_json::value::RawValue;
        struct V(Ordered);
        impl<'de> Visitor<'de> for V {
            type Value = Option<Rec>;
            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a JSON value")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Option<Rec>, A::Error> {
                let mut out: Vec<(String, Cell)> = Vec::new();
                // a repeated key keeps its first place and takes the last value, as in a map;
                // found by a scan while the object is small, by an index once it is wide
                let mut index: Option<HashMap<String, usize>> = None;
                while let Some(k) = map.next_key::<String>()? {
                    let cell = if self.0.from_line {
                        raw_cell(map.next_value::<&RawValue>()?.get(), self.0.names_only)
                    } else {
                        raw_cell(map.next_value::<Box<RawValue>>()?.get(), self.0.names_only)
                    }
                    .map_err(serde::de::Error::custom)?;
                    if out.len() == 16 && index.is_none() {
                        index = Some(
                            out.iter()
                                .enumerate()
                                .map(|(i, e)| (e.0.clone(), i))
                                .collect(),
                        );
                    }
                    let at = match &index {
                        Some(m) => m.get(&k).copied(),
                        None => out.iter().position(|e| e.0 == k),
                    };
                    match at {
                        Some(i) => out[i].1 = cell,
                        None => {
                            if let Some(m) = &mut index {
                                m.insert(k.clone(), out.len());
                            }
                            out.push((k, cell));
                        }
                    }
                }
                Ok(Some(Rec::Obj(out)))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Option<Rec>, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(None)
            }
            fn visit_bool<E>(self, _: bool) -> std::result::Result<Option<Rec>, E> {
                Ok(None)
            }
            fn visit_i64<E>(self, _: i64) -> std::result::Result<Option<Rec>, E> {
                Ok(None)
            }
            fn visit_u64<E>(self, _: u64) -> std::result::Result<Option<Rec>, E> {
                Ok(None)
            }
            fn visit_f64<E>(self, _: f64) -> std::result::Result<Option<Rec>, E> {
                Ok(None)
            }
            fn visit_str<E>(self, _: &str) -> std::result::Result<Option<Rec>, E> {
                Ok(None)
            }
            fn visit_unit<E>(self) -> std::result::Result<Option<Rec>, E> {
                Ok(None)
            }
        }
        d.deserialize_any(V(self))
    }
}

/// Passes the bytes of a file through, hashing them, so that the second read can be compared
/// with the first: a file edited in place to the same size and time is noticed.
struct Tap<R> {
    inner: R,
    hash: Rc<RefCell<std::collections::hash_map::DefaultHasher>>,
}

impl<R: Read> Read for Tap<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hash.borrow_mut().write(&buf[..n]);
        Ok(n)
    }
}

/// Stops a read that goes on for more than [`MAX_RECORD`] bytes since `mark` was last set to
/// the bytes read so far: one element of a JSON array may not be larger than a record.
struct Capped<R> {
    inner: R,
    read: Rc<StdCell<u64>>,
    mark: Rc<StdCell<u64>>,
    tripped: Rc<StdCell<bool>>,
}

impl<R: Read> Read for Capped<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.read.set(self.read.get() + n as u64);
        if self.read.get() - self.mark.get() > (MAX_RECORD + SEPARATOR_SLACK) as u64 {
            self.tripped.set(true);
            return Err(std::io::Error::other("a record is too long"));
        }
        Ok(n)
    }
}

enum Event<'a> {
    Header(&'a [String]),
    Row(Pos, Rec),
}

fn data(message: impl Into<crate::Message>) -> Error {
    Error::Data(message.into())
}

/// A regular file's identity, to notice that it changed between the two passes.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
struct Stamp {
    len: u64,
    modified: Option<std::time::SystemTime>,
    #[cfg(unix)]
    inode: (u64, u64),
}

fn not_regular(path: &Path) -> Error {
    data(crate::Message::with_fix(
        format!(
            "{} is not a regular file: the file is read twice, so a pipe or a device cannot be imported; ",
            path.display()
        ),
        "write it to a file first",
    ))
}

fn stamp_of(meta: &std::fs::Metadata) -> Stamp {
    #[cfg(unix)]
    let inode = {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino())
    };
    Stamp {
        len: meta.len(),
        modified: meta.modified().ok(),
        #[cfg(unix)]
        inode,
    }
}

fn open(path: &Path) -> Result<(File, Stamp)> {
    // looked at before it is opened: opening a named pipe waits for a writer
    let before = std::fs::metadata(path)
        .map_err(|e| data(format!("cannot open {}: {e}", path.display())))?;
    if !before.is_file() {
        return Err(not_regular(path));
    }
    let file =
        File::open(path).map_err(|e| data(format!("cannot open {}: {e}", path.display())))?;
    let meta = file
        .metadata()
        .map_err(|e| data(format!("cannot read {}: {e}", path.display())))?;
    if !meta.is_file() {
        return Err(not_regular(path));
    }
    Ok((file, stamp_of(&meta)))
}

fn changed(path: &Path) -> Error {
    data(crate::Message::with_fix(
        format!(
            "{} changed while it was imported (its size, modification time, or content differs between the two passes): nothing was imported, ",
            path.display()
        ),
        "run it again when the file is complete",
    ))
}

struct CsvReader<R: BufRead> {
    r: R,
    line: u64,
    buf: Vec<u8>,
}

impl<R: BufRead> CsvReader<R> {
    /// The next record and the line of the file it starts on. A line break inside a quoted
    /// field is part of the field. A field with nothing in it, not quoted, is `None`.
    fn next(&mut self) -> Result<Option<(u64, Vec<Option<String>>)>> {
        loop {
            let start = self.line + 1;
            let mut fields: Vec<Option<String>> = Vec::new();
            let mut field: Vec<u8> = Vec::new();
            let mut quoted = false;
            let mut closed = false;
            let mut in_q = false;
            let mut any = false;
            let mut bytes = 0;
            loop {
                self.buf.clear();
                let n = self
                    .r
                    .by_ref()
                    .take(MAX_RECORD as u64 + 1)
                    .read_until(b'\n', &mut self.buf)
                    .map_err(|e| data(format!("line {}: cannot read: {e}", self.line + 1)))?;
                if n == 0 {
                    if in_q {
                        return Err(data(format!(
                            "line {start}: a quoted field is not closed before the end of the file"
                        )));
                    }
                    if !any {
                        return Ok(None);
                    }
                    break;
                }
                if n > MAX_RECORD {
                    return Err(data(format!(
                        "line {}: longer than {} MiB, the most a record may hold",
                        self.line + 1,
                        MAX_RECORD >> 20
                    )));
                }
                bytes += n;
                if bytes > MAX_RECORD {
                    return Err(data(format!(
                        "line {start}: a record longer than {} MiB, the most one may hold",
                        MAX_RECORD >> 20
                    )));
                }
                let first = self.line == 0;
                self.line += 1;
                let mut i = 0;
                if first && self.buf.starts_with(&[0xEF, 0xBB, 0xBF]) {
                    i = 3;
                }
                any = true;
                while i < self.buf.len() {
                    let c = self.buf[i];
                    if in_q {
                        if c == b'"' {
                            if self.buf.get(i + 1) == Some(&b'"') {
                                field.push(b'"');
                                i += 1;
                            } else {
                                in_q = false;
                                closed = true;
                            }
                        } else {
                            field.push(c);
                        }
                    } else if c == b',' {
                        fields.push(finish(start, &mut field, quoted)?);
                        quoted = false;
                        closed = false;
                    } else if c == b'\n'
                        || (c == b'\r' && matches!(self.buf.get(i + 1), None | Some(b'\n')))
                    {
                        // the end of the record
                    } else if closed {
                        return Err(data(format!(
                            "line {}: text after the closing quote of a field",
                            self.line
                        )));
                    } else if c == b'"' {
                        if field.is_empty() && !quoted {
                            in_q = true;
                            quoted = true;
                        } else {
                            return Err(data(crate::Message::with_fix(
                                format!("line {}: a quote inside an unquoted field: ", self.line),
                                "quote the whole field and double its quotes",
                            )));
                        }
                    } else {
                        field.push(c);
                    }
                    i += 1;
                }
                if !in_q {
                    break;
                }
            }
            fields.push(finish(start, &mut field, quoted)?);
            if fields.len() == 1 && fields[0].is_none() {
                continue; // a blank line
            }
            return Ok(Some((start, fields)));
        }
    }
}

fn finish(line: u64, field: &mut Vec<u8>, quoted: bool) -> Result<Option<String>> {
    let bytes = std::mem::take(field);
    if bytes.is_empty() && !quoted {
        return Ok(None);
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| data(format!("line {line}: the file is not UTF-8 text")))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scan {
    Names,
    Values,
    Documents,
}

/// Read the file once, calling `f` with the header (CSV only) and then every row. Returns the
/// identity of the file and a hash of the bytes read (only the header for CSV name discovery).
fn scan(
    input: Input<'_>,
    format: Format,
    mode: Scan,
    f: &mut dyn FnMut(Event<'_>) -> Result<()>,
) -> Result<(Stamp, u64)> {
    let path = input.name();
    let (file, stamp) = input.open()?;
    let probe = file
        .try_clone()
        .map_err(|e| data(format!("cannot read {}: {e}", path.display())))?;
    let hash = Rc::new(RefCell::new(
        std::collections::hash_map::DefaultHasher::new(),
    ));
    let reader = BufReader::with_capacity(
        1 << 16,
        Tap {
            inner: file,
            hash: hash.clone(),
        },
    );
    match format {
        Format::Csv => {
            let mut csv = CsvReader {
                r: reader,
                line: 0,
                buf: Vec::new(),
            };
            let (hline, head) = csv.next()?.ok_or_else(|| {
                data("the file is empty: a CSV file starts with a header of column names")
            })?;
            let header: Vec<String> = head.into_iter().map(Option::unwrap_or_default).collect();
            f(Event::Header(&header))?;
            if mode == Scan::Names {
                let digest = hash.borrow().finish();
                return Ok((stamp, digest));
            }
            while let Some((line, fields)) = csv.next()? {
                if fields.len() != header.len() {
                    return Err(data(format!(
                        "line {line}: {} fields, the header (line {hline}) has {}",
                        fields.len(),
                        header.len()
                    )));
                }
                f(Event::Row(
                    Pos {
                        n: line,
                        unit: "line",
                    },
                    Rec::Csv(fields),
                ))?;
            }
        }
        Format::JsonLines => {
            let mut reader = reader;
            let mut line = String::new();
            let mut n = 0u64;
            loop {
                line.clear();
                let read = reader
                    .by_ref()
                    .take(MAX_RECORD as u64 + 1)
                    .read_line(&mut line)
                    .map_err(|e| data(format!("line {}: cannot read: {e}", n + 1)))?;
                if read > MAX_RECORD {
                    return Err(data(format!(
                        "line {}: longer than {} MiB, the most a record may hold",
                        n + 1,
                        MAX_RECORD >> 20
                    )));
                }
                if read == 0 {
                    break;
                }
                n += 1;
                let text = if n == 1 {
                    line.trim_start_matches('\u{feff}')
                } else {
                    &line
                };
                if text.trim().is_empty() {
                    continue;
                }
                let pos = Pos { n, unit: "line" };
                let rec = if mode == Scan::Documents {
                    // read once by serde_json, which says what is wrong with the text, then
                    // written out with the numbers as they stand
                    match serde_json::from_str::<serde::de::IgnoredAny>(text) {
                        Ok(_) if text.trim_start().starts_with('{') => canonical(text)
                            .map(|d| Some(Rec::Doc(d)))
                            .map_err(<serde_json::Error as serde::de::Error>::custom),
                        Ok(_) => Ok(None),
                        Err(e) => Err(e),
                    }
                } else {
                    let mut de = serde_json::Deserializer::from_str(text);
                    Ordered {
                        from_line: true,
                        names_only: mode == Scan::Names,
                    }
                    .deserialize(&mut de)
                    .and_then(|row| de.end().map(|()| row))
                };
                match rec {
                    Ok(Some(rec)) => f(Event::Row(pos, rec))?,
                    Ok(None) => return Err(data(format!("{pos}: a row is one JSON object"))),
                    Err(e) => {
                        return Err(data(format!("{pos}: not valid JSON: {}", json_message(&e))));
                    }
                }
            }
        }
        Format::JsonArray => {
            use serde::de::{Deserializer as _, Error as _, SeqAccess, Visitor};
            struct Rows<'a, 'b> {
                f: &'a mut dyn FnMut(Event<'_>) -> Result<()>,
                failed: &'b mut Option<Error>,
                mode: Scan,
                read: Rc<StdCell<u64>>,
                mark: Rc<StdCell<u64>>,
                tripped: Rc<StdCell<bool>>,
            }
            impl<'de> Visitor<'de> for Rows<'_, '_> {
                type Value = ();
                fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    out.write_str("an array of JSON objects")
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<(), A::Error> {
                    let mut n = 0u64;
                    loop {
                        // each element may hold a record's worth of bytes, counted as it is read
                        self.mark.set(self.read.get());
                        let next = if self.mode == Scan::Documents {
                            seq.next_element::<Box<serde_json::value::RawValue>>()
                                .and_then(|v| match v {
                                    None => Ok(None),
                                    Some(raw) if raw.get().trim_start().starts_with('{') => {
                                        canonical(raw.get())
                                            .map(|d| Some(Some(Rec::Doc(d))))
                                            .map_err(A::Error::custom)
                                    }
                                    Some(_) => Ok(Some(None)),
                                })
                        } else {
                            seq.next_element_seed(Ordered {
                                from_line: false,
                                names_only: self.mode == Scan::Names,
                            })
                        };
                        let rec = match next {
                            Ok(Some(rec)) => rec,
                            Ok(None) => break,
                            Err(e) => {
                                if self.tripped.get() {
                                    *self.failed = Some(data(format!(
                                        "element {}: longer than {} MiB, the most a record may hold",
                                        n + 1,
                                        MAX_RECORD >> 20
                                    )));
                                }
                                return Err(e);
                            }
                        };
                        n += 1;
                        let pos = Pos { n, unit: "element" };
                        let step = match rec {
                            Some(rec) => (self.f)(Event::Row(pos, rec)),
                            None => Err(data(format!("{pos}: a row is one JSON object"))),
                        };
                        if let Err(e) = step {
                            *self.failed = Some(e);
                            return Err(A::Error::custom("stopped"));
                        }
                    }
                    Ok(())
                }
            }
            // a byte order mark is not JSON: skipped, as for the two other formats
            let mut reader = reader;
            if reader
                .fill_buf()
                .is_ok_and(|b| b.starts_with(&[0xEF, 0xBB, 0xBF]))
            {
                reader.consume(3);
            }
            let mut failed = None;
            let (read, mark, tripped) = (
                Rc::new(StdCell::new(0u64)),
                Rc::new(StdCell::new(0u64)),
                Rc::new(StdCell::new(false)),
            );
            let mut de = serde_json::Deserializer::from_reader(Capped {
                inner: reader,
                read: read.clone(),
                mark: mark.clone(),
                tripped: tripped.clone(),
            });
            let out = de.deserialize_seq(Rows {
                f,
                failed: &mut failed,
                mode,
                read,
                mark,
                tripped,
            });
            if let Some(e) = failed {
                return Err(e);
            }
            out.and_then(|()| de.end()).map_err(|e| {
                data(format!(
                    "not a JSON array of objects (line {}, column {}): {}",
                    e.line(),
                    e.column(),
                    json_message(&e)
                ))
            })?;
        }
    }
    // the same handle again: a file edited in place while it was read
    let end = probe
        .metadata()
        .map_err(|e| data(format!("cannot read {}: {e}", path.display())))?;
    if stamp_of(&end) != stamp {
        return Err(changed(path));
    }
    let digest = hash.borrow().finish();
    Ok((stamp, digest))
}

// ---------------------------------------------------------------------------------------------
// names

fn ident_ok(s: &str) -> bool {
    let mut c = s.chars();
    c.next()
        .is_some_and(|f| f.is_ascii_alphabetic() || f == '_')
        && c.all(|x| x.is_ascii_alphanumeric() || x == '_')
}

fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn need_ident(what: &str, s: &str) -> Result<()> {
    if ident_ok(s) {
        Ok(())
    } else {
        Err(Error::Misuse(crate::Message::with_fix(
            format!(
                "{what} `{s}` is not a name that a table can be made with (letters, digits, and _, not starting with a digit): "
            ),
            "rename it, in the data or in the call",
        )))
    }
}

// ---------------------------------------------------------------------------------------------
// the import

struct Col {
    name: String,
    decl: String,
    pk: i64,
    /// The DEFAULT of the column as SQL text, `None` for none.
    dflt: Option<String>,
}

fn table_columns<H: Host>(h: &H, table: &str) -> Result<Vec<Col>> {
    let rows = h.query(
        "SELECT name, type, pk, dflt_value FROM temp.pragma_table_info(?1, 'main')",
        &[Value::Text(table.to_owned())],
    )?;
    Ok(rows
        .to_values()
        .into_iter()
        .map(|r| {
            let s = |v: &Value| {
                if let Value::Text(t) = v {
                    t.clone()
                } else {
                    String::new()
                }
            };
            Col {
                name: s(&r[0]),
                decl: s(&r[1]),
                pk: if let Value::Integer(i) = r[2] { i } else { 0 },
                dflt: if let Value::Text(t) = &r[3] {
                    Some(t.clone())
                } else {
                    None
                },
            }
        })
        .collect())
}

/// The columns of `table` that have a vector index, from the record of the schema commands, each with the type of its vectors.
fn vector_columns<H: Host>(h: &H, table: &str) -> Result<Vec<(String, VectorType)>> {
    if find_table(h, RECORD_TABLE)?.is_none() {
        return Ok(Vec::new());
    }
    let rows = h.query(
        &format!(
            "SELECT columns, name FROM main.{RECORD_TABLE} WHERE kind = 'VECTOR' AND type = 'table' AND lower(tbl) = lower(?1)"
        ),
        &[Value::Text(table.to_owned())],
    )?;
    let mut found = Vec::new();
    for r in rows.to_values() {
        let (Value::Text(columns), Value::Text(name)) = (&r[0], &r[1]) else {
            continue;
        };
        let t = h.vector_type(&humemdb_cypher::vector_index_name(name))?;
        let columns = serde_json::from_str::<Vec<String>>(columns).unwrap_or_default();
        found.extend(columns.into_iter().map(|c| (c, t)));
    }
    Ok(found)
}

/// The table of that name: `None` when there is none. A table that differs only in case is an
/// error, since SQLite would call it the same table and Cypher would not.
fn find_table<H: Host>(h: &H, name: &str) -> Result<Option<()>> {
    let rows = h.query(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND lower(name) = lower(?1)",
        &[Value::Text(name.to_owned())],
    )?;
    match rows.to_values().first().map(|r| &r[0]) {
        None => Ok(None),
        Some(Value::Text(t)) if t == name => Ok(Some(())),
        Some(Value::Text(t)) => Err(Error::Misuse(crate::Message::with_fix(
            format!("the table `{t}` exists and differs from `{name}` only in case: "),
            format!("use `{t}`, or drop it"),
        ))),
        Some(_) => Ok(None),
    }
}

fn too_wide() -> Error {
    data(format!(
        "there are more than {MAX_COLUMNS} different columns (keys), the most a table can have"
    ))
}

/// What pass one learned about the file.
struct Shape {
    columns: Vec<String>,
    types: Vec<Option<Ty>>,
    /// For a JSON file, whether some object lacks the column's key. Such a column is bound with a
    /// flag per row that says "no key", since NULL (`null`) is a value of its own.
    sparse: Vec<bool>,
    rows: u64,
    /// The hash of every byte of the file, to compare with the second read; `None` when the
    /// first read did not go through the whole file.
    digest: Option<u64>,
}

fn pass_one<H: Host>(
    h: &H,
    input: Input<'_>,
    format: Format,
    exists: bool,
) -> Result<(Shape, Stamp)> {
    let mut shape = Shape {
        columns: Vec::new(),
        types: Vec::new(),
        sparse: Vec::new(),
        rows: 0,
        digest: None,
    };
    let mut index: HashMap<String, usize> = HashMap::new();
    // the objects that have each column's key, to tell a column that every object has
    let mut seen: Vec<u64> = Vec::new();
    let mode = if exists { Scan::Names } else { Scan::Values };
    let (stamp, digest) = scan(input, format, mode, &mut |ev| {
        // this pass runs no SQL, so a Ctrl-C is looked for here, every few thousand rows
        if shape.rows.is_multiple_of(2048) {
            h.poll()?;
        }
        match ev {
            Event::Header(h) => {
                for name in h {
                    if name.is_empty() || index.insert(name.clone(), shape.columns.len()).is_some()
                    {
                        return Err(data(format!(
                            "the header has {} column name `{name}`: every column needs its own name",
                            if name.is_empty() {
                                "an empty"
                            } else {
                                "a repeated"
                            }
                        )));
                    }
                    shape.columns.push(name.clone());
                    shape.types.push(None);
                    seen.push(0);
                }
                if shape.columns.len() > MAX_COLUMNS {
                    return Err(too_wide());
                }
            }
            Event::Row(_, Rec::Csv(fields)) => {
                shape.rows += 1;
                for (i, f) in fields.into_iter().enumerate() {
                    let ty = f.map(Cell::Csv).as_ref().and_then(kind_of);
                    shape.types[i] = Ty::merge(shape.types[i], ty);
                }
            }
            Event::Row(_, Rec::Doc(_)) => unreachable!("documents are not scanned in pass one"),
            Event::Row(_, Rec::Obj(o)) => {
                shape.rows += 1;
                for (k, v) in o {
                    let i = *index.entry(k).or_insert_with_key(|name| {
                        shape.columns.push(name.clone());
                        shape.types.push(None);
                        seen.push(0);
                        shape.columns.len() - 1
                    });
                    seen[i] += 1;
                    if !exists {
                        shape.types[i] = Ty::merge(shape.types[i], kind_of(&v));
                    }
                }
                if shape.columns.len() > MAX_COLUMNS {
                    return Err(too_wide());
                }
            }
        }
        Ok(())
    })?;
    shape.digest = (!(exists && format == Format::Csv)).then_some(digest);
    // a CSV row has every field (an empty one is NULL); a JSON object may leave a key out
    shape.sparse = seen
        .iter()
        .map(|&n| format != Format::Csv && n < shape.rows)
        .collect();
    Ok((shape, stamp))
}

/// The columns of a row source, as pass one would report those of a file.
fn shape_of(columns: &[(String, ColumnType)], documents: bool) -> Result<Shape> {
    // the keys of a document are no columns of a table, so they have no limit
    if !documents && columns.len() > MAX_COLUMNS {
        return Err(too_wide());
    }
    let mut seen = std::collections::HashSet::new();
    for (name, _) in columns {
        if name.is_empty() || !seen.insert(name.as_str()) {
            return Err(data(format!(
                "the data has {} column name `{name}`: every column needs its own name",
                if name.is_empty() {
                    "an empty"
                } else {
                    "a repeated"
                }
            )));
        }
    }
    Ok(Shape {
        columns: columns.iter().map(|(n, _)| n.clone()).collect(),
        types: columns
            .iter()
            .map(|(_, t)| match t {
                ColumnType::Null => None,
                ColumnType::Boolean => Some(Ty::Bool),
                ColumnType::Integer => Some(Ty::Int),
                ColumnType::Float | ColumnType::Float32 => Some(Ty::Float),
                ColumnType::Text => Some(Ty::Text),
                ColumnType::Bytes | ColumnType::Vector => Some(Ty::Blob),
                ColumnType::Date => Some(Ty::Date),
                ColumnType::DateTime => Some(Ty::DateTime),
                ColumnType::LocalDateTime => Some(Ty::LocalDateTime),
            })
            .collect(),
        sparse: vec![false; columns.len()],
        rows: 0,
        digest: None,
    })
}

/// A value of a row source as the cell that the import coerces.
fn cell_of(v: Value) -> Result<Cell> {
    Ok(match v {
        Value::Null => Cell::Null,
        Value::Boolean(b) => Cell::Bool(b),
        Value::Integer(i) => Cell::Int(i),
        Value::Real(f) => Cell::Float(f, String::new()),
        Value::Text(s) | Value::Date(s) | Value::DateTime(s) => Cell::Text(s),
        Value::Blob(b) => Cell::Blob(b),
        _ => return Err(data("a row source gives no list or map")),
    })
}

/// One row of a row source as a JSON document, its keys in alphabetical order, as a document
/// from a file has them.
fn document(columns: &[(String, ColumnType)], row: Vec<Value>) -> Result<String> {
    use serde_json::Value as J;
    let finite = |name: &str, f: f64| {
        serde_json::Number::from_f64(f)
            .map(J::Number)
            .ok_or_else(|| {
                data(format!(
                    "column {name}: {f} is not a number that JSON can hold"
                ))
            })
    };
    let mut doc = std::collections::BTreeMap::new();
    for ((name, ty), v) in columns.iter().zip(row) {
        let v = match v {
            Value::Real(f) if *ty == ColumnType::Float32 => finite(name, shortest(f as f32))?,
            Value::Real(f) => finite(name, f)?,
            Value::Blob(b) if *ty == ColumnType::Vector => J::Array(
                form::decode(&b)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|x| finite(name, shortest(x)))
                    .collect::<Result<_>>()?,
            ),
            Value::Blob(_) => {
                return Err(data(format!("column {name}: a document cannot hold bytes")));
            }
            v => v.to_json(),
        };
        doc.insert(name.as_str(), v);
    }
    serde_json::to_string(&doc).map_err(|e| data(e.to_string()))
}

fn sql_type(t: Option<Ty>) -> &'static str {
    match t {
        Some(Ty::Int | Ty::BigInt) => "INTEGER",
        Some(Ty::Float) => "REAL",
        Some(Ty::Bool) => "BOOLEAN",
        Some(Ty::Blob) => "BLOB",
        // a date or datetime is stored as text in its standard form (docs/dates.md)
        _ => "TEXT",
    }
}

fn cypher_type(t: Option<Ty>) -> &'static str {
    match t {
        Some(Ty::Int | Ty::BigInt) => "INT64",
        Some(Ty::Float) => "DOUBLE",
        Some(Ty::Bool) => "BOOL",
        Some(Ty::Blob) => "BLOB",
        Some(Ty::Date) => "DATE",
        Some(Ty::DateTime) => "TIMESTAMPTZ",
        Some(Ty::LocalDateTime) => "TIMESTAMP",
        _ => "STRING",
    }
}

fn column_error(table: &str, name: &str, columns: &[String], input: &str) -> Error {
    Error::Misuse(crate::Message::with_fix(
        format!("the table {table} has no column {name}: "),
        format!(
            "add it with ALTER TABLE {} ADD COLUMN {} <type>, or leave the column out of the {input} (the {input} has {})",
            quote(table),
            quote(name),
            columns.join(", ")
        ),
    ))
}

fn show(v: &Value) -> String {
    match v {
        Value::Text(s) => format!("'{s}'"),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => f.to_string(),
        Value::Blob(b) if std::str::from_utf8(b).is_ok() => {
            format!("b'{}'", String::from_utf8_lossy(b))
        }
        other => format!("{other:?}"),
    }
}

fn body<H: Host>(h: &H, mut source: Source<'_>, o: &ImportOptions) -> Result<Imported> {
    // the format of a file, and what messages call the input and the call that reads it
    let (format, input, call) = match &source {
        Source::File(path, _) => {
            let format = match o.format {
                Some(f) => f,
                None => Format::from_path(path.name())?,
            };
            (Some(format), "file", "import_file(path")
        }
        Source::Rows(_) => (None, "data", "import_arrow(data"),
    };
    let (name, documents) = match &o.kind {
        Kind::Table { name, .. } => (name.as_str(), false),
        Kind::Documents { name } => (name.as_str(), true),
        Kind::Node { label, .. } => (label.as_str(), false),
        Kind::Relationship { name, .. } => (name.as_str(), false),
    };
    if documents && format == Some(Format::Csv) {
        return Err(Error::Misuse(crate::Message::with_fix(
            "documents are JSON objects: ",
            "use a JSON Lines or a JSON array file, or import the CSV as a table",
        )));
    }
    // a relationship type that joins several pairs has one table for each: the ends pick it
    let mut pair = None;
    let relationship_type = name;
    let name = match &o.kind {
        // before a table of the name: one made in SQL after the type does not take its rows
        Kind::Relationship { source, target, .. } => {
            pair = pair_table(h, name, source.as_deref(), target.as_deref(), call)?;
            pair.as_deref().unwrap_or(name)
        }
        _ => name,
    };
    let exists = find_table(h, name)?.is_some();
    // pass one: the names and types of the columns (a CSV file into a table that exists needs
    // only its header: the table says the types)
    let doc_shape = || Shape {
        columns: vec!["doc".to_owned()],
        types: vec![Some(Ty::Text)],
        sparse: vec![false],
        rows: 0,
        digest: None,
    };
    let (shape, stamp) = match (&source, format) {
        (Source::File(path, _), Some(format)) => {
            let (shape, stamp) = if documents {
                (doc_shape(), path.open()?.1)
            } else {
                pass_one(h, *path, format, exists)?
            };
            if shape.columns.is_empty() {
                return Err(data(format!(
                    "{} has no rows to take column names from",
                    path.name().display()
                )));
            }
            (shape, Some(stamp))
        }
        (Source::Rows(rows), _) => {
            let columns = rows.columns();
            if columns.is_empty() {
                return Err(data("the data has no columns"));
            }
            // refused before anything is made
            let shape = shape_of(columns, documents)?;
            if documents {
                if let Some((name, _)) = columns.iter().find(|c| c.1 == ColumnType::Bytes) {
                    return Err(data(format!("column {name}: a document cannot hold bytes")));
                }
                (doc_shape(), None)
            } else {
                (shape, None)
            }
        }
        (Source::File(..), None) => unreachable!("a file has a format"),
    };

    if let Kind::Relationship {
        source,
        target,
        source_key,
        target_key,
        ..
    } = &o.kind
    {
        for (what, col) in [("source", source_key), ("target", target_key)] {
            if !shape.columns.contains(col) {
                return Err(Error::Misuse(crate::Message::with_fix(
                    format!(
                        "the {input} has no column {col} for the {what} of {name}; its columns are {}: ",
                        shape.columns.join(", ")
                    ),
                    format!(
                        "name the columns of the two ends, as in {call}, relationship='{name}', source='{}', target='{}', source_key='{}', target_key='{}')",
                        source.as_deref().unwrap_or("<label>"),
                        target.as_deref().unwrap_or("<label>"),
                        shape.columns.first().map_or("<column>", String::as_str),
                        shape.columns.get(1).map_or("<column>", String::as_str)
                    ),
                )));
            }
        }
    }
    let mut statement = None;
    if !exists {
        statement = Some(create(h, o, name, &shape, input, call)?);
    }
    let table_cols = table_columns(h, name)?;
    if table_cols.is_empty() {
        return Err(Error::Misuse(
            format!("{name} is not a table that rows can be inserted into").into(),
        ));
    }

    if exists && let Kind::Table { key: Some(k), .. } | Kind::Node { key: Some(k), .. } = &o.kind {
        let pk: Vec<&str> = table_cols
            .iter()
            .filter(|c| c.pk > 0)
            .map(|c| c.name.as_str())
            .collect();
        if !pk.is_empty() && !pk.contains(&k.as_str()) {
            return Err(Error::Misuse(crate::Message::with_fix(
                format!(
                    "key={k} is not the key of {name}, which is {}: ",
                    pk.join(", ")
                ),
                "leave key= out, or name it",
            )));
        }
    }

    // which table column each file column goes to
    let (src_col, dst_col) = match &o.kind {
        Kind::Relationship {
            source_key,
            target_key,
            ..
        } => {
            for c in ["src", "dst"] {
                if !table_cols.iter().any(|t| t.name == c) {
                    return Err(Error::Misuse(crate::Message::with_fix(
                        format!("the relationship table {name} has no column {c}: "),
                        "a relationship table has the columns src and dst, as CREATE REL TABLE makes them",
                    )));
                }
            }
            if source_key == target_key {
                return Err(Error::Misuse(crate::Message::with_fix(
                    format!("source_key and target_key are both {source_key}: "),
                    format!("name the two columns that hold the ends of {name}"),
                )));
            }
            if exists {
                let fks = h.query(
                    "SELECT \"table\", \"from\" FROM temp.pragma_foreign_key_list(?1, 'main')",
                    &[Value::Text(name.to_owned())],
                )?;
                let found = fks.to_values();
                let ends = found
                    .iter()
                    .filter(|r| matches!(&r[1], Value::Text(f) if f == "src" || f == "dst"))
                    .count();
                if ends < 2 {
                    return Err(Error::Misuse(crate::Message::with_fix(
                        format!(
                            "{name} has no foreign keys on src and dst to node tables, so a graph would not see its rows: "
                        ),
                        "declare it with CREATE REL TABLE",
                    )));
                }
                for fk in found {
                    let (Value::Text(to), Value::Text(from)) = (&fk[0], &fk[1]) else {
                        continue;
                    };
                    let (what, given) = match (from.as_str(), &o.kind) {
                        ("src", Kind::Relationship { source, .. }) => ("source", source),
                        ("dst", Kind::Relationship { target, .. }) => ("target", target),
                        _ => continue,
                    };
                    if given.as_ref().is_some_and(|g| g != to) {
                        return Err(Error::Misuse(crate::Message::with_fix(
                            format!(
                                "the {what} of {name} is {to}, not {}: ",
                                given.as_deref().unwrap_or_default()
                            ),
                            format!("leave out {what}= or name {to}"),
                        )));
                    }
                }
            }
            (Some(source_key.as_str()), Some(target_key.as_str()))
        }
        _ => (None, None),
    };
    let mut dest: Vec<String> = Vec::new();
    for c in &shape.columns {
        let d = if Some(c.as_str()) == src_col {
            "src"
        } else if Some(c.as_str()) == dst_col {
            "dst"
        } else {
            c.as_str()
        };
        if !table_cols.iter().any(|t| t.name == d) {
            // `ALTER TABLE` of the type's name would change a table that SQL made under it
            if pair.is_some() && find_table(h, relationship_type)?.is_some() {
                return Err(Error::Misuse(crate::Message::with_fix(
                    format!("the relationship type {relationship_type} has no property {d}: "),
                    format!(
                        "a table made in SQL is also named {relationship_type}: rename it, then add the property with ALTER TABLE {relationship_type} ADD {d} <type>, or leave the column out of the {input}"
                    ),
                )));
            }
            // the table of a pair is changed by the name of its type
            let changed = if pair.is_some() {
                relationship_type
            } else {
                name
            };
            return Err(column_error(changed, d, &shape.columns, input));
        }
        if dest.iter().any(|x| x == d) {
            return Err(Error::Misuse(
                format!("two columns of the {input} go to the column {d} of {name}").into(),
            ));
        }
        dest.push(d.to_owned());
    }
    // the columns of the file that are the key of the table
    let key_at: Vec<usize> = dest
        .iter()
        .enumerate()
        .filter(|(_, d)| table_cols.iter().any(|t| &t.name == *d && t.pk > 0))
        .map(|(i, _)| i)
        .collect();
    let indexed = vector_columns(h, name)?;
    let wants: Vec<Want> = dest
        .iter()
        .map(|d| {
            let c = table_cols
                .iter()
                .find(|t| &t.name == d)
                .expect("checked above");
            let indexed = indexed.iter().find(|(i, _)| i.eq_ignore_ascii_case(d));
            match (want_of(&c.decl), indexed) {
                // a column with no declared type too, as far as it has the index (#977)
                (Want::Blob | Want::Any, Some((_, t))) => Want::Vector(*t),
                (w, _) => w,
            }
        })
        .collect();
    // bytes and vectors, which only a row source gives, go into a BLOB column or one with no
    // declared type: in a JSON or a date column they would be stored with no error
    let takes_bytes: Vec<bool> = dest
        .iter()
        .map(|d| {
            table_cols.iter().any(|t| {
                let decl = t.decl.to_ascii_uppercase();
                &t.name == d && (decl.is_empty() || decl == "ANY" || bytes_decl(&decl))
            })
        })
        .collect();

    // The columns that some object of a JSON file lacks (a key column that is lacking is an error
    // of its row). Each takes a flag after the values, 1 for "this object has no such key":
    // a new row then gets the column's DEFAULT, which a bound NULL would skip, and `replace`
    // leaves the stored value as it is.
    let flagged: Vec<usize> = (0..dest.len())
        .filter(|i| shape.sparse[*i] && !key_at.contains(i))
        .collect();
    let flag = |i: usize| {
        flagged
            .iter()
            .position(|f| *f == i)
            .map(|p| dest.len() + 1 + p)
    };
    let marks: Vec<String> = wants
        .iter()
        .enumerate()
        .map(|(i, w)| {
            // the text that reaches a BLOB column is the JSON of a vector; bytes go as they are
            let p = i + 1;
            let given = match w {
                // converted from the type that they come in, and left as they are where they have the column's
                Want::Vector(
                    t @ (VectorType::Float16 | VectorType::Sq8 | VectorType::Sq4 | VectorType::Sq2),
                ) => format!("{}(?{p})", t.function()),
                // bytes are stored as they are: the column checks their type
                Want::Blob | Want::Vector(_) => {
                    let make = match w {
                        Want::Vector(t) => t.function(),
                        _ => "vector_from_json",
                    };
                    format!("CASE typeof(?{p}) WHEN 'text' THEN {make}(?{p}) ELSE ?{p} END")
                }
                _ => format!("?{p}"),
            };
            match flag(i) {
                Some(f) => {
                    let default = table_cols
                        .iter()
                        .find(|t| t.name == dest[i])
                        .and_then(|t| t.dflt.as_deref())
                        .map_or_else(|| "NULL".to_owned(), |d| format!("({d})"));
                    format!("CASE WHEN ?{f} THEN {default} ELSE {given} END")
                }
                None => given,
            }
        })
        .collect();
    let cols: Vec<String> = dest.iter().map(|d| quote(d)).collect();
    // OR ABORT: a conflict clause of the table (ON CONFLICT ROLLBACK) cannot end the caller's
    // transaction. main: a temp table of the same name is not the table that was looked at.
    let mut sql = format!(
        "INSERT OR ABORT INTO main.{}({}) VALUES ({})",
        quote(name),
        cols.join(", "),
        marks.join(", ")
    );
    if o.on_conflict == OnConflict::Ignore {
        // only a duplicate key is skipped: a row that breaks another rule still fails
        sql.push_str(" ON CONFLICT DO NOTHING");
    }
    if o.on_conflict == OnConflict::Replace {
        let mut keys: Vec<&Col> = table_cols.iter().filter(|c| c.pk > 0).collect();
        keys.sort_by_key(|c| c.pk);
        if keys.is_empty() {
            return Err(Error::Misuse(format!(
                "on_conflict='replace' needs a key to find the row: the table {name} has no primary key"
            ).into()));
        }
        if let Some(k) = keys.iter().find(|k| !dest.contains(&k.name)) {
            return Err(Error::Misuse(format!(
                "on_conflict='replace' finds the row by its key: the {input} needs the column {} of {name}",
                k.name
            ).into()));
        }
        let key_names: Vec<String> = keys.iter().map(|c| quote(&c.name)).collect();
        let sets: Vec<String> = dest
            .iter()
            .enumerate()
            .filter(|(_, d)| !keys.iter().any(|k| &k.name == *d))
            .map(|(i, d)| match flag(i) {
                // an object without the key leaves the stored value alone; `null` writes NULL
                Some(f) => format!(
                    "{q} = CASE WHEN ?{f} THEN {q} ELSE excluded.{q} END",
                    q = quote(d)
                ),
                None => format!("{} = excluded.{}", quote(d), quote(d)),
            })
            .collect();
        sql.push_str(&format!(" ON CONFLICT({}) ", key_names.join(", ")));
        if sets.is_empty() {
            sql.push_str("DO NOTHING");
        } else {
            sql.push_str(&format!("DO UPDATE SET {}", sets.join(", ")));
        }
    }

    // pass two: the rows
    let index: HashMap<&str, usize> = shape
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.as_str(), i))
        .collect();
    let mut chunk: Vec<Vec<Value>> = Vec::new();
    let mut at: Vec<Pos> = Vec::new();
    let mut bytes = 0usize;
    let (mut rows, mut changed) = (0u64, 0u64);
    let mut flush =
        |chunk: &mut Vec<Vec<Value>>, at: &mut Vec<Pos>, bytes: &mut usize| -> Result<()> {
            if chunk.is_empty() {
                return Ok(());
            }
            h.begin_call()?;
            match h.many(&sql, chunk) {
                Ok(n) => {
                    h.end_call(true)?;
                    changed += n;
                }
                Err(first) => {
                    h.end_call(false)?;
                    if matches!(first.code(), "interrupted" | "timeout") {
                        return Err(first);
                    }
                    // the rows one by one, to find the line (when SQLite ended the transaction
                    // itself, a trigger's RAISE(ROLLBACK), the first error is the one to give)
                    if h.begin_call().is_err() {
                        return Err(first);
                    }
                    for (row, pos) in chunk.iter().zip(at.iter()) {
                        if let Err(e) = h.many(&sql, std::slice::from_ref(row)) {
                            h.end_call(false)?;
                            if matches!(e.code(), "interrupted" | "timeout") {
                                return Err(e);
                            }
                            return Err(row_error(h, o, name, &dest, *pos, row, e));
                        }
                    }
                    h.end_call(false)?;
                    return Err(first);
                }
            }
            chunk.clear();
            at.clear();
            *bytes = 0;
            Ok(())
        };
    let coerced = |pos: Pos, i: usize, cell: Cell| {
        match cell {
            Cell::Blob(_) if !takes_bytes[i] => {
                Err("bytes and vectors go into a BLOB column".to_owned())
            }
            cell => coerce(cell, wants[i]),
        }
        .map_err(|m| {
            let at = format!("{pos}: column {}: ", shape.columns[i]);
            data(match m.strip_suffix(VECTOR_CELL_FIX) {
                Some(why) => crate::Message::with_fix(at + why, VECTOR_CELL_FIX),
                None => (at + &m).into(),
            })
        })
    };
    // `lacking` marks the columns that an object of a file has no key for
    let mut push = |pos: Pos, mut row: Vec<Value>, lacking: &[bool]| -> Result<()> {
        for v in &row {
            bytes += 16
                + match v {
                    Value::Text(s) => s.len(),
                    Value::Blob(b) => b.len(),
                    _ => 0,
                };
        }
        // SQLite stores a NaN, which Arrow data can carry, as NULL
        let empty = |v: &Value| *v == Value::Null || matches!(v, Value::Real(f) if f.is_nan());
        if let Some(i) = key_at.iter().find(|i| empty(&row[**i])) {
            return Err(data(format!(
                "{pos}: column {}: {}",
                shape.columns[*i],
                if lacking.get(*i) == Some(&true) {
                    "the object has no such key, and a key is needed"
                } else {
                    "a key cannot be empty"
                }
            )));
        }
        row.extend(
            flagged
                .iter()
                .map(|i| Value::Integer(i64::from(lacking.get(*i) == Some(&true)))),
        );
        chunk.push(row);
        at.push(pos);
        rows += 1;
        if chunk.len() >= CHUNK_ROWS || bytes >= CHUNK_BYTES {
            flush(&mut chunk, &mut at, &mut bytes)?;
        }
        Ok(())
    };
    match &mut source {
        Source::File(path, between) => {
            let input = *path;
            let path = input.name();
            let format = format.expect("a file has a format");
            between();
            let (_, stamp_before) = input.open()?;
            if Some(stamp_before) != stamp {
                return Err(changed_error(path));
            }
            let mode = if documents {
                Scan::Documents
            } else {
                Scan::Values
            };
            let (stamp_after, digest_after) = scan(input, format, mode, &mut |ev| {
                let (pos, rec) = match ev {
                    // the file was replaced between the passes
                    Event::Header(h) if h != shape.columns.as_slice() => {
                        return Err(changed_error(path));
                    }
                    Event::Header(_) => return Ok(()),
                    Event::Row(pos, rec) => (pos, rec),
                };
                let mut cells: Vec<Cell> = vec![Cell::Missing; shape.columns.len()];
                if documents {
                    let Rec::Doc(doc) = rec else {
                        unreachable!("documents come from JSON")
                    };
                    cells[0] = Cell::Text(doc);
                } else {
                    match rec {
                        Rec::Csv(fields) => {
                            if fields.len() != cells.len() {
                                return Err(changed_error(path));
                            }
                            for (i, f) in fields.into_iter().enumerate() {
                                cells[i] = f.map_or(Cell::Null, Cell::Csv);
                            }
                        }
                        Rec::Obj(obj) => {
                            for (k, v) in obj {
                                let i =
                                    *index.get(k.as_str()).ok_or_else(|| changed_error(path))?;
                                cells[i] = v;
                            }
                        }
                        Rec::Doc(_) => unreachable!("documents are handled above"),
                    }
                }
                let lacking: Vec<bool> = cells.iter().map(|c| matches!(c, Cell::Missing)).collect();
                let mut row = Vec::with_capacity(cells.len() + flagged.len());
                for (i, cell) in cells.into_iter().enumerate() {
                    row.push(coerced(pos, i, cell)?);
                }
                push(pos, row, &lacking)
            })?;
            if Some(stamp_after) != stamp || shape.digest.is_some_and(|d| d != digest_after) {
                // the rows that wait in a chunk are not written
                return Err(changed_error(path));
            }
        }
        Source::Rows(rows) => {
            let columns = rows.columns().to_vec();
            let mut n = 0u64;
            while let Some(row) = rows.next_row()? {
                // a Ctrl-C that came while the source made rows, with no statement running
                if n.is_multiple_of(2048) {
                    h.poll()?;
                }
                n += 1;
                if row.len() != columns.len() {
                    return Err(data(format!("row {n}: a row has a value for each column")));
                }
                let pos = Pos { n, unit: "row" };
                let row = if documents {
                    let doc = document(&columns, row).map_err(|e| match e {
                        Error::Data(m) => data(format!("row {n}: {m}")),
                        e => e,
                    })?;
                    vec![coerced(pos, 0, Cell::Text(doc))?]
                } else {
                    // each value is coerced where it is, with no other list per row
                    let mut row = row;
                    for (i, v) in row.iter_mut().enumerate() {
                        let mut cell = cell_of(std::mem::replace(v, Value::Null))?;
                        let ty = columns[i].1;
                        if wants[i] == Want::Text
                            && let Cell::Float(f, raw) = &mut cell
                        {
                            // SQLite stores a NaN as NULL in a number column: the same here
                            if f.is_nan() {
                                cell = Cell::Null;
                            } else if ty == ColumnType::Float32 {
                                *raw = format!("{:?}", *f as f32);
                            }
                        }
                        // a date is no text that someone means as bytes
                        if matches!(wants[i], Want::Blob | Want::Vector(_))
                            && matches!(
                                ty,
                                ColumnType::Date | ColumnType::DateTime | ColumnType::LocalDateTime
                            )
                            && cell != Cell::Null
                        {
                            return Err(data(format!(
                                "{pos}: column {}: a date or timestamp does not go into a BLOB column",
                                shape.columns[i]
                            )));
                        }
                        *v = coerced(pos, i, cell)?;
                    }
                    row
                };
                push(pos, row, &[])?;
            }
        }
    }
    flush(&mut chunk, &mut at, &mut bytes)?;
    let _ = shape.rows;
    let columns = dest
        .iter()
        .map(|d| {
            let c = table_cols
                .iter()
                .find(|t| &t.name == d)
                .expect("checked above");
            (c.name.clone(), c.decl.clone())
        })
        .collect();
    Ok(Imported {
        name: name.to_owned(),
        created: !exists,
        rows,
        skipped: if o.on_conflict == OnConflict::Ignore {
            rows - changed.min(rows)
        } else {
            0
        },
        columns,
        statement,
    })
}

fn changed_error(path: &Path) -> Error {
    changed(path)
}

/// The error of one row, with its place; for a relationship whose end is missing, the key.
#[allow(clippy::too_many_arguments)]
fn row_error<H: Host>(
    h: &H,
    o: &ImportOptions,
    table: &str,
    dest: &[String],
    pos: Pos,
    row: &[Value],
    e: Error,
) -> Error {
    let text = e.to_string();
    if let Kind::Relationship { .. } = o.kind
        && text.contains("FOREIGN KEY")
        && let Ok(fks) = h.query(
            "SELECT \"table\", \"from\", \"to\" FROM temp.pragma_foreign_key_list(?1, 'main')",
            &[Value::Text(table.to_owned())],
        )
    {
        for fk in fks.to_values() {
            let (Value::Text(to_table), Value::Text(from)) = (&fk[0], &fk[1]) else {
                continue;
            };
            let Some(i) = dest.iter().position(|d| d == from) else {
                continue;
            };
            let to = match &fk[2] {
                Value::Text(t) => Some(t.clone()),
                _ => table_columns(h, to_table)
                    .ok()
                    .and_then(|c| c.into_iter().find(|c| c.pk == 1).map(|c| c.name)),
            };
            let Some(to) = to else { continue };
            let found = h.query(
                &format!(
                    "SELECT 1 FROM main.{} WHERE {} = ?1 LIMIT 1",
                    quote(to_table),
                    quote(&to)
                ),
                std::slice::from_ref(&row[i]),
            );
            if let Ok(r) = found
                && r.is_empty()
            {
                let end = if from == "src" { "source" } else { "target" };
                return data(crate::Message::with_fix(
                    format!(
                        "{pos}: the {end} of {table} is {to_table} {to} {}, and there is no such {to_table}: ",
                        show(&row[i])
                    ),
                    "import the nodes first",
                ));
            }
        }
    }
    match e.fix().and_then(|fix| Some((text.strip_suffix(fix)?, fix))) {
        Some((why, fix)) => data(crate::Message::with_fix(format!("{pos}: {why}"), fix)),
        None => data(format!("{pos}: {text}")),
    }
}

/// The table of the pair that `source` and `target` name, where `name` is a relationship type
/// that joins several pairs; `None` where it is none.
fn pair_table<H: Host>(
    h: &H,
    name: &str,
    source: Option<&str>,
    target: Option<&str>,
    call: &str,
) -> Result<Option<String>> {
    let record = h.query(
        "SELECT 1 FROM main.sqlite_schema WHERE name = 'humemdb_objects'",
        &[],
    )?;
    if record.is_empty() {
        return Ok(None);
    }
    let rows = h.query(
        "SELECT tbl, sql FROM main.humemdb_objects WHERE kind = ?1 AND entity = 'REL'",
        &[Value::Text(graph_schema::KIND.to_owned())],
    )?;
    let declared: Vec<Declared> = rows
        .to_values()
        .into_iter()
        .filter_map(|r| match (&r[0], &r[1]) {
            (Value::Text(table), Value::Text(text)) => Some(Declared {
                table: table.clone(),
                node: false,
                by_constraint: false,
                text: text.clone(),
            }),
            _ => None,
        })
        .collect();
    let Some(spelled) = graph_schema::declared_spelling(&declared, name) else {
        return Ok(None);
    };
    // Cypher's types differ by case
    if spelled != name {
        return Err(Error::Misuse(crate::Message::with_fix(
            format!("the relationship type is {spelled}, not {name}: "),
            format!("write relationship='{spelled}'"),
        )));
    }
    match (source, target) {
        (Some(from), Some(to)) => match graph_schema::pair_table(&declared, name, from, to) {
            Some(table) => Ok(Some(table.to_owned())),
            None => Err(Error::Misuse(crate::Message::with_fix(
                format!("the relationship type {name} does not join {from} to {to}: "),
                "name a pair that CREATE REL TABLE declared",
            ))),
        },
        _ => Err(Error::Misuse(crate::Message::with_fix(
            format!("the relationship type {name} joins several pairs of labels: "),
            format!(
                "say which one the rows are of, as in {call}, relationship='{name}', source='<label>', target='<label>')"
            ),
        ))),
    }
}

/// Make the table, and say how.
fn create<H: Host>(
    h: &H,
    o: &ImportOptions,
    name: &str,
    shape: &Shape,
    input: &str,
    call: &str,
) -> Result<String> {
    // a node label is written in backticks where it is not a plain name, as Cypher reads it
    // (a declared label may have a space); the name of a table or relationship stays plain
    if !matches!(o.kind, Kind::Node { .. }) {
        need_ident("the name", name)?;
    }
    let columns = &shape.columns;
    let ty_of = |c: &str| {
        let i = columns
            .iter()
            .position(|x| x == c)
            .expect("a column of the file");
        shape.types[i]
    };
    let missing_key = |key: &str| {
        Error::Misuse(
            format!(
                "the key column {key} is not in the {input}; its columns are {}",
                columns.join(", ")
            )
            .into(),
        )
    };
    let statement = match &o.kind {
        Kind::Documents { .. } => format!(
            "CREATE TABLE {}(id INTEGER PRIMARY KEY, doc TEXT NOT NULL CHECK (json_valid(doc)))",
            quote(name)
        ),
        Kind::Table { key, .. } => {
            for c in columns {
                need_ident("the column", c)?;
            }
            if let Some(k) = key
                && !columns.contains(k)
            {
                return Err(missing_key(k));
            }
            let defs: Vec<String> = columns
                .iter()
                .map(|c| {
                    let not_null = if key.as_deref() == Some(c) {
                        " NOT NULL"
                    } else {
                        ""
                    };
                    format!("{} {}{}", quote(c), sql_type(ty_of(c)), not_null)
                })
                .collect();
            let pk = key
                .as_ref()
                .map(|k| format!(", PRIMARY KEY({})", quote(k)))
                .unwrap_or_default();
            format!("CREATE TABLE {}({}{})", quote(name), defs.join(", "), pk)
        }
        Kind::Node { key, .. } => {
            for c in columns {
                need_ident("the column", c)?;
            }
            let Some(k) = key else {
                return Err(Error::Misuse(crate::Message::with_fix(
                    format!("the label {name} has no table yet and a node table needs a key: "),
                    format!(
                        "pass key='<the column that identifies a node>' (the {input} has {})",
                        columns.join(", ")
                    ),
                )));
            };
            if !columns.contains(k) {
                return Err(missing_key(k));
            }
            let defs: Vec<String> = columns
                .iter()
                .map(|c| format!("{} {}", quote(c), cypher_type(ty_of(c))))
                .collect();
            let s = format!(
                "CREATE NODE TABLE {}({}, PRIMARY KEY ({}))",
                cypher_name(name),
                defs.join(", "),
                quote(k)
            );
            h.cypher(&s)?;
            return Ok(s);
        }
        Kind::Relationship {
            source,
            target,
            source_key,
            target_key,
            ..
        } => {
            for (what, end) in [("source", source), ("target", target)] {
                let Some(label) = end else {
                    return Err(Error::Misuse(crate::Message::with_fix(
                        format!("the relationship type {name} has no table yet: "),
                        format!(
                            "say which labels it joins, as in {call}, relationship='{name}', source='<label>', target='<label>')"
                        ),
                    )));
                };
                if find_table(h, label)?.is_none() {
                    return Err(Error::Misuse(crate::Message::with_fix(
                        format!("the {what} label {label} has no table: "),
                        format!(
                            "import its nodes first, as in {call}, node='{label}', key='id'), or CREATE NODE TABLE {label}"
                        ),
                    )));
                }
            }
            let props: Vec<String> = columns
                .iter()
                .filter(|c| *c != source_key && *c != target_key)
                .map(|c| {
                    need_ident("the column", c)
                        .map(|()| format!("{} {}", quote(c), cypher_type(ty_of(c))))
                })
                .collect::<Result<_>>()?;
            let mut s = format!(
                "CREATE REL TABLE {}(FROM {} TO {}",
                quote(name),
                cypher_name(source.as_deref().unwrap_or_default()),
                cypher_name(target.as_deref().unwrap_or_default())
            );
            for p in props {
                s.push_str(", ");
                s.push_str(&p);
            }
            s.push(')');
            h.cypher(&s)?;
            return Ok(s);
        }
    };
    h.execute(&statement)?;
    Ok(statement)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Database;

    fn options(name: &str) -> ImportOptions {
        ImportOptions {
            kind: Kind::Table {
                name: name.to_owned(),
                key: None,
            },
            format: None,
            on_conflict: OnConflict::Fail,
        }
    }

    #[test]
    fn a_file_that_changes_between_the_passes_fails_and_leaves_nothing() {
        let dir = std::env::temp_dir().join(format!("humemdb-import-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.csv");
        std::fs::write(&path, "a,b\n1,x\n2,y\n").unwrap();
        let db = Database::open_in_memory().unwrap();
        let tx = db.begin().unwrap();
        let between = || {
            std::fs::write(&path, "a,b\n1,x\n2,y\n3,z\n").unwrap();
        };
        let err = run(
            &tx,
            Source::File(Input::Path(&path), &between),
            &options("t"),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("changed while it was imported"), "{err}");
        let n = tx
            .query("SELECT count(*) FROM sqlite_master WHERE name = 't'", &[])
            .unwrap();
        assert_eq!(n.to_values(), vec![vec![Value::Integer(0)]]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_file_edited_in_place_to_the_same_size_and_time_fails_and_leaves_nothing() {
        let dir = std::env::temp_dir().join(format!("humemdb-import-same-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.csv");
        std::fs::write(&path, "a,b\n1,x\n2,y\n").unwrap();
        let before = std::fs::metadata(&path).unwrap();
        let db = Database::open_in_memory().unwrap();
        let tx = db.begin().unwrap();
        let between = || {
            std::fs::write(&path, "a,b\n1,x\n3,y\n").unwrap();
            let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.set_modified(before.modified().unwrap()).unwrap();
        };
        let err = run(
            &tx,
            Source::File(Input::Path(&path), &between),
            &options("t"),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("changed while it was imported"), "{err}");
        let n = tx
            .query("SELECT count(*) FROM sqlite_master WHERE name = 't'", &[])
            .unwrap();
        assert_eq!(n.to_values(), vec![vec![Value::Integer(0)]]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A host whose check stops the import at its second look, and that fails the test when a row
    /// is written: the stop must come from the first pass, which runs no SQL.
    struct Stopping<'a> {
        tx: &'a crate::OwnedTransaction,
        looks: StdCell<u32>,
    }

    impl Host for Stopping<'_> {
        fn vector_type(&self, _: &str) -> Result<VectorType> {
            Ok(VectorType::Float32)
        }
        fn query(&self, sql: &str, params: &[Value]) -> Result<crate::Rows> {
            Host::query(self.tx, sql, params)
        }
        fn execute(&self, sql: &str) -> Result<()> {
            Host::execute(self.tx, sql)
        }
        fn cypher(&self, query: &str) -> Result<()> {
            Host::cypher(self.tx, query)
        }
        fn many(&self, _: &str, _: &[Vec<Value>]) -> Result<u64> {
            panic!("a row was written: the first pass did not see the interrupt")
        }
        fn begin_call(&self) -> Result<()> {
            Host::begin_call(self.tx)
        }
        fn end_call(&self, keep: bool) -> Result<()> {
            Host::end_call(self.tx, keep)
        }
        fn poll(&self) -> Result<()> {
            self.looks.set(self.looks.get() + 1);
            if self.looks.get() >= 2 {
                return Err(Error::Misuse("interrupted".into()));
            }
            Ok(())
        }
    }

    #[test]
    fn the_first_pass_sees_an_interrupt_before_any_row_is_written() {
        let dir = std::env::temp_dir().join(format!("humemdb-import-stop-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open_in_memory().unwrap();
        for (name, text) in [
            ("t.csv", format!("a,b\n{}", "1,x\n".repeat(10_000))),
            ("t.jsonl", "{\"a\":1,\"b\":\"x\"}\n".repeat(10_000)),
            (
                "t.json",
                format!("[{}{{\"a\":1}}]", "{\"a\":1,\"b\":\"x\"},".repeat(10_000)),
            ),
        ] {
            let path = dir.join(name);
            std::fs::write(&path, text).unwrap();
            let tx = db.begin().unwrap();
            let host = Stopping {
                tx: &tx,
                looks: StdCell::new(0),
            };
            let err = run(
                &host,
                Source::File(Input::Path(&path), &|| {}),
                &options("t"),
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("interrupted"), "{name}: {err}");
            // two looks: one at the start, one 2048 rows later
            assert_eq!(host.looks.get(), 2, "{name}");
            tx.rollback().unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn canonical_json_keeps_numbers_and_sorts_keys() {
        let text = |raw: &str| canonical(raw).unwrap();
        assert_eq!(
            text(" { \"b\" : [ 1.0 , 2E3, -0 ] , \"a\":{\"z\":null,\"y\":true}, \"b\": 3 } "),
            "{\"a\":{\"y\":true,\"z\":null},\"b\":3}"
        );
        assert_eq!(
            text("[1e300, 123456789012345678901234567890, \"a\\\"b\\u00e9\\n\"]"),
            "[1e300,123456789012345678901234567890,\"a\\\"bé\\n\"]"
        );
        assert_eq!(text("{}"), "{}");
        assert_eq!(text("[ ]"), "[]");
        // a text that is not valid JSON is an error, never a panic
        for bad in ["", "{", "[1,", "{\"a\"", "{\"a\":", "\"x", "{1:2}"] {
            let _ = canonical(bad);
        }
        let deep = format!("{}{}", "[".repeat(1000), "]".repeat(1000));
        assert!(canonical(&deep).is_err());
    }

    #[test]
    fn csv_numbers() {
        assert_eq!(csv_int("12"), Some(12));
        assert_eq!(csv_int("-5"), Some(-5));
        for text in [
            "007",
            "+5",
            "-0",
            "1.0",
            "",
            "99999999999999999999",
            "1e5",
            "nan",
        ] {
            assert_eq!(csv_int(text), None, "{text}");
        }
        assert_eq!(csv_float("1e5"), Some(1e5));
        assert_eq!(csv_float("-0.25"), Some(-0.25));
        for text in [
            "nan", "inf", "-inf", "1e999", "007.5", ".5", "5.", "1e", "12", "1e+",
        ] {
            assert_eq!(csv_float(text), None, "{text}");
        }
    }
}
