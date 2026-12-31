//! Arrow out of a result, shared by the embedded Python binding and the HTTP server.
//!
//! A result is read in full, so each column's type is decided over all its rows:
//!
//! - Cypher: the column's type in the compiled program (integer to `int64`, float to `float64`,
//!   string to `string`, bytes to `binary`, boolean to `bool`, date to `date32`, datetime to
//!   `timestamp[us]`, a list to a `list` of its element's type, a vector to a fixed-size list of
//!   `float32`, and a map, node, relationship, or JSON value to `string` holding JSON text).
//!   A datetime column is `timestamp[us, UTC]` when every
//!   value carries an offset and `timestamp[us]` without a zone when none does. A column whose
//!   values do not all fit the planned type (SQLite does not check what a column holds), and a
//!   column of type `Any`, take the rule for stored values below.
//! - SQL: the values as SQLite stored them, the same as `fetchall()` returns them. A column with
//!   no value but NULL takes its declared type's affinity (INTEGER to `int64`, REAL to `float64`,
//!   TEXT to `string`, BLOB to `binary`; NUMERIC, no declared type, or an expression to `null`).
//!
//! Stored values: integers only are `int64`; integers and reals are `float64`; text only is
//! `string`; blobs only are `binary`; booleans only are `bool`; lists only are a `list`; maps (or
//! maps and lists) are JSON text. Any other mix is `string` with each value as text (numbers in
//! decimal, lists and maps as JSON), or `binary` when one of the values is a blob (text as its
//! UTF-8 bytes). NULL is a null in every type.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, FixedSizeListArray, ListArray, NullArray, RecordBatch};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime};
use humemdb::{CellRef, Rows, Type, Value};
/// An Arrow column type, as this module builds it.
#[derive(Clone, Debug, PartialEq)]
enum Kind {
    Null,
    Boolean,
    Integer,
    Float,
    Text,
    Bytes,
    Date,
    /// Every value with an offset (`zoned`, stored in UTC), or none with one.
    DateTime {
        zoned: bool,
    },
    /// Maps, nodes, relationships, and JSON values: JSON text.
    Json,
    /// A vector of this many 32-bit floats.
    Vector(i32),
    List(Box<Kind>),
}

impl Kind {
    fn data_type(&self) -> DataType {
        match self {
            Kind::Null => DataType::Null,
            Kind::Boolean => DataType::Boolean,
            Kind::Integer => DataType::Int64,
            Kind::Float => DataType::Float64,
            Kind::Text | Kind::Json => DataType::Utf8,
            Kind::Bytes => DataType::Binary,
            Kind::Date => DataType::Date32,
            Kind::DateTime { zoned } => {
                DataType::Timestamp(TimeUnit::Microsecond, zoned.then(|| "UTC".into()))
            }
            Kind::Vector(n) => DataType::FixedSizeList(
                Arc::new(Field::new_list_field(DataType::Float32, true)),
                *n,
            ),
            Kind::List(k) => DataType::List(Arc::new(Field::new_list_field(k.data_type(), true))),
        }
    }

    /// Whether `v` is a value of this type (NULL is a value of every type).
    fn fits(&self, v: CellRef<'_>) -> bool {
        match (self, v) {
            (_, CellRef::Null) | (Kind::Json, _) => true,
            (Kind::Boolean, CellRef::Boolean(_)) | (Kind::Integer, CellRef::Integer(_)) => true,
            (Kind::Float, CellRef::Integer(_) | CellRef::Real(_)) => true,
            (Kind::Text, CellRef::Text(_)) | (Kind::Bytes, CellRef::Blob(_)) => true,
            (Kind::Date, CellRef::Text(s)) => date(s).is_some(),
            (Kind::DateTime { zoned }, CellRef::Text(s)) => {
                datetime(s).is_some_and(|(_, z)| z == *zoned)
            }
            (Kind::Vector(n), CellRef::Other(Value::List(items))) => {
                usize::try_from(*n) == Ok(items.len())
                    && items
                        .iter()
                        .all(|x| matches!(x, Value::Real(_) | Value::Integer(_)))
            }
            (Kind::List(k), CellRef::Other(Value::List(items))) => {
                items.iter().all(|x| k.fits(CellRef::from(x)))
            }
            _ => false,
        }
    }
}

/// Days since 1970-01-01 of an ISO-8601 date.
fn date(s: &str) -> Option<i32> {
    let d = NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
    // 719,163 days from 0001-01-01 (day 1 of the common era) to 1970-01-01
    Some(d.num_days_from_ce() - 719_163)
}

/// Microseconds since 1970-01-01 UTC of an ISO-8601 datetime, and whether it carries an offset.
/// One without an offset counts its microseconds as if it were in UTC.
fn datetime(s: &str) -> Option<(i64, bool)> {
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some((t.timestamp_micros(), true));
    }
    let t: NaiveDateTime = s.parse().ok()?;
    Some((t.and_utc().timestamp_micros(), false))
}

/// The type of values as SQLite stored them (see the module's rule for a mix).
fn stored(values: &[CellRef<'_>]) -> Kind {
    let (mut boolean, mut integer, mut real, mut text, mut blob, mut list, mut map) =
        (false, false, false, false, false, false, false);
    for v in values {
        match v {
            CellRef::Null => {}
            CellRef::Boolean(_) => boolean = true,
            CellRef::Integer(_) => integer = true,
            CellRef::Real(_) => real = true,
            CellRef::Text(_) => text = true,
            CellRef::Blob(_) => blob = true,
            CellRef::Other(Value::List(_)) => list = true,
            CellRef::Other(Value::Map(_)) => map = true,
            // a value this version does not know: carried as text
            _ => text = true,
        }
    }
    let scalar = boolean || integer || real || text || blob;
    match (boolean, integer, real, text, blob, list, map) {
        (false, false, false, false, false, false, false) => Kind::Null,
        (true, false, false, false, false, false, false) => Kind::Boolean,
        (false, true, false, false, false, false, false) => Kind::Integer,
        (false, _, true, false, false, false, false) => Kind::Float,
        (false, false, false, true, false, false, false) => Kind::Text,
        (false, false, false, false, true, false, false) => Kind::Bytes,
        (false, false, false, false, false, true, false) => {
            let items: Vec<CellRef<'_>> = values
                .iter()
                .filter_map(|v| match v {
                    CellRef::Other(Value::List(items)) => Some(items.iter()),
                    _ => None,
                })
                .flatten()
                .map(CellRef::from)
                .collect();
            Kind::List(Box::new(stored(&items)))
        }
        _ if !scalar => Kind::Json,
        _ if blob => Kind::Bytes,
        _ => Kind::Text,
    }
}

/// A SQL column: its stored values, or, when it has none but NULL, its declared type's affinity
/// (SQLite's rules, section 3.1 of its datatype page).
fn sql_kind(declared: Option<&str>, values: &[CellRef<'_>]) -> Kind {
    let kind = stored(values);
    if kind != Kind::Null {
        return kind;
    }
    let Some(declared) = declared else {
        return Kind::Null;
    };
    let t = declared.to_ascii_uppercase();
    if t.contains("INT") {
        Kind::Integer
    } else if ["CHAR", "CLOB", "TEXT"].iter().any(|k| t.contains(k)) {
        Kind::Text
    } else if t.contains("BLOB") {
        Kind::Bytes
    } else if ["REAL", "FLOA", "DOUB"].iter().any(|k| t.contains(k)) {
        Kind::Float
    } else {
        Kind::Null
    }
}

/// A Cypher column: the planned type when every value fits it, else its stored values.
fn cypher_kind(t: &Type, values: &[CellRef<'_>]) -> Kind {
    let planned = match t {
        Type::Boolean => Kind::Boolean,
        Type::Integer => Kind::Integer,
        Type::Float => Kind::Float,
        Type::String => Kind::Text,
        Type::Bytes => Kind::Bytes,
        Type::Date => Kind::Date,
        Type::DateTime | Type::LocalDateTime => {
            let first = values.iter().find_map(|v| match v {
                CellRef::Text(s) => Some(datetime(s)),
                _ => None,
            });
            match first {
                Some(Some((_, zoned))) => Kind::DateTime { zoned },
                _ => return stored(values),
            }
        }
        Type::Json | Type::Map | Type::Node | Type::Relationship | Type::Path => Kind::Json,
        // the dimension is that of the first vector: a column with none has no size to give,
        // and goes as bytes, so that `import_arrow` makes a `BLOB` column for it (#977)
        Type::Vector => values
            .iter()
            .find_map(|v| match v {
                CellRef::Other(Value::List(x)) => i32::try_from(x.len()).ok().filter(|n| *n > 0),
                _ => None,
            })
            .map_or(Kind::Bytes, Kind::Vector),
        Type::List(element) => {
            let items: Vec<CellRef<'_>> = values
                .iter()
                .filter_map(|v| match v {
                    CellRef::Other(Value::List(items)) => Some(items.iter()),
                    _ => None,
                })
                .flatten()
                .map(CellRef::from)
                .collect();
            Kind::List(Box::new(cypher_kind(element, &items)))
        }
        _ => return stored(values),
    };
    if values.iter().all(|v| planned.fits(*v)) {
        planned
    } else if *t == Type::Vector {
        // vectors of other lengths have no Arrow type of one size: JSON text, not a list of floats
        Kind::Json
    } else {
        stored(values)
    }
}

/// A value as text, in a column of mixed values.
fn text(v: CellRef<'_>) -> String {
    match v {
        CellRef::Text(s) => s.to_owned(),
        CellRef::Integer(i) => i.to_string(),
        // the shortest decimal that reads back as the same float
        CellRef::Real(f) => format!("{f:?}"),
        CellRef::Boolean(b) => b.to_string(),
        CellRef::Blob(b) => String::from_utf8_lossy(b).into_owned(),
        other => other.to_json().to_string(),
    }
}

/// The byte builders panic if an offset exceeds i32::MAX. Check the actual encoded bytes
/// before each append, including quotes and escapes in JSON.
fn variable_array(
    kind: &Kind,
    values: &[CellRef<'_>],
    limit: usize,
) -> Result<ArrayRef, ArrowError> {
    let check = |used: usize, added: usize| {
        if used.saturating_add(added) > limit {
            return Err(ArrowError::ComputeError(
                "an Arrow column exceeds its byte limit".into(),
            ));
        }
        Ok(())
    };
    if *kind == Kind::Bytes {
        let mut b = BinaryBuilder::with_capacity(values.len(), 0);
        for v in values {
            let bytes = match *v {
                CellRef::Null => {
                    b.append_null();
                    continue;
                }
                CellRef::Blob(x) => Cow::Borrowed(x),
                CellRef::Text(s) => Cow::Borrowed(s.as_bytes()),
                v => Cow::Owned(text(v).into_bytes()),
            };
            check(b.values_slice().len(), bytes.len())?;
            b.append_value(bytes);
        }
        return Ok(Arc::new(b.finish()));
    }
    let mut b = StringBuilder::with_capacity(values.len(), 0);
    for v in values {
        let s = match *v {
            CellRef::Null => {
                b.append_null();
                continue;
            }
            v if *kind == Kind::Json => Cow::Owned(v.to_json().to_string()),
            CellRef::Text(s) => Cow::Borrowed(s),
            v => Cow::Owned(text(v)),
        };
        check(b.values_slice().len(), s.len())?;
        b.append_value(s);
    }
    Ok(Arc::new(b.finish()))
}

/// The column of `values` as an array of type `kind`. A value that does not fit is a null; the
/// callers choose `kind` so that every value fits.
fn array(kind: &Kind, values: &[CellRef<'_>]) -> Result<ArrayRef, ArrowError> {
    let n = values.len();
    Ok(match kind {
        Kind::Null => Arc::new(NullArray::new(n)),
        Kind::Boolean => {
            let mut b = BooleanBuilder::with_capacity(n);
            for v in values {
                b.append_option(match v {
                    CellRef::Boolean(x) => Some(*x),
                    _ => None,
                });
            }
            Arc::new(b.finish())
        }
        Kind::Integer => {
            let mut b = Int64Builder::with_capacity(n);
            for v in values {
                b.append_option(match v {
                    CellRef::Integer(i) => Some(*i),
                    _ => None,
                });
            }
            Arc::new(b.finish())
        }
        Kind::Float => {
            let mut b = Float64Builder::with_capacity(n);
            for v in values {
                b.append_option(match v {
                    CellRef::Integer(i) => Some(*i as f64),
                    CellRef::Real(f) => Some(*f),
                    _ => None,
                });
            }
            Arc::new(b.finish())
        }
        Kind::Text | Kind::Json | Kind::Bytes => variable_array(kind, values, i32::MAX as usize)?,
        Kind::Date => {
            let mut b = Date32Builder::with_capacity(n);
            for v in values {
                b.append_option(match v {
                    CellRef::Text(s) => date(s),
                    _ => None,
                });
            }
            Arc::new(b.finish())
        }
        Kind::DateTime { zoned } => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(n)
                .with_timezone_opt(zoned.then_some("UTC"));
            for v in values {
                b.append_option(match v {
                    CellRef::Text(s) => datetime(s).map(|(t, _)| t),
                    _ => None,
                });
            }
            Arc::new(b.finish())
        }
        Kind::Vector(dimensions) => {
            let size = usize::try_from(*dimensions).unwrap_or(0);
            let mut items = Float32Builder::with_capacity(n * size);
            let mut valid = Vec::with_capacity(n);
            for v in values {
                match v {
                    CellRef::Other(Value::List(xs)) => {
                        for x in xs {
                            items.append_value(match x {
                                Value::Real(f) => *f as f32,
                                Value::Integer(i) => *i as f32,
                                _ => 0.0,
                            });
                        }
                        valid.push(true);
                    }
                    _ => {
                        // a null still takes its places in the values
                        items.append_value_n(0.0, size);
                        valid.push(false);
                    }
                }
            }
            Arc::new(FixedSizeListArray::try_new(
                Arc::new(Field::new_list_field(DataType::Float32, true)),
                *dimensions,
                Arc::new(items.finish()),
                Some(NullBuffer::from(valid)),
            )?)
        }
        Kind::List(element) => {
            let mut offsets = Vec::with_capacity(n + 1);
            let mut valid = Vec::with_capacity(n);
            let mut items: Vec<CellRef<'_>> = Vec::new();
            offsets.push(0i32);
            for v in values {
                match v {
                    CellRef::Other(Value::List(xs)) => {
                        items.extend(xs.iter().map(CellRef::from));
                        valid.push(true);
                    }
                    _ => valid.push(false),
                }
                let end = i32::try_from(items.len()).map_err(|_| {
                    ArrowError::ComputeError("a list column with more than 2^31 items".into())
                })?;
                offsets.push(end);
            }
            let child = array(element, &items)?;
            let field = Arc::new(Field::new_list_field(element.data_type(), true));
            Arc::new(ListArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                child,
                Some(NullBuffer::from(valid)),
            )?)
        }
    })
}

/// Rows as an Arrow schema and its one batch (none for no rows), each column typed by `kind`.
pub struct Table {
    pub schema: SchemaRef,
    pub batch: Option<RecordBatch>,
}

fn table(
    columns: &[String],
    rows: &Rows,
    from: usize,
    kind: impl Fn(usize, &[CellRef<'_>]) -> Kind,
) -> Result<Table, ArrowError> {
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays = Vec::with_capacity(columns.len());
    for (i, name) in columns.iter().enumerate() {
        let values: Vec<CellRef<'_>> = rows.column(i, from).collect();
        let k = kind(i, &values);
        fields.push(Field::new(name, k.data_type(), true));
        arrays.push(array(&k, &values)?);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = if from >= rows.len() || columns.is_empty() {
        None
    } else {
        Some(RecordBatch::try_new(schema.clone(), arrays)?)
    };
    Ok(Table { schema, batch })
}

/// SQL rows, typed by their stored values and the columns' declared types.
pub fn sql(
    columns: &[String],
    declared: &[Option<String>],
    rows: &Rows,
    from: usize,
) -> Result<Table, ArrowError> {
    table(columns, rows, from, |i, values| {
        sql_kind(declared.get(i).and_then(|d| d.as_deref()), values)
    })
}

/// One complete, uncompressed IPC stream. Avoid preparing the SQL again to look up declared
/// types: an empty or all-null column has type Null, and the original read is the only one.
pub(crate) fn stream(rows: Rows) -> Result<Vec<u8>, ArrowError> {
    let table = sql(&rows.columns, &[], &rows, 0)?;
    drop(rows);
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &table.schema)?;
    if let Some(batch) = table.batch {
        writer.write(&batch)?;
    }
    writer.finish()?;
    Ok(bytes)
}

/// Cypher rows, typed by the compiled program.
pub fn cypher(columns: &[String], types: &[Type], rows: &Rows) -> Result<Table, ArrowError> {
    table(columns, rows, 0, |i, values| {
        cypher_kind(types.get(i).unwrap_or(&Type::Any), values)
    })
}

#[test]
fn variable_columns_count_the_encoded_bytes_before_appending() {
    for (kind, values, bytes) in [
        (
            Kind::Text,
            [CellRef::Text("é"), CellRef::Null, CellRef::Integer(42)],
            4,
        ),
        (
            Kind::Bytes,
            [
                CellRef::Blob(b"\x00\xff"),
                CellRef::Null,
                CellRef::Text("é"),
            ],
            4,
        ),
        (
            Kind::Json,
            [CellRef::Text("\n\""), CellRef::Null, CellRef::Integer(42)],
            8,
        ),
    ] {
        assert!(variable_array(&kind, &values, bytes).is_ok());
        assert!(variable_array(&kind, &values, bytes - 1).is_err());
    }
}
