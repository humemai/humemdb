//! The embedded Python reader and the server's IPC reader give the same batches to the
//! engine, with the same column types, conversions, and error locations.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, TimeUnit};
use chrono::{DateTime, Datelike, NaiveDate, Timelike};
use humemdb::{ColumnType, RowSource, Value};
use humemdb_vector_form::VectorType;

/// The type of the values that an Arrow type gives, or `None` for one that is refused.
fn column_type(t: &DataType) -> Option<ColumnType> {
    use DataType as D;
    Some(match t {
        D::Null => ColumnType::Null,
        D::Boolean => ColumnType::Boolean,
        D::Int8 | D::Int16 | D::Int32 | D::Int64 => ColumnType::Integer,
        D::UInt8 | D::UInt16 | D::UInt32 | D::UInt64 => ColumnType::Integer,
        D::Float16 | D::Float32 => ColumnType::Float32,
        D::Float64 => ColumnType::Float,
        D::Utf8 | D::LargeUtf8 | D::Utf8View => ColumnType::Text,
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => ColumnType::Bytes,
        D::Date32 | D::Date64 => ColumnType::Date,
        D::Timestamp(_, Some(_)) => ColumnType::DateTime,
        D::Timestamp(_, None) => ColumnType::LocalDateTime,
        D::FixedSizeList(item, _)
            if matches!(item.data_type(), D::Float32 | D::Int8 | D::UInt8) =>
        {
            ColumnType::Vector
        }
        D::Dictionary(_, values) => match **values {
            D::Utf8 | D::LargeUtf8 | D::Utf8View => ColumnType::Text,
            _ => return None,
        },
        _ => return None,
    })
}

/// The rows of an Arrow stream.
pub struct ArrowRows<R> {
    reader: R,
    columns: Vec<(String, ColumnType)>,
    batch: Option<RecordBatch>,
    /// The next row of `batch`.
    at: usize,
    /// The rows given so far.
    read: u64,
    /// The stream failed with a `KeyboardInterrupt` of its Python code.
    interrupted: bool,
    row_limit: usize,
}

impl<R: RecordBatchReader> ArrowRows<R> {
    pub fn interrupted(&self) -> bool {
        self.interrupted
    }

    /// Bounds the decoded size of one row, since dictionary values can be shared.
    pub(crate) fn with_row_limit(mut self, bytes: usize) -> Self {
        self.row_limit = bytes;
        self
    }

    /// Check the columns before the first row is read.
    pub fn new(reader: R) -> Result<Self, String> {
        let schema = reader.schema();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let Some(ty) = column_type(field.data_type()) else {
                return Err(format!(
                    "column {}: import_arrow does not take the Arrow type {}: it takes integers, \
                 floats, booleans, strings (dictionary-encoded too), binary, dates, timestamps, \
                 and fixed-size lists of float32 (vectors). Cast the column to one of these, or \
                 leave it out",
                    field.name(),
                    field.data_type()
                ));
            };
            columns.push((field.name().clone(), ty));
        }
        Ok(Self {
            reader,
            columns,
            batch: None,
            at: 0,
            read: 0,
            interrupted: false,
            row_limit: usize::MAX,
        })
    }
}

impl<R: RecordBatchReader> RowSource for ArrowRows<R> {
    fn columns(&self) -> &[(String, ColumnType)] {
        &self.columns
    }

    fn next_row(&mut self) -> humemdb::Result<Option<Vec<Value>>> {
        loop {
            if let Some(batch) = &self.batch
                && self.at < batch.num_rows()
            {
                let mut row = Vec::with_capacity(self.columns.len());
                let mut left = self.row_limit;
                for (array, (name, _)) in batch.columns().iter().zip(&self.columns) {
                    let value = value(array.as_ref(), self.at).map_err(|why| {
                        let at = format!("row {}: column {name}: ", self.read + 1);
                        humemdb::Error::Data(match why.strip_suffix(NANOSECONDS_FIX) {
                            Some(why) => humemdb::Message::with_fix(at + why, NANOSECONDS_FIX),
                            None => (at + &why).into(),
                        })
                    })?;
                    let bytes = match &value {
                        Value::Text(s) => s.len(),
                        Value::Blob(b) => b.len(),
                        _ => 0,
                    };
                    left = left.checked_sub(bytes).ok_or_else(|| {
                        humemdb::Error::Data(
                            format!("row {}: Arrow row too large", self.read + 1).into(),
                        )
                    })?;
                    row.push(value);
                }
                self.at += 1;
                self.read += 1;
                return Ok(Some(row));
            }
            // the batch before goes before the next is made
            self.batch = None;
            match self.reader.next() {
                None => return Ok(None),
                Some(Ok(batch)) => (self.batch, self.at) = (Some(batch), 0),
                Some(Err(ArrowError::ExternalError(e))) if e.is::<humemdb::Error>() => {
                    return Err(*e.downcast::<humemdb::Error>().unwrap());
                }
                Some(Err(e)) => {
                    // the last line of the traceback that the producer puts in its message
                    self.interrupted = e.to_string().trim_end().ends_with("\nKeyboardInterrupt");
                    return Err(humemdb::Error::Data(
                        format!("the Arrow stream failed after row {}: {e}", self.read).into(),
                    ));
                }
            }
        }
    }
}

/// The value at `i` of an array of a type that [`column_type`] accepts.
fn value(a: &dyn Array, i: usize) -> Result<Value, String> {
    use DataType as D;
    // a null array has no validity bits to say that its values are null
    if *a.data_type() == D::Null || a.is_null(i) {
        return Ok(Value::Null);
    }
    macro_rules! int {
        ($t:ty) => {
            Value::Integer(i64::from(a.as_primitive::<$t>().value(i)))
        };
    }
    Ok(match a.data_type() {
        D::Boolean => Value::Boolean(a.as_boolean().value(i)),
        D::Int8 => int!(Int8Type),
        D::Int16 => int!(Int16Type),
        D::Int32 => int!(Int32Type),
        D::Int64 => int!(Int64Type),
        D::UInt8 => int!(UInt8Type),
        D::UInt16 => int!(UInt16Type),
        D::UInt32 => int!(UInt32Type),
        D::UInt64 => {
            let n = a.as_primitive::<UInt64Type>().value(i);
            Value::Integer(i64::try_from(n).map_err(|_| {
                format!("{n} is outside 64 bits: SQLite stores signed 64-bit integers")
            })?)
        }
        D::Float16 => Value::Real(f64::from(a.as_primitive::<Float16Type>().value(i))),
        D::Float32 => Value::Real(f64::from(a.as_primitive::<Float32Type>().value(i))),
        D::Float64 => Value::Real(a.as_primitive::<Float64Type>().value(i)),
        D::Utf8 => Value::Text(a.as_string::<i32>().value(i).to_owned()),
        D::LargeUtf8 => Value::Text(a.as_string::<i64>().value(i).to_owned()),
        D::Utf8View => Value::Text(a.as_string_view().value(i).to_owned()),
        D::Binary => Value::Blob(a.as_binary::<i32>().value(i).to_vec()),
        D::LargeBinary => Value::Blob(a.as_binary::<i64>().value(i).to_vec()),
        D::BinaryView => Value::Blob(a.as_binary_view().value(i).to_vec()),
        D::FixedSizeBinary(_) => Value::Blob(a.as_fixed_size_binary().value(i).to_vec()),
        D::Date32 => date(i64::from(a.as_primitive::<Date32Type>().value(i)))?,
        D::Date64 => {
            let ms = a.as_primitive::<Date64Type>().value(i);
            if ms % 86_400_000 != 0 {
                return Err("a date64 value with a time of day is not a date".to_owned());
            }
            date(ms / 86_400_000)?
        }
        D::Timestamp(unit, zone) => {
            let (n, per_second) = match unit {
                TimeUnit::Second => (a.as_primitive::<TimestampSecondType>().value(i), 1),
                TimeUnit::Millisecond => {
                    (a.as_primitive::<TimestampMillisecondType>().value(i), 1_000)
                }
                TimeUnit::Microsecond => (
                    a.as_primitive::<TimestampMicrosecondType>().value(i),
                    1_000_000,
                ),
                TimeUnit::Nanosecond => (
                    a.as_primitive::<TimestampNanosecondType>().value(i),
                    1_000_000_000,
                ),
            };
            datetime(n, per_second, zone.is_some())?
        }
        D::FixedSizeList(..) => {
            let list = a.as_fixed_size_list();
            let items = list.value(i);
            // int8 and uint8 keep their type: their bytes, as a blob of that type
            let numbers = match items.data_type() {
                D::Int8 => Some((
                    VectorType::Int8,
                    items.as_primitive::<Int8Type>().values().inner(),
                )),
                D::UInt8 => Some((
                    VectorType::Uint8,
                    items.as_primitive::<UInt8Type>().values().inner(),
                )),
                _ => None,
            };
            if let Some((t, bytes)) = numbers {
                if items.is_empty() {
                    return Err("a vector has at least one number".to_owned());
                }
                if items.null_count() > 0 {
                    return Err("a vector cannot hold a null".to_owned());
                }
                return Ok(Value::Blob(t.packed(bytes.as_slice().to_vec())));
            }
            let floats = items.as_primitive::<Float32Type>();
            if floats.null_count() > 0 {
                return Err("a vector cannot hold a null".to_owned());
            }
            if let Some(f) = floats.values().iter().find(|f| !f.is_finite()) {
                return Err(format!("a vector cannot hold {f}"));
            }
            // the bytes of the values, from where the slice starts
            Value::Blob(floats.values().inner().as_slice().to_vec())
        }
        D::Dictionary(..) => {
            let dictionary = a.as_any_dictionary();
            let Value::Integer(key) = value(dictionary.keys(), i)? else {
                return Err("a dictionary key is not an integer".to_owned());
            };
            let values = dictionary.values();
            match usize::try_from(key) {
                Ok(key) if key < values.len() => value(values.as_ref(), key)?,
                _ => return Err(format!("the dictionary has no value {key}")),
            }
        }
        other => return Err(format!("the type {other} is not taken")),
    })
}

/// The years that the stored form of a date writes with four digits.
fn four_digits(year: i32) -> Result<(), String> {
    if (0..=9999).contains(&year) {
        Ok(())
    } else {
        Err(format!("the year {year} is outside 0 to 9999"))
    }
}

/// A date, `days` after 1970-01-01, in the stored form (docs/dates.md).
fn date(days: i64) -> Result<Value, String> {
    // 719,163 days from 0001-01-01 (day 1 of the common era) to 1970-01-01
    let d = i32::try_from(days + 719_163)
        .ok()
        .and_then(NaiveDate::from_num_days_from_ce_opt)
        .ok_or("the date is out of range")?;
    four_digits(d.year())?;
    Ok(Value::Date(d.format("%Y-%m-%d").to_string()))
}

/// The advice for a timestamp that a datetime cannot hold.
const NANOSECONDS_FIX: &str = "cast the column to microseconds";

/// A datetime, `n` units after 1970-01-01, in the stored form: in UTC with `+00:00` for a
/// timestamp with a time zone, whose values are instants, and with no offset for one without.
fn datetime(n: i64, per_second: i64, zoned: bool) -> Result<Value, String> {
    let nanos = n.rem_euclid(per_second) * (1_000_000_000 / per_second);
    let t = u32::try_from(nanos)
        .ok()
        .and_then(|nanos| DateTime::from_timestamp(n.div_euclid(per_second), nanos))
        .ok_or("the timestamp is out of range")?;
    if !t.nanosecond().is_multiple_of(1000) {
        return Err(format!(
            "a timestamp has nanoseconds, and a datetime holds microseconds: {NANOSECONDS_FIX}"
        ));
    }
    four_digits(t.year())?;
    let mut text = t.format("%Y-%m-%dT%H:%M:%S").to_string();
    if t.nanosecond() != 0 {
        text.push_str(&format!(".{:06}", t.nanosecond() / 1000));
    }
    if zoned {
        text.push_str("+00:00");
    }
    Ok(Value::DateTime(text))
}
