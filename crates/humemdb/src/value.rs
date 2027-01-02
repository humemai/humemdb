//! Values in and out of a [`crate::Connection`].

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use humemdb_cypher::{CheckedValue, Unkept, temporal};
use humemdb_vector_form as form;
use rusqlite::types::{Assign, ValueRef};

/// A value: SQLite's five types, the booleans, lists, and maps that Cypher adds, and dates and
/// datetimes. Lists and maps go to SQLite as JSON text; a Cypher result column of a list, a map,
/// a node, or a relationship comes back parsed. A node is a map of its properties with
/// `_labels`, a relationship one with `_type`, which replace a property of the same name (a
/// query reads that property as any other). Unstable: nodes, relationships, and paths get
/// their own variants with #42.
///
/// [`Value::Date`] and [`Value::DateTime`] are parameter values: `query` and `execute` bind them
/// as their ISO-8601 text, and `cypher` types them as a date and as a datetime (a local datetime
/// when the text has no offset), where [`Value::Text`] is a string. Results hold dates and
/// datetimes as [`Value::Text`], with the column's type in [`crate::Rows::types`]. `cypher` takes
/// a date as `2026-01-31` and a datetime as `2026-01-31T09:30:00`, with an optional fraction of a
/// second and an optional offset (`Z` or `+01:00`, at most 18 hours). A fraction finer than a
/// microsecond (a digit other than 0 after the sixth) and any other text are refused with
/// `Neo.ClientError.Statement.ArgumentError`. A top-level list parameter to `UNWIND` can mix
/// dates, datetimes, local datetimes, and nulls. Other lists containing a date or datetime
/// must have one temporal type apart from nulls. `cypher` also refuses a float parameter that is NaN,
/// and a list or a map parameter that holds NaN or an infinite float, since they would arrive as
/// null.
///
/// `cypher` compares datetimes as Cypher does: by instant, then by offset, and equal only when
/// both match. A datetime with the offset `Z` or `+00:00` and any number of zero fraction digits
/// is returned as `+00:00` with six fraction digits or none. A mapped column that a statement
/// compares must hold the standard form of [`humemdb_cypher::temporal`] and have the partial
/// index that finds other forms; else the statement is refused (`read.temporal`) with the SQL to
/// run.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    /// A date, as ISO-8601 text.
    Date(String),
    /// A date and time, as ISO-8601 text, with or without an offset.
    DateTime(String),
    /// A node or relationship that is a whole column of a read (`RETURN n`), kept as its columns.
    /// A node inside a list or a map, and what a write returns, is a [`Value::Map`] with `_labels`
    /// or `_type`; [`Entity::to_map`] is that map. Unstable, with #42.
    Entity(Box<Entity>),
}

/// A node or relationship of a result, kept as the columns it was read from: the property names
/// are one allocation for the whole result, shared by every entity of the column, and a node costs
/// its values and two counted references. Equal to the map it stands for (`_labels` or `_type` and
/// the properties that are not null) by [`Entity::to_map`], which is also what [`Value::to_json`]
/// writes.
#[derive(Debug, Clone, PartialEq)]
pub struct Entity {
    relationship: bool,
    /// The labels of a node, or its type (one entry) of a relationship.
    tag: Arc<[String]>,
    /// The properties the mapping gives the column, in mapping order.
    names: Arc<[String]>,
    /// One value for each of `names`; [`Value::Null`] where the entity has no such property.
    values: Vec<Value>,
}

impl Entity {
    pub(crate) fn new(
        relationship: bool,
        tag: Arc<[String]>,
        names: Arc<[String]>,
        values: Vec<Value>,
    ) -> Entity {
        debug_assert_eq!(names.len(), values.len());
        Entity {
            relationship,
            tag,
            names,
            values,
        }
    }

    /// Whether this is a relationship, else a node.
    pub fn is_relationship(&self) -> bool {
        self.relationship
    }

    /// The labels of a node; empty for a relationship.
    pub fn labels(&self) -> &[String] {
        if self.relationship { &[] } else { &self.tag }
    }

    /// The type of a relationship; `None` for a node.
    pub fn rel_type(&self) -> Option<&str> {
        self.relationship
            .then(|| self.tag.first().map(String::as_str))
            .flatten()
    }

    /// A property, or `None` when the entity has none of that name (a null property is none).
    pub fn get(&self, name: &str) -> Option<&Value> {
        let i = self.names.iter().position(|n| n == name)?;
        Some(&self.values[i]).filter(|v| **v != Value::Null)
    }

    /// The properties that are not null, in the order of the mapping.
    pub fn properties(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.names
            .iter()
            .map(String::as_str)
            .zip(&self.values)
            .filter(|(_, v)| **v != Value::Null)
    }

    /// The names and values as the column holds them, null included: the names are shared by
    /// every entity of the column.
    pub fn columns(&self) -> (&Arc<[String]>, &[Value]) {
        (&self.names, &self.values)
    }

    /// The tag as the column holds it, shared the same way.
    pub fn tag(&self) -> &Arc<[String]> {
        &self.tag
    }

    /// The map this entity stands for: its properties that are not null, and `_labels` (a list)
    /// or `_type` (text), which wins over a property of the same name.
    pub fn to_map(&self) -> BTreeMap<String, Value> {
        let mut map: BTreeMap<String, Value> = self
            .properties()
            .map(|(k, v)| (k.to_owned(), v.clone()))
            .collect();
        if self.relationship {
            if let Some(t) = self.tag.first() {
                map.insert("_type".to_owned(), Value::Text(t.clone()));
            }
        } else {
            map.insert(
                "_labels".to_owned(),
                Value::List(self.tag.iter().map(|l| Value::Text(l.clone())).collect()),
            );
        }
        map
    }
}

impl Value {
    /// The value as JSON, as SQLite's JSON functions take it. A blob becomes a list of its bytes.
    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::Value as J;
        match self {
            Value::Null => J::Null,
            Value::Boolean(b) => J::Bool(*b),
            Value::Integer(i) => J::from(*i),
            Value::Real(f) => serde_json::Number::from_f64(*f).map_or(J::Null, J::Number),
            Value::Text(s) | Value::Date(s) | Value::DateTime(s) => J::String(s.clone()),
            Value::Blob(b) => J::Array(b.iter().map(|x| J::from(*x)).collect()),
            Value::List(l) => J::Array(l.iter().map(Value::to_json).collect()),
            Value::Map(m) => J::Object(m.iter().map(|(k, v)| (k.clone(), v.to_json())).collect()),
            Value::Entity(e) => J::Object(
                e.to_map()
                    .into_iter()
                    .map(|(k, v)| (k, v.to_json()))
                    .collect(),
            ),
        }
    }

    /// A value from JSON: integers stay integers, other numbers become reals.
    pub fn from_json(v: serde_json::Value) -> Value {
        use serde_json::Value as J;
        match v {
            J::Null => Value::Null,
            J::Bool(b) => Value::Boolean(b),
            J::Number(n) => match n.as_i64() {
                Some(i) => Value::Integer(i),
                None => Value::Real(n.as_f64().unwrap_or(f64::NAN)),
            },
            J::String(s) => Value::Text(s),
            J::Array(a) => Value::List(a.into_iter().map(Value::from_json).collect()),
            J::Object(o) => Value::Map(
                o.into_iter()
                    .map(|(k, v)| (k, Value::from_json(v)))
                    .collect(),
            ),
        }
    }

    /// The value of a SQL result column, as SQLite stored it.
    pub(crate) fn from_sql(v: ValueRef<'_>) -> Value {
        match v {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(i) => Value::Integer(i),
            ValueRef::Real(f) => Value::Real(f),
            ValueRef::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned()),
            ValueRef::Blob(b) => Value::Blob(b.to_vec()),
        }
    }
}

impl rusqlite::ToSql for Value {
    fn to_sql(&self, a: Assign<'_>) -> rusqlite::Result<()> {
        match self {
            Value::Null => a.assign_null(),
            Value::Boolean(b) => a.assign_int(i64::from(*b)),
            Value::Integer(i) => a.assign_int(*i),
            Value::Real(f) => a.assign_real(*f),
            Value::Text(s) | Value::Date(s) | Value::DateTime(s) => a.assign_transient_text(s),
            Value::Blob(b) => a.assign_transient_blob(b),
            Value::List(_) | Value::Map(_) | Value::Entity(_) => {
                a.assign_transient_text(self.to_json().to_string())
            }
        }
    }
}

/// A parameter that a statement puts into a list or a map, as the JSON text SQLite reads. An
/// infinite float is written as SQLite writes one, since JSON has no word for it (#215); a list
/// or a map that holds one was refused by [`check_parameter`].
pub(crate) fn json_text(v: &Value) -> String {
    match v {
        Value::Real(f) if f.is_infinite() => {
            let sign = if *f < 0.0 { "-" } else { "" };
            format!("{sign}9.0e+999")
        }
        Value::List(items)
            if items
                .iter()
                .all(|x| matches!(x, Value::Real(_) | Value::Integer(_))) =>
        {
            numbers_text(items)
        }
        v => serde_json::to_string(&v.to_json()).expect("a JSON value has text"),
    }
}

/// The blob that `humemdb_vector_blob` packs a list of integers and reals to: 32-bit floats in
/// machine byte order. `None` unless the list is a whole vector (not empty, `dimensions` of them
/// when declared, every one a finite 32-bit float), so that anything `humemdb_vector_blob`
/// refuses is sent as text and refused with its own message (#490).
pub(crate) fn vector_blob(v: &Value, dimensions: Option<i64>) -> Option<Vec<u8>> {
    // a vector buffer is already the blob: `humemdb_vector_blob` checks its length and values
    // and names the fix, so it is never sent as the JSON list of its bytes (`vector($v, n, FLOAT32)`, #488)
    if let Value::Blob(b) = v {
        return Some(b.clone());
    }
    let Value::List(items) = v else { return None };
    if items.is_empty() || dimensions.is_some_and(|d| d != items.len() as i64) {
        return None;
    }
    let mut out = Vec::with_capacity(items.len() * 4);
    for x in items {
        let given = match x {
            Value::Integer(i) => *i as f64,
            Value::Real(f) => *f,
            _ => return None,
        };
        let n = given as f32;
        // a number that is whole only once narrowed goes as text: an int8, uint8, or bit column refuses it
        if !n.is_finite() || (n.fract() == 0.0 && f64::from(n) != given) {
            return None;
        }
        out.extend_from_slice(&n.to_le_bytes());
    }
    Some(out)
}

/// The JSON text of a list of integers and reals, written straight into one buffer: `to_json`
/// builds a `serde_json::Value` for every element first, and `Display` writes through a
/// `fmt::Write` adapter, which together cost about 100 us for a vector of 1,536 values (#490).
/// The text is the same: a real that JSON has no number for (not a number) is `null`.
fn numbers_text(items: &[Value]) -> String {
    let mut out = Vec::with_capacity(items.len() * 12 + 2);
    out.push(b'[');
    for (i, x) in items.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        match x {
            Value::Integer(n) => serde_json::to_writer(&mut out, n),
            Value::Real(f) => serde_json::to_writer(&mut out, f),
            _ => unreachable!("the caller kept integers and reals"),
        }
        .expect("a number has text");
    }
    out.push(b']');
    String::from_utf8(out).expect("JSON text is UTF-8")
}

/// `v` with the entries of its maps that are null removed, in maps only and not in lists, as
/// `json_patch` removes them (RFC 7396).
pub(crate) fn drop_nulls(v: Value) -> Value {
    match v {
        Value::Map(m) => Value::Map(
            m.into_iter()
                .filter(|(_, x)| *x != Value::Null)
                .map(|(k, x)| (k, drop_nulls(x)))
                .collect(),
        ),
        v => v,
    }
}

/// A [`Value`] read from JSON text straight into its maps and lists, with no `serde_json::Value`
/// between: a node of 200,000 rows read through that tree took 0.9 µs each (#161). Numbers read
/// as [`Value::from_json`] reads them: an integer that fits 64 bits, else a float.
struct Read(Value);

impl<'de> serde::Deserialize<'de> for Read {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Read, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Value;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("JSON")
            }
            fn visit_bool<E>(self, b: bool) -> Result<Value, E> {
                Ok(Value::Boolean(b))
            }
            fn visit_i64<E>(self, i: i64) -> Result<Value, E> {
                Ok(Value::Integer(i))
            }
            fn visit_u64<E>(self, u: u64) -> Result<Value, E> {
                Ok(i64::try_from(u).map_or(Value::Real(u as f64), Value::Integer))
            }
            fn visit_f64<E>(self, f: f64) -> Result<Value, E> {
                Ok(Value::Real(f))
            }
            fn visit_str<E>(self, s: &str) -> Result<Value, E> {
                Ok(Value::Text(s.to_owned()))
            }
            fn visit_string<E>(self, s: String) -> Result<Value, E> {
                Ok(Value::Text(s))
            }
            fn visit_unit<E>(self) -> Result<Value, E> {
                Ok(Value::Null)
            }
            fn visit_none<E>(self) -> Result<Value, E> {
                Ok(Value::Null)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
                let mut items = Vec::with_capacity(a.size_hint().unwrap_or(0).min(4096));
                while let Some(Read(v)) = a.next_element()? {
                    items.push(v);
                }
                Ok(Value::List(items))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
                let mut map = BTreeMap::new();
                while let Some((k, Read(v))) = a.next_entry::<String, Read>()? {
                    map.insert(k, v);
                }
                Ok(Value::Map(map))
            }
        }
        d.deserialize_any(V).map(Read)
    }
}

/// The value of the JSON text of a result, or `None` when it is not JSON. SQLite writes an
/// infinite float as `9.0e+999`, a number too large for `serde_json`, so such a text is read
/// twice, with two stand-ins for each such number: where the two readings differ stood an
/// infinity.
pub(crate) fn from_json_text(text: &[u8]) -> Option<Value> {
    if let Ok(Read(v)) = serde_json::from_slice(text) {
        return Some(v);
    }
    let read = |stand_in: u8| -> Option<serde_json::Value> {
        // Plain: a map that has serde_json's raw-value marker as a key stays a map
        serde_json::from_slice::<crate::import::Plain>(&without_infinities(text, stand_in)?)
            .ok()
            .map(|p| p.0)
    };
    Some(with_infinities(read(b'1')?, read(b'2')?))
}

/// `text` with each number outside a string that reads as an infinity replaced by the digit
/// `stand_in` with its sign, or `None` when there is no such number.
fn without_infinities(text: &[u8], stand_in: u8) -> Option<Vec<u8>> {
    let numeric = |c: &u8| c.is_ascii_digit() || b"+-.eE".contains(c);
    let mut out = Vec::with_capacity(text.len());
    let (mut i, mut in_string, mut found) = (0, false, false);
    while i < text.len() {
        let c = text[i];
        if in_string {
            // an escape takes the byte after it, a quote too
            let n = if c == b'\\' { 2 } else { 1 };
            out.extend_from_slice(&text[i..(i + n).min(text.len())]);
            in_string = c != b'"';
            i += n;
        } else if c == b'-' || c.is_ascii_digit() {
            let n = text[i..].iter().take_while(|c| numeric(c)).count();
            let token = &text[i..i + n];
            let infinite = std::str::from_utf8(token)
                .ok()
                .and_then(|t| t.parse::<f64>().ok())
                .is_some_and(f64::is_infinite);
            if infinite {
                found = true;
                if c == b'-' {
                    out.push(b'-');
                }
                out.push(stand_in);
            } else {
                out.extend_from_slice(token);
            }
            i += n;
        } else {
            in_string = c == b'"';
            out.push(c);
            i += 1;
        }
    }
    found.then_some(out)
}

/// The value of two readings of one JSON text that differ only where an infinity stood.
fn with_infinities(a: serde_json::Value, b: serde_json::Value) -> Value {
    use serde_json::Value as J;
    match (a, b) {
        (J::Number(a), J::Number(b)) if a != b => {
            let negative = a.as_i64().is_some_and(|n| n < 0);
            Value::Real(if negative {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            })
        }
        (J::Array(a), J::Array(b)) => Value::List(
            a.into_iter()
                .zip(b)
                .map(|(a, b)| with_infinities(a, b))
                .collect(),
        ),
        (J::Object(a), J::Object(b)) => Value::Map(
            a.into_iter()
                .zip(b)
                .map(|((k, a), (_, b))| (k, with_infinities(a, b)))
                .collect(),
        ),
        (a, _) => Value::from_json(a),
    }
}

/// Check one parameter of a Cypher statement, inside lists and maps too: its dates and
/// datetimes, and its floats that are not finite.
pub(crate) fn check_parameter(name: &str, v: &Value) -> crate::Result<()> {
    check_value(name, v, false)
}

/// [`check_parameter`] for a value, which is `nested` when a list or a map holds it.
fn check_value(name: &str, v: &Value, nested: bool) -> crate::Result<()> {
    let refused = |fix: String| crate::Error::Refused {
        feature: "read.params".to_owned(),
        fix,
    };
    let bad = |what: &str, text: &str, why: &str| crate::Error::Statement {
        code: "Neo.ClientError.Statement.ArgumentError".to_owned(),
        message: format!("${name}: {text:?} is not {what}: {why}"),
    };
    match v {
        // SQLite stores NaN as NULL (#215)
        Value::Real(f) if f.is_nan() => Err(refused(format!(
            "pass null or a number as ${name}: it holds NaN, which SQLite stores as null"
        ))),
        // JSON, which carries a list or a map to SQLite, has no infinity (#215)
        Value::Real(f) if nested && f.is_infinite() => Err(refused(format!(
            "pass null or a finite number in ${name}: it holds an infinite float in a list or a map, which would arrive as null"
        ))),
        Value::Date(s) if !is_date(s.as_bytes()) => Err(bad("a date", s, "write it as 2026-01-31")),
        Value::DateTime(s) => match fraction_of_datetime(s.as_bytes()) {
            None => Err(bad(
                "a datetime",
                s,
                "write it as 2026-01-31T09:30:00, with an optional fraction and offset",
            )),
            Some(f) if f.iter().skip(6).any(|d| *d != b'0') => Err(bad(
                "a datetime that HumemDB takes",
                s,
                "it is finer than a microsecond, so round it to six fraction digits",
            )),
            Some(_) if temporal::parameter_text(s).is_none() => Err(bad(
                "a datetime that HumemDB takes",
                s,
                "its offset must be at most 18 hours, and its instant in the years 0000 to 9999",
            )),
            Some(_) => Ok(()),
        },
        Value::List(items) => {
            // a datetime with an offset and one without are two kinds
            let kind = |v: &Value| {
                let zoned = matches!(v, Value::DateTime(s) if temporal::has_offset(s));
                (std::mem::discriminant(v), zoned)
            };
            let mut present = items.iter().filter(|v| !matches!(v, Value::Null));
            if let Some(first) = present.next() {
                let temporal = |v: &Value| matches!(v, Value::Date(_) | Value::DateTime(_));
                // Only a top-level UNWIND parameter can have several temporal forms.
                // The resolver checks its use after the program cache sees the list type.
                let dated = temporal(first);
                if present
                    .any(|v| temporal(v) != dated || (nested && dated && kind(v) != kind(first)))
                {
                    return Err(crate::Error::Refused {
                        feature: "read.temporal".to_owned(),
                        fix: format!(
                            "pass ${name} as a list of values of one type: a list that mixes dates or datetimes with other values is not supported"
                        ),
                    });
                }
            }
            items.iter().try_for_each(|x| check_value(name, x, true))
        }
        Value::Map(m) => m.values().try_for_each(|x| check_value(name, x, true)),
        _ => Ok(()),
    }
}

/// A list, a map, or a node parameter reaches SQLite as JSON, which has no bytes: they would
/// arrive as a list of numbers. So bytes (a float32 array too) may stand only where the statement
/// writes them, never under a path that it reads ([`humemdb_cypher::Parameter::reads`], #954).
pub(crate) fn check_read_bytes(p: &humemdb_cypher::Parameter, v: &Value) -> crate::Result<()> {
    fn holds(v: &Value) -> bool {
        match v {
            Value::Blob(_) => true,
            Value::List(items) => items.iter().any(holds),
            Value::Map(m) => m.values().any(holds),
            Value::Entity(e) => e.properties().any(|(_, x)| holds(x)),
            _ => false,
        }
    }
    fn read(v: &Value, path: &[Option<String>], deep: bool) -> bool {
        let Some((step, rest)) = path.split_first() else {
            return matches!(v, Value::Blob(_)) || (deep && holds(v));
        };
        match (v, step) {
            (Value::List(items), None) => items.iter().any(|x| read(x, rest, deep)),
            // a list on the way to a key stands for each of its elements
            (Value::List(items), Some(_)) => items.iter().any(|x| read(x, path, deep)),
            // `UNWIND` of what is no list gives that value
            (_, None) => read(v, rest, deep),
            (Value::Map(m), Some(key)) => m.get(key).is_some_and(|x| read(x, rest, deep)),
            (Value::Entity(e), Some(key)) => {
                e.properties().any(|(k, x)| k == key && read(x, rest, deep))
            }
            _ => false,
        }
    }
    // a single value of bytes that is compared or returned is bound as a blob
    let bound =
        |r: &humemdb_cypher::Read| r.deep && r.path.is_empty() && matches!(v, Value::Blob(_));
    if !p
        .reads
        .iter()
        .any(|r| !bound(r) && read(v, &r.path, r.deep))
    {
        return Ok(());
    }
    Err(crate::Error::Refused {
        feature: "read.params".to_owned(),
        fix: format!(
            "pass the bytes as a parameter of their own, as in {{hash: $h}}: the statement reads \
             bytes, or a float32 array, inside ${}, which would arrive as a list of numbers. A \
             list, map, or node parameter may hold them only as values that are written",
            p.name
        ),
    })
}

/// A map (with `list`, a list of one) with bytes under each of the `keys` that hold something
/// else in `v`: what [`check_read_bytes`] says of it is what it would say of the bytes that are
/// asked for.
pub(crate) fn with_bytes(v: &Value, list: bool, keys: &[String]) -> Value {
    let maps = match v {
        Value::List(items) => items.as_slice(),
        v => std::slice::from_ref(v),
    };
    let other = |k: &&String| {
        maps.iter().any(|m| {
            matches!(m, Value::Map(m) if m.get(*k).is_some_and(|x| !matches!(x, Value::Null | Value::Blob(_))))
        })
    };
    let map = Value::Map(
        keys.iter()
            .filter(other)
            .map(|k| (k.clone(), Value::Blob(Vec::new())))
            .collect(),
    );
    if list { Value::List(vec![map]) } else { map }
}

/// What `humemdb_cypher::ParameterCheck::MapEntries` asks of a parameter's value: whether it is
/// null, or a map (with `list`, a list of maps and nulls), and whether a value under one of
/// `keys` holds a date, a datetime, or bytes that its property does not take, or is something
/// else than the bytes that a key of `bytes` takes.
pub(crate) fn checked_maps(
    v: &Value,
    list: bool,
    keys: &[String],
    bytes: &[String],
    vectors: &[String],
) -> CheckedValue {
    fn unkept(v: &Value) -> Option<Unkept> {
        match v {
            Value::Date(_) | Value::DateTime(_) => Some(Unkept::Temporal),
            Value::Blob(_) => Some(Unkept::Bytes),
            Value::List(items) => items.iter().find_map(unkept),
            Value::Map(m) => m.values().find_map(unkept),
            _ => None,
        }
    }
    let maps = match v {
        Value::Null => return CheckedValue::Null,
        Value::List(items) if list => items.as_slice(),
        Value::Map(_) if !list => std::slice::from_ref(v),
        _ => return CheckedValue::Other,
    };
    let under = |key: &String, v: &Value| match (bytes.contains(key), vectors.contains(key)) {
        (true, false) => match v {
            Value::Null | Value::Blob(_) => None,
            _ => Some(Unkept::NotBytes),
        },
        (true, true) => (*v != Value::Null).then_some(Unkept::TwoKinds),
        (false, true) if matches!(v, Value::Blob(_)) => {
            matches!(v, Value::Blob(b) if !b.is_empty() && form::dimensions(b).is_none())
                .then_some(Unkept::NotFloats)
        }
        _ => unkept(v),
    };
    let mut found = None;
    for map in maps {
        match map {
            Value::Null => {}
            Value::Map(m) => {
                found = found.or_else(|| keys.iter().find_map(|k| under(k, m.get(k)?)));
            }
            _ => return CheckedValue::Other,
        }
    }
    CheckedValue::Maps(found)
}

/// A parameter's maps with the bytes under the keys of `vectors` as the lists of the
/// numbers they are, which is how JSON text carries a vector to the SQL that reads the key
/// (#943). `None` when no map holds bytes there.
pub(crate) fn unpacked_vectors(v: &Value, vectors: &[String]) -> Option<Value> {
    let holds = |map: &Value| matches!(map, Value::Map(m) if vectors.iter().any(|k| matches!(m.get(k), Some(Value::Blob(_)))));
    let unpack = |map: &Value| {
        let mut map = map.clone();
        if let Value::Map(m) = &mut map {
            for key in vectors {
                if let Some(v) = m.get_mut(key)
                    && let Value::Blob(b) = v
                {
                    *v = Value::List(
                        form::decode(b)
                            .unwrap_or_default()
                            .into_iter()
                            .map(|x| Value::Real(x.into()))
                            .collect(),
                    );
                }
            }
        }
        map
    };
    match v {
        Value::List(items) => items
            .iter()
            .any(holds)
            .then(|| Value::List(items.iter().map(unpack).collect())),
        map => holds(map).then(|| unpack(map)),
    }
}

/// A parameter of a Cypher statement as it is bound: each datetime, inside lists and maps too, as
/// [`temporal::parameter_text`] writes it, so that SQLite's text comparison orders it as Cypher
/// does. The value has passed [`check_parameter`].
pub(crate) fn bound(v: &Value) -> Cow<'_, Value> {
    fn holds_a_datetime(v: &Value) -> bool {
        match v {
            // a returned node passed back is the map it stands for
            Value::DateTime(_) | Value::Entity(_) => true,
            Value::List(items) => items.iter().any(holds_a_datetime),
            Value::Map(m) => m.values().any(holds_a_datetime),
            _ => false,
        }
    }
    fn rewrite(v: &Value) -> Value {
        match v {
            Value::DateTime(s) => {
                Value::DateTime(temporal::parameter_text(s).unwrap_or_else(|| s.clone()))
            }
            Value::List(items) => Value::List(items.iter().map(rewrite).collect()),
            Value::Map(m) => Value::Map(m.iter().map(|(k, x)| (k.clone(), rewrite(x))).collect()),
            Value::Entity(e) => rewrite(&Value::Map(e.to_map())),
            v => v.clone(),
        }
    }
    if holds_a_datetime(v) {
        Cow::Owned(rewrite(v))
    } else {
        Cow::Borrowed(v)
    }
}

/// A result value with each key of a datetime parameter back as the datetime.
pub(crate) fn restore(v: Value) -> Value {
    match v {
        Value::Text(s) => Value::Text(temporal::restore(&s).unwrap_or(s)),
        Value::List(items) => Value::List(items.into_iter().map(restore).collect()),
        Value::Map(m) => Value::Map(m.into_iter().map(|(k, x)| (k, restore(x))).collect()),
        v => v,
    }
}

/// The number that `digits` ASCII digits spell.
fn number(digits: &[u8]) -> Option<u32> {
    digits.iter().try_fold(0, |n, d| {
        d.is_ascii_digit().then(|| n * 10 + u32::from(d - b'0'))
    })
}

/// Whether `s` is `YYYY-MM-DD` and names a day of the calendar.
fn is_date(s: &[u8]) -> bool {
    if s.len() != 10 || s[4] != b'-' || s[7] != b'-' {
        return false;
    }
    let (Some(y), Some(m), Some(d)) = (number(&s[..4]), number(&s[5..7]), number(&s[8..])) else {
        return false;
    };
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&d)
}

/// `hh:mm` at the start of `s`, within a day.
fn is_hours_minutes(s: &[u8]) -> bool {
    s.len() >= 5
        && s[2] == b':'
        && number(&s[..2]).is_some_and(|h| h < 24)
        && number(&s[3..5]).is_some_and(|m| m < 60)
}

/// A fraction of a second at the start of `s` (`.123`): its digits and what follows. No fraction
/// gives no digits; a point without a digit gives `None`.
fn fraction(s: &[u8]) -> Option<(&[u8], &[u8])> {
    let Some(rest) = s.strip_prefix(b".") else {
        return Some((&[], s));
    };
    let n = rest.iter().take_while(|d| d.is_ascii_digit()).count();
    (n > 0).then(|| rest.split_at(n))
}

/// The fraction digits of the datetime `s`, `YYYY-MM-DDThh:mm:ss[.f][Z|+hh:mm[:ss[.f]]]`, or
/// `None` when it is not one.
fn fraction_of_datetime(s: &[u8]) -> Option<&[u8]> {
    if s.len() < 19 || !is_date(&s[..10]) || s[10] != b'T' || !is_hours_minutes(&s[11..16]) {
        return None;
    }
    if s[16] != b':' || number(&s[17..19]).is_none_or(|x| x > 59) {
        return None;
    }
    let (digits, zone) = fraction(&s[19..])?;
    let zone_ok = match zone {
        [] | [b'Z'] => true,
        [b'+' | b'-', offset @ ..] if is_hours_minutes(offset) => match &offset[5..] {
            [] => true,
            // Python writes the seconds of an offset when it has them (local mean time)
            [b':', a, b, rest @ ..] => {
                number(&[*a, *b]).is_some_and(|x| x < 60)
                    && fraction(rest).is_some_and(|(_, end)| end.is_empty())
            }
            _ => false,
        },
        _ => false,
    };
    zone_ok.then_some(digits)
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Value::Integer(v)
    }
}

impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Value::Integer(v.into())
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Value::Real(v)
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Value::Boolean(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::Text(v.to_owned())
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Value::Text(v)
    }
}

impl From<Vec<u8>> for Value {
    fn from(v: Vec<u8>) -> Self {
        Value::Blob(v)
    }
}

impl From<Vec<Value>> for Value {
    fn from(v: Vec<Value>) -> Self {
        Value::List(v)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map_or(Value::Null, Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_raw_value_marker_key_next_to_an_infinity_stays_a_key() {
        let key = "$serde_json::private::RawValue";
        let text = format!("[{{\"{key}\":\"0\"}},9.0e+999]");
        let map = [(key.to_owned(), Value::Text("0".into()))].into();
        assert_eq!(
            from_json_text(text.as_bytes()),
            Some(Value::List(vec![
                Value::Map(map),
                Value::Real(f64::INFINITY)
            ]))
        );
    }

    #[test]
    fn a_list_of_numbers_has_the_text_of_its_json_value() {
        let lists = [
            vec![],
            vec![
                Value::Integer(-3),
                Value::Integer(i64::MAX),
                Value::Integer(0),
            ],
            vec![
                Value::Real(0.1),
                Value::Real(-1.5e300),
                Value::Real(1.0),
                Value::Real(5e-324),
            ],
            vec![
                Value::Real(f64::NAN),
                Value::Real(f64::INFINITY),
                Value::Integer(7),
            ],
            vec![Value::Real(f64::from(0.1_f32)), Value::Real(-0.0)],
        ];
        for items in lists {
            let v = Value::List(items);
            assert_eq!(json_text(&v), v.to_json().to_string(), "{v:?}");
        }
    }

    #[test]
    fn a_list_with_anything_else_keeps_the_general_path() {
        let v = Value::List(vec![
            Value::Integer(1),
            Value::Text("a\"b".into()),
            Value::Null,
        ]);
        assert_eq!(json_text(&v), r#"[1,"a\"b",null]"#);
        let v = Value::List(vec![
            Value::List(vec![Value::Real(0.5)]),
            Value::Boolean(true),
        ]);
        assert_eq!(json_text(&v), "[[0.5],true]");
    }

    #[test]
    fn only_a_whole_finite_vector_of_numbers_is_a_blob() {
        let l = |x: &[Value]| Value::List(x.to_vec());
        let (r, n) = (Value::Real, Value::Integer);
        let bytes = |f: &[f32]| f.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<u8>>();
        assert_eq!(
            vector_blob(&l(&[r(0.5), n(2)]), Some(2)),
            Some(bytes(&[0.5, 2.0]))
        );
        assert_eq!(
            vector_blob(&l(&[r(0.5), n(2)]), None),
            Some(bytes(&[0.5, 2.0]))
        );
        assert_eq!(vector_blob(&l(&[r(0.5), n(2)]), Some(3)), None, "length");
        assert_eq!(vector_blob(&l(&[]), None), None, "empty");
        assert_eq!(vector_blob(&l(&[r(f64::NAN)]), None), None, "NaN");
        assert_eq!(vector_blob(&l(&[r(f64::INFINITY)]), None), None, "inf");
        assert_eq!(
            vector_blob(&l(&[r(1e300)]), None),
            None,
            "too big for 32 bits"
        );
        assert_eq!(
            vector_blob(&l(&[Value::Text("1".into())]), None),
            None,
            "text"
        );
        assert_eq!(vector_blob(&l(&[Value::Null]), None), None, "null");
        assert_eq!(vector_blob(&l(&[l(&[r(1.0)])]), None), None, "nested");
        assert_eq!(
            vector_blob(&Value::Blob(vec![0; 4]), None),
            Some(vec![0; 4]),
            "a buffer is already the blob; humemdb_vector_blob checks it (#488)"
        );
        assert_eq!(vector_blob(&Value::Text("[1]".into()), None), None, "text");
    }
}
