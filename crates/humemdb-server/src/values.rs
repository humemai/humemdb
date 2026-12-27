//! The values of the design in JSON, the same in both directions: a value that JSON holds exactly
//! is plain JSON, any other one an object with one key that starts with `$`.

use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use humemdb::{CellRef, Type, Value};
use serde_json::{Map, Number, Value as Json};

/// The largest integer that every JSON reader holds exactly.
const EXACT: u64 = 1 << 53;

/// About how many bytes a value takes in memory.
pub fn size(value: &Value) -> usize {
    size_of::<Value>()
        + match value {
            Value::Text(t) | Value::Date(t) | Value::DateTime(t) => t.len(),
            Value::Blob(b) => b.len(),
            Value::List(items) => items.iter().map(size).sum(),
            Value::Map(m) => m.iter().map(|(k, v)| k.len() + size(v)).sum(),
            Value::Entity(e) => e.to_map().iter().map(|(k, v)| k.len() + size(v)).sum(),
            _ => 0,
        }
}

/// What stands for `{"$step": n, "column": name}` in a batch.
pub type Step<'a> = &'a dyn Fn(u64, &str) -> Result<Value, String>;

/// A parameter from JSON.
pub fn decode(json: Json, step: Option<Step<'_>>) -> Result<Value, String> {
    Ok(match json {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Boolean(b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Integer(i),
            None if n.is_f64() => Value::Real(n.as_f64().expect("a float")),
            None => return Err(format!("{n} does not fit in a 64-bit integer")),
        },
        Json::String(s) => Value::Text(s),
        Json::Array(a) => Value::List(
            a.into_iter()
                .map(|x| decode(x, step))
                .collect::<Result<_, _>>()?,
        ),
        Json::Object(o) if o.keys().any(|k| k.starts_with('$')) => tagged(o, step)?,
        Json::Object(o) => map(o, step)?,
    })
}

fn map(o: Map<String, Json>, step: Option<Step<'_>>) -> Result<Value, String> {
    o.into_iter()
        .map(|(k, v)| Ok((k, decode(v, step)?)))
        .collect::<Result<BTreeMap<_, _>, String>>()
        .map(Value::Map)
}

fn tagged(mut o: Map<String, Json>, step: Option<Step<'_>>) -> Result<Value, String> {
    if o.contains_key("$step") {
        let Some(step) = step else {
            return Err("$step stands only in the parameters of /v1/batch".to_owned());
        };
        return match (
            o.len(),
            o["$step"].as_u64(),
            o.get("column").and_then(Json::as_str),
        ) {
            (2, Some(n), Some(column)) => step(n, column),
            _ => Err(r#"write a step as {"$step": 0, "column": "id"}"#.to_owned()),
        };
    }
    let one = if o.len() == 1 {
        let key = o.keys().next().expect("one key").clone();
        o.remove(&key).map(|v| (key, v))
    } else {
        None
    };
    let wrong = || {
        "an object with a key that starts with $ is one of $int, $float, $bytes, $vector, $date, \
         $datetime, and $map, alone and with a value of its type; a map with such a key is written \
         {\"$map\": {...}}"
            .to_owned()
    };
    let Some((key, value)) = one else {
        return Err(wrong());
    };
    match (key.as_str(), value) {
        ("$int", Json::String(s)) => s
            .parse()
            .map(Value::Integer)
            .map_err(|_| format!("$int {s:?} is not a 64-bit integer")),
        ("$float", Json::String(s)) => match s.parse::<f64>() {
            // NaN would be stored as null
            Ok(f) if !f.is_nan() => Ok(Value::Real(f)),
            _ => Err(format!("$float {s:?} is not a float that can be stored")),
        },
        ("$bytes", Json::String(s)) => STANDARD
            .decode(s)
            .map(Value::Blob)
            .map_err(|e| format!("$bytes is not base64: {e}")),
        ("$vector", Json::Array(a)) => {
            let mut bytes = Vec::with_capacity(a.len() * 4);
            for x in a {
                let f = x.as_f64().map(|f| f as f32).filter(|f| f.is_finite());
                let f = f.ok_or_else(|| format!("$vector takes finite 32-bit floats, not {x}"))?;
                bytes.extend_from_slice(&f.to_le_bytes());
            }
            Ok(Value::Blob(bytes))
        }
        ("$date", Json::String(s)) => Ok(Value::Date(s)),
        ("$datetime", Json::String(s)) => Ok(Value::DateTime(s)),
        ("$map", Json::Object(m)) => map(m, step),
        _ => Err(wrong()),
    }
}

/// A value of a result. `kind` is the type of its column (Cypher only).
pub fn encode(v: CellRef<'_>, kind: Option<&Type>) -> Json {
    match v {
        CellRef::Null => Json::Null,
        CellRef::Boolean(b) => Json::Bool(b),
        CellRef::Integer(i) if i.unsigned_abs() <= EXACT => Json::from(i),
        CellRef::Integer(i) => one("$int", Json::String(i.to_string())),
        CellRef::Real(f) => real(f),
        CellRef::Text(s) => match kind {
            Some(Type::Date) => one("$date", s.into()),
            Some(Type::DateTime | Type::LocalDateTime) => one("$datetime", s.into()),
            _ => s.into(),
        },
        CellRef::Date(s) => one("$date", s.into()),
        CellRef::DateTime(s) => one("$datetime", s.into()),
        CellRef::Blob(b) => one("$bytes", STANDARD.encode(b).into()),
        CellRef::Other(v) => other(v, kind),
    }
}

fn other(v: &Value, kind: Option<&Type>) -> Json {
    let plain = |x: &Value| encode(x.into(), None);
    match v {
        Value::List(items) if kind == Some(&Type::Vector) => {
            vector(items).unwrap_or_else(|| Json::Array(items.iter().map(plain).collect()))
        }
        Value::List(items) => {
            let each = match kind {
                Some(Type::List(t)) => Some(&**t),
                _ => None,
            };
            Json::Array(items.iter().map(|x| encode(x.into(), each)).collect())
        }
        Value::Map(m) => {
            // how the engine writes a date inside a map; a map of the caller's may have the key too
            if let (1, Some((k, Value::Text(s)))) = (m.len(), m.iter().next())
                && matches!(s.as_bytes(), [_, _, _, _, b'-', _, _, b'-', ..])
            {
                match k.as_str() {
                    "$date" => return one("$date", s.clone().into()),
                    "$datetime" | "$localdatetime" => return one("$datetime", s.clone().into()),
                    _ => {}
                }
            }
            let object = Json::Object(m.iter().map(|(k, v)| (k.clone(), plain(v))).collect());
            if m.keys().any(|k| k.starts_with('$')) {
                one("$map", object)
            } else {
                object
            }
        }
        Value::Entity(e) => other(&Value::Map(e.to_map()), None),
        v => encode(v.into(), kind),
    }
}

/// `{"$vector": [...]}` with the shortest text of each 32-bit float (`0.1`, not
/// `0.10000000149011612`).
fn vector(items: &[Value]) -> Option<Json> {
    let numbers = items
        .iter()
        .map(|x| {
            let f = match x {
                Value::Real(f) => *f as f32,
                Value::Integer(i) => *i as f32,
                _ => return None,
            };
            Number::from_f64(f.to_string().parse().ok()?).map(Json::Number)
        })
        .collect::<Option<Vec<_>>>()?;
    Some(one("$vector", Json::Array(numbers)))
}

/// A finite float keeps its point (`1.0`), so that it stays apart from the integer `1`.
fn real(f: f64) -> Json {
    match Number::from_f64(f) {
        Some(n) => Json::Number(n),
        None if f.is_nan() => one("$float", "NaN".into()),
        None if f > 0.0 => one("$float", "Infinity".into()),
        None => one("$float", "-Infinity".into()),
    }
}

fn one(key: &str, value: Json) -> Json {
    Json::Object(Map::from_iter([(key.to_owned(), value)]))
}

/// Refuse an integer that does not fit in 64 bits before JSON reading turns it into a float
/// without a word.
pub fn check_integers(body: &[u8]) -> Result<(), String> {
    let mut i = 0;
    while i < body.len() {
        match body[i] {
            b'"' => {
                i += 1;
                while i < body.len() && body[i] != b'"' {
                    i += 1 + usize::from(body[i] == b'\\');
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < body.len()
                    && matches!(body[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                let text = std::str::from_utf8(&body[start..i]).expect("ASCII");
                if !text.contains(['.', 'e', 'E'])
                    && text.len() > 18
                    && text.parse::<i64>().is_err()
                {
                    return Err(format!(
                        "{text} does not fit in a 64-bit integer; for a float, write it with a point"
                    ));
                }
            }
            _ => i += 1,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_big_integer_is_refused_only_as_a_number() {
        assert!(
            check_integers(br#"{"a": 9223372036854775807, "b": "99999999999999999999 \" 1"}"#)
                .is_ok()
        );
        assert!(check_integers(b"[1e300, 100000000000000000000.0]").is_ok());
        assert!(check_integers(b"[9223372036854775808]").is_err());
        assert!(check_integers(b"[100000000000000000000]").is_err());
        assert!(check_integers(b"\"unterminated \\").is_ok());
    }
}
