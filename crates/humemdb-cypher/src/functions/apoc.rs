//! The few functions of APOC Core that are built (#1285), with its names and its answers and
//! code of HumemDB's own. The answers are those of Neo4j 2026.10.2 with APOC Core.
//!
//! Each takes one argument, the JSON array of the function's arguments, so that a list, a map,
//! a string, and a boolean arrive as what they are. A result keeps the text of every value that
//! it takes over, so a number stays written as it was and a tagged date stays tagged.

use super::json::{self, Value};
use super::{Arg, Out, Raised, float_text, int_equals_real, refused, type_error};
use std::collections::HashSet;

/// Neo4j's code for a function of APOC that fails, as on a null map.
const CALL_FAILED: &str = "Neo.ClientError.Procedure.ProcedureCallFailed";

fn failed(message: String) -> Raised {
    Raised {
        code: CALL_FAILED,
        message,
    }
}

/// The text of each argument.
fn arguments<'a>(a: Arg<'a>) -> Result<Vec<&'a str>, Raised> {
    match a {
        Arg::Text(t) => items(t, '[').ok_or_else(|| type_error("the arguments are no JSON array")),
        _ => Err(type_error("the arguments are no JSON array")),
    }
}

/// The text of each element of a list (`open` is `[`) or of each `"key":value` of a map
/// (`open` is `{`); `None` for text that is something else.
fn items(text: &str, open: char) -> Option<Vec<&str>> {
    let close = if open == '[' { ']' } else { '}' };
    let mut inner = text.trim().strip_prefix(open)?.strip_suffix(close)?.trim();
    let mut out = Vec::new();
    while !inner.is_empty() {
        // the last element has no comma after it
        let end = json::element_end(inner.as_bytes()).unwrap_or(inner.len());
        out.push(inner[..end].trim());
        inner = inner.get(end + 1..).unwrap_or("").trim_start();
    }
    Some(out)
}

/// The keys and value texts of a map, or the error that `name` raises for what is none.
fn entries<'a>(name: &str, text: &'a str) -> Result<Vec<(String, &'a str, &'a str)>, Raised> {
    if text == "null" {
        return Err(failed(format!(
            "{name}() takes a map, not null: give an empty map where there is none, as in coalesce(m, {{}})"
        )));
    }
    items(text, '{')
        .ok_or_else(|| type_error(&format!("{name}() takes a map")))?
        .into_iter()
        .map(|entry| {
            let end = key_end(entry).ok_or_else(|| type_error(&format!("{name}() takes a map")))?;
            let Value::Text(key) = json::parse(&entry[..end]).map_err(refused)? else {
                return Err(type_error(&format!("{name}() takes a map")));
            };
            let value = entry[end..].trim_start().strip_prefix(':').unwrap_or("");
            Ok((key, value.trim_start(), entry))
        })
        .collect()
}

/// The position after the closing quote of the key that `entry` starts with.
fn key_end(entry: &str) -> Option<usize> {
    let mut escaped = false;
    for (i, b) in entry.bytes().enumerate().skip(1) {
        match b {
            _ if escaped => escaped = false,
            b'\\' => escaped = true,
            b'"' => return Some(i + 1),
            _ => {}
        }
    }
    None
}

/// The elements of a list, or the error that `name` raises for what is none.
fn elements<'a>(name: &str, text: &'a str) -> Result<Vec<&'a str>, Raised> {
    items(text, '[').ok_or_else(|| type_error(&format!("{name}() takes a list")))
}

/// A list of keys or values that is not null.
fn given<'a>(name: &str, what: &str, text: &'a str) -> Result<Vec<&'a str>, Raised> {
    if text == "null" {
        return Err(failed(format!(
            "{name}() takes a list of {what}, not null: give an empty list, []"
        )));
    }
    elements(name, text)
}

/// The keys that `name` removes. A null among them names no key.
fn keys(name: &str, text: &str) -> Result<HashSet<String>, Raised> {
    let mut out = HashSet::new();
    for key in given(name, "keys", text)? {
        match json::parse(key).map_err(refused)? {
            Value::Text(k) => {
                out.insert(k);
            }
            Value::Null => {}
            _ => return Err(type_error(&format!("{name}() takes keys that are strings"))),
        }
    }
    Ok(out)
}

fn joined(open: char, parts: &[impl AsRef<str>]) -> String {
    let mut out = String::from(open);
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(part.as_ref());
    }
    out.push(if open == '[' { ']' } else { '}' });
    out
}

/// `apoc.map.removeKeys(map, keys, {recursive})`.
pub(super) fn remove_keys(a: Arg<'_>) -> Result<Out, Raised> {
    let name = "apoc.map.removeKeys";
    let args = arguments(a)?;
    let [map, remove, recursive] = args[..] else {
        return Err(type_error("apoc.map.removeKeys() takes a map and keys"));
    };
    let remove = keys(name, remove)?;
    let left = without(name, map, &remove, recursive == "true", 0)?;
    Ok(Out::Text(joined('{', &left)))
}

/// The entries of `map` without the keys `remove`. With `recursive`, maps inside are treated
/// alike, also those that are elements of a list but not those of a list inside a list; a map
/// or a list that is empty then goes too.
fn without(
    name: &str,
    map: &str,
    remove: &HashSet<String>,
    recursive: bool,
    depth: usize,
) -> Result<Vec<String>, Raised> {
    if depth > json::MAX_DEPTH {
        return Err(refused("a map nested deeper than 1000 levels is not read"));
    }
    let mut out = Vec::new();
    for (key, value, entry) in entries(name, map)? {
        if remove.contains(&key) {
            continue;
        }
        let label = &entry[..entry.len() - value.len()];
        let inner = |m: &str| without(name, m, remove, true, depth + 1);
        if recursive && value.starts_with('{') {
            let left = inner(value)?;
            if !left.is_empty() {
                out.push(format!("{label}{}", joined('{', &left)));
            }
        } else if recursive && value.starts_with('[') {
            let mut list = Vec::new();
            for item in elements(name, value)? {
                if !item.starts_with('{') {
                    list.push(item.to_owned());
                    continue;
                }
                let left = inner(item)?;
                if !left.is_empty() {
                    list.push(joined('{', &left));
                }
            }
            if !list.is_empty() {
                out.push(format!("{label}{}", joined('[', &list)));
            }
        } else {
            out.push(entry.to_owned());
        }
    }
    Ok(out)
}

/// `apoc.map.clean(map, keys, values)`: the map without those keys, without a null, and
/// without a value that is one of `values` or whose text is one of them, so that `['1']`
/// removes the integer 1 as well as the string.
pub(super) fn clean(a: Arg<'_>) -> Result<Out, Raised> {
    let name = "apoc.map.clean";
    let args = arguments(a)?;
    let [map, remove, values] = args[..] else {
        return Err(type_error("apoc.map.clean() takes a map, keys, and values"));
    };
    let entries = entries(name, map)?;
    let remove = keys(name, remove)?;
    let mut same = HashSet::new();
    let mut texts = HashSet::new();
    for v in given(name, "values", values)? {
        let v = json::parse(v).map_err(refused)?;
        same.insert(identity(&v, false));
        if let Value::Text(t) = v {
            texts.insert(t);
        }
    }
    let mut out = Vec::new();
    for (key, value, entry) in entries {
        if value == "null" || remove.contains(&key) {
            continue;
        }
        let v = json::parse(value).map_err(refused)?;
        // Neo4j writes a datetime as text in its own way, which is not the way it is kept in
        if is_datetime(&v) && texts.iter().any(|t| starts_like_a_date(t)) {
            return Err(refused(
                "compare a datetime with a text in the host: apoc.map.clean() is not given a text that starts like a date beside a datetime",
            ));
        }
        if same.contains(&identity(&v, false)) || texts.contains(&shown(&v)) {
            continue;
        }
        out.push(entry);
    }
    Ok(Out::Text(joined('{', &out)))
}

/// A text that is the same for two values exactly when they are one value. With `numbers`, an
/// integer and a float of one number are one value, as `apoc.coll.toSet` compares; without,
/// they are two, as `apoc.map.clean` compares.
fn identity(v: &Value, numbers: bool) -> String {
    match v {
        Value::Real(f) if numbers && int_equals_real(*f as i64, *f) => {
            format!("Int({})", *f as i64)
        }
        Value::List(xs) => joined(
            '[',
            &xs.iter().map(|x| identity(x, numbers)).collect::<Vec<_>>(),
        ),
        Value::Map(m) => joined(
            '{',
            &m.iter()
                .map(|(k, x)| format!("{k:?}:{}", identity(x, numbers)))
                .collect::<Vec<_>>(),
        ),
        other => format!("{other:?}"),
    }
}

fn is_datetime(v: &Value) -> bool {
    matches!(v, Value::Map(m) if m.len() == 1
        && (m.contains_key("$datetime") || m.contains_key("$localdatetime")))
}

/// Whether `text` starts with a year and a hyphen.
fn starts_like_a_date(text: &str) -> bool {
    text.len() > 4
        && text.as_bytes()[..4].iter().all(u8::is_ascii_digit)
        && text.as_bytes()[4] == b'-'
}

/// The text of a value as Java's `toString()` writes it, which `apoc.map.clean` compares with
/// the strings among its values. A date is tagged in a map and shows its own text.
fn shown(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Real(f) => float_text(*f),
        Value::Text(t) | Value::Opaque(t) => t.clone(),
        Value::Blob(b) | Value::InvalidText(b) => String::from_utf8_lossy(b).into_owned(),
        Value::List(xs) => format!("[{}]", xs.iter().map(shown).collect::<Vec<_>>().join(", ")),
        Value::Map(m) => match m.iter().next() {
            Some((tag, Value::Text(t))) if m.len() == 1 && tag == "$date" => t.clone(),
            _ => format!(
                "{{{}}}",
                m.iter()
                    .map(|(k, x)| format!("{k}={}", shown(x)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        },
    }
}

/// `apoc.coll.toSet(list)`: the first of each value, in the order of the list.
pub(super) fn to_set(a: Arg<'_>) -> Result<Out, Raised> {
    let name = "apoc.coll.toSet";
    let args = arguments(a)?;
    let [list] = args[..] else {
        return Err(type_error("apoc.coll.toSet() takes one list"));
    };
    if list == "null" {
        return Ok(Out::Null);
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in elements(name, list)? {
        if seen.insert(identity(&json::parse(item).map_err(refused)?, true)) {
            out.push(item);
        }
    }
    Ok(Out::Text(joined('[', &out)))
}

/// `apoc.coll.flatten(list, recursive)`: the elements of the lists in a list, one level or all
/// of them. A null list is an empty one; a null element fails, as in APOC.
pub(super) fn flatten(a: Arg<'_>) -> Result<Out, Raised> {
    let name = "apoc.coll.flatten";
    let args = arguments(a)?;
    let [list, recursive] = args[..] else {
        return Err(type_error("apoc.coll.flatten() takes a list"));
    };
    if list == "null" {
        return Ok(Out::Text("[]".into()));
    }
    let mut out = Vec::new();
    spread(
        name,
        elements(name, list)?,
        recursive == "true",
        0,
        &mut out,
    )?;
    Ok(Out::Text(joined('[', &out)))
}

fn spread<'a>(
    name: &str,
    list: Vec<&'a str>,
    recursive: bool,
    depth: usize,
    out: &mut Vec<&'a str>,
) -> Result<(), Raised> {
    if depth > json::MAX_DEPTH {
        return Err(refused("a list nested deeper than 1000 levels is not read"));
    }
    for item in list {
        // one level: what is inside an inner list stays as it is
        let top = depth == 0;
        if item == "null" && (top || recursive) {
            return Err(failed(format!(
                "{name}() does not take a null element: leave the nulls out first, as in [x IN list WHERE x IS NOT NULL]"
            )));
        }
        if item.starts_with('[') && (top || recursive) {
            spread(name, elements(name, item)?, recursive, depth + 1, out)?;
        } else {
            out.push(item);
        }
    }
    Ok(())
}
