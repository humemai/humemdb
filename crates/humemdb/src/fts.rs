//! Plain text as an FTS5 query (#1007): the SQL function `fts_text` and [`crate::fts_text`].

use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;

/// What is cut from both ends of a piece: a `trigram` index reads punctuation as text, and people
/// type questions. `+`, `#`, and `-` are not here, so `C++`, `C#`, and `up-to-date` stay whole.
const PUNCTUATION: &[char] = &[
    '.', ',', ';', ':', '!', '?', '"', '\'', '(', ')', '[', ']', '{', '}', '。', '？', '！', '，',
    '、', '；', '：', '（', '）', '「', '」', '『', '』', '“', '”', '‘', '’',
];

/// The FTS5 query that searches `text` as plain words: each piece between whitespace goes in
/// double quotes, so that FTS5 reads none of it as its query language, and the pieces are joined
/// with `OR`, so that a row needs one of them and `bm25` ranks a row with more of them first. A
/// piece that the tokenizer splits, such as `up-to-date`, is a phrase. Punctuation, quotes, and
/// brackets are cut from both ends of a piece, and a piece with no letter or digit is left out.
/// Text with no word at all gives a query that matches nothing. The same as the SQL function
/// `fts_text`, for a parameter of a Cypher search. It needs FTS5's default `detail=full`.
pub fn fts_text(text: &str) -> String {
    // FTS5 reads a NUL as the end of the query, inside quotes too
    let words: Vec<String> = text
        .split(|c: char| c.is_whitespace() || c == '\0')
        .map(|w| w.trim_matches(PUNCTUATION))
        .filter(|w| w.chars().any(char::is_alphanumeric))
        .map(|w| format!("\"{}\"", w.replace('"', "\"\"")))
        .collect();
    if words.is_empty() {
        // Two empty phrases match no row. Not one quoted piece: a Cypher search of a `trigram`
        // index reads a short one with `LIKE`.
        return "\"\" OR \"\"".to_owned();
    }
    words.join(" OR ")
}

/// Register the SQL function `fts_text`. `NULL` gives `NULL`.
pub(crate) fn register(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    conn.create_scalar_function("fts_text", 1, flags, |ctx| {
        Ok(match ctx.get_raw(0) {
            ValueRef::Null => None,
            ValueRef::Text(t) => Some(fts_text(&String::from_utf8_lossy(t))),
            _ => {
                return Err(rusqlite::Error::UserFunctionError(
                    "fts_text takes text: write fts_text(CAST(x AS TEXT)) for a number or a blob"
                        .into(),
                ));
            }
        })
    })
}
