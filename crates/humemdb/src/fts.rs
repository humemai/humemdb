//! Plain text as an FTS5 query (#1007): the SQL function `fts_text` and [`crate::fts_text`].

use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;

/// The FTS5 query that searches `text` as plain words: each piece between whitespace goes in
/// double quotes, so that FTS5 reads none of it as its query language, and the pieces are joined
/// with `OR`, so that a row needs one of them and `bm25` ranks a row with more of them first. A
/// piece that the tokenizer splits, such as `up-to-date`, is a phrase. `. , ; : ! ?` at the end of
/// a piece is cut off, and a piece with no letter or digit is left out. Text with no word at all
/// gives a query that matches nothing. The same as the SQL function `fts_text`, for a parameter of
/// a Cypher search.
pub fn fts_text(text: &str) -> String {
    // FTS5 reads a NUL as the end of the query, inside quotes too
    let words: Vec<String> = text
        .split(|c: char| c.is_whitespace() || c == '\0')
        // a `trigram` index reads punctuation as text, and people type questions
        .map(|w| w.trim_end_matches(['.', ',', ';', ':', '!', '?']))
        .filter(|w| w.chars().any(char::is_alphanumeric))
        .map(|w| format!("\"{}\"", w.replace('"', "\"\"")))
        .collect();
    if words.is_empty() {
        // A phrase of one space matches no row. Not `""`: a Cypher search of a `trigram` index
        // reads a query of less than three characters with `LIKE`.
        return "\" \"".to_owned();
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
            ValueRef::Integer(i) => Some(fts_text(&i.to_string())),
            // `{:?}` keeps the `.0` of a whole number, as SQLite's own text of it does
            ValueRef::Real(r) => Some(fts_text(&format!("{r:?}"))),
            ValueRef::Text(t) => Some(fts_text(&String::from_utf8_lossy(t))),
            ValueRef::Blob(_) => {
                return Err(rusqlite::Error::UserFunctionError(
                    "fts_text takes text, not a blob".into(),
                ));
            }
        })
    })
}
