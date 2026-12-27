//! A message and its advice.

use std::fmt;

/// What an error of HumemDB's own says (and of humemdb-cypher's), and in it, where there is one, what to do about it
/// (`Error::fix`). It reads as a `str`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    text: String,
    /// Where the advice starts in `text`: it is always the end of it.
    fix_at: Option<usize>,
}

impl Message {
    /// The message `before` followed by its advice `fix`. `before` ends with what separates
    /// the two.
    pub fn with_fix(before: impl Into<String>, fix: impl AsRef<str>) -> Message {
        let mut text = before.into();
        let fix_at = Some(text.len());
        text.push_str(fix.as_ref());
        Message { text, fix_at }
    }

    /// The advice, where there is one.
    pub fn fix(&self) -> Option<&str> {
        self.fix_at.map(|at| &self.text[at..])
    }
}

impl From<String> for Message {
    fn from(text: String) -> Message {
        Message { text, fix_at: None }
    }
}

impl From<&str> for Message {
    fn from(text: &str) -> Message {
        text.to_owned().into()
    }
}

impl std::ops::Deref for Message {
    type Target = str;

    fn deref(&self) -> &str {
        &self.text
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}
