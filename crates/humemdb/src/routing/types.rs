//! What an expression can be on the copy.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum T {
    Integer,
    Real,
    Text,
    Blob,
    /// Always NULL (the literal, or a NULL parameter).
    Null,
    Unknown,
}

/// Whether some value of a read's answer may be one of several equal REALs, which the engines need not pick alike
/// (a `min`, a grouping, a duplicate removal, a sort), and where a `-0.0` among them can come from. SQLite answers a
/// read whose answer from the copy holds a zero REAL when one can be there (#1407).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZeroChoice {
    /// No such choice is made.
    None,
    /// The read computes no `-0.0`: one comes only from the rows of the copy.
    OfTheData,
    /// The read may compute one.
    OfAny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ex {
    pub t: T,
    /// An INTEGER that a condition made (0, 1, or NULL): DuckDB holds it as BOOLEAN.
    pub cond: bool,
}

impl Ex {
    pub const fn new(t: T) -> Ex {
        Ex { t, cond: false }
    }

    pub const CONDITION: Ex = Ex {
        t: T::Integer,
        cond: true,
    };

    pub const UNKNOWN: Ex = Ex::new(T::Unknown);

    pub fn number(self) -> bool {
        matches!(self.t, T::Integer | T::Real) && !self.cond
    }
}
