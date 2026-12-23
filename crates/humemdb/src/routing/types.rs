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
