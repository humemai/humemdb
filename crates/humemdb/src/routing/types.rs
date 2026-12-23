//! What an expression can be on the copy.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum T {
    Integer,
    Real,
    Text,
    Blob,
    /// Always NULL (the literal, or a NULL parameter): it takes the type of what it is joined with.
    Null,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ex {
    pub t: T,
    /// Can be NULL.
    pub null: bool,
    /// An INTEGER that a condition made (0, 1, or NULL): DuckDB holds it as BOOLEAN.
    pub cond: bool,
}

impl Ex {
    pub const fn new(t: T, null: bool) -> Ex {
        Ex {
            t,
            null,
            cond: false,
        }
    }

    pub const fn condition(null: bool) -> Ex {
        Ex {
            t: T::Integer,
            null,
            cond: true,
        }
    }

    pub const UNKNOWN: Ex = Ex::new(T::Unknown, true);

    pub fn number(self) -> bool {
        matches!(self.t, T::Integer | T::Real) && !self.cond
    }

    /// The type of a place that may hold either value (arms of `CASE`, rows of a compound select).
    pub fn join(self, other: Ex) -> Ex {
        let t = match (self.t, other.t) {
            (a, b) if a == b => a,
            (T::Null, b) => b,
            (a, T::Null) => a,
            _ => T::Unknown,
        };
        Ex {
            t,
            null: self.null || other.null,
            cond: self.cond && other.cond,
        }
    }
}

/// The type of a column as the copy holds it: what `analytics.rs` (`convert`) accepts when it builds
/// or catches up the copy. A column that is not faithful has no type here. The copy does not check
/// `NOT NULL`, so every column can be NULL.
pub fn column(declared: &str) -> Ex {
    use crate::analytics::Ty;
    if !Ty::faithful(declared) {
        return Ex::UNKNOWN;
    }
    let t = match Ty::of(declared) {
        Ty::Int => T::Integer,
        Ty::Real => T::Real,
        Ty::Text => T::Text,
        Ty::Blob => T::Blob,
        Ty::Date => T::Unknown,
    };
    Ex::new(t, true)
}
