//! One rule per operator and function: the type of the result, and why the statement stays on SQLite.
//! The rules are today's (`meaning_kept`), asked of expression types instead of name sets.
use sqlite3_parser::ast::{Operator, UnaryOperator};

use super::types::{Ex, T};

/// What is known of an operand beyond its type.
#[derive(Debug, Clone, Copy)]
pub struct Operand {
    pub ex: Ex,
    /// A literal, a parameter, or a `count`, alone or with a sign: below 2^53 (the lexer and
    /// `decimals_ok` see to it), so a `REAL` beside an `INTEGER` is then no difference.
    pub exact: bool,
}

pub type Refusals = Vec<String>;

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Number,
    Text,
    Unsure,
}

fn kind(e: Ex) -> Kind {
    if e.number() {
        Kind::Number
    } else if e.t == T::Text {
        Kind::Text
    } else {
        Kind::Unsure
    }
}

/// `=`, `<>`, `<`, `>`, `<=`, `>=`, `IN (SELECT ...)`.
pub fn comparison(l: Operand, r: Operand, out: &mut Refusals) {
    if kind(l.ex) == Kind::Unsure || kind(l.ex) != kind(r.ex) {
        out.push("a comparison of a number with something that may be text".into());
    } else if !l.exact
        && !r.exact
        && matches!(
            (l.ex.t, r.ex.t),
            (T::Real, T::Integer) | (T::Integer, T::Real)
        )
    {
        out.push("a REAL beside an INTEGER in a comparison".into());
    }
}

/// `IN (a, b, ...)`. `columns`: the list names a column.
pub fn in_list(l: Operand, items: &[Operand], columns: bool, out: &mut Refusals) {
    let k = kind(l.ex);
    if columns {
        out.push("an IN list that holds a column".into());
    } else if items
        .iter()
        .any(|i| kind(i.ex) != k || kind(i.ex) == Kind::Unsure)
    {
        out.push("an IN list of mixed or unknown types".into());
    } else {
        let numbers = items.iter().any(|i| i.ex.number());
        let reals = items.iter().any(|i| i.ex.t == T::Real);
        if (numbers && l.ex.t == T::Real) || (reals && l.ex.t == T::Integer) {
            out.push("a REAL beside an INTEGER in an IN list".into());
        }
    }
}

pub fn between(parts: [Operand; 3], out: &mut Refusals) {
    let k = kind(parts[0].ex);
    if k == Kind::Unsure || parts.iter().any(|p| kind(p.ex) != k) {
        out.push("BETWEEN of mixed or unknown types".into());
    } else if parts.iter().any(|p| p.ex.t == T::Real)
        && parts.iter().any(|p| p.ex.t == T::Integer && !p.exact)
    {
        out.push("BETWEEN of an INTEGER and a REAL".into());
    }
}

/// The operand of `WHERE`, `ON`, `HAVING`, `AND`, `OR`, `NOT`.
pub fn condition(e: Ex, out: &mut Refusals) {
    if !e.cond && !e.number() {
        out.push("a value that may be no number used as a condition".into());
    }
}

fn arithmetic_operand(e: Ex, out: &mut Refusals) {
    if matches!(e.t, T::Text | T::Blob | T::Unknown) {
        out.push("arithmetic on a value that is not known to be a number".into());
    }
}

pub fn unary(op: UnaryOperator, e: Ex, out: &mut Refusals) -> Ex {
    match op {
        UnaryOperator::Not => {
            condition(e, out);
            Ex::condition(e.null)
        }
        UnaryOperator::Negative => {
            arithmetic_operand(e, out);
            match e.t {
                T::Integer | T::Real | T::Null => Ex::new(e.t, e.null),
                _ => Ex::UNKNOWN,
            }
        }
        UnaryOperator::Positive => e,
        UnaryOperator::BitwiseNot => Ex::new(T::Integer, e.null),
    }
}

pub fn binary(op: Operator, l: Operand, r: Operand, out: &mut Refusals) -> Ex {
    use Operator as O;
    let (a, b) = (l.ex, r.ex);
    let null = a.null || b.null;
    match op {
        O::And | O::Or => {
            condition(a, out);
            condition(b, out);
            Ex::condition(null)
        }
        O::Equals | O::NotEquals | O::Less | O::LessEquals | O::Greater | O::GreaterEquals => {
            comparison(l, r, out);
            Ex::condition(null)
        }
        // as today, no check of `IS`, but for a BLOB beside another type
        O::Is | O::IsNot => {
            let blob = |x: Ex, y: Ex| x.t == T::Blob && !matches!(y.t, T::Blob | T::Null);
            if blob(a, b) || blob(b, a) {
                out.push("a BLOB beside `IS`".into());
            }
            Ex::condition(false)
        }
        O::Add | O::Subtract | O::Multiply | O::Divide | O::Modulus => {
            arithmetic_operand(a, out);
            arithmetic_operand(b, out);
            if op == O::Divide && !(a.t == T::Integer && b.t == T::Integer && !a.cond && !b.cond) {
                out.push("a `/` of anything but integers".into());
            }
            let t = match (a.t, b.t) {
                (T::Null, T::Integer | T::Real | T::Null) | (T::Integer | T::Real, T::Null) => {
                    T::Null
                }
                (T::Integer, T::Integer) => T::Integer,
                (T::Integer | T::Real, T::Integer | T::Real) => T::Real,
                _ => T::Unknown,
            };
            // a zero divisor is NULL, and so is a REAL result that is not a number
            Ex::new(
                t,
                null || matches!(op, O::Divide | O::Modulus) || t == T::Real,
            )
        }
        O::Concat => {
            if a.cond || b.cond {
                out.push("a condition beside `||`".into());
            }
            if matches!(a.t, T::Real | T::Unknown) || matches!(b.t, T::Real | T::Unknown) {
                out.push("a REAL or unknown value written as text".into());
            }
            // SQLite makes text of a blob; DuckDB keeps a blob, or writes its bytes as `\xFF` (#888)
            if a.t == T::Blob || b.t == T::Blob {
                out.push("a BLOB beside `||`".into());
            }
            Ex::new(T::Text, null)
        }
        O::BitwiseAnd | O::BitwiseOr | O::LeftShift | O::RightShift => Ex::new(T::Integer, null),
        O::ArrowRight => Ex::new(T::Text, true),
        O::ArrowRightShift => Ex::UNKNOWN,
    }
}

/// An argument of a function, and whether it is a column written without a qualifier.
#[derive(Debug, Clone, Copy)]
pub struct Arg {
    pub ex: Ex,
    pub bare_column: bool,
}

/// The type of a call. A function that is not named here has an unknown result. Which functions may
/// run on the copy is `aggregate` below; the others are typed so that a list that grows has types.
pub fn function(name: &str, args: &[Arg]) -> Ex {
    let ex = |i: usize| args.get(i).map_or(Ex::UNKNOWN, |a| a.ex);
    let joined = |from: usize| {
        args.iter()
            .skip(from)
            .map(|a| a.ex)
            .reduce(Ex::join)
            .unwrap_or(Ex::UNKNOWN)
    };
    let any_null = args.iter().any(|a| a.ex.null);
    let nullable = |e: Ex| Ex { null: true, ..e };
    match (name, args.len()) {
        ("count", _) => Ex::new(T::Integer, false),
        ("sum", 1) => match ex(0).t {
            T::Integer => Ex::new(T::Integer, true),
            T::Real => Ex::new(T::Real, true),
            _ => Ex::UNKNOWN,
        },
        ("total", 1) => Ex::new(T::Real, false),
        ("avg" | "julianday", _) => Ex::new(T::Real, true),
        ("min" | "max", 1) => nullable(ex(0)),
        ("min" | "max", _) => Ex {
            null: any_null,
            ..joined(0)
        },
        ("length" | "instr" | "unicode" | "unixepoch" | "sign" | "json_array_length", _) => {
            Ex::new(T::Integer, true)
        }
        ("json_valid", _) => Ex::new(T::Integer, true),
        ("json_type", _) => Ex::new(T::Text, true),
        ("row_number" | "rank" | "dense_rank" | "ntile", _) => Ex::new(T::Integer, false),
        (
            "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "replace" | "hex" | "quote" | "typeof",
            _,
        ) => Ex::new(T::Text, any_null),
        ("substr" | "substring", _) => match ex(0).t {
            T::Text | T::Blob => Ex::new(ex(0).t, true),
            _ => Ex::UNKNOWN,
        },
        (
            "date" | "time" | "datetime" | "strftime" | "group_concat" | "string_agg" | "printf"
            | "format",
            _,
        ) => Ex::new(T::Text, true),
        ("abs", 1) => match ex(0).t {
            T::Integer | T::Real => ex(0),
            _ => Ex::UNKNOWN,
        },
        ("round", _) => Ex::new(T::Real, any_null),
        ("coalesce" | "ifnull", _) => Ex {
            null: args.iter().all(|a| a.ex.null),
            ..joined(0)
        },
        ("iif", 3) => joined(1),
        ("nullif", 2) => nullable(ex(0)),
        ("lag" | "lead" | "first_value" | "last_value" | "nth_value", _) => nullable(ex(0)),
        _ => Ex::UNKNOWN,
    }
}

/// Today's rules for a call. The names are checked by the token rules (`count`, `sum`, `avg`, `min`,
/// `max`); here the arguments are.
pub fn aggregate(name: &str, args: &[Arg], distinct: bool, out: &mut Refusals) {
    match name {
        "sum" | "avg" => {
            // the shape that `exact_form` can rewrite
            let routed = !distinct && matches!(args, [a] if a.bare_column && a.ex.number());
            if !routed {
                out.push(format!(
                    "`{name}` of anything but one INTEGER or REAL column"
                ));
            }
        }
        "min" | "max" => {
            if args.len() != 1 {
                out.push(format!("`{name}` with several arguments"));
            } else if matches!(args[0].ex.t, T::Unknown | T::Blob) {
                out.push(format!("`{name}` of an unknown value or a BLOB"));
            }
        }
        _ => {}
    }
}
