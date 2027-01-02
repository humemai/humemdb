//! One rule per operator, function, and literal: the type of the result, or why the statement stays on
//! SQLite.
use sqlite3_parser::ast::{Expr, Operator, UnaryOperator};

use super::types::{Ex, T};

type R<T> = Result<T, String>;

/// What is known of an operand beyond its type.
#[derive(Debug, Clone, Copy)]
pub struct Operand {
    pub ex: Ex,
    /// A literal, a parameter, a `count`, or the sum of two integer literals, alone or with a sign: below 2^53 ([`number`] and the check of
    /// the parameters see to it), so a `REAL` beside an `INTEGER` is then no difference.
    pub exact: bool,
}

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

/// The type of a number literal and its text for DuckDB.
pub fn number(lit: &str) -> R<(T, String)> {
    if lit.contains(['x', 'X', '_']) {
        return Err("a hex or underscored number".into());
    }
    if lit.contains(['.', 'e', 'E']) {
        // a REAL in SQLite and an exact DECIMAL in DuckDB (`0.1 + 0.2 = 0.3`): DuckDB is asked for a DOUBLE
        if !safe_decimal(lit) {
            return Err(format!(
                "the decimal literal `{lit}` may be read as another double by one of the engines"
            ));
        }
        return Ok((T::Real, format!("CAST('{lit}' AS DOUBLE)")));
    }
    // from 16 digits an integer may pass 2^53: beside a REAL column SQLite compares it exactly and DuckDB as
    // DOUBLE, and from 19 it may not fit 64 bits
    if lit.len() >= 16 {
        return Err("an integer literal that may pass 2^53 is compared exactly beside a REAL in SQLite and as DOUBLE in DuckDB".into());
    }
    Ok((T::Integer, lit.to_string()))
}

/// A decimal literal that both engines read as the same double: at most 15 significant digits and a net
/// power of ten within 22 (the digits are exact in a double, and so is the power, so the one multiplication
/// or division that reads the number rounds once, in SQLite and in DuckDB's cast of the text).
fn safe_decimal(lit: &str) -> bool {
    let lit = lit.to_ascii_lowercase();
    let (mant, exp) = match lit.split_once('e') {
        Some((m, e)) => match e.parse::<i32>() {
            Ok(x) => (m, x),
            Err(_) => return false,
        },
        None => (lit.as_str(), 0),
    };
    let (whole, frac) = mant.split_once('.').unwrap_or((mant, ""));
    if whole.is_empty() && frac.is_empty()
        || !whole
            .chars()
            .chain(frac.chars())
            .all(|c| c.is_ascii_digit())
    {
        return false;
    }
    let digits: String = whole.chars().chain(frac.chars()).collect();
    let digits = digits.trim_start_matches('0');
    let trimmed = digits.trim_end_matches('0');
    let dropped = (digits.len() - trimmed.len()) as i32;
    if trimmed.len() > 15 {
        return false;
    }
    let power = i64::from(exp) - frac.len() as i64 + i64::from(dropped);
    // below 10^15, so below 2^53: an INTEGER beside the literal then compares alike as a DOUBLE and exactly
    trimmed.is_empty() || ((-22..=22).contains(&power) && trimmed.len() as i64 + power <= 15)
}

/// `=`, `<>`, `<`, `>`, `<=`, `>=`, `IN (SELECT ...)`. SQLite compares text with a number by affinity (and a
/// number is below any text); DuckDB casts the text to the number. So both sides are numbers or both are text.
pub fn comparison(l: Operand, r: Operand) -> R<()> {
    if kind(l.ex) == Kind::Unsure || kind(l.ex) != kind(r.ex) {
        return Err("a comparison compares a number with something that may be text, which SQLite and DuckDB do differently".into());
    }
    if !l.exact
        && !r.exact
        && matches!(
            (l.ex.t, r.ex.t),
            (T::Real, T::Integer) | (T::Integer, T::Real)
        )
    {
        return Err("a REAL column or value beside an INTEGER is compared exactly in SQLite and as DOUBLE in DuckDB".into());
    }
    Ok(())
}

/// A column of a compound `SELECT`, from what two of its parts have there. SQLite keeps the type of each value and
/// DuckDB casts the column to one type, so both parts have the same type, or one of them only NULL.
pub fn same_column(a: Ex, b: Ex) -> R<Ex> {
    if [a.t, b.t].iter().any(|t| matches!(t, T::Unknown | T::Blob)) {
        return Err("an unknown value or a BLOB in a column of a compound SELECT".into());
    }
    match (a.t, b.t) {
        _ if a == b => Ok(a),
        (T::Null, _) => Ok(b),
        (_, T::Null) => Ok(a),
        _ => Err("a column of a compound SELECT with another type in one part than in another, which SQLite keeps row by row".into()),
    }
}

/// `IN (a, b, ...)`, a list without columns.
pub fn in_list(l: Operand, items: &[Operand]) -> R<()> {
    let k = kind(l.ex);
    if items.is_empty() {
        return Err("an empty IN list".into());
    }
    if items
        .iter()
        .any(|i| kind(i.ex) != k || kind(i.ex) == Kind::Unsure)
    {
        return Err("an IN list compares a number with something that may be text, which SQLite and DuckDB do differently".into());
    }
    let numbers = items.iter().any(|i| i.ex.number());
    let reals = items.iter().any(|i| i.ex.t == T::Real);
    if (numbers && l.ex.t == T::Real) || (reals && l.ex.t == T::Integer) {
        return Err("a REAL column against an IN list of numbers: SQLite compares an integer exactly, DuckDB as DOUBLE".into());
    }
    Ok(())
}

pub fn between(parts: [Operand; 3]) -> R<()> {
    let k = kind(parts[0].ex);
    if k == Kind::Unsure || parts.iter().any(|p| kind(p.ex) != k) {
        return Err("BETWEEN compares a number with something that may be text, which SQLite and DuckDB do differently".into());
    }
    if parts.iter().any(|p| p.ex.t == T::Real)
        && parts.iter().any(|p| p.ex.t == T::Integer && !p.exact)
    {
        return Err("BETWEEN of an INTEGER and a REAL is compared as DOUBLE in DuckDB".into());
    }
    Ok(())
}

/// The operand of `WHERE`, `ON`, `HAVING`, `AND`, `OR`, `NOT`: SQLite reads a text by the number it starts
/// with (`'true'` is 0), DuckDB casts it to BOOLEAN.
pub fn condition(e: Ex) -> R<()> {
    if e.cond || e.number() {
        Ok(())
    } else {
        Err("a text or another value that is no number used as a condition is read differently in SQLite and DuckDB".into())
    }
}

/// A term of `ORDER BY` or `GROUP BY` that starts with a sign before a number: SQLite takes it for the
/// column of that number, DuckDB for a constant that sorts nothing (#823).
pub fn sort_term(e: &Expr<'_>) -> R<()> {
    // SQLite looks through brackets and signs to a column number
    let (mut x, mut signed) = (e, false);
    loop {
        x = match x {
            Expr::Binary(l, ..) => l,
            Expr::Between { lhs, .. } | Expr::InList { lhs, .. } | Expr::InSelect { lhs, .. } => {
                lhs
            }
            Expr::IsNull(l) | Expr::NotNull(l) => l,
            Expr::Parenthesized(v) if v.len() == 1 => &v[0],
            Expr::Unary(UnaryOperator::Negative | UnaryOperator::Positive, n) => {
                signed = true;
                n
            }
            Expr::Literal(sqlite3_parser::ast::Literal::Numeric(_)) if signed => {
                return Err("a signed number in ORDER BY or GROUP BY is a column number in SQLite and a constant in DuckDB".into());
            }
            _ => return Ok(()),
        };
    }
}

fn arithmetic_operand(e: Ex) -> R<()> {
    // arithmetic on text reads the number in it differently (`? - '5.0'` is REAL in SQLite)
    if matches!(e.t, T::Text | T::Blob | T::Unknown) {
        return Err("arithmetic on a value that is not known to be a number".into());
    }
    // DuckDB holds a condition as a BOOLEAN, which has no `+`
    if e.cond {
        return Err("arithmetic on a condition".into());
    }
    Ok(())
}

pub fn unary(op: UnaryOperator, e: Ex) -> R<Ex> {
    match op {
        UnaryOperator::Not => {
            condition(e)?;
            Ok(Ex::CONDITION)
        }
        UnaryOperator::Negative => {
            arithmetic_operand(e)?;
            Ok(Ex::new(e.t))
        }
        // `+'05'` is text in SQLite, and DuckDB has no `+` of a text
        UnaryOperator::Positive => {
            arithmetic_operand(e)?;
            Ok(e)
        }
        UnaryOperator::BitwiseNot => Err("the operator `~`".into()),
    }
}

pub fn binary(op: Operator, l: Operand, r: Operand) -> R<Ex> {
    use Operator as O;
    let (a, b) = (l.ex, r.ex);
    match op {
        O::And | O::Or => {
            condition(a)?;
            condition(b)?;
            Ok(Ex::CONDITION)
        }
        O::Equals | O::NotEquals | O::Less | O::LessEquals | O::Greater | O::GreaterEquals => {
            comparison(l, r)?;
            Ok(Ex::CONDITION)
        }
        // DuckDB reads `IS` before a written `NULL` only, which the walk takes apart before it comes here (the
        // tree holds `IS NOT DISTINCT FROM` as `IS`)
        O::Is | O::IsNot => {
            Err("DuckDB does not read `IS` or `IS NOT` with anything but NULL".into())
        }
        O::Add | O::Subtract | O::Multiply => {
            arithmetic_operand(a)?;
            arithmetic_operand(b)?;
            Ok(Ex::new(match (a.t, b.t) {
                (T::Integer, T::Integer) => T::Integer,
                // also with a NULL on the other side: DuckDB types that DOUBLE, and casts an INTEGER beside it in a column
                (T::Real, _) | (_, T::Real) => T::Real,
                // a BIGINT to DuckDB, which any number beside it takes in
                _ => T::Null,
            }))
        }
        O::Divide => {
            // two integers, or two numbers of which one is a REAL: both engines then divide as doubles
            let number = |e: Ex| e.number() || (e.t == T::Null && !e.cond);
            if a.t == T::Integer && b.t == T::Integer && !a.cond && !b.cond {
                Ok(Ex::new(T::Integer))
            } else if number(a) && number(b) && (a.t == T::Real || b.t == T::Real) {
                Ok(Ex::new(T::Real))
            } else {
                Err(
                    "a `/` of values that are not two integers, or numbers with a REAL among them"
                        .into(),
                )
            }
        }
        O::Modulus => Err("`%` does not mean the same in DuckDB".into()),
        O::Concat => {
            // SQLite has no Boolean: `(hits > 2) || ''` is '0' or '1', DuckDB writes 'false' or 'true'
            if a.cond || b.cond {
                return Err(
                    "a condition beside `||` is the text 'false' or 'true' in DuckDB".into(),
                );
            }
            if matches!(a.t, T::Real | T::Unknown) || matches!(b.t, T::Real | T::Unknown) {
                return Err("a REAL written as text has another form in DuckDB".into());
            }
            // SQLite makes text of a blob; DuckDB keeps a blob, or writes its bytes as `\xFF` (#888)
            if a.t == T::Blob || b.t == T::Blob {
                return Err("a BLOB beside `||`".into());
            }
            Ok(Ex::new(T::Text))
        }
        O::BitwiseAnd | O::BitwiseOr | O::LeftShift | O::RightShift => {
            Err("a bit operator does not mean the same in DuckDB".into())
        }
        O::ArrowRight | O::ArrowRightShift => Err("the operators `->` and `->>`".into()),
    }
}

/// The aggregates that mean the same in both engines.
const AGGREGATES: [&str; 5] = ["count", "sum", "avg", "min", "max"];

/// The one type of the branches of a `CASE` or a `coalesce`, each with whether it is a written `0`. SQLite
/// gives each row the type of its branch and DuckDB one type to all of them, so they must agree. `summed`: the
/// expression is the argument of `sum` or `avg`, where a written `0` beside REALs is allowed, since it adds the
/// same either way; `true` is then given back, for the check of a sum that met no REAL.
pub fn choice(branches: &[(Ex, bool)], summed: bool) -> R<(Ex, bool)> {
    let typed = || branches.iter().filter(|(e, _)| e.t != T::Null);
    let Some(&(first, _)) = typed().next() else {
        return Ok((Ex::new(T::Null), false));
    };
    if typed().any(|(e, _)| matches!(e.t, T::Unknown | T::Blob)) {
        return Err("a CASE or coalesce of an unknown value or a BLOB".into());
    }
    if typed().all(|(e, _)| *e == first) {
        return Ok((first, false));
    }
    let real = typed().any(|(e, _)| e.t == T::Real);
    if summed && real && typed().all(|(e, zero)| e.t == T::Real || *zero) {
        return Ok((Ex::new(T::Real), true));
    }
    Err(
        "a CASE or coalesce whose branches have different types, which SQLite keeps row by row"
            .into(),
    )
}

/// The type that `CAST` to `to` makes of a value, and DuckDB's text for it around `x`. SQLite picks the affinity
/// from the words of the type; a REAL to an INTEGER is truncated, where DuckDB rounds, and one that does not
/// fit is clamped, where DuckDB raises.
pub fn cast(to: &str, x: Ex, sql: &str) -> R<(Ex, String)> {
    let to = to.to_ascii_uppercase();
    let number = x.number() || matches!(x.t, T::Integer | T::Null);
    match to.as_str() {
        "INTEGER" | "INT" | "BIGINT" if number => {
            let sql = if x.t == T::Real {
                format!("CAST(trunc({sql}) AS BIGINT)")
            } else {
                format!("CAST({sql} AS BIGINT)")
            };
            Ok((Ex::new(T::Integer), sql))
        }
        "REAL" | "DOUBLE" | "FLOAT" if number => {
            Ok((Ex::new(T::Real), format!("CAST({sql} AS DOUBLE)")))
        }
        // an INTEGER is written alike; a REAL is not
        "TEXT" if matches!(x.t, T::Integer | T::Text) && !x.cond => {
            Ok((Ex::new(T::Text), format!("CAST({sql} AS VARCHAR)")))
        }
        _ => Err(format!(
            "`CAST` of this value to `{to}` does not mean the same in DuckDB"
        )),
    }
}

/// `round(x)` and `round(x, n)` of a number, which is a REAL also for an INTEGER. `digits`: the second
/// argument, if any, is a written integer.
pub fn round(x: Ex, digits: bool) -> R<Ex> {
    if !digits {
        return Err("`round` with digits that are not a written integer".into());
    }
    if !(x.number() || x.t == T::Null && !x.cond) {
        return Err("`round` of a value that is not known to be a number".into());
    }
    Ok(Ex::new(T::Real))
}

pub fn aggregate_name(raw: &str) -> R<&'static str> {
    if raw.starts_with(['"', '`', '[', '\'']) {
        return Err(format!(
            "`{raw}(` is a quoted function name, which is not checked against the list"
        ));
    }
    let name = raw.to_ascii_lowercase();
    AGGREGATES
        .into_iter()
        .find(|f| *f == name)
        .ok_or_else(|| format!("function `{name}` is not on the list that keep SQLite's meaning"))
}

/// The type of a call of one of [`AGGREGATES`] with arguments of these types.
pub fn aggregate(name: &str, args: &[Ex], distinct: bool) -> R<Ex> {
    match (name, args) {
        ("count", _) => Ok(Ex::new(T::Integer)),
        // a condition adds as the 0 or 1 it is
        ("sum", [a]) if !distinct && a.cond => Ok(Ex::new(T::Integer)),
        // the exact aggregates give SQLite's bits, or raise, for any order of the values (#678, #627), so it is
        // enough that each row's value has SQLite's bits, which the rules of its expression see to
        ("sum" | "avg", [a]) if !distinct && a.number() => {
            Ok(Ex::new(if name == "sum" { a.t } else { T::Real }))
        }
        ("sum" | "avg", _) => Err(format!(
            "`{name}` of DISTINCT values, or of a value that is not known to be an INTEGER or a REAL"
        )),
        // with two arguments `min` and `max` are scalar functions in SQLite
        (_, [a]) if matches!(a.t, T::Unknown | T::Blob) => {
            Err(format!("`{name}` of an unknown value or a BLOB"))
        }
        (_, [a]) => Ok(*a),
        _ => Err(format!(
            "`{name}` with several arguments is a scalar function in SQLite"
        )),
    }
}
