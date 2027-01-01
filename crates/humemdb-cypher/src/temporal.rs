//! Dates and datetimes as text (#211).
//!
//! A mapped `date`, `datetime`, or `localdatetime` column holds one standard form, so that
//! comparing the text compares the values as Cypher does:
//!
//! | property type | standard form |
//! |---|---|
//! | `date` | `YYYY-MM-DD` |
//! | `datetime` | `YYYY-MM-DDThh:mm:ss+00:00`, with `.ffffff` only when the fraction is not zero |
//! | `localdatetime` | the same without `+00:00` |
//!
//! These are what Python's `isoformat()` writes for a date, a UTC datetime, and a naive one.
//! SQLite does not check what a column holds, so a statement that compares such a column first
//! runs two [`checks`]: the partial index that finds values in another form ([`index_ddl`])
//! exists, and it finds none. A failed check refuses the statement and names the SQL to run.
//! HumemDB creates no index and rewrites no value by itself.
//!
//! A parameter is rewritten before it is bound ([`parameter_text`]). Cypher orders datetimes by
//! instant and then by offset, and finds two equal only when both match. An offset other than
//! zero is therefore bound as a key that sorts exactly there among standard texts, and
//! [`restore`] turns such a key in a result back into the datetime.

/// The parameter that stands for `datetime()`, in a read or a write. It is
/// no name that a Cypher parameter can have, so no caller's own parameter is taken for it. A
/// runner gives it the clock reading of the statement, once ([`now_text`]), as a datetime.
pub const NOW_DATETIME: &str = "humemdb.now.datetime";

/// The parameter that stands for `timestamp()`: the milliseconds since 1970-01-01T00:00:00 UTC
/// of the same clock reading, as an integer.
pub const NOW_TIMESTAMP: &str = "humemdb.now.timestamp";

/// The parameters that stand for `date()` and `localdatetime()`: the day and the time of the same
/// clock reading in UTC.
pub const NOW_DATE: &str = "humemdb.now.date";
pub const NOW_LOCALDATETIME: &str = "humemdb.now.localdatetime";

/// Whether `name` is a parameter that a runner fills from its clock.
pub fn is_clock(name: &str) -> bool {
    [NOW_DATETIME, NOW_TIMESTAMP, NOW_DATE, NOW_LOCALDATETIME].contains(&name)
}

/// The start of the name of a parameter that stands for a date or datetime written in the
/// statement, as in `datetime('2026-01-31T09:30:00Z')`. The name holds the kind and the text, and
/// it is no name that a Cypher parameter can have. A runner binds it itself ([`literal`]).
pub const LITERAL: &str = "humemdb.literal.";

/// The name of the parameter for the literal `text` of `kind`: `date`, `datetime`, or
/// `localdatetime`.
pub fn literal_name(kind: &str, text: &str) -> String {
    format!("{LITERAL}{kind}:{text}")
}

/// The kind and the text that the parameter `name` stands for, when it is a literal.
pub fn literal(name: &str) -> Option<(&str, &str)> {
    name.strip_prefix(LITERAL)?.split_once(':')
}

/// Whether `name` is a parameter that a runner fills itself: a clock reading or a literal.
pub fn is_runner_filled(name: &str) -> bool {
    is_clock(name) || literal(name).is_some()
}

/// The clock reading of a statement, in milliseconds since 1970-01-01T00:00:00 UTC, as SQLite
/// gives it. A runner reads it once when it starts a program that has a clock parameter, so
/// that every row of the statement gets one value, and it gives [`NOW_DATETIME`] the text of
/// [`now_text`] of this reading in microseconds, [`NOW_TIMESTAMP`] the reading itself, and
/// [`NOW_DATE`] and [`NOW_LOCALDATETIME`] the day and the time of that text, without the offset.
pub const CLOCK_SQL: &str = "SELECT CAST(round(unixepoch('now', 'subsec') * 1000) AS INTEGER)";

/// `DEFAULT current_timestamp()` of a `datetime` column, as the schema holds it (#1366): the time
/// of the SQL statement that inserts the row, in the standard form. It is plain SQLite, so the file
/// opens and fills the column in other programs too. SQLite reads the clock to the millisecond.
pub const DEFAULT_DATETIME: &str =
    "replace(strftime('%Y-%m-%dT%H:%M:%f000+00:00', 'now'), '.000000', '')";

/// The same for a `localdatetime` column: the time in UTC, as `localdatetime()` gives it.
pub const DEFAULT_LOCALDATETIME: &str =
    "replace(strftime('%Y-%m-%dT%H:%M:%f000', 'now'), '.000000', '')";

/// Whether the column default `default` is one of the two of `current_timestamp()`.
pub fn is_current_timestamp(default: &str) -> bool {
    [DEFAULT_DATETIME, DEFAULT_LOCALDATETIME].contains(&default)
}

/// Seconds from 0000-01-01 to 1970-01-01.
fn unix_epoch() -> i64 {
    days_from(1970, 1, 1) * 86_400
}

/// The instant `micros` microseconds after 1970-01-01T00:00:00 UTC in the standard form of a
/// `datetime` column, or `None` outside the years 0000 to 9999.
pub fn now_text(micros: i64) -> Option<String> {
    let micro = u32::try_from(micros.rem_euclid(1_000_000)).ok()?;
    let wall = micros.div_euclid(1_000_000) + unix_epoch();
    clock(wall, micro).map(|text| format!("{text}+00:00"))
}

/// The microseconds from 1970-01-01T00:00:00 UTC to the datetime `s` (a datetime without an
/// offset counts as UTC), or `None` when `s` is not a datetime that [`parameter_text`] takes.
pub fn epoch_micros(s: &str) -> Option<i64> {
    let t = parse(s)?;
    let wall = t.wall - t.offset.unwrap_or(0) - unix_epoch();
    Some(wall * 1_000_000 + i64::from(t.micro))
}

/// The kind of a temporal column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Form {
    Date,
    DateTime,
    LocalDateTime,
}

/// The support matrix id of the refusals here.
const FEATURE: &str = "read.temporal";

/// Marks the offset in the key of a datetime whose offset is not zero. No standard text holds it.
const MARK: char = '\u{1}';

/// Added to an offset in seconds, so that the digits of a key order as the offsets do.
const OFFSET_BASE: i64 = 200_000;

/// The largest offset Cypher takes, 18 hours.
const MAX_OFFSET: i64 = 18 * 3600;

// -- parameters and results ------------------------------------------------------------------------

/// A date and time of day, with the offset in seconds when the text has one.
struct DateTime {
    /// Seconds since 0000-01-01T00:00:00 of the wall clock the text shows.
    wall: i64,
    micro: u32,
    offset: Option<i64>,
}

fn number(s: &[u8]) -> Option<i64> {
    if s.is_empty() {
        return None;
    }
    s.iter().try_fold(0, |n, d| {
        d.is_ascii_digit().then(|| n * 10 + i64::from(d - b'0'))
    })
}

/// Days from 0000-01-01 to the day `y-m-d` of the proleptic Gregorian calendar.
fn days_from(y: i64, m: i64, d: i64) -> i64 {
    // counted from March, so that the leap day ends the year
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    // 0000-01-01 is 60 days before 0000-03-01, where era 0 starts
    era * 146_097 + doe + 60
}

/// The year, month, and day that is `days` after 0000-01-01.
fn day_of(days: i64) -> (i64, i64, i64) {
    let z = days - 60;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// `YYYY-MM-DDThh:mm:ss[.f][Z|+hh:mm[:ss]]`, with no digit but 0 after the sixth of a fraction.
fn parse(s: &str) -> Option<DateTime> {
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let part = |from: usize, to: usize| number(&b[from..to]);
    let (y, m, d) = (part(0, 4)?, part(5, 7)?, part(8, 10)?);
    let (h, mi, sec) = (part(11, 13)?, part(14, 16)?, part(17, 19)?);
    if !(1..=12).contains(&m) || h > 23 || mi > 59 || sec > 59 {
        return None;
    }
    let days = days_from(y, m, d);
    if day_of(days) != (y, m, d) {
        return None;
    }
    let mut rest = &b[19..];
    let mut micro = 0;
    if let Some(f) = rest.strip_prefix(b".") {
        let n = f.iter().take_while(|c| c.is_ascii_digit()).count();
        if n == 0 || f[..n].iter().skip(6).any(|c| *c != b'0') {
            return None;
        }
        for c in f[..n].iter().chain(std::iter::repeat(&b'0')).take(6) {
            micro = micro * 10 + u32::from(c - b'0');
        }
        rest = &f[n..];
    }
    let offset = match rest {
        [] => None,
        [b'Z'] => Some(0),
        [sign @ (b'+' | b'-'), o @ ..] if o.len() >= 5 && o[2] == b':' => {
            let (oh, om) = (number(&o[..2])?, number(&o[3..5])?);
            let os = match &o[5..] {
                [] => 0,
                [b':', a, c] => number(&[*a, *c])?,
                _ => return None,
            };
            let total = oh * 3600 + om * 60 + os;
            if om > 59 || os > 59 || total > MAX_OFFSET {
                return None;
            }
            Some(if *sign == b'-' { -total } else { total })
        }
        _ => return None,
    };
    Some(DateTime {
        wall: days * 86_400 + h * 3600 + mi * 60 + sec,
        micro,
        offset,
    })
}

/// The wall clock `wall` as `YYYY-MM-DDThh:mm:ss[.ffffff]`, or `None` outside the years 0000 to
/// 9999.
fn clock(wall: i64, micro: u32) -> Option<String> {
    let (y, m, d) = day_of(wall.div_euclid(86_400));
    if !(0..=9999).contains(&y) {
        return None;
    }
    let t = wall.rem_euclid(86_400);
    let fraction = if micro == 0 {
        String::new()
    } else {
        format!(".{micro:06}")
    };
    Some(format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}{fraction}",
        t / 3600,
        t / 60 % 60,
        t % 60
    ))
}

/// Whether the datetime `s` has an offset (`Z` or `+01:00`): a Cypher datetime, and otherwise a
/// local datetime.
pub fn has_offset(s: &str) -> bool {
    s.get(19..)
        .is_some_and(|rest| rest.contains(['Z', '+', '-']))
}

/// The text that binds the datetime parameter `s`, or `None` when `s` is not a datetime that is
/// taken: `YYYY-MM-DDThh:mm:ss`, an optional fraction of at most microseconds, and an optional
/// offset of at most 18 hours, with the instant in the years 0000 to 9999.
///
/// Without an offset, and with the offset zero, this is the standard form of a column. With
/// another offset it is a key that is equal to no standard text and sorts among them as Cypher
/// orders the datetime: by instant, then by offset.
pub fn parameter_text(s: &str) -> Option<String> {
    let t = parse(s)?;
    let Some(offset) = t.offset else {
        return clock(t.wall, t.micro);
    };
    let utc = format!("{}+00:00", clock(t.wall - offset, t.micro)?);
    if offset == 0 {
        return Some(utc);
    }
    let digits = offset + OFFSET_BASE;
    Some(if offset > 0 {
        // after the standard text of the same instant, before every later one
        format!("{utc}{MARK}{digits}")
    } else {
        // before it: the mark is lower than the last digit that it replaces
        format!("{}{MARK}{digits}", &utc[..utc.len() - 1])
    })
}

/// The datetime that a key of [`parameter_text`] stands for, written with its own offset; `None`
/// when `s` is not such a key, as every other text of a result is not.
pub fn restore(s: &str) -> Option<String> {
    let (head, digits) = s.split_once(MARK)?;
    let offset = number(digits.as_bytes()).filter(|_| digits.len() == 6)? - OFFSET_BASE;
    let utc = if offset > 0 {
        head.to_owned()
    } else {
        format!("{head}0")
    };
    let t = parse(&utc).filter(|t| t.offset == Some(0))?;
    let (sign, o) = if offset < 0 {
        ('-', -offset)
    } else {
        ('+', offset)
    };
    let seconds = if o % 60 == 0 {
        String::new()
    } else {
        format!(":{:02}", o % 60)
    };
    let text = format!(
        "{}{sign}{:02}:{:02}{seconds}",
        clock(t.wall + offset, t.micro)?,
        o / 3600,
        o / 60 % 60
    );
    // only what parameter_text makes
    (parameter_text(&text).as_deref() == Some(s)).then_some(text)
}

// -- date maths (#938) -----------------------------------------------------------------------------

/// The units of a duration that are taken, in the order that [`amount`] reads them.
pub const UNITS: [&str; 9] = [
    "years",
    "months",
    "weeks",
    "days",
    "hours",
    "minutes",
    "seconds",
    "milliseconds",
    "microseconds",
];

const DAY: i64 = 86_400_000_000;

/// A duration as Neo4j keeps it: months, days, and time, none of which turns into another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Amount {
    pub months: i64,
    pub days: i64,
    pub micros: i64,
}

/// The duration of `parts`, one for each of [`UNITS`], or `None` when it does not fit.
pub fn amount(p: [i64; 9]) -> Option<Amount> {
    let sum = |terms: &[(i64, i64)]| {
        terms
            .iter()
            .try_fold(0i64, |n, (x, each)| n.checked_add(x.checked_mul(*each)?))
    };
    Some(Amount {
        months: sum(&[(p[0], 12), (p[1], 1)])?,
        days: sum(&[(p[2], 7), (p[3], 1)])?,
        micros: sum(&[
            (p[4], 3_600_000_000),
            (p[5], 60_000_000),
            (p[6], 1_000_000),
            (p[7], 1_000),
            (p[8], 1),
        ])?,
    })
}

/// The parts of the ISO-8601 duration `text`, as in `P1Y2M3W4DT5H6M7.5S`, each with its own sign
/// and a sign before the `P` for all; only the seconds may have a fraction. `None` for any other
/// text, the date-and-time form (`P2012-02-02T14:37:21`) included.
pub fn parse_duration(text: &str) -> Option<[i64; 9]> {
    let upper = text.to_ascii_uppercase();
    let (all, rest) = match upper.strip_prefix('-') {
        Some(r) => (-1, r),
        None => (1, upper.strip_prefix('+').unwrap_or(&upper)),
    };
    let rest = rest.strip_prefix('P')?;
    let (date, time) = match rest.split_once('T') {
        Some((d, t)) if !t.is_empty() => (d, t),
        Some(_) => return None,
        None => (rest, ""),
    };
    let mut parts = [0i64; 9];
    let mut any = false;
    for (mut s, units) in [
        (date, &[('Y', 0), ('M', 1), ('W', 2), ('D', 3)][..]),
        (time, &[('H', 4), ('M', 5), ('S', 6)][..]),
    ] {
        let mut from = 0;
        while !s.is_empty() {
            let end = s.find(|c: char| c.is_ascii_uppercase())?;
            let unit = char::from(s.as_bytes()[end]);
            let at = from + units[from..].iter().position(|(u, _)| *u == unit)?;
            let value = &s[..end];
            let (sign, value) = match value.strip_prefix('-') {
                Some(v) => (-all, v),
                None => (all, value.strip_prefix('+').unwrap_or(value)),
            };
            let (whole, fraction) = match value.split_once(['.', ',']) {
                Some((w, f)) if unit == 'S' => (w, f),
                Some(_) => return None,
                None => (value, ""),
            };
            let index = units[at].1;
            // the length first: a longer number overflows while it is read
            let whole = Some(whole).filter(|w| w.len() <= 15)?;
            parts[index] = sign * number(whole.as_bytes())?;
            if value.len() > whole.len() {
                let n = fraction.len();
                if n == 0 || n > 9 || fraction.bytes().skip(6).any(|c| c != b'0') {
                    return None;
                }
                let six = format!("{fraction:0<6}");
                parts[8] = sign * number(&six.as_bytes()[..6])?;
            }
            any = true;
            from = at + 1;
            s = &s[end + 1..];
        }
    }
    any.then_some(parts)
}

/// A date, datetime, or local datetime, read from the text that stands for it: the microseconds
/// from 0000-01-01 on its own wall clock.
struct Moment {
    wall: i64,
    offset: Option<i64>,
    date: bool,
}

fn moment(text: &str) -> Option<Moment> {
    let written;
    let text = if text.contains(MARK) {
        written = restore(text)?;
        &written
    } else {
        text
    };
    let date = text.len() == 10;
    let t = if date {
        parse(&format!("{text}T00:00:00"))?
    } else {
        parse(text)?
    };
    Some(Moment {
        wall: t.wall * 1_000_000 + i64::from(t.micro),
        offset: t.offset,
        date,
    })
}

/// The day `months` months after the day `day`, on the last day of its month when that month is
/// shorter, or `None` outside the years -1 to 10000: a value of the years 0000 to 9999 read at the
/// offset of another can be a day outside them.
fn add_months(day: i64, months: i64) -> Option<i64> {
    let (y, m, d) = day_of(day);
    let total = (y * 12 + m - 1).checked_add(months)?;
    let (y, m) = (total.div_euclid(12), total.rem_euclid(12) + 1);
    if !(-1..=10_000).contains(&y) {
        return None;
    }
    let (next_y, next_m) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    let length = days_from(next_y, next_m, 1) - days_from(y, m, 1);
    Some(days_from(y, m, d.min(length)))
}

/// `text` moved forwards by `by`, or back with `subtract`, in the form it came in: months first,
/// then days, then the time. A date takes the whole days of the time and drops the rest, as Neo4j
/// does: of the whole seconds of the duration rounded down, before the sign of the operator.
/// `None` when `text` is no date or datetime.
pub fn shift(text: &str, by: Amount, subtract: bool) -> Option<Result<String, OutOfRange>> {
    let m = moment(text)?;
    let sign = if subtract { -1 } else { 1 };
    Some(shifted(&m, by, sign).ok_or(OutOfRange))
}

/// A date or datetime that is outside the years 0000 to 9999.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfRange;

fn shifted(m: &Moment, by: Amount, sign: i64) -> Option<String> {
    let day = add_months(m.wall.div_euclid(DAY), by.months.checked_mul(sign)?)?
        .checked_add(by.days.checked_mul(sign)?)?;
    if m.date {
        let whole = by.micros.div_euclid(1_000_000) / 86_400;
        let day = day.checked_add(whole.checked_mul(sign)?)?;
        let (y, mo, d) = day_of(Some(day).filter(|d| d.unsigned_abs() < 4_000_000)?);
        return (0..=9999)
            .contains(&y)
            .then(|| format!("{y:04}-{mo:02}-{d:02}"));
    }
    let wall = day
        .checked_mul(DAY)?
        .checked_add(m.wall.rem_euclid(DAY))?
        .checked_add(by.micros.checked_mul(sign)?)?;
    let micro = u32::try_from(wall.rem_euclid(1_000_000)).ok()?;
    let local = clock(wall.div_euclid(1_000_000), micro)?;
    let Some(offset) = m.offset else {
        return Some(local);
    };
    let (sign, o) = if offset < 0 {
        ('-', -offset)
    } else {
        ('+', offset)
    };
    parameter_text(&format!(
        "{local}{sign}{:02}:{:02}:{:02}",
        o / 3600,
        o / 60 % 60,
        o % 60
    ))
}

/// What `duration.between()` and its kin measure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Measure {
    Between,
    Months,
    Days,
    Seconds,
}

impl Measure {
    pub const ALL: [(Measure, &'static str); 4] = [
        (Measure::Between, "duration.between"),
        (Measure::Months, "duration.inmonths"),
        (Measure::Days, "duration.indays"),
        (Measure::Seconds, "duration.inseconds"),
    ];

    /// The measure of the function `name`, in lower case.
    pub fn named(name: &str) -> Option<Measure> {
        Self::ALL.iter().find(|(_, n)| *n == name).map(|(m, _)| *m)
    }
}

/// The whole days from `from` to `to`, counted only when the time of day is reached.
fn days_until(from: i64, to: i64) -> i64 {
    (to - from) / DAY
}

/// The duration from `a` to `b` as Neo4j computes it, or `None` when one of them is no date or
/// datetime. A date is its midnight. Two values with an offset are read on the clock of `a`; where
/// only one has an offset, the other is read in it, so that the two wall clocks compare.
pub fn between(measure: Measure, a: &str, b: &str) -> Option<Amount> {
    let (a, b) = (moment(a)?, moment(b)?);
    let from = a.wall;
    let to = match (a.offset, b.offset) {
        (Some(x), Some(y)) => b.wall + (x - y) * 1_000_000,
        _ => b.wall,
    };
    let zero = Amount {
        months: 0,
        days: 0,
        micros: 0,
    };
    let months = |from: i64| {
        let (day, mut end) = (from.div_euclid(DAY), to.div_euclid(DAY));
        let (time, end_time) = (from.rem_euclid(DAY), to.rem_euclid(DAY));
        if end > day && end_time < time {
            end -= 1;
        } else if end < day && end_time > time {
            end += 1;
        }
        let packed = |day: i64| {
            let (y, m, d) = day_of(day);
            (y * 12 + m - 1) * 32 + d
        };
        (packed(end) - packed(day)) / 32
    };
    Some(match measure {
        Measure::Months => Amount {
            months: months(from),
            ..zero
        },
        Measure::Days => Amount {
            days: days_until(from, to),
            ..zero
        },
        Measure::Seconds => Amount {
            micros: to - from,
            ..zero
        },
        Measure::Between => {
            let months = months(from);
            let day = add_months(from.div_euclid(DAY), months)?;
            let from = day * DAY + from.rem_euclid(DAY);
            let days = days_until(from, to);
            Amount {
                months,
                days,
                micros: to - (from + days * DAY),
            }
        }
    })
}

/// The parts of a duration, as Neo4j names them.
pub const DURATION_PARTS: [&str; 20] = [
    "years",
    "quarters",
    "months",
    "weeks",
    "days",
    "hours",
    "minutes",
    "seconds",
    "milliseconds",
    "microseconds",
    "nanoseconds",
    "quartersOfYear",
    "monthsOfQuarter",
    "monthsOfYear",
    "daysOfWeek",
    "minutesOfHour",
    "secondsOfMinute",
    "millisecondsOfSecond",
    "microsecondsOfSecond",
    "nanosecondsOfSecond",
];

/// The part `name` of a duration. As in Neo4j, whole seconds round down and the fraction of a
/// second is never negative. `None` for a name that is no part, and for nanoseconds that do not
/// fit in an integer.
pub fn duration_part(a: Amount, name: &str) -> Option<i64> {
    let seconds = a.micros.div_euclid(1_000_000);
    let micro = a.micros.rem_euclid(1_000_000);
    Some(match name {
        "years" => a.months / 12,
        "quarters" => a.months / 3,
        "months" => a.months,
        "weeks" => a.days / 7,
        "days" => a.days,
        "hours" => seconds / 3600,
        "minutes" => seconds / 60,
        "seconds" => seconds,
        "milliseconds" => a.micros.div_euclid(1_000),
        "microseconds" => a.micros,
        "nanoseconds" => a.micros.checked_mul(1_000)?,
        "quartersOfYear" => a.months % 12 / 3,
        "monthsOfQuarter" => a.months % 3,
        "monthsOfYear" => a.months % 12,
        "daysOfWeek" => a.days % 7,
        "minutesOfHour" => seconds % 3600 / 60,
        "secondsOfMinute" => seconds % 60,
        "millisecondsOfSecond" => micro / 1_000,
        "microsecondsOfSecond" => micro,
        "nanosecondsOfSecond" => micro * 1_000,
        _ => return None,
    })
}

/// The parts of a date that are read.
pub const DATE_PARTS: [&str; 3] = ["year", "month", "day"];

/// `date()`, `datetime()`, or `localdatetime()` of the date or datetime `text`, as Neo4j
/// converts it: the date and the local datetime are those of its own wall clock, and a local
/// datetime becomes a datetime in UTC. `None` when `text` is neither, and for a time of day out
/// of a date.
pub fn convert(text: &str, to: Form) -> Option<String> {
    let m = moment(text)?;
    if to == Form::Date {
        let (y, mo, d) = day_of(m.wall.div_euclid(DAY));
        return Some(format!("{y:04}-{mo:02}-{d:02}"));
    }
    if m.date {
        return None;
    }
    let micro = u32::try_from(m.wall.rem_euclid(1_000_000)).ok()?;
    let local = clock(m.wall.div_euclid(1_000_000), micro)?;
    Some(match (to, m.offset) {
        (Form::LocalDateTime, _) => local,
        // a datetime keeps its text, which may be the key of an offset (`parameter_text`)
        (_, Some(_)) => text.to_owned(),
        _ => format!("{local}+00:00"),
    })
}

/// The year, month, or day of a date or datetime, on its own wall clock.
pub fn date_part(text: &str, name: &str) -> Option<i64> {
    let (y, m, d) = day_of(moment(text)?.wall.div_euclid(DAY));
    Some(match name {
        "year" => y,
        "month" => m,
        "day" => d,
        _ => return None,
    })
}

// -- columns ---------------------------------------------------------------------------------------

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A `GLOB` pattern in which every `d` stands for a digit.
fn glob(pattern: &str) -> String {
    sql_text(&pattern.replace('d', "[0-9]"))
}

/// `YYYY-MM-DD` at the start of `c` names a day of the calendar. Plain comparisons, no date
/// function: an index may not call one on `now`, and the check must not stop a write.
fn day_exists(c: &str) -> String {
    let year = format!("CAST(substr({c}, 1, 4) AS INTEGER)");
    format!(
        "substr({c}, 6, 2) BETWEEN '01' AND '12' AND substr({c}, 9, 2) BETWEEN '01' AND \
         CASE substr({c}, 6, 2) WHEN '02' THEN CASE WHEN {year} % 4 = 0 AND ({year} % 100 <> 0 \
         OR {year} % 400 = 0) THEN '29' ELSE '28' END WHEN '04' THEN '30' WHEN '06' THEN '30' \
         WHEN '09' THEN '30' WHEN '11' THEN '30' ELSE '31' END"
    )
}

/// Whether the text of the column `c` is in the standard form.
pub(crate) fn standard(form: Form, c: &str) -> String {
    // the length in bytes: GLOB stops at a NUL byte, a comparison does not
    let length = |a: usize, b: usize| format!("length(CAST({c} AS BLOB)) IN ({a}, {b})");
    let shape = match form {
        Form::Date => format!("{} AND {c} GLOB {}", length(10, 10), glob("dddd-dd-dd")),
        Form::DateTime | Form::LocalDateTime => {
            let (zone, short) = if form == Form::DateTime {
                ("+00:00", 25)
            } else {
                ("", 19)
            };
            let base = "dddd-dd-ddT[0-2]d:[0-5]d:[0-5]d";
            format!(
                "{} AND ({c} GLOB {} OR {c} GLOB {}) AND substr({c}, 20, 7) <> '.000000' AND \
                 substr({c}, 12, 2) < '24'",
                length(short, short + 7),
                glob(&format!("{base}{zone}")),
                glob(&format!("{base}.dddddd{zone}")),
            )
        }
    };
    format!("typeof({c}) = 'text' AND {shape} AND {}", day_exists(c))
}

/// Whether the column holds a value in another form: the condition of its partial index. NULL is
/// left out with `typeof`, not `IS NOT NULL`: `SQLite` reads that of a `NOT NULL` column as true
/// in the `WHERE` of a query and not in that of an index, and then cannot use the index (#1391).
fn other_form(form: Form, column: &str) -> String {
    let c = quote(column);
    format!("typeof({c}) <> 'null' AND NOT ({})", standard(form, &c))
}

/// The name of the index that finds the values of `table.column` in another form.
pub fn index_name(table: &str, column: &str) -> String {
    format!("humemdb_form_{table}.{column}")
}

/// The statement that creates that index, to run once. The index holds only the values in
/// another form, so it is empty when the column is as it should be.
pub fn index_ddl(table: &str, column: &str, form: Form) -> String {
    format!(
        "CREATE INDEX {} ON {}({}) WHERE {}",
        quote(&index_name(table, column)),
        quote(table),
        quote(column),
        other_form(form, column)
    )
}

/// The `UPDATE` that rewrites, in `c`, the forms that name the same date as a `YYYY-MM-DD`.
fn date_update(c: &str) -> (String, String) {
    let compact = format!(
        "length(CAST({c} AS BLOB)) = 8 AND {c} GLOB {}",
        glob("dddddddd")
    );
    let dashed = format!(
        "CASE WHEN {compact} THEN substr({c}, 1, 4) || '-' || substr({c}, 5, 2) || '-' || \
         substr({c}, 7, 2) ELSE substr({c}, 1, 10) END"
    );
    // a time of day only when it is midnight, which loses nothing
    let midnight = format!(
        "{c} GLOB {} AND rtrim(replace(replace(substr({c}, 12), 'Z', ''), '+00:00', ''), \
         '0:.') = ''",
        glob("dddd-dd-dd[T ]00:00*")
    );
    let applies = format!(
        "typeof({c}) = 'text' AND (({compact}) OR ({midnight})) AND {}",
        day_exists(&format!("({dashed})"))
    );
    (dashed, applies)
}

/// The expression that rewrites a datetime text of `c`, and when it applies. It takes
/// `YYYY-MM-DD`, `T` or a space, `hh:mm`, optional `:ss` and a fraction, then what `zoned` asks
/// for: an offset (`Z` or `+hh:mm`, converted to UTC) or none. Only forms whose instant it keeps
/// exactly are taken: SQLite's date functions keep whole seconds here, and the fraction is
/// carried over as text.
fn datetime_update(c: &str, zoned: bool, suffix: &str) -> (String, String) {
    let seconds = format!("(substr({c}, 17, 1) = ':')");
    let time = format!("substr({c}, 12, CASE WHEN {seconds} THEN 8 ELSE 5 END)");
    let rest = format!("substr({c}, CASE WHEN {seconds} THEN 20 ELSE 17 END)");
    let zone_length = if zoned {
        format!("CASE WHEN {rest} GLOB '*Z' THEN 1 ELSE 6 END")
    } else {
        "0".to_owned()
    };
    let fraction = format!("substr({rest}, 1, length({rest}) - {zone_length})");
    let six = format!("substr(substr({fraction}, 2) || '000000', 1, 6)");
    let micro = format!("CASE WHEN {six} = '000000' THEN '' ELSE '.' || {six} END");
    let offset = if zoned {
        format!("CASE WHEN {rest} GLOB '*Z' THEN '+00:00' ELSE substr({rest}, -6) END")
    } else {
        "''".to_owned()
    };
    let whole =
        format!("strftime('%Y-%m-%dT%H:%M:%S', substr({c}, 1, 10) || 'T' || {time} || {offset})");
    let mut applies = vec![
        format!("typeof({c}) = 'text'"),
        format!("instr({c}, char(0)) = 0"),
        format!("{c} GLOB {}", glob("dddd-dd-dd[T ][0-2]d:[0-5]d*")),
        format!("substr({c}, 12, 2) < '24'"),
        day_exists(c),
        format!(
            "(NOT {seconds} OR substr({c}, 17, 3) GLOB {})",
            glob(":[0-5]d")
        ),
        format!(
            "({fraction} = '' OR ({seconds} AND {fraction} GLOB {} AND substr({fraction}, 2) NOT \
             GLOB '*[^0-9]*' AND rtrim(substr({fraction}, 8), '0') = ''))",
            glob(".d*")
        ),
    ];
    if zoned {
        applies.push(format!(
            "({rest} GLOB '*Z' OR substr({rest}, -6) GLOB {})",
            glob("[+-]dd:[0-5]d")
        ));
    }
    applies.push(format!("{whole} IS NOT NULL"));
    (
        format!("{whole} || {micro} || {}", sql_text(suffix)),
        applies.join(" AND "),
    )
}

/// The two statements that refuse a comparison of `table.column` until the column is known to
/// hold the standard form: each returns no row when it may go on, and else the code of a refusal
/// and the message that names what to run. They run in this order, before the query: the index
/// is there, and it is empty.
pub fn checks(table: &str, column: &str, form: Form) -> [String; 2] {
    let code = sql_text(&format!("{}{FEATURE}", crate::REFUSAL_PREFIX));
    let (t, c) = (quote(table), quote(column));
    let name = format!("{table}.{column}");
    let index = index_name(table, column);
    let ddl = index_ddl(table, column, form);
    // the main and the temporary schema
    let schemas = ["sqlite_schema", "sqlite_temp_schema"];
    let no_index: Vec<String> = schemas
        .iter()
        .map(|schema| {
            format!(
                "NOT EXISTS (SELECT 1 FROM {schema} WHERE type = 'index' AND name = {} AND \
                 tbl_name = {} COLLATE NOCASE AND sql = {})",
                sql_text(&index),
                sql_text(table),
                sql_text(&ddl)
            )
        })
        .collect();
    let any = |what: &str, condition: String| {
        let each: Vec<String> = schemas
            .iter()
            .map(|schema| format!("(SELECT {what} FROM {schema} WHERE {condition} LIMIT 1)"))
            .collect();
        format!("coalesce({})", each.join(", "))
    };
    let table_exists = any(
        "1",
        format!(
            "type = 'table' AND name = {} COLLATE NOCASE AND sql NOT LIKE 'CREATE VIRTUAL%'",
            sql_text(table)
        ),
    );
    // an index of that name with another definition is dropped first
    let drop = any(
        &sql_text(&format!("DROP INDEX {}; ", quote(&index))),
        format!("name = {}", sql_text(&index)),
    );
    let missing = format!(
        "SELECT {code}, CASE WHEN {table_exists} THEN {} || coalesce({drop}, '') || {} ELSE {} \
         END WHERE {}",
        sql_text(&format!(
            "to compare {name}, create the index that finds values in another form, run: "
        )),
        sql_text(&ddl),
        sql_text(&format!(
            "compare {name} in a table: a view or a virtual table cannot have the index that \
             finds values in another form"
        )),
        no_index.join(" AND ")
    );
    let other = other_form(form, column);
    let update = |expression: &str, applies: &str| {
        format!("UPDATE {t} SET {c} = {expression} WHERE {other} AND {applies}")
    };
    let by_hand = format!(
        "no statement here rewrites it without guessing: list such rows with SELECT * FROM {t} \
         WHERE {other} and correct them"
    );
    // the advice depends on what the first such value looks like; each command ends its message,
    // after `run: `
    let advice = match form {
        Form::Date => {
            let (e, a) = date_update(&c);
            format!(
                "CASE WHEN {a} THEN {} ELSE {} END",
                sql_text(&format!("to rewrite such values, run: {}", update(&e, &a))),
                sql_text(&by_hand)
            )
        }
        Form::DateTime => {
            let (e, a) = datetime_update(&c, true, "+00:00");
            let (le, la) = datetime_update(&c, false, "+00:00");
            format!(
                "CASE WHEN {a} THEN {} WHEN {la} THEN {} ELSE {} END",
                sql_text(&format!(
                    "to rewrite the values that carry an offset as UTC (the offset itself is \
                     not kept), run: {}",
                    update(&e, &a)
                )),
                sql_text(&format!(
                    "it has no offset: if such values are local times, declare the property \
                     localdatetime; if they are UTC times, as CURRENT_TIMESTAMP writes them, \
                     run: {}",
                    update(&le, &la)
                )),
                sql_text(&by_hand)
            )
        }
        Form::LocalDateTime => {
            let (e, a) = datetime_update(&c, false, "");
            format!(
                "CASE WHEN {a} THEN {} ELSE {} END",
                sql_text(&format!("to rewrite such values, run: {}", update(&e, &a))),
                sql_text(&format!(
                    "{by_hand}, or declare the property datetime if the values carry an offset"
                ))
            )
        }
    };
    let example = match form {
        Form::Date => "2026-01-31",
        Form::DateTime => "2026-01-31T09:30:00+00:00",
        Form::LocalDateTime => "2026-01-31T09:30:00",
    };
    let found = format!(
        "SELECT {code}, {} || quote({c}) || {} || ({advice}) FROM {t} INDEXED BY {} WHERE \
         {other} LIMIT 1",
        sql_text(&format!("{name} holds ")),
        sql_text(&format!(
            ", which is not the standard form of the column, as in {example}: "
        )),
        quote(&index)
    );
    [missing, found]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_count_the_gregorian_calendar() {
        assert_eq!(days_from(0, 1, 1), 0);
        assert_eq!(days_from(0, 3, 1), 60);
        assert_eq!(days_from(1970, 1, 1), 719_528);
        for days in (0..3_652_424).step_by(97) {
            let (y, m, d) = day_of(days);
            assert_eq!(days_from(y, m, d), days);
        }
        assert_eq!(day_of(days_from(2024, 2, 29)), (2024, 2, 29));
        assert_ne!(day_of(days_from(2026, 2, 29)), (2026, 2, 29));
    }

    #[test]
    fn a_parameter_in_utc_or_without_offset_takes_the_standard_form() {
        for (given, bound) in [
            ("2026-01-31T09:30:00Z", "2026-01-31T09:30:00+00:00"),
            ("2026-01-31T09:30:00-00:00", "2026-01-31T09:30:00+00:00"),
            (
                "2026-01-31T09:30:00.000000000+00:00",
                "2026-01-31T09:30:00+00:00",
            ),
            ("2026-01-31T09:30:00.5Z", "2026-01-31T09:30:00.500000+00:00"),
            ("2026-01-31T09:30:00.000", "2026-01-31T09:30:00"),
        ] {
            assert_eq!(parameter_text(given).as_deref(), Some(bound), "{given}");
            assert_eq!(restore(bound), None, "{bound}");
        }
        for bad in [
            "2026-02-29T00:00:00Z",
            "2026-01-31T09:30Z",
            "2026-01-31 09:30:00Z",
            "2026-01-31T09:30:00+18:01",
            "2026-01-31T09:30:00.0000001Z",
            "0000-01-01T00:00:00+01:00",
        ] {
            assert_eq!(parameter_text(bad), None, "{bad}");
        }
    }

    #[test]
    fn keys_order_by_instant_then_offset_and_come_back() {
        // in Cypher's order, as Neo4j 2026.10.2 orders them
        let ordered = [
            "2026-01-01T09:29:59.999999+00:00",
            "2026-01-01T04:30:00-05:00",
            "2026-01-01T08:30:00-01:00",
            "2026-01-01T09:30:00+00:00",
            "2026-01-01T09:49:32+00:19:32",
            "2026-01-01T10:30:00+01:00",
            "2026-01-01T12:30:00+03:00",
            "2025-12-31T23:30:00.000001-10:00",
            "2026-01-01T10:30:00.000001+01:00",
            "2026-01-01T09:30:00.000002+00:00",
            "2026-01-01T09:00:00-01:00",
        ];
        let keys: Vec<String> = ordered.iter().map(|t| parameter_text(t).unwrap()).collect();
        for (i, pair) in keys.windows(2).enumerate() {
            assert!(pair[0] < pair[1], "{} {}", ordered[i], ordered[i + 1]);
        }
        for (text, key) in ordered.iter().zip(&keys) {
            assert_eq!(restore(key).unwrap_or_else(|| key.clone()), *text);
        }
        assert_eq!(restore("a\u{1}b"), None);
    }

    #[test]
    fn an_offset_is_told_from_the_date() {
        assert!(has_offset("2026-01-31T09:30:00Z"));
        assert!(has_offset("2026-01-31T09:30:00.5-05:00"));
        assert!(!has_offset("2026-01-31T09:30:00.5"));
        assert!(!has_offset("soon"));
    }
}
