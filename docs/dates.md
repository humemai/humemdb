# Dates and datetimes

SQLite does not check what a column holds, and it compares text character by character. So a column that is a Cypher date or datetime holds **one standard text form**, and HumemDB checks that before a statement compares it.

## The standard form

| Property type | Stored text | Python value it comes from |
|---|---|---|
| `date` | `2026-01-31` | `date.isoformat()` |
| `datetime` | `2026-01-31T09:30:00+00:00`, with `.ffffff` only when the fraction is not zero | `isoformat()` of an aware datetime in UTC |
| `localdatetime` | the same without `+00:00` | `isoformat()` of a naive datetime |

Dates are never inferred from the tables: [declare the column's type](mapping.md#dates-lists-and-other-types) with `CAST(column AS DATE) AS column` in `CREATE PROPERTY GRAPH`.

## Parameters

A `datetime.date` or `datetime.datetime` parameter is a Cypher date or datetime. A `str` is a string, which never equals a date, as in Neo4j. Dates and datetimes come back as `datetime.date` and `datetime.datetime`.

```python
import datetime

import humemdb

conn = humemdb.connect(":memory:")
conn.execute("CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, day TEXT, at TEXT)")
conn.execute(
    """
    CREATE PROPERTY GRAPH g VERTEX TABLES (
        event LABEL Event PROPERTIES (
            name, CAST(day AS DATE) AS day, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at
        )
    )
    """
)
conn.execute(
    "INSERT INTO event(name, day, at) VALUES (?, ?, ?)",
    (
        "kickoff",
        datetime.date(2026, 1, 1),
        datetime.datetime(2026, 1, 1, 9, 30, tzinfo=datetime.timezone.utc),
    ),
)
# a row written in another form: Z instead of +00:00
conn.execute(
    "INSERT INTO event(name, day, at) VALUES ('review', '2026-03-01', '2026-03-01T10:00:00Z')"
)

result = conn.cypher("MATCH (e:Event) WHERE e.name = 'kickoff' RETURN e.day AS day, e.at AS at")
print(result.data())
```

```text
[{'day': datetime.date(2026, 1, 1), 'at': datetime.datetime(2026, 1, 1, 9, 30, tzinfo=datetime.timezone.utc)}]
```

## The first comparison is refused

The first statement that compares, orders, or groups by such a column is refused with `NotSupportedError`, and the message names the SQL to run. A statement that only returns the column is not checked.

```python
since = datetime.date(2026, 2, 1)
query = "MATCH (e:Event) WHERE e.day >= $since RETURN e.name AS name"
try:
    conn.cypher(query, since=since)
except humemdb.NotSupportedError as error:
    message = str(error)
    print(message[: message.index(" WHERE ")], "WHERE ...")  # the condition is long
```

```text
not supported yet (read.temporal): to compare event.day, create the index that finds values in another form, run: CREATE INDEX "humemdb_form_event.day" ON "event"("day") WHERE ...
```

HumemDB creates no index and rewrites no value by itself. There are up to two statements to run:

1. `CREATE INDEX "humemdb_form_<table>.<column>" ...`: a partial index that holds only the values in another form, so it is empty when the column is as it should be. You create it once, and every statement that compares the column checks that it is empty.
2. `UPDATE ... SET ...`, when the column holds another form, such as `Z`, `+01:00`, a space in place of the `T`, or another number of fraction digits. Rewriting a value that has an offset to UTC keeps the instant and drops the offset. A value without an offset in a `datetime` column is rewritten only as UTC, which the message says before it names the statement. Values that no statement can rewrite without guessing are listed for you to correct.

A loop that runs what each refusal names looks like this. Read the SQL before you run it.

```python
def read(query, **parameters):
    for _ in range(3):
        try:
            return conn.cypher(query, parameters).data()
        except humemdb.NotSupportedError as error:
            _, found, sql = str(error).partition("run: ")
            if not found:  # no statement rewrites such a value: the message says what to correct
                raise
            print("running:", sql.split()[0])
            conn.executescript(sql)
    raise RuntimeError("still refused")


print(read(query, since=since))
until = datetime.datetime(2026, 12, 31, tzinfo=datetime.timezone.utc)
print(read("MATCH (e:Event) WHERE e.at <= $until RETURN e.name AS name ORDER BY e.at", until=until))
print(conn.execute("SELECT at FROM event ORDER BY id").fetchall())
```

```text
running: CREATE
[{'name': 'review'}]
running: CREATE
running: UPDATE
[{'name': 'kickoff'}, {'name': 'review'}]
[('2026-01-01T09:30:00+00:00',), ('2026-03-01T10:00:00+00:00',)]
```

The index uses plain SQL, so other SQLite programs can keep writing the table. Each write checks the new value against the index's condition.

## A date in the statement

`date('2026-01-31')`, `datetime('2026-01-31T09:30:00Z')`, and `localdatetime('2026-01-31T09:30:00')` with one string literal are the same value as the parameter of that type, so they compare, order, and write as a parameter does, and the first comparison of a column needs the same index. A `datetime` text without an offset is in UTC, as in Neo4j. A caller that cannot pass a `datetime` object, such as an agent that replies in JSON, writes the value in the statement: `WHERE e.at > datetime('2026-03-01T00:00:00Z')`, or `CREATE (:Event {at: datetime('2026-03-01T09:30:00Z')})`. A text parameter for a date or datetime property, in a comparison or in a write, is refused with that fix. A text that is no date is refused with the form to write, and so is `datetime($text)` (a parameter or a column): pass a `datetime.datetime` as the parameter instead.

```python
for row in conn.cypher("MATCH (e:Event) WHERE e.at >= datetime('2026-02-01T00:00:00Z') RETURN e.name AS name"):
    print(row["name"])
```

```text
review
```

## The time now, and durations

From 0.7.0: the clock in a read, `date()` and `localdatetime()` with no argument in a write too, `duration()`, the measures other than `duration.inDays()`, `date(x)` outside those measures, `datetime(x)` and `localdatetime(x)` anywhere, and `.year`, `.month`, and `.day`. In 0.6.0, `duration.inDays()` gives only `.days`, and of two datetimes written without `date()` counts calendar days, not whole periods of 24 hours.

`date()`, `datetime()`, `localdatetime()`, and `timestamp()` with no argument read the clock once for each statement, in UTC. A duration is added to a date, a datetime, or a local datetime, or taken away from it, so a statement can ask for the last 7 days, and the comparison searches the index of the column:

```python
for row in conn.cypher(
    "MATCH (e:Event) WHERE e.at > datetime('2026-03-05T00:00:00Z') - duration('P7D') RETURN e.name AS name"
):
    print(row["name"])
```

```text
review
```

In a statement that runs today, write `WHERE e.at > datetime() - duration('P7D')`. `duration()` takes an ISO-8601 text (`'P1Y2M3W4DT5H6M7.5S'`) or a map (`{days: 7}`, `{days: $days}`) of `years`, `months`, `weeks`, `days`, `hours`, `minutes`, `seconds`, `milliseconds`, and `microseconds`. As in Neo4j:

- Months are added first, then days, then the time. A day past the end of a month becomes its last day: `date('2024-01-31') + duration('P1M')` is `2024-02-29`.
- A date takes the whole days of the time and drops the rest: `PT25H` adds one day, `PT23H` none.
- A datetime keeps its offset.
- A unit of a map that is null is left out, and a map with no other unit raises an error. A null date gives null.

A result outside the years 0000 to 9999 raises an error.

## The date of a datetime

From 0.7.0.

`date(x)` takes the date of a date or datetime, on its own wall clock. `localdatetime(x)` drops the offset of a datetime, and `datetime(x)` reads a local datetime in UTC. They work wherever an expression does: `WHERE`, `RETURN`, grouping, `ORDER BY`, and the values of `CREATE` and `SET`. So a statement can ask for the events of one day, or of today with `date(e.at) = date()`:

```python
for row in conn.cypher(
    "MATCH (e:Event) WHERE date(e.at) = date('2026-03-01') RETURN e.name AS name, date(e.at) AS day"
):
    print(row["name"], row["day"])
```

```text
review 2026-03-01
```

A comparison of `date(e.at)` using `=`, `<`, `<=`, `>`, or `>=` with a date that does not depend on the row (a literal, a parameter, `date()`, or one of these plus or minus a duration) searches the index of the column. For a label mapped to one table, a simple `WITH` can pass such a date to `MATCH` and keep that range, as in `WITH date('2026-03-01') AS d MATCH (e:Event) WHERE date(e.at) = d RETURN e.name AS name`, and the date may be moved by a duration on either side of the `WITH`. Like any comparison of the column, it needs the [index of the standard form](#the-first-comparison-is-refused).

- `date(null)` is null. A number, a boolean, a list, a node, or a relationship raises `TypeError`, and so do `datetime()` and `localdatetime()` of a date, as in Neo4j.
- The value must be a date or a datetime on every row, by the mapping, the query, or the parameter's value. Text is taken only as [one string literal](#a-date-in-the-statement).
- In `UNWIND $days AS d RETURN date(d) AS day`, pass a Python list of dates, datetimes with or without offsets, and `None`. Each datetime keeps its own calendar day. For mixed types, return `date(d)`, `d.year`, `d.month`, or `d.day`. For a filter or write, project a single type first and use the new name throughout, as in `UNWIND $days AS d WITH date(d) AS day WHERE day.year = 2026 RETURN day`. A `WHERE` that still needs a dropped `d`, a `SET` that reads it directly, and a `RETURN` that reads it after a write are refused. For nested lists or a parameter returned directly, keep one temporal type per list.
- When one table declares a date and another keeps the same property in JSON, Cypher checks the selected value on each row. For example, `date(coalesce(x.d, null))` raises `TypeError` if `x.d` is a number. The same check applies after `CASE` and `WITH`.

## A datetime from a number since 1970

From 0.7.0.

`datetime({epochMillis: n})` and `datetime({epochSeconds: n})` are the datetime in UTC that many milliseconds or seconds after 1970-01-01T00:00:00Z, before it when `n` is negative. So a statement can read the parts of a time that a column holds as a number:

```python
for row in conn.cypher(
    "WITH datetime({epochMillis: $millis}) AS b RETURN b.year AS year, b.month AS month, b.day AS day",
    millis=-14182940000,
):
    print(row["year"], row["month"], row["day"])
```

```text
1969 7 20
```

`n` is an integer. As in Neo4j, a null is an error here, not a null, so leave the rows without a number out first (`WHERE p.birthday IS NOT NULL`). Other keys, such as `nanosecond` or `timezone` beside these, are refused. One limit: in the `WHERE` of an `OPTIONAL MATCH`, a guard such as `$n IS NOT NULL AND e.at >= datetime({epochMillis: $n})` does not keep the call from running when `e.at` has an index, so a null `n` raises there; `duration({days: $n})` does the same.

## Between two dates

`duration.between(a, b)`, `duration.inMonths(a, b)`, `duration.inDays(a, b)`, and `duration.inSeconds(a, b)` measure from `a` to `b`, negative when `b` is earlier. Read a part of the result, such as `.days`, `.months`, or `.seconds` (all of Neo4j's parts, `.years` to `.nanosecondsOfSecond`). Each argument is a date, a datetime, or a local datetime. A date counts as its midnight, and where only one side has an offset, the other is read in it.

```python
for row in conn.cypher(
    "MATCH (e:Event) RETURN e.name AS name, duration.inDays(date(e.at), date('2026-03-31')).days AS days ORDER BY e.at"
):
    print(row["name"], row["days"])
```

```text
kickoff 89
review 30
```

A date or datetime also has `.year`, `.month`, and `.day`, read in its own offset (mapped `datetime` columns hold UTC). So does a value that is a date on one row and a datetime on another, such as `coalesce(e.day, e.at)`, or a property that is declared `date` on one label and `datetime` on another.

In a mixed list literal, `head()` and `last()` can distinguish a map of scalar literals from a value of a single known temporal type. For example, `head([{year: 1}, e.at]).year` reads the map key and returns `1`. With a datetime in `e.at`, `last([{year: 1}, e.at]).year` returns its calendar year.

`CASE` and `coalesce()` can pick a date or datetime on one row and a map of literal values, written there, on another. `.year`, `.month`, and `.day` are then read from the value that is picked: with a null `e.day`, `coalesce(e.day, {year: 1}).year` is `1`. A map that holds a parameter or a column, or that repeats the key, is still refused there, and so is a map that is not the last value of `coalesce()`.

A date or datetime in a map written in the statement keeps its parts when the map passes through `WITH` or another map, as in `WITH {d: coalesce(e.day, e.at)} AS m RETURN m.d.year`.

## Comparing datetimes

- As in Neo4j, two datetimes are equal only when both the instant and the offset match, and the order is by instant, then offset. A parameter `2026-01-01T10:30:00+01:00` is not equal to a stored `2026-01-01T09:30:00+00:00`, and it comes after it.
- A naive datetime is a local datetime. It equals no value of a `datetime` column, and ordering the two is refused.
- Parameters need no preparation.

## Not supported

- A value that is a date or datetime on one row and something else on another, such as `coalesce(e.at, 'never')` or `coalesce()` of an `at` column and a naive parameter, is not compared, ordered, or grouped by: SQL would compare the two as text. Returned as it is, it comes back as ISO-8601 text.
- `toString()` of a date or datetime is refused.
- A fraction of a second finer than a microsecond is refused.
- An offset is at most 18 hours.
- A duration as a value of its own (returned, stored, or given a name by `WITH`), its arithmetic with another duration or a number, times of day without a date, time zones by name, temporal values built from a map (other than [`epochMillis` and `epochSeconds`](#a-datetime-from-a-number-since-1970)), `truncate()`, and other parts of a date than `.year`, `.month`, and `.day` are refused, with the way to write it where there is one.
