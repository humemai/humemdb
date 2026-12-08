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

## Days between two dates

`duration.inDays(date(a), date(b)).days` is the number of whole days from `a` to `b`, negative when `b` is earlier. Each argument is `date(x)` of a date, a datetime, or a local datetime (a mapped column, or a literal), or `date('2026-01-31')`. The date of a datetime is the date in its own offset, and mapped datetime columns hold UTC. A datetime parameter, or a literal with an offset other than zero, is refused with the fix. No other form of a duration is built: `.months`, `duration.between()`, and `duration({days: 3})` are refused.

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

## Comparing datetimes

- As in Neo4j, two datetimes are equal only when both the instant and the offset match, and the order is by instant, then offset. A parameter `2026-01-01T10:30:00+01:00` is not equal to a stored `2026-01-01T09:30:00+00:00`, and it comes after it.
- A naive datetime is a local datetime. It equals no value of a `datetime` column, and ordering the two is refused.
- Parameters need no preparation.

## Not supported

- A value that is a date or datetime on one row and something else on another, such as `coalesce(e.at, 'never')` or `coalesce()` of an `at` column and a naive parameter, is not compared, ordered, or grouped by: SQL would compare the two as text. Returned as it is, it comes back as ISO-8601 text.
- `toString()` of a date or datetime is refused.
- A fraction of a second finer than a microsecond is refused.
- An offset is at most 18 hours.
- Cypher temporal functions are [not built](cypher.md#what-is-refused), except `date('...')`, `datetime('...')`, and `localdatetime('...')` with one string literal [as in a statement](#a-date-in-the-statement), `datetime()` and `timestamp()` with no argument as a [written value](cypher.md#creating-nodes), and [`duration.inDays(date(a), date(b)).days`](#days-between-two-dates).
