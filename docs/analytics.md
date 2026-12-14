# Analytical queries

An analytical query (a count, a sum, or an average over many rows) runs about 30 times faster in DuckDB than in SQLite, and a lookup of one row runs about 90 times slower ([the measurements](research/duckdb-integration.md#9-timed-run-of-2026-12-01-on-the-laptop)). HumemDB therefore keeps a copy of your tables in a DuckDB file and runs one call on it: `query_analytical` in Python and Rust. Every other call stays on SQLite. HumemDB does not yet pick the engine for an ordinary query, so you name the analytical call yourself.

The copy is optional. It is built only when you build HumemDB with the cargo feature `analytics`, because that compiles DuckDB in (a longer build and about 52 MiB more binary). Without the feature, `query_analytical` raises `NotSupportedError` in Python and returns `Error::Refused` in Rust, and says how to build it.

## Run one

The text is DuckDB SQL, not SQLite's, and it is read only. The tables have the names they have in SQLite.

```python
import os

import humemdb

conn = humemdb.connect("memory.db")
conn.executescript("""
CREATE TABLE memories (id INTEGER PRIMARY KEY, agent TEXT, kind TEXT, importance REAL);
INSERT INTO memories (agent, kind, importance) VALUES
  ('ada', 'fact', 0.5), ('ada', 'plan', 1.0), ('bo', 'fact', 0.25);
""")

cur = conn.query_analytical(
    "SELECT agent, count(*) AS n, avg(importance) AS mean FROM memories GROUP BY agent ORDER BY agent"
)
print([d[0] for d in cur.description])
print(cur.fetchall())
```

```text
['agent', 'n', 'mean']
[('ada', 2, 0.75), ('bo', 1, 0.25)]
```

A later call sees every transaction committed since, from this connection or from another program that writes the file:

```python
conn.execute("INSERT INTO memories (agent, kind, importance) VALUES ('bo', 'plan', 0.75)")
print(conn.query_analytical("SELECT agent, count(*) FROM memories GROUP BY agent ORDER BY agent").fetchall())
print(os.path.exists("memory.db-duckdb"))
```

```text
[('ada', 2), ('bo', 2)]
True
```

The same in Rust, which needs `humemdb = { ..., features = ["analytics"] }`:

```rust
use humemdb::{Database, Value};

fn main() -> Result<(), humemdb::Error> {
    let dir = std::env::temp_dir().join(format!("humemdb-doc-analytics-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("memory.db"))?;
    db.execute_batch(
        "CREATE TABLE memories (id INTEGER PRIMARY KEY, agent TEXT, importance REAL);
         INSERT INTO memories (agent, importance) VALUES ('ada', 0.5), ('ada', 1.0), ('bo', 0.25);",
    )?;
    let rows = db.query_analytical(
        "SELECT agent, count(*) FROM memories WHERE importance >= ? GROUP BY agent ORDER BY agent",
        &[Value::Real(0.5)],
    )?;
    assert_eq!(rows.to_values(), vec![vec![Value::from("ada"), Value::from(2)]]);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
    Ok(())
}
```

A result comes back as SQLite values: integers, reals, text, blobs, a date as ISO text, a list as a list. A result type that has no such value (an interval, a struct) comes back as its text.

## How the copy is kept

The SQLite file stays the only truth. The copy is the file `<file>-duckdb` beside it, as `-wal` is, and you can delete it at any time: the next call builds it again from the file.

- Three triggers on each table (insert, update, delete) write the rowid of a changed row to a log table, `humemdb_analytics_log`, in the same transaction as the change. A commit and its log entry are one write, so a write from any program is logged, and a rolled-back transaction leaves nothing.
- Before each analytical query, HumemDB reads the log after the copy's watermark (the last entry applied), deletes those rows from the copy, reads them again from SQLite, and moves the watermark, in one DuckDB transaction. Applying an entry twice gives the same copy. A crash at any point leaves a copy that the next call catches up and never one that is wrong, and a failed catch-up changes nothing.
- The copy is built again from SQLite when it is missing or unreadable, belongs to another file, is further on than the log reaches, or when the file's schema changed (any `CREATE`, `ALTER`, or `DROP`, and `VACUUM`).
- The copy has no index on the row key: on 100,000 changes to a table of 6 million rows an index made applying slower ([the note](research/duckdb-integration.md)).

## What it costs

| what | cost | measured on |
|---|---|---|
| first call, and the first call after a schema change | building the copy: about 4.8 s per million rows | [#22](https://github.com/humemai/humemdb/issues/22), cold rebuild |
| each call | waiting for the catch-up: 7.5 to 22.3 ms (p50) while the file is being written | timed run of 2026-12-01 |
| a write | 1.49 times as long for one row in its own transaction, about 1.0 times for 10,000 rows | timed run of 2026-12-01 |
| disk | the copy is about a quarter of the SQLite file | timed run of 2026-12-01 |
| the log | grows until a call catches up; the call removes what the copy has taken | |

## What it does not do

- It does not choose the engine for you. An ordinary `query` or `execute` runs on SQLite. Routing a query to DuckDB by itself is a later step.
- A table with no rowid (`WITHOUT ROWID`), a virtual table, and a table whose name begins with `humemdb_` are not in the copy.
- A column keeps the type its declaration gives it in SQLite's rules (`INTEGER` as 64-bit integer, `REAL`, `FLOAT`, `DOUBLE`, `DECIMAL`, and `NUMERIC` as double, `DATE` as date, `TEXT` and the rest as text, `BLOB` as blob). A value that does not fit, such as text in an `INTEGER` column, stops the call with an error that names the column.
- Only one process at a time can open the copy (DuckDB's file lock): a second process gets `Busy` and can still use SQLite.
- It runs outside a transaction block only: it sees committed data, and a block's own writes are not yet committed. A database in memory has no copy.
- The query is DuckDB SQL. The two dialects differ in places ([routing and dialect](research/routing-and-dialect.md)), and nothing translates.
- It does not write: only `SELECT`, `WITH`, `FROM`, `VALUES`, `EXPLAIN`, `DESCRIBE`, `SUMMARIZE`, `SHOW`, `TABLE`, `PIVOT`, and `UNPIVOT` are accepted.
- If you restore the SQLite file from a backup, delete the copy.
