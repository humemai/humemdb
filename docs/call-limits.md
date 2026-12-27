# Limits for one call

A statement can run for minutes, or build a result that fills the memory. `humemdb.limits` (Rust: `humemdb::Limits`), added in 0.9.0, sets a time limit, a row limit, and a size limit for the calls made inside it, on the thread that makes them.

```python
import humemdb

conn = humemdb.connect(":memory:")
with humemdb.limits(timeout=0.2, max_rows=2):
    cursor = conn.execute("VALUES (1), (2), (3)")
    print(cursor.fetchall(), cursor.truncated)
    try:
        conn.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) "
            "SELECT count(*) FROM n"
        )
    except humemdb.OperationalError as error:
        print(error.code)
conn.close()
```

```text
[(1,), (2,)] True
timeout
```

In Rust, `limits.run(|| db.query(sql, &[]))`, or `let _scope = limits.enter();`.

| Python | Rust | What it does |
|---|---|---|
| `timeout` (seconds) | `Limits::time` | Stops the call with the code `timeout` when the time is up. |
| `max_rows` | `Limits::rows` | Cuts each result after that many rows. |
| `max_bytes` | `Limits::bytes` | Cuts each result before the row that would pass that size, counted as below. |

The size of a result counts the bytes of its texts and blobs, and 8 for each other value. A date or a datetime is a text. A list, a map, a node, or a relationship counts what is in it, its keys and labels as texts.

The time is counted from entering the block, so put one call in it for a limit per call. It covers the wait for the writer and for a free reader connection, and it stops SQLite and DuckDB. A call that reports `timeout` has stored nothing of its write. Once a call has committed, the time limit no longer stops it: it reports success, and in a script that commits part of the way, the statements after the commit run without a limit. In a transaction block, a time limit that stops a SQL statement that only reads leaves the block open; one that stops any other statement, a Cypher statement included, rolls the block's transaction back. SQLite looks at the clock between instructions, and one instruction, such as a large sort, can run past the time.

A cut result says so: `truncated` is `True` on the cursor or the Cypher result (Rust: `Rows::truncated`). A read stops at the limit. A statement that writes is never cut: it runs to its end, its counters are complete, and only the rows it returns are cut.

The limits belong to a thread. Do not hold one across an `await`, since other coroutines of the thread would run inside it.

## DuckDB's memory

`connect(path, duckdb_memory=2_000_000_000)` (Rust: `Options::duckdb_memory`), added in 0.9.0, is the most memory in bytes that DuckDB takes for the analytical copy. Without it DuckDB's own default applies, 80% of the machine's memory. It does not count SQLite's memory.
