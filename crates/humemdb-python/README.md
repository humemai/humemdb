# humemdb (Python)

<!-- mcp-name: io.github.humemai/humemdb -->

The Python binding of HumemDB, built in Rust with PyO3 and maturin as one abi3 wheel per platform for CPython 3.11 and later. Early release: `0.10.0` is on PyPI, and the API will change.

```python
import humemdb

conn = humemdb.connect("memory.db")
conn.execute("CREATE TABLE IF NOT EXISTS person(id INTEGER PRIMARY KEY, name TEXT)")
with conn.transaction():
    conn.execute("INSERT INTO person(name) VALUES (?)", ("Ada",))
for record in conn.cypher("MATCH (p:person) RETURN p.name AS name"):
    print(record["name"])

# a cursor and a Cypher result are Arrow streams; pyarrow and polars are optional
import pyarrow

table = pyarrow.table(conn.execute("SELECT * FROM person"))
```

The latest release is `0.10.0`, on PyPI; it installs with `uv add humemdb`. CI builds the abi3 wheel for manylinux_2_28 (x86-64 and arm64), musllinux_1_2 (x86-64), macOS (arm64), and Windows (x86-64).

From 0.6 the package has DuckDB inside, and a read that pays for it can run on a DuckDB copy of your tables ([limits](https://github.com/humemai/humemdb/blob/main/docs/limits.md)). A build from source therefore needs a C++ compiler and takes minutes longer.

The documentation is at <https://docs.humem.ai/humemdb/>, and [a runnable example](https://github.com/humemai/humemdb/blob/main/crates/humemdb-python/examples/quickstart.py) is in the repository.

## Speed

`bench/bench.py` measures what a call and a value cost against `sqlite3` in one process, and what the pieces of one call cost (an interpreter-lock round trip, a cursor, the engine call, a parameter, a fetch). Build the wheel, then run it from this directory (untimed: the ratios are what it is for, the official timed run is [#161](https://github.com/humemai/humemdb/issues/161)):

```bash
uv build --wheel -o dist
uv run --no-project --with dist/humemdb-*.whl --with pyarrow python -I bench/bench.py all
```

Where the binding stands against the targets of the plan, and what the misses are, is in [the research note](https://github.com/humemai/humemdb/blob/main/docs/research/python-binding.md#where-the-binding-stands-against-the-targets). Those figures are an untimed screening on one laptop; the timed run on a quiet lane is the study.

Ctrl-C stops a long statement: a `KeyboardInterrupt` ends it within 100 ms (3 ms in a screening), the statement's transaction rolls back, and the connection goes on. SQLite calls a check every 10,000 instructions of a statement, and the check looks for a signal at most every 10 ms; it costs about 35 ns for each statement that runs.

The release profile of the workspace builds with one codegen unit and fat link-time optimisation. The binding is a cdylib over the engine, and without it the cost of a call moved by 4 to 5 percent between builds that changed only code off its path; with it a trivial call, a lookup and a node value are 6 to 15 percent cheaper (#161).

A SQL `?` placeholder takes one scalar (None, bool, int, float, str, bytes, a date or datetime, or a float32 vector buffer), as in every SQL driver. A list, tuple or dict raises `ProgrammingError` that names the fix (#544): for `IN`, write one `?` per item (`IN (?, ?, ?)`); to store or match JSON, pass `json.dumps(value, separators=(",", ":"), sort_keys=True)` text (compact with sorted keys, the form lists and dicts were stored in before), and read a list back with `IN (SELECT value FROM json_each(?))`. Cypher parameters (`conn.cypher(query, params)`) take lists and dicts as values.

SQL statements go through a per-connection cache of 128 prepared statements, as in `sqlite3`: a statement that SQLite's authorizer noted something on (a temp object, an attached database, a `PRAGMA`, `last_insert_rowid()`) is not cached, since a cached run would not note it again.

A database in memory (`":memory:"`) is a `memdb` file to SQLite, so its pages are copied into the page cache when read. Its connections take a page cache of up to 128 MiB (SQLite's default is 2 MB), which grows only with what is read, so that a random read of a larger table does not evict and copy again. A file keeps SQLite's default.
