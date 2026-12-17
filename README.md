# HumemDB

HumemDB is an embedded database for agent memory. One file, two languages (SQL and Cypher), and one engine so far: SQLite runs transactions and every query. DuckDB for analytics and routing each read to the right engine exist only behind the `analytics` build feature, off by default and not in the published wheel ([limits](docs/limits.md)). Keyword and vector search are built in.

Documentation: <https://docs.humem.ai/humemdb/>, for what works today and how to build it from source.

Status: early, restarted from scratch on 2026-11-15, and the latest release, `0.3.0` (the first was `0.2.0`), is on PyPI; its API will change. `humemdb-cypher` compiles the version 0 Cypher reads to SQLite (M1), and the writes `CREATE`, `MERGE` of a node or a relationship, `SET`, `REMOVE`, `DELETE`, and `DETACH DELETE` over mapped tables ([#48](https://github.com/humemai/humemdb/issues/48)); every other write is refused with its fix. `humemdb` has a minimal `Database` over one SQLite file, with SQL and Cypher in the same transactions and a cache of compiled Cypher; its API is unstable until [#19](https://github.com/humemai/humemdb/issues/19) settles it ([#21](https://github.com/humemai/humemdb/issues/21)). The first release (M2) runs everything on SQLite, with keyword and vector search (the vector search takes a filter inside it, as Neo4j's `SEARCH ... WHERE ... LIMIT k` does). DuckDB, routing, the DuckDB renderer for Cypher, and tiervec come after. The release bar of [#226](https://github.com/humemai/humemdb/issues/226) is what `0.2.0` was released under: at least 80% of the 100 agent tasks right on the first try through the installed Python package, no known silent wrong answer, and a clean install (`uv add humemdb` and the quickstart) on each wheel target.

HumemDB is a database of its own. It ships and always uses its own bundled SQLite (3.54.1 through `rusqlite`'s `bundled` feature, with FTS5 and `vec1` built in, so search never loads an extension; see [`docs/components.md`](docs/components.md)). You open a file through HumemDB, for example `humemdb.connect("memory.db")`, and run SQL and Cypher on its connection, in the same transactions. There is no option to hand in a SQLite connection of your own. You write one SQL dialect, SQLite's: a query that HumemDB sends to DuckDB is translated so that it keeps SQLite's meaning, and runs on SQLite when it cannot be ([#11](https://github.com/humemai/humemdb/issues/11)).

A HumemDB file is a normal SQLite file. You can open an existing SQLite database with HumemDB and query its tables with SQL and Cypher, and other programs can still read the file. A SQLite tool without `vec1` can read the ordinary tables but not the vector table (inferred, not tested). Do not open the same file in the same process with a second SQLite library, such as Python's `sqlite3`: in a test that lost acknowledged commits ([analytics note](docs/research/analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits)).

The idea behind it: an embedded database for agent memory in one process, written in Rust around existing engines. SQLite is the source of truth and runs the transactional work, DuckDB runs analytical queries over a copy, `vec1` serves vector search; tiervec's Rust build, stored inside the same file, is being built to replace it behind the same SQL (humemai/tiervec#499, #500), `humemdb-cypher` gives Cypher over ordinary tables, and Rust glue handles concurrency, failure safety, and routing. The research notes below test this idea. For most of 2026-11-30 the decision was to start narrower, with `humemdb-cypher` as a library on the application's own connection and in its transaction. Late that day the owner changed it: HumemDB is an independent database with its own SQLite, and `humemdb-cypher` is its Cypher component. Writes over mapped tables are in the first release. The generic graph tables, DuckDB, routing, and durability classes follow it, on our own measurements (the owner removed the outside-users condition on 2026-12-08). Each decision is open to change: see the [state of the research](docs/README.md).

## One repository, four crates

| Path | What it is |
|---|---|
| `crates/humemdb-cypher` | Cypher to SQL over ordinary tables. Its compile step does no I/O. It is a component of HumemDB, not the product. It does not depend on `humemdb`, so it can be published on its own. |
| `crates/humemdb` | HumemDB: SQLite, DuckDB, vector search and query routing, with Cypher through `humemdb-cypher`. |
| `crates/humemdb-conformance` | The tests of `humemdb-cypher` against Neo4j: SQLite fixtures with Neo4j's recorded answers, the openCypher TCK scenarios of the first subset, and a runner with four outcomes per case ([its README](crates/humemdb-conformance/README.md)). Never published. |
| `crates/humemdb-python` | The Python binding (`humemdb` on PyPI), built with PyO3 and maturin; see [Python](#python). |
| `bench/filtered-vector-timing` | Timing of the two plans of a filtered vector search ([#160](https://github.com/humemai/humemdb/issues/160)): the pre-registration, `summarize.py`, and the test `crates/humemdb/tests/filtered_vector_timing.rs`. CI runs the smallest scale and reads no time. |
| `bench/crash` | The crash test of HumemDB ([#18](https://github.com/humemai/humemdb/issues/18)): a worker writes through the crate, a driver kills it with `SIGKILL` and checks the invariants on reopen. A short run is part of `cargo test`; the long run is every six hours, `crash-platforms.yml` runs the same tests on macOS and Windows, and `crash-soak.yml` runs many rounds at once as parallel shards by hand ([crash testing](docs/research/crash-testing.md#against-the-crate)). Never published. |
| `bench/fuzz` | Mutation fuzzing of the Cypher path ([#107](https://github.com/humemai/humemdb/issues/107)): the 481 statements of the conformance suites are mutated and run through `Compiler::answer` on their fixture databases, in a build with overflow checks. Panics, hangs, slow inputs, and aborts are findings. `fuzz-soak.yml` runs it as parallel shards in the slow tier, `bench/fuzz/soak.sh` is one shard. Never published. |
| `bench/graph-scale` | The harness of the graph storage designs at scale ([#429](https://github.com/humemai/humemdb/issues/429)): designs A, B (five ways to store properties), C, and C2 on SQLite at 100k and 1M nodes with an agent memory workload, and a schema-growth arm. The timed study is a kit under the benchmark notes. Never published ([its README](bench/graph-scale/README.md)). |
| `bench/agent-tasks` | A draft set of 100 agent memory tasks with expected results, runners for HumemDB and Neo4j, and a scorer, for the release bar ([#226](https://github.com/humemai/humemdb/issues/226)). Nothing is scored yet ([its README](bench/agent-tasks/README.md)). |
| `docs` | The pages of the [documentation site](https://docs.humem.ai/humemdb/) ([its sources](#documentation-site)), the [state of the research](docs/README.md), and in `research` the notes for both crates, listed below. [`docs/components.md`](docs/components.md) lists every bundled component (the parser, SQLite and its compile options, and the rest of Cargo.lock) with its version, licence, and pin; `scripts/components.py` writes it and CI fails when it drifts. |

CypherGlot had its own repository until 2026-11-28, when it was merged into this one. Its crate here was renamed to `humemdb-cypher` on 2026-11-30 and is the Cypher path of HumemDB. At the merge both were plans with placeholder crates, and nobody used either. One repository gives one tracker, one CI and one place for the contract between the two. It was a hard cut with no backward compatibility.

The dependency goes one way only: `humemdb` may use `humemdb-cypher`, never the reverse, and `humemdb-python` uses both. The crates are `publish = false` for now, and CI checks that `humemdb-cypher` still packages on its own.

## Python

The binding is `crates/humemdb-python`, built in Rust with PyO3 and maturin as one abi3 wheel per platform for CPython 3.11 and later. The latest release, `0.3.0`, is on PyPI and installs with `uv add humemdb`. The old `0.0.0` and `0.1.0.dev*` of the project on PyPI are a different, earlier package and are yanked. To build it from source instead, `uv run python examples/quickstart.py` in that directory builds it and runs the example. CI builds the wheel for Linux (manylinux_2_28 on x86-64 and arm64, musllinux_1_2 on x86-64), macOS (arm64 and x86-64), and Windows x86-64, and tests each one on CPython 3.11 and 3.15 ([`wheels.yml`](.github/workflows/wheels.yml)); the release wheels are the ones that [`release.yml`](.github/workflows/release.yml) uploads from a tag, and [`install-from-index.yml`](.github/workflows/install-from-index.yml) installs the published package on each target.

```python
import humemdb

conn = humemdb.connect("memory.db")  # or ":memory:"
conn.execute("CREATE TABLE IF NOT EXISTS person(id INTEGER PRIMARY KEY, name TEXT)")
with conn.transaction():  # one transaction, committed when the block ends
    conn.execute("INSERT INTO person(name) VALUES (?)", ("Ada",))
record = conn.cypher("MATCH (p:person) RETURN p.name AS name").single()
print(record["name"], record.data())
```

- SQL follows PEP 249 (`execute`, `executemany`, cursors with `fetchone`, `fetchmany`, `fetchall`, `description`, `rowcount`, and `lastrowid`, `qmark` parameters, and the PEP 249 exceptions) in SQLite's autocommit. Outside a block each statement commits on its own, so `commit()` and `rollback()` do nothing there, as in `sqlite3` with autocommit; inside a block they raise `ProgrammingError`, since the block ends its own transaction (an exception that leaves the block rolls it back). `with conn:` is `with conn.transaction():`, and `executemany` runs in one transaction. The transaction is the block's: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, and `RELEASE` in SQL run inside a block (`execute` or `executescript`) raise `ProgrammingError` before they run, and the block goes on. In a script, the statements before the refused one have run in the block, and none after it runs. When SQLite rolls a block's transaction back by itself (a conflict clause such as `INSERT OR ROLLBACK`, or an error such as a full disk), the statement raises its own error, `in_transaction` turns `False`, every later statement in the block raises `OperationalError` without running, and so does leaving the block without an exception: nothing of the block is committed.
- Connecting twice to one file in a process gives two handles on one database, with one writer and shared readers, whatever name reaches the file: symlinks are followed (also to a file not created yet), and on Unix a hard link is found by device and inode. On Windows a hard link is a second database, so open a file there by one name only. Threads may share a connection (`threadsafety` 2), but a statement on a connection with an open block runs in that block, whichever thread runs it: give each thread its own `connect()` when it uses blocks. A write through another handle waits for an open block, and raises `OperationalError` when the block holds the writer for more than 5 seconds of its wait.
- `cypher(query, params)` returns a `Result` of `Record`s with the accessors of the Neo4j driver: `record["k"]`, `record.get`, `record.data()`, `result.data()`, and `result.single()`. A `datetime.date` or `datetime.datetime` parameter is a Cypher date or datetime, and a `str` is a string, which never equals one (as in Neo4j): pass `since=datetime.date(2026, 1, 1)` to compare a date column. A property declared `date`, `datetime`, or `localdatetime` in the mapping holds one standard text form, which is what `isoformat()` writes (see [Dates and datetimes](#dates-and-datetimes)). A fraction finer than a microsecond is refused. A `float('nan')` parameter, and a list or dict parameter that holds NaN or an infinity, raise `NotSupportedError`, since they would arrive as null. Dates and datetimes come back as `datetime.date` and `datetime.datetime`; a node comes back as a dict of its properties with `_labels`.
- A cursor and a Cypher `Result` are Arrow streams (`__arrow_c_stream__`, the Arrow PyCapsule interface), so `pyarrow.table(conn.execute(sql))`, `polars.DataFrame(cursor)`, or `polars.DataFrame(result)` read them with no Python object per value. pyarrow is not a dependency. A cursor streams the rows it has not fetched yet and is then exhausted; a `Result` can be read again. Cypher columns take their type from the compiled query: dates are `date32`, datetimes `timestamp[us, UTC]` when every value has an offset and `timestamp[us]` when none has, lists are `list`, and maps, nodes, and relationships are JSON text. SQL columns take the values as SQLite stored them, the same as `fetchall()`, and a column that holds only NULL takes its declared type. Integers mixed with reals become `float64`; any other mix becomes text, or binary when a blob is among the values. A value that does not fit a Cypher column's planned type (SQLite does not check what a column holds) puts that column under the SQL rule.
- A read answers on a file as it does in memory: it runs on a read-only connection beside the writer, and on the writer while the writer has temp tables or attached databases, and for `last_insert_rowid()`, `changes()`, and `total_changes()`. `PRAGMA foreign_keys` reaches every connection; `PRAGMA query_only`, `locking_mode = EXCLUSIVE`, and a `journal_mode` other than WAL raise `ProgrammingError`, since they would break the one writer.
- `connect()` takes a path, never a SQLite URI: a name that starts with `file:` raises `OperationalError`, so pass the plain path.
- Every call into the engine releases the interpreter lock. A connection opened before `os.fork()` raises `InterfaceError` in the child: connect again there.

### Key-value storage

HumemDB has no key-value API: a key-value store is a documented SQL convention, a `WITHOUT ROWID` table with a composite primary key ([#383](https://github.com/humemai/humemdb/issues/383)). A measurement of agent-written code found the convention and a `kv(namespace)` handle equal ([results](https://github.com/humemai/humemdb/issues/383#issuecomment-7474104802)). The block below ran on HumemDB 0.2.0 and printed what follows it.

```python
import time

import humemdb

conn = humemdb.connect("kv.db")
conn.execute(
    "CREATE TABLE IF NOT EXISTS kv ("
    "ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
    "PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# upsert: the second put replaces the first
put = (
    "INSERT INTO kv(ns, k, v, expires) VALUES (?, ?, ?, ?) "
    "ON CONFLICT (ns, k) DO UPDATE SET v = excluded.v, expires = excluded.expires"
)
with conn.transaction():  # many writes: one transaction, one sync
    conn.execute(put, ("app", b"user:7", b"Ada", None))
    conn.execute(put, ("app", b"user:7", b"Ada L.", None))
    conn.execute(put, ("app", b"user:9", b"Grace", None))
    conn.execute(put, ("app", b"user;1", b"not a user: key", None))  # the trap

# get: an expired row is invisible to the read, whether or not it was swept
live = "(expires IS NULL OR expires > ?)"
get = f"SELECT v FROM kv WHERE ns = ? AND k = ? AND {live}"
print(conn.execute(get, ("app", b"user:7", time.time())).fetchone())

# prefix scan: k >= prefix AND k < the prefix with its last byte incremented
def upper_bound(prefix: bytes) -> bytes | None:
    p = bytearray(prefix)
    while p and p[-1] == 0xFF:  # 0xFF cannot be incremented: drop it, carry
        p.pop()
    if not p:
        return None  # every key from the prefix on matches
    p[-1] += 1
    return bytes(p)

prefix = b"user:"
hi = upper_bound(prefix)  # b"user;", since ";" follows ":" in ASCII
scan = f"SELECT k FROM kv WHERE ns = ? AND k >= ? AND k < ? AND {live} ORDER BY k"
print(hi)
print(conn.execute(scan, ("app", prefix, hi, time.time())).fetchall())

# expiry: an `expires` column (epoch seconds), the filter above, a sweep delete
conn.execute(put, ("app", b"session:1", b"tok", time.time() + 1))
print(conn.execute(get, ("app", b"session:1", time.time())).fetchone())
time.sleep(1.1)
print(conn.execute(get, ("app", b"session:1", time.time())).fetchone())
print(conn.execute("DELETE FROM kv WHERE expires <= ?", (time.time(),)).rowcount)

# atomic counter: one upsert, so two writers never lose an update
bump = (
    "INSERT INTO kv(ns, k, v) VALUES (?, ?, 1) "
    "ON CONFLICT (ns, k) DO UPDATE SET v = v + 1 RETURNING v"
)
for _ in range(3):
    n = conn.execute(bump, ("app", b"hits")).fetchone()
print(n)

# delete a namespace
print(conn.execute("DELETE FROM kv WHERE ns = ?", ("app",)).rowcount)
```

```text
(b'Ada L.',)
b'user;'
[(b'user:7',), (b'user:9',)]
(b'tok',)
None
1
(3,)
4
```

- Do not scan a prefix with `LIKE`: `_` and `%` in the prefix are wildcards, and ASCII letters match in either case, so `k LIKE 'a_b%'` also returns `axb` and `A_b`. A range on the primary key returns exactly the keys that start with the prefix.
- The upper bound is the prefix with its last byte incremented, which is `user;` for `user:`. The key `user;1` sorts just after every `user:` key and is not in the range; a bound written by hand (`user:~`, say) leaves out keys such as `user:\xff`.
- Each commit under `durability="strict"` (not the default; the default is relaxed, `synchronous=NORMAL`) costs one sync, about 5 ms per single-row write on the author's laptop ([measurement](https://github.com/humemai/humemdb/issues/383#issuecomment-7414225343)). When there are many writes, put them in one `with conn.transaction():` block.

### Dates and datetimes

SQLite does not check what a column holds, and text compares character by character. So a mapped `date`, `datetime`, or `localdatetime` column holds one standard form:

| property type | stored text | Python value it comes from |
|---|---|---|
| `date` | `2026-01-31` | `date.isoformat()` |
| `datetime` | `2026-01-31T09:30:00+00:00`, or with `.ffffff` when the fraction is not zero | `isoformat()` of an aware datetime in UTC |
| `localdatetime` | the same without `+00:00` | `isoformat()` of a naive datetime |

The first statement that compares, orders, or groups by such a column is refused, and the message names the SQL to run. HumemDB creates no index and rewrites no value by itself.

1. `CREATE INDEX "humemdb_form_<table>.<column>" ...`: a partial index that holds only the values in another form, so it is empty when the column is as it should be. It is created once, and every statement that compares the column checks that it is empty.
2. `UPDATE ... SET ...`, when the column holds another form such as `Z`, `+01:00`, a space for the `T`, or another number of fraction digits. Rewriting a value with an offset to UTC keeps the instant and drops the offset. A value without an offset in a `datetime` column is rewritten only as UTC, which the message says before it names the statement. Values that no statement can rewrite without guessing are listed for you to correct.

```python
at = datetime.datetime(2026, 1, 1, 9, 30, tzinfo=datetime.timezone.utc)
for _ in range(3):
    try:
        result = conn.cypher("MATCH (e:Event) WHERE e.at <= $t RETURN e.name AS name", t=at)
        break
    except humemdb.NotSupportedError as error:
        _, found, sql = str(error).partition("run: ")
        if not found:  # no statement rewrites such a value: the message says what to correct
            raise
        conn.executescript(sql)  # read it before you run it
```

Parameters need no preparation. As in Neo4j, two datetimes are equal only when both the instant and the offset match, and the order is by instant, then offset: `2026-01-01T10:30:00+01:00` is not equal to `2026-01-01T09:30:00+00:00` and comes after it. A naive datetime is a local datetime: it equals no value of a `datetime` column, and ordering the two is refused. `toString()` of a date or datetime is refused.

The index uses plain SQL, so other SQLite programs can keep writing the table; each write checks the new value against the index's condition.

## Continuous integration

Two tiers. The fast tier is the list of checks on a pull request: it blocks the merge, every check runs in parallel (the wheel legs and the documentation parts are shards), and the wait is 10 to 15 minutes at most. The slow tier (`conformance-neo4j`, `crash`, `crash-platforms`, `crash-soak`, `fuzz-soak`, `canary`, `install-from-index`, `ddl-duckpgq`, up to about an hour) is never on that list: it runs on a push to main that touches the code it checks, on a schedule every 4 to 6 hours (daily for `canary`, `crash-platforms`, `install-from-index`, and `fuzz-soak`), by hand, and on a pull request only when the label `run-slow` is put on it or the change is to the workflow itself. A failed slow run on main or on the schedule opens one issue, `slow CI: <workflow> failed`, which a later failure comments on and a green run closes. Nothing in the slow tier is a required check.

## Documentation site

The pages of <https://docs.humem.ai/humemdb/> are `docs/*.md` (all but `docs/README.md` and `docs/components.md`), listed in [`mkdocs.yml`](mkdocs.yml). They are built with MkDocs Material and the HumemAI theme vendored in `docs/brand` from [humemai/design-system](https://github.com/humemai/design-system) (never edit that copy). Build them with `uv run --no-project --python 3.12 --with-requirements docs-site/requirements.txt mkdocs build --strict`.

Every block of code on a page is run in CI, and a `text` block must be exactly what the block before it prints: Python blocks against the wheel of the pull request (`docs-site/run_snippets.py python`, in [`ci.yml`](.github/workflows/ci.yml)), Rust blocks as doctests of the `humemdb` crate (a new page with Rust code is added to `crates/humemdb/src/lib.rs`), and shell blocks, which clone and build the public `main` branch, in [`build-docs.yml`](.github/workflows/build-docs.yml). A push to `main` that changes a page deploys the version `dev`, which is the default of the site until a release ([`deploy-docs.yml`](.github/workflows/deploy-docs.yml)).

## Research notes

Start with the [state of the research](docs/README.md): what the notes agree on, where they disagree, and the open decisions. Each note gives a recommendation and the evidence for it. A recommendation is not a decision: the linked issue says where it stands.

HumemDB:

| Note | Issues | What it covers |
|---|---|---|
| [Prior art](docs/research/prior-art.md) |  | What exists, and the first hypotheses (2026-11-15) |
| [Prior work for the engine](docs/research/engine-prior-work.md) | [#61](https://github.com/humemai/humemdb/issues/61) | What to reuse and learn from: translators, standards, parsers, paths, change tracking, and Rust bindings, for both crates |
| [Product note](docs/research/product-note.md) | [#8](https://github.com/humemai/humemdb/issues/8) | Promise, users, and non-goals (the stop rule was removed on 2026-12-01) |
| [Landscape](docs/research/landscape.md) | [#8](https://github.com/humemai/humemdb/issues/8) | Competing projects, what users report, and the case against building it |
| [Multi-model demand](docs/research/multi-model-demand.md) | [#75](https://github.com/humemai/humemdb/issues/75) | What users want from a multi-model database, how often time series and geospatial are used, and what bundled SQLite gives for each |
| [Storage prior art](docs/research/storage-prior-art.md) | [#430](https://github.com/humemai/humemdb/issues/430) | How others store graph, document, key-value, and time series data on relational and embedded engines, and the designs and measurements ours lack |
| [Credibility check](docs/research/credibility.md) | [#67](https://github.com/humemai/humemdb/issues/67) | How far the sources of the five notes of 2026-11-30 can be trusted: flags for every project and paper, and the conclusions that rest on a weak one |
| [FTS5 keyword quality](docs/research/fts-quality.md) | [#615](https://github.com/humemai/humemdb/issues/615) | nDCG@10 and recall@100 of FTS5 with `unicode61`, `porter unicode61` and `porter unicode61 remove_diacritics 2` on five BEIR sets, and the recommendation for the default tokenizer |
| [State and consistency](docs/research/state-and-consistency.md) | [#9](https://github.com/humemai/humemdb/issues/9), [#12](https://github.com/humemai/humemdb/issues/12) | Source of truth, failure model, and the consistency contract |
| [Analytics path](docs/research/analytics-path.md) | [#10](https://github.com/humemai/humemdb/issues/10) | DuckDB attached to the SQLite file, or a maintained copy |
| [Routing and dialect](docs/research/routing-and-dialect.md) | [#11](https://github.com/humemai/humemdb/issues/11) | Which engine runs a query, and which SQL users write |
| [DuckDB integration](docs/research/duckdb-integration.md) | [#22](https://github.com/humemai/humemdb/issues/22), [#11](https://github.com/humemai/humemdb/issues/11) | How to connect DuckDB and how to route to it, measured on CI (provisional) |
| [Concurrency and durability](docs/research/concurrency-and-durability.md) | [#13](https://github.com/humemai/humemdb/issues/13), [#17](https://github.com/humemai/humemdb/issues/17) | Writer, readers, checkpoints, and durability classes |
| [Vector path](docs/research/vector-path.md) | [#14](https://github.com/humemai/humemdb/issues/14) | `vec1`, tiervec, or both |
| [Embedding the engines](docs/research/embedding-engines.md) | [#16](https://github.com/humemai/humemdb/issues/16) | Builds, linking, size, minimum Rust version, and licences |
| [Crash testing](docs/research/crash-testing.md) | [#18](https://github.com/humemai/humemdb/issues/18) | Invariants, fault layers, fault points, and the first kill test against the crate |
| [API surface](docs/research/api-surface.md) | [#19](https://github.com/humemai/humemdb/issues/19) | Draft for Rust, Python, C, and a command line |
| [Benchmark plan](docs/research/benchmark-plan.md) | [#20](https://github.com/humemai/humemdb/issues/20) | HumemDB as an arm in MMDBBench |

`humemdb-cypher`:

| Note | Issues | What it covers |
|---|---|---|
| [Prior art](docs/research/cypherglot-prior-art.md) |  | What exists for Cypher over tables (2026-11-15) |
| [Mapping](docs/research/cypher-mapping.md) | [#32](https://github.com/humemai/humemdb/issues/32), [#33](https://github.com/humemai/humemdb/issues/33), [#34](https://github.com/humemai/humemdb/issues/34), [#15](https://github.com/humemai/humemdb/issues/15) | How tables become a graph, and where the mapping lives |
| [Graph first use](docs/research/graph-first-use.md) | [#62](https://github.com/humemai/humemdb/issues/62) | A new label with no table, the SQL view of graph data, and what other systems do |
| [Graph storage designs](docs/research/graph-storage-designs.md) | [#32](https://github.com/humemai/humemdb/issues/32), [#33](https://github.com/humemai/humemdb/issues/33), [#35](https://github.com/humemai/humemdb/issues/35), [#15](https://github.com/humemai/humemdb/issues/15) | A mapping, generic tables, or typed tables over one SQLite file, tried with hand-written SQL |
| [First subset](docs/research/cypher-subset.md) | [#39](https://github.com/humemai/humemdb/issues/39) | The first Cypher subset, with the [support matrix](docs/research/cypher-support-matrix.csv) |
| [Agent Cypher corpus](docs/research/experiments/agent-cypher/README.md) | [#39](https://github.com/humemai/humemdb/issues/39) | The Cypher that ten agent memory and RAG frameworks send, with Neo4j's answers, classified against version 0 |
| [Semantics and writes](docs/research/cypher-semantics-and-writes.md) | [#36](https://github.com/humemai/humemdb/issues/36), [#35](https://github.com/humemai/humemdb/issues/35) | Cypher meaning in SQL, and how writes translate |
| [Writes: an outside survey](docs/research/cypher-writes-survey.md) | [#48](https://github.com/humemai/humemdb/issues/48) | Writes in Neo4j, SQLite, other engines, and agent frameworks, and what a write path has to guard against |
| [Dialects and paths](docs/research/cypher-dialects-and-paths.md) | [#41](https://github.com/humemai/humemdb/issues/41), [#37](https://github.com/humemai/humemdb/issues/37) | SQLite, DuckDB, and PostgreSQL, and the cost of paths |
| [Paths checked](docs/research/cypher-paths-checked.md) | [#37](https://github.com/humemai/humemdb/issues/37) | Path SQL compared with a breadth-first search, and where each form blows up |
| [Values and safety](docs/research/cypher-values-and-safety.md) | [#42](https://github.com/humemai/humemdb/issues/42), [#44](https://github.com/humemai/humemdb/issues/44) | Result values, explain, and safety rules |
| [Architecture](docs/research/cypher-architecture.md) | [#40](https://github.com/humemai/humemdb/issues/40) | Parser, plan, renderers, and public API |
| [Conformance and testing](docs/research/cypher-conformance-and-testing.md) | [#38](https://github.com/humemai/humemdb/issues/38), [#43](https://github.com/humemai/humemdb/issues/43) | The openCypher TCK and translation tests |

## Open questions

Tracked in the issues and milestones, and gathered with a recommendation each in the [state of the research](docs/README.md). The milestones follow the decisions of 2026-11-30: the Cypher read path on SQLite comes first (M1), then the first HumemDB release (M2): a database over one SQLite file with its own bundled SQLite, a connection that runs SQL and Cypher in one transaction, keyword and vector search, bindings, and packaging. Since 2026-12-01 the first release also includes Cypher writes over mapped tables ([#48](https://github.com/humemai/humemdb/issues/48)). The generic graph tables (M4), and the DuckDB copy, routing, durability classes, and the DuckDB and PostgreSQL renderers ([#49](https://github.com/humemai/humemdb/issues/49)) (M5), follow the first release, on our own measurements; DuckDB is added only if it passes the W2 break-even rule, and the crash tests stay a gate of the first release (decided 2026-12-08, replacing the outside-users condition). Time series and geospatial are in no milestone: the [multi-model demand note](docs/research/multi-model-demand.md) ([#75](https://github.com/humemai/humemdb/issues/75)) found them secondary for agent memory, so nothing is built for them unless a user asks, and R\*Tree, already compiled into the bundled SQLite, may be documented later. Still open for the database: how queries are routed and how derived state recovers after a crash. Attaching the SQLite file in DuckDB inside the same process is ruled out by the [analytics note](docs/research/analytics-path.md).

## Earlier Python versions

HumemDB's is kept on the `legacy/main` branch of this repository (tag `legacy-final`). CypherGlot's is kept on the `legacy/main` branch (tag `legacy-final`) of the archived `humemai/cypherglot` repository, which is private.

License: Apache-2.0.
