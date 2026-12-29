# HumemDB

HumemDB is an embedded database for agent memory. One file, two languages (SQL and Cypher), and two engines: SQLite runs transactions and every write, and a read that pays for it can run on a DuckDB copy. From 0.6 the Python package has DuckDB inside; in Rust it is the `analytics` feature, off by default ([limits](docs/limits.md)). Keyword and vector search are built in.

Run `humemdb serve memory.db` to share one file through [HTTP with JSON](docs/server.md) or [MCP](docs/server.md#agents-mcp). Codex, Claude Code, Cursor, and other MCP clients can inspect the schema and query the database over Streamable HTTP or the `humemdb mcp` stdio forwarder. Use a read token unless the client needs to make changes.

Documentation: <https://docs.humem.ai/humemdb/>, for what works today and how to build it from source.

Status: early. The latest release, `0.10.0`, is on PyPI (the first of this database was `0.2.0`), and the API will change. It runs SQL and Cypher in the same transactions, with keyword and vector search built in. The Cypher is a subset of Neo4j's: reads, `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and schema commands (node and relationship tables, indexes, and constraints), and anything else is refused with the fix ([Cypher support](docs/cypher.md)). From 0.6 the Python package has DuckDB inside, and SQL and Cypher reads that gain from it may run on a DuckDB copy ([limits](docs/limits.md#duckdb-in-the-python-package)).

HumemDB is a database of its own. It ships and always uses its own bundled SQLite (3.55.0 through `rusqlite`'s `bundled` feature, with FTS5 and a vector index built in, so search never loads an extension; see [`docs/components.md`](docs/components.md)). You open a file through HumemDB, for example `humemdb.connect("memory.db")`, and run SQL and Cypher on its connection, in the same transactions. There is no option to hand in a SQLite connection of your own. The public SQL dialect is SQLite’s with a small set of [pgvector conveniences](docs/cypher.md#pgvector-operators). DuckDB is internal. HumemDB translates eligible reads and keeps a query on SQLite when it cannot preserve its meaning ([#11](https://github.com/humemai/humemdb/issues/11)).

A HumemDB file is a normal SQLite file. You can open an existing SQLite database with HumemDB and query its tables with SQL and Cypher, and other programs can still read the file. Use HumemDB for writes to tables with a vector index or [sized vector columns](docs/cypher.md#vector-storage-and-index-codes). Keep `recursive_triggers` enabled when replacing rows linked to the [open graph](docs/data-models.md#graph-with-names-nobody-declared). Do not open the same file in the same process with a second SQLite library, such as Python's `sqlite3`: in a test that lost acknowledged commits ([analytics note](docs/research/analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits)).

The idea behind it: an embedded database for agent memory in one process, written in Rust around existing engines. SQLite is the source of truth and runs the transactional work, DuckDB runs analytical queries over a copy, a DiskANN graph kept in the same file serves vector search, `humemdb-cypher` gives Cypher over ordinary tables, and Rust code handles concurrency, failure safety, and routing. The research notes below test this idea, and each decision is open to change: see the [state of the research](docs/README.md).

## One repository, several crates

| Path | What it is |
|---|---|
| `crates/humemdb-cypher` | Cypher to SQL over ordinary tables. Its compile step does no I/O. It is a component of HumemDB, not the product. It does not depend on `humemdb`, so it can be published on its own. |
| `crates/humemdb` | HumemDB: SQLite, DuckDB, vector search and query routing, with Cypher through `humemdb-cypher`. |
| `crates/humemdb-vector` | A vector index for data that keeps changing: a DiskANN graph in tables of the SQLite file, written in the writer's own transaction ([#479](https://github.com/humemai/humemdb/issues/479)). The [index tests](crates/humemdb/tests/vector_statements.rs) check which IDs a search returns after a move, deletion, and reuse of a key, including after reopening the file. |
| `crates/humemdb-vector-form` | The bytes of a stored vector, float32 or float16, in one place for the crates above. |
| `crates/humemdb-server` | The server behind `humemdb serve`: HTTP with JSON and MCP over one file ([its page](docs/server.md)). |
| `crates/humemdb-conformance` | The tests of `humemdb-cypher` against Neo4j: SQLite fixtures with Neo4j's recorded answers, the openCypher TCK scenarios of the first subset, and a runner with four outcomes per case ([its README](crates/humemdb-conformance/README.md)). Never published. |
| `crates/humemdb-python` | The Python binding (`humemdb` on PyPI), built with PyO3 and maturin; see [Python](#python). |
| `bench/filtered-vector-timing` | Timing of the two plans of a filtered vector search ([#160](https://github.com/humemai/humemdb/issues/160)): the pre-registration, `summarize.py`, and the test `crates/humemdb/tests/filtered_vector_timing.rs`. CI runs the smallest scale and reads no time. |
| `bench/crash` | The crash test of HumemDB ([#18](https://github.com/humemai/humemdb/issues/18)): a worker writes through the crate, a driver kills it with `SIGKILL` and checks the invariants on reopen. A short run is part of `cargo test`; the long run is every six hours, `crash-platforms.yml` runs the same tests on macOS and Windows, and `crash-soak.yml` runs many rounds at once as parallel shards by hand ([crash testing](docs/research/crash-testing.md#against-the-crate)). Never published. |
| `bench/fuzz` | Mutation fuzzing of the Cypher path ([#107](https://github.com/humemai/humemdb/issues/107)): the 481 statements of the conformance suites are mutated and run through `Compiler::answer` on their fixture databases, in a build with overflow checks. Panics, hangs, slow inputs, and aborts are findings. `fuzz-soak.yml` runs it as parallel shards in the slow tier, `bench/fuzz/soak.sh` is one shard. Never published. |
| `bench/graph-scale` | The harness of the graph storage designs at scale ([#429](https://github.com/humemai/humemdb/issues/429)): designs A, B (five ways to store properties), C, and C2 on SQLite at 100k and 1M nodes with an agent memory workload, and a schema-growth arm. The timed study is a kit under the benchmark notes. Never published ([its README](bench/graph-scale/README.md)). |
| `bench/agent-tasks` | 198 agent memory tasks in two sets with expected results, runners for HumemDB and Neo4j, and a scorer, for the release bar ([#226](https://github.com/humemai/humemdb/issues/226)). The last run, for 0.7.0, met it ([results](bench/agent-tasks/gate/2026-12-26-7909ff8f/README.md), [the protocol](bench/agent-tasks/README.md)). |
| `docs` | The pages of the [documentation site](https://docs.humem.ai/humemdb/) ([its sources](#documentation-site)), the [state of the research](docs/README.md), and in `research` the notes for both crates, listed below. [`docs/components.md`](docs/components.md) lists every bundled component (the parser, SQLite and its compile options, and the rest of Cargo.lock) with its version, licence, and pin; `scripts/components.py` writes it and CI fails when it drifts. See [which pins move together](docs/components.md#how-versions-are-kept-current) before updating Arrow or SQLite. |

CypherGlot had its own repository until 2026-11-28, when it was merged into this one. Its crate here was renamed to `humemdb-cypher` on 2026-11-30 and is the Cypher path of HumemDB. At the merge both were plans with placeholder crates, and nobody used either. One repository gives one tracker, one CI and one place for the contract between the two. It was a hard cut with no backward compatibility.

The dependency goes one way only: `humemdb` may use `humemdb-cypher`, never the reverse, and `humemdb-python` uses both. The crates are `publish = false` for now, and CI checks that `humemdb-cypher` still packages on its own.

## Python

[LangGraph](docs/langgraph.md) can save checkpoints and long-term memories in the same file as application tables. The optional `langgraph` extra adds `HumemDBSaver` and `HumemDBStore` for embedded use. The store removes text and vector entries in the same transaction as the memory, even when foreign keys are off.

The optional `langchain` extra adds [`HumemDBVectorStore`](docs/langchain.md) for vector search, metadata filters, and combined text and vector search.

The optional `crewai` extra adds [CrewAI memory storage](docs/crewai.md). `HumemDBStorage` keeps the crew's records and embeddings in the same file and supports filtered vector search.

The binding is `crates/humemdb-python`, built in Rust with PyO3 and maturin as one abi3 wheel per platform for CPython 3.11 and later. The latest release, `0.10.0`, is on PyPI and installs with `uv add humemdb`. The old `0.0.0` and `0.1.0.dev*` of the project on PyPI are a different, earlier package and are yanked. To build it from source instead, `uv run python examples/quickstart.py` in that directory builds it and runs the example. CI builds the wheel for Linux (manylinux_2_28 on x86-64 and arm64, musllinux_1_2 on x86-64), macOS (arm64), and Windows x86-64, and tests each one on CPython 3.11 and 3.15 ([`wheels.yml`](.github/workflows/wheels.yml)); the release wheels are the ones that [`release.yml`](.github/workflows/release.yml) uploads from a tag, and [`install-from-index.yml`](.github/workflows/install-from-index.yml) installs the published package on each target.

```python
import humemdb

conn = humemdb.connect("memory.db")  # or ":memory:"
conn.execute("CREATE TABLE IF NOT EXISTS person(id INTEGER PRIMARY KEY, name TEXT)")
with conn.transaction():  # one transaction, committed when the block ends
    conn.execute("INSERT INTO person(name) VALUES (?)", ("Ada",))
record = conn.cypher("MATCH (p:person) RETURN p.name AS name").single()
print(record["name"], record.data())
```

- SQL follows PEP 249 (`execute`, `executemany`, cursors with `fetchone`, `fetchmany`, `fetchall`, `description`, `rowcount`, and `lastrowid` (the rowid of the last row an `INSERT` or `REPLACE` of this cursor inserted, else `None`), `qmark` parameters, and the PEP 249 exceptions) in SQLite's autocommit. Outside a block each statement commits on its own, unless `execute("BEGIN")` opened a transaction, which `COMMIT`, `ROLLBACK`, `commit()`, or `rollback()` ends; with none open `commit()` does nothing and `rollback()` raises `ProgrammingError`; inside a block they raise `ProgrammingError`, since the block ends its own transaction (an exception that leaves the block rolls it back). `with conn:` is `with conn.transaction():`, and `executemany` runs in one transaction. The transaction is the block's: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, and `RELEASE` in SQL run inside a block (`execute` or `executescript`) raise `ProgrammingError` before they run, and the block goes on. In a script, the statements before the refused one have run in the block, and none after it runs. When SQLite rolls a block's transaction back by itself (a conflict clause such as `INSERT OR ROLLBACK`, or an error such as a full disk), the statement raises its own error, `in_transaction` turns `False`, every later statement in the block raises `OperationalError` without running, and so does leaving the block without an exception: nothing of the block is committed.
- Connecting twice to one file in a process gives two handles on one database, with one writer and shared readers, whatever name reaches the file: symlinks are followed (also to a file not created yet), and on Unix a hard link is found by device and inode. On Windows a hard link is a second database, so open a file there by one name only. Threads may share a connection (`threadsafety` 2), but a statement on a connection with an open block runs in that block, whichever thread runs it: give each thread its own `connect()` when it uses blocks. A write through another handle waits for an open block, and raises `OperationalError` when the block holds the writer for more than 5 seconds of its wait.
- `cypher(query, params)` returns a `Result` of `Record`s with the accessors of the Neo4j driver: `record["k"]`, `record.get`, `record.data()`, `result.data()`, and `result.single()`. A `datetime.date` or `datetime.datetime` parameter is a Cypher date or datetime, and a `str` is a string, which never equals one (as in Neo4j): pass `since=datetime.date(2026, 1, 1)` to compare a date column. A property declared `date`, `datetime`, or `localdatetime` in the mapping holds one standard text form, which is what `isoformat()` writes (see [Dates and datetimes](#dates-and-datetimes)). A fraction finer than a microsecond is refused. A `float('nan')` parameter, and a list or dict parameter that holds NaN or an infinity, raise `NotSupportedError`, since they would arrive as null. Dates and datetimes come back as `datetime.date` and `datetime.datetime`; a node comes back as a dict of its properties with `_labels`.
- On the development branch, Cypher returns [the nodes and relationships of a fixed path](docs/cypher.md#path-length-and-shortestpath) in traversal order. Use `size(nodes(p))` to count nodes even on a variable-length or shortest path. Long directed ranges such as `MATCH p = (a)-[:KNOWS*..64]->(b) RETURN length(p)` can share a single recursive query.
- On the development branch, [Cypher paths without an upper bound](docs/cypher.md#paths-without-an-upper-bound) preserve node identity when an edge stores an integer key as text or matches several spellings of a key.
- On the development branch, Cypher compares lists with [stored vectors](docs/cypher.md#half-size-vectors-float16) at each row's precision, even when one pattern matches both float32 and float16 columns.
- On the development branch, Cypher preserves [binary keys](docs/cypher.md#values-of-unknown-type-lists-and-nodes-in-lists) when a pattern matches several node tables.
- In Cypher, `IN` compares lists and maps by value, as `=` does. On the development branch for 0.11.0, a JSON column holding `[1, 2]` matches both `n.meta IN [[1, 2]]` and `[1, 2] IN [n.meta]` even when the stored text has spaces.
- A cursor and a Cypher `Result` are Arrow streams (`__arrow_c_stream__`, the Arrow PyCapsule interface), so `pyarrow.table(conn.execute(sql))`, `polars.DataFrame(cursor)`, or `polars.DataFrame(result)` read them with no Python object per value. pyarrow is not a dependency. A cursor streams the rows it has not fetched yet and is then exhausted; a `Result` can be read again. Cypher columns take their type from the compiled query: dates are `date32`, datetimes `timestamp[us, UTC]` when every value has an offset and `timestamp[us]` when none has, lists are `list`, a vector is a fixed-size list of `float32`, and maps, nodes, and relationships are JSON text. SQL columns take the values as SQLite stored them, the same as `fetchall()`, and a column that holds only NULL takes its declared type. Integers mixed with reals become `float64`; any other mix becomes text, or binary when a blob is among the values. A value that does not fit a Cypher column's planned type (SQLite does not check what a column holds) puts that column under the SQL rule.
- A read answers on a file as it does in memory: it runs on a read-only connection beside the writer, and on the writer while the writer has temp tables or attached databases, and for `last_insert_rowid()`, `changes()`, and `total_changes()`. `PRAGMA foreign_keys` reaches every connection; `PRAGMA query_only`, `locking_mode = EXCLUSIVE`, and a `journal_mode` other than WAL raise `ProgrammingError`, since they would break the one writer.
- `conn.import_file` loads a CSV, JSON Lines, or JSON file into a table, documents, nodes, or relationships ([example](docs/data-models.md#load-a-csv-or-json-file)). A [server connection](docs/server.md#import-a-file) also accepts `conn.import_file` and sends it the file's contents. `conn.import_arrow` (from 0.7.0) does the same for Arrow data from pyarrow, Polars, pandas, or DuckDB ([example](docs/data-models.md#load-arrow-data-pyarrow-polars-pandas-parquet)). [Arrow imports over a server](docs/server.md#import-arrow-data) use pyarrow on the client. The `humemdb` command runs one statement from a shell ([quickstart](docs/quickstart-python.md#from-a-shell)).
- Keep a [server connection](docs/server.md) open across calls to reuse its HTTP connections and resolved URLs. Use `conn.batch` to send several statements in one request when they belong in one transaction.
- `connect()` takes a path, never a SQLite URI: a name that starts with `file:` raises `OperationalError`, so pass the plain path.
- Every call into the engine releases the interpreter lock. A child made by `os.fork()` gets `InterfaceError` for a file that was open at the fork: close its connections and let running statements and transactions on it end before the fork, or use the `spawn` start method.

### Key-value storage

HumemDB has no key-value API: a key-value store is a `WITHOUT ROWID` table with a composite primary key, a documented SQL convention ([#383](https://github.com/humemai/humemdb/issues/383)). The code, the prefix scan with its upper bound, the counter, and expiry are in [Using each data model](docs/data-models.md#key-value), with the other data models.

### Dates and datetimes

Cypher [checks dynamic date values](docs/dates.md#the-date-of-a-datetime) even when a query selects the value with `CASE` or `coalesce()` or gives it a name with `WITH`.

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
import datetime

import humemdb

conn = humemdb.connect(":memory:")
conn.executescript(
    """
    CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, at TEXT);
    CREATE PROPERTY GRAPH g VERTEX TABLES (
        event LABEL Event PROPERTIES (name, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at)
    );
    INSERT INTO event(name, at) VALUES ('review', '2026-01-01T09:00:00Z');
    """
)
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
print(result.data())
```

```text
[{'name': 'review'}]
```

Parameters need no preparation. As in Neo4j, two datetimes are equal only when both the instant and the offset match, and the order is by instant, then offset: `2026-01-01T10:30:00+01:00` is not equal to `2026-01-01T09:30:00+00:00` and comes after it. A naive datetime is a local datetime: it equals no value of a `datetime` column, and ordering the two is refused. `toString()` of a date or datetime is refused.

The index uses plain SQL, so other SQLite programs can keep writing the table; each write checks the new value against the index's condition.

## Continuous integration

The [server queue tests](crates/humemdb-server/src/write_queue_tests.rs) hold a transaction open while other clients read, check health, and fill the write queue. They check which writes committed without relying on the speed of a particular machine.

Ordinary pull requests aim for ten minutes of active CI time, with fifteen as the upper target. Count overlapping jobs once and report time in the queue separately. An empty compiler cache can take longer. The engine, the rest of the Rust workspace, and the fault tests run in parallel. Each platform tests the same wheel on Python 3.11 and 3.15. Linux and macOS run the two suites in parallel. Windows runs them in sequence.

For each feature PR, check answers and bound work as inputs grow, for example by counting SQLite instructions. Shared CI runners test the speed report on synthetic results without latency thresholds. Use [the speed kit](bench/overhead/python/kit/README.md) with `--only` for affected operations. Include [HTTP round trips](bench/overhead/python/README.md#http-round-trips-1167) with `--only http` when changing the server or its client. Compare the base and feature commits in three runs on the same benchmark host, or record a baseline for a new operation. The full cold and warm query comparison runs on harness changes and overnight on new revisions of main. A failed nightly check opens one issue until a run passes. For weekly checks after code changes and for each release, compare wheels on the same host and inspect median and p95 latency alongside the ratios to SQLite.

Use the [server suite](bench/overhead/python/kit/README.md#server-suite-1194) with `--only server` to compare embedded and persistent HTTP vector replies and repeated writes with one and four clients.

The [walk tests](crates/humemdb/tests/walk_by_ends.rs) check that a rare tag limits the work of an unbounded walk and that a popular tag cannot reverse its direction.

The [later MATCH tests](crates/humemdb/tests/later_match_random.rs) compare rows and SQLite steps with each pattern read whole. They always check the [multi-table label case](https://github.com/humemai/humemdb/issues/1095) from seed 1199, even when the random run uses other seeds. The [index statistics tests](crates/humemdb/tests/later_match_stats.rs) check both branches of a later `MATCH` before and after `ANALYZE`.

The slow tier (`conformance-neo4j`, `crash`, `crash-platforms`, `crash-soak`, `fuzz-soak`, `canary`, `install-from-index`, `ddl-duckpgq`, up to about an hour) is never on that list: it runs on a push to main that touches the code it checks, on a schedule every 4 to 6 hours (daily for `canary`, `crash-platforms`, `install-from-index`, and `fuzz-soak`), by hand, and on a pull request only when the label `run-slow` is put on it or the change is to the workflow itself. A failed slow run (other than `crash-soak`) on main or on the schedule opens one issue, `slow CI: <workflow> failed`, which a later failure comments on and a green run closes. Nothing in the slow tier is a required check.

## Documentation site

The pages of <https://docs.humem.ai/humemdb/> are `docs/*.md` (all but `docs/README.md` and `docs/components.md`), listed in [`mkdocs.yml`](mkdocs.yml). They are built with MkDocs Material and the HumemAI theme vendored in `docs/brand` from [humemai/design-system](https://github.com/humemai/design-system) (never edit that copy). Build them with `uv run --no-project --python 3.12 --with-requirements docs-site/requirements.txt mkdocs build --strict`.

Every block of code on a page, and in this README, is run in CI, and a `text` block must be exactly what the block before it prints: Python blocks against the wheel of the pull request (`docs-site/run_snippets.py python`, in [`ci.yml`](.github/workflows/ci.yml)), Rust blocks as doctests of the `humemdb` crate (a new page with Rust code is added to `crates/humemdb/src/lib.rs`), and shell blocks, which clone and build the public `main` branch, in [`build-docs.yml`](.github/workflows/build-docs.yml). The site has released versions only and opens the latest one; a release is published from its tag ([`deploy-docs.yml`](.github/workflows/deploy-docs.yml)).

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
| [FTS5 keyword quality](docs/research/fts-quality.md) | [#615](https://github.com/humemai/humemdb/issues/615) | nDCG@10 and recall@100 of FTS5 with `unicode61`, `porter unicode61` and `porter unicode61 remove_diacritics 2` on five BEIR sets, and the recommendation for the default tokenizer |
| [State and consistency](docs/research/state-and-consistency.md) | [#9](https://github.com/humemai/humemdb/issues/9), [#12](https://github.com/humemai/humemdb/issues/12) | Source of truth, failure model, and the consistency contract |
| [Analytics path](docs/research/analytics-path.md) | [#10](https://github.com/humemai/humemdb/issues/10) | DuckDB attached to the SQLite file, or a maintained copy |
| [Routing and dialect](docs/research/routing-and-dialect.md) | [#11](https://github.com/humemai/humemdb/issues/11) | Which engine runs a query, and which SQL users write |
| [DuckDB integration](docs/research/duckdb-integration.md) | [#22](https://github.com/humemai/humemdb/issues/22), [#11](https://github.com/humemai/humemdb/issues/11) | How to connect DuckDB and how to route to it, measured on CI (provisional) |
| [Concurrency and durability](docs/research/concurrency-and-durability.md) | [#13](https://github.com/humemai/humemdb/issues/13), [#17](https://github.com/humemai/humemdb/issues/17) | Writer, readers, checkpoints, and durability classes |
| [Vector path](docs/research/vector-path.md) | [#14](https://github.com/humemai/humemdb/issues/14) | which vector index |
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

Tracked in the [issues](https://github.com/humemai/humemdb/issues) and [milestones](https://github.com/humemai/humemdb/milestones). The [state of the research](docs/README.md) records what was decided and why.

## Earlier Python versions

The earlier Python HumemDB is kept on the `legacy/main` branch of this repository (tag `legacy-final`). CypherGlot's is kept on the `legacy/main` branch (tag `legacy-final`) of the archived `humemai/cypherglot` repository, which is private.

## Citation

To cite HumemDB, use [CITATION.cff](CITATION.cff) or GitHub's "Cite this repository" button, and name the version you ran.

License: Apache-2.0.
