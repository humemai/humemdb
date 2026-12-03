# Python binding: what established bindings do, and what HumemDB's should be

Research note for [#19](https://github.com/humemai/humemdb/issues/19), 2026-12-01. **Recommendations only**: the owner decides. It surveys how established database bindings for Python are built, from their source at a named tag and their documentation, and measures what each costs per call and per value in one indicative laptop run (harness in [`experiments/python-binding/`](experiments/python-binding/)). Nothing of the binding itself is built: the PyO3 code here is a measurement probe. Labels: **(source)** read in code or official documentation, **(own claim)** a figure or statement by the project about itself, **(measured here)** from the harness, **(inferred)** my reading. Every project named is graded by the [flag rules](credibility.md#flag-rules) of the credibility note, in [Sources and flags](#sources-and-flags).

## Recommendation

**Decided on 2026-12-01 (the owner):** recommendation 2 and open decision 1 (autocommit outside explicit `with conn.transaction():` blocks), together with model A of the [API surface](api-surface.md) note, as one design: a Python `Connection` is a thin handle on the shared Rust `Database`, which owns the single writer and the readers ([README row](../README.md#decided-on-2026-11-30)). The text below is unchanged.

1. **Build it in Rust with PyO3 and maturin**, as a crate of the workspace over the Rust `Database`. A PyO3 probe over SQLite matched the C bindings in this run (measured here, SQLite-based rows in [Measured](#measured)): over three runs, a key lookup in 0.76 to 1.11 µs against 1.15 to 1.21 µs for `sqlite3` and 1.17 to 1.18 µs for `apsw`, and 200,000 rows as tuples in 57.4 to 58.0 ms against 81.3 to 83.0 ms for `sqlite3` (on an older SQLite) and 60.5 to 61.3 ms for `apsw`. The language of the binding is not where time goes; turning values into Python objects one at a time through a bridge is, as ArcadeDB's JPype binding showed (23 times Java on a 100,000-row scan before its columnar path).
2. **Keep the shape of `sqlite3` for SQL and add `cypher()`**: `humemdb.connect(path)` returns a `Connection` that follows the Python database API 2.0 ([PEP 249](https://peps.python.org/pep-0249/)) with explicit transactions, and `cypher(query, params)` returns a `Result` whose records answer the five accessors the agent frameworks use on the Neo4j driver (`record["k"]`, `record.get`, `record.data()`, `result.data()`, `result.single()`). No framework in our corpus reads a driver `Node` object directly ([Neo4j driver](#the-neo4j-driver-as-the-shape-frameworks-already-code-against)), so `Node` and `Relationship` values are for people, and `data()` must flatten them the way the driver does.
3. **Release the interpreter lock around every engine call that can wait** (execution up to the first row, commit, open, close, checkpoint), take the connection's lock only after releasing it, build Python values in native code, and check for Ctrl-C during long statements. Refuse use after `fork`. Build the types so that a free-threaded wheel is a build flag, but do not ship one in the first release.
4. **Map values from the compiled plan**: the five SQLite types to `int`, `float`, `str`, `bytes`, and `None`; Cypher dates and datetimes to `datetime.date` and `datetime.datetime`, with the `{"$date": ...}` tags of [#105](https://github.com/humemai/humemdb/pull/105) unwrapped in native code so a tag never reaches Python; lists and maps to `list` and `dict`; Arrow through `__arrow_c_stream__`, with pyarrow optional.
5. **Ship abi3 wheels** (one per platform for CPython 3.11 and later, `abi3-py311`: decided on 2026-12-01, see open decision 3; the stable ABI cost up to 9 percent on bulk rows in the probe and nothing measurable on a lookup), for manylinux and musllinux on x86-64 and arm64, macOS arm64 and x86-64, and Windows x86-64, with hand-written type stubs, and measure against the targets of the [plan](#measurement-plan-and-targets).

## Built so far

In `crates/humemdb-python` ([#156](https://github.com/humemai/humemdb/pull/156) and the second slice of [#19](https://github.com/humemai/humemdb/issues/19)):

- Recommendations 1 and 2: PEP 249 SQL in autocommit with `with conn.transaction():` blocks, and `cypher()` with the five accessors of the Neo4j driver.
- Recommendation 3: every engine call releases the interpreter lock, and use after `fork` is refused. Ctrl-C stops a long statement: SQLite calls a progress handler every 10,000 instructions of the statement's virtual machine, the handler looks for a signal at most every 10 ms (a brief attach to the interpreter, since the signal module's handler runs on the main thread), and a `KeyboardInterrupt` stops the statement, which rolls back, and is what the call raises ([#161](https://github.com/humemai/humemdb/issues/161)). In a screening it stops a never-ending query 3 ms after the signal. The handler costs about 35 ns for each statement that runs (a trivial call 0.85 to 0.90 µs, a Cypher call 3.34 to 3.49 µs in the same session).
- Recommendation 4, Arrow included: `__arrow_c_stream__` on a cursor and on a Cypher result, built with arrow-rs's C stream interface (`arrow-array` with its `ffi` feature) instead of `pyo3-arrow`, which adds `arrow-cast` and `arrow-select` and moves only in step with one PyO3 release. The column types are in the binding's `src/arrow.rs` and the top-level README.
- Recommendation 5 except musllinux on arm64: CI builds the abi3 wheel for manylinux_2_28 on x86-64 and arm64, musllinux_1_2 on x86-64, macOS arm64 and x86-64, and Windows x86-64, and tests each on CPython 3.11 and 3.15 ([`wheels.yml`](../../.github/workflows/wheels.yml)), with the Arrow tests on pyarrow wherever pyarrow has a wheel (all but musllinux).
- Speed work of [#161](https://github.com/humemai/humemdb/issues/161): the SQL path went through `sqlite3_prepare` on every call (the parse and the plan cost more than the lookup), so a call cost about twice what `sqlite3` costs. SQL now runs through a cache of 128 prepared statements per connection, and the two `SAVEPOINT` statements around every Cypher statement through it too. Then: a tuple of parameters is read without an iterator, a Cypher statement no longer asks SQLite for `PRAGMA foreign_keys` (the connection already holds it), and a database in memory takes a page cache of up to 128 MiB, since its `memdb` pages are copied into the 2 MB default cache and evicted on a random read. A node or relationship that is a whole column of a read is a `Value::Entity` in the Rust API: its columns with the property names shared by the whole result (`Entity::to_map` is the map it stands for, `labels()`, `rel_type()`, `get()`, `properties()` read it), where a node in a list or a map and a write's `RETURN` stay a `Value::Map`; Python and Arrow see the same dict and the same JSON text as before ([#268](https://github.com/humemai/humemdb/issues/268)). It is no longer one JSON text: with `Options::node_columns` (which the `humemdb` engine sets) `humemdb-cypher` compiles it to its tag (labels or type) and one SQL column per property, `Column::entity` says so, and the engine reads the columns straight into the same map as before ([#268](https://github.com/humemai/humemdb/issues/268)). Nodes inside a list or a map, a write's `RETURN`, and the default of `compile` keep the JSON object, which is built by SQLite as one JSON object (the tag `_labels` is a member of the object, no `json_set` after it) and read from the text straight into values, with no `serde_json::Value` between. The program cache of Cypher is looked up by the borrowed text of the statement, and its key is built from the parameters without a map of types, so a call that hits the cache copies the text once, not twice. In a Rust probe (`RETURN $x`, in memory) a Cypher call took 1416 ns, of which the two `SAVEPOINT` statements are 250 ns and `PRAGMA schema_version` 270 ns, both through the statement cache and both kept: the savepoint is what gives the mapping version, the compile, and the run one snapshot on a reader. A pool wakes a waiter only when one waits: the wake-up of a condition variable is a `futex` system call whether or not anyone waits, and every call that gave its connection back made one (`strace -c`: 1.52 million `futex` calls for 1.5 million calls; none now), which took 0.18 µs off a trivial call and 0.37 µs off a lookup in a screening of two builds, five runs each ([#161](https://github.com/humemai/humemdb/issues/161)). The declared type of a result column (`sqlite3_column_decltype`, for Arrow) cost about 70 ns a column on every call, more than the rest of a one-row lookup: `Rows` no longer carries it, `Database::declared_types(sql)` prepares the statement and answers when Arrow asks, and the Python cursor keeps the text of its statement (a reference, not a copy) for that. A lookup of three columns went from 1.86 to 1.70 µs against `sqlite3` at 1.47 in a screening of two builds, five runs each, and a trivial call did not move. Keeping the column names and the types of a statement in a cache on its text, with a check against the statement's columns on each call, was slower than the types alone: the check reads them through the same calls ([#161](https://github.com/humemai/humemdb/issues/161)). The per-call bench is [`crates/humemdb-python/bench/bench.py`](../../crates/humemdb-python/bench/bench.py).

**Rows as cells (#331, decided on 2026-12-03).** `Rows` was a `Vec<Vec<Value>>`: a `Vec` for each row and a `String` for each text value, built by `Value::from_sql` and read again by the binding. It is now one `Vec` of 16-byte cells, row after row, and one string that holds every text, date, and datetime (boxed, made when the first text arrives, so that a `Rows` moved through each layer of a call stays near the old size), with a boxed `Value` for a blob, a list, a map, or an entity; `Rows::row(i)`, `Rows::iter()`, `Row::get(j)` (a borrowed `CellRef`), and `Rows::to_values()` replace the public `rows` field, with no compatibility layer since nothing is released. A throwaway PyO3 probe (the one in [`experiments/python-binding/probe`](experiments/python-binding/probe) with five added read paths, laptop cores 12 to 15 at `nice` 19, 21 interleaved repetitions, untimed, measured) read 200,000 rows of four columns as tuples in 75.6 ms for the old shape, 75.3 ms for a flat `Vec<Value>` (a `String` per text value is the cost, not the `Vec` per row), and 53.3 ms for cells and a text arena (-29 percent); a one-row, three-column call read 0.669 and 0.641 µs (-4 percent, within the noise). Arrow built from the cells in a second pass took 30.0 ms against 26.2 ms for builders filled while SQLite steps; typed columns read tuples as fast (55.2 ms) but made a one-row call 19 percent slower (0.797 µs), so the layout is row-major. Text that is not valid UTF-8 is still read with U+FFFD (`String::from_utf8_lossy`), and more than 4 GiB of text or bytes in one result is `Error::ResultTooLarge` ("add LIMIT, or read it in ranges"), since offsets are 32 bits. On the binding itself (untimed, `bench.py targets`, cores 12 to 15 at `nice` 19, alternating runs of `main` at `99071f3` and this change, medians, measured): on a quiet machine, with an earlier build of this layout (the text string inline in `Rows`), the four-column `fetchall()` of 200,000 rows went from 81.3 to 74.7 ms (-8 percent) and the Arrow table from 61.4 to 37.0 ms (-40 percent, its ratio against the tuple time from 0.744 to 0.489); on this final build the machine was loaded (load average above 25, `sqlite3` itself 92 to 148 ms between sessions), `fetchall()` could not be told from `main` (103.4 and 102.0 ms, four runs), and the Arrow table went from 82.4 to 47.6 ms (ratio 0.762 to 0.469). The gain on tuples is smaller than the probe's because the conversion to Python objects, which the cells do not change, is most of what is left, and the timed lane is the number to trust. Instructions for a call that returns one row (`perf stat`, a million calls) rose by 1.7 percent for `select ?` (7,145 to 7,270 for each call) and 3 percent for a three-column key lookup, the noise of two identical runs being about 1.5 percent, so the effect on the fixed cost is for the timed lane to read. The result is still complete when `execute()` returns, so a runtime error surfaces there and no reader stays open behind a cursor; converting while SQLite steps (the probe's 46.3 ms) was not built because it needs a cursor that holds a statement across Python calls.

Not built yet: musllinux on arm64, the free-threaded wheel in CI (it builds and runs from source, see the status of the plan), and publishing. The measurement plan has a timed run to do on a quiet lane ([#161](https://github.com/humemai/humemdb/issues/161)); the figures below are an untimed screening of the binding against it.

## Comparison

How each binding is built and what it returns (source, unless marked).

| binding | built with | API | rows | async |
|---|---|---|---|---|
| `sqlite3` | C, in CPython | PEP 249 | tuples, optional `Row` | none ([`aiosqlite`](https://github.com/omnilib/aiosqlite): a thread per connection) |
| `apsw` | C | its own, the whole SQLite API | tuples | a worker thread per connection, since 3.51.3.0 |
| `duckdb` | C++, nanobind since 2.0 | PEP 249 and a lazy relational API | tuples, NumPy, pandas, Polars, Arrow | none |
| `ladybug` (Kuzu fork) | C++, pybind11, and a ctypes fallback | its own | lists or dicts; nodes as dicts | `AsyncConnection` over a thread pool |
| `neo4j` | pure Python, optional Rust codec | its own, sessions and `execute_query` | `Record` (tuple and mapping), `Node`, `Relationship`, `Path` | both, sync generated from async |
| `pyturso` | Rust, PyO3 | PEP 249 | tuples | a worker thread |
| `grafeo` | Rust, PyO3 | its own | dicts; nodes as dicts with `_id`, `_labels` (measured here) | `execute_async` |
| `pyoxigraph` | Rust, PyO3 | its own (RDF) | frozen term classes | none |
| `falkordblite` | a Redis server in a subprocess, over a Unix socket | its own | lists; `Node`, `Edge`, `Path` classes | `AsyncFalkorDB` |
| `graphqlite` | pure Python over stdlib `sqlite3` and a C extension | its own | dicts decoded from one JSON text | none |

How each treats threads and the interpreter lock (source, unless marked).

| binding | lock released around | one connection, several threads | free-threaded Python |
|---|---|---|---|
| `sqlite3` | prepare and step | refused by default (`check_same_thread`) | declares it needs no lock, takes none, open crash reports |
| `apsw` | prepare and step | allowed; a second concurrent call raises `ThreadingViolationError` | wheels exist, importing turns the lock back on |
| `duckdb` | prepare, execute, chunk fetch | one call at a time, then `ResourceInUseException`; `cursor()` per thread | not supported |
| `ladybug` | execute, not prepare | not documented; open deadlock and race reports | not declared, no wheels |
| `pyturso` | non-trivial calls (its stated rule) | `threadsafety = 1` | `gil_used = true` until audited |
| `grafeo` | queries, commits, batches; not cheap single-entity calls | shared database handle | no free-threaded wheels |
| `pyoxigraph` | storage and query calls | the store is shared, iterators stay on their thread | cp314t wheels |

## Measured

One run on a laptop, indicative only: not a timed study, other work on the machine, E-cores only. Each arm runs in its own process with pinned packages (`run.sh`); a figure is a median, and a wrong answer stops the arm (`bench.py` checks the lookup row, the row count, and Arrow values).

<!-- table:machine -->
Run 2026-11-30 15:37 UTC on Intel(R) Core(TM) Ultra X9 388H, cores 4-11, Linux 7.0.0-44-generic, package temperature 74 C at the start; Python 3.14.5; 200000 rows; medians of 7 repetitions (bulk measures: 5) after one warm-up.
<!-- /table:machine -->

<!-- table:measured -->
| binding | version | engine | query returning its parameter, µs | key lookup, µs | rows as tuples or lists, ms (ns per value) | as dicts, ms | as node values, ms (ns per node) | as a pyarrow Table, ms |
|---|---|---|---:|---:|---:|---:|---:|---:|
| `sqlite3` (C, stdlib) | 3.14.5 | SQLite 3.50.4 | 0.52 | 1.16 | 81.5 (102) | 134 | 172 (861) | none |
| `apsw` (C) | 3.54.1.0 | SQLite 3.54.1 | 0.51 | 1.17 | 60.6 (76) | none | none | none |
| `pyturso` (Rust, PyO3) | 0.8.4 | Turso 0.8.4 | 6.63 | 15.1 | 102 (127) | none | none | none |
| probe (Rust, PyO3, cp314) | 0.0.0 | SQLite 3.54.1 | 0.26 | 1.11 | 58.0 (73) | 67.8 | 105 (525) | 23.7 |
| probe (Rust, PyO3, abi3) | 0.0.0 | SQLite 3.54.1 | 0.27 | 1.08 | 61.4 (77) | 69.8 | 102 (511) | 25.6 |
| `duckdb` (C++, nanobind) | 2.0.1 | DuckDB 2.0.1 | 119 | 294 | 58.5 (73) | none | none | 4.1 |
| `ladybug` (C++, pybind11) | 0.23.1 | LadybugDB 0.23.1 | 19.8 | 27.3 | 161 (201) | none | 542 (2708) | 34.8 |
| `grafeo` (Rust, PyO3) | 0.6.3 | Grafeo 0.6.3 | 6.38 | 11.3 | 156 (195) | none | 352 (1762) | 100 |
| `falkordblite` (server over a socket) | 0.13.0 | FalkorDBLite 0.13.0 | 43.9 | 87.4 | 512 (640) | none | 1145 (5724) | none |
<!-- /table:measured -->

What the rows are: a query that returns its parameter (`select ?`, `RETURN $x`) is the fixed cost of one query through the binding; a key lookup reads three columns of one row by its key with a parameter; the bulk columns read all 200,000 rows of 4 columns (`id`, `a`, `b`, `s`). For `sqlite3`, dicts and nodes are built in Python from tuples (a `__slots__` class for nodes); for the probe they are built in Rust (a PyO3 class with `element_id`, `labels`, and `properties`). The graph engines answer the same reads in Cypher or GQL over nodes labelled `M` with an index or key on `id`. `none` means the binding has no such call.

The probe ([`probe/src/lib.rs`](experiments/python-binding/probe/src/lib.rs)) is PyO3 0.30.1 over `rusqlite` 0.43.0 (bundled SQLite 3.54.1) and `pyo3-arrow` 0.21.0, about 380 lines. It is built twice, for CPython 3.14 only and as one abi3 wheel for 3.12 and later; each wheel is 4.5 MB with SQLite and Arrow inside.

<!-- table:probe -->
| probe variant | cp314 wheel | abi3 wheel |
|---|---:|---:|
| key lookup, statement cache, lock held, µs | 1.11 | 1.08 |
| key lookup, statement cache, lock released while SQLite runs, µs | 1.06 | 1.35 |
| key lookup, no statement cache, µs | 3.06 | 3.37 |
| 200,000 rows as tuples built while SQLite steps, ms | 58.0 | 61.4 |
| the same, rows collected first with the lock released, ms | 77.8 | 82.2 |
| 200,000 rows as dicts, ms | 67.8 | 69.8 |
| 200,000 rows as node objects, ms | 105 | 102 |
| 200,000 rows as a pyarrow Table through `__arrow_c_stream__`, ms | 23.7 | 25.6 |
<!-- /table:probe -->

The SQLite-based arms were run three times in the same session, to show how far one run can be trusted:

<!-- table:repeats -->
| binding | measure | run 1 / run 2 / run 3 |
|---|---|---|
| `sqlite3` (C, stdlib) | query returning its parameter, µs | 0.52 / 0.52 / 0.52 |
| `sqlite3` (C, stdlib) | key lookup, µs | 1.16 / 1.15 / 1.21 |
| `sqlite3` (C, stdlib) | rows as tuples, ms | 81.5 / 81.3 / 83.0 |
| `sqlite3` (C, stdlib) | rows as dicts, ms | 134 / 135 / 133 |
| `sqlite3` (C, stdlib) | rows as node values, ms | 172 / 173 / 172 |
| `apsw` (C) | query returning its parameter, µs | 0.51 / 0.52 / 0.51 |
| `apsw` (C) | key lookup, µs | 1.17 / 1.17 / 1.18 |
| `apsw` (C) | rows as tuples, ms | 60.6 / 60.5 / 61.3 |
| probe (Rust, PyO3, cp314) | query returning its parameter, µs | 0.26 / 0.26 / 0.26 |
| probe (Rust, PyO3, cp314) | key lookup, µs | 1.11 / 0.76 / 0.78 |
| probe (Rust, PyO3, cp314) | key lookup, lock released, µs | 1.06 / 0.89 / 0.90 |
| probe (Rust, PyO3, cp314) | key lookup, no statement cache, µs | 3.06 / 2.72 / 2.71 |
| probe (Rust, PyO3, cp314) | rows as tuples, ms | 58.0 / 57.8 / 57.4 |
| probe (Rust, PyO3, cp314) | rows as tuples, collected with the lock released, ms | 77.8 / 74.9 / 75.8 |
| probe (Rust, PyO3, cp314) | rows as dicts, ms | 67.8 / 67.0 / 67.4 |
| probe (Rust, PyO3, cp314) | rows as node values, ms | 105 / 102 / 102 |
| probe (Rust, PyO3, cp314) | rows as a pyarrow Table, ms | 23.7 / 23.5 / 23.6 |
| probe (Rust, PyO3, abi3) | query returning its parameter, µs | 0.27 / 0.27 / 0.28 |
| probe (Rust, PyO3, abi3) | key lookup, µs | 1.08 / 0.93 / 0.85 |
| probe (Rust, PyO3, abi3) | key lookup, lock released, µs | 1.35 / 0.98 / 0.92 |
| probe (Rust, PyO3, abi3) | key lookup, no statement cache, µs | 3.37 / 2.88 / 2.87 |
| probe (Rust, PyO3, abi3) | rows as tuples, ms | 61.4 / 59.0 / 59.3 |
| probe (Rust, PyO3, abi3) | rows as tuples, collected with the lock released, ms | 82.2 / 78.4 / 78.3 |
| probe (Rust, PyO3, abi3) | rows as dicts, ms | 69.8 / 73.0 / 69.3 |
| probe (Rust, PyO3, abi3) | rows as node values, ms | 102 / 105 / 104 |
| probe (Rust, PyO3, abi3) | rows as a pyarrow Table, ms | 25.6 / 25.2 / 24.9 |
<!-- /table:repeats -->

What the figures say (measured here, one machine):

- **A Rust binding costs what a C binding costs.** The probe and `apsw` run the same SQLite release: rows as tuples took 57.4 to 58.0 ms against 60.5 to 61.3 ms, and the probe's lookup took 0.76 to 1.11 µs against 1.17 to 1.18 µs, probably because it builds no cursor object per call (inferred). `sqlite3` is slower on bulk rows, but it also links an older SQLite (3.50.4 in uv's CPython 3.14.5), so that gap is not only the binding. Its bulk figure matches the baseline of [#51](https://github.com/humemai/humemdb/issues/51#issuecomment-7282277659) (81.6 ms, 102 ns per value), while its lookup is slower here than there (0.85 µs), which I read as E-cores against the faster cores of that run (inferred).
- **The statement cache is most of a small query's cost.** Without it the probe's lookup takes 2.71 to 3.37 µs instead of 0.76 to 1.11, which is the same argument as the compiled-program cache of [#131](https://github.com/humemai/humemdb/issues/131) for Cypher.
- **Releasing the interpreter lock costs little per call and more per row if done wrong.** Around a lookup it added 0.06 to 0.14 µs in runs 2 and 3 (run 1 was noisier). Collecting every row first with the lock released and converting afterwards costs 30 to 34 percent more than converting while SQLite steps, because each value is copied twice. A binding should release the lock while the statement runs to its first row and convert rows in batches (inferred, not measured).
- **Node values built in native code cost 1.8 times a tuple row**, and dicts 1.2 times; a node class built in Python over `sqlite3`'s tuples took 172 to 173 ms against the probe's 102 to 105 ms. LadybugDB, Grafeo, and FalkorDBLite return nodes at 3 to 11 times the probe's cost per node.
- **The stable ABI cost up to 9 percent** on the bulk measures, and one of the twelve bulk comparisons came out faster (DuckDB reports 13 to 17 percent for its own move, own claim), and nothing that stands out of the noise on lookups.
- **Arrow from SQLite is a row-by-row build**, so the probe's Arrow output is several times DuckDB's, whose columns are already columnar; it is still faster than any tuple path and needs no Python object per value.
- **The fixed cost per query differs by two orders of magnitude**: under a microsecond for the SQLite bindings, 6 to 20 µs for the graph engines and `pyturso`, 44 µs through FalkorDBLite's socket, and 119 µs for DuckDB. `pyturso`'s 6.6 µs is not PyO3's cost, since the probe's is 0.26 µs (inferred: its engine or its Python layer, not checked).
- **DuckDB's tuples are cheaper here than in the #51 baseline** (58.5 ms against 193.6 ms) because this run casts `b` to `DOUBLE`; the baseline's `range * 0.5` is a `DECIMAL` column, whose values come back as Python `Decimal` objects (checked once on the same machine: `typeof(b)` is `DECIMAL(21,1)`, and the same rows took 200.4 ms that way and 60.0 ms with `b::double`). Its lookup took 294 µs here against 343 µs there.

## Evidence by binding

### CPython `sqlite3`

Read at CPython `v3.14.0` and the [3.14 documentation](https://docs.python.org/3.14/library/sqlite3.html).

- **Shape.** PEP 249. Transactions are its best known confusion: by default it opens a transaction only before `INSERT`, `UPDATE`, `DELETE`, and `REPLACE`. Python 3.12 added `autocommit`, whose `False` the documentation calls "the recommended value", but the default is still the legacy mode in 3.14 (source). [cpython#137205](https://github.com/python/cpython/issues/137205) (open, 2025-07-29) shows a `PRAGMA` silently doing nothing under `autocommit=False` because a transaction is already open.
- **Threads.** The lock is released around `sqlite3_prepare_v2` and `sqlite3_step` ([statement.c](https://github.com/python/cpython/blob/v3.14.0/Modules/_sqlite/statement.c#L60), [cursor.c](https://github.com/python/cpython/blob/v3.14.0/Modules/_sqlite/cursor.c#L526)). `check_same_thread=True` refuses a connection from another thread ([connection.c](https://github.com/python/cpython/blob/v3.14.0/Modules/_sqlite/connection.c#L1733)). The module declares that it needs no interpreter lock on free-threaded builds ([module.c](https://github.com/python/cpython/blob/v3.14.0/Modules/_sqlite/module.c#L755)) and I found no lock in its connection or cursor code; two crash reports are open since 2026-11-19, one that "reliably crashes" when callbacks are set from several threads ([cpython#162299](https://github.com/python/cpython/issues/162299), [cpython#162288](https://github.com/python/cpython/issues/162288)).
- **Values.** Built directly in C from `sqlite3_column_*` in [`_pysqlite_fetch_one_row`](https://github.com/python/cpython/blob/v3.14.0/Modules/_sqlite/cursor.c#L329). The default date and datetime adapters were deprecated in 3.12 ([dbapi2.py](https://github.com/python/cpython/blob/v3.14.0/Lib/sqlite3/dbapi2.py#L54)), so date handling falls to users.
- **Cache and errors.** An LRU cache of 128 statements keyed by SQL text ([connection.c](https://github.com/python/cpython/blob/v3.14.0/Modules/_sqlite/connection.c#L224)). The PEP 249 exception tree, with `sqlite_errorcode` and `sqlite_errorname` since 3.11 ([util.c](https://github.com/python/cpython/blob/v3.14.0/Modules/_sqlite/util.c#L40)). Stubs live in [typeshed](https://github.com/python/typeshed/tree/main/stdlib/sqlite3).

### `apsw`

Read at [`3.54.1.0`](https://github.com/rogerbinns/apsw/tree/3.54.1.0) (2026-10-19).

- **Shape.** Its own API, by design not PEP 249 ([dbapi.rst](https://github.com/rogerbinns/apsw/blob/3.54.1.0/doc/dbapi.rst)). Nothing happens behind the caller's back: SQLite's own autocommit, and `with connection:` starts a transaction that nests as savepoints ([connection.c](https://github.com/rogerbinns/apsw/blob/3.54.1.0/src/connection.c#L4897)).
- **Threads.** The lock is released around prepare and step ([cursor.c](https://github.com/rogerbinns/apsw/blob/3.54.1.0/src/cursor.c#L1075)). A connection may be used from any thread but not by two at once: it tries SQLite's per-connection mutex and raises `ThreadingViolationError` ([util.c](https://github.com/rogerbinns/apsw/blob/3.54.1.0/src/util.c#L16)). [apsw#645](https://github.com/rogerbinns/apsw/issues/645) (open, 2026-11-06) lists calls that still block while holding the interpreter lock, such as a transaction's commit. Free-threaded wheels exist, but the documentation says importing "will re-enable GIL" ([async.rst](https://github.com/rogerbinns/apsw/blob/3.54.1.0/doc/async.rst), [apsw#568](https://github.com/rogerbinns/apsw/issues/568)).
- **Async.** Since 3.51.3.0 (2026-03-14) a connection can run on a dedicated worker thread awaited from asyncio, trio, or anyio ([aio.py](https://github.com/rogerbinns/apsw/blob/3.54.1.0/apsw/aio.py#L247)); breaking changes followed in 3.53.1.0 and 3.53.3.0 (source).
- **Cache, errors, stubs.** A statement cache of 100 by default ([statementcache.c](https://github.com/rogerbinns/apsw/blob/3.54.1.0/src/statementcache.c#L1)); one exception class per SQLite result code, with the extended code on every error ([exceptions.c](https://github.com/rogerbinns/apsw/blob/3.54.1.0/src/exceptions.c#L95)); an `__init__.pyi` and `py.typed` in the wheel (checked in the installed package).

### DuckDB

Read at `duckdb/duckdb-python` [`v2.0.1`](https://github.com/duckdb/duckdb-python/tree/v2.0.1) (2026-11-20) and the [2.0 documentation](https://duckdb.org/docs/2.0/clients/python/dbapi.html).

- **Built with.** The Python package moved from pybind11 to nanobind and to one abi3 wheel for Python 3.12 and later in 2.0 (2026-10-21); free-threaded builds are "not supported" ([v2.0.0 notes](https://github.com/duckdb/duckdb-python/releases/tag/v2.0.0)). The same notes say stable-ABI row fetch costs 13 to 17 percent more and that `connect()` went from 8.4 to 16.0 ms (own claim).
- **Shape.** PEP 249 plus a lazy relational API. Replacement scans find a pandas, Polars, or Arrow variable by name by walking the caller's frame ([python_replacement_scan.cpp](https://github.com/duckdb/duckdb-python/blob/v2.0.1/src/python_replacement_scan.cpp)), switchable with `python_enable_replacements`. In 2.0, `execute()` streams, so Arrow export was removed from `execute()` results and kept on relations (`con.sql(q).to_arrow_table()`, `__arrow_c_stream__` on a relation): a result has to be either a cursor or a table, and DuckDB had to choose late.
- **Threads.** The lock is released around prepare, execute, and the fetch of each chunk ([pyconnection.cpp](https://github.com/duckdb/duckdb-python/blob/v2.0.1/src/pyconnection.cpp), [pyresult.cpp](https://github.com/duckdb/duckdb-python/blob/v2.0.1/src/pyresult.cpp)); [duckdb-python#87](https://github.com/duckdb/duckdb-python/issues/87) was a `fetchall` that released and retook it per row. A connection serves one call at a time and raises `ResourceInUseException` for a second; each thread takes `cursor()` ([threads guide](https://duckdb.org/docs/2.0/guides/python/multiple_threads.html)). Every blocking wait takes a signal check, so Ctrl-C works (source).
- **Values.** Built in C++ ([python_objects.cpp](https://github.com/duckdb/duckdb-python/blob/v2.0.1/src/native/python_objects.cpp)); Arrow leaves through the Arrow C stream interface ([pyresult.cpp](https://github.com/duckdb/duckdb-python/blob/v2.0.1/src/pyresult.cpp)). The exception tree maps engine errors onto PEP 249 classes ([exceptions.cpp](https://github.com/duckdb/duckdb-python/blob/v2.0.1/src/common/exceptions.cpp)). Stubs ship as `_duckdb-stubs/*.pyi` (checked in the installed package). No persistent statement cache was found (inferred from `PrepareQuery`).

### LadybugDB and Kuzu

LadybugDB's Python package read at [`LadybugDB/ladybug-python@6c73671`](https://github.com/LadybugDB/ladybug-python/tree/6c73671) (main, 2026-11-29; the repository has no tags), PyPI `ladybug` 0.23.1; Kuzu at its last tag [`v0.11.3`](https://github.com/kuzudb/kuzu/tree/v0.11.3/tools/python_api) (archived 2025-10-10).

- **Shape.** `Database`, `Connection`, `execute(query, params)` returning a `QueryResult` with `get_next`, `get_all`, `get_as_df`, `get_as_pl`, `get_as_arrow`, and `get_as_networkx` (source). Kuzu's API carried over nearly unchanged. LadybugDB now has two backends, pybind11 and a ctypes one over its C API, and `plan.md` plans to keep only the C API ([_backend.py](https://github.com/LadybugDB/ladybug-python/blob/6c73671/src_py/_backend.py)).
- **Nodes.** A node is a plain dict with reserved keys beside the properties: `_ID` and `_LABEL` in LadybugDB, `_id` (a dict of offset and table) and `_label` in Kuzu ([py_query_result.cpp](https://github.com/LadybugDB/ladybug-python/blob/6c73671/src_cpp/py_query_result.cpp)). A property named `_id` collides with the key, and Kuzu's id cannot be a set or dict key (inferred).
- **Threads.** The lock is released around `execute` but not `prepare` ([PR #86](https://github.com/LadybugDB/ladybug-python/pull/86) open). The documentation gives no rule for sharing a connection; a shared connection gave "corrupted bound parameter values" ([ladybug#934](https://github.com/LadybugDB/ladybug/issues/934), closed) and a deadlock ([ladybug-python#85](https://github.com/LadybugDB/ladybug-python/issues/85), open). Importing on a free-threaded build turns the lock back on ([ladybug-python#68](https://github.com/LadybugDB/ladybug-python/issues/68)). Ctrl-C was added in October 2026 ([PR #66](https://github.com/LadybugDB/ladybug-python/pull/66)).
- **Cost.** Statements are cached only when parameters are given; [ladybug#1624](https://github.com/LadybugDB/ladybug/issues/1624) (open, 2026-11-17) measured compiling at 37 percent of an LDBC run (the reporter's figure). Every engine error is a `RuntimeError`. Wheels are per Python version, with musllinux ([packaging table](#sources-and-flags)); `py.typed` but no `.pyi` (checked in the installed package).

### The Neo4j driver, as the shape frameworks already code against

The driver is a client for a server over Bolt, so its sessions, routing, pools, and transport do not apply to an embedded database, and a timing against a Neo4j server would mostly measure the network; I measured none. What matters is the result API the frameworks touch. Read at [`neo4j` 6.4.1](https://github.com/neo4j/neo4j-python-driver/tree/6.4.1) (2026-10-15).

- **Results.** `Record` is a tuple and a mapping at once ([_data.py](https://github.com/neo4j/neo4j-python-driver/blob/6.4.1/src/neo4j/_data.py)). `Result` has `single`, `data`, `value`, `values`, `graph`, `to_df`, and `to_eager_result`; `execute_query` returns an `EagerResult` that unpacks as `records, summary, keys`. `Node.labels` is a `frozenset`, `element_id` a string, and the integer `id` is deprecated since 5.0 ([graph](https://github.com/neo4j/neo4j-python-driver/blob/6.4.1/src/neo4j/graph/__init__.py)). Temporal values are the driver's own classes with nanoseconds, and `to_native()` is lossy ([time](https://github.com/neo4j/neo4j-python-driver/blob/6.4.1/src/neo4j/time/__init__.py)). Errors carry a GQL status and `is_retryable` ([exceptions.py](https://github.com/neo4j/neo4j-python-driver/blob/6.4.1/src/neo4j/exceptions.py)). The sync code is generated from the async code ([make-unasync](https://github.com/neo4j/neo4j-python-driver/blob/6.4.1/bin/make-unasync)).
- **What the frameworks touch.** I read the 9 framework sources of the [agent Cypher corpus](experiments/agent-cypher/README.md) at their pinned commits. Eight use the driver; Microsoft graphrag only in a notebook. **None reads a `Node`, `Relationship`, or `Path` object.** They shape graph values in Cypher (`properties(n)`, `labels(n)`, `elementId(n)`, `n {.*}`) and read plain values back.

| framework | how it calls | how it reads results |
|---|---|---|
| graphiti | async `execute_query`, sessions, explicit transactions | `records, _, _ = ...` (318 lines), `record["k"]`, `record.get`; `DateTime.to_native()` |
| cognee | async `session.run` | `await result.data()`, relies on its flattening of relationships |
| langchain-neo4j, mem0 | `execute_query(Query(...))`, session fallback | `[r.data() for r in records]`, `result.single()`; mem0 reads an unaliased column by its text, `["elementId(source_candidate)"]` |
| llama_index | the same as langchain-neo4j | `r.data()`, `record.values()` |
| mcp-neo4j | async `execute_query` with `routing_control` | `.records`, `record.get`, `summary.counters.__dict__` |
| agent-memory | async `execute_read`/`execute_write` with `unit_of_work` | `await result.data()`, `result.single()`, `dict(r)`; `DateTime.to_native()` |
| neo4j-graphrag-python | `execute_query(..., routing_=...)` | `records[0]["k"]`, `dict(record)`, builds `neo4j.Record({...})`; reads the private `driver._pool.pool_config` |

Links to each line are in the framework list of the corpus README's sources; the counts are matching lines by `grep` over each framework's driver code, without tests or examples.

- **What this means.** A compatibility shape needs `Record` with `["k"]`, `get`, `keys`, `values`, `data()`, `dict(record)`, and construction from a dict; `Result` with `data()`, `single()`, iteration, and three-way unpacking; and `data()` that turns a node into its property dict and a relationship into `(start properties, type, end properties)`, as cognee depends on. The column name of an unaliased expression must be its text, as mem0 depends on. Two frameworks call `to_native()` on Neo4j dates and both accept a plain `datetime` too, so stdlib dates fit. Error handling is by `e.code` strings (`Neo.ClientError.Statement.SemanticError`) and message text in langchain-neo4j and llama_index, which a shim cannot match without copying Neo4j's codes. The weak spots not to copy: two result containers (`Result` and `EagerResult`) for one idea, nanosecond time classes that every framework converts away, `id` deprecated in favour of a string after years of use, and a retry wrapper that runs the transformer more than once.

### Rust packages built with PyO3 and maturin

PyO3 [0.30.1](https://github.com/PyO3/pyo3/blob/v0.30.1/CHANGELOG.md) (2026-10-14) renamed `allow_threads` to `detach` in 0.26 and assumes modules are free-threading safe since 0.28; 0.29 dropped 3.13t and added the `abi3t` ABI ([free-threading guide](https://github.com/PyO3/pyo3/blob/v0.30.1/guide/src/free-threading.md)). Maturin [1.16.0](https://github.com/PyO3/maturin/blob/v1.16.0/guide/src/bindings.md) (2026-10-29) builds abi3 and, since 3.14t has no stable ABI, a separate `cp314t` wheel. PyO3 says hand-maintained `.pyi` files are "the best solution" for now ([typing hints](https://github.com/PyO3/pyo3/blob/v0.30.1/guide/src/python-typing-hints.md)).

| package | what it shows |
|---|---|
| [Polars](https://github.com/pola-rs/polars/blob/py-2.2.0/crates/polars-python/src/utils.rs) 2.2.0 | one helper wraps every long call: release the lock, catch Ctrl-C; Arrow out through PyCapsules; hand-kept `_plr.pyi` |
| [LanceDB](https://github.com/lancedb/lancedb/blob/v0.42.0/python/python/lancedb/background_loop.py) 0.42.0 | the sync API runs the async one on a background event loop; pyarrow is a hard dependency; a Windows wheel once hit PyPI's 100 MB limit ([lancedb#4239](https://github.com/lancedb/lancedb/issues/4239)) |
| [pydantic-core](https://github.com/pydantic/pydantic/blob/v2.14.4/pydantic-core/src/lib.rs) 2.50.5 | `gil_used = false` and free-threaded wheels; errors are real exception classes with structured fields |
| [pyturso](https://github.com/tursodatabase/turso/blob/v0.8.4/bindings/python/turso/lib.py) 0.8.4 | PEP 249 from Rust, with the full exception tree mapped from Rust errors; `gil_used = true` with "TODO: audit thread-safety" ([lib.rs](https://github.com/tursodatabase/turso/blob/v0.8.4/bindings/python/src/lib.rs)); date parameters rejected ([turso#12219](https://github.com/tursodatabase/turso/issues/12219), open) |
| [Grafeo](https://github.com/GrafeoDB/grafeo/blob/v0.6.3/crates/bindings/python/src/gil.rs) 0.6.3 | the clearest lock rule: release it for queries and commits, keep it for cheap single-entity calls; errors carry a GQL status and `is_retryable`; a GQL literal `0.5` came back as `Decimal('0.5')` (measured here) |
| [pyoxigraph](https://github.com/oxigraph/oxigraph/tree/v0.5.13/python) 0.5.13 | abi3 plus `cp314t` wheels; the store is a frozen class shared by threads, result iterators are `unsendable`; generated stubs |
| [redb](https://github.com/cberner/redb/blob/v5.0.0/crates/redb-python/src/fork.rs) 5.0.0 | a handle used in a forked child raises `UsedAfterFork` instead of touching the parent's file |
| [SurrealDB embedded](https://github.com/surrealdb/surrealdb.py/blob/v3.0.0/embedded/src/surrealdb_ext/sync_db.rs) 3.0.0 | the sync class blocks on a Tokio runtime; I found no lock release around it (inferred: other threads stall) |
| [Velr](https://pypi.org/project/velr/) 0.2.67 | the closest analogue (openCypher over a SQLite file, Arrow out) with its own API; its runtime has a separate binary licence, and its Python source is not public |

### Other embedded graph engines

- **FalkorDBLite** [0.13.0](https://github.com/FalkorDB/falkordblite/blob/v0.13.0/redislite/client.py) starts `redis-server` with the FalkorDB module and talks to it over a Unix socket, so every query is a round trip (44 µs for a trivial query here, measured). Its `Node` and `Edge` classes keep `id`, `labels`, and `properties` apart ([falkordb-py](https://github.com/FalkorDB/falkordb-py/blob/v1.8.2/falkordb/node.py)). The bundled server is RSALv2, SSPLv1, or AGPLv3.
- **GraphQLite** [1.0.0](https://github.com/colliery-io/graphqlite/blob/v1.0.0/bindings/python/src/graphqlite/connection.py) is pure Python over the stdlib `sqlite3` with a loadable C extension; each result is one JSON text, and its own test accepts a node that arrives as a JSON string ([test_connection.py](https://github.com/colliery-io/graphqlite/blob/v1.0.0/bindings/python/tests/test_connection.py)).
- **Relate** [`relate-db` 1.4.0](https://github.com/relatedb/relate) is a young in-memory PyO3 graph with Cypher, dict rows, and Arrow IPC bytes (own claim). **CozoDB** converts results through JSON and has had no release since 2023-12-11 ([lib.rs](https://github.com/cozodb/cozo/blob/v0.7.6/cozo-lib-python/src/lib.rs)).

### Our own: ArcadeDB's Python binding

`arcadedb-python` ([ArcadeData/arcadedb-python](https://github.com/ArcadeData/arcadedb-python)) runs the Java engine through JPype, and since 26.11.1 also as a GraalVM native library loaded with ctypes. The [overhead report](https://github.com/humemai/arcadedb-embedded-python/blob/main/benchmarks/python-bindings/jpype_overhead/REPORT.md) (2026-07) found the engine at parity with Java from Python (GROUP BY 1.05 times, traversal 1.06, full-text 1.02) and all the loss in turning results into Python values: a 100,000-row scan took 4.54 s against 149 ms in Java before a batched path and 0.50 s after; a columnar transfer to NumPy took 240 ms against 3.44 s value by value; per-record async callbacks took about 104 µs against 5.5 µs without them, because each takes the interpreter lock. The lessons carry over: build values in native code, give bulk results a columnar path, and never call back into Python per row.

## What users ask for

Single voices unless several unrelated people say it (flag `single-voice`).

- Free-threaded wheels: requested for Polars ([polars#27955](https://github.com/pola-rs/polars/issues/27955)), LanceDB ([lancedb#3456](https://github.com/lancedb/lancedb/issues/3456)), and LadybugDB ([ladybug#1465](https://github.com/LadybugDB/ladybug/issues/1465), where the source build is a "very heavy build"). Three unrelated projects, so more than one voice.
- Dates that just work: `pyturso` rejects `datetime` parameters that `sqlite3` stores ([turso#12219](https://github.com/tursodatabase/turso/issues/12219)); the Neo4j driver sends a zoned datetime an hour off ([neo4j-python-driver#1365](https://github.com/neo4j/neo4j-python-driver/issues/1365)).
- A predictable thread rule: `sqlite3`'s `check_same_thread` ([cpython#128697](https://github.com/python/cpython/issues/128697)), LadybugDB's shared-connection races ([ladybug#934](https://github.com/LadybugDB/ladybug/issues/934)).

## The strongest case against

**Do not build a native binding; ship HumemDB as a SQLite loadable extension and a thin Python layer over the stdlib `sqlite3`**, as GraphQLite does. Users would get PEP 249, `sqlite3`'s threading, and typeshed stubs for free, a wheel of about half a megabyte, and only one SQLite in the process, which removes the documented rule against opening the file with a second SQLite ([analytics note](analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits)). Against it: the extension would run on whatever SQLite the user's Python links (3.50.4 in uv's CPython 3.14.5 here, older in many distributions), some Python builds disable `enable_load_extension`, a Cypher result would cross as text or as many SQL rows instead of typed values, and the decision of 2026-11-30 ([#128](https://github.com/humemai/humemdb/issues/128)) makes HumemDB an independent database with its own bundled SQLite. The case stands only if that decision is reopened.

A second case: **ctypes over the C interface**, as LadybugDB plans and ArcadeDB's native build does, would give one C ABI for Python and Node. It moves the per-value cost into Python (one foreign call per value), which this note did not measure; the C interface is also deferred ([API surface](api-surface.md), decision 2).

## Measurement plan and targets

For the end-to-end study ([#20](https://github.com/humemai/humemdb/issues/20), [#131](https://github.com/humemai/humemdb/issues/131)), with `sqlite3` and `duckdb` run in the same session as the baselines. Targets are recommendations.

| measure | target |
|---|---|
| SQL key lookup through `execute(...).fetchone()` | at most 1.2 times `sqlite3` in the same run |
| Cypher key lookup, compiled program cached | at most 2 times `sqlite3`'s SQL lookup |
| fixed cost of a query | at most `sqlite3`'s |
| rows as tuples, ns per value | at most `sqlite3`'s |
| node values (`RETURN n`, a `dict` per node) | a reading, not a limit: the ratio to a tuple row is reported, see [#374](https://github.com/humemai/humemdb/issues/374) |
| Arrow table of the same rows | at most half the tuple time; DuckDB's figure as a reference only |
| another Python thread during a 1 s query | keeps running (the lock is released) |
| Ctrl-C during a 10 s query | stops it within 100 ms |
| free-threaded 3.14t | the same suite, with 4 reader threads |
| wheel, Linux x86-64 | under 15 MB |

The harness here is the start: its arms and checks can take a `humemdb` arm once the binding exists.

## Where the binding stands against the targets

**Untimed screening, not the study.** Laptop, the low-power cores 12 to 15 (so the microseconds are larger than on a quiet lane and the ratios are what to read), CPython 3.14.5, 200,000 in-memory rows of four columns, `sqlite3` in the same process, the mean of two runs of each build. Two clean builds of the abi3 wheel, each with its own target directory and a `cargo clean` of the three crates first: before is `main` at 72579f0 (the first measurement of #161), after is `main` at e7c28a1. Both run [`crates/humemdb-python/bench/bench.py`](../../crates/humemdb-python/bench/bench.py). The timed run on a quiet lane is the owner's and replaces these figures; it read the fixed cost of a query at 1.9 times `sqlite3` on `main` at a452a12, where an earlier version of this section said it passed (see below).

| target | limit | before | after | status |
|---|---:|---:|---:|---|
| SQL key lookup, `execute().fetchone()`, against `sqlite3` | 1.2 | 4.28 | 1.50 | not met |
| Cypher key lookup against `sqlite3`'s SQL lookup | 2.0 | 4.90 | 2.34 | not met |
| fixed cost of a query against `sqlite3` | 1.0 | 4.35 | 1.52 | not met |
| rows as tuples against `sqlite3` (whole fetch) | 1.0 | 0.89 | 0.87 | met |
| node values, `.data()`, against a tuple row (a reading, no limit) | none | 7.34 | 3.11 | read |
| Arrow table against the tuple time | 0.5 | 0.78 | 0.75 | not met |

| per call, µs | before | after | `sqlite3`, same run |
|---|---:|---:|---:|
| `select ?`, `fetchone()` | 2.49 | 0.85 | 0.56 |
| key lookup, three columns, `fetchone()` | 6.03 | 2.14 | 1.43 |
| Cypher `RETURN $x`, `single()` | 4.70 | 2.19 |  |
| Cypher key lookup, `single()` | 6.91 | 3.34 |  |

| bulk, 200,000 rows, ms | before | after |
|---|---:|---:|
| tuples, 4 columns | 84.1 | 82.1 |
| nodes, `.data()` | 617.6 | 255.5 |
| Arrow table | 65.5 | 61.9 |
| `sqlite3` tuples (reference) | 94.1 | 94.1 |

Status of the rest of the plan: another Python thread keeps running during a one-second query (met, 1.00 in the first timed run of #161, not measured again here); the wheel is 3.4 MB in the timed runs (met); Ctrl-C during a long query stops it 3 ms after the signal (a test, and a screening of 8 runs). The free-threaded build works from source: a `cp314t` wheel (non-abi3, since 3.14t has no stable ABI; PyO3 0.30 declares the module free-threading safe, so no `gil_used` change) imports under CPython 3.14.5t with the GIL staying off, the test suite passes with `-X gil=0` (88 passed, 9 skipped, which are the Arrow tests, since pyarrow was not installed), and four threads, each with its own connection to one file on tmpfs, make 2.29 times the lookups per second of one thread (1.46 times on 3.14 with the GIL). It is not built in CI yet.

**Why the first screening disagreed with the timed run on the fixed cost.** The bench held a `sqlite3` cursor on `select ?` before it timed `sqlite3.execute("select ?", ...)` on the same connection. A cursor keeps its statement in use until it runs another, and a statement in use is not taken from the connection's statement cache, so `sqlite3` prepared `select ?` again on every call and read 1.19 µs where the call takes 0.52 to 0.57 µs. That made the fixed cost look under `sqlite3`'s. The held cursors now run on a connection of their own ([#277](https://github.com/humemai/humemdb/pull/277)). The lookups use other SQL text and were not affected.

**What moved the plain calls after the first screening.** A bisect of seven commits found one cause in code, one in the build. #274 sent every value of a SQL row through the conversion that builds maps and entities, with a table of key strings made for each row; a SQL row now takes a path of its own for the five SQLite types ([#278](https://github.com/humemai/humemdb/pull/278)). The rest was the layout of a cdylib built with 16 codegen units and no link-time optimisation, so the release profile now has one codegen unit and fat LTO ([#279](https://github.com/humemai/humemdb/pull/279)), which took 6 to 15 percent off the calls and the nodes and left the rows as tuples alone (SQLite stepping).

What the four misses are (measured, unless marked):

- **SQL key lookup, 1.5 against 1.2, and the fixed cost, 1.5 against 1.0.** The engine call is 0.35 to 0.55 µs above a prepared `rusqlite` statement in a Rust probe, and `sqlite3` has less to do in a call: a statement cache and a cursor, no pool, no authorizer, no result vector. For the lookup a database in memory is also a `memdb` file to SQLite, where a random read copies a page into the page cache that `sqlite3` on `:memory:` does not (`sqlite3` is 1.4 times slower on `memdb` than on `:memory:` in the same run; in-memory databases take a page cache of up to 128 MiB, which took 0.5 µs off). On a file `humemdb` is faster than `sqlite3`: 4.4 against 6.4 µs per lookup on tmpfs, in the first screening. A profile of a trivial call (`perf` on the low-power cores) then showed `memmove` at 7.8 percent: the pool lent its `Connection` by value, a few hundred bytes moved in and out on every call. The pool holds `Box<Connection>` now (#161): in an untimed screening (two clean builds of the abi3 wheel, A B A B, five runs each, medians, in one process with `sqlite3`) `select ?` with `fetchone()` took 0.523 µs against 0.634 µs, the key lookup 1.069 against 1.185 µs, and the ratios against `sqlite3` fell from 1.19 to 0.98 and from 1.18 to 1.08. The timed run replaces these figures.
- **Cypher key lookup, 2.3 against 2.0** (2.5 in the timed run of #161). The question of dropping the two statements that make the snapshot is [#287](https://github.com/humemai/humemdb/issues/287). A call is a SQL call plus two cached `SAVEPOINT` statements (252 ns), `PRAGMA schema_version` (271 ns), the program cache, and the `Result` and `Record` objects (about 0.6 µs). The savepoint is what gives the mapping version, the compile and the run one snapshot on a reader, so it stays.
- **Node values, a reading of about 3.3 to 3.6 times a tuple row (no limit).** The plan first set 2.5 as a limit. It is now a reading, because the type is decided: `RETURN n` stays a `dict` ([#374](https://github.com/humemai/humemdb/issues/374)), since an agent that writes normal Python expects `json.dumps(node)`, `dict(node)` and `node["name"]` to work without a conversion step, and a frozen `Node` class would trade that for a speed figure. What the ratio shows is mostly Python objects, not Rust: in a cycle profile of 200,000 nodes read as records (about 3,470 cycles per row), the cyclic garbage collector is 22% (each node is two tracked containers, the dict and its `_labels` list), SQLite and reading the entity columns 18%, making the dict, list, strings and numbers 15%, freeing the result 9%, and the atomic reference counts of the shared names 5%. The tuple row it is divided by also got faster (the collector is off while tuples are built, [#373](https://github.com/humemai/humemdb/pull/373)), so the ratio can rise while the time per node does not. Timed ratios of node values to a tuple row of humemdb on the laptop compare lane, median of per-round ratios ([#161](https://github.com/humemai/humemdb/issues/161)): r16 (`6351343`) 3.345, r17 (`b0792b0`) 3.597, r19 (`0e29879`) 3.480. The reading is repeated on every timed run; it reopens as a target if a measured agent workload shows node values as the bottleneck. The older text follows, from the untimed screening, when the limit was 2.5. A node is kept as its columns (`Value::Entity`, [#268](https://github.com/humemai/humemdb/issues/268)) and Python builds its dict from them. About a fifth of what is left is Python's garbage collector, since each node dict holds a `_labels` list; the rest is the objects themselves. A shared `_labels` list is ruled out (it is mutable). Records built when read instead of all at once would not change a full read ([#275](https://github.com/humemai/humemdb/issues/275)). `Result.data()` now builds its dicts straight from the rows when the records were not read yet, with no `Record` and no tuple made on the way: in an untimed screening on the low-power cores (two clean builds of the abi3 wheel, A B A B, three runs each, medians) 200,000 nodes took 172.4 ms against 238.3 ms, the node ratio fell from 3.05 to 2.19, and the four-column `.data()` of a Cypher read from 168.8 to 95.8 ms; the tuples did not move (78.9 against 78.7 ms). The timed run replaces these figures. Those figures are of `data()`; the timed `nodes` row reads the records (`[r[0] for r in c.cypher(...)]`), and the part of the change that made each record share the strings of the keys cost every `Result.single()` three interned strings and a shared allocation, which is what the timed runs r11 and r12 showed (the Cypher key lookup 2.744 to 3.238 us, [#161](https://github.com/humemai/humemdb/issues/161)). That part is removed, and `data()` makes the strings once per call. Untimed screening on one low-power core, six rounds of fresh processes in rotating order, three wheels (main with #328, the fix, main with #328 reverted), medians: a Cypher lookup with `.single()` 2.97 us on main, 2.68 with the fix (2.73 reverted); 200,000 node values read as records 1,212 ns per row on main, 1,107 with the fix (1,129 reverted); `.data()` before the records are read 439 ns per row on main and with the fix (842 reverted); `.data()` after the records are read 755 on main, 776 with the fix (1,005 reverted); the trivial SQL statement 0.542, 0.551, and 0.547 us, which is noise. The timed run replaces these figures.
- **Arrow, 0.75 against 0.5** (at the time of that screening). The conversion was almost free: the rows read into `Vec<Vec<Value>>` before it cost about as much as half the tuple time on their own. Since [#331](https://github.com/humemai/humemdb/issues/331) a result is one flat buffer of cells (next section), which takes that read down for tuples and Arrow alike; the Arrow limit is a ratio against the tuple time, so it is read again on the timed lane after that change. A columnar call (typed builders filled while SQLite steps, [#269](https://github.com/humemai/humemdb/issues/269)) is the next step only if the ratio is still above 0.5.

## What this changes

- The [API surface](api-surface.md) draft says the Python binding "does not claim the Python database API 2.0". This note recommends the opposite for SQL, with explicit transaction blocks kept: the owner's `humemdb.connect("memory.db")` reads as PEP 249, `pyturso` shows it can be done from Rust, and tools written for `sqlite3` would work unchanged. Its `read` and `write` blocks become `with conn.transaction():`.
- [#131](https://github.com/humemai/humemdb/issues/131): the probe's lookup without a statement cache is about three times slower, so the compiled-program cache is part of the binding's speed, not only the compiler's.
- [#42](https://github.com/humemai/humemdb/issues/42) and #105: Python sees stdlib dates; the tags stay inside the Rust value.

## Open decisions

1. **Transactions in the SQL API.** Decided on 2026-12-01 (the owner): autocommit with `with conn.transaction():` blocks, as recommended. Options: SQLite's autocommit with `with conn.transaction():` (as `apsw`), PEP 249's always-open transaction (`sqlite3` with `autocommit=False`), or `sqlite3`'s legacy mode. Recommendation: autocommit with explicit blocks, and the `autocommit` attribute of `sqlite3` 3.12 for code that expects PEP 249. **Decided on 2026-12-01 (the owner): SQLite's autocommit outside explicit `with conn.transaction():` blocks.**
2. **abi3 or one wheel per Python version.** Decided on 2026-12-01 (the owner): abi3, as recommended, unless the end-to-end study finds the stable ABI costs more than 10 percent on rows. **Measured on 2026-12-02: abi3 stays.** A wheel built for CPython 3.14 alone (the `abi3-py311` feature of PyO3 removed, nothing else changed) against the abi3 wheel, clean builds of the same tree each with its own target directory, ten pairs run as abi3, cp314, cp314, abi3 on cores 12 to 15, in-memory, untimed:

| measure | abi3 (median of 10 pairs) | cp314 | cp314 / abi3 per pair, median [min, max] | A/A of abi3 and of cp314, median |
|---|---:|---:|---|---|
| trivial call, µs | 0.87 | 0.93 | 1.060 [1.021, 1.103] | 1.010, 1.003 |
| key lookup, µs | 2.16 | 2.21 | 1.017 [0.941, 1.039] | 1.011, 0.995 |
| rows as tuples, ns per value | 100.21 | 98.49 | 0.984 [0.953, 1.000] | 1.002, 0.992 |
| node values, ns per row | 1233.49 | 1287.39 | 1.041 [1.018, 1.063] | 1.007, 1.001 |

   The version-specific build is not more than 10 percent faster on rows (1.6 percent faster, within the spread) and is 1 to 6 percent slower on the calls and the nodes, so the condition for leaving abi3 is not met. The one exception is Python 3.14t, which has no stable ABI: its wheel is a separate `cp314t` build (see the status of the plan).
3. **Lowest Python.** Decided on 2026-12-01 (the owner): 3.11, not the 3.12 recommended here. CPython 3.11 gets security fixes until October 2027, and HumemDB embeds DuckDB through Rust, not through the `duckdb` Python package, so DuckDB's own 3.12 floor does not bind it. The wheels are one abi3 wheel per platform for 3.11 and later (`abi3-py311`), and CI tests 3.11 and the newest release. 3.10 stays out: it reached end of life in October 2026. The recommendation as it was: 3.12 (DuckDB's abi3 floor), with 3.11 only if a user asks.
4. **A Neo4j-shaped shim** Decided on 2026-12-01 (the owner): as recommended, the accessors in the core package and a separate shim only later. (`execute_query`, `session().run`, `neo4j.Record`). Recommendation: the result accessors above in the core package for the first release, and a separate shim later only if a framework is to run unchanged.
5. **Async.** Recommendation: none in the first release; later a worker thread per connection (`aiosqlite`, `apsw`, `pyturso`), not a Tokio runtime.
6. **Time precision.** Python's `datetime` keeps microseconds. Recommendation: microseconds, and a value with more digits is refused with the fix rather than rounded.

## Sources and flags

Facts collected by [`sources.py`](experiments/python-binding/sources.py) from GitHub, PyPI, pypistats.org, and crates.io, with the [flag rules](credibility.md#flag-rules) of the credibility note. The grade is mechanical: `duckdb` is `caution` because its repository was split from the engine in 2025 and most commits since are by one person, and `apsw` because one person wrote almost all of it; neither says the code is weak.

<!-- table:flags -->
Fetched 2026-11-30 15:34 UTC, flags as of 2026-12-01.

| project | repository | last release | licence | downloads a month | flags | grade |
|---|---|---|---|---:|---|---|
| `sqlite3` | [python/cpython](https://github.com/python/cpython) | 2026-11-10 | PSF-2.0 | stdlib | none | no flag |
| `apsw` | [rogerbinns/apsw](https://github.com/rogerbinns/apsw) | 2026-10-19 | any-OSI | 2,615,951 | `one-person` | caution |
| `aiosqlite` | [omnilib/aiosqlite](https://github.com/omnilib/aiosqlite) | 2025-12-23 | MIT | 76,823,454 | `quiet` | caution |
| `duckdb` | [duckdb/duckdb-python](https://github.com/duckdb/duckdb-python) | 2026-11-20 | MIT | 89,895,675 | `one-person` | caution |
| `ladybug` | [LadybugDB/ladybug-python](https://github.com/LadybugDB/ladybug-python) | 2026-11-29 | MIT | 479,433 | `young` | caution |
| `kuzu` | [kuzudb/kuzu](https://github.com/kuzudb/kuzu) | 2025-10-10 | MIT | 482,964 | `archived`, `dormant`, `old-release` | weak |
| `neo4j` | [neo4j/neo4j-python-driver](https://github.com/neo4j/neo4j-python-driver) | 2026-10-15 | Apache-2.0 AND Python-2.0 | 14,940,990 | none | no flag |
| `neo4j-rust-ext` | [neo4j/neo4j-python-driver-rust-ext](https://github.com/neo4j/neo4j-python-driver-rust-ext) | 2026-10-15 | Apache-2.0 AND MIT | 416,001 | `one-person` | caution |
| `polars` | [pola-rs/polars](https://github.com/pola-rs/polars) | 2026-11-24 | MIT | 70,794,586 | none | no flag |
| `lancedb` | [lancedb/lancedb](https://github.com/lancedb/lancedb) | 2026-11-30 | Apache-2.0 | 5,961,119 | none | no flag |
| `pydantic-core` | [pydantic/pydantic](https://github.com/pydantic/pydantic) | 2026-11-19 | MIT | 1,158,569,994 | none | no flag |
| `pyturso` | [tursodatabase/turso](https://github.com/tursodatabase/turso) | 2026-11-20 | MIT | 37,380 | none | no flag |
| `grafeo` | [GrafeoDB/grafeo](https://github.com/GrafeoDB/grafeo) | 2026-11-15 | Apache-2.0 | 15,893 | `young`, `one-person` | caution |
| `velr` | [velr-ai/velr](https://github.com/velr-ai/velr) | 2026-11-26 | MIT; the runtime under its own binary licence | 5,764 | `young`, `one-person` | caution |
| `relate-db` | [relatedb/relate](https://github.com/relatedb/relate) | 2026-11-27 | Apache-2.0 | 18,224 | `young` | caution |
| `pyoxigraph` | [oxigraph/oxigraph](https://github.com/oxigraph/oxigraph) | 2026-10-22 | Apache-2.0 | 1,239,315 | `one-person` | caution |
| `falkordblite` | [FalkorDB/falkordblite](https://github.com/FalkorDB/falkordblite) | 2026-11-29 | BSD-3-Clause; the server RSALv2, SSPLv1, or AGPLv3 | 182,645 | none | no flag |
| `graphqlite` | [colliery-io/graphqlite](https://github.com/colliery-io/graphqlite) | 2026-11-10 | MIT | 7,231 | `young`, `one-person` | caution |
| `surrealdb` (the client package) | [surrealdb/surrealdb.py](https://github.com/surrealdb/surrealdb.py) | 2026-11-04 | Apache-2.0 | 154,638 | none | no flag |
| redb (crate) | [cberner/redb](https://github.com/cberner/redb) | 2026-11-18 | Apache-2.0 | 7,461,696 (crate, 90 days) | `one-person` | caution |
| `pycozo` | [cozodb/cozo](https://github.com/cozodb/cozo) | 2023-12-11 | MPL-2.0 | 7,570 | `dormant`, `old-release`, `one-person` | weak |
| PyO3 (crate) | [PyO3/pyo3](https://github.com/PyO3/pyo3) | 2026-10-14 | Apache-2.0 | 78,374,602 (crate, 90 days) | none | no flag |
| `maturin` | [PyO3/maturin](https://github.com/PyO3/maturin) | 2026-10-29 | Apache-2.0 | 20,695,986 | none | no flag |
| pyo3-async-runtimes (crate) | [PyO3/pyo3-async-runtimes](https://github.com/PyO3/pyo3-async-runtimes) | 2026-10-15 | NOASSERTION | 9,121,317 (crate, 90 days) | none | no flag |
| pyo3-stub-gen (crate) | [Jij-Inc/pyo3-stub-gen](https://github.com/Jij-Inc/pyo3-stub-gen) | 2026-11-20 | Apache-2.0 | 2,379,919 (crate, 90 days) | none | no flag |
| `arro3-core`, pyo3-arrow | [kylebarron/arro3](https://github.com/kylebarron/arro3) | 2026-11-04 | Apache-2.0 | 8,474,999 | `one-person` | caution |
| `arcadedb` | [ArcadeData/arcadedb-python](https://github.com/ArcadeData/arcadedb-python) | 2026-11-16 | Apache-2.0 | 10,090 | `young`, `one-person` | caution |
<!-- /table:flags -->

Wheels of the latest release on PyPI (the Linux x86-64 size is the manylinux wheel, or the pure-Python wheel; `polars` keeps its native code in `polars-runtime-*` packages, and `surrealdb` is the client, not the embedded package).

<!-- table:packaging -->
| package | version, date | wheels | abi3 | free-threaded | musllinux | macOS arm64, x86_64 | Windows | Linux x86-64 wheel, MB |
|---|---|---:|---|---|---|---|---|---:|
| `apsw` | 3.54.1.0, 2026-10-19 | 94 | no | yes | yes | yes, yes | yes | 3.7 |
| `aiosqlite` | 0.22.1, 2025-12-23 | 1 | pure Python | pure Python | pure Python | pure Python | pure Python | 0.0 |
| `duckdb` | 2.0.1, 2026-11-20 | 14 | yes | no | no | yes, yes | yes | 24.9 |
| `ladybug` | 0.23.1, 2026-11-29 | 39 | no | no | yes | yes, yes | yes | 10.4 |
| `kuzu` | 0.11.3, 2025-10-10 | 37 | no | yes | no | yes, yes | yes | 7.6 |
| `neo4j` | 6.4.1, 2026-10-15 | 1 | pure Python | pure Python | pure Python | pure Python | pure Python | 0.4 |
| `neo4j-rust-ext` | 6.4.1.0, 2026-10-15 | 54 | no | no | yes | yes, yes | yes | 0.3 |
| `polars` | 2.2.0, 2026-11-24 | 1 | pure Python | pure Python | pure Python | pure Python | pure Python | 1.0 |
| `lancedb` | 0.42.0, 2026-11-30 | 4 | yes | no | no | yes, yes | yes | 89.7 |
| `pydantic-core` | 2.50.5, 2026-11-19 | 139 | no | yes | yes | yes, yes | yes | 2.3 |
| `pyturso` | 0.8.4, 2026-11-20 | 4 | yes | no | no | yes, yes | no | 28.1 |
| `grafeo` | 0.6.3, 2026-11-15 | 8 | yes | no | yes | yes, yes | yes | 8.9 |
| `velr` | 0.2.67, 2026-11-26 | 15 | no | no | no | yes, yes | yes | 14.1 |
| `relate-db` | 1.4.0, 2026-11-27 | 5 | yes | no | no | yes, yes | yes | 10.8 |
| `pyoxigraph` | 0.5.13, 2026-10-22 | 32 | yes | yes | yes | yes, yes | yes | 8.2 |
| `falkordblite` | 0.13.0, 2026-11-29 | 12 | no | no | no | yes, yes | no | 39.4 |
| `graphqlite` | 1.0.0, 2026-11-10 | 4 | no | no | no | yes, yes | yes | 0.5 |
| `surrealdb` (the client package) | 3.0.0, 2026-11-04 | 1 | pure Python | pure Python | pure Python | pure Python | pure Python | 0.3 |
| `pycozo` | 0.7.6, 2023-12-11 | 1 | pure Python | pure Python | pure Python | pure Python | pure Python | 0.0 |
| `maturin` | 1.16.0, 2026-10-29 | 13 | no | no | yes | yes, yes | yes | 10.8 |
| `arro3-core`, pyo3-arrow | 0.9.1, 2026-10-12 | 56 | yes | yes | yes | yes, yes | yes | 3.1 |
| `arcadedb` | 26.11.1.post4, 2026-11-16 | 4 | no | no | no | yes, yes | yes | 66.0 |
<!-- /table:packaging -->

Stubs, checked in the installed packages of the run: `.pyi` and `py.typed` in `apsw`, `duckdb`, and `polars`; `py.typed` only in `ladybug`, `pyturso`, and `grafeo`; neither in `falkordblite`.

**Recommendations that rest on a flagged source.** The lock rule of recommendation 3 takes its form from Grafeo (`caution`: young, one person), checked against Polars and DuckDB (no flag and `caution`). Velr, the closest analogue, is `caution` and its Python source is not public, so nothing here depends on it. The probe's Arrow path depends on `pyo3-arrow` (`caution`: one person), which a binding could replace with arrow-rs's own FFI.

## Not found and not checked

- A measured cost for DuckDB's replacement-scan frame walk, or for ctypes per value.
- Neo4j's `py.typed` file (only its classifier was seen), whether Grafeo declares free-threading support (it ships no free-threaded wheel), and the Python source of Velr.
- Complaints that the Neo4j driver's graph objects are heavy: none found.
- The probe ran on CPython 3.14 with the interpreter lock; free-threaded 3.14t and threads were not measured.

## Run it

```bash
cd docs/research/experiments/python-binding
./build.sh ~/build-scratch/pybind/wheels        # the probe, twice (needs cargo and uv)
./run.sh ~/build-scratch/pybind/wheels          # every arm, results/<arm>.json
BENCH_OUT=$PWD/results/repeat-2 ./run.sh ~/build-scratch/pybind/wheels sqlite3 apsw probe probe-abi3
uv run --no-project python -I sources.py        # results/sources.json
uv run --no-project python -I report.py         # the tables of this note (--check to compare)
```
