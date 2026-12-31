# File-backed audit of the Python binding against plain `sqlite3`

Part of #96 (it does not close it: the Cypher-to-SQL measures of #96 stay with `bench/overhead` and `docs/research/cypher-overhead.md`). This folder answers a wider question: what does a user or an agent pay for each public call of the 0.3.0 wheel on a file, next to the same statement through the standard library `sqlite3` on the same kind of file (WAL, `synchronous=NORMAL`, one connection, same schema and rows). It extends `crates/humemdb-python/bench/bench.py` (in memory, per-call steps) to files, bulk writes, Cypher writes, search indexes, and one writer beside readers.

## Run it

```
uv run --no-project -p 3.14 --with <wheel> --with numpy --with sqlite-vec --with pyarrow python -I audit.py --out results/audit-NAME --scale full
uv run python report.py results/audit-NAME [--over 1.25] [--defaults]
```

`--scale smoke` runs the selected operations at a few hundred rows (about a minute); CI runs it for errors and answers only, no time is read. Every result line needs a check that both sides gave the same answer (the rows a read returned, or the rows the writes left), and a difference ends the run. The arms alternate in blocks (per-call operations) or per repetition (bulk operations), the setup of a bulk operation is outside the clock, and every result line holds the median and the 95th percentile of the repetitions or calls. `schema_scan.py`, `vector_cache.py` and `explain_writes.py` are the small experiments behind the issues named below.

## Cypher point reads

Use `--only point` to compare distinct literal queries with one parameterized query on the same keys and columns. A third case runs the literal SQL from `explain` through both SQL APIs. Both connections read every key with a bound parameter before the first sample. Input text, plan extraction, and checks of every key are outside the clock. These are separate calls with different execution paths. Subtracting their timings cannot isolate compiler time.

To time compilation alone, run the [compiler example](../../../crates/humemdb-cypher/examples/compile_point.rs) from the repository root. It uses one node table with scalar properties. This exercises column checks during planning without a vector index. It builds the mapping and query strings once, warms up on the literal statements, then times each call to `compile` in ten passes. The JSON contains the statements and per-call nanoseconds in input order. Check the SQL against SQLite outside the timed process.

```sh
cargo run --locked --release -p humemdb-cypher --example compile_point > point.json
uv run --no-project python bench/overhead/python/check_compile_point.py < point.json
```

Append `-- --check` to the Cargo command before redirection to emit SQL without timings. The example excludes Python, schema discovery, and SQL execution. Its executable can differ from a Python wheel in code layout and optimization.

## Indexed date lookups

Use `--only dates` to compare a date parameter directly with `date(e.at)` and through a Cypher `WITH` alias. One event matches at each table size. The SQLite baseline uses a half-open range over the same timestamp index. Both paths fetch all matching IDs. The audit checks the answer before timing and excludes index creation. The [CI test](../../../crates/humemdb/tests/date_range_work.rs) checks that SQLite work stays bounded as rows are added outside the selected day.

## MCP forwarding

Use `--only mcp` to time a point read through the installed `humemdb mcp` process and a loopback server. Use `--only http,mcp` to include the direct Python HTTP client in the same audit. Both use the same primary keys in separate 1,000-row tables. No model or external service is involved.

`mcp_stdio_point` includes JSON encoding, both pipes, the forwarder’s HTTP request, server execution, decoding, and checking the reply ID and row. Process startup, MCP initialization, and warm-up are outside the samples. The HTTP and MCP clients use different request formats. Their difference measures the two complete paths.

## HTTP round trips (#1167)

Use a wheel with the server and Python client (0.9.0 or later).

```
uv run --no-project -p 3.14 --with <wheel> python -I audit.py --out results/http-NAME --scale smoke --only http
```

The opt-in group starts `humemdb.testing.server` on loopback. The server start, connection validation, and loading 1,000 rows are outside the clock. Each action warms the same connection before timing 200 calls at smoke scale or 2,000 at full scale. CI checks the three actions and their answers at smoke scale.

- `http_point` reads an ID by primary key.
- `http_blob_length` sends a 3,072-byte blob with each lookup and reads the ID and the length of the argument.
- `http_batch16` reads 16 IDs in one atomic batch. One sample covers the whole batch, including fetching its answers.

The embedded `sqlite3` side executes the same statements, wrapping the 16 lookups in one transaction. Its ratio includes the cost of the network round trip and gives context only. For HTTP changes, compare the two wheels directly with the [kit](kit/README.md).

## LangChain document lookup (#1167)

From the repository root, set `wheel` to the local wheel and run this optional check with tracing disabled.

```bash
uv run --no-project --python 3.11 --with "$wheel" --with langchain-core==1.9.7 \
  python bench/overhead/python/langchain_lookup.py --smoke
```

The check compares `get_by_ids` with the same SQL read on the adapter's in-memory database. Each lookup uses a fresh transaction. The adapter also locks, handles IDs, decodes JSON, and constructs a document. Both paths verify the ID, text, and metadata after each call. The fixed embedding is created only during setup. No model or network call is needed.

For a Linux benchmark run with `HUMEMOPS_RUN_SAMPLES`, replace `--smoke` with `--measure`. Save stdout for three independent runs on the same host with the wheel hash, dependency versions, and overlap. After 100 warm calls per path, each process measures 1,000 lookups per window in SQL, LangChain, LangChain, SQL order. For each path, average its two medians and its two p95s separately, then report the median and range across runs. CPU time and peak RSS cover the whole process. For a change, run base, candidate, candidate, base within each repeat and compare paired means per wheel. Discard incomplete comparisons.

## The speed test of every common action (#945)

The operations of `audit.py` cover every data model; [`kit/`](kit/README.md) runs them on a bench host and `kit/summary.py` prints one table sorted by ratio, with the actions above 3 times plain SQLite marked. The same script reads a local run: `uv run python kit/summary.py results/audit-NAME`.

| model | single | bulk | operations (`--only`) |
|---|---|---|---|
| table | insert, read by key, update, delete, grouped read | insert, update, delete | `writes`, `reads`, `table` |
| document | insert, filter on an indexed field, change one field | insert, change one field | `document` |
| graph | add a node, add a relationship (`CREATE`, `MERGE`), add a node with its relationship, one hop, two hops, delete with relationships | add nodes, add relationships, add nodes with their relationships, delete with relationships | `cypher`, `cypher2`, `graph`, `relate` |
| vector | insert with the index kept, nearest 10, nearest 10 with a filter | insert with the index kept | `vec`, `vector` |
| text search | insert with the index kept, one word, two words, a phrase | insert with the index kept | `fts`, `text` |
| key-value | put, get, scan of a prefix | put | `kv` |
| time series | append, a time window, an average per hour | append | `timeseries` |
| files | | `import_file` into a table, documents, nodes, relationships, key-value, time series, a full-text indexed table, a vector indexed table | `import` |

The plain side is the standard library `sqlite3` (vectors: sqlite-vec). The filtered search, the bulk vector insert, and the vector import compare with hand-written SQL on the SQLite inside HumemDB, over a table without a vector index. The runs below compared them with an index of SQLite's `vec1`, which HumemDB had until 0.7.

## Setup of the committed run

HumemDB 0.3.0 built from `fdecb92` (release wheel, the tag of 0.3.0), SQLite 3.54.1 inside it; baseline stdlib `sqlite3` of uv's CPython 3.14.5, SQLite 3.50.4 (a different SQLite build is part of what every ratio contains); sqlite-vec for vectors. Laptop, `nice -n 19`, 6 GB cap, turbo state as found, other work idle but not quiet-isolated: read ratios, not microseconds. Run 1 holds every operation; run 2 repeated the Cypher write and vector operations after a harness fix and replaces the vector lines of run 1 (`run1.log`, `run2.log`). Run 3 (`results/audit-20261215-r2/`, `run3.log`, same wheel and host, after the review fixes of this PR: the unfiltered Cypher reads before any CREATE, the two-hop SQL without a repeated relationship, disjoint DELETE ids, one new query text per call, the reset of the UNWIND case outside the clock, the full-text arms both limited to the ten best hits) repeated the operations `cypher`, `cypher2` and `fts` and replaces their lines; `report.py` merges the directories (a later line of the same op and size wins) and every table and figure here comes from that merge. The files of run 1 and 2 stay as they were. The page checksum of HumemDB files has no counterpart in the baseline file.

## Operations at 1.25 or more times the baseline

| op | size | HumemDB median | p95 | sqlite3 median | p95 | ratio |
|---|---|---|---|---|---|---|
| reopen_file | 100,000 | 686.3 µs | 1.07 ms | 431.2 µs | 574.3 µs | 1.59 |
| reopen_file | 1,000,000 | 724.7 µs | 768.2 µs | 445.2 µs | 560.5 µs | 1.63 |
| insert_executemany | 1,000 | 1.24 ms | 1.28 ms | 886.0 µs | 911.6 µs | 1.40 |
| insert_executemany | 100,000 | 106.65 ms | 107.39 ms | 61.54 ms | 83.37 ms | 1.73 |
| insert_executemany | 1,000,000 | 990.02 ms | 1.24 s | 690.92 ms | 956.41 ms | 1.43 |
| alter_table | 100,000 | 481.7 µs | 789.0 µs | 373.9 µs | 1.60 ms | 1.29 |
| cypher_create_node_autocommit | 1,000 | 38.8 µs | 43.7 µs | 7.6 µs | 9.0 µs | 5.12 |
| cypher_merge_existing_autocommit | 1,000 | 115.5 µs | 125.6 µs | 9.2 µs | 13.5 µs | 12.53 |
| cypher_return_nodes | 100,000 | 110.56 ms | 123.70 ms | 58.05 ms | 58.91 ms | 1.90 |
| cypher_traverse_2hop_count | 1,000 | 27.8 µs | 29.5 µs | 10.6 µs | 11.8 µs | 2.61 |
| cypher_traverse_2hop_count | 100,000 | 31.8 µs | 34.5 µs | 18.0 µs | 22.4 µs | 1.76 |
| cypher_create_node_in_txn | 1,000 | 25.3 µs | 27.9 µs | 1.2 µs | 1.5 µs | 20.82 |
| cypher_match_set_autocommit | 100,000 | 85.6 µs | 94.5 µs | 9.1 µs | 14.6 µs | 9.45 |
| cypher_delete_node_autocommit | 100,000 | 365.8 µs | 429.1 µs | 7.2 µs | 8.2 µs | 50.49 |
| cypher_novel_text_each_call | 100,000 | 111.5 µs | 119.8 µs | 8.3 µs | 9.5 µs | 13.51 |
| cypher_unwind_create_10k | 10,000 | 133.60 ms | 134.84 ms | 6.53 ms | 6.84 ms | 20.47 |
| cypher_merge_text_key | 1,000 | 122.4 µs | 133.0 µs | 8.6 µs | 11.6 µs | 14.31 |
| cypher_set_text_key | 1,000 | 79.3 µs | 83.9 µs | 4.1 µs | 4.5 µs | 19.29 |
| cypher_merge_text_key | 100,000 | 128.8 µs | 146.8 µs | 10.8 µs | 14.2 µs | 11.88 |
| cypher_set_text_key | 100,000 | 87.5 µs | 114.6 µs | 7.1 µs | 8.2 µs | 12.36 |
| cypher_set_schema_tables | 10 | 112.9 µs | 126.6 µs | 8.1 µs | 10.8 µs | 13.99 |
| cypher_create_schema_tables | 10 | 46.5 µs | 52.8 µs | 7.8 µs | 10.6 µs | 5.98 |
| cypher_set_schema_tables | 100 | 307.0 µs | 330.7 µs | 8.2 µs | 10.9 µs | 37.27 |
| cypher_create_schema_tables | 100 | 93.6 µs | 104.0 µs | 7.8 µs | 11.1 µs | 11.97 |
| cypher_set_schema_tables | 1,000 | 2.93 ms | 3.01 ms | 7.5 µs | 8.4 µs | 391.03 |
| cypher_create_schema_tables | 1,000 | 9.46 ms | 9.85 ms | 7.1 µs | 8.0 µs | 1323.05 |
| vector_build_index | 1,000 | 35.69 ms | 38.51 ms | 10.99 ms | 19.53 ms | 3.25 |
| vector_build_index | 20,000 | 460.38 ms | 468.67 ms | 319.76 ms | 337.56 ms | 1.44 |
| vector_search_top10 | 100,000 | 142.00 ms | 166.37 ms | 84.28 ms | 85.29 ms | 1.68 |
| vector_search_top10_numpy_query | 100,000 | 134.20 ms | 166.43 ms | 88.97 ms | 92.54 ms | 1.51 |

| case | HumemDB reads/s | HumemDB writes/s | sqlite3 reads/s | sqlite3 writes/s |
|---|---|---|---|---|
| concurrent_4readers | 120723 | 0 | 35175 | 0 |
| concurrent_4readers_1writer | 104447 | 13082 | 31286 | 1340 |
| concurrent_8readers | 112220 | 0 | 21623 | 0 |
| concurrent_8readers_1writer | 101443 | 8182 | 21637 | 351 |

Every other operation is below 1.25 (the full table is `results/audit-20261215-r2/table-all.md`): connect to a new file, strict and relaxed autocommit writes (relaxed 13 µs against 12 µs per INSERT, strict 7.7 ms against 7.7 ms), the transaction loop, point and range reads (HumemDB is about 3 times faster on `fetchall` of 100k and 1M rows and 1.6 to 2 times on group-by, which this harness cannot split into the SQLite build and the binding), Arrow export, DDL, full-text build, query and indexed insert, and indexed vector insert. Ratios under 1 are not claims that HumemDB is faster: the two SQLite builds differ.

The concurrency lines are throughput of threads in one Python process (the sqlite3 arm opens one connection per thread and waits on the lock with its own busy handler), so they show that HumemDB's reader pool and writer do not collapse under the GIL, not a database-level comparison.

## Findings

| finding | measured | issue |
|---|---|---|
| A Cypher write costs 5 to 50 times the same write in SQL: CREATE 39 µs against 8 µs, MATCH+SET 86 µs against 9 µs, MERGE 116 µs against 9 µs, DELETE 366 µs against 7 µs; `UNWIND` of 10k rows 133.6 ms against 6.5 ms. A DELETE compiles to 16 SQL steps, a SET to 10 | table above | #575 |
| A Cypher write pays for every table in the file: SET takes 307 µs with 100 other tables and 2.9 ms with 1,000, CREATE 9.5 ms with 1,000 (every extra table has a foreign key to the written table; in memory, the same CREATE with 1,000 tables takes 10.38 ms with the foreign keys and 0.68 ms without) | table above, `schema_scan.py` | #577 |
| Vector search over a table larger than the 32 MiB page cache is 2.1 times slower than with the cache raised, and 11.6 times slower than a NumPy matrix product (12.2 ms) | `results/audit-20261215/vector_cache.txt` | #578 |
| `executemany` of 100k rows takes 1.4 to 1.7 times the sqlite3 time | table above | #579 |

Not issues: a whole call with a new Cypher text takes 112 µs (query construction, compile, run and `.single()`; the baseline with a new SQL text takes 8 µs), which is not a measured compile cost (rule R1 of #96 allows 1 ms for compile alone); a `MERGE` or `SET` on a text key does not grow with the table (MERGE 14 times at 1k rows and 12 times at 100k rows, SET 19 and 12 times); reopening a file costs 0.3 ms more than sqlite3's (about 0.7 ms in all); two-hop traversal is 1.8 times the hand-written SQL at 32 µs (#115 and #96 carry the plan differences).

Not measured: the DuckDB analytics path (#22 is not merged, nothing to call), `vector_distance` in SQL (#480 is a branch, not 0.3.0; the SQL forms are `vec1_cos_distance` ordering, measured as `vector_sql_scan_top10`), and one million vectors.

## Defaults

Values read from a file the 0.3.0 wheel created (`meta.json`). The reasons and the survey of Rails, PocketBase, Litestream, Android and Django are in `docs/research/concurrency-and-durability.md` ("Defaults of other SQLite users"); the 0.2.0 default of `synchronous=FULL` is the one that made single-row commits about 200 times slower than sqlite3's, and 0.3.0 matches the survey.

| setting | HumemDB (file) | SQLite default (stdlib sqlite3 3.50.4) |
|---|---|---|
| journal_mode | wal | delete |
| synchronous | 1 | 2 |
| cache_size | -32768 | -2000 |
| mmap_size | 0 | 0 |
| busy_timeout | 5000 | 5000 |
| wal_autocheckpoint | 1000 | 1000 |
| journal_size_limit | 67108864 |  |
| page_size | 4096 | 4096 |
| temp_store | 0 | 0 |
| foreign_keys | 1 | 0 |
| recursive_triggers | 1 |  |
| SQLite library | 3.54.1 | 3.50.4 |

| other default | value | comparison |
|---|---|---|
| readers beside the writer | 4 (`connect(readers=)`) | 4 and 8 threads give the same reads per second (104k and 101k with a writer), so the pool is not the limit; SQLite documents one writer and any number of WAL readers ([WAL](https://sqlite.org/wal.html)) |
| compiled Cypher programs kept | 256 (`cache_entries`) | the cache of Python's `sqlite3` is 128 statements ([docs](https://docs.python.org/3/library/sqlite3.html)); an uncached query takes 112 µs for the whole call (not a separate compile cost) |
| prepared statements kept | 128 | same as Python's `sqlite3` |
| page cache | 32 MiB per connection | PocketBase -32000 (about 32 MB), Rails 2000 pages (about 8 MiB); too small for vectors, see the issue |
| `mmap_size` | 0 | Rails 128 MiB; kept off because of the checksum VFS (`docs/research/concurrency-and-durability.md`) |
| in-memory page cache | 128 MiB | an in-memory database copies pages into the cache (#161) |
| full-text tokenizer | `porter unicode61` (`standard`), `trigram` for `cjk` | the default of `CREATE FULLTEXT INDEX` since #620 ([FTS5](https://sqlite.org/fts5.html#porter_tokenizer)); Porter stemming, no stop words (Neo4j's `standard-no-stop-words` does not stem) |
| vector index | `flat` (exact scan), cosine or L2 | no approximate index, so a query reads every vector; sqlite-vec is the same (brute force, [sqlite-vec](https://github.com/asg017/sqlite-vec)); 100k vectors of 384 floats: 142 ms |
| batch size of `executemany` | one transaction for all rows | as sqlite3 with an explicit transaction |
