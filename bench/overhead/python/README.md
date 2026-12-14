# File-backed audit of the Python binding against plain `sqlite3`

Part of #96 (it does not close it: the Cypher-to-SQL measures of #96 stay with `bench/overhead` and `docs/research/cypher-overhead.md`). This folder answers a wider question: what does a user or an agent pay for each public call of the 0.3.0 wheel on a file, next to the same statement through the standard library `sqlite3` on the same kind of file (WAL, `synchronous=NORMAL`, one connection, same schema and rows). It extends `crates/humemdb-python/bench/bench.py` (in memory, per-call steps) to files, bulk writes, Cypher writes, search indexes, and one writer beside readers.

## Run it

```
uv run --no-project -p 3.14 --with <wheel> --with numpy --with sqlite-vec --with pyarrow python -I audit.py --out results/audit-NAME --scale full
uv run python report.py results/audit-NAME [--over 1.25] [--defaults]
```

`--scale smoke` runs every operation at a few hundred rows (about a minute). The arms alternate in blocks (per-call operations) or per repetition (bulk operations), the setup of a bulk operation is outside the clock, and every result line holds the median and the 95th percentile of the repetitions or calls. `schema_scan.py`, `vector_cache.py` and `explain_writes.py` are the small experiments behind the issues named below.

## Setup of the committed run

HumemDB 0.3.0 built from `fdecb92` (release wheel, the tag of 0.3.0), SQLite 3.54.1 inside it; baseline stdlib `sqlite3` of uv's CPython 3.14.5, SQLite 3.50.4 (a different SQLite build is part of what every ratio contains); sqlite-vec for vectors. Laptop, `nice -n 19`, 6 GB cap, turbo state as found, other work idle but not quiet-isolated: read ratios, not microseconds. Run 1 holds every operation; run 2 repeated the Cypher write and vector operations after a harness fix and replaces the vector lines of run 1 (`run1.log`, `run2.log`). The page checksum of HumemDB files has no counterpart in the baseline file.

## Operations at 1.25 or more times the baseline

| op | size | HumemDB median | p95 | sqlite3 median | p95 | ratio |
|---|---|---|---|---|---|---|
| reopen_file | 100,000 | 686.3 µs | 1.07 ms | 431.2 µs | 574.3 µs | 1.59 |
| reopen_file | 1,000,000 | 724.7 µs | 768.2 µs | 445.2 µs | 560.5 µs | 1.63 |
| insert_executemany | 1,000 | 1.24 ms | 1.28 ms | 886.0 µs | 911.6 µs | 1.40 |
| insert_executemany | 100,000 | 106.65 ms | 107.39 ms | 61.54 ms | 83.37 ms | 1.73 |
| insert_executemany | 1,000,000 | 990.02 ms | 1.24 s | 690.92 ms | 956.41 ms | 1.43 |
| alter_table | 100,000 | 481.7 µs | 789.0 µs | 373.9 µs | 1.60 ms | 1.29 |
| cypher_create_node_autocommit | 1,000 | 40.6 µs | 46.6 µs | 8.6 µs | 11.8 µs | 4.73 |
| cypher_merge_existing_autocommit | 1,000 | 126.0 µs | 151.4 µs | 10.1 µs | 15.3 µs | 12.53 |
| cypher_traverse_2hop_count | 1,000 | 28.4 µs | 41.4 µs | 11.1 µs | 17.5 µs | 2.55 |
| cypher_traverse_2hop_count | 100,000 | 32.0 µs | 34.8 µs | 18.9 µs | 22.9 µs | 1.69 |
| cypher_create_node_in_txn | 1,000 | 25.2 µs | 28.9 µs | 1.2 µs | 1.5 µs | 20.93 |
| cypher_match_set_autocommit | 100,000 | 90.5 µs | 166.0 µs | 12.3 µs | 23.6 µs | 7.39 |
| cypher_delete_node_autocommit | 100,000 | 368.1 µs | 438.9 µs | 7.8 µs | 11.8 µs | 47.38 |
| cypher_novel_text_each_call | 100,000 | 113.2 µs | 144.7 µs | 8.2 µs | 12.8 µs | 13.80 |
| cypher_unwind_create_10k | 10,000 | 137.19 ms | 139.08 ms | 7.54 ms | 7.72 ms | 18.20 |
| cypher_merge_text_key | 1,000 | 199.5 µs | 225.6 µs | 8.8 µs | 12.0 µs | 22.57 |
| cypher_set_text_key | 1,000 | 80.7 µs | 87.1 µs | 4.2 µs | 4.7 µs | 19.35 |
| cypher_merge_text_key | 100,000 | 214.8 µs | 231.1 µs | 16.3 µs | 21.4 µs | 13.21 |
| cypher_set_text_key | 100,000 | 91.8 µs | 161.6 µs | 7.0 µs | 8.3 µs | 13.03 |
| cypher_set_schema_tables | 10 | 111.7 µs | 122.7 µs | 8.2 µs | 11.7 µs | 13.69 |
| cypher_create_schema_tables | 10 | 47.0 µs | 52.3 µs | 8.1 µs | 11.1 µs | 5.80 |
| cypher_set_schema_tables | 100 | 330.3 µs | 515.4 µs | 8.1 µs | 11.3 µs | 40.79 |
| cypher_create_schema_tables | 100 | 95.5 µs | 156.1 µs | 12.3 µs | 15.8 µs | 7.74 |
| cypher_set_schema_tables | 1,000 | 2.98 ms | 3.10 ms | 7.4 µs | 8.4 µs | 403.60 |
| cypher_create_schema_tables | 1,000 | 9.56 ms | 10.07 ms | 7.0 µs | 8.8 µs | 1360.01 |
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

Every other operation is below 1.25 (the full table is `results/audit-20261215/table-all.md`): connect to a new file, strict and relaxed autocommit writes (relaxed 13 µs against 12 µs per INSERT, strict 7.7 ms against 7.7 ms), the transaction loop, point and range reads (HumemDB is about 3 times faster on `fetchall` of 100k and 1M rows and 1.6 to 2 times on group-by, which this harness cannot split into the SQLite build and the binding), Arrow export, DDL, full-text build, query and indexed insert, and indexed vector insert. Ratios under 1 are not claims that HumemDB is faster: the two SQLite builds differ.

The concurrency lines are throughput of threads in one Python process (the sqlite3 arm opens one connection per thread and waits on the lock with its own busy handler), so they show that HumemDB's reader pool and writer do not collapse under the GIL, not a database-level comparison.

## Findings

| finding | measured | issue |
|---|---|---|
| A Cypher write costs 5 to 50 times the same write in SQL: CREATE 41 µs against 9 µs, MATCH+SET 90 µs against 12 µs, MERGE 126 µs against 10 µs, DELETE 368 µs against 8 µs; `UNWIND` of 10k rows 137 ms against 7.5 ms. A DELETE compiles to 16 SQL steps, a SET to 10 | table above | ISSUES |
| A Cypher write pays for every table in the file: SET takes 330 µs with 100 other tables and 3 ms with 1,000, CREATE 9.6 ms with 1,000 | table above, `schema_scan.py` | ISSUES |
| Vector search over a table larger than the 32 MiB page cache is 2.1 times slower than with the cache raised, and 11.6 times slower than a NumPy matrix product (12.2 ms) | `results/audit-20261215/vector_cache.txt` | ISSUES |
| `executemany` of 100k rows takes 1.4 to 1.7 times the sqlite3 time | table above | ISSUES |

Not issues: compile of a new Cypher text takes 113 µs (rule R1 of #96 allows 1 ms); a `MERGE` or `SET` on a text key does not grow with the table (22 times at 1k rows, 13 times at 100k rows); reopening a file costs 0.3 ms more than sqlite3's (about 0.7 ms in all); two-hop traversal is 1.7 times the hand-written SQL at 32 µs (#115 and #96 carry the plan differences).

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
| compiled Cypher programs kept | 256 (`cache_entries`) | the cache of Python's `sqlite3` is 128 statements ([docs](https://docs.python.org/3/library/sqlite3.html)); a cache miss costs 113 µs |
| prepared statements kept | 128 | same as Python's `sqlite3` |
| page cache | 32 MiB per connection | PocketBase -32000 (about 32 MB), Rails 2000 pages (about 8 MiB); too small for vectors, see the issue |
| `mmap_size` | 0 | Rails 128 MiB; kept off because of the checksum VFS (`docs/research/concurrency-and-durability.md`) |
| in-memory page cache | 128 MiB | an in-memory database copies pages into the cache (#161) |
| full-text tokenizer | `unicode61` (`standard`), `trigram` for `cjk` | the SQLite default of FTS5 is `unicode61` ([FTS5](https://sqlite.org/fts5.html#unicode61_tokenizer)); no stemmer, no stop words, as Neo4j's `standard-no-stop-words` |
| vector index | `flat` (exact scan), cosine or L2 | no approximate index, so a query reads every vector; sqlite-vec is the same (brute force, [sqlite-vec](https://github.com/asg017/sqlite-vec)); 100k vectors of 384 floats: 142 ms |
| batch size of `executemany` | one transaction for all rows | as sqlite3 with an explicit transaction |
