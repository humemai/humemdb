# DuckDB in HumemDB: how to connect it and how to route to it

Research note, 2026-11-30, for [#22](https://github.com/humemai/humemdb/issues/22) and [#11](https://github.com/humemai/humemdb/issues/11), after [#10](https://github.com/humemai/humemdb/issues/10) and the [analytics note](analytics-path.md). It asks whether DuckDB, which was fast for SQL and Cypher analytics in the earlier Python HumemDB, should be connected the same way, and how a query would be sent to SQLite or to DuckDB.

<!-- timed-banner:begin -->
**Every recommendation in this note is provisional.** The answer below and sections 3 to 6 are from GitHub's shared runners. The timed study ran once, on 2026-12-01, on the laptop's compare lane `compare1` with DuckDB on 2 threads at TPC-H SF1, 5 repetitions ([section 9](#9-timed-run-of-2026-12-01-on-the-laptop)); it is valid by the rules written before it. The faster engine is the CI run's for every statement: the copy is 30.0 times faster than SQLite over 22 analytical statements (95% 29.5 to 30.3; CI 37.7) and 91 times slower over 8 lookups (CI 51), with 30 of 30 answers the same in every repetition. The attached file (3.1 times) and the Parquet snapshot (15.0) are both behind the copy. It says nothing about more than 2 threads, about SF10, or about the mini, and it does not decide whether the gain pays for the copy (the W2 condition): no limit for that was written before the run.
<!-- timed-banner:end -->

## The answer, provisional

1. **The earlier finding holds, on a copy instead of the attached file.** On a DuckDB copy, the 22 analytical statements (ten TPC-H SF1 queries, five agent-memory aggregates and scans, seven Cypher-shaped graph analytics) ran 37.7 times faster than SQLite (geometric mean), and the 8 lookups ran 51 times slower. All 30 answers were equal.
2. **If analytics is built, connect DuckDB through a copy fed by a change log** (the [analytics note](analytics-path.md)'s option C), caught up before each analytical query. Catching up took 3.5 to 5 ms (median) at the two write rates tested, and 509.72 ms for 100,000 changes on a 6-million-row table. The attached file, even from a separate process, was 8.8 times slower than the copy and slower than SQLite on 3 of the 22 analytical statements. A Parquet snapshot was close to the copy in speed but stale between refreshes, and one refresh took 11.2 s.
3. **Route by hard rules first, then automatically from SQLite's plan (decided 2026-12-15, #616: users never name an engine).** (Measured below: the caller's hint was one of the options compared.) Against the 30-statement oracle, the caller's hint agreed on 29, a rule on statement shape plus SQLite's plan on 28, a size estimate from SQLite's plan and statistics on 28 (with one 4.4 s mistake), and the March 2026 shape rule on 23. Learning from timings pays only when the trial on the other engine is stopped at the first engine's time. An LLM classifier cannot pay off here: a call takes 0.6 to 1 s, while the right engine answered every statement in 0.025 to 528 ms.
4. **No change to the product scope.** DuckDB stays out of the first release. The gains are for analytical statements, which the first product (Cypher reads on the caller's own SQLite connection) does not serve, and the copy costs a trigger on every write, a second file, and a replication subsystem inside the user's process.

| option | correct | analytical statements | lookups | freshness | verdict, provisional |
|---|---|---|---|---|---|
| A. attach the file in the same process | **no**: loses acknowledged commits ([analytics note](analytics-path.md)) | not measured again | not measured again | live | rejected |
| B. attach the file from a separate process | locks safe; one state per query only with one thread or an explicit transaction ([analytics note](analytics-path.md)) | 4.3x faster than SQLite, slower on 3 of 22 | 118x slower | live | not recommended |
| C. copy fed by a trigger change log | DuckDB never opens the file; each apply is one transaction; equal to SQLite after every run | 37.7x faster | 51x slower | caught up before the query (staleness p50 0 to 4.9 ms) | **recommended if analytics is built** |
| D. periodic Parquet snapshot | safe when written by a separate process or through the store's connection | 27.0x faster | 209x slower | stale up to one period; a refresh took 11.2 s | offline reports only |
| E. DuckDB pulls rows through HumemDB's own SQLite connection | safe: one SQLite, one read transaction | about B (B is its proxy, [section 3](#3-the-integration-options-measured)) | about B | live | not worth building for speed |

## 1. What the earlier HumemDB found (March 2026)

The Python HumemDB of March 2026 (branch `legacy/main`, last code commit [`e14358f`](https://github.com/humemai/humemdb/tree/e14358f)) had a SQLite engine and a DuckDB engine with automatic routing:

- **DuckDB read the live SQLite file through its `sqlite` extension** (`ATTACH ... (TYPE sqlite)` in `src/humemdb/engines.py`). There was no copy, so nothing had to be kept fresh. Writes and transactions went only to SQLite; a write sent to DuckDB was an error.
- **Routing was by statement shape** (`_has_broad_sql_analytical_shape` in `src/humemdb/db.py`, commits `f4589a1` and `f801ff1`): a read-only SQL statement with a window function, an `EXISTS`, or an aggregate together with grouping, `DISTINCT`, a join, a CTE, `ORDER BY` or `LIMIT` went to DuckDB. The features came from the parsed SQL; no row counts or statistics were used. Every Cypher read stayed on SQLite, because, in the code's words, the evidence was "not broad enough to harden automatic DuckDB routing".
- **Its benchmarks found a crossover by shape**: DuckDB on the attached file won grouped, window, CTE and `EXISTS` reads by large factors from small sizes on, and lost point reads and selective reads by orders of magnitude, with its lookup time growing with the table (the routing sweep in `scripts/benchmarks/results/routing_sweep_current/` and the pages under `docs/guide/benchmarks/`, at `e14358f`). Through the attached file, Cypher-shaped reads had a high floor and few crossed.

Today's evidence agrees with the shape of that finding and changes two things. The attach that the March runtime used is unsafe in the process that holds the database (the [analytics note](analytics-path.md)), and much of the "DuckDB loses lookups" gap came from scanning through the attach: on a DuckDB copy, a lookup by key took under 3 ms here (bounded paths from one node up to 71 ms), while the March runtime's attached lookups grew with the table. The March shape rule is scored against today's oracle in [section 4](#4-routing-measured) (row b1).

## 2. How others route and keep the copy fresh

Read on 2026-11-30 in each project's repository and documentation; nothing was installed or run. Repository figures are from the GitHub API on that day. **V**: verified in a primary source; **C**: the project's own claim; **I**: my inference.

| project | copy or scan | how the column side stays fresh | how a query is routed | maintained in 2026 | licence |
|---|---|---|---|---|---|
| [pg_duckdb](https://github.com/duckdb/pg_duckdb) | scan of Postgres tables | none needed: the scan runs under the caller's snapshot (V, [`postgres_table_reader.cpp`](https://github.com/duckdb/pg_duckdb/blob/main/src/scan/postgres_table_reader.cpp)) | a setting (`duckdb.force_execution`, off by default) or a DuckDB-only feature in the query (V, [settings](https://github.com/duckdb/pg_duckdb/blob/main/docs/settings.md)) | yes, 1.2.2 on 2026-11-23 | MIT |
| [pg_mooncake](https://github.com/Mooncake-Labs/pg_mooncake) 0.3 | copy (an Iceberg mirror) | logical replication into moonlink; a query waits for the session's own last commit; others see a change "about half a second later" (C, README) | per table: the user queries the mirror table | yes, 0.3 on 2026-11-29; **flag**: two main contributors, the core component moonlink is under the Business Source License, the first design was dropped with "nothing is migrated" | MIT, moonlink BSL 1.1 |
| [ParadeDB pg_analytics](https://github.com/paradedb/pg_analytics) | neither (DuckDB over lake files) | n/a | executor hook | **no: archived**, last release 2025-03-19; analytics moved into `pg_search` | PostgreSQL |
| [MotherDuck dual execution](https://www.cidrdb.org/cidr2024/papers/p46-atwal.pdf) (CIDR 2024) | no copy; one plan split between a local and a remote DuckDB | snapshots of shares, refreshed periodically (V, paper) | an optimizer rule that minimises data transfer, plus a user hint (V, paper) | yes; closed service | proprietary |
| [TiDB](https://github.com/pingcap/tidb) with [TiFlash](https://github.com/pingcap/tiflash) | copy (Raft learner, column store) | asynchronous log replication; a read waits until the replica has replayed up to its timestamp, so reads are consistent; replication delay "always less than 300 ms" at 10 warehouses in the [VLDB 2020 paper](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf) (V) | cost-based, one query can read both; overrides `tidb_isolation_read_engines` and `READ_FROM_STORAGE` (V, [docs](https://docs.pingcap.com/tidb/stable/use-tidb-to-read-tiflash/)) | yes | Apache-2.0 |
| SingleStore | one copy per table, the storage type chosen per table | an in-memory row segment inside each column table; rows visible at commit (V, [docs](https://docs.singlestore.com/cloud/create-a-database/columnstore/)) | by table type, not per query | yes; closed | proprietary |
| Oracle Database In-Memory, SQL Server columnstore | an in-memory or index copy beside the row store | maintained in the transaction (V, vendor docs via search summaries, [Oracle](https://docs.oracle.com/en/database/oracle/oracle-database/19/inmem/in-memory-column-store-architecture.html), [SQL Server](https://learn.microsoft.com/sql/relational-databases/indexes/get-started-with-columnstore-for-real-time-operational-analytics)) | cost-based optimizer | yes | proprietary |
| [DuckDB `sqlite` extension](https://github.com/duckdb/duckdb-sqlite) | scan of the SQLite file | none needed; one SQLite connection per DuckDB transaction for an attached file (V, `sqlite_scanner.cpp`) | everything to DuckDB; a new opt-in pushdown of whole queries into SQLite, off by default (V, README) | yes | MIT |
| [DuckDB `postgres` extension](https://github.com/duckdb/duckdb-postgres) | scan | parallel readers share one exported snapshot (`pg_export_snapshot`), only under repeatable read (V, `postgres_scanner.cpp`) | everything to DuckDB | yes | MIT |
| [DuckPGQ](https://github.com/cwida/duckpgq-extension) (CIDR 2023) | n/a: SQL/PGQ graph queries over DuckDB tables | n/a | the query's syntax | yes, on DuckDB 2.0.1 since 2026-11-19; **flag**: one main maintainer, "a research project and a work in progress", no tagged releases, a history of lagging DuckDB releases | MIT |

Three lessons for an embedded library:

1. **Nobody routes automatically without statistics on both sides.** The systems that pick an engine per query by cost (TiDB, Oracle, SQL Server) keep statistics for both stores inside one optimizer. The others route by a rule plus an explicit switch (pg_duckdb, MotherDuck, DuckDB's own extensions). MotherDuck's authors chose "SQL tools to allow them to influence data placement" over automatic placement.
2. **A copy is a replication subsystem.** Every system that keeps a column copy fresh needs a durable change stream, a reader that waits for its own commits, and handling of schema changes. pg_mooncake's mirrors go into an errored state on `ADD COLUMN` and `DROP COLUMN` (C, README; the open request is [#149](https://github.com/Mooncake-Labs/pg_mooncake/issues/149)). SQLite has no logical replication, so HumemDB would build that subsystem itself (triggers, [state note](state-and-consistency.md)).
3. **The same SQL can mean different things in the two engines, even with no copy.** pg_duckdb has open reports of silent differences, for example "NUMERIC NaN ... is silently converted to 0" ([#1069](https://github.com/duckdb/pg_duckdb/issues/1069), 2026-08-18) and "integer division ... not preserved" ([#1098](https://github.com/duckdb/pg_duckdb/issues/1098), 2026-10-23). The [routing note](routing-and-dialect.md) found 15 of 17 dialect probes differ between SQLite and DuckDB.

For graph analytics, DuckDB 2.0's recursive CTEs (`USING KEY`, added in 1.3) reuse work across iterations; DuckDB reports reachability on one million edges going from 4.051 s on 1.5.5 to 0.095 s on the 2.0 preview ([DuckDB blog, 2026-08-25](https://duckdb.org/2026/08/25/how-duckdb-runs-recursive-ctes-faster); C). That is a route to multi-hop analytics in core DuckDB without depending on DuckPGQ. This note's graph statements use plain recursive CTEs that both engines accept.

**The strongest case against a copy at all.** Mooncake replaced its first column store, ParadeDB archived its DuckDB extension, the only SQLite column store found ([stanchion](https://github.com/dgllghr/stanchion)) is archived in alpha, and DuckDB's own `sqlite` extension just added pushdown in the other direction, into SQLite, for queries SQLite does well. MotherDuck's paper argues most databases are small (">95% of databases are <1TB"). An agent's memory is likely smaller still. A library that keeps a second copy doubles the disk, adds a trigger to every write, and owns a replication subsystem inside the user's process.

Searched and not found: a technical reason from ParadeDB for dropping DuckDB; a bound on MotherDuck's share refresh; a TiDB rule on whether TiFlash is skipped for tables written in the current transaction; any documented build time or binary size of the `duckdb` Rust crate; a maintained SQLite column-store extension; filter pushdown for table functions in DuckDB's C API (only projection pushdown was found in `duckdb.h` at 2.0.1).

## 3. The integration options, measured

Scripts and raw outputs: [`experiments/duckdb`](experiments/duckdb/) and its [`results`](experiments/duckdb/results/). One GitHub Actions run ([46389719428](https://github.com/humemai/humemdb/actions/runs/46389719428), 2026-11-30) with two jobs on separate runners (4 virtual CPUs, 16 GB each, [machine](experiments/duckdb/results/machine-oracle.txt)). DuckDB 2.0.1 with 4 threads and a 4 GB memory limit, SQLite 3.54.1 (through `apsw` 3.54.1.0), pyarrow 26.0.1, Python 3.13. Each statement ran once untimed, then 5 times (3 if the first run took over 2 s, 1 if over 20 s); medians. The tables below were generated from the JSON outputs after the run by [`route_eval.py`](experiments/duckdb/route_eval.py) ([routing.md](experiments/duckdb/results/routing.md)) and [`summarize.py`](experiments/duckdb/summarize.py) ([summary.md](experiments/duckdb/results/summary.md)).

The data ([`build.py`](experiments/duckdb/build.py)): TPC-H SF1 (seven tables), one million agent memories (the shape of the [analytics note](analytics-path.md)), and a graph of one million persons with five `KNOWS` edges each, in-degree skewed. SQLite has primary keys and indexes on `lineitem(l_orderkey)`, `orders(o_custkey)`, `memories(session_id, ts)`, `knows(src, dst)` and `knows(dst)`, and `ANALYZE` was run. The DuckDB copy holds what a copy fed from SQLite would hold: decimals as `DOUBLE`, dates as text.

Data and files:

| item | value |
|---|---|
| rows | lineitem 6,001,215, knows 5,000,000, orders 1,500,000, memories 1,000,000, person 1,000,000, part 200,000, customer 150,000, supplier 10,000, nation 25, region 5 |
| SQLite file with indexes (MiB) | 1541.0 |
| DuckDB copy file, same tables (MiB) | 360.8 |
| Parquet snapshot, same tables (MiB) | 390.8 |
| load into SQLite (ms) | 36,479 |
| SQLite indexes and ANALYZE (ms) | 8,582 |
| load into DuckDB (ms) | 5,378 |
| SQLite page cache | PRAGMA cache_size = -2000 (the default) |

The arms: SQLite (the store); DuckDB on its copy, in the same process (safe, since DuckDB never opens the SQLite file); DuckDB on the attached file in a separate process that loads no other SQLite ([`attach_arm.py`](experiments/duckdb/attach_arm.py)); DuckDB on a Parquet snapshot written through that attach. Option E was not built: a table function in DuckDB that reads through HumemDB's connection steps SQLite rows and converts them one by one, as the `sqlite` extension does, so arm B stands in for its speed. The [analytics note](analytics-path.md#a-proxy-for-option-d) measured the same thing in Rust: reading the rows over the application's connection cost about as much as SQLite's own aggregate.

Speed of each option against SQLite (22 analytical statements, 8 lookups; geometric means of the per-statement median ratios):

| option | analytical, against SQLite | analytical, time against the copy | analytical statements slower than SQLite | worst analytical statement, time / SQLite's | lookups, against SQLite |
|---|---|---|---|---|---|
| DuckDB copy | 37.7x faster | 1.0x | 0 of 22 | mem-top-sessions, 0.25 | 51x slower |
| DuckDB on the attached file (separate process) | 4.3x faster | 8.8x | 3 of 22 | mem-count, 12.00 | 118x slower |
| DuckDB on a Parquet snapshot | 27.0x faster | 1.4x | 0 of 22 | g-reach-all, 0.45 | 209x slower |

Answers: 30 of 30 statements returned the same answer in SQLite and in the DuckDB copy.

The attached file is the slowest DuckDB arm on every analytical statement, and slower than SQLite on 3 of them, because it scans the row store. The Parquet snapshot is close to the copy except on recursive statements (the reachability statement `g-reach-all` took 2,035 ms on Parquet and 158 ms on the copy), where each iteration reads the files again.

## 4. Routing, measured

**The oracle.** The 30 statements of [`workload.py`](experiments/duckdb/workload.py), each run on both engines ([`oracle.py`](experiments/duckdb/oracle.py)). Graph statements carry the Cypher they stand for; their SQL is written by hand in the shape the renderer produces (node tables joined at both ends), not taken from `crates/`. "By" is the slower median over the faster one.

| statement | family | SQLite ms | DuckDB copy ms | faster | by | same answer | attached ms | Parquet ms |
|---|---|---|---|---|---|---|---|---|
| tpch-q1 | olap | 5098 | 61.3 | duckdb | 83.1x | yes | 804 | 82.5 |
| tpch-q3 | olap | 1473 | 34.1 | duckdb | 43.2x | yes | 523 | 59.0 |
| tpch-q4 | olap | 282 | 26.1 | duckdb | 10.8x | yes | 608 | 37.9 |
| tpch-q5 | olap | 1429 | 33.5 | duckdb | 42.7x | yes | 590 | 63.5 |
| tpch-q6 | olap | 699 | 17.1 | duckdb | 40.9x | yes | 305 | 33.4 |
| tpch-q10 | olap | 3188 | 60.7 | duckdb | 52.5x | yes | 419 | 66.2 |
| tpch-q12 | olap | 1458 | 41.2 | duckdb | 35.4x | yes | 400 | 56.0 |
| tpch-q13 | olap | 3121 | 94.2 | duckdb | 33.1x | yes | 188 | 102 |
| tpch-q14 | olap | 763 | 27.5 | duckdb | 27.8x | yes | 289 | 50.5 |
| tpch-q18 | olap | 974 | 77.7 | duckdb | 12.5x | yes | 500 | 96.1 |
| mem-agent-kind | memory | 521 | 7.4 | duckdb | 70.8x | yes | 87.2 | 5.8 |
| mem-daily | memory | 363 | 7.8 | duckdb | 46.8x | yes | 80.8 | 9.0 |
| mem-top-sessions | memory | 54.8 | 13.5 | duckdb | 4.0x | yes | 64.8 | 11.3 |
| mem-count | memory | 4.1 | 0.509 | duckdb | 8.1x | yes | 49.3 | 0.614 |
| mem-session-newest | memory | 0.098 | 2.8 | sqlite | 28.5x | yes | 1.6 | 9.0 |
| mem-by-id | memory | 0.026 | 0.698 | sqlite | 27.1x | yes | 0.876 | 7.5 |
| mem-session-range | memory | 0.158 | 1.7 | sqlite | 10.5x | yes | 2.1 | 2.4 |
| mem-agent-newest | memory | 103 | 2.1 | duckdb | 50.2x | yes | 45.0 | 6.2 |
| g-top-followed | graph | 16443 | 124 | duckdb | 132.1x | yes | 448 | 120 |
| g-region-pairs | graph | 8119 | 70.9 | duckdb | 114.6x | yes | 405 | 69.2 |
| g-friend-age | graph | 7217 | 64.0 | duckdb | 112.8x | yes | 401 | 70.8 |
| g-two-hop-region | graph | 6907 | 137 | duckdb | 50.5x | yes | 613 | 140 |
| g-two-hop-all | graph | 52257 | 528 | duckdb | 99.0x | yes | 3961 | 432 |
| g-triangles-region | graph | 5640 | 230 | duckdb | 24.5x | yes | 878 | 254 |
| g-reach-all | graph | 4509 | 158 | duckdb | 28.5x | yes | 321 | 2035 |
| g-recommend | graph | 0.072 | 5.9 | sqlite | 80.7x | yes | 299 | 15.1 |
| g-neighbours | graph | 0.060 | 2.8 | sqlite | 46.4x | yes | 3.5 | 8.3 |
| g-node | graph | 0.025 | 0.820 | sqlite | 32.4x | yes | 0.919 | 2.6 |
| g-var-1-3 | graph | 0.151 | 71.2 | sqlite | 470.8x | yes | 233 | 422 |
| g-shortest | graph | 0.614 | 58.5 | sqlite | 95.3x | yes | 232 | 656 |

<details><summary>Memory, bytes read and SQLite's plan estimates per statement</summary>

"Read MiB" is the kernel's `rchar` per run (reads through the page cache count); "peak RSS" is the process's resident memory above its value at the start of the run, sampled every 2 ms. The plan columns are the inputs of approach c.

| statement | SQLite peak RSS +MiB | DuckDB peak RSS +MiB | SQLite read MiB | DuckDB read MiB | SQLite heap high water MiB | plan scan rows | plan loop rows |
|---|---|---|---|---|---|---|---|
| tpch-q1 | 2.8 | 0.9 | 1242.63 | 0.0 | 4.9 | 6001215 | 6001215 |
| tpch-q3 | 0.3 | 11.2 | 3498.83 | 0.0 | 4.2 | 150000 | 14550000 |
| tpch-q4 | 0.3 | 3.1 | 428.74 | 0.0 | 4.1 | 1500000 | 9000000 |
| tpch-q5 | 0.0 | 6.9 | 2751.09 | 0.0 | 2.7 | 1500000 | 33000000 |
| tpch-q6 | 0.0 | 0.0 | 768.59 | 0.0 | 2.1 | 6001215 | 6001215 |
| tpch-q10 | 0.0 | 17.6 | 7078.78 | 0.0 | 2.2 | 150000 | 14700000 |
| tpch-q12 | 0.1 | 3.5 | 998.96 | 0.0 | 3.1 | 1500000 | 9000000 |
| tpch-q13 | 0.0 | 7.8 | 6064.32 | 0.0 | 4.1 | 150000 | 2550000 |
| tpch-q14 | 0.0 | 9.3 | 1059.28 | 0.0 | 2.1 | 6001215 | 12002430 |
| tpch-q18 | 0.0 | 20.1 | 839.08 | 0.0 | 2.3 | 6001215 | 6001222 |
| mem-agent-kind | 0.0 | 0.1 | 258.84 | 0.0 | 4.2 | 1000000 | 1000000 |
| mem-daily | 0.0 | 0.6 | 242.38 | 0.0 | 4.2 | 1000000 | 1000000 |
| mem-top-sessions | 0.0 | 3.9 | 15.29 | 0.0 | 2.9 | 1000000 | 1000000 |
| mem-count | 0.0 | 0.0 | 15.29 | 0.0 | 2.1 | 1000000 | 1000000 |
| mem-session-newest | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 50 |
| mem-by-id | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 1 |
| mem-session-range | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 250000 |
| mem-agent-newest | 0.0 | 0.1 | 224.22 | 0.0 | 2.2 | 1000000 | 1000000 |
| g-top-followed | 0.0 | 79.3 | 38449.04 | 0.0 | 2.2 | 1000000 | 19000000 |
| g-region-pairs | 0.0 | 31.2 | 13270.11 | 0.0 | 4.3 | 1000000 | 11000000 |
| g-friend-age | 0.0 | 44.9 | 13272.06 | 0.0 | 4.3 | 1000000 | 11000000 |
| g-two-hop-region | 0.0 | 34.2 | 13284.65 | 0.0 | 4.2 | 1000000 | 61000000 |
| g-two-hop-all | 0.0 | 228.1 | 108195.39 | 0.01 | 5.4 | 1000000 | 61000000 |
| g-triangles-region | 0.0 | 57.9 | 12501.62 | 0.0 | 2.1 | 1000000 | 286000000 |
| g-reach-all | 0.0 | 128.3 | 6587.14 | 0.0 | 6.2 | 0 | 5 |
| g-recommend | 0.0 | 0.2 | 0.0 | 0.0 | 2.2 | 0 | 60 |
| g-neighbours | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 11 |
| g-node | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 1 |
| g-var-1-3 | 0.0 | 221.8 | 0.0 | 0.0 | 2.4 | 0 | 10 |
| g-shortest | 0.0 | 128.3 | 0.0 | 0.0 | 2.3 | 0 | 5 |

</details>

**The approaches** ([`route_eval.py`](experiments/duckdb/route_eval.py)), each picking an engine for every statement:

- a. Hard rules only: writes, schema changes, and any read inside the caller's open write transaction go to SQLite (it must see its own uncommitted rows, and the copy has not seen them). Every other read also goes to SQLite. This is the current recommendation of the [routing note](routing-and-dialect.md) when no engine is named.
- b1. The March 2026 shape rule, reimplemented with regular expressions over the SQL text.
- b2. Shape plus plan: an unbounded recursive CTE goes to DuckDB; a statement whose first access to a stored table in SQLite's `EXPLAIN QUERY PLAN` is a `SEARCH` (an index bounds it) stays in SQLite; otherwise an aggregate, grouping, window or `DISTINCT` goes to DuckDB.
- c. Cost from SQLite's estimates: the rows a nested-loop plan visits, from `EXPLAIN QUERY PLAN` and `sqlite_stat1` (full scans count the table's rows, key searches the index's rows per key), DuckDB at 100,000 or more. In Rust, `sqlite3_stmt_scanstatus_v2` with `SQLITE_SCANSTAT_EST` would give the planner's own per-loop estimates (it needs `SQLITE_ENABLE_STMT_SCANSTATUS`); this Python test does not use it.
- d. Feedback: per statement fingerprint, the first run on a default engine, one trial on the other, then the faster one. Scored over 1 and 10 runs per statement.
- e. An LLM classifier. Not called (no paid API): scored as if it were always right, with its published latency.
- f. A caller's hint: the caller marks report-like statements as analytical (`caller_hint` in the workload).

Sum of the best engine's medians over all statements: 1818 ms.

| approach | agrees with oracle | time lost ms | worst single loss ms | decision time | sum of chosen medians ms |
|---|---|---|---|---|---|
| a. hard rules only (every other read to SQLite) | 8/30 | 118804 | 51729 (g-two-hop-all) | 0 | 120622 |
| always DuckDB | 22/30 | 143 | 71.0 (g-var-1-3) | 0 | 1961 |
| b1. statement shape, March 2026 rule | 23/30 | 924 | 682 (tpch-q6) | 13 us (Python regular expressions) | 2742 |
| b2. shape plus plan anchor | 28/30 | 998 | 896 (tpch-q18) | 13 us + the plan (see c) | 2816 |
| c. plan estimate, loop rows >= 100,000 | 28/30 | 4352 | 4351 (g-reach-all) | 0.041 ms median (EXPLAIN QUERY PLAN + estimate) | 6170 |
| f. caller hint (reports marked analytics) | 29/30 | 101 | 101 (mem-agent-newest) | 0 | 1920 |
| d. feedback, SQLite first, 1 run per statement | 8/30 (last run) | 118804 over 1 runs each | 51729 (g-two-hop-all) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, b2 first, explore at 10 ms+, 1 run per statement | 28/30 (last run) | 998 over 1 runs each | 896 (tpch-q18) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, SQLite first, 10 runs per statement | 30/30 (last run) | 118947 over 10 runs each | 51729 (g-two-hop-all) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, b2 first, explore at 10 ms+, 10 runs per statement | 30/30 (last run) | 117931 over 10 runs each | 51729 (g-two-hop-all) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, b2 first, explore at 10 ms+, the other engine stopped at the first one's time, 10 runs per statement | 30/30 (last run) | 2719 over 10 runs each | 896 (tpch-q18) | under 1 us (a lookup by fingerprint) | n/a |
| e. LLM classifier, 1000 ms per call, assumed always right | 30/30 (assumed) | 30000 (its own calls) | 1000 per statement | 1000 ms | 31818 |
| e. LLM classifier, 600 ms per call, assumed always right | 30/30 (assumed) | 18000 (its own calls) | 600 per statement | 600 ms | 19818 |

Threshold sweep for c (agreement; tuned on the same statements, so optimistic):

| loop rows >= | agrees |
|---|---|
| 1,000 | 28/30 |
| 10,000 | 28/30 |
| 100,000 | 28/30 |
| 1,000,000 | 29/30 |
| 10,000,000 | 18/30 |

<details><summary>Each approach's pick per statement</summary>

| statement | oracle | b1 | b2 | c | f |
|---|---|---|---|---|---|
| tpch-q1 | duckdb | D | D | D | D |
| tpch-q3 | duckdb | D | D | D | D |
| tpch-q4 | duckdb | D | D | D | D |
| tpch-q5 | duckdb | D | D | D | D |
| tpch-q6 | duckdb | S | D | D | D |
| tpch-q10 | duckdb | D | D | D | D |
| tpch-q12 | duckdb | D | D | D | D |
| tpch-q13 | duckdb | D | D | D | D |
| tpch-q14 | duckdb | D | D | D | D |
| tpch-q18 | duckdb | D | S | D | D |
| mem-agent-kind | duckdb | D | D | D | D |
| mem-daily | duckdb | D | D | D | D |
| mem-top-sessions | duckdb | D | D | D | D |
| mem-count | duckdb | S | D | D | D |
| mem-session-newest | sqlite | S | S | S | S |
| mem-by-id | sqlite | S | S | S | S |
| mem-session-range | sqlite | S | S | D | S |
| mem-agent-newest | duckdb | S | S | D | S |
| g-top-followed | duckdb | D | D | D | D |
| g-region-pairs | duckdb | D | D | D | D |
| g-friend-age | duckdb | D | D | D | D |
| g-two-hop-region | duckdb | D | D | D | D |
| g-two-hop-all | duckdb | D | D | D | D |
| g-triangles-region | duckdb | D | D | D | D |
| g-reach-all | duckdb | D | D | S | D |
| g-recommend | sqlite | D | S | S | S |
| g-neighbours | sqlite | D | S | S | S |
| g-node | sqlite | S | S | S | S |
| g-var-1-3 | sqlite | D | S | S | S |
| g-shortest | sqlite | D | S | S | S |

</details>

What the mistakes were:

- **b1** sent anchored graph reads (one person's neighbours, a recommendation, bounded paths from one person) to DuckDB, where they took 2.8 to 71.2 ms instead of 0.06 to 0.61 ms, and kept `tpch-q6` (an aggregate with no grouping) and `mem-count` in SQLite.
- **b2** kept `tpch-q18` in SQLite because its plan starts with a key search driven by an `IN` subquery, and kept `mem-agent-newest` there: it reads like a lookup ("the 20 newest memories of one agent"), but no index covers `agent_id`, so SQLite scans and sorts a million rows (103 ms against 2.1 ms in DuckDB).
- **c** has no estimate for a recursive CTE, so it kept the reachability statement `g-reach-all` in SQLite (4,509 ms against 158 ms). Its threshold is a size, so it moves with the data (the sweep above).
- **f**, the hint, made the same `mem-agent-newest` mistake: the caller cannot see that no index covers the filter.
- **d** inherits its seed's mistakes on the first run. Starting from SQLite, the trial costs the slow engine's full time once per statement (up to 52 s here). Stopping the trial when it passes the first engine's time bounds that cost; with b2 as the seed it learned every statement in 10 runs and lost 2,719 ms in total.
- **Always DuckDB** lost only 143 ms over these 30 statements, because each lookup costs milliseconds on the copy. But lookups are most of an agent's statements: each costs 0.7 to 71 ms on the copy against 0.03 to 0.6 ms in SQLite, and the copy must have caught up first.

**The LLM classifier (e) cannot pay off at these query times.** Published latency: [Artificial Analysis](https://artificialanalysis.ai/models/claude-4-5-haiku/providers) lists median time to first token of 0.66 to 1.02 s for Claude Haiku 4.5 (non-reasoning) across providers, measured with 10,000 input tokens (an aggregator's medians over 72 hours; **flag**: not a primary source, and a shorter prompt would be somewhat faster). Price, from [Anthropic's pricing page](https://platform.claude.com/docs/en/about-claude/pricing) (2026-11-30): Claude Haiku 4.5 costs 1 USD per million input tokens and 5 USD per million output tokens; Claude Haiku 5.5, 0.10 and 0.50 (prompts up to 100,000 tokens). With a prompt of about 300 tokens (the statement and table sizes; my assumption) and a one-word answer, a decision costs about 0.00003 USD on Haiku 5.5 and 0.0003 USD on Haiku 4.5. Even if always right, it adds 0.6 to 1 s to each statement, against a best total of 1.8 s for all 30. It would pay off only where a cheap rule is wrong by more than the call's latency: here, c on `g-reach-all` (4,351 ms lost) and, at 0.6 s, b2 on `tpch-q18` (896 ms). Caching its answer per statement fingerprint turns it into the seed of approach d, still with 0.6 to 1 s on every new statement shape, and agents write new statements all the time.

**Freshness changes few picks.** If the copy must first apply pending changes, DuckDB's time grows by the apply cost ([section 5](#5-the-maintained-copy)):

| pending changes | apply ms (lineitem copy, fastest variant) | statements that flip to SQLite | which |
|---|---|---|---|
| 100 | 6.5 | 1 | mem-count |
| 10,000 | 53.1 | 2 | mem-top-sessions, mem-count |

## 5. The maintained copy

[`copy_apply.py`](experiments/duckdb/copy_apply.py): a copy of `lineitem` made through the store's own SQLite connection (rows to Arrow to DuckDB), then triggers that log every insert, update and delete, then batches of changes applied as in the [analytics note](analytics-path.md#4-the-cost-of-a-maintained-copy): read the log and the changed rows in one SQLite read transaction, delete and insert them in one DuckDB transaction, truncate the log.

Applying changes to a copy of lineitem (6,001,923 rows; medians of 3, ms):

| changes (a third each inserts, updates, deletes) | file copy, no index | file copy, unique index on the key | copy in memory, no index | of which reading SQLite (no index) | peak RSS +MiB (no index) |
|---|---|---|---|---|---|
| 1 | 3.76 | 4.68 | 3.4 | 0.08 | 1.6 |
| 100 | 8.45 | 15.12 | 6.54 | 0.23 | 0.8 |
| 10,000 | 63.22 | 92.06 | 53.07 | 26.01 | 9.8 |
| 100,000 | 509.72 | 844.11 | 393.22 | 239.22 | 81.7 |

| item | value |
|---|---|
| initial copy of lineitem through the store's own connection (ms) | 24,548 |
| peak RSS above start during it (MiB) | 454 |
| lineitem copy file after the initial copy, then after all applies (MiB) | 180.5, 241.3 |
| building the unique index on the copy's key (ms) | 536 |
| copying the file copy into memory (ms), and its RSS growth (MiB) | 1,232, 1,113 |
| process RSS at the end, with the file and the memory copy open (MiB) | 1,768 |
| copy equals SQLite afterwards (rows, sum, key sum): file, memory | True, True |
| writer transaction, 1 row, without and with the triggers (ms) | 0.018, 0.0234 |
| writer transaction, 100 rows, without and with the triggers (ms) | 0.8088, 0.9365 |

- The apply cost grows with the changes, and at 10,000 changes or more, reading the changed rows out of SQLite in Python is close to half of it. A Rust apply would cut that part.
- A unique index on the copy's key made every apply slower. A copy in memory was faster than a file copy, but holding `lineitem` in memory grew the process by 1,113 MiB, against a 180.5 MiB file.
- The triggers added about a third to a one-row write transaction here (0.018 to 0.0234 ms). The analytics note measured 1.04 to 1.50 times on a smaller table.

[`freshness.py`](experiments/duckdb/freshness.py): a writer process commits into `memories` (one million rows) at 50 one-row or 500 ten-row transactions per second; the reader runs the analytical query `mem-agent-kind` every 100 ms for 15 s, either catching the copy up first (`catchup`) or applying in the background once a second (`interval`). Staleness is the age of the oldest commit not yet in the copy when the query starts, from a commit time the trigger records. The CI rows below are from that version, in which `interval` applied between two queries of the reader's own loop. Since the timed study kit (section 8) the second arm is `background`: a thread of the reader applies on its own SQLite connection and DuckDB cursor once a second while the queries go on, and each query reports its end-to-end time first, then the catch-up it waited for, DuckDB's execution, and turning the result into rows (routing and translation are not in this path and are recorded as null), with the writer's commit latency, the reader's peak RSS, the file sizes, the load time of the copy, and the bytes and SQLite pages read.

Freshness while a writer commits (memories, 15 s per row, a query every 100 ms):

| copy | commits/s x rows | mode | apply p50 ms | apply p95 ms | changed rows per apply p50 | staleness p50 ms | staleness p95 ms | staleness max ms | DuckDB query p50 ms | SQLite same query p50 ms | writer commit p99 ms alone / with reader |
|---|---|---|---|---|---|---|---|---|---|---|---|
| file | 50 x 1 | catchup | 4.099 | 6.223 | 6 | 0.0 | 4.369 | 8.135 | 5.723 | 405.144 | 0.191 / 0.176 |
| file | 50 x 1 | interval | 4.451 | 4.675 | 73 | 425.132 | 959.592 | 1343.084 | 6.278 | 402.284 | 0.191 / 0.181 |
| file | 500 x 10 | catchup | 4.987 | 6.895 | 281 | 4.918 | 7.448 | 73.442 | 6.613 | 422.265 | 0.205 / 0.186 |
| file | 500 x 10 | interval | 11.201 | 11.468 | 3811 | 444.44 | 986.38 | 1377.189 | 7.924 | 433.795 | 0.205 / 0.179 |
| memory | 50 x 1 | catchup | 3.468 | 3.684 | 6 | 0.0 | 2.548 | 4.004 | 9.992 | 442.712 | 0.165 / 0.137 |
| memory | 50 x 1 | interval | 3.818 | 3.958 | 77 | 445.68 | 999.455 | 1402.478 | 10.571 | 440.213 | 0.165 / 0.152 |
| memory | 500 x 10 | catchup | 4.333 | 6.199 | 291 | 3.841 | 6.312 | 6.831 | 10.373 | 457.774 | 0.171 / 0.188 |
| memory | 500 x 10 | interval | 8.45 | 9.954 | 2621 | 452.592 | 941.793 | 1319.319 | 11.032 | 468.223 | 0.171 / 0.188 |

Copy equals SQLite after the runs: True.

- **Catching up before each query kept the copy current for a few milliseconds per query** at both write rates, and the writer's commit latency did not change with the reader running.
- **A background apply once a second** left the query a median of about 0.4 s behind and up to 1.4 s, which is what the interval gives. TiDB's paper reports replication delays in the same range for its learner replicas.
- The same query in SQLite took about 0.4 s under these writes, against 5.7 to 11 ms on the copy.

## 6. Lookups, short transactions and memory

Lookups are in the oracle table: SQLite answered each in 0.025 to 0.614 ms, the copy in 0.698 to 71.2 ms. Bounded paths from one person (`g-var-1-3`, `g-shortest`) were the slowest on the copy, probably from a fixed cost per iteration of DuckDB's recursive CTE (my inference; not profiled), since they touch at most a few hundred rows.

Short write transactions ([`oracle.py`](experiments/duckdb/oracle.py), insert one row, update one row, commit, 500 times):

| engine | median ms | p99 ms |
|---|---|---|
| duckdb_file | 1.9236 | 3.5074 |
| sqlite_wal_full | 0.1137 | 0.2718 |
| sqlite_wal_normal | 0.0207 | 0.0673 |

Writes stay in SQLite: a DuckDB file syncs every commit.

Peak resident memory and wall time of each step's process:

| step | peak RSS MiB | wall time |
|---|---|---|
| arms-build | 3,889 | 0:58.14 |
| attach | 1,256 | 1:46.19 |
| build | 3,894 | 0:57.38 |
| copy | 1,828 | 1:24.44 |
| freshness-file | 1,152 | 1:24.15 |
| freshness-memory | 1,204 | 1:23.40 |
| oracle | 1,137 | 6:46.45 |

`build` holds the generated data in an in-memory DuckDB while it writes both files; `oracle` holds the SQLite file open and the DuckDB copy (4 GB limit); `copy` ends with the file copy and the memory copy of `lineitem` open.

## 7. What this changes, and the open decisions

For the current plans:

- The [analytics note](analytics-path.md)'s recommendation stands, and two of its "not measured" items are now measured: the apply cost on a large table and the memory of a copy.
- The [routing note](routing-and-dialect.md)'s decision table stands: the engine argument of the 2026-12 first slice is now only a forced engine for tests (`query_on`); `query` chooses (#616). This note is the evidence for the automatic mode: a shape-plus-plan rule got 28 of 30 right here, and its two misses each cost under a second.
- The [benchmark plan](benchmark-plan.md)'s OLAP lane can reuse [`workload.py`](experiments/duckdb/workload.py) and its answer checks.

Open decisions, each for the maintainer, with a provisional recommendation:

1. **Does DuckDB enter the first release?** Recommended: no, unchanged ([product note](product-note.md)). The evidence shows large gains for analytics, which the first product does not serve.
2. **When the database layer (M5, [#22](https://github.com/humemai/humemdb/issues/22)) adds analytics, which connection?** Recommended: a file copy fed by the trigger log through HumemDB's own connection, no index on the copy's key, caught up before each analytical query; a copy in memory only as an option for small databases.
3. **Which routing?** Recommended: hard rules (writes, schema changes and reads inside the caller's write transaction go to SQLite), then the automatic mode of #616, which the owner decided on 2026-12-15 (the caller never names an engine). The measured candidate was shape plus plan with two added features (unbounded recursion goes to DuckDB; a full scan of a large table goes to DuckDB even without an aggregate). The shipped rule is not that candidate: it is the closed safety list (a statement outside the differential-tested list stays on SQLite; `WITH` is outside it, so recursive CTEs stay on SQLite for now) followed by the W2 break-even rule of `worth.rs`, which a large full scan must also pass. No LLM in the routing path.
4. **Does Cypher analytics change the order of M3 (DuckDB renderer, [#49](https://github.com/humemai/humemdb/issues/49)) and M5?** The graph statements gained the most (24.5 to 132.1 times on the copy). Recommended: no change before the timed study and before a user asks for graph analytics.

## 8. Timed study kit

It ran once, at SF1 on a laptop compare lane with two cores ([section 9](#9-timed-run-of-2026-12-01-on-the-laptop)); the SF10 scale and a run with more threads on the mini's `solo` lane have not run. [`timed_study.sh`](experiments/duckdb/timed_study.sh) runs the same scripts with repetitions, through the Humem Tower queue. The lane is chosen when the study is queued, and the script records it (`HUMEM_HOST_LANE`, `HUMEM_HOST_CPUS`, the `Cpus_allowed_list`, turbo and governor). DuckDB takes as many threads as the process may run on, so a two-core compare lane runs it with 2 threads and the mini's `solo` lane (cores 0 to 11) with 12; `HUMEMDB_DUCKDB_THREADS` and `HUMEMDB_DUCKDB_MEMORY` override the threads and the memory limit. The thread count is part of every figure: the statements are memory-bound, and a two-core run says nothing about how DuckDB scales with more cores. The data is built once and kept; every arm of every repetition starts from a byte copy of it, because every arm changes the files (the oracle's short write transactions add a probe table to both).

Rules, fixed before any run:

1. **Claims and their size decide the repetitions.** A claim of a factor of 2 or more (most rows of the oracle) needs 3 runs per arm; a claim between 1.3 and 2 needs 5 or more; under 1.3 it is reported as a tie, never as a win. The kit runs 5 repetitions of the oracle and the attach arm and 3 of the copy and freshness runs.
2. **Fresh process per repetition and per arm**, arm order alternating between repetitions; one untimed run before the timed runs of each statement, as in the CI runs.
3. **Answers first.** A statement whose two engines do not return the same answer is dropped from every speed claim.
4. **Arms.** SQLite (the store), DuckDB on a copy (file), DuckDB on the attached file (separate process), DuckDB on a Parquet snapshot, and for the copy: apply cost to a file copy without and with an index on the key, and to a copy in memory; freshness with a file and a memory copy at two write rates.
5. **Scales.** TPC-H SF1 and one million memory rows and persons (as on CI, the script's default), then SF10 and ten million (`timed_study.sh WORK OUT 10 10000000 3`), to see where the crossovers move. On CI one repetition of the oracle took about 7 minutes at SF1; SF10 will take several times longer, mostly in SQLite. Thresholds of any rule (approach c) are reported per scale, never carried from one scale to another.
6. **Routing scores** are computed by [`route_eval.py`](experiments/duckdb/route_eval.py) on the medians over repetitions, with ties (under 1.3 times) shown apart.
7. **Record** the versions, the lane's `Cpus_allowed_list`, the package temperature before each arm, and throttle time; a run that throttled is repeated.

## 9. Timed run of 2026-12-01 on the laptop

The kit ran through the Tower queue on the laptop's compare lane `compare1`, alone on the host, at humemdb `3529806` (every arm starts from a fresh copy of the data, [#141](https://github.com/humemai/humemdb/issues/141)), with 5 repetitions of every arm (5 for the copy and freshness arms as well, not the kit's default 3, because rule 1 asks 5 or more for a claim between 1.3 and 2 times). A first attempt the same night stopped in its second oracle repetition, before that fix, and is not a result. The raw outputs are in [`experiments/duckdb/results/timed-laptop-20261201`](experiments/duckdb/results/timed-laptop-20261201/): the study's files as written (`study/`), the run's environment and throttle counters (`env.txt`), the lane checks at the start and the end, and the lane's evidence and samples. Local paths in them are shortened to `$CHECKOUT` (the pinned checkout). Everything between the markers below is generated by `summarize.py --timed`.

How to read it:

- Every DuckDB figure is a two-thread figure. The statements are memory-bound, and this run says nothing about how DuckDB scales with more cores, about SF10, or about the mini.
- The oracle times a statement end to end on a warm connection (statement in, every row fetched); it does not split that time into parts. The freshness arms do: the catch-up the query waited for, DuckDB's execution, and turning the result into rows.
- The run measures both sides of the W2 condition (the gain on the analytical statements and what the copy costs: triggers on every write, the apply, the second file, memory). It does not say whether the gain pays for the copy, because no limit for that was written before the run; that stays the owner's call under the W2 row of the [decisions](../README.md#decided-on-2026-11-30). **Set on 2026-12-01, after this run:** the owner wrote the limit as a break-even rule, and [W2 against the break-even rule](#w2-against-the-break-even-rule), after the generated block, reads this run against it.

<!-- timed:begin -->
Generated by `summarize.py --timed results/timed-laptop-20261201`: 5 repetitions of the oracle, 5 of the attach and Parquet arm, 5 of the copy arm and of each freshness arm, humemdb commit `3529806`, DuckDB 2.0.1 with 2 threads, SQLite 3.54.1 (apsw 3.54.1.0), pyarrow 26.0.1, TPC-H SF1 and 1,000,000 memory rows and persons, on Intel(R) Core(TM) Ultra X9 388H.

Host: lane `compare1`, cores 6-7 (`Cpus_allowed_list` 6-7), governor `powersave`, turbo on, DuckDB with 2 threads and a 3GB memory limit, 2026-11-30T17:55:26Z to 2026-11-30T18:46:26Z (51 min). Package temperature 46 °C at the start and 42 °C at the end, 56 to 69 °C before the 26 steps (`arms.txt`). Other lanes busy at the start and the end: none, none. Beside it on the host: nothing. Throttle counters of the lane's cores during the run: cpu6: core +0 events (+0.0 s), package +0 events (+0.0 s); cpu7: core +0 events (+0.0 s), package +0 events (+0.0 s). Package throttle time read before and after every step: +0.0 s.

Validity by the rules written before the run (section 8, rule 7, and the kit's own checks): the cores are the lane's own, yes; no other lane or job was busy and nothing ran beside it, yes; the throttle counters did not grow, yes; the study exited 0, yes. The run is valid.

What the run answers:

- Answers (rule 3): 30 of 30 statements returned the same answer in SQLite and in the DuckDB copy in all 5 repetitions, so no statement is dropped.
- The copy against SQLite: over the 22 statements where DuckDB is faster, the geometric mean is 30.0 times faster (bootstrap 95% 29.5 to 30.3; the CI run gave 37.7), and over the 8 lookups it is 91 times slower (80 to 99; CI 51). The faster engine is the CI run's for 30 of 30 statements. Ties under 1.3 times (rule 1): none.
- The connection: the attached file is 3.1 times faster than SQLite on the same 22 statements (3.0 to 3.1) and slower than SQLite on 3 of them; the Parquet snapshot is 15.0 times faster (14.9 to 15.1), slower on 0. The copy stays the fastest arm.
- W2-shaped statements (the memory statements where DuckDB is faster: mem-agent-kind, mem-daily, mem-top-sessions, mem-count, mem-agent-newest): the copy is 6.2 to 58.9 times faster. Under a writer, catching up first, the query `mem-agent-kind` took 38.5 to 44.9 ms end to end (median p50 over the four store and rate rows) against SQLite's 410 to 433 ms for the same query under the same writes, 9.4 to 10.9 times faster.
- What the copy costs: with the triggers, a write transaction of 1, 100 and 10,000 rows took 1.49 (1.34 to 1.53), 0.81 (0.69 to 0.97), 1.09 (1.01 to 1.10) times as long as without; the writer's commit p99 over the four store and rate rows is 0.412 to 2.3 ms alone and 0.394 to 2.2 ms with a catching-up reader; the copy of every table is 361.3 MiB beside the 1541.0 MiB SQLite file; applying 100,000 changes to the lineitem file copy took 454 ms.
- Freshness: catching up made each query wait 7.5 to 22.3 ms (p50) and left it 0.000 to 21.1 ms behind (p50); the background apply waits for nothing, its queries took 18.0 to 35.8 ms end to end against 38.5 to 44.9 ms, and its answers were 495 to 553 ms behind (p50), up to 1013 ms. DuckDB's execution (p50) took 16.9 to 21.7 ms on the file copy and 30.9 to 35.5 ms on the copy in memory.
- Graph analytics: the 7 graph statements where DuckDB is faster run 16.1 to 108.8 times faster on the copy (CI 24.5 to 132.1).
- Routing on the medians: the caller's hint agrees on 29 of 30 (29 of the 30 that are not ties), shape plus plan on 28 (28), the plan estimate on 28 (28).

Each option against SQLite (22 statements where the copy is faster, 8 lookups; geometric means of the per-statement ratios of the medians over the repetitions, bootstrap 95%):

| option | analytical, against SQLite | on CI | analytical, time against the copy | analytical statements slower than SQLite | worst analytical statement, time / SQLite's | lookups, against SQLite | on CI |
|---|---|---|---|---|---|---|---|
| DuckDB copy | 30.0 (29.5 to 30.3)x faster | 37.7x | 1.0x | 0 of 22 | mem-top-sessions, 0.16 | 91 (80 to 99)x slower | 51x |
| DuckDB on the attached file (separate process) | 3.1 (3.0 to 3.1)x faster | 4.3x | 9.8x | 3 of 22 | mem-count, 18.53 | 142 (127 to 151)x slower | 118x |
| DuckDB on a Parquet snapshot | 15.0 (14.9 to 15.1)x faster | 27.0x | 2.0x | 0 of 22 | g-reach-all, 0.76 | 336 (303 to 365)x slower | 209x |

Per statement, end to end (statement in, every row fetched as Python tuples, warm connection), ms, median over the repetitions of each repetition's median. "By" is the slower median over the faster one, with its bootstrap 95%; "rule 1" reads it against the 1.3 of section 8; "on CI" is the faster engine and factor of the CI run:

| statement | family | reps | SQLite ms | DuckDB copy ms | faster | by | bootstrap 95% | rule 1 | on CI | same answer, every rep | attached ms | Parquet ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| tpch-q1 | olap | 5 | 3283 | 52.1 | duckdb | 63.0x | 62.5 to 63.1 | 2x or more | duckdb 83.1x | yes | 758 | 94.2 |
| tpch-q3 | olap | 5 | 1076 | 31.3 | duckdb | 34.4x | 34.1 to 34.7 | 2x or more | duckdb 43.2x | yes | 456 | 77.7 |
| tpch-q4 | olap | 5 | 192 | 23.7 | duckdb | 8.1x | 7.9 to 8.3 | 2x or more | duckdb 10.8x | yes | 554 | 49.5 |
| tpch-q5 | olap | 5 | 974 | 30.4 | duckdb | 32.0x | 31.3 to 32.5 | 2x or more | duckdb 42.7x | yes | 568 | 79.7 |
| tpch-q6 | olap | 5 | 455 | 17.6 | duckdb | 25.9x | 25.7 to 26.4 | 2x or more | duckdb 40.9x | yes | 280 | 44.3 |
| tpch-q10 | olap | 5 | 2259 | 48.4 | duckdb | 46.7x | 45.0 to 47.5 | 2x or more | duckdb 52.5x | yes | 372 | 81.2 |
| tpch-q12 | olap | 5 | 981 | 37.3 | duckdb | 26.3x | 25.9 to 26.4 | 2x or more | duckdb 35.4x | yes | 392 | 73.2 |
| tpch-q13 | olap | 5 | 2081 | 85.9 | duckdb | 24.2x | 24.0 to 24.9 | 2x or more | duckdb 33.1x | yes | 189 | 131 |
| tpch-q14 | olap | 5 | 497 | 23.3 | duckdb | 21.4x | 21.1 to 22.9 | 2x or more | duckdb 27.8x | yes | 262 | 61.8 |
| tpch-q18 | olap | 5 | 622 | 97.7 | duckdb | 6.4x | 6.3 to 6.5 | 2x or more | duckdb 12.5x | yes | 502 | 150 |
| mem-agent-kind | memory | 5 | 335 | 6.0 | duckdb | 56.1x | 54.2 to 57.7 | 2x or more | duckdb 70.8x | yes | 74.3 | 6.4 |
| mem-daily | memory | 5 | 236 | 6.9 | duckdb | 34.4x | 31.1 to 35.5 | 2x or more | duckdb 46.8x | yes | 73.0 | 10.7 |
| mem-top-sessions | memory | 5 | 37.7 | 6.1 | duckdb | 6.2x | 5.6 to 6.5 | 2x or more | duckdb 4.0x | yes | 52.9 | 7.8 |
| mem-count | memory | 5 | 2.2 | 0.266 | duckdb | 8.5x | 8.1 to 9.7 | 2x or more | duckdb 8.1x | yes | 41.6 | 0.491 |
| mem-session-newest | memory | 5 | 0.044 | 2.5 | sqlite | 57.5x | 50.0 to 80.3 | 2x or more | sqlite 28.5x | yes | 0.986 | 11.6 |
| mem-by-id | memory | 5 | 0.016 | 0.947 | sqlite | 57.6x | 26.3 to 102.7 | 2x or more | sqlite 27.1x | yes | 0.672 | 8.7 |
| mem-session-range | memory | 5 | 0.211 | 2.6 | sqlite | 12.2x | 10.0 to 14.2 | 2x or more | sqlite 10.5x | yes | 1.6 | 2.4 |
| mem-agent-newest | memory | 5 | 65.1 | 1.1 | duckdb | 58.9x | 42.1 to 64.6 | 2x or more | duckdb 50.2x | yes | 39.8 | 8.5 |
| g-top-followed | graph | 5 | 11259 | 110 | duckdb | 101.9x | 100.0 to 105.9 | 2x or more | duckdb 132.1x | yes | 480 | 146 |
| g-region-pairs | graph | 5 | 5509 | 50.6 | duckdb | 108.8x | 98.7 to 113.3 | 2x or more | duckdb 114.6x | yes | 397 | 84.0 |
| g-friend-age | graph | 5 | 4720 | 52.1 | duckdb | 90.6x | 87.2 to 91.8 | 2x or more | duckdb 112.8x | yes | 393 | 87.5 |
| g-two-hop-region | graph | 5 | 4824 | 113 | duckdb | 42.6x | 41.4 to 42.9 | 2x or more | duckdb 50.5x | yes | 570 | 174 |
| g-two-hop-all | graph | 5 | 34767 | 501 | duckdb | 69.4x | 67.6 to 70.8 | 2x or more | duckdb 99.0x | yes | 3610 | 568 |
| g-triangles-region | graph | 5 | 3859 | 211 | duckdb | 18.3x | 17.5 to 18.5 | 2x or more | duckdb 24.5x | yes | 803 | 299 |
| g-reach-all | graph | 5 | 3001 | 186 | duckdb | 16.1x | 15.7 to 16.8 | 2x or more | duckdb 28.5x | yes | 343 | 2282 |
| g-recommend | graph | 5 | 0.029 | 4.5 | sqlite | 157.0x | 132.4 to 159.7 | 2x or more | sqlite 80.7x | yes | 289 | 14.3 |
| g-neighbours | graph | 5 | 0.024 | 2.7 | sqlite | 111.7x | 99.2 to 155.0 | 2x or more | sqlite 46.4x | yes | 1.9 | 8.1 |
| g-node | graph | 5 | 0.016 | 1.2 | sqlite | 75.5x | 52.3 to 85.2 | 2x or more | sqlite 32.4x | yes | 0.727 | 2.4 |
| g-var-1-3 | graph | 5 | 0.200 | 90.1 | sqlite | 451.3x | 432.8 to 570.8 | 2x or more | sqlite 470.8x | yes | 230 | 468 |
| g-shortest | graph | 5 | 0.405 | 76.4 | sqlite | 188.5x | 173.9 to 193.4 | 2x or more | sqlite 95.3x | yes | 230 | 699 |

<details><summary>Memory and reads per statement</summary>

Medians over the repetitions. Peak RSS is above the process's value at the start of the statement's runs; "read" is the kernel's `rchar` per run (page cache included); "from disk" is `read_bytes` per run.

| statement | SQLite peak RSS +MiB | DuckDB copy peak RSS +MiB | SQLite read MiB | DuckDB read MiB | SQLite from disk MiB | DuckDB from disk MiB | SQLite heap high water MiB | attached peak RSS +MiB | Parquet peak RSS +MiB |
|---|---|---|---|---|---|---|---|---|---|
| tpch-q1 | 2.8 | 0.4 | 1242.60 | 0.00 | 0.00 | 0.00 | 4.9 | 7.4 | 12.3 |
| tpch-q3 | 0.1 | 7.0 | 3498.82 | 0.00 | 0.00 | 0.00 | 4.2 | 8.6 | 4.7 |
| tpch-q4 | 0.1 | 3.2 | 428.74 | 0.00 | 0.00 | 0.00 | 4.1 | 67.2 | 1.5 |
| tpch-q5 | 0.0 | 5.4 | 2751.09 | 0.00 | 0.00 | 0.00 | 2.7 | 2.9 | 5.6 |
| tpch-q6 | 0.0 | 0.0 | 768.58 | 0.00 | 0.00 | 0.00 | 2.1 | 0.0 | 1.1 |
| tpch-q10 | 0.0 | 15.5 | 7078.76 | 0.00 | 0.00 | 0.00 | 2.2 | 5.9 | 7.3 |
| tpch-q12 | 0.0 | 2.7 | 998.95 | 0.00 | 0.00 | 0.00 | 3.1 | 2.7 | 1.5 |
| tpch-q13 | 0.0 | 3.1 | 6064.30 | 0.00 | 0.00 | 0.00 | 4.1 | 7.1 | 34.6 |
| tpch-q14 | 0.0 | 7.8 | 1059.28 | 0.00 | 0.00 | 0.00 | 2.1 | 6.2 | 0.9 |
| tpch-q18 | 0.0 | 40.1 | 839.07 | 0.00 | 0.00 | 0.00 | 2.3 | 57.1 | 47.0 |
| mem-agent-kind | 0.0 | 0.1 | 258.84 | 0.00 | 0.00 | 0.00 | 4.2 | 0.0 | 0.1 |
| mem-daily | 0.0 | 0.2 | 242.38 | 0.00 | 0.00 | 0.00 | 4.2 | 0.1 | 0.0 |
| mem-top-sessions | 0.0 | 0.1 | 15.29 | 0.00 | 0.00 | 0.00 | 2.9 | 0.1 | 0.1 |
| mem-count | 0.0 | 0.0 | 15.29 | 0.00 | 0.00 | 0.00 | 2.1 | 0.0 | 0.0 |
| mem-session-newest | 0.0 | 0.2 | 0.00 | 0.00 | 0.00 | 0.00 | 2.1 | 0.0 | 0.3 |
| mem-by-id | 0.0 | 0.0 | 0.00 | 0.00 | 0.00 | 0.00 | 2.1 | 0.0 | 34.3 |
| mem-session-range | 0.0 | 0.0 | 0.00 | 0.00 | 0.00 | 0.00 | 2.1 | 0.0 | 0.0 |
| mem-agent-newest | 0.0 | 0.1 | 224.22 | 0.00 | 0.00 | 0.00 | 2.2 | 0.1 | 0.1 |
| g-top-followed | 0.0 | 34.6 | 38448.97 | 0.00 | 0.00 | 0.00 | 2.2 | 42.6 | 21.2 |
| g-region-pairs | 0.5 | 28.5 | 13270.07 | 0.00 | 0.00 | 0.00 | 4.3 | 33.7 | 31.6 |
| g-friend-age | 1.3 | 23.2 | 13272.02 | 0.00 | 0.00 | 0.00 | 4.3 | 5.6 | 24.9 |
| g-two-hop-region | 3.3 | 19.4 | 13284.62 | 0.00 | 0.00 | 0.00 | 4.2 | 38.4 | 28.3 |
| g-two-hop-all | 1.7 | 217.1 | 108195.11 | 0.01 | 0.00 | 0.00 | 5.4 | 165.9 | 217.3 |
| g-triangles-region | 0.0 | 85.0 | 12501.59 | 0.00 | 0.00 | 0.00 | 2.1 | 236.3 | 45.3 |
| g-reach-all | 0.0 | 147.2 | 6587.12 | 0.00 | 0.00 | 0.00 | 6.2 | 139.6 | 145.9 |
| g-recommend | 0.0 | 2.1 | 0.00 | 0.00 | 0.00 | 0.00 | 2.2 | 171.7 | 0.2 |
| g-neighbours | 0.0 | 0.3 | 0.00 | 0.00 | 0.00 | 0.00 | 2.1 | 0.0 | 0.1 |
| g-node | 0.0 | 0.0 | 0.00 | 0.00 | 0.00 | 0.00 | 2.1 | 0.0 | 0.0 |
| g-var-1-3 | 0.0 | 217.8 | 0.00 | 0.00 | 0.00 | 0.00 | 2.4 | 158.5 | 235.3 |
| g-shortest | 0.0 | 130.0 | 0.00 | 0.00 | 0.00 | 0.00 | 2.3 | 151.9 | 177.0 |

</details>

Short write transactions (insert one row, update one row, commit; 500 each), medians over the repetitions:

| engine | median ms | p99 ms | median ms on CI |
|---|---|---|---|
| duckdb_file | 7.6 | 9.2 | 1.9 |
| sqlite_wal_full | 0.999 | 2.1 | 0.114 |
| sqlite_wal_normal | 0.011 | 0.025 | 0.021 |

Routing (the approaches of `route_eval.py`, scored on the medians over the repetitions; 0 ties under 1.3 times shown apart; sum of the best engine's medians 1693 ms):

| approach | agrees | agrees, the 30 that are not ties | time lost ms | worst single loss ms | agrees on CI |
|---|---|---|---|---|---|
| a. hard rules only (every other read to SQLite) | 8/30 | 8/30 | 79342 | 34266 (g-two-hop-all) | 8/30 |
| always DuckDB | 22/30 | 22/30 | 180 | 89.9 (g-var-1-3) | 22/30 |
| b1. statement shape, March 2026 rule | 23/30 | 23/30 | 677 | 438 (tpch-q6) | 23/30 |
| b2. shape plus plan anchor | 28/30 | 28/30 | 588 | 524 (tpch-q18) | 28/30 |
| c. plan estimate, loop rows >= 100,000 | 28/30 | 28/30 | 2817 | 2815 (g-reach-all) | 28/30 |
| f. caller hint (reports marked analytics) | 29/30 | 29/30 | 64.0 | 64.0 (mem-agent-newest) | 29/30 |

Applying changes to a copy of lineitem (6,001,923 rows), ms; each repetition's figure is a median of 3, and the table gives the median over the 5 repetitions with its bootstrap 95%:

| changes (a third each inserts, updates, deletes) | file copy, no index | file copy, unique index on the key | copy in memory, no index | of which reading SQLite (no index) | of which the DuckDB transaction (no index) | peak RSS +MiB (no index) |
|---|---|---|---|---|---|---|
| 1 | 11.1 (8.5 to 12.3) | 11.5 (8.8 to 14.4) | 2.7 (2.7 to 2.9) | 0.110 | 11.0 | 1.5 |
| 100 | 19.1 (17.4 to 19.9) | 21.5 (19.8 to 26.2) | 6.1 (5.7 to 6.6) | 0.420 | 18.7 | 1.5 |
| 10,000 | 62.0 (61.5 to 62.3) | 89.6 (87.1 to 91.7) | 50.2 (48.4 to 50.9) | 22.8 | 37.2 | 25.8 |
| 100,000 | 454 (449 to 465) | 642 (629 to 651) | 351 (344 to 362) | 196 | 250 | 75.1 |

| item (median over the repetitions) | value |
|---|---|
| initial copy of lineitem through the store's own connection (ms) | 21,933 |
| peak RSS above start during it (MiB) | 411 |
| lineitem copy file after the initial copy, then after all applies (MiB) | 180.5, 241.0 |
| building the unique index on the copy's key (ms) | 474 |
| copying the file copy into memory (ms), and its RSS growth (MiB) | 1,436, 963 |
| process RSS at the end, with the file and the memory copy open (MiB) | 1,650 |
| copy equals SQLite afterwards (rows, sum, key sum), repetitions: file, memory | 5 of 5, 5 of 5 |
| writer transaction, 1 row, without and with the triggers (ms); with / without | 0.011, 0.017; 1.49 (1.34 to 1.53) |
| writer transaction, 100 rows, without and with the triggers (ms); with / without | 1.1, 0.897; 0.81 (0.69 to 0.97) |
| writer transaction, 10,000 rows, without and with the triggers (ms); with / without | 156, 170; 1.09 (1.01 to 1.10) |

Freshness while a writer commits (`mem-agent-kind` every 100 ms for 14 s), medians over the repetitions of each run's statistic. End to end is query in to rows out, including the catch-up the query waited for; its parts follow (routing and translation are not on this path):

| copy | commits/s x rows | arm | queries | end to end p50 ms (95%) | end to end p95 ms | catch-up p50 ms | DuckDB execution p50 ms | rows p50 ms | SQLite same query p50 ms, same writes | SQLite / DuckDB end to end |
|---|---|---|---|---|---|---|---|---|---|---|
| file | 50 x 1 | catchup | 78 | 38.8 (34.5 to 39.3) | 44.7 | 21.9 | 16.9 | 0.262 | 422 | 10.9 (10.6 to 12.2)x |
| file | 50 x 1 | background | 86 | 18.0 (17.5 to 18.4) | 22.9 | 0.001 | 17.7 | 0.297 | 426 | 23.6 (23.2 to 24.3)x |
| file | 500 x 10 | catchup | 76 | 41.2 (39.7 to 42.2) | 47.4 | 22.3 | 19.1 | 0.261 | 433 | 10.5 (10.3 to 10.9)x |
| file | 500 x 10 | background | 82 | 22.0 (19.7 to 22.2) | 27.4 | 0.002 | 21.7 | 0.306 | 443 | 20.1 (19.4 to 22.5)x |
| memory | 50 x 1 | catchup | 78 | 38.5 (37.8 to 43.9) | 45.4 | 7.5 | 30.9 | 0.269 | 410 | 10.6 (9.3 to 10.9)x |
| memory | 50 x 1 | background | 81 | 32.2 (31.1 to 37.7) | 37.4 | 0.001 | 31.9 | 0.289 | 412 | 12.8 (10.9 to 13.2)x |
| memory | 500 x 10 | catchup | 75 | 44.9 (42.3 to 48.2) | 48.3 | 9.4 | 34.9 | 0.270 | 422 | 9.4 (8.8 to 10.0)x |
| memory | 500 x 10 | background | 81 | 35.8 (33.3 to 39.8) | 41.3 | 0.001 | 35.5 | 0.304 | 431 | 12.0 (10.8 to 13.0)x |

How far behind the answers were, the apply, and the writer's commit latency (alone, then with the reader):

| copy | commits/s x rows | arm | staleness p50 ms | staleness p95 ms | staleness max ms | apply p50 ms | changed rows per apply p50 | applies | writer commit p50 ms alone / with | writer commit p99 ms alone / with |
|---|---|---|---|---|---|---|---|---|---|---|
| file | 50 x 1 | catchup | 11.1 | 20.9 | 21.9 | 21.9 | 7 | 78 | 0.152 / 0.127 | 0.450 / 0.394 |
| file | 50 x 1 | background | 524 | 951 | 998 | 21.7 | 50 | 15 | 0.152 / 0.120 | 0.450 / 1.0 |
| file | 500 x 10 | catchup | 21.1 | 25.3 | 26.5 | 22.2 | 356 | 76 | 0.144 / 0.125 | 2.3 / 1.2 |
| file | 500 x 10 | background | 553 | 975 | 1013 | 31.1 | 2501 | 15 | 0.144 / 0.133 | 2.3 / 1.4 |
| memory | 50 x 1 | catchup | 0.000 | 7.3 | 8.7 | 7.5 | 7 | 78 | 0.150 / 0.123 | 0.412 / 0.488 |
| memory | 50 x 1 | background | 495 | 939 | 984 | 7.3 | 50 | 15 | 0.150 / 0.122 | 0.412 / 0.380 |
| memory | 500 x 10 | catchup | 9.4 | 13.6 | 14.7 | 9.4 | 366 | 75 | 0.144 / 0.132 | 2.3 / 2.2 |
| memory | 500 x 10 | background | 532 | 973 | 1003 | 16.8 | 2501 | 15 | 0.144 / 0.129 | 2.3 / 2.3 |

What the reader read during each arm (`rchar`, `read_bytes`, SQLite page cache misses of the store's connection, the background thread's included) and the change-log rows left at its end:

| copy | commits/s x rows | arm | read MiB | from disk MiB | SQLite page cache misses | log rows left |
|---|---|---|---|---|---|---|
| file | 50 x 1 | catchup | 2,074 | 0.00 | 459,985 | 36 |
| file | 50 x 1 | background | 2,332 | 0.00 | 517,130 | 34 |
| file | 500 x 10 | catchup | 2,105 | 0.00 | 464,720 | 3,540 |
| file | 500 x 10 | background | 2,397 | 0.00 | 526,955 | 3,260 |
| memory | 50 x 1 | catchup | 2,074 | 0.00 | 459,857 | 38 |
| memory | 50 x 1 | background | 2,332 | 0.00 | 517,052 | 34 |
| memory | 500 x 10 | catchup | 2,105 | 0.00 | 464,689 | 3,560 |
| memory | 500 x 10 | background | 2,370 | 0.00 | 523,293 | 3,350 |

| copy | reader peak RSS MiB | SQLite file MiB | DuckDB copy file MiB | copy load ms | SQLite query, no writer, ms | copy equals SQLite after the runs |
|---|---|---|---|---|---|---|
| file | 1,104 | 1,562.6 | 112.5 | 1,928 | 348 | 5 of 5 |
| memory | 1,104 | 1,561.6 | n/a (memory) | 1,230 | 337 | 5 of 5 |

Data and files (one build per run):

| item | value |
|---|---|
| rows | lineitem 6,001,215, knows 5,000,000, orders 1,500,000, memories 1,000,000, person 1,000,000, part 200,000, customer 150,000, supplier 10,000, nation 25, region 5 |
| SQLite file with indexes, DuckDB copy file, Parquet snapshot (MiB) | 1541.0, 361.3, 390.8 |
| load into SQLite, its indexes and ANALYZE, load into DuckDB (ms) | 21,277, 6,144, 5,618 |
| Parquet snapshot through the attached file (ms, median) | 8,917 |
| process RSS at the end (MiB, median): oracle, attach and Parquet arm | 578, 894 |
<!-- timed:end -->

### W2 against the break-even rule

The owner set the rule on 2026-12-01, after this run and not before it ([W2 row](../README.md#decided-on-2026-11-30)). It has two parts. Per query, the router sends a query to DuckDB only when its expected time saved over SQLite is larger than the catch-up wait it pays under writes, and otherwise keeps it on SQLite. The fixed costs stay within a budget: the copy on disk adds at most 50 percent of the SQLite file's size, and the memory and the wheel size with DuckDB are measured before M5 and reported beside it.

Read against the generated figures above, with the savings and the write cost recomputed by a script from the medians over the repetitions in `study/`:

- Time saved against the catch-up wait: 21 of the 22 analytical statements save more than the largest p50 catch-up wait of the freshness arms (22.3 ms, file copy at 500 commits/s of 10 rows). The one that does not is `mem-count`, which saves 2.0 ms (2.2 ms on SQLite, 0.266 ms on the copy), less than any arm's wait (7.5 to 22.3 ms), so under writes it stays on SQLite. The next smallest saving is `mem-top-sessions`, 31.7 ms.
- What a write pays: a one-row write transaction took 0.011 ms without the triggers and 0.017 ms with them (0.0055 ms more, from the unrounded medians), so a query that saves 1 s pays for about 180,000 one-row writes.
- Disk: the copy of every table is 361.3 MiB beside the 1541.0 MiB SQLite file, 23.4 percent more, within the 50 percent budget.
- Memory and the wheel size with DuckDB: not measured as the rule asks. They stay open until they are measured before M5.

So W2 holds on this run for time and disk, and stays open for memory and the wheel size. The catch-up waits come from one query (`mem-agent-kind`) at two write rates, and each statement's saving is measured without writes. All of it is one laptop at SF1 with DuckDB on 2 threads: it does not cover more threads, SF10, or the mini.

## Not measured

Real agent-memory traces (the workload here is synthetic); a timed run with more than two DuckDB threads; sizes above SF1 and one million rows; a Rust implementation of the copy (Python bounds it from above); a table function in DuckDB over HumemDB's own SQLite connection (the attach arm stands in for it, see section 3); DuckPGQ; DuckDB's `USING KEY` recursion on these graphs; Windows and macOS; the dialect differences on a copy rather than an attached file.
