# Analytics path: attaching the SQLite file in DuckDB, or keeping a copy

Research note, 2026-11-30, for [#10](https://github.com/humemai/humemdb/issues/10). Follow-up the same day: the [DuckDB integration note](duckdb-integration.md) measures the copy's apply cost on a six-million-row table, its memory, its freshness under writes, a Parquet snapshot, and routing. It tests the position of the [prior-art note](prior-art.md), "version 1 of the analytics path can be DuckDB attached to the SQLite file". **That position does not hold for an embedded library.**

Versions: DuckDB 2.0.1 (LTS, 2026-11-20) with its `sqlite` extension `ce0987fda4`; SQLite 3.54.1. Experiments ran on GitHub Actions runners (Ubuntu: 4 virtual CPUs, 16 GB). Times are indicative; wrong answers and lock results are not a matter of speed.

## Recommendation

1. **Never let the extension open the database file in the process that holds it with another SQLite.** In HumemDB that means: do not attach.
2. **If analytics is built, keep a DuckDB copy** fed from a trigger-filled change log, read through HumemDB's own SQLite connection, and caught up before each analytical query.
3. **Do not build it in the first release** ([product note](product-note.md)).

## 1. Two copies of SQLite in one process lose commits

The extension carries its own SQLite, statically linked: it imports no `sqlite3_*` symbol, and its version string is **3.38.1** (2022-03-12) ([raw output](experiments/m0/results/extension.txt)). On Linux and macOS, SQLite locks a file with POSIX advisory locks, and `close()` on any descriptor of a file drops **all** the process's locks on it. Each copy of SQLite only knows its own connections. [SQLite documents this](https://sqlite.org/howtocorrupt.html) as a way to corrupt a database, [DuckDB's extension page](https://duckdb.org/docs/current/core_extensions/sqlite) warns against linking multiple copies, and a DuckDB maintainer traced failures with `rusqlite` and DuckDB in one process to it in [duckdb-sqlite#82](https://github.com/duckdb/duckdb-sqlite/issues/82) (2024). It still happens.

The test ([script](experiments/m0/two_copies.py)): connection A holds a write transaction. DuckDB attaches the file read-only, counts rows, and detaches. Then a second process B tries to insert 100 rows, and A commits.

SQLite 3.54.1 and DuckDB 2.0.1 on Linux ([raw output](experiments/m0/results/two_copies_followup.txt)):

| journal mode | second reader of the file | A's locks afterwards | B | A | rows in the file afterwards (A wrote 2, B 100) |
|---|---|---|---|---|---|
| WAL | none | kept | busy | committed | A 2 |
| WAL | DuckDB in a child process | kept | busy | committed | A 2 |
| WAL | **DuckDB in the same process** | **all gone** | committed | committed | **B 100, A's rows lost** |
| WAL | **Python's `sqlite3`, same process** | **all gone** | committed | committed | **A 2, B's rows lost** |
| rollback | none | kept | busy | committed | A 2 |
| rollback | DuckDB in a child process | kept | busy | committed | A 2 |
| rollback | **DuckDB in the same process** | **all gone** | committed | disk I/O error | **A 2, B's rows lost** |
| rollback | **Python's `sqlite3`, same process** | **all gone** | committed | disk I/O error | **A 2, B's rows lost** |

A read-only attach was enough. In WAL mode both writers were told "committed", and A's rows were gone, with `integrity_check` still `ok`. With a rollback journal, B was told "committed" and its rows were gone, while A got an I/O error and its rows stayed.

The Rust program HumemDB would be (`rusqlite` 0.43.0 with its bundled SQLite 3.54.1, and DuckDB 2.0.1 with the extension) behaves the same on Linux and on macOS (arm64): the same lost rows in WAL mode and the same I/O error with a rollback journal, and no problem with DuckDB in a child process. **On Windows the second writer stayed locked out in every case**, as expected where locks belong to a file handle ([program](experiments/m0/embed/src/main.rs), raw output for [Linux](experiments/m0/results/rust_linux.txt), [macOS](experiments/m0/results/rust_mac.txt), and [Windows](experiments/m0/results/rust_win.txt)). The rule stays the same on every platform, since DuckDB's warning is not limited to one and a library cannot behave differently by platform here.

Separately, 3.38.1 is inside the range of SQLite's [WAL-reset corruption bug](https://sqlite.org/wal.html) (3.7.0 through 3.51.2), which needs two connections that write or checkpoint at the same instant. A read-write attach beside another writer is that situation.

**This is not only about DuckDB.** The last case of each mode uses no DuckDB: Python's own `sqlite3` (3.53.1) beside another SQLite (3.54.1) in one process does the same, with both copies new. A Python binding of HumemDB that bundles SQLite would be exposed whenever a user opens the same file with `sqlite3` in the same program. The promise "any SQLite tool can open the file" holds for other **processes** only, and the documentation must say so ([#19](https://github.com/humemai/humemdb/issues/19)).

## 2. Consistency of the attached file

Here the writer ran in **another process**, so locks were intact. Each of its transactions moved amounts between two tables of one million rows, keeping their combined sum constant. DuckDB ran one statement that sums both tables, again and again for 20 s ([script](experiments/m0/attach_consistency.py), [raw output](experiments/m0/results/attach_consistency.txt)).

| journal mode | DuckDB threads | queries | wrong sums | errors | writer commits | writer's longest commit | largest WAL |
|---|---|---|---|---|---|---|---|
| WAL | writer alone, 10 s | | | | 62,792 | 78 ms | 4 MiB |
| WAL | 1 | 108 | 0 | 0 | 87,240 | 1368 ms | 1028 MiB |
| WAL | 8 | 227 | **58** | 0 | 96,258 | 592 ms | 1134 MiB |
| rollback | 8 | 13 | 0 | 1 (`database is locked`) | 14,358 | 10,019 ms | none |

- **With several threads, one statement can see several states.** 58 of 227 sums were wrong, by between -1040 and +1045. One thread showed no wrong sum in 108 queries, which is an observation, not a documented guarantee.
- **The WAL grew to about 1 GiB in 20 s**, because a reader was almost always active.
- Inside an explicit DuckDB transaction, a second read did not see a commit made after the first one, and a read after `COMMIT` did. A table and a column added by another process were visible without attaching again.

A second run wrapped every query in `BEGIN` and `COMMIT` ([raw output](experiments/m0/results/attach_consistency_followup.txt)):

| DuckDB threads | explicit transaction | queries in 20 s | wrong sums | largest WAL |
|---|---|---|---|---|
| 1 | yes | 85 | 0 | 2051 MiB |
| 8 | yes | 38 | 0 | 2212 MiB |
| 8 | no | 172 | **82** | 1594 MiB |

So an explicit transaction gave consistent answers in this run, with far fewer queries finished and a larger WAL. I found no documentation that promises it.

## 3. Speed

Medians of five runs after one untimed run, DuckDB with 4 threads ([script](experiments/m0/scan_speed.py), [raw output](experiments/m0/results/scan_speed.txt)). The SQLite file has primary keys and indexes on `lineitem(l_orderkey)` and `memories(session_id, ts)`. `memories` is a synthetic table of one million rows.

| query (ms) | DuckDB native copy | DuckDB on the attached file | SQLite | attached / native |
|---|---|---|---|---|
| TPC-H SF1 Q1 | 31.37 | 747.62 | 3304.68 | 23.8x |
| TPC-H SF1 Q6 | 9.88 | 307.49 | 560.73 | 31.1x |
| TPC-H SF1 Q5 | 24.62 | 613.47 | 782.81 | 24.9x |
| memories: group by agent and kind | 6.17 | 91.94 | 404.95 | 14.9x |
| memories: 20 newest of one session | 1.99 | 1.44 | 0.01 | 0.7x |
| memories: one row by id | 0.48 | 0.86 | under 0.01 | 1.8x |

Attaching is faster than SQLite on the large aggregates (1.3 to 4.4 times) and 15 to 31 times slower than a native copy. For lookups, SQLite wins by two orders of magnitude (200 random ids: 0.007 ms against 0.629 native and 0.843 attached). File size: 1258 MiB as SQLite, 377 MiB as DuckDB. Copying through the attach took 4943 ms for `lineitem` (6,001,215 rows) and 471 ms for `memories`.

## 4. The cost of a maintained copy

[`capture.py`](experiments/m0/capture.py), [raw output](experiments/m0/results/capture.txt). 200,000 base rows; half inserts, half updates; three runs each.

| capture on the writer | `synchronous` | rows per transaction | time relative to none |
|---|---|---|---|
| triggers into a log table | NORMAL | 2 | 1.50x |
| triggers into a log table | NORMAL | 500 | 1.04x |
| triggers into a log table | FULL | 2 | 1.48x (runs spread widely) |
| session extension | NORMAL | 2 | 1.14x |
| session extension | NORMAL | 500 | 1.03x |
| session extension | FULL | 2 | 1.84x |

The trigger log here stores only the operation and the row id. The log in the [state note](state-and-consistency.md) also carries a random token per transaction, whose cost is not measured. Applying it means reading the changed rows and, in one DuckDB transaction, deleting and inserting them into a 200,000-row copy:

| changed rows | apply, no index | apply, unique index on id |
|---|---|---|
| 1 | 2.7 ms | 2.9 ms |
| 100 | 4.2 ms | 4.5 ms |
| 10,000 | 34.3 ms | 40.5 ms |

The first copy of the 200,000 rows took 259 ms, and the copy equalled the source (row count and sum) after the runs. These times come from Python; they bound the Rust cost loosely. The apply cost on a large table, the memory of the copy, and deletes at scale are not measured.

Triggers are recommended over the session extension although they cost more on small transactions: they also record writes by other programs ([state note](state-and-consistency.md)), and the Rust `session` feature needs `bindgen` at build time.

## Options

| option | safe locks | one state per query | speed on aggregates | verdict |
|---|---|---|---|---|
| A. attach in the same process | **no** | no with several threads | 15 to 31 times slower than native | rejected |
| B. attach from a child process | yes | observed only with one thread or an explicit transaction | as A, one thread slower | rejected for the library: a second process, an unproven guarantee, WAL growth |
| C. copy fed by a change log | yes, DuckDB never opens the file | yes, each apply is one transaction | native | **recommended** when analytics is wanted |
| D. a DuckDB table function over HumemDB's own connection | yes | yes, one SQLite read transaction | about SQLite's own in a proxy measurement (below) | not worth building for speed |

### A proxy for option D

In Rust, one million memory rows, 4 DuckDB threads, medians of five, milliseconds (raw output linked in section 1):

| step | Linux | macOS | Windows |
|---|---|---|---|
| aggregate on a DuckDB native table | 8.9 | 12.0 | 6.7 |
| aggregate on the attached file | 309.7 | 288.3 | 120.2 |
| the same aggregate in SQLite | 419.3 | 573.0 | 380.6 |
| read 3 columns over the application's own connection and append them to DuckDB | 423.8 | 592.4 | 439.2 |
| the same with 5 columns (a full copy of the table) | 839.7 | 1005.5 | 788.5 |

A table function would differ from the appender on the DuckDB side, so this is only a proxy. It suggests that option D is no faster than asking SQLite.

## What would change the recommendation

- The extension linking the host's SQLite instead of its own, and documented single-snapshot scans.
- A measurement on the benchmark host showing that option D is fast enough at the sizes agents reach.
- A workload that never needs analytics, in which case nothing here is built.

## Not measured

Real agent-memory traces; sizes above one million memory rows; the memory the copy takes; the same experiments on the benchmark host.
