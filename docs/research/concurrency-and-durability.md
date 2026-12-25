# Concurrency and durability classes

Research note, 2026-11-30, for [#13](https://github.com/humemai/humemdb/issues/13) and [#17](https://github.com/humemai/humemdb/issues/17). A proposed design, with small measurements on SQLite 3.54.1 and DuckDB 2.0.1.

**About the numbers.** They come from [`commit_and_writers.py`](experiments/m0/commit_and_writers.py) on a GitHub Actions Ubuntu runner (4 virtual CPUs, virtual disk), [raw output](experiments/m0/results/commit_and_writers.txt). Sync counts do not depend on the machine. Times and rates do, strongly: use them to compare rows of one table, nothing else. The stress test on the benchmark host has not run.

## Design in one picture

| part | proposal |
|---|---|
| writer | one thread owns the only read-write connection; requests wait in a bounded queue |
| transaction start | always `BEGIN IMMEDIATE` |
| batching | take what is already queued (up to a limit), run each request in its own `SAVEPOINT`, one `COMMIT`; no waiting to fill a batch |
| acknowledgement | after `COMMIT` returns; a failed request rolls back its savepoint only, a failed `COMMIT` fails the whole batch |
| explicit user transaction | takes the writer alone, with a time limit |
| readers | a pool of read-only connections; one read transaction per query; never upgraded to a write. While one thread has run all the statements of a handle, a plain SQL read goes to the writer's connection instead, since a reader's page cache is emptied by every commit and it then reads and checksums its pages again (#713). The first statement of a second thread, a read or a write, ends that for the life of the handle, and reads go to the readers as above, so a read never holds up another thread's write |
| long reads | interrupted after a configurable limit; no cursor keeps a snapshot open indefinitely |
| checkpoints | automatic checkpoint (4,000 pages, before [#911](https://github.com/humemai/humemdb/issues/911) 1,000) stays on; a WAL size limit triggers a blocking `wal_checkpoint(TRUNCATE)` between batches and reports if it fails; WAL size is visible to the user |
| busy | `busy_timeout` on every connection (default 5 s); a typed error that says how long it waited |
| other processes | allowed, correct through SQLite's locks, with no fairness promise; only one process owns derived stores |
| library version | refuse SQLite older than 3.51.3 |
| one copy of SQLite | no second SQLite library on the same file inside the process ([analytics note](analytics-path.md)) |

## Why each choice

### One writer, immediate transactions

A deferred transaction that reads and then writes after someone else committed fails at once with `SQLITE_BUSY_SNAPSHOT` (extended code 517). The 5 s busy timeout was not applied: it returned after 0.0 ms. With `BEGIN IMMEDIATE` in one writer and readers that never write, this error cannot occur.

### Waiting in a queue instead of on the file lock

Several processes writing one file for 5 s each, one row per commit, `busy_timeout` 5 s:

| class | writer processes | commits/s | p50 ms | p99 ms | max ms | commits per process, fewest to most |
|---|---|---|---|---|---|---|
| relaxed | 1 | 39,708 | 0.011 | 0.02 | 108 | 198,539 |
| relaxed | 4 | 71,087 | 0.013 | 0.03 | 2272 | 69,860 to 117,613 |
| relaxed | 8 | 68,819 | 0.013 | 0.03 | 1762 | 21,817 to 54,612 |
| strict | 1 | 8,189 | 0.079 | 0.26 | 108 | 40,945 |
| strict | 4 | 8,476 | 0.080 | 0.25 | 3971 | 5,806 to 16,524 |
| strict | 8 | 9,088 | 0.079 | 0.26 | 3849 | 1,169 to 17,569 |

No busy error occurred, but the worst waits approach the 5 s timeout and one process got 15 times as many commits as another (strict, 8). The busy handler polls; it is not a queue. Inside one process, HumemDB should queue writes itself.

### Batching

One writer thread, batches formed in advance, so this is an upper bound on what batching concurrent requests can give:

| class | requests per commit | requests/s | commit p50 ms | commit p99 ms |
|---|---|---|---|---|
| relaxed | 1 | 42,233 | 0.012 | 0.02 |
| relaxed | 8 | 143,126 | 0.026 | 0.05 |
| relaxed | 64 | 180,864 | 0.150 | 0.30 |
| strict | 1 | 9,291 | 0.085 | 0.28 |
| strict | 8 | 53,462 | 0.109 | 0.68 |
| strict | 64 | 124,032 | 0.253 | 4.58 |

### Checkpoints and long readers

| 20,000 small commits | WAL size | `wal_checkpoint(TRUNCATE)` returned (busy, log frames, checkpointed) | size after |
|---|---|---|---|
| no reader | 4 MiB | (0, 0, 0) | 0 MiB |
| one read transaction held open | 87 MiB | (1, 22159, 0) | 87 MiB |

The [SQLite WAL page](https://sqlite.org/wal.html) says that with always at least one active reader no checkpoint can complete and the WAL grows without bound. In the [analytics experiment](analytics-path.md), back-to-back analytical queries on the attached file grew the WAL to about 1 GiB in 20 s.

Later finding, 2026-11-30: Litestream holds a long read transaction to stop other processes from checkpointing, so beside it the blocking truncating checkpoint planned above can be expected to report busy (inferred, not run; [engine prior work](engine-prior-work.md#6-keeping-a-second-store-in-step-with-sqlite)).

### Version floor

The same page describes a "WAL-reset" bug that can corrupt a database when two connections write or checkpoint at the same instant, present from 3.7.0 through 3.51.2 and fixed in 3.51.3. `rusqlite` 0.43.0 bundles 3.54.1. A build against a system SQLite must check the version at open.

## Durability classes

The names follow [MMDBBench](https://github.com/humemai/mmdbbench/blob/main/docs/methodology.md): relaxed does not wait for the disk at commit, strict does.

| | relaxed (the default) | strict (explicit) |
|---|---|---|
| SQLite setting | WAL, `synchronous=NORMAL` | WAL, `synchronous=FULL`; on macOS also `fullfsync=ON` |
| when a commit returns | the data is with the operating system | the data has been synced to the device, as far as the device honours it |
| process crash | nothing acknowledged is lost | nothing acknowledged is lost |
| operating system crash or power loss | the newest commits may be lost; the database stays consistent | nothing acknowledged is lost |
| derived stores | never waited for; may be behind, never partial; rebuilt if ahead | same |
| change log | commits and is lost together with its rows | same |

`fullfsync` is off by default and only matters on Apple systems ([pragma documentation](https://sqlite.org/pragma.html#pragma_fullfsync)). Without it, strict on macOS does not mean what the table says.

**Decision: the default is relaxed.** Changed 2026-12-08 by the owner: `synchronous=FULL` as the default is too harsh. This replaces the decision of 2026-12-02 (strict as the default), which rested on the server databases (SQLite in rollback mode, DuckDB, and PostgreSQL wait for the disk). The survey below shows that the SQLite users who run WAL set `NORMAL`, and SQLite's own documentation calls it a good choice for most applications in WAL mode. Strict stays an explicit setting, per handle. The benchmark keeps comparing like with like in both classes.

**The loss window, plainly.** A process crash loses nothing: the commit is in the operating system's cache when it returns. A power cut or an operating system crash can lose the commits since the last sync of the log, which `NORMAL` makes at a checkpoint (normally every 4,000 pages of log, about 16 MiB, and later while a long read holds the log back; up to 0.6.0 every 1,000, about 4 MiB), and never corrupts the file. The lost commits are the newest ones, in order: the file holds a prefix of the commits. In the power-cut test (60 cuts, a run of 20 commits each) 43 runs lost acknowledged commits, at most 13 of the 20, and every file passed `integrity_check` with every other invariant intact. For a commit that must survive a power cut, open the handle strict.

### What a commit costs

200 and 1,200 single-row commits under `strace`, and three untraced runs of 1,000 commits:

| engine and setting | syncs per commit | commit p50 ms (three runs) | commit p99 ms (three runs) |
|---|---|---|---|
| SQLite `synchronous=OFF` | 0.000 | 0.011, 0.011, 0.011 | 0.024, 0.024, 0.025 |
| SQLite `synchronous=NORMAL` | 0.003 | 0.011, 0.011, 0.011 | 0.024, 0.025, 0.028 |
| SQLite `synchronous=FULL` | 1.003 | 0.261, 0.234, 0.213 | 1.121, 2.292, 0.874 |
| DuckDB 2.0.1, defaults | 1.000 | 0.650, 0.649, 0.644 | 4.289, 4.382, 5.185 |

The small remainder under `NORMAL` is checkpoints.

### What each derived store adds

| store | promise at commit | its own syncs |
|---|---|---|
| analytical copy (DuckDB) | none; caught up before a query reads it | DuckDB syncs once per transaction by default. 2.0.1 has an `fsync_mode` setting (`STANDARD`, `NONE`, `FULL`); its description warns that `NONE` may corrupt the file after an operating system crash. For a rebuildable copy, prefer an in-memory database, or apply in batches |
| vector index outside SQLite | none; caught up before a query reads it | persist at its own pace with its watermark |
| vector index inside SQLite (vec1) | same transaction as the rows | none |

So the strict class costs one sync per commit in SQLite, and derived stores add no sync to the commit path.

## Defaults of other SQLite users

Read on 2026-12-08, from the pages and source files linked. The question: what do the established users of SQLite set when they open a file, beyond SQLite's own defaults?

| source | `synchronous` | `busy_timeout` | `journal_size_limit` | `cache_size` | `mmap_size` | `temp_store` | `foreign_keys` |
|---|---|---|---|---|---|---|---|
| SQLite's own defaults ([pragma](https://sqlite.org/pragma.html)) | `FULL` for a rollback journal; no value named for WAL | no default (0) | -1 (no limit) | -2000 (2 MiB) | build default (0) | build default (file) | OFF |
| Rails 7.1 and later ([`sqlite3_adapter.rb`](https://github.com/rails/rails/blob/main/activerecord/lib/active_record/connection_adapters/sqlite3_adapter.rb)) | `NORMAL`, with `journal_mode=WAL` | from the `timeout` option, otherwise none | 64 MiB | 2000 pages | 128 MiB | not set | ON |
| PocketBase ([`db_connect.go`](https://github.com/pocketbase/pocketbase/blob/master/core/db_connect.go)) | `NORMAL`, with WAL | 10 s | 200,000,000 bytes | -32000 (about 32 MiB) | not set | `MEMORY` | ON |
| Litestream ([tips](https://litestream.io/tips/)) | `NORMAL`: "`fsync()` runs only when the WAL fills and checkpoints" | 5 s | not named | not named | not named | not named | not named |
| Android ([`SQLiteDatabase`](https://developer.android.com/reference/android/database/sqlite/SQLiteDatabase)) | documents `NORMAL` as "a good choice for most applications running in WAL mode"; the page does not name the default it applies | not named | not named | not named | not named | not named | not named |
| Django ([databases](https://docs.djangoproject.com/en/5.1/ref/databases/)) | not set; its example of `init_command` raises it to `FULL` | the driver's timeout (5 s in Python's `sqlite3`) | not set | not set | not set | not set | ON (Django turns it on itself) |

Server databases, for contrast. All three wait for the disk at each commit by default, and all three document a way to stop waiting: PostgreSQL `synchronous_commit` is `on`, and `off` risks losing the newest transactions "but the database state will be just the same as if those transactions had been aborted cleanly" ([documentation](https://www.postgresql.org/docs/current/runtime-config-wal.html)); MySQL `innodb_flush_log_at_trx_commit` is `1`, and `2` flushes once per second ([documentation](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html)); DuckDB syncs at each commit (measured above, 1.000 per commit) and has `fsync_mode` since 2.0. Servers are not embedded files: the question here is the SQLite users, and a WAL file of SQLite gives the same safety against corruption in `NORMAL` that PostgreSQL gives with `synchronous_commit=off`. libSQL and Turso: no page that documents pragma defaults was found, so nothing is claimed for them.

What SQLite itself says for WAL: "WAL mode is always consistent with synchronous=NORMAL, but WAL mode does lose durability", and "with PRAGMA synchronous set to NORMAL, the checkpoint is the only operation to issue an I/O barrier" ([WAL](https://sqlite.org/wal.html), section 2.3). A transaction "might rollback following a power failure or hard reset".

### What HumemDB sets, and why

| pragma | value | reason |
|---|---|---|
| `journal_mode` | `WAL` | needed for the readers beside the one writer; a change is refused |
| `synchronous` | `NORMAL` (strict: `FULL`, plus `fullfsync` and `checkpoint_fullfsync` on macOS) | Rails, PocketBase, and Litestream agree, and SQLite's documentation recommends it for WAL; the cost is the loss window above |
| `foreign_keys` | `ON` | a declared foreign key is enforced, as in PostgreSQL, Django, Rails, and PocketBase; this changes what a write does on the user's own tables, so it is a decision and not a speed setting. It checks new writes only: a file with rows that already break a key still opens and reads (test `foreign_keys.rs`), and the error names the fix. Kept from #176 |
| `busy_timeout` | 5 s | Litestream's value, Python's default, and between the other users; unchanged |
| `wal_autocheckpoint` | 4,000 pages (SQLite's own is 1,000) | the commit that reaches the limit also copies the log into the database file, and it is among the slowest. In three runs, 4,000 pages lowered the 99th percentile of small commits by 31 to 48% and the total time at `relaxed` by about a third. What it costs: opening after a kill takes 4 to 6 ms longer, the log file grows to about 16 MiB and not 4, and at `relaxed` a power cut can lose the commits of normally up to 4,000 pages of log and not 1,000. The rule set before the runs asked for a time to open that is not clearly worse, so this is an exception to it, made on purpose ([#911](https://github.com/humemai/humemdb/issues/911), [results](../../bench/wal-autocheckpoint/results/20261225-summary.md)) |
| `journal_size_limit` | 64 MiB | Rails 64 MiB, PocketBase 200 MB: after a checkpoint the log file is cut back, so one large transaction does not leave a large file for good. In a `Database` that uses the analytical copy (feature `analytics`) there is no limit while the copy is set up: cutting a log of 2 GB back took one write 0.2 s or more, so the log file keeps its peak size until the copy is given up or the last connection closes. After a give-up it goes back to 64 MiB in steps: each restart of the log cuts 128 MiB at most, because one cut of 1.1 GB took one write 93 ms ([#849](https://github.com/humemai/humemdb/issues/849)). The steps follow what this `Database` has seen: it notices that another process gave the copy up only when it next looks at the copy itself, and with several processes one cut can be larger than 128 MiB. A value the caller sets stays on the writer. No effect on an answer |
| `cache_size` | -32768 (32 MiB per connection) | PocketBase -32000; SQLite's 2 MiB evicts early on a table of any size. No effect on an answer; memory grows only with what is read. A connection that runs a vector search raises it to hold the vectors of the indexes (1 GiB at most, never lowered): a flat scan reads every vector, and a smaller cache reads and checks the pages again on each search (#578) |
| `mmap_size` | 0 (off) | Rails sets 128 MiB, but HumemDB keeps a checksum on every page and the checksum VFS answers every memory-mapped fetch with "none" (`cksmFetch` in `crates/humemdb/cksumvfs/cksumvfs.c`), so SQLite falls back to `xRead`, which verifies the page. The setting would do nothing on a file with checksums, and on a file without them it would give up the error return: SQLite documents that "an I/O error on a memory-mapped file cannot be caught", it "causes a signal" that ends the process ([mmap](https://sqlite.org/mmap.html)) |
| `temp_store` | SQLite's (file) | only PocketBase sets `MEMORY`; a large sort in memory is not bounded, so no consensus |
| `recursive_triggers` | `ON` | the triggers of a search index need it (#243); not a survey item |

## Kill loop

100 times per class, a writer process was killed with `SIGKILL` at a random moment while committing a log row and a running total in one transaction.

| class | kills | commits in total | broken invariant | acknowledged commit lost | committed but not yet acknowledged |
|---|---|---|---|---|---|
| relaxed | 100 | 74,229 | 0 | 0 | 51 |
| strict | 100 | 7,531 | 0 | 0 | 97 |

This covers process crashes only: neither class loses an acknowledged commit then. The classes differ after a power cut, which the lost-write layer of the [testing plan](crash-testing.md) tests against each class's own promise. The last column is real: a caller can lose the answer to a commit that happened.

## Stress test plan for the benchmark host

| axis | values |
|---|---|
| writer threads in one process | 1, 4, 16, 64 |
| writer processes | 1, 2, 8 |
| readers | 0, 8, 32 short readers; one reader held for 60 s |
| rows per request | 1, 100 |
| class | relaxed, strict |

Record requests per second, p50, p99, p99.9, and maximum latency, busy errors, requests per writer (fairness), WAL size over time, and checkpoint results. Pass conditions: no wrong or partial read; no busy error from HumemDB's own writers; the WAL returns below its limit after the long reader ends; the maximum wait of an in-process writer is bounded by queue length, not by luck. Three repetitions per cell, on one host, run through the host's queue.

## Open points

- The queue limit, batch limit, WAL limit, and read time limit need values from the stress test.
- An asynchronous Rust API on top of a writer thread belongs to [#19](https://github.com/humemai/humemdb/issues/19).
