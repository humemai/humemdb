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
| readers | a pool of read-only connections; one read transaction per query; never upgraded to a write |
| long reads | interrupted after a configurable limit; no cursor keeps a snapshot open indefinitely |
| checkpoints | automatic checkpoint (1,000 pages) stays on; a WAL size limit triggers a blocking `wal_checkpoint(TRUNCATE)` between batches and reports if it fails; WAL size is visible to the user |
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

| | relaxed | strict (recommended default) |
|---|---|---|
| SQLite setting | WAL, `synchronous=NORMAL` | WAL, `synchronous=FULL`; on macOS also `fullfsync=ON` |
| when a commit returns | the data is with the operating system | the data has been synced to the device, as far as the device honours it |
| process crash | nothing acknowledged is lost | nothing acknowledged is lost |
| operating system crash or power loss | the newest commits may be lost; the database stays consistent | nothing acknowledged is lost |
| derived stores | never waited for; may be behind, never partial; rebuilt if ahead | same |
| change log | commits and is lost together with its rows | same |

`fullfsync` is off by default and only matters on Apple systems ([pragma documentation](https://sqlite.org/pragma.html#pragma_fullfsync)). Without it, strict on macOS does not mean what the table says.

**Open decision: the default.** Recommended: **strict**, chosen per database at open and reported by an introspection call, with relaxed as an explicit setting. SQLite, DuckDB, and PostgreSQL all wait for the disk by default; an agent's memory writes come a few per turn, where the measured cost (below, a median of about 0.2 ms against 0.01 ms on a runner disk) is unlikely to be noticed; and a safe default that is too slow is found at once, while an unsafe one is found after a power cut. The benchmark keeps comparing like with like in both classes, whatever the library defaults to. The case for relaxed: bulk ingestion by a program that has not read the documentation is much faster. Choosing per commit is possible in SQLite (`synchronous` can be changed between transactions) but not recommended at first, because one more mode multiplies the crash tests.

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

## Kill loop

100 times per class, a writer process was killed with `SIGKILL` at a random moment while committing a log row and a running total in one transaction.

| class | kills | commits in total | broken invariant | acknowledged commit lost | committed but not yet acknowledged |
|---|---|---|---|---|---|
| relaxed | 100 | 74,229 | 0 | 0 | 51 |
| strict | 100 | 7,531 | 0 | 0 | 97 |

This covers process crashes only. It cannot tell the two classes apart, which needs the lost-write layer of the [testing plan](crash-testing.md). The last column is real: a caller can lose the answer to a commit that happened.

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
