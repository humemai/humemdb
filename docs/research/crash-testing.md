# Crash and fault testing plan

Research note, 2026-11-30, for [#18](https://github.com/humemai/humemdb/issues/18). It tests the state table and the contract of the [state note](state-and-consistency.md). The only part that has run is a process-kill loop on SQLite alone.

## Invariants

Checked after every fault, on reopening.

| id | invariant |
|---|---|
| I1 | `PRAGMA integrity_check` returns `ok` |
| I2 | every acknowledged commit is present (strict: after any fault; relaxed: after a process crash) |
| I3 | what survives is a prefix of the commit order: if commit k is present, so is every earlier one |
| I4 | no transaction is partly present (a two-table sum stays constant) |
| I5 | every derived store, after catching up, equals a fresh rebuild from SQLite (compare ordered digests) |
| I6 | a derived store whose watermark is not found in the log is rebuilt, never used |
| I7 | no query returns before-delete data after a delete was acknowledged |

I5, I6, and the `consumer.*`, `log.mid_truncate`, and `rebuild.mid` fault points below are about a derived store that is updated outside the user's transaction: a DuckDB copy or an outside vector backend. `vec1`, which the [vector note](vector-path.md) recommends first, lives inside the SQLite file and has no consumer. For it, the check after each fault is that the vector table agrees with a ledger written in the same transaction, as in that note's kill test, and that a search finds the committed rows.

## Three layers of faults

| layer | how | what it can show | what it cannot show |
|---|---|---|---|
| named fault points | a build-time feature: at a named point the process aborts when an environment variable names it | every step of the write path, deterministically, on every platform | lost unsynced writes |
| random kill | a parent sends `SIGKILL` at random times in a loop | races nobody named | lost unsynced writes: the operating system keeps the page cache |
| lost writes and I/O errors | [LazyFS](https://github.com/dsrhaslab/lazyfs), a FUSE file system that can drop writes that were not synced and inject faults, on Linux | the difference between relaxed and strict; torn writes; derived stores ahead of the source | firmware that lies about flushing; macOS and Windows behaviour |

A `kill -9` test alone passes for both durability classes and therefore says nothing about durability. It only checks atomicity.

## Fault points

Numbered as the steps of the write walk-through.

| point | location | expected state |
|---|---|---|
| `write.begin` | after `BEGIN IMMEDIATE` | old |
| `write.rows` | after the user's statements | old |
| `write.before_commit` | before `COMMIT` | old |
| `write.after_commit` | after `COMMIT`, before the caller is told | new |
| `consumer.read` | changes read, nothing applied | derived behind |
| `consumer.mid_apply` | inside the apply | derived old |
| `consumer.after_apply` | after the atomic apply | derived current |
| `log.mid_truncate` | inside the truncation transaction | old log |
| `rebuild.mid` | during a rebuild | the half-built store is never opened |
| `checkpoint.mid` | during a WAL checkpoint | SQLite recovers |

## Other faults

| fault | how | expected |
|---|---|---|
| disk full | a small file system | commit returns an error; reopen passes I1 to I4 |
| derived file truncated or bytes flipped | edit the file between runs | detected and rebuilt, or a clear error; never wrong answers |
| restored backup | copy, write, restore the copy | I6 |
| outside writer | another process updates rows with the `sqlite3` shell | I5 after catch-up |
| triggers removed | drop a log trigger | detected at open, rebuild |
| second process | open the same database twice | one owner of derived files; the other is told |

## The harness

- A driver in Rust that starts a worker process, passes a seed and a fault point, records every acknowledged commit from the worker's standard output, waits for it to die, reopens, and checks the invariants.
- The workload is the two-table transfer plus a numbered log, so that I2 to I4 need no oracle besides the acknowledged numbers.
- Every failure prints the seed and the fault point, and keeps the database directory.
- CI: all named fault points and a short random-kill loop on every pull request (target under two minutes); LazyFS and long loops nightly on Linux. macOS and Windows run the named points.

## A first run

[`commit_and_writers.py`](experiments/m0/commit_and_writers.py) is a small version of the random-kill layer on SQLite 3.54.1 alone: 100 kills in each class, with a numbered log and a running total updated in the same transaction. The results are in the [concurrency note](concurrency-and-durability.md#kill-loop).

## Not done yet

The issue asks for a first test against the placeholder crate. That is a code change in `crates/humemdb` and was outside this research pass. The first test I would write: open a database through the crate, run the transfer workload in a child process, kill it at `write.before_commit` and `write.after_commit`, and check I1, I2, and I4. It needs the minimal `Database` of [#21](https://github.com/humemai/humemdb/issues/21).
