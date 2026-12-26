# Crash and fault testing plan

Research note, 2026-11-30, for [#18](https://github.com/humemai/humemdb/issues/18). It tests the state table and the contract of the [state note](state-and-consistency.md). What has run, on 2026-12-01: a process-kill loop on SQLite alone, and the first test against the `humemdb` crate, the random-kill layer and the named points the public API reaches (see [A first run](#a-first-run)).

## Invariants

Checked after every fault, on reopening.

| id | invariant |
|---|---|
| I1 | `PRAGMA integrity_check` returns `ok` |
| I2 | every acknowledged commit is present (strict: after any fault; relaxed, the default: after a process crash; after a power cut or an operating system crash at most the newest commits are missing, at most the commits of the run that was cut, and I1, I3 to I6 hold as in strict) |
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
| `consumer.read` | changes read, nothing applied | derived behind (not a point: the read of the log changes nothing, so it is the same file state as before the catch-up) |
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
| outside writer | another process updates rows with the `sqlite3` shell | refused by name with the fix, or the file's answer (#158); I5 after catch-up waits for the derived copy |
| triggers removed | drop a log trigger | detected at open, rebuild |
| second process | open the same database twice | one owner of derived files; the other is told |

## The harness

- A driver in Rust that starts a worker process, passes a seed and a fault point, records every acknowledged commit from the worker's standard output, waits for it to die, reopens, and checks the invariants.
- The workload is the two-table transfer plus a numbered log, so that I2 to I4 need no oracle besides the acknowledged numbers.
- Every failure prints the seed and the fault point, and keeps the database directory.
- CI: all named fault points and a short random-kill loop on every pull request (target under two minutes); LazyFS and long loops nightly on Linux. macOS and Windows run the named points.

What is built so far follows this, with two changes: the worker records each acknowledged commit in a side log file, written only after `transaction` returned `Ok`, and uses its standard output for phase markers; and the named points are places in the worker around the public API, not a build-time feature of the crate.

## A first run

### On SQLite alone

[`commit_and_writers.py`](experiments/m0/commit_and_writers.py) is a small version of the random-kill layer on SQLite 3.54.1 alone: 100 kills in each class, with a numbered log and a running total updated in the same transaction. The results are in the [concurrency note](concurrency-and-durability.md#kill-loop).

### Against the crate

[`bench/crash`](../../bench/crash) (the crate `humemdb-crash`, never published) runs the random-kill layer, and the named points that the public API reaches, against the `humemdb` crate as built: its bundled SQLite 3.54.1, WAL, `synchronous` = 2 (FULL, the build default), and FTS5 and `vec1` built in.

- **Workload.** A worker process opens a `Database` on a file and runs seeded write transactions through `Database::transaction`. From 2026-12-02 the odd commits write in Cypher (`CREATE` of the ledger row, then `CREATE`, `SET`, or `DELETE` of the `doc` row, then one `SET` of both accounts) and the even ones in SQL, with the same checks, so that a kill lands in a Cypher write program as often as in SQL; the full-text and vector indexes are kept by HumemDB's triggers under both. The runs in the table below are from before that. Each appends its number to a ledger table, inserts, updates, or deletes a row of `doc`, and moves an amount between two of eight accounts. The text of `doc` has a full-text index and its vector a vector index, both made by HumemDB's own `CREATE FULLTEXT INDEX` and `CREATE VECTOR INDEX` and kept in sync by their triggers. The writes are SQL: Cypher has no writes yet (M4). The vector column holds JSON array text, which is what `CREATE VECTOR INDEX` reads today; the BLOB column of the Decided row comes with the database layer.
- **Acknowledgement.** The worker appends the commit number to a side log only after `transaction` returned `Ok`, and writes a marker line to its standard output before each phase, so the driver knows where each kill landed.
- **Kills.** The driver kills the worker with `SIGKILL`, in turn in seven classes. Four are named points where the worker waits: `write.begin` after `BEGIN IMMEDIATE`, `write.rows` after the row write and before the transfer, `write.before_commit` at the end of the block, and `write.after_commit` after `Ok` and before the acknowledgement. Three are random times: up to 1.5 ms after the block ended (`kill.commit`, inside or after `COMMIT`), up to 1.5 ms after a `PRAGMA wal_checkpoint(TRUNCATE)` started (`kill.checkpoint`; the worker runs one every 16 commits), and up to 40 ms after the worker opened the file (`kill.random`).
- **Checks.** After each kill the driver reopens the file through the crate and checks I1 (`PRAGMA integrity_check`), I2 (every acknowledged commit is present), and I3 (the ledger holds commits 1 to n). It checks that at most one commit is present that was never acknowledged, and that a named point leaves exactly the commits the table of fault points expects (old before `COMMIT`, new after). For I4, the ledger, every row of `doc`, and the balances must equal a replay of the workload up to the last commit present, so no transaction is partly there. For FTS5: `integrity-check` against the external content, a search for each row's own word that finds that row only, and no hit for the word of a deleted or replaced text (I7). For `vec1`: each row's vector is its own nearest neighbour at distance 0, and a search for all rows finds exactly the rows present (I7). Every word ever written is searched again every 50 kills and at the end.
- **The checks bite.** A second test damages a good file by hand, one damage at a time: a vector taken out of the index, a text taken out of the full-text index, half a transfer, a row write without its ledger row, an acknowledged commit that is not there, and a hole in the ledger. Each one fails its check.

CI runs the short version in `cargo test --workspace` on every pull request, a fixed seed and 20 kills in each class. The long version runs each night in [`crash.yml`](../../.github/workflows/crash.yml), 3000 kills of a release build with a new seed, and by hand: `cargo run --release -p humemdb-crash -- run --kills 3000` prints a JSON report with the seed (`--seed`, `--dir`, and `--keep` to choose them), exits 1 on a broken invariant, and keeps the directory with the database, the side log, and the worker's last error. `HUMEMDB_CRASH_KILLS` and `HUMEMDB_CRASH_SEED` change the size and seed of the test.

Two runs on 2026-12-01, on the laptop's four low-power cores at the lowest priority (so the seconds are not a speed figure). The counts of random kills depend on timing and change from run to run with the same seed; the named points do not.

| run | build | seed | kills | commits | committed, never acknowledged | checkpoints completed | broken invariant | seconds |
|---|---|---|---|---|---|---|---|---|
| the CI test | debug | 18 | 140 | 818 | 49 | 29 | 0 | 13.7 |
| long | debug | 20261201 | 3,000 | 17,498 | 1,099 | 609 | 0 | 329.7 |

Where the kills of the long run landed, from the last marker the worker wrote ("commit, kept": killed after the block, and the commit was there on reopen; "commit, rolled back": it was not):

| class | kills | landed |
|---|---|---|
| `write.begin` | 429 | at the point: 429 |
| `write.rows` | 429 | at the point: 429 |
| `write.before_commit` | 429 | at the point: 429 |
| `write.after_commit` | 429 | at the point: 429 |
| `kill.commit` | 428 | commit, kept: 350; commit, rolled back: 78 |
| `kill.checkpoint` | 428 | checkpoint: 428 |
| `kill.random` | 428 | commit, kept: 321; commit, rolled back: 83; transaction: 19; between commits: 5 |

0 broken invariants in 3,140 kills: no acknowledged commit was lost, no transaction was partly present, and the full-text and vector indexes agreed with the rows after every kill. The commits that happened without the caller being told are allowed, as in the SQLite-alone loop. Like that loop, this covers a process crash only: the operating system keeps the page cache, so it checks atomicity and recovery, not what a power cut does.

### Power cuts

`bench/crash/src/cut.rs` is a SQLite VFS that wraps the default one and is registered as the default of the process, so the crate opens its files through it unchanged. It watches the database file and the write-ahead log and keeps, for each, the writes and truncations since the last `fsync` with the bytes they replaced. At a chosen write, sync, or truncation (the cut) every later change to a file fails, which ends the worker as a dead process would. With the connections closed, `power_cut` rewrites each file to the last synced image and then keeps some of the later work, in 512-byte sectors, by one of four modes picked from the seed: none, all, a random subset of sectors, or the first k in write order. That is the model of SQLite's own crash tests (a sector is written whole or not at all, and sectors are not ordered), and a disk can do any of it. Then `check` runs I1 to I4 and the index checks, with I2 strict: the worker acknowledges a commit only after `transaction` returned, which is after the sync of `synchronous` = FULL, so every acknowledged commit must be there. The run needs no root, no FUSE, and no second process; the short run is the test `power` of `cargo test`, and the job that runs every six hours does 3000 cuts with the clock as the seed (`.github/workflows/crash.yml`).

To show that the checks bite, a second test turns on a disk that reports a sync done and keeps the data in its cache (`lie_about_sync`); the first cut loses an acknowledged commit and `check` fails with I2.

Result, 2026-12-03: 3 seeds of 2,000 runs (5,999 of the 6,000 reached their cut; every run is cut at a random one of the roughly 410 writes, syncs, and truncations of 20 commits, with a checkpoint among them), 0 broken invariants: no acknowledged commit was lost, no file failed `integrity_check`, no transaction was partly present, and the full-text and vector indexes agreed with the rows after every cut. 0 bugs found.

### Each class against its own promise

Changed 2026-12-08 (#434), when the default became relaxed. The worker takes the class (`--durability strict|relaxed`, `WorkerArgs.durability`), and each test checks the promise of its class:

| test | strict | relaxed (the default) |
|---|---|---|
| random kills (`tests/crash.rs`) | no acknowledged commit lost | no acknowledged commit lost |
| power cuts (`tests/power.rs`) | no acknowledged commit lost, and a lying disk is caught | `integrity_check` passes, the commits are a prefix, none that an earlier check saw is gone, no transaction is partly present, the indexes agree; the newest acknowledged commits may be missing, at most the 20 of the run that was cut (`check_relaxed`) |
| I/O errors, failed syncs (`tests/errors.rs`, `tests/fsyncgate.rs`) | no acknowledged commit lost | not run: they test what a failed sync costs an acknowledged commit, which relaxed does not promise |

The numbers of the power-cut run of 2026-12-03 below were measured with every commit synced, which is now the strict class and not the default. On 2026-12-08 the same run in the relaxed class (60 cuts, seed 158) had 43 runs lose acknowledged commits, at most 13, and no broken invariant.

### I/O errors

The same shim can fail an operation and let the process live (`cut::fail`): from the nth write, sync, or truncation of the database file or the log, `count` operations (1, or up to 6 in a row, a disk that goes away and comes back) return an I/O error, and a failing write has written nothing or, half of the runs, its first half. The worker (`keep_going`) does not stop at a failed commit or checkpoint: it counts the failure, reads the ledger and the rows again through the same `Database` handle, and carries on with the next commit. A handle whose view differs from the file then fails at once, because the next commit asserts on the rows it expects. Half of the runs end in a power cut with the error's leavings in the files. After each run, `check`: the failed commit may be present (the one in flight) or absent, every acknowledged one is present, no transaction is partly present, the indexes agree.

Result, 2026-12-03: 3 seeds of 2,000 runs, each with an error somewhere in 20 commits (10,798 commits or checkpoints reported failed, 3,000 runs followed by a power cut), 0 broken invariants. 0 bugs found. The test is `bench/crash/tests/errors.rs`; the nightly job runs it with the power cuts.

A failed sync that loses its pages is the case the first model does not make (`bench/crash/tests/fsyncgate.rs`). The model above keeps the writes of a failed sync and lets the next sync flush them, as a disk that only had a hiccup would. Linux does not: after a failed `fsync` it marks the dirty pages clean, the process still reads what it wrote, the next `fsync` reports success, and the data never reached the disk (PostgreSQL's "fsyncgate", 2018). `cut::fail_syncs` with `forget` does that to the database file and the log: the writes of a failed sync stay readable and are taken back at the power cut, unless a later write replaced the page. Expected, defined first: a commit whose sync failed returns an error and is not acknowledged, the same handle goes on, and after the cut every acknowledged commit is present, the commits are a prefix, no transaction is partly present, the indexes agree, and `integrity_check` passes. Result, 2026-12-07: 3 seeds of 1,000 runs (a failed sync somewhere in 20 commits and a checkpoint, 1 to 3 syncs in a row, then a power cut), 0 broken invariants. 0 bugs found.

Read errors are the other half: `bench/crash/tests/reads.rs` makes each read of the database file or the log fail in turn (1, or 4 in a row), while a fresh `Database` opens the file and answers nine queries (SQL, Cypher, full-text search through the FTS5 table and through `db.index.fulltext.queryNodes`, vector search through `vec1` and through `db.index.vector.queryNodes`). Each answer must be an error or exactly the answer of the run without a fault, so that an empty result for a read that failed would show. A fresh handle on this file makes 41 reads (after 1,500 commits); every one failed in turn gave an error to some caller (41 errors at width 1, 135 at width 4), the other answers matched (288 and 194), and 0 were wrong. 0 bugs found.

### Write patterns against the search indexes

The cases from later notes in [#18](https://github.com/humemai/humemdb/issues/18) are about the triggers that keep the full-text and vector indexes. `bench/crash/tests/writes.rs` writes the `doc` table in every way a caller can, in SQL and in Cypher, one statement after another on ten row ids so that statements collide: `INSERT`, `INSERT OR REPLACE`, `REPLACE INTO`, an upsert (all columns, and the body only), `INSERT OR IGNORE`, updates of the body, the vector, both, every row, the row id, and the row id onto another row (`UPDATE OR REPLACE`), deletes of one row, the highest id, and all rows (the truncate path), an `INSERT ... SELECT` that replaces rows, Cypher `CREATE`, `MERGE ... ON CREATE SET ... ON MATCH SET`, `SET`, `SET d += {...}`, `DELETE`, a block of two or three statements that ends in an error (the tables must equal their state before it), a batch whose second statement fails, and inserts and deletes of rows in a child table with `ON DELETE CASCADE` (`PRAGMA foreign_key_check` must stay empty). After each statement, failed or not, `indexes_match_table` takes the table as the only truth: FTS5's own integrity check against the content table, each word of each text finds exactly its rows, no token of a replaced or deleted text is found, each vector finds a row with that vector at distance 0, and a search for all rows finds exactly the rows present.

Result, 2026-12-03: 5 seeds of 4,000 statements, 0 broken invariants. 0 bugs found. What the cases showed:

- A reused row id, `INSERT OR REPLACE`, and an update of the row id leave both indexes equal to the table, because HumemDB sets `PRAGMA recursive_triggers = ON` on every connection.
- With the setting off (what a program that writes the file without HumemDB has), `INSERT OR REPLACE` on a table with a full-text index leaves the old text in the index, a Cypher full-text search returns the row for words it no longer holds, and FTS5's integrity check reports a malformed image. A vector index is right either way since 0.8.0 (before, the statement failed). This is the documented hazard of [#243](https://github.com/humemai/humemdb/issues/243) (`docs/cypher.md`, "Recursive triggers"); a test pins it so that the page stays true.
- A batch (`execute_batch`) outside a block commits each statement as it runs, as SQLite does: when the second fails, the first is in the file. The indexes agree with the table either way; a caller that needs all or nothing uses `transaction`, which the rolled-back blocks above show is all or nothing, indexes included.
- Cypher `DELETE` of a node whose table has a child table is refused with the Neo4j error and the fix (`DETACH DELETE`), where the SQL `DELETE` cascades.

### Named points inside the crate

The cargo feature `failpoints` of `humemdb` (off by default, so the library that is published has no hook: `failpoints::hit` is an empty function that the compiler removes) puts nine points in the write path, named in `failpoints::POINTS`: `tx.begin` (after `BEGIN IMMEDIATE`), `tx.statement` (before each statement of a block), `program.step` (between the steps of a Cypher write program), `tx.before_commit`, `tx.after_commit` (after `COMMIT`, before `transaction` returns), `tx.before_rollback`, `tx.after_rollback`, `checkpoint.before`, and `checkpoint.after` (around a `PRAGMA wal_checkpoint`). One is armed at a time, by `HUMEMDB_FAILPOINT=name:action:nth` or by `failpoints::arm`: at its `nth` hit the process kills itself with `SIGKILL` (`abort`, no destructor runs) or the call returns an I/O error once (`error`, the process lives).

`bench/crash/tests/points.rs` (`cargo test -p humemdb-crash --features failpoints --test points`) counts the hits of each point in a run of the worker (22 blocks, every 5th rolled back on purpose, a checkpoint at commit 16), then runs the worker as a process once for every hit with each action, 1,216 cases. After an `abort`, the file passes `check` (I1 to I4, both indexes, every acknowledged commit present) and holds exactly the acknowledged commits, plus the one in flight only at `tx.after_commit`. After an `error`, the worker reads the ledger and the rows again through the same handle and goes on: the failed block is rolled back whole (the next block takes the same number), a commit that happened and was reported failed (at `tx.after_commit`) is in the file and not acknowledged, the worker's own asserts hold for every later commit, and the file passes `check`. Moving the `tx.after_commit` point in front of `COMMIT` makes all 18 of its abort cases fail, so the expectations bite. A new `crash.yml` step runs it with a new seed and 60 blocks per run, keeps the directory of a failing case as the artifact `points-run`, and prints the seed.

### Damaged files at random places

`bench/crash/tests/torn.rs` picks the damage from a seed and covers what a power cut or a bad disk leaves at sector size, on a worker's file at checkpoint 32 and its log of commits 33 to 39: the log cut at any byte, cut and followed by garbage, zeroed or garbage sectors anywhere in it, a sector copied over another, the last frame torn at a sector; in the database file a zeroed or garbage sector, the file cut at a page, and a page put back from the file as it was at commit 16 (the log still holds the newer pages). Rule, defined first: damage to the log opens at a consistent prefix (commits 32 to 39, never a refusal), damage to the file is refused or opens at a consistent prefix; a wrong answer is a failure. The test runs 300 cases on every pull request and 3000 with a new seed in `crash.yml` (the seed is printed, the files of a failing case are the artifact `torn-run`).

Result, 2026-12-07, seed 9, 3,000 cases of those ten kinds: 0 failures (the log kinds all open at commits 32 to 39; the file cut at a page is refused 319 of 319 times; a zeroed or garbage sector of the file is refused or consistent every time, and a page put back with the newer log still there is consistent 304 of 304 times).

A tenth kind is the finding. A page put back from an older state with no newer log keeps a good checksum, and 105 of 300 such cases (seed 158) open with a clean `integrity_check` and wrong rows or balances; 104 more are caught by `integrity_check`, 61 are refused, and 30 are consistent. It is the lost write that page checksums cannot see. The limit is documented for users in [transactions](../transactions.md#a-page-from-an-older-state), and [#415](https://github.com/humemai/humemdb/issues/415) stays open as a known limitation: a page map that would see it was built and removed ([#422](https://github.com/humemai/humemdb/issues/422)), because it cost a sidecar file and a changed copy of SQLite's `cksumvfs.c`, and HumemDB uses that file as shipped. The test `a_page_put_back_from_an_older_state_is_not_yet_found` is an expected failure.

What the checksums cost in file size (2026-12-07, the same rows with and without checksums, measured with the `size` case of `bench/overhead/src/pagemap.rs`, which is in commit `ee0a99d` and no longer in the tree). The bound is 8 / 4,088 = 0.196 percent more pages, and 8 / 4,096 = 0.195 percent of a page; it holds while rows are small against a page:

| workload | rows | file with checksums (bytes) | without (bytes) | larger | rows per page, with / without |
|---|---:|---:|---:|---:|---:|
| small rows | 200,000 | 20,516,864 | 20,516,864 | 0.000 percent | 39.93 / 39.93 |
| rows of 1 KB | 20,000 | 23,957,504 | 20,533,248 | 16.677 percent | 3.42 / 3.99 |

### Damaged files and a restored backup

`bench/crash/tests/damage.rs` cuts, flips, and replaces bytes of the files of a database that a worker left (a killed process leaves a log of commits 33 to 39 on top of a checkpoint at 32) and holds each file to its own rule, since SQLite checksums every frame of the log and no page of the database file.

| damage | rule | result, 2026-12-03 |
|---|---|---|
| the log cut at a frame or inside one, a byte flipped in a frame (40 random), a flipped byte in its header, zeroed, empty | opens at the last whole commit, a consistent prefix: `integrity_check`, the prefix of the ledger, the balances, and both indexes against the model | 60 of 60 cases; the commits that survive run from the checkpoint at 32 to all 39 |
| the database file cut short (6 lengths), or a wrong header byte (9 positions) | refused with SQLite's error, or a byte SQLite does not read changes nothing | all refused (an empty file is a new database, which the first query says) |
| one byte flipped in a page of the database file, 300 random positions | before page checksums: refused or caught by `integrity_check`, else a wrong answer. With them: refused, with the fix | before: 245 change nothing, 32 refused, 5 caught, **18 wrong with a clean `integrity_check`**; with the checksums of #343: 300 refused with the fix, 0 wrong (a flip in an unused part of a page is refused too, since the page is damaged) |
| a backup copied back over the file, with no log and no shared memory of the newer state | the database is the backup, and the workload goes on from it | consistent at the backup's 8 commits, and 13 after 5 more |

The 18 were values that SQLite cannot check: it keeps no checksum of a page of the database file. [#343](https://github.com/humemai/humemdb/issues/343) decided it (2026-12-03): a file that HumemDB creates keeps SQLite's own page checksums, and the test now requires every flip to be refused with the fix. The cut that removes only the last 8 bytes of a file (the checksum of its last page) is not refused, and loses nothing: SQLite reads the short last page as zero-filled without a check.

A backup put back with the log of a newer state still in the directory is not covered: the results of three attempts did not agree with SQLite's description of the log, and the rule "delete the log and the shared memory when restoring" is the one to document.

### A second process and an outside writer

`bench/crash/tests/processes.rs` runs the worker of the crash test as a real second process beside a `Database` of the test: the worker parks inside its transaction block (`--stop write.begin`), or writes while the test holds a block.

| situation | rule | result, 2026-12-03 |
|---|---|---|
| another process holds a block open | a read sees the last commit and does not wait; a write and a block of this process fail with an error that says busy after the busy timeout (5 s), and nothing of them is in the file; when the other process dies its block rolls back and the lock is free | as the rule says; the read took under 2 s, the writes waited 5 s |
| this process holds a block for 1.5 s | the worker's first commit waits for it and then writes: 3 commits, acknowledged, present | as the rule says |
| this process holds a block for 8 s | the worker fails with an error that says busy, acknowledges nothing, writes nothing | as the rule says |

`crates/humemdb/tests/outside_writer.rs` uses a second `Database` on the file as the writer that is not the handle (to the first handle, a writer in another process arrives the same way, in the file only): after the other writer adds, renames, or drops a column, makes or drops a table, or writes rows under a full-text index, the first handle's next answer is the file's, not that of a program or a mapping it compiled before; an index that the other writer dropped is an error that names the index. 0 bugs found in either.

### An outside writer that is not HumemDB

`bench/crash/tests/outside.rs` runs `humemdb-crash outside`, a plain SQLite connection in a process of its own, as the `sqlite3` shell is: no checksum layer, no `vec1`, no HumemDB functions. (A plain connection in the test process does not do: HumemDB's checksum layer is the default file system of the process once it is in use, and the first try wrote checksummed pages without noticing.) After 20 commits of the workload:

| outside writer | HumemDB then | result |
|---|---|---|
| moves 5 between two accounts in one block | opens; the first read is `damaged file: a page of the database file failed its checksum` with the step to run; after `humemdb::repair_checksums(path)` on the closed file the balances are the writer's, the total is unchanged | as the rule says |
| changes values and changes them back in one block | the pages hold the bytes they had, so their checksums hold: not refused, `check` passes at commit 20, and 5 more commits run | as the rule says |
| inserts into `doc`, which has a vector index | the writer fails with `no such module: vec1` as a whole statement; the file still passes `check` at commit 20 | as the rule says |
| writes while a `Database` handle is open | the handle's next read gives the file's answer, not the old one | as the rule says |
| `INSERT OR REPLACE` on a table with a full-text index, with SQLite's default `recursive_triggers = OFF` | refused by name at the next search (the writer keeps no checksums); after the named fix the row is found for the text it no longer holds and FTS5's integrity check fails, the documented hazard of #243; the same statement on a HumemDB connection leaves no stale entry | as the rule says |

0 bugs found. What the table does not show: SQLite skips an update that writes the same bytes, so a no-op `UPDATE` rewrites no page and is not an outside write at all.

### The analytical copy under faults

The DuckDB copy (the feature `analytics`; the side file `<db>-duckdb`, its log and lock file, and the change log in SQLite that feeds it) is derived state outside the SQLite transaction. `bench/crash/tests/copy.rs` (`cargo test -p humemdb-crash --features analytics --test copy`) holds it to I5 and I6. Rule, defined first: after any fault the next read through the copy gives exactly SQLite's answer (a replay of the acknowledged commits on a plain in-memory SQLite, not the code under test), or the copy is refused by name and, with its files moved away as the error says, the answer is SQLite's; a wrong answer, a lost SQLite commit, or a copy that stays unreadable is a failure.

The nine points are `failpoints::COPY_POINTS`, armed as the nine of the write path: `rebuild.mid` (after a table is copied into the staging file, before the format row that marks it whole), `rebuild.before_publish` (the staging file is whole and checkpointed), `rebuild.swap` (the old copy is gone, the new one not yet renamed), `rebuild.after_swap`, `consumer.mid_apply` (inside the catch-up's DuckDB transaction, rows applied, position not), `consumer.before_commit` (rows and position written, not committed), `consumer.after_apply` (committed), `log.mid_truncate` (before the delete of the log entries the copy has taken) and `log.after_truncate`. The worker (`humemdb-crash copy`) runs 8 single-statement commits, with a forced read through the copy after each; round 4 changes the schema, so the copy is built twice and the second build swaps over the first. Each point is run as a process for every hit with an `abort` (SIGKILL to itself) and with an `error` (one I/O error, the process goes on); after an abort the file is reopened, checked against the replay, and the workload runs to its end; after an error the same handle must read again and agree.

| fault | tried | failures |
|---|---:|---:|
| kill (SIGKILL) and one I/O error at each hit of `rebuild.mid` (4 hits) | 8 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `rebuild.before_publish` (2 hits) | 4 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `rebuild.swap` (2 hits) | 4 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `rebuild.after_swap` (2 hits) | 4 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `consumer.mid_apply` (6 hits) | 12 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `consumer.before_commit` (6 hits) | 12 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `consumer.after_apply` (6 hits) | 12 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `log.mid_truncate` (8 hits) | 16 | 0 |
| kill (SIGKILL) and one I/O error at each hit of `log.after_truncate` (8 hits) | 16 | 0 |
| side file deleted (alone, with its log and lock, lock only) | 3 | 0 |
| side file deleted, its log left beside it by a kill inside a catch-up | 1 | 0 (1 before the fix, below) |
| side file cut at 0, 1, 4096, 8192, 12288, a quarter, a half, and 262144, 4096, 1 byte short of the end | 10 | 0 (all 10 refused by name, then rebuilt) |
| side file of an older state put beside a newer database (log trimmed past it, log kept, before a schema change) | 3 | 0 |
| an older SQLite file put back, written past the copy's position before any read (fewer, equal, more writes) | 1 | 0 ([#723](https://github.com/humemai/humemdb/issues/723), fixed) |

Result, 2026-12-19, 6 tests, 88 kill and error cases of the points, 0 failures at the end, 152 s in a debug build. No kill left a copy that gave a wrong answer: after every abort the next forced read gave SQLite's answer (the copy was rebuilt or caught up; no case needed the refusal), and the commits present were exactly the acknowledged ones. Two findings:

- **Fixed: the log of a deleted side file.** A kill inside a catch-up leaves `<db>-duckdb.wal` with a transaction that never committed. With the side file deleted and that log left beside it, the rebuild renamed the new file into place and DuckDB then replayed the foreign log onto it: `WAL does not match database file`, and the next call refused the new copy too. `rebuild` now removes the log of the copy's path under the lock, before the rename (one line in `analytics.rs`).
- **Fixed, [#723](https://github.com/humemai/humemdb/issues/723): an older SQLite file put back.** A backup of the SQLite file had the epoch of the copy. Written past the copy's log position before any analytical read, it was taken for current and answered from the newer state, with no error (count 59 against SQLite's 65). Now SQLite's state table and the copy share a token that every catch-up and rebuild replaces (SQLite first, see [the copy](analytics-copy.md)), and `an_older_sqlite_file_put_back_beside_a_newer_copy_and_written_past_its_position` passes with fewer, as many and more writes than the copy's position. Also tested: a kill at each point of a catch-up and a trim is caught up with no rebuild, a backup taken between the two commits is not trusted later, a database and its copy copied together stay a pair, and a normal run of writes, reads and reopens never rebuilds. Known limits: a busy SQLite write lock keeps a catch-up from running (a read that can goes to SQLite; a forced read errors); a file replaced by a backup that holds the very token the copy holds, with no catch-up since, is the same state and is correct.

The tests can fail. Each was broken on purpose in a throwaway edit of `analytics.rs`, shown red, and undone: writing the watermark outside the catch-up's DuckDB transaction made `consumer.mid_apply` and `consumer.before_commit` fail 14 of 24 cases with wrong answers; dropping the check that the log still holds every entry after the copy's position made the older-state test fail with a wrong answer (`got 5,160,570,'e'`, `want 4,140,530,'e'`); the deleted-side-file test was red before the log fix. `consumer.before_commit` first sat after the `Ok` arm and left the DuckDB transaction open on an injected error, which a real failed `COMMIT` does not; it is now inside the transaction, where an error rolls back.

The kill test runs in `crash.yml` (slow tier, a job of its own because DuckDB compiles from source; by hand, on the schedule, with the label `run-slow`).

### Litestream beside the library

`bench/crash/tests/litestream.rs` runs the official Litestream binary (`litestream replicate FILE file://DIR`, release 0.5.19, pinned with its SHA-256 in `ci.yml`, which runs the test) while the crash workload commits 40 transactions through `Database`, stops it, and restores from the replica. The test needs `HUMEMDB_LITESTREAM`; without it the test prints that it did not run.

| step | rule | result |
|---|---|---|
| the workload with Litestream attached | no commit lost, `check` passes with no refusal | 40 of 40 commits, I1 to I4 and both indexes hold, no fix needed |
| `litestream restore` | succeeds | as the rule says |
| the restored file read by a plain SQLite program | holds every commit | 40 of 40 |
| the restored file opened with HumemDB | refused by name | refused: a restore writes every page without its checksum, the first page too, and the error names `repair_checksums` |
| `repair_checksums` on the restored file, then open | the file opens and holds every commit | 40 of 40, `check` passes ([#472](https://github.com/humemai/humemdb/issues/472)) |

The test fails when the restored file opens without the repair. The finding of this run, that the fix named by the error could not run on a file that does not open, is fixed by `repair_checksums` (#472).

## Not done yet

- **Named points inside the crate: done** (#158), see [Named points inside the crate](#named-points-inside-the-crate). The first plan called them subsumed for the file by the power-cut run; they are built because they also fail a call that no file operation fails, and then check the handle.
- **Disk full: done** (#158). `crates/humemdb/tests/faults.rs` caps the file with `PRAGMA max_page_count` (no root, no special file system) and writes until SQLite answers "database or disk is full": the failed block is rolled back whole (a total that the ledger must equal), the error says why, the writer goes on, `integrity_check` passes, and after the cap is lifted a full-text and a vector index hold exactly the documents of their table, also after a reopen. Two tests, 0 bugs found.
- **The other faults** in the table above: Litestream beside the library: done (#158), see [Litestream beside the library](#litestream-beside-the-library). A writer that writes the file with the `sqlite3` shell: done (#158), see [An outside writer that is not HumemDB](#an-outside-writer-that-is-not-humemdb); the recursive-triggers hazard of [#243](https://github.com/humemai/humemdb/issues/243) through such a writer is the last row of the outside-writer table above. A restored backup with the log of a newer state still beside it: done (#158), `a_backup_put_back_beside_the_log_of_a_newer_state` in `bench/crash/tests/damage.rs` puts files of 0, 8, 16, 24, and 31 commits beside the log of a worker killed after commit 33, 34, 36, and 39 (20 cases): the 4 with the file of 0 commits are refused, the other 16 open consistent at the log's commit, 0 wrong. The workload is small (the 9 to 61 frames of those logs cover the pages it changes), so this does not reach the page-by-page limit of [#415](https://github.com/humemai/humemdb/issues/415).
- **Derived state outside the transaction: done** (#158), see [The analytical copy under faults](#the-analytical-copy-under-faults). The backup put back and written to before any analytical read ([#723](https://github.com/humemai/humemdb/issues/723)) is fixed by a token.
- **More write paths.** The transaction handle of the Python binding joins the workload when it is a write path of its own. Cypher writes are in it (next list).
- **Other platforms.** `crash-platforms.yml` (#158) runs the tests of `bench/crash` and the named points on Linux, macOS, and Windows, once a day and on a push that touches the code it kills. The first runs found two things: the named-points test did not build on Windows (it read a Unix signal; it now only requires the worker to fail there), and on macOS `a_block_that_outlasts_the_busy_timeout_makes_the_other_process_fail_by_name` failed in 2 of 3 runs, with the worker writing three commits through a write lock that the first process held for 8 seconds. [#446](https://github.com/humemai/humemdb/issues/446) answered it: the lock is honored across processes on macOS, and the worker had started at once (opened the file after 4 to 164 ms). The busy timeout is longer than 5 s there, though (a reading, not measured: SQLite's busy handler adds up the sleeps it asked for, and on a macOS runner a sleep lasts longer than asked): the worker gave up after 6.8 to 10.1 s in 13 runs (5.0 s on Linux in 13, 5.3 to 5.5 s on Windows in 13), and a block held for a fixed 8 s was over before it did. The test now holds the block until the worker has failed, and prints the times; it runs on all three legs, and the rest of the three legs passed (job times 4 m 37 s on Linux, 5 m 40 s on macOS, 6 m 19 s on Windows in the run that passed).
