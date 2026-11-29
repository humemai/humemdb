# Source of truth, failure model, and the consistency contract

Research note, 2026-11-30, for [#9](https://github.com/humemai/humemdb/issues/9) and [#12](https://github.com/humemai/humemdb/issues/12). A proposal for the glue design to satisfy. Nothing here is built.

## Rule

SQLite in WAL mode is the only authority. Everything else is derived from committed SQLite state and can be thrown away. A commit never waits for a derived store. A query never reads a derived store that is behind the commit it must see.

## State

| state | where | durable or derived | written when | if lost or damaged |
|---|---|---|---|---|
| user rows | SQLite tables | **durable, authority** | the user's transaction | restore from backup; nothing else can recreate it |
| embeddings | SQLite BLOB columns | **durable, authority** | same transaction as the row | cannot be recreated without the model that made them, so they are data, not index |
| change log | SQLite table filled by triggers | **durable**, truncated after use | same transaction | cannot be recreated; if it is gone or has a gap, every consumer rebuilds |
| graph mapping declaration | SQLite tables | **durable** | schema transaction | the user declares it again ([#15](https://github.com/humemai/humemdb/issues/15), [#33](https://github.com/humemai/humemdb/issues/33)) |
| database identity and format version | SQLite table (random database id, glue schema version) | **durable** | at creation and upgrade | refuse to open derived stores |
| parsed mapping, prepared statements | memory | derived | at open, on schema change | rebuild |
| analytical copy (DuckDB) | memory, or a file beside the database | derived | by its consumer, after commit | rebuild from SQLite |
| vector index | memory, or files beside the database | derived | by its consumer, after commit | rebuild from the embeddings |
| consumer watermark | **inside the derived store it describes** | derived | with the data it covers | rebuild that store |
| routing statistics, caches | memory | derived | while running | nothing |

If the vector index lives inside the SQLite file, it is updated in the user's transaction and needs no consumer or watermark. The [vector note](vector-path.md) recommends exactly that (`vec1` first). The derived vector index row above then applies only to a later outside backend.

## Why a trigger-filled change log

Three ways to learn what changed were considered.

| way | sees writes made by other SQLite programs on the same file | survives a crash | cost |
|---|---|---|---|
| triggers writing a log table | yes, the triggers are part of the file | yes, same transaction | one extra insert per changed row ([measured](analytics-path.md)) |
| session extension | no, it records one connection's changes | only if the glue stores the changeset in the same transaction | lower or higher by shape (measured there); the Rust feature needs `bindgen` at build time |
| reading the WAL | it sees pages, not rows | depends on checkpoint timing | needs a page-format reader; not recommended |

The promise "an ordinary SQLite file" means other programs will write to it. That decides for triggers. Two gaps remain and must be handled: a program can run with triggers disabled or drop them, and `REPLACE` conflict resolution fires delete triggers only with `PRAGMA recursive_triggers` on. The glue should check at open that its triggers exist and match, and rebuild if not.

## Watermark and identity

Each log row has a sequence number and a random token drawn once per transaction. A derived store records `(database id, sequence, token)` of the last change it applied, in the same atomic step as the data. At open and before use it checks that this exact row is still in the log (the glue never deletes the newest applied row). If the check fails, it rebuilds.

The token matters. Three events can leave a derived store **ahead** of the database:

1. Power loss in the relaxed class: SQLite rolls back the last commits, while a derived store that synced them keeps them. DuckDB syncs every commit.
2. A restored backup.
3. Another program deleting or replacing the file.

After such an event, new commits can reuse the same sequence numbers for different changes. A sequence number alone would then look current.

## Walk through one write

| step | crash here (process or power) | state after reopening | what recovery does |
|---|---|---|---|
| 1. `BEGIN IMMEDIATE` | nothing written | old | nothing |
| 2. rows and triggers write pages | pages not committed | old | SQLite ignores uncommitted WAL frames |
| 3. during `COMMIT`, before the commit frame is complete | partial transaction | old | same; frame checksums reject torn frames |
| 4. commit frame written, not yet synced | process crash: kept. power loss: lost in relaxed, impossible to be acknowledged in strict | old or new, never mixed | nothing |
| 5. committed, caller not yet told | commit exists | new | the caller cannot know; writes that must not repeat need a caller-chosen key |
| 6. consumer has read the changes, not applied | derived store behind | new, derived old | replay from the watermark |
| 7. consumer applying | derived store partial unless its apply is atomic | new, derived old or torn | atomic apply (DuckDB transaction), or discard and rebuild |
| 8. applied, watermark not stored | not possible if both are one atomic step | | requirement on every consumer |
| 9. log truncation | log rows deleted in a SQLite transaction | old or new log | truncate only below the oldest watermark that is **durable** in its store; an in-memory consumer never blocks truncation across restarts, it rebuilds |

In the relaxed class there is one more requirement: after a power loss the surviving commits must be a prefix of the acknowledged ones. SQLite's WAL gives this because frames are replayed in order up to the last valid commit frame. [#18](https://github.com/humemai/humemdb/issues/18) tests it.

## Other failures

| failure | effect | required behaviour |
|---|---|---|
| disk full or I/O error on commit | the transaction fails | return the error, roll back, keep serving reads; no retry that hides it |
| disk full while a consumer applies | derived store stale or damaged | the commit stands; queries needing the store fail with a clear error, SQLite queries keep working |
| derived file deleted or damaged | | rebuild; report the time it takes |
| engine crash inside the process (SQLite, DuckDB, extension) | the whole process ends | same as a process crash; embedding gives no isolation |
| SQLite file damaged | authority lost | report it (`PRAGMA integrity_check` on request); never rebuild the database from derived stores |
| second HumemDB process | two owners of derived files | one process owns derived files (lock file); others use SQLite only or keep in-memory derived state |
| old SQLite library | the WAL-reset corruption bug | refuse to open below SQLite 3.51.3 ([concurrency note](concurrency-and-durability.md)) |

## The contract

Recommended wording, two sentences:

> **Every query reads one committed state of the database, which includes every write that had returned before the query started; inside a write transaction, SQL queries also see that transaction's own writes.** No query ever sees part of a transaction, in any engine, and a query that cannot meet this returns an error instead of older data.

| option | what a DuckDB or vector query sees | cost | verdict |
|---|---|---|---|
| snapshot at query start, derived store caught up first (recommended) | everything returned before the query | the first query after writes pays the apply time | simple to state and to test |
| bounded staleness (`max_lag`) | possibly old data | cheaper under heavy writes | offer later as an explicit per-query option, never the default |
| attach the SQLite file in DuckDB | measured: see the [analytics note](analytics-path.md) | none to apply | rejected there |
| derived queries inside an open write transaction | cannot see uncommitted rows | | return an error in the first version |

One exception to watch: the [vector note](vector-path.md) found that a `vec1` search in 3.54.1 does not see rows inserted by the same transaction in its flat and IVF modes unless the glue flushes them first. The contract requires that flush.

## The test that checks it

1. **Atomicity.** A writer moves amounts between two tables so that their combined sum is constant. Every query, in every engine, must return that sum. The [attach experiment](experiments/m0/attach_consistency.py) is this test.
2. **Read your writes.** Commit a row with a new value, then query each engine at once; the value must be there.
3. **No resurrection.** Delete a row; no later query in any engine returns it, also after a kill and reopen.
4. **Ahead of the source.** Copy the database, write more, let consumers apply, restore the copy, reopen: every derived store must rebuild.
