# API surface: Rust, C interface, Python, and a command line

Research note for [#19](https://github.com/humemai/humemdb/issues/19), 2026-11-30. A draft to argue with, not a decision. It depends on [#8](https://github.com/humemai/humemdb/issues/8), [#11](https://github.com/humemai/humemdb/issues/11), and [#15](https://github.com/humemai/humemdb/issues/15), which are open; the section "What other issues can still change" lists the exposed points.

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- The [landscape](landscape.md) and [engine prior work](engine-prior-work.md) notes place the narrow gap in Cypher on the application's own connection and inside its transaction. That conflicts with the recommendation below that callers never get a raw SQLite connection ([#58](https://github.com/humemai/humemdb/issues/58)).
- The landscape note also puts keyword search (FTS5) in the first scope, and says to add Node to the plan if agent developers are the first user. This draft has neither.
- Late on 2026-11-30 the owner settled the first bullet the other way: HumemDB is an independent database with its own bundled SQLite, users open a file through it (the owner's example is `humemdb.connect("memory.db")`, where this draft has `humemdb.open`), and there is no option to hand in an outside SQLite connection. This issue moved to M2, the first HumemDB release. Whether a raw connection is ever handed out (point 1) and the connection model are still open in [#19](https://github.com/humemai/humemdb/issues/19).
- The [Python binding note](python-binding.md) (2026-12-01) recommends that the Python `Connection` follow the Python database API 2.0 for SQL, with explicit `with conn.transaction():` blocks in place of `read` and `write`, against this draft's "does not claim the Python database API 2.0" below. It measured a PyO3 probe over SQLite at the speed of the C bindings, and found that no agent framework in the corpus reads the Neo4j driver's node objects, only `record["k"]`, `record.data()`, and `result.data()`.

**Decided on 2026-12-01 (the owner).** Open decisions 1 and 2 below are settled, together with the Python binding note's recommendation, as one design ([README row](../README.md#decided-on-2026-11-30)). Rust takes model A: one `Database` handle per file and process, thread-safe and cheap to clone, that owns the single writer, the readers, and the engines; callers never get a raw SQLite or DuckDB connection. Python takes the shape of the [Python binding note](python-binding.md#recommendation): `humemdb.connect(path)` returns a `Connection` that follows PEP 249 for SQL, with explicit `with conn.transaction():` blocks in place of this draft's `read` and `write` blocks and autocommit outside them, and `cypher(query, params)` returns records with the five accessors of the Neo4j driver. A Python `Connection` is a thin handle on the shared `Database`. The C interface waits until a host asks. The text below is unchanged, so its Python section still shows `humemdb.open` and the blocks that this replaces.

What the code has to change. [#136](https://github.com/humemai/humemdb/pull/136) built, in `crates/humemdb/src/lib.rs`, a `Database` plus connections from `Database::connect`: model B on the surface, chosen only as the least code. Its `Database` is already cheap to clone and shares the cache of compiled programs and the mapping between threads, but every `connect()` opens its own read-write SQLite connection, with `begin`, `commit`, and `rollback` on it. So `Database::connect` cannot stay as the path of the Python `Connection`: each Python connection would be a writer of its own. To reach model A, `Database` opens and owns one writer (the writer thread of [#13](https://github.com/humemai/humemdb/issues/13)) and the readers, and gains `execute`, `query`, `cypher`, and a transaction block, while `connect()`, `begin`, `commit`, and `rollback` leave the public API. The current `Connection` can stay inside the crate as what the writer and the readers are made of, since it already holds one SQLite connection and runs SQL and Cypher on it in the same transaction.

**Built in Rust on 2026-12-01** (`crates/humemdb`; the first slice of the Python binding is `crates/humemdb-python`, whose `with conn.transaction():` runs on `Database::begin`, a transaction that owns the writer until it commits, rolls back, or is dropped). `Database` owns the writer (a pool of one connection), up to `Options::readers` read-only connections (4 by default, opened when first needed, with `PRAGMA query_only`; none in memory, where every call runs on the writer), the cache of compiled programs, and the mapping. `connect`, `begin`, `commit`, and `rollback` are gone from the public API; `Connection` is private. `Database::open` takes a path, never a SQLite URI: a name that starts with `file:` fails with `Error::Open` and the fix, since SQLite would read it as a URI and open another file than the path says ([#179](https://github.com/humemai/humemdb/issues/179)).

```rust
impl Database {
    pub fn open(path: impl AsRef<Path>) -> Result<Database>; // also open_with, open_in_memory(_with)
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<usize>;
    pub fn execute_batch(&self, sql: &str) -> Result<()>;
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Rows>;
    pub fn cypher(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows>;
    pub fn transaction<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T>;
    pub fn cache_stats(&self) -> CacheStats;
}
// Transaction<'_>: execute, execute_batch, query, cypher, inside the block's transaction
```

Outside a block each call is its own transaction. `query` runs on a reader when the text starts with `SELECT`, `WITH`, or `VALUES` and SQLite says the statement does not write, unless a reader would answer it differently: while the writer's connection has temp tables, views, triggers, or indexes, or attached databases, and for a statement that calls `last_insert_rowid()`, `changes()`, or `total_changes()`, it runs on the writer (SQLite's authorizer reports both while it prepares a statement), so a read answers on a file as in memory ([#176](https://github.com/humemai/humemdb/issues/176)). A PRAGMA sets the writer's connection only, except those that change what a query answers or whether it runs (`foreign_keys`, `case_sensitive_like`, `reverse_unordered_selects`, `full_column_names`, `short_column_names`, and `trusted_schema`), which every connection takes before its next statement ([#1319](https://github.com/humemai/humemdb/issues/1319)), and `query_only` on, `locking_mode = EXCLUSIVE`, and on a file a `journal_mode` other than WAL, which fail with `Error::Misuse` since they would break the one writer beside read-only connections; `cypher` compiles on a reader and runs there when the program only reads, and on the writer otherwise; everything else runs on the writer. `transaction` runs the closure on the writer in `BEGIN IMMEDIATE`, commits on `Ok`, and rolls back on `Err` or a panic; it is named after the Python `with conn.transaction():`, and the draft's `read` block (several reads on one snapshot) is not built. SQL that leaves a transaction open outside a block, and a call on the `Database` that needs the writer from inside its own block, fail with `Error::Misuse`, which names the fix; a block returns `Error::Rollback` to roll back. Inside a block, `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, and `RELEASE` in the caller's SQL fail with `Error::Misuse` before they run, and the block goes on ([#202](https://github.com/humemai/humemdb/issues/202)): SQLite's authorizer denies them while the connection prepares that SQL, and not while it prepares the block's own transaction statements or the savepoints of its Cypher. A check after each statement was not enough, since one batch could end the transaction and begin another. When SQLite rolls the block's transaction back by itself (a conflict clause such as `INSERT OR ROLLBACK`, or an error such as a full disk), the block is over: the statement keeps its own error, every later statement in the block returns `Error::Rollback` without running, and so does the commit (`transaction` when the closure returns `Ok`, and `OwnedTransaction::commit`), while `OwnedTransaction::rollback` is `Ok`; `is_open` tells it ([#175](https://github.com/humemai/humemdb/issues/175)). The `Misuse` check of an `OwnedTransaction` follows the value: the thread that holds it is the one that began it or last ran a statement in it. A call that waits for the writer while one block holds it fails with `Error::Busy` after `BUSY_TIMEOUT` (5 s), as SQLite's busy timeout ends a wait for another connection's lock, so a thread that waits for a block it holds, or that the block waits for, gets an error that names the fix and not a wait without end ([#196](https://github.com/humemai/humemdb/issues/196)). Not built yet: the writer thread and queue of [#13](https://github.com/humemai/humemdb/issues/13) (writers on several threads take the writer in turn), `info()`, the engine in each result, and the durability classes of [#17](https://github.com/humemai/humemdb/issues/17).

## Recommendation

1. One `Database` handle per file and process. It is thread-safe, cheap to clone, and owns the single writer, the readers, and the engines. Callers never get a raw SQLite or DuckDB connection.
2. Reads are plain calls or a `read` block that sees one snapshot. Writes happen inside a `write` block that commits on success and rolls back on error.
3. The caller names the language: `query` and `execute` take SQL, `cypher` takes Cypher. Nothing guesses.
4. Every result says which engine ran it, and `info()` returns the engine versions and the settings read back from the engines.
5. Order of delivery: Rust first, then Python on PyO3, then the command line, then the C interface when a host needs it.

## Connection model

| Model | Seen in | For | Against |
|---|---|---|---|
| A. One shared handle with `read` and `write` blocks | embedded key-value stores such as redb (`begin_read`, `begin_write`) | the glue sees every write, so it can keep derived state right; the user cannot hold two writers; one rule for threads | a long `write` block holds the writer |
| B. `Database` plus user-made `Connection` objects | DuckDB (`try_clone`) | familiar from DuckDB; each thread owns its connection | the user manages a pool that the glue manages anyway; more objects in four languages |
| C. One connection, one thread at a time | SQLite bindings (`rusqlite`) | the least code | concurrency becomes every user's problem; [#13](https://github.com/humemai/humemdb/issues/13) asks for the opposite |

A is the recommendation. `rusqlite` 0.43.0 and `duckdb` 1.20001.0 both declare `Connection` as `Send` and neither declares it `Sync`, so a shared handle has to be built by the glue in any of the three models.

No raw connection is exposed because a write that goes around the glue can leave a derived engine behind. A different process that writes the file with plain SQLite is a separate case, for [#9](https://github.com/humemai/humemdb/issues/9) and [#13](https://github.com/humemai/humemdb/issues/13).

## Rust

```rust
impl Database {
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self>;
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Rows>;
    pub fn cypher(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows>;
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<u64>;
    pub fn read<T>(&self, f: impl FnOnce(&Snapshot<'_>) -> Result<T>) -> Result<T>;
    pub fn write<T>(&self, f: impl FnOnce(&mut Transaction<'_>) -> Result<T>) -> Result<T>;
    pub fn info(&self) -> Result<Info>;
}
```

`Options` holds the durability class (relaxed or strict, [#17](https://github.com/humemai/humemdb/issues/17)) and a read-only flag. `Value` has the five SQLite types; Cypher adds booleans, nodes, relationships, paths, lists, and maps ([values note](cypher-values-and-safety.md), [#42](https://github.com/humemai/humemdb/issues/42)), so the enum should be marked non-exhaustive from the first release. A parameter is typed by its value ([#166](https://github.com/humemai/humemdb/issues/166)): `Value::Date` and `Value::DateTime` hold ISO-8601 text, bind as that text, and are a Cypher date and datetime, while `Value::Text` is a string. `cypher` refuses a datetime finer than a microsecond, text that is not a date or datetime, and a list that mixes either with other types. Python's `datetime.date` and `datetime.datetime` bind to the two variants through `isoformat()`, aware with its offset and naive without one. Comparison with a column is a comparison of text, so equal times match only when both are written the same way. `Error` carries a small `ErrorKind` (busy, constraint, syntax, unsupported, read only, corrupt, I/O, misuse) that the C and Python layers reuse.

Example 1, write a memory with its vector in one transaction and search with a filter. The vector table assumes the `vec1` choice of [#14](https://github.com/humemai/humemdb/issues/14).

```rust
use humemdb::{Database, Durability, Options, Value};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Database::open("memory.db", Options { durability: Durability::Strict, ..Options::default() })?;
    db.write(|tx| {
        tx.execute("CREATE TABLE IF NOT EXISTS memory(id INTEGER PRIMARY KEY, user TEXT, body TEXT)", &[])?;
        tx.execute("CREATE VIRTUAL TABLE IF NOT EXISTS memory_vec USING vec1(embedding, user)", &[])?;
        Ok(())
    })?;

    let embedding = [0.1_f32; 4];
    db.write(|tx| {
        tx.execute("INSERT INTO memory(id, user, body) VALUES(?1, ?2, ?3)", &[1.into(), "ada".into(), "likes tea".into()])?;
        tx.execute(
            "INSERT INTO memory_vec(rowid, embedding, user) VALUES(?1, ?2, ?3)",
            &[1.into(), Value::from(&embedding[..]), "ada".into()],
        )
    })?;

    let hits = db.query(
        "SELECT m.body FROM memory_vec(?1, '{K: 5}') v JOIN memory m ON m.id = v.rowid WHERE v.user = ?2",
        &[Value::from(&embedding[..]), "ada".into()],
    )?;
    for row in hits.iter() {
        println!("{:?} (ran on {})", row.get(0), hits.engine());
    }

    // The handle is shared between threads; reads run beside the single writer.
    std::thread::scope(|s| {
        s.spawn(|| db.query("SELECT count(*) FROM memory", &[]));
        s.spawn(|| db.read(|snap| snap.cypher("MATCH (m:Memory) RETURN count(m)", &[])));
    });
    Ok(())
}
```

## Python

`uv add humemdb`, built with PyO3 and maturin as `abi3` wheels (one wheel per platform for all supported Python versions). The binding releases the interpreter lock around every engine call. It uses familiar names (`execute`, `fetchall`) but does not claim the Python database API 2.0, whose implicit transactions conflict with explicit `write` blocks.

Example 2, the same file read as a graph.

```python
import humemdb

with humemdb.open("memory.db", durability="strict") as db:
    with db.write() as tx:
        tx.execute("INSERT INTO memory(id, user, body) VALUES(?, ?, ?)", (2, "ada", "dislikes coffee"))

    with db.read() as snap:
        for (body,) in snap.cypher("MATCH (m:Memory {user: $user}) RETURN m.body", {"user": "ada"}).fetchall():
            print(body)

    result = db.query("SELECT user, count(*) FROM memory GROUP BY user")
    print(result.engine, result.fetchall())
```

## C interface

| Option | For | Against |
|---|---|---|
| Prepare, bind, step, and column calls, as in SQLite | known to every C and foreign-function user; no extra dependency | many small functions; one call per value |
| Arrow C data interface for results | one stable structure, no copy into Python or analytical tools | a C caller needs an Arrow library to read a single row |
| JSON text for results | very small interface | loses the difference between integers and reals, and blobs need encoding |

Recommendation: prepare, bind, and step first (the draft header has 18 functions), with an Arrow result added later if the analytical path needs it. Handles are opaque, every call returns a status, error text comes back through an out parameter (not a shared per-handle slot, because the handle is shared between threads), and every exported function catches Rust panics. [#51](https://github.com/humemai/humemdb/issues/51) asks the same questions for `humemdb-cypher` and should follow the same shape.

```c
humemdb_status humemdb_open(const char *path, const char *options_json, humemdb **out, char **errmsg);
humemdb_status humemdb_prepare(humemdb *db, humemdb_language lang, const char *text, size_t len,
                               humemdb_stmt **out, char **errmsg);
humemdb_status humemdb_bind_text(humemdb_stmt *s, int index, const char *v, size_t len);
humemdb_status humemdb_step(humemdb_stmt *s, char **errmsg);   /* HUMEMDB_ROW or HUMEMDB_DONE */
int64_t humemdb_column_int64(const humemdb_stmt *s, int column);
humemdb_status humemdb_begin(humemdb *db, humemdb **tx, char **errmsg);
humemdb_status humemdb_commit(humemdb *tx, char **errmsg);
```

Example 3, count memories from C.

```c
#include <inttypes.h>
#include <stdio.h>
#include <string.h>
#include "humemdb.h"

int main(void) {
    humemdb *db = NULL;
    humemdb_stmt *s = NULL;
    char *err = NULL;
    const char *sql = "SELECT count(*) FROM memory WHERE user = ?1";
    if (humemdb_open("memory.db", NULL, &db, &err) != HUMEMDB_OK) goto fail;
    if (humemdb_prepare(db, HUMEMDB_SQL, sql, strlen(sql), &s, &err) != HUMEMDB_OK) goto fail;
    if (humemdb_bind_text(s, 1, "ada", 3) != HUMEMDB_OK) goto fail;
    if (humemdb_step(s, &err) != HUMEMDB_ROW) goto fail;
    printf("%" PRId64 "\n", humemdb_column_int64(s, 0));
    humemdb_finalize(s);
    humemdb_close(db);
    return 0;
fail:
    fprintf(stderr, "%s\n", err ? err : "error");
    humemdb_free(err);
    humemdb_finalize(s);
    humemdb_close(db);
    return 1;
}
```

## Command line

A thin program over the Rust library, with explicit subcommands so a script never depends on guessing.

```text
humemdb sql    memory.db "SELECT body FROM memory WHERE user = 'ada'"
humemdb cypher memory.db "MATCH (m:Memory) RETURN m.body" --json
humemdb exec   memory.db < schema.sql
humemdb info   memory.db
```

Results print as a table on a terminal and as JSON lines with `--json`. An interactive shell can wait.

## What was checked

The signatures are stubs, so nothing runs end to end. The Rust example type-checks against the stub with warnings as errors (`cargo check`), the Python example passes `mypy --strict` against a stub file, and the C example and header pass `gcc -std=c11 -Wall -Wextra -Werror -fsyntax-only`. The two `vec1` statements and the search of example 1 were also run against `vec1` 0.8 on SQLite 3.54.1. Neither `cypher` call was run.

## What other issues can still change

| Issue | Exposed point |
|---|---|
| [#11](https://github.com/humemai/humemdb/issues/11) routing | the [routing note](routing-and-dialect.md) recommends SQLite's SQL by default, an engine argument per call, and an `explain` call that gives the reason. The signatures above have neither yet |
| [#13](https://github.com/humemai/humemdb/issues/13) concurrency | the `write` closure above runs on the calling thread. A dedicated writer thread that batches commits would need `Send + 'static` closures, which is a visible change. The [concurrency note](concurrency-and-durability.md) recommends one writer thread that owns the only read-write connection and batches queued requests, with an explicit transaction taking the writer alone. This draft is not yet reconciled with that |
| [#14](https://github.com/humemai/humemdb/issues/14) vectors | with `vec1`, vectors are plain SQL and no vector call is needed. A second backend would need its own table type behind the same SQL. The [vector note](vector-path.md) also has HumemDB choose the plan for a filtered search, which this draft gives no way to do |
| [#15](https://github.com/humemai/humemdb/issues/15), [#42](https://github.com/humemai/humemdb/issues/42) graph | parameters and the value type of `cypher` |
| [#16](https://github.com/humemai/humemdb/issues/16) embedding the engines | the minimum Rust version. The workspace says 1.85 and has no dependencies yet. `rusqlite` 0.43.0 declares 1.89 and `duckdb` 1.20001.0 declares 1.88 ([embedding note](embedding-engines.md)), and the proposed Cypher parser, `decypher` 0.4.1, declares 1.94 ([architecture note](cypher-architecture.md)) |

## Open decisions

1. Connection model A (recommended), B, or C. **Decided on 2026-12-01 (the owner): A, with the Python shape of the [Python binding note](python-binding.md#recommendation)** (see the top of this note).
2. Whether the C interface ships in the first release or waits for a host that asks (recommended: wait). **Decided on 2026-12-01 (the owner): it waits until a host asks.**
3. Whether HumemDB accepts writes from a plain SQLite connection as supported behaviour. It decides how much derived state is allowed.
