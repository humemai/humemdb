# Transactions and concurrency

One database has one writer and, for a file, a small pool of read-only connections beside it (four by default). SQL and Cypher share one connection model and the same transactions.

## Blocks

Outside a block, each call is its own transaction (SQLite's autocommit). A block runs on the writer, commits when it ends, and rolls back when it raises. `with conn:` is the same as `with conn.transaction():`.

```python
import humemdb

conn = humemdb.connect("memory.db")
other = humemdb.connect("memory.db")  # the same database: one writer, shared readers
conn.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)")

try:
    with conn.transaction():
        conn.execute("INSERT INTO note(body) VALUES ('draft')")
        print("inside the block:", conn.cypher("MATCH (n:note) RETURN count(*) AS n").single()["n"])
        print("on another handle:", other.execute("SELECT count(*) FROM note").fetchone()[0])
        raise RuntimeError("give up")
except RuntimeError:
    pass

print("after the rollback:", conn.execute("SELECT count(*) FROM note").fetchone()[0])
```

```text
inside the block: 1
on another handle: 0
after the rollback: 0
```

The transaction belongs to the block. `commit()`, `rollback()`, and transaction statements in SQL (`BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, and `RELEASE`) raise `ProgrammingError` inside it, before they run, and the block goes on. Outside a block, `commit()` and `rollback()` do nothing.

```python
with conn.transaction():
    try:
        conn.execute("COMMIT")
    except humemdb.ProgrammingError:
        print("refused inside a block")
    conn.execute("INSERT INTO note(body) VALUES ('kept')")
print(conn.execute("SELECT body FROM note").fetchall())
```

```text
refused inside a block
[('kept',)]
```

- When SQLite rolls a block's transaction back by itself (a conflict clause such as `INSERT OR ROLLBACK`, or an error such as a full disk), the statement raises its own error, `in_transaction` turns `False`, every later statement in the block raises `OperationalError` without running, and so does leaving the block without an exception. Nothing of the block is committed.
- A Cypher statement that fails inside a block rolls back only itself. The block and its earlier writes stay.
- A Cypher write (`CREATE` of [nodes](cypher.md#creating-nodes) and [relationships](cypher.md#creating-relationships), [`SET`, `REMOVE`](cypher.md#set-and-remove), [`DELETE`, and `DETACH DELETE`](cypher.md#delete-and-detach-delete)) outside a block takes the write lock before it reads (`BEGIN IMMEDIATE`) and commits when it succeeds. A deferred foreign key that is still broken at that commit rolls the statement back.
- `executemany` runs in one transaction.

## Threads and several handles

- Connecting twice to one file in a process gives two handles on one database, with one writer and shared readers, whatever name reaches the file. Symlinks are followed, and on Unix a hard link is found too. On Windows a hard link is a second database, so open a file there by one name only.
- Threads may share a connection, but a statement on a connection with an open block runs in that block, whichever thread runs it. When threads use blocks, give each thread its own `connect()`.
- A write through another handle waits for an open block. It raises `OperationalError` when the block holds the writer for more than 5 seconds of its wait.
- A read runs on a read-only connection beside the writer and sees the last commit. It runs on the writer while the writer has temp tables or attached databases, and for `last_insert_rowid()`, `changes()`, and `total_changes()`. A database in memory runs everything on the writer.
- Every call into the engine releases Python's interpreter lock.
- A connection opened before `os.fork()` raises `InterfaceError` in the child: connect again there.

## What a connection refuses

A file is opened in WAL mode with foreign keys on. Settings that would break the one writer beside the readers raise `ProgrammingError`: `PRAGMA query_only`, `locking_mode = EXCLUSIVE`, and a `journal_mode` other than WAL. `connect()` takes a path, never a SQLite URI, so a name that starts with `file:` is refused.

## In Rust

Open one `Database` per file in a process and share it by cloning. A second `Database` on the same file is a second writer, which waits on SQLite's lock. Inside `transaction`, run statements on the transaction it hands you: a call on the `Database` that needs the writer returns `Error::Misuse` instead of waiting for itself. `begin` returns the same transaction as a value, for code that cannot pass a closure.

## Other SQLite programs

!!! danger "Never two SQLite libraries in one process"
    Do not open the same file in the same process with a second SQLite library, such as Python's `sqlite3`. In a [test](https://github.com/humemai/humemdb/blob/main/docs/research/analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits) that lost acknowledged commits.

A HumemDB file is a normal SQLite file, so other programs can read it. A connection waits up to 5 seconds for a lock that another connection holds, then fails. A SQLite tool without `vec1` can be expected to read the ordinary tables but not a vector table (inferred, not tested).
