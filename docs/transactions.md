# Transactions and concurrency

One database has one writer and, for a file, a small pool of read-only connections beside it (four by default). SQL and Cypher share one connection model and the same transactions.

## Blocks

Outside a block, each call is its own transaction (SQLite's autocommit), unless the connection [began one by hand](#begin-by-hand). A block runs on the writer, commits when it ends, and rolls back when it raises. `with conn:` is the same as `with conn.transaction():`.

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

The transaction belongs to the block. `commit()`, `rollback()`, and transaction statements in SQL (`BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, and `RELEASE`) raise `ProgrammingError` inside it, before they run, and the block goes on. Outside a block and a transaction begun by hand, `commit()` does nothing, and `rollback()` raises `ProgrammingError` that says how to open a transaction, since there is nothing to undo.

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

- A transaction begun by hand (below) is a block that ends with a statement, not with the end of a `with`.
- When SQLite rolls a block's transaction back by itself (a conflict clause such as `INSERT OR ROLLBACK`, or an error such as a full disk), the statement raises its own error, `in_transaction` turns `False`, every later statement in the block raises `OperationalError` without running, and so does leaving the block without an exception. Nothing of the block is committed.
- A Cypher statement that fails inside a block rolls back only itself. The block and its earlier writes stay.
- A Cypher write (`CREATE` of [nodes](cypher.md#creating-nodes) and [relationships](cypher.md#creating-relationships), [`SET`, `REMOVE`](cypher.md#set-and-remove), [`DELETE`, and `DETACH DELETE`](cypher.md#delete-and-detach-delete)) outside a block takes the write lock before it reads (`BEGIN IMMEDIATE`) and commits when it succeeds. A deferred foreign key that is still broken at that commit rolls the statement back.
- `executemany` is all or nothing: an error in a late row, or an exception raised by the generator, undoes the whole call. Outside a block it runs in one transaction. Inside a block only the call is undone, and the block keeps its earlier writes.
- `executemany` inserts in chunks of at most 10,000 rows or about 4 MB, so its memory does not grow with the number of rows. A call with more than one chunk holds the writer until it ends, also while a generator produces the next rows.
- A generator given to `executemany` may use the same connection. After the first chunk:
    - Outside a block, a read sees the last commit, and a write raises `ProgrammingError`, because the call holds the writer. In a `:memory:` database a read raises `ProgrammingError` too.
    - Inside a block, a read sees the rows inserted so far, and a write is part of the call. The block cannot end, and no second `executemany` with more than one chunk can start in it, until the call ends.

## Keep the connection open

Connect once when the program starts, run as many transactions as you like, and close at the end. When the last connection to a file closes, HumemDB copies the write-ahead log into the file, waits until the disk has it, and removes the log. That is right at the end of a program, and slow after each small write: connecting and closing around every transaction can cost a thousand times the transaction itself.

`with humemdb.connect(...) as conn:` commits at the end and does not close, as in Python's `sqlite3`. To close as well, use `contextlib.closing`:

```python
from contextlib import closing

with closing(humemdb.connect("memory.db")) as conn:
    for body in ("first", "second"):
        with conn.transaction():
            conn.execute("INSERT INTO note(body) VALUES (?)", (body,))
    print(conn.execute("SELECT count(*) FROM note").fetchone()[0])
```

```text
3
```

A program that ends without `close()` loses no committed row. To copy the file, close every connection first. While one is open, make the copy with `VACUUM INTO 'copy.db'`.

## Read-only transactions

A block takes the write lock, so writers wait until it ends. When several reads have to fit together and nothing is written, such as a memory, its relationships, and its history, use a read-only one:

```python
import humemdb

conn = humemdb.connect("snapshot.db")
writer = humemdb.connect("snapshot.db")
conn.execute("CREATE TABLE memory(id INTEGER PRIMARY KEY, body TEXT)")

with conn.transaction(read_only=True):
    print(conn.execute("SELECT count(*) FROM memory").fetchone()[0])
    writer.execute("INSERT INTO memory(body) VALUES ('new')")
    print(conn.cypher("MATCH (m:memory) RETURN count(*) AS n").single()["n"])
    try:
        conn.execute("DELETE FROM memory")
    except humemdb.ProgrammingError:
        print("a write is refused")
print(conn.execute("SELECT count(*) FROM memory").fetchone()[0])
```

```text
0
0
a write is refused
1
```

- The block sees the database as it was when it began, whoever commits meanwhile, another process too. It takes no write lock.
- It takes `SELECT`, `WITH`, and `VALUES` statements that only read, `EXPLAIN QUERY PLAN` of them, and Cypher reads. A statement that SQLite cannot compile raises its own error. Anything else raises `ProgrammingError`. The block goes on after either.
- Its reads run on SQLite, also where the DuckDB copy would answer outside it.
- It runs on a read-only connection of its own, apart from the pool of readers. So it needs a database in a file, and it is refused while the handle has temp tables, temp views, or attached databases.
- Keep it short. While it is open, SQLite cannot restart the WAL file, so the file grows with every write and does not shrink.
- In Rust it is `db.read_transaction(|tx| ...)`, or `db.begin_read()` for one that you end yourself.

A single `SELECT` or Cypher query needs no block: it already sees one state.

## Begin by hand

Code written for `sqlite3` begins a transaction with `execute("BEGIN")` and ends it with `commit()` or `rollback()`. That works here, and it is the same transaction as `with conn.transaction():`.

```python
import humemdb

conn = humemdb.connect("by-hand.db")
conn.execute("CREATE TABLE fact(id INTEGER PRIMARY KEY, body TEXT)")

conn.execute("BEGIN")
try:
    conn.execute("INSERT INTO fact(body) VALUES ('first')")
    print("open:", conn.in_transaction)
    raise ValueError("bad row")
except ValueError:
    conn.rollback()
print("after the rollback:", conn.execute("SELECT count(*) FROM fact").fetchone()[0])

conn.execute("BEGIN IMMEDIATE")
conn.executemany("INSERT INTO fact(body) VALUES (?)", [("a",), ("b",)])
conn.commit()
print("after the commit:", conn.execute("SELECT count(*) FROM fact").fetchone()[0])
```

```text
open: True
after the rollback: 0
after the commit: 2
```

- `BEGIN`, with `DEFERRED`, `IMMEDIATE`, or `EXCLUSIVE` and with or without `TRANSACTION`, takes the writer at once, as a block does, so the three kinds mean the same. `COMMIT`, `END`, and `commit()` commit it. `ROLLBACK` and `rollback()` undo it.
- `in_transaction` is `True` until it ends. `executemany`, `executescript`, and Cypher run in it. A statement that fails leaves the transaction and its earlier writes, unless SQLite rolled the transaction back by itself (`INSERT OR ROLLBACK`, see above): then `in_transaction` is `False` and nothing is kept. Inside a `with` block, `BEGIN` is refused as before, and so is a second `BEGIN`.
- `SAVEPOINT`, `RELEASE`, and `ROLLBACK TO` are refused in it, as in a block.
- Other handles wait for it as for a block, and a statement of another thread on the same connection runs in it.
- Closing the connection, or dropping the last reference to it, rolls it back and gives the writer back. A connection that begins and then idles holds the writer, so a write through another handle raises `OperationalError` after its wait: end the transaction with `COMMIT` or `ROLLBACK`.

## Threads and several handles

- Connecting twice to one file in a process gives two handles on one database, with one writer and shared readers, whatever name reaches the file. Symlinks are followed, and a hard link is found too (on Unix by device and inode, on Windows by volume and file index).
- The path is made absolute when the file is first opened: a connection keeps its file when the program changes its working folder.
- A connection keeps the file that it was opened with. When the file was deleted or replaced while a connection is open, `connect()` on that path raises `OperationalError` ("the file was replaced or deleted while a connection to it is open") and opens nothing: close every connection first. The same error comes from a call that needs a new connection of the pool while the file at the path is another one.
- Threads may share a connection, but a statement on a connection with an open block runs in that block, whichever thread runs it. When threads use blocks, give each thread its own `connect()`.
- A write through another handle waits for an open block or a transaction begun by hand. It raises `OperationalError` when the block holds the writer for more than 5 seconds of its wait.
- A read runs on a read-only connection beside the writer and sees the last commit. It runs on the writer while the writer has temp tables or attached databases, and for `last_insert_rowid()`, `changes()`, and `total_changes()`. A database in memory runs everything on the writer.
- Every call into the engine releases Python's interpreter lock.
- A child made by `os.fork()` (also the `fork` start method of `multiprocessing`, the default on Linux up to Python 3.13) must not use a file that was open at the fork: `connect()` for that file, and any use of a connection or cursor that was open before the fork, raise `InterfaceError`. SQLite's locks of the file are the parent's, and commits of the child could be lost when the parent closes. A file stays open while a statement or a transaction on it still runs, also after its connections are closed. Close every connection and let those end before the fork, or start the child with `multiprocessing.set_start_method("spawn")` (a `subprocess` and `spawn` are not affected). A child may open any other file, and `:memory:`.
- A database in a folder that cannot be written opens when SQLite can read it: the file is read-only in a folder that can be written, or the `-wal` and `-shm` files are beside it already. Without them, SQLite must create them to read a WAL database, so `connect()` raises `OperationalError` that says so: make the folder writable, or close every program that has the database open and copy it, with its `-wal` file, to a folder that is. HumemDB sets no `immutable` mode, which skips the locking and reads wrong data when another program writes the file.
- A parameter that is a list, tuple, or dict nested more than 100 levels deep raises `DataError`. SQL text that contains a NUL character is refused with `ProgrammingError`; a NUL inside a value is a value.

## What a connection refuses

A file is opened in WAL mode with foreign keys on. Settings that would break the one writer beside the readers raise `ProgrammingError`: `PRAGMA query_only`, `locking_mode = EXCLUSIVE`, and a `journal_mode` other than WAL. `connect()` takes a path, never a SQLite URI, so a name that starts with `file:` is refused.

## In Rust

Open one `Database` per file in a process and share it by cloning. A second `Database` on the same file is a second writer, which waits on SQLite's lock. Inside `transaction`, run statements on the transaction it hands you: a call on the `Database` that needs the writer returns `Error::Misuse` instead of waiting for itself. `begin` returns the same transaction as a value, for code that cannot pass a closure.

## Other SQLite programs

!!! danger "Never two SQLite libraries in one process"
    Do not open the same file in the same process with a second SQLite library, such as Python's `sqlite3`. In a [test](https://github.com/humemai/humemdb/blob/main/docs/research/analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits) that lost acknowledged commits.

A HumemDB file is a normal SQLite file, so other programs can read it. A connection waits up to 5 seconds for a lock that another connection holds, then fails. Another program can read a table that has a vector index and change its other columns, but it cannot insert or delete a row of it, or change a key or a vector: the statement fails with `no such function: humemdb_vector_row`.

A program that only reads the file needs nothing else: the [page checksums](#page-checksums) below sit in bytes that every SQLite reads past. A program that writes the file breaks them, unless it keeps them too, and HumemDB then refuses the file as damaged. Write it from HumemDB, or [repair the checksums](#a-program-that-wrote-without-them) after the other program has written.

## What a query sees

Every query reads one committed state of the database, which includes every write that had returned before the query started; inside a write transaction, SQL and Cypher also see that transaction's own writes. No query sees part of a transaction, and a query that cannot meet this returns an error and never older data.

`crates/humemdb/tests/consistency.rs` holds it to this: threads that move money between accounts while readers add up the balances (the sum never changes), a write that has returned and is read at once from the same and from another handle, a delete that stays deleted, a batch that fails halfway and leaves nothing, and a copy of the file taken after a commit.

A text of several SQL statements, `executescript` in Python and `execute_batch` in Rust, is one transaction when it runs outside a block, so that a failure leaves none of the statements before it, where SQLite alone would have committed each as it ran. A statement of the text that controls transactions (`BEGIN`, `COMMIT`, `SAVEPOINT`) or that SQLite refuses inside one (`VACUUM`, `PRAGMA`, `ATTACH`) ends that transaction: the statements before it commit, and the rest runs as SQLite runs it. Inside a block the text runs in the block. The rule is the same for a text that has a graph statement (`CREATE NODE TABLE`, `CREATE REL TABLE`): `PRAGMA foreign_keys = OFF; CREATE NODE TABLE ...; INSERT ...` turns foreign keys off before the rest runs. The text is cut into its statements in one pass, so a text with many `;` inside a string takes time in proportion to its length.

## A read that cannot write

`conn.query` and `conn.cypher` in Rust, and `execute` and `cypher` in Python, run whatever they are given. `conn.read(sql, params)` and `conn.read_cypher(query, params)` (Rust: `Database::read`, `Database::read_cypher`) run a read and nothing else: a statement that would write raises `ProgrammingError` with the code `read_only` and does not run. It also takes `changes()`, `total_changes()`, and `last_insert_rowid()`, which it asks of the connection that writes, and the PRAGMAs that describe the schema or check the file (`table_info` and the others of the [list below](#statements-that-reach-other-files)) or ask one of the settings named there, without a value; other PRAGMAs are refused. Inside a read-only transaction block it takes what the block takes, which is none of these PRAGMAs and functions. They were added in 0.9.0. HumemDB may still write its own tables behind such a read, when it makes or updates its DuckDB copy: your tables stay as they are. Several reads that must see one state go in a [read-only transaction](#read-only-transactions), which takes no write lock either.

```python
import humemdb

conn = humemdb.connect("memory.db")
conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
conn.execute("INSERT INTO person VALUES (1, 'Ada')")
print(conn.read("SELECT name FROM person").fetchall())
try:
    conn.read_cypher("MATCH (p:person) DETACH DELETE p")
except humemdb.ProgrammingError as error:
    print(error.code)
conn.close()
```

```text
[('Ada',)]
read_only
```

## Statements that reach other files

When people or agents that you do not trust write the SQL, open the file with `restricted=True` (Rust: `Options::restricted`), added in 0.9.0. Every connection of it then refuses, with the code `forbidden` where nothing else is said:

- `ATTACH`, `DETACH`, `VACUUM`, and `VACUUM INTO`;
- loading extensions;
- temporary tables, views, and triggers, which other callers of the same handle would see;
- direct writes to the tables that a full-text index keeps its data in (SQLite's defensive mode, with the code `invalid`);
- a value, or a stored row, of more than 128 MiB, with the code `too_large` (in SQLite; what DuckDB takes is limited by `duckdb_memory`);
- every `PRAGMA` but these: `table_info`, `table_xinfo`, `table_list`, `index_list`, `index_info`, `index_xinfo`, `foreign_key_list`, `foreign_key_check`, `integrity_check`, `quick_check`, `user_version`, `defer_foreign_keys` (set only inside a transaction), and `wal_checkpoint`; and, without a value, `application_id`, `busy_timeout`, `cache_size`, `checksum_verification`, `data_version`, `encoding`, `foreign_keys`, `freelist_count`, `journal_mode`, `legacy_alter_table`, `locking_mode`, `max_page_count`, `module_list`, `page_count`, `page_size`, `recursive_triggers`, `schema_version`, `secure_delete`, and `synchronous`.

SQLite's authorizer decides this as it reads the statement, so no way of writing the text gets past it. It limits what a statement reaches, not what it may change in this file: for that, use `read` and `read_cypher`. It does not limit `import_file`, which reads the path that your program gives it. The default is off.

```python
import humemdb

conn = humemdb.connect("shared.db", restricted=True)
try:
    conn.execute("ATTACH 'other.db' AS other")
except humemdb.ProgrammingError as error:
    print(error.code)
conn.close()
```

```text
forbidden
```

## Durability

A file is relaxed by default: `synchronous=NORMAL` with the write-ahead log, which is what Rails, PocketBase, and Litestream set and what SQLite recommends for WAL. A commit returns when its log record is with the operating system and the log is synced at a checkpoint (normally every 4,000 pages of log, about 16 MiB, and later while a long read holds the log back; 1,000 pages in 0.6.0 and before), so a crash of the process loses nothing, and a power cut or an operating system crash may lose the commits since the last sync of the log, never corrupts the file, and leaves the commits that remain in order. A commit took 0.011 ms against 0.2 to 0.3 ms on a runner disk ([#17](https://github.com/humemai/humemdb/issues/17)). `durability="strict"` (`Options::with_durability(Durability::Strict)` in Rust) is `synchronous=FULL`, and `fullfsync=ON` on macOS: a commit returns after its log is on the device, so a power cut loses no commit that was acknowledged, as far as the device honours the sync. In both, readers see the same rows. The class is a setting of the handle, not of the file, and a database in memory has none.

```python
import humemdb

conn = humemdb.connect("durable.db")
print(conn.execute("PRAGMA synchronous").fetchone())
conn.close()
strict = humemdb.connect("durable.db", durability="strict")
print(strict.execute("PRAGMA synchronous").fetchone())
strict.close()
```

```text
(1,)
(2,)
```

## Deleted rows

From 0.7.0, HumemDB opens a database with `PRAGMA secure_delete = ON`: what a delete or an update frees in the file is overwritten with zeros. SQLite's own default, and HumemDB's before 0.7.0, leaves those bytes there until the space is used again. `PRAGMA secure_delete = OFF` (in Rust with `execute_batch`) turns it off for the connection that writes; the setting is not kept in the file, so it is `ON` again after the database is closed and opened, or after `enable_checksums`. The cost is that freed pages are written too, which shows most when you delete large values or drop a table or an index.

Other places can still hold a deleted row. To remove its data completely, after the delete:

1. Optimize each full-text index that held it: `INSERT INTO humemdb_fts_<name>(humemdb_fts_<name>) VALUES('optimize')` for an index named `<name>`, or the same statement with the name of your own FTS5 table.
2. Build each vector index that held it again: `DROP INDEX <name>`, then the `CREATE VECTOR INDEX` statement that made it.
3. If you have run `ANALYZE`, run it again: its statistics can hold sample values of indexed columns.
4. Run `VACUUM` once if the row was deleted by a version before 0.7.0, or with the setting off.
5. If there are `-duckdb` files beside the database, they hold DuckDB's own copy, also one left from a time when DuckDB was on. Close the database and delete them: with DuckDB on, they are built again from the database.
6. Run `PRAGMA wal_checkpoint(TRUNCATE)` last (in Rust with `query`): until then the `-wal` file can hold old pages. The first number of its answer is 0 when it finished, and 1 when a reader or a writer was in the way.
7. Delete or replace the backups and copies made before: they keep what they had.

## Page checksums

SQLite keeps no checksum of a page of its database file, so a flipped bit in a value is read back as the flipped value, and `PRAGMA integrity_check` does not notice. In a test of 300 random one-bit flips in a HumemDB file, 18 gave a wrong answer with a clean `integrity_check`. So a file that HumemDB creates keeps an 8-byte checksum at the end of each page, with SQLite's own checksum VFS (`cksumvfs`, built into HumemDB), and every page read from the file is verified. A page that fails is never an answer: the call raises an error that says what to do (`DatabaseError` in Python, `Error::Corrupt` in Rust). The same 300 flips are all refused now.

```python
import humemdb

checked = humemdb.connect("checked.db")
checked.execute("CREATE TABLE fact(id INTEGER PRIMARY KEY, text TEXT)")
with checked.transaction():
    checked.executemany("INSERT INTO fact VALUES (?, ?)", [(i, "x" * 60) for i in range(400)])
print(checked.checksums, humemdb.connect(":memory:").checksums)
checked.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
checked.close()

data = bytearray(open("checked.db", "rb").read())
data[3 * 4096 + 700] ^= 0x01  # one bit, in the data of one page
open("checked.db", "wb").write(data)

damaged = humemdb.connect("checked.db")
try:
    damaged.execute("SELECT sum(length(text)) FROM fact").fetchall()
    damaged.execute("PRAGMA integrity_check").fetchall()
except humemdb.DatabaseError as error:
    print(str(error)[:61])
```

```text
True False
damaged file: a page of the database file failed its checksum
```

What it costs, counted as user instructions per call on one core, against the same build without it: within 1 percent for a trivial call and for a key lookup whose pages are in the cache, 1.0 percent for a write transaction, 3.6 percent for a scan of a million rows, and about 4,150 instructions for each 4 KB page that is read from the file. The last is 31 percent of a key lookup in a table of 1,000,000 rows that reads a page of the file each time (SQLite's default cache is 2 MB); a database in memory has no file and pays nothing. The checksum takes 8 bytes of each page, so a page holds 4,088 bytes of data and not 4,096, and a file needs up to 8 / 4,088 = 0.196 percent more pages: in a test of the same rows with and without checksums, 200,000 small rows made files of 20,516,864 and 20,516,864 bytes (0.0 percent larger), and 20,000 rows of about 1,000 bytes made a file 16.7 percent larger, because a page then holds 3.42 rows on average and not 3.99: the bound is the 8 bytes only while rows are small against a page.

- **The log.** The write-ahead log has its own checksum on every frame, which SQLite checks: a damaged frame ends the log there, and the database opens at the last whole commit.
- **An older file.** A file that was made before the checksums, or with `Options::with_checksums(false)` in Rust, is opened as it is, without them. `conn.checksums` says which kind a file is, and `conn.enable_checksums()` (`Database::enable_checksums` in Rust) gives it checksums: it sets the reserved bytes and runs `VACUUM`, which rewrites the file, so it needs room for a second copy and no other statement running.
- **A damaged file.** Restore a backup. To read what is left, open a copy and run `PRAGMA checksum_verification = OFF`: the pages are read without the check, and `PRAGMA quick_check` lists what is damaged.
- **A short file.** SQLite reads the last page of a file that ends inside it as zero-filled, without a check, so a cut that removes only the last 8 bytes (the checksum) is not an error: no data is lost. Any longer cut is.

### A program that wrote without them

A program that writes the file without the checksum VFS (the `sqlite3` shell, Python's `sqlite3` in another process) leaves the old checksum on each page it changed, and HumemDB then raises the damaged-file error although the data is fine. The [limits page](limits.md#writing-a-humemdb-file-with-another-sqlite-program) has `repair_checksums`, which puts the checksums right, with a run of it.

### A page from an older state

A checksum covers the bytes of its own page. It finds a page that was damaged, and it cannot find a page that is whole but old. A disk or a file system that drops one page write while the later writes survive (a lost write), or a restore of single pages from a copy of another time, leaves a page with a good checksum and old data. HumemDB opens the file and answers from it. `PRAGMA integrity_check` finds the page only when it disagrees with another page, for example an index row whose table row is not there.

A test ([#415](https://github.com/humemai/humemdb/issues/415), `bench/crash/tests/torn.rs`, seed 158) takes a file after a checkpoint at commit 32 with an empty log, puts back one page from the same file as it was at commit 16 (a page that the commits since then changed), and opens it. 300 cases:

| outcome | cases |
|---|---:|
| opens, and the rows are those of commit 32 (the old page held nothing that mattered) | 30 |
| refused by SQLite or by the checksum | 61 |
| `integrity_check` reports it | 104 |
| opens, `integrity_check` is `ok`, and rows or balances are wrong | 105 |

With the log of the newer commits still beside the file, the same kind of damage is consistent in 304 of 304 cases (seed 9), because the log holds the newer page and SQLite reads it first. The limit is a file with nothing newer than the page.

What to do:

- Restore a database as a whole. Never put back single pages, or a database file from one time and a log (`-wal`) from another.
- Back up with `VACUUM INTO 'backup.db'`: it writes one file of one committed state, with its checksums and no log ([tested](https://github.com/humemai/humemdb/blob/main/crates/humemdb/tests/consistency.rs)). To restore it, close every connection to the database first (a connection that stays open keeps the old file, and `connect()` refuses the path until it is closed), put the file where the database was, and delete the `-wal` and `-shm` files that are beside it. A log of a newer state beside an older file is not covered: the tests did not give one answer for it. With DuckDB there is also `<file>-duckdb`, a copy of your rows: a backup does not need it, a restored file does not use an old one, and [the limits page](limits.md#what-a-write-costs-while-the-duckdb-copy-exists) says when to delete it. A backup larger than the page cache that 0.5.0 or earlier wrote has wrong checksums and is refused as damaged, although its data is whole: run `repair_checksums` on it ([#836](https://github.com/humemai/humemdb/issues/836)).
- Do not read a clean `integrity_check` as "this is the newest state". HumemDB has no `check` command of its own: `PRAGMA integrity_check` and `PRAGMA quick_check` (for example `humemdb FILE "PRAGMA integrity_check"`) read the pages and test their structure and indexes, and 105 of the 300 files above pass them. After a restore, look for a row that you know was written last.
- A file and a log that are both from one older time are a valid database of that time, and nothing detects it, here or in SQLite. Only a record kept elsewhere can: the number of commits, or the time of the newest row.

HumemDB does not fix this. It keeps the checksums of SQLite's `cksumvfs` as SQLite defines them: a check for a page that is whole but old needed a sidecar file (a database would no longer be one file) and a changed copy of SQLite's own `cksumvfs.c`, and that cost more than the limit does ([#415](https://github.com/humemai/humemdb/issues/415) stays open as a known limitation; a page map was built and removed in [422](https://github.com/humemai/humemdb/issues/422)).
