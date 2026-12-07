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

A program that only reads the file needs nothing else: the [page checksums](#page-checksums) below sit in bytes that every SQLite reads past. A program that writes the file breaks them, unless it keeps them too, and HumemDB then refuses the file as damaged. Write it from HumemDB, or [repair the checksums](#a-program-that-wrote-without-them) after the other program has written.

## What a query sees

Every query reads one committed state of the database, which includes every write that had returned before the query started; inside a write transaction, SQL and Cypher also see that transaction's own writes. No query sees part of a transaction, and a query that cannot meet this returns an error and never older data.

`crates/humemdb/tests/consistency.rs` holds it to this: threads that move money between accounts while readers add up the balances (the sum never changes), a write that has returned and is read at once from the same and from another handle, a delete that stays deleted, a batch that fails halfway and leaves nothing, and a copy of the file taken after a commit.

A text of several SQL statements, `executescript` in Python and `execute_batch` in Rust, is one transaction when it runs outside a block, so that a failure leaves none of the statements before it, where SQLite alone would have committed each as it ran. A statement of the text that controls transactions (`BEGIN`, `COMMIT`, `SAVEPOINT`) or that SQLite refuses inside one (`VACUUM`, `PRAGMA`, `ATTACH`) ends that transaction: the statements before it commit, and the rest runs as SQLite runs it. Inside a block the text runs in the block.

## Durability

A file is strict by default: a commit returns after its write-ahead log is on the device (`synchronous=FULL`, and `fullfsync=ON` on macOS), so a power cut or an operating system crash loses no commit that was acknowledged, as far as the device honours the sync. `durability="relaxed"` (`Options::with_durability(Durability::Relaxed)` in Rust) is `synchronous=NORMAL`: the log is synced at a checkpoint, a power cut may lose the newest commits and never corrupts the file, and a commit took 0.011 ms against 0.2 to 0.3 ms on a runner disk ([#17](https://github.com/humemai/humemdb/issues/17)). In both, a crash of the process loses nothing, and readers see the same rows. The class is a setting of the handle, not of the file, and a database in memory has none.

```python
import humemdb

conn = humemdb.connect("durable.db")
print(conn.execute("PRAGMA synchronous").fetchone())
conn.close()
relaxed = humemdb.connect("durable.db", durability="relaxed")
print(relaxed.execute("PRAGMA synchronous").fetchone())
relaxed.close()
```

```text
(2,)
(1,)
```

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

What it costs, counted as user instructions per call on one core, against the same build without it: within 1 percent for a trivial call and for a key lookup whose pages are in the cache, 1.0 percent for a write transaction, 3.6 percent for a scan of a million rows, and about 4,150 instructions for each 4 KB page that is read from the file. The last is 31 percent of a key lookup in a table of 1,000,000 rows that reads a page of the file each time (SQLite's default cache is 2 MB); a database in memory has no file and pays nothing. The checksum takes 8 bytes of each page, so a page holds 4,088 bytes of data and not 4,096, and a file needs up to 8 / 4,088 = 0.196 percent more pages: in a test of the same rows with and without checksums, 200,000 small rows made files of 20,516,864 and 20,516,864 bytes (0.0 percent larger), and 20,000 rows of about 1,000 bytes made a file 16.7 percent larger, because a page then holds 3.42 rows on average and not 3.99: the bound is the 8 bytes only while rows are small against a page. The page map below costs 8 bytes per page in a file of its own (0.195 percent of the file). Measured against the same build without the map, on cores 0-3 of the laptop (5 runs in alternating order, medians; a file of 5,560 pages): a scan that reads all 5,560 pages from the file takes +0.1 percent user instructions (+44.9 instructions, user and kernel, for each page read); a key lookup +0.4 percent user instructions and +5.4 percent time; a commit of 4 row updates with strict durability -1.3 percent time (+6.1 percent kernel instructions, the 8-byte writes and one more sync for each checkpoint); a checkpoint of about 3,308 pages +18.4 percent time (8,656 to 10,248 ns for each page).

- **The log.** The write-ahead log has its own checksum on every frame, which SQLite checks: a damaged frame ends the log there, and the database opens at the last whole commit.
- **An older file.** A file that was made before the checksums, or with `Options::with_checksums(false)` in Rust, is opened as it is, without them. `conn.checksums` says which kind a file is, and `conn.enable_checksums()` (`Database::enable_checksums` in Rust) gives it checksums: it sets the reserved bytes and runs `VACUUM`, which rewrites the file, so it needs room for a second copy and no other statement running.
- **A damaged file.** Restore a backup. To read what is left, open a copy and run `PRAGMA checksum_verification = OFF`: the pages are read without the check, and `PRAGMA quick_check` lists what is damaged.
- **A short file.** SQLite reads the last page of a file that ends inside it as zero-filled, without a check, so a cut that removes only the last 8 bytes (the checksum) is not an error: no data is lost. Any longer cut is.

### A program that wrote without them

A program that writes the file without the checksum VFS (the `sqlite3` shell, Python's `sqlite3` in another process) leaves the old checksum on each page it changed, and HumemDB then raises the damaged-file error although the data is fine. The [limits page](limits.md#writing-a-humemdb-file-with-another-sqlite-program) has the three statements that put the checksums right, with a run of them.

### A page from an older state

A checksum covers the bytes of its own page. It finds a page that was damaged, and it cannot find a page that is whole but old. A disk or a file system that drops one page write while the later writes survive (a lost write), or a restore of single pages from a copy of another time, leaves a page with a good checksum and old data, and a file with only the checksums would open and answer from it (#415). So a file keeps one more file beside it, the page map `FILE-pages` (`app.db-pages` for `app.db`): for each page, 8 bytes, the checksum that the page got at its last write. A read compares the checksum in the page with the map's, and a page that is whole but not the one that was last written is refused like a damaged one, with its own text: "a page of the database file is not the one that the last write left". The page layout does not change.

A test ([#415](https://github.com/humemai/humemdb/issues/415), `bench/crash/tests/torn.rs`, seed 158) takes a file after a checkpoint at commit 32 with an empty log, puts back one page from the same file as it was at commit 16 (a page that the commits since then changed), and opens it. 300 cases:

| outcome | before the page map | with it |
|---|---:|---:|
| opens, and the rows are those of commit 32 (the old page held nothing that mattered) | 30 | 0 |
| refused by SQLite or by the checksum | 61 | 0 |
| `integrity_check` reports it | 104 | 0 |
| opens, `integrity_check` is `ok`, and rows or balances are wrong | 105 | 0 |
| refused by the page map, with its own text | 0 | 300 |

With the log of the newer commits still beside the file, the same kind of damage is consistent in 304 of 304 cases (seed 9), because the log holds the newer page and SQLite reads it first.

How it is kept:

- **Written with the page.** Only a checkpoint writes pages to the database file. For each page it writes, the checksum VFS first writes the page's 8 bytes to the map, then the page. Before the database file is synced, the map is synced, so the map is on the device no later than the pages are. No new lock is taken: a checkpoint holds the checkpoint lock of the write-ahead log (another process cannot checkpoint at the same time), and a file that is not in WAL mode is written under the lock that SQLite already takes.
- **A crash at any step.** The pages in doubt are the ones that a checkpoint had not finished, and they are still in the log until the database file is synced, so SQLite reads them from the log and the next checkpoint writes their entries again. A kill or a power cut at each step of the map update (an abort and an I/O error at each of three named points, and the power-cut shim) leaves a file that opens, with every acknowledged commit and no refusal.
- **Read.** Each connection keeps the blocks of the map that it has read (512 pages in 4 KB). When a page differs from its entry, the block is read again before the refusal, since another process may have written the page since.
- **A file with checksums and no map is refused.** A file that was made before the map, or copied without the file that ends in `-pages`, answers every read with "the database file has page checksums and no page map". `humemdb.build_page_map("app.db")` (`Database::build_page_map` in Rust) builds it: it needs the file to itself, reads every page, refuses a page that fails its own checksum, and trusts the file as it is, so run it only on a file that you know is right. It is a call of its own, never part of `open`.
- **Copy and restore.** `VACUUM INTO 'backup.db'` writes `backup.db` and `backup.db-pages`. Move, copy, back up, and restore the two files together, and delete the `-wal` and `-shm` files that are beside an old database file.

What it cannot see: a whole older snapshot, with the database file, the map, and the log all from one moment, is a valid database of that moment and nothing in it says it is old. Only a record kept elsewhere can, such as the number of commits or the time of the newest row. A map that is itself lost or damaged gives a refusal and never a wrong answer. A connection compares with the blocks of the map that it read first, so a page that another process rewrote since, and that the disk then lost, is found when the connection reads the block again (a new connection does).

What to do:

- Restore a database as a whole, the file and its map together. Never put back single pages, or a database file from one time and a log (`-wal`) from another.
- Back up with `VACUUM INTO 'backup.db'`: it writes one committed state, with its checksums, its map, and no log ([tested](https://github.com/humemai/humemdb/blob/main/crates/humemdb/tests/consistency.rs)). To restore it, put both files where the database was, and delete the `-wal` and `-shm` files that are beside them. A log of a newer state beside an older file is not covered: the tests did not give one answer for it.
- A clean `PRAGMA integrity_check` still does not say "this is the newest state" for a whole older snapshot: look for a row that you know was written last after a restore. `integrity_check` and `quick_check` read every page, so they raise the page map's refusal for a page that is old.

The design is in [#415](https://github.com/humemai/humemdb/issues/415), the build in [#418](https://github.com/humemai/humemdb/issues/418).
