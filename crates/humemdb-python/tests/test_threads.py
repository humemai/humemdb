import gc
import subprocess
import sys
import threading
import time

import pytest

import humemdb

ROWS = 200


def test_readers_run_beside_a_writer_and_see_only_commits(path):
    setup = humemdb.connect(path)
    setup.execute("CREATE TABLE t(x INTEGER)")
    in_block = threading.Event()
    done = threading.Event()
    seen = []
    errors = []

    def write():
        conn = humemdb.connect(path)
        try:
            with conn.transaction():
                for i in range(ROWS // 2):
                    conn.execute("INSERT INTO t VALUES (?)", (i,))
                in_block.set()
                time.sleep(0.3)  # readers run now
                for i in range(ROWS // 2, ROWS):
                    conn.execute("INSERT INTO t VALUES (?)", (i,))
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            done.set()

    def read():
        conn = humemdb.connect(path)
        try:
            in_block.wait(5)
            while not done.is_set():
                seen.append(conn.execute("SELECT count(*) FROM t").fetchone()[0])
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=f) for f in (write, read, read)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert not errors and not any(t.is_alive() for t in threads)
    # the readers ran while the block was open, and never saw half of it
    assert seen and set(seen) <= {0, ROWS}
    assert setup.execute("SELECT count(*) FROM t").fetchone() == (ROWS,)


def test_a_read_sees_each_commit_of_the_other_handle_and_of_its_own(path):
    """Reads after commits (#713): the idle writer answers them, and what it answers is current."""
    a = humemdb.connect(path)
    b = humemdb.connect(path)
    a.execute("CREATE TABLE t(x INTEGER)")
    for i in range(1, 40):
        (a if i % 2 else b).execute("INSERT INTO t VALUES (?)", (i,))
        for conn in (a, b):
            assert conn.execute("SELECT count(*), sum(x) FROM t").fetchone() == (i, i * (i + 1) // 2)


def test_a_database_made_in_one_thread_and_used_in_another_gives_current_reads(path):
    box = {}
    t = threading.Thread(target=lambda: box.update(conn=humemdb.connect(path)))
    t.start()
    t.join()
    conn = box["conn"]
    conn.execute("CREATE TABLE t(x INTEGER)")
    out = []
    worker = threading.Thread(
        target=lambda: [
            (
                conn.execute("INSERT INTO t VALUES (?)", (i,)),
                out.append(conn.execute("SELECT count(*) FROM t").fetchone()[0]),
            )
            for i in range(20)
        ]
    )
    worker.start()
    worker.join()
    assert out == list(range(1, 21))


def test_reads_from_a_thread_pool_and_asyncio_see_every_commit(path):
    import asyncio
    from concurrent.futures import ThreadPoolExecutor

    conn = humemdb.connect(path)
    conn.execute("CREATE TABLE t(x INTEGER)")
    conn.execute("INSERT INTO t VALUES (1)")  # one thread has used the handle

    def count():
        return conn.execute("SELECT count(*) FROM t").fetchone()[0]

    with ThreadPoolExecutor(4) as pool:
        for i in range(2, 12):
            conn.execute("INSERT INTO t VALUES (?)", (i,))
            assert list(pool.map(lambda _: count(), range(8))) == [i] * 8

    async def main():
        for i in range(12, 20):
            await asyncio.to_thread(conn.execute, "INSERT INTO t VALUES (?)", (i,))
            assert await asyncio.to_thread(count) == i

    asyncio.run(main())
    assert count() == 19


def test_a_writer_waits_for_a_block_without_holding_the_interpreter(path):
    a = humemdb.connect(path)
    a.execute("CREATE TABLE t(x INTEGER)")
    b = humemdb.connect(path)
    finished = threading.Event()

    def other():
        # waits for the writer that the block below holds, with the interpreter lock released
        b.execute("INSERT INTO t VALUES (2)")
        finished.set()

    with a.transaction():
        a.execute("INSERT INTO t VALUES (1)")
        t = threading.Thread(target=other)
        t.start()
        # this thread keeps running Python while the other one waits
        assert not finished.wait(0.3)
        assert sum(range(100_000)) > 0
    t.join(10)
    assert finished.is_set()
    assert a.execute("SELECT x FROM t ORDER BY x").fetchall() == [(1,), (2,)]


def test_in_transaction_does_not_hold_the_interpreter_while_a_statement_runs(path):
    conn = humemdb.connect(path)
    slow = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 8000000) SELECT count(*) FROM c"
    took = []

    def statement():
        start = time.monotonic()
        conn.execute(slow).fetchall()
        took.append(time.monotonic() - start)

    def peek():
        time.sleep(0.05)
        # reads the connection's state while the statement of the block runs (#172)
        conn.in_transaction

    gaps = []
    with conn.transaction():
        a = threading.Thread(target=statement)
        b = threading.Thread(target=peek)
        a.start()
        b.start()
        last = time.monotonic()
        while a.is_alive():
            # this thread needs the interpreter lock after each sleep
            time.sleep(0.01)
            now = time.monotonic()
            gaps.append(now - last)
            last = now
        a.join()
        b.join()
    conn.close()
    # held, the interpreter stands still from the read (0.05 s in) to the statement's end, which
    # is over half of any statement of 0.4 s or more; a shorter one proves nothing either way
    if took[0] >= 0.4:
        assert max(gaps) < took[0] / 2, (
            f"the interpreter stood still for {max(gaps):.2f} s of a {took[0]:.2f} s statement"
        )


def test_close_while_a_block_waits_for_the_writer_leaves_no_block(path):
    a = humemdb.connect(path)
    a.execute("CREATE TABLE t(x INTEGER)")
    b = humemdb.connect(path)
    entered = []

    def begin():
        try:
            with a.transaction():
                entered.append("block")
                a.execute("INSERT INTO t VALUES (1)")
        except humemdb.Error as e:
            entered.append(e)

    with b.transaction():  # holds the writer
        t = threading.Thread(target=begin)
        t.start()
        time.sleep(0.3)  # the block of `a` waits for the writer now
        a.close()
    t.join(10)
    assert len(entered) == 1 and isinstance(entered[0], humemdb.ProgrammingError), entered
    assert "closed" in str(entered[0])
    # the block did not open, and the writer is free
    assert b.execute("SELECT count(*) FROM t").fetchone() == (0,)
    b.execute("INSERT INTO t VALUES (2)")
    b.close()


def test_a_write_through_a_second_handle_does_not_wait_for_a_block_without_end(path):
    a = humemdb.connect(path)
    a.execute("CREATE TABLE t(x INTEGER)")
    b = humemdb.connect(path)
    got = []

    def other():
        try:
            b.execute("INSERT INTO t VALUES (2)")
            got.append(None)
        except humemdb.Error as e:
            got.append(e)

    with a.transaction():
        t = threading.Thread(target=other, daemon=True)
        t.start()
        # the block waits for the thread, which waits for the block's writer
        t.join(15)
        assert not t.is_alive(), "the write waited for the block without end"
    assert isinstance(got[0], humemdb.OperationalError) and "end the block" in str(got[0]), got
    a.close()
    b.close()


# Reads a file from another process, in a transaction that lasts until its stdin closes: no
# checkpoint can move the WAL past what it reads.
HOLD_READ = """
import sqlite3, sys
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("BEGIN")
c.execute("SELECT count(*) FROM t").fetchone()
print("reading", flush=True)
sys.stdin.read()
"""


@pytest.mark.parametrize("block", [False, True], ids=["last handle", "last handle with a block"])
def test_collecting_a_connection_does_not_hold_the_interpreter(path, block):
    conn = humemdb.connect(path)
    conn.execute("CREATE TABLE t(x BLOB)")
    reader = subprocess.Popen(
        [sys.executable, "-c", HOLD_READ, str(path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert reader.stdout.readline() == "reading\n"
        # a large WAL that the close of the last connection has to checkpoint
        for _ in range(10):
            conn.execute(
                "INSERT INTO t WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c "
                "WHERE i < 20) SELECT randomblob(1000000) FROM c"
            )
    finally:
        reader.communicate(timeout=30)
    if block:
        conn.transaction().__enter__()
        conn.execute("INSERT INTO t VALUES (randomblob(1000000))")
    wal = path.with_name(path.name + "-wal")
    size = wal.stat().st_size

    gaps = []
    stop = threading.Event()
    ticking = threading.Event()

    def tick():
        last = time.monotonic()
        while not stop.is_set():
            ticking.set()
            # this thread needs the interpreter lock after each sleep
            time.sleep(0.005)
            now = time.monotonic()
            gaps.append(now - last)
            last = now

    thread = threading.Thread(target=tick)
    thread.start()
    ticking.wait(5)
    time.sleep(0.05)
    start = time.monotonic()
    del conn
    gc.collect()
    took = time.monotonic() - start
    time.sleep(0.05)
    stop.set()
    thread.join()
    left = wal.stat().st_size if wal.exists() else 0
    print(f"WAL {size} bytes before, {left} after; the drop took {took:.3f} s; longest stall {max(gaps):.3f} s")
    # the drop closed the last connection, which checkpoints the WAL and removes it
    assert size > 100_000_000 and left == 0
    # held, the interpreter stands still for the whole drop; a short drop proves nothing either way
    if took < 0.2:
        pytest.skip(f"the drop took {took:.3f} s, too short to tell")
    assert max(gaps) < took / 2, f"the interpreter stood still for {max(gaps):.2f} s of a {took:.2f} s drop"
