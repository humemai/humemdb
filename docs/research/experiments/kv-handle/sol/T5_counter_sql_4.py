import random
import threading
import time

# Key-value convention: one table, plain SQL. The counter is an integer in v.
NS = "agent1"
KEY = b"hits"
THREADS = 2
INCREMENTS_PER_THREAD = 100

CREATE_KV = (
    "CREATE TABLE IF NOT EXISTS kv ("
    "ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
    "PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# One statement per increment, so the read-modify-write happens inside a
# single autocommit write and no increment is lost between threads.
INCREMENT = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v = v + 1"
)

READ = "SELECT v FROM kv WHERE ns = ? AND k = ?"


def _execute(conn, sql, params):
    # If another connection holds the write lock, retry the whole statement.
    # A statement that failed on a lock did not apply, so retrying is safe.
    delay = 0.001
    for attempt in range(2000):
        try:
            return conn.execute(sql, params)
        except Exception as exc:
            msg = str(exc).lower()
            if ("locked" in msg or "busy" in msg) and attempt < 1999:
                time.sleep(delay + random.random() * delay)
                delay = min(delay * 2, 0.05)
                continue
            raise


def _close(conn):
    close = getattr(conn, "close", None)
    if close is not None:
        close()


def solve(connect):
    setup = connect()
    try:
        _execute(setup, CREATE_KV, ())
    finally:
        _close(setup)

    errors = []

    def worker():
        try:
            conn = connect()
            try:
                for _ in range(INCREMENTS_PER_THREAD):
                    _execute(conn, INCREMENT, (NS, KEY, 1, None))
            finally:
                _close(conn)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise errors[0]

    reader = connect()
    try:
        rows = _execute(reader, READ, (NS, KEY)).fetchall()
    finally:
        _close(reader)
    return int(rows[0][0])
