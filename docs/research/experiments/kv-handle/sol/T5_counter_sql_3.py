import threading
import time

NS = "agent1"
KEY = "hits"
THREADS = 2
INCREMENTS = 100

DDL = (
    "CREATE TABLE IF NOT EXISTS kv ("
    " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
    " PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# Atomic counter: a single upsert, so the read and the add happen in one statement.
INCR = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v = v + 1, expires = excluded.expires"
)

READ = "SELECT v FROM kv WHERE ns = ? AND k = ?"


def _run(conn, sql, params=()):
    # Retry only when another connection holds the write lock.
    for _ in range(100000):
        try:
            return conn.execute(sql, params)
        except Exception as e:
            msg = str(e).lower()
            if "locked" not in msg and "busy" not in msg:
                raise
            time.sleep(0.0005)
    raise RuntimeError("database stayed locked")


def _worker(connect, errors):
    try:
        conn = connect()
        try:
            for _ in range(INCREMENTS):
                # The first increment inserts 1; later ones add 1 to the stored value.
                _run(conn, INCR, (NS, KEY, 1, None))
        finally:
            conn.close()
    except BaseException as e:
        errors.append(e)


def solve(connect):
    setup = connect()
    try:
        _run(setup, DDL)
    finally:
        setup.close()

    errors = []
    threads = [
        threading.Thread(target=_worker, args=(connect, errors))
        for _ in range(THREADS)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise errors[0]

    conn = connect()
    try:
        rows = _run(conn, READ, (NS, KEY)).fetchall()
    finally:
        conn.close()
    return int(rows[0][0])
