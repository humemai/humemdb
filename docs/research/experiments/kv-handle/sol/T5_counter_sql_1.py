import threading
import time

NS = "agent1"
KEY = "hits"
INCREMENTS_PER_THREAD = 100
THREADS = 2

CREATE_KV = (
    "CREATE TABLE IF NOT EXISTS kv ("
    " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
    " PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# One statement per increment. Each execute autocommits, so the read-modify-write
# happens inside a single atomic upsert and no increment is lost.
INCREMENT = (
    "INSERT INTO kv (ns, k, v, expires) VALUES (?,?,?,?) "
    "ON CONFLICT (ns, k) DO UPDATE SET v = v + 1"
)

READ = "SELECT v FROM kv WHERE ns = ? AND k = ?"


def _with_retry(fn):
    # A "locked" or "busy" error is raised before the statement runs, so
    # retrying it cannot apply an increment twice.
    delay = 0.001
    while True:
        try:
            return fn()
        except Exception as exc:
            msg = str(exc).lower()
            if "locked" not in msg and "busy" not in msg:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 0.05)


def _close(conn):
    close = getattr(conn, "close", None)
    if close is not None:
        close()


def _worker(connect, errors):
    try:
        conn = connect()
        try:
            for _ in range(INCREMENTS_PER_THREAD):
                _with_retry(lambda: conn.execute(INCREMENT, (NS, KEY, 1, None)))
        finally:
            _close(conn)
    except BaseException as exc:
        errors.append(exc)


def solve(connect):
    setup = connect()
    try:
        _with_retry(lambda: setup.execute(CREATE_KV))
        setup_errors = []
    finally:
        _close(setup)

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

    reader = connect()
    try:
        rows = _with_retry(lambda: reader.execute(READ, (NS, KEY)).fetchall())
    finally:
        _close(reader)

    return int(rows[0][0])
