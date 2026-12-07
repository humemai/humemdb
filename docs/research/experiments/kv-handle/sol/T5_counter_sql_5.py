import random
import threading
import time

NS = "agent1"
KEY = b"hits"
INCREMENTS_PER_THREAD = 100
THREADS = 2
MAX_ATTEMPTS = 10000

CREATE_KV = (
    "CREATE TABLE IF NOT EXISTS kv ("
    " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
    " PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# One statement per increment: the insert-or-add is a single atomic upsert,
# so two connections cannot read the same old value and lose an update.
INCREMENT = (
    "INSERT INTO kv (ns, k, v, expires) VALUES (?, ?, 1, NULL) "
    "ON CONFLICT (ns, k) DO UPDATE SET v = v + 1"
)

GET = "SELECT v FROM kv WHERE ns = ? AND k = ?"


def _is_busy(exc):
    text = str(exc).lower()
    return "locked" in text or "busy" in text


def _increment_once(conn):
    # Retry only when another writer holds the database; any other error is raised.
    for attempt in range(MAX_ATTEMPTS):
        try:
            conn.execute(INCREMENT, (NS, KEY))
            return
        except Exception as exc:
            if not _is_busy(exc) or attempt == MAX_ATTEMPTS - 1:
                raise
            time.sleep(random.uniform(0.0005, 0.005))


def _worker(connect, errors):
    conn = None
    try:
        conn = connect()
        for _ in range(INCREMENTS_PER_THREAD):
            _increment_once(conn)
    except BaseException as exc:
        errors.append(exc)
    finally:
        if conn is not None:
            conn.close()


def solve(connect):
    setup = connect()
    try:
        setup.execute(CREATE_KV)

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

        rows = setup.execute(GET, (NS, KEY)).fetchall()
        return int(rows[0][0])
    finally:
        setup.close()
