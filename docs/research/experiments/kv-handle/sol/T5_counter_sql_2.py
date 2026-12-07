import threading
import time

NS = 'agent1'
KEY = b'hits'
INCREMENTS_PER_THREAD = 100
THREAD_COUNT = 2

DDL = (
    "CREATE TABLE IF NOT EXISTS kv ("
    "ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
    "PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# One statement per increment: the insert-or-update is atomic, so two
# connections can never read the same old value and both write it back.
INCREMENT = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v = v + 1"
)

READ = "SELECT v FROM kv WHERE ns = ? AND k = ?"


def _execute(conn, sql, params=()):
    # Two writers can collide on the database lock. A statement that fails
    # with a lock error has not committed, so retrying it is safe.
    for _ in range(1000):
        try:
            return conn.execute(sql, params)
        except Exception as exc:
            message = str(exc).lower()
            if 'locked' not in message and 'busy' not in message:
                raise
            time.sleep(0.005)
    raise RuntimeError('database stayed locked after retries')


def _worker(connect, errors):
    conn = None
    try:
        conn = connect()
        for _ in range(INCREMENTS_PER_THREAD):
            _execute(conn, INCREMENT, (NS, KEY, 1, None))
    except Exception as exc:
        errors.append(exc)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def solve(connect):
    # Create the table once, before any thread starts.
    setup = connect()
    try:
        _execute(setup, DDL)
    finally:
        try:
            setup.close()
        except Exception:
            pass

    errors = []
    threads = [
        threading.Thread(target=_worker, args=(connect, errors))
        for _ in range(THREAD_COUNT)
    ]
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
        try:
            reader.close()
        except Exception:
            pass
    return int(rows[0][0])
