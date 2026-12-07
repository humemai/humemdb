import threading

from kvhandle import kv

NAMESPACE = "agent1"
KEY = "hits"
INCREMENTS_PER_THREAD = 100
THREADS = 2


def _close(conn):
    close = getattr(conn, "close", None)
    if close is not None:
        close()


def solve(connect):
    errors = []

    def worker():
        # Each thread opens its own connection and its own handle.
        conn = None
        try:
            conn = connect()
            h = kv(conn, NAMESPACE)
            for _ in range(INCREMENTS_PER_THREAD):
                h.incr(KEY)
        except BaseException as exc:
            errors.append(exc)
        finally:
            if conn is not None:
                _close(conn)

    threads = [threading.Thread(target=worker) for _ in range(THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if errors:
        raise errors[0]

    conn = connect()
    try:
        h = kv(conn, NAMESPACE)
        raw = h.get(KEY)
    finally:
        _close(conn)

    if raw is None:
        return 0
    if isinstance(raw, bytes):
        raw = raw.decode("ascii")
    return int(raw)
