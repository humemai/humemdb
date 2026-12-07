import threading

from kvhandle import kv

NAMESPACE = "agent1"
KEY = "hits"
INCREMENTS_PER_THREAD = 100
THREAD_COUNT = 2


def solve(connect):
    errors = []

    def worker():
        # Each thread opens its own connection and its own handle.
        conn = connect()
        try:
            h = kv(conn, NAMESPACE)
            for _ in range(INCREMENTS_PER_THREAD):
                h.incr(KEY, 1)
        except Exception as exc:  # surface failures in the main thread
            errors.append(exc)
        finally:
            close = getattr(conn, "close", None)
            if callable(close):
                close()

    threads = [threading.Thread(target=worker) for _ in range(THREAD_COUNT)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if errors:
        raise errors[0]

    # Read the final value on a fresh connection.
    conn = connect()
    try:
        raw = kv(conn, NAMESPACE).get(KEY)
    finally:
        close = getattr(conn, "close", None)
        if callable(close):
            close()

    return int(raw)
