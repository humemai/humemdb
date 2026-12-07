import threading

from kvhandle import kv

NAMESPACE = "agent1"
KEY = "hits"
INCREMENTS_PER_THREAD = 100
THREADS = 2


def solve(connect):
    errors = []

    def worker():
        # Each thread gets its own connection and its own handle.
        conn = connect()
        try:
            h = kv(conn, NAMESPACE)
            for _ in range(INCREMENTS_PER_THREAD):
                h.incr(KEY)
        except BaseException as exc:  # keep the failure, re-raise after join
            errors.append(exc)
        finally:
            close = getattr(conn, "close", None)
            if close is not None:
                close()

    threads = [threading.Thread(target=worker) for _ in range(THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if errors:
        raise errors[0]

    # Read the final value on a fresh connection.
    conn = connect()
    try:
        h = kv(conn, NAMESPACE)
        raw = h.get(KEY)
    finally:
        close = getattr(conn, "close", None)
        if close is not None:
            close()

    if raw is None:
        return 0
    return int(raw.decode("ascii"))
