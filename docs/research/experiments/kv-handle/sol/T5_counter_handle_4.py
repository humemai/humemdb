import threading

from kvhandle import kv

NAMESPACE = "agent1"
KEY = "hits"
INCREMENTS_PER_THREAD = 100
THREAD_COUNT = 2


def _worker(connect, errors):
    # Each thread opens its own connection and its own handle.
    conn = None
    try:
        conn = connect()
        h = kv(conn, NAMESPACE)
        for _ in range(INCREMENTS_PER_THREAD):
            h.incr(KEY)
    except BaseException as exc:  # reported back to the caller of solve()
        errors.append(exc)
    finally:
        if conn is not None and hasattr(conn, "close"):
            conn.close()


def solve(connect):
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

    conn = connect()
    try:
        raw = kv(conn, NAMESPACE).get(KEY)
    finally:
        if hasattr(conn, "close"):
            conn.close()
    return int(raw)
