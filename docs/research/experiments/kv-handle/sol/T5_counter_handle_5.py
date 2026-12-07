import threading

from kvhandle import kv

NAMESPACE = "agent1"
KEY = "hits"
INCREMENTS_PER_THREAD = 100
THREADS = 2


def solve(connect):
    errors = []

    def worker():
        try:
            conn = connect()
            h = kv(conn, NAMESPACE)
            for _ in range(INCREMENTS_PER_THREAD):
                h.incr(KEY)
        except BaseException as exc:  # surface thread failures to the caller
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if errors:
        raise errors[0]

    conn = connect()
    h = kv(conn, NAMESPACE)
    # incr with by=0 returns the current value as an int without changing it.
    return int(h.incr(KEY, 0))
