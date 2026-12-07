import time

from kvhandle import kv


def solve(connect):
    conn = connect()
    h = kv(conn, "agent1")
    h.put("tok:1", "abc", ttl=2)
    h.put("tok:2", "keep")
    first = h.get("tok:1")
    time.sleep(3)
    second = h.get("tok:1")
    live = h.scan("")
    h.sweep()
    return [first, second, live]
