import time

from kvhandle import kv


def solve(connect):
    # One connection and one handle for this task, namespace 'agent1'.
    conn = connect()
    h = kv(conn, "agent1")

    # 'tok:1' expires 2 seconds after it is stored; 'tok:2' never expires.
    h.put("tok:1", "abc", ttl=2)
    h.put("tok:2", "keep")

    # Read 'tok:1' at once: it must still be there.
    first = h.get("tok:1")

    # Wait past the expiry, then read again: it must now read as None.
    time.sleep(3)
    second = h.get("tok:1")

    # Live keys of the namespace, sorted ascending (bytes).
    live = h.scan("")

    # Physically remove the expired rows from the database.
    h.sweep()

    return [first, second, live]
