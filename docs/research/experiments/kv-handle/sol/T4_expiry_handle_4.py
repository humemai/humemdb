import time

from kvhandle import kv


def solve(connect):
    # One connection and one handle for this namespace.
    conn = connect()
    h = kv(conn, "agent1")

    # tok:1 expires 2 seconds after it is stored; tok:2 never expires.
    h.put("tok:1", "abc", ttl=2)
    h.put("tok:2", "keep")

    # Read at once: tok:1 must still be there.
    first = h.get("tok:1")

    # Wait past the 2 second lifetime, then read again: tok:1 must be missing.
    time.sleep(3)
    second = h.get("tok:1")

    # Live keys of the namespace, sorted ascending (expired keys are excluded).
    live = h.scan("")

    # Physically remove the expired data from the database.
    h.sweep()

    return [first, second, live]
