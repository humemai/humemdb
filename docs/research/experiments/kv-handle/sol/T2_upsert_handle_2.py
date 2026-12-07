from kvhandle import kv


def solve(connect):
    # One connection and one handle for this run, namespace 'agent1'.
    conn = connect()
    h = kv(conn, "agent1")

    # The second put replaces the first, leaving one row for 'user:7'.
    h.put("user:7", "Ada")
    h.put("user:7", "Ada L.")

    # 'user:9' was never stored, so get returns None.
    return [h.get("user:7"), h.get("user:9")]
