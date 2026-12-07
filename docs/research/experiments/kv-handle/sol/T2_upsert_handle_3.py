from kvhandle import kv


def solve(connect):
    # One connection and one handle for this call, in namespace 'agent1'.
    conn = connect()
    h = kv(conn, "agent1")

    # The second put replaces the first, so the table keeps one row for 'user:7'.
    h.put("user:7", "Ada")
    h.put("user:7", "Ada L.")

    # get returns bytes, or None when the key is missing or expired.
    value_7 = h.get("user:7")   # b'Ada L.'
    value_9 = h.get("user:9")   # None, never stored

    return [value_7, value_9]
