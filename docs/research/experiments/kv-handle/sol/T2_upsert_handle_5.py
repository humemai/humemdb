from kvhandle import kv


def solve(connect):
    # One connection and one handle for this call, in namespace 'agent1'.
    conn = connect()
    h = kv(conn, "agent1")

    # First write stores the key; the second write replaces it in place,
    # so the namespace holds one row for 'user:7'.
    h.put("user:7", "Ada")
    h.put("user:7", "Ada L.")

    # get() returns bytes, or None when the key is missing or expired.
    value_7 = h.get("user:7")
    value_9 = h.get("user:9")  # never stored, so None

    return [value_7, value_9]
