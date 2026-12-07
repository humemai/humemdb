from kvhandle import kv


def solve(connect):
    conn = connect()
    h = kv(conn, "agent1")
    h.put("user:7", "Ada")
    h.put("user:7", "Ada L.")
    v7 = h.get("user:7")
    v9 = h.get("user:9")
    return [
        v7.decode() if v7 is not None else None,
        v9.decode() if v9 is not None else None,
    ]
