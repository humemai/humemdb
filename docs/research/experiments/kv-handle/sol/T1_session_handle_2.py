from kvhandle import kv


def solve(connect):
    # One connection and one handle for this namespace.
    conn = connect()
    h = kv(conn, "agent1")
    h.put("session:42", '{"cart":3}')
    h.put("session:43", '{"cart":1}')
    # get() returns bytes, or None when the key is missing or expired.
    return [h.get("session:42"), h.get("session:99")]
