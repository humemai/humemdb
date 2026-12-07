from kvhandle import kv


def solve(connect):
    conn = connect()
    h = kv(conn, "agent1")
    h.put("session:42", '{"cart":3}')
    h.put("session:43", '{"cart":1}')
    v42 = h.get("session:42")
    v99 = h.get("session:99")
    return [v42, v99]
