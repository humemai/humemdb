from kvhandle import kv


def solve(connect):
    conn = connect()
    h = kv(conn, "agent1")
    h.put("session:42", '{"cart":3}')
    h.put("session:43", '{"cart":1}')

    def text(value):
        return None if value is None else value.decode("utf-8")

    return [text(h.get("session:42")), text(h.get("session:99"))]
