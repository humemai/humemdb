from kvhandle import kv


def solve(connect):
    # One connection and one handle for namespace 'agent1'.
    conn = connect()
    h = kv(conn, "agent1")

    h.put("session:42", '{"cart":3}')
    h.put("session:43", '{"cart":1}')

    # get() returns bytes, or None when the key is missing or expired.
    value_42 = h.get("session:42")
    value_99 = h.get("session:99")  # never stored, so None

    return [value_42, value_99]
