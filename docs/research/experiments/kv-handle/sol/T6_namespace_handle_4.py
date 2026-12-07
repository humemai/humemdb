# kvhandle.kv is the handle the brief documents for this task. It is the only
# non-standard-library import, because the task is defined in terms of that
# handle (from kvhandle import kv).
from kvhandle import kv


def solve(connect):
    conn = connect()
    a = kv(conn, "a")
    b = kv(conn, "b")

    a.put("k1", "v1")
    a.put("k2", "v2")
    b.put("k1", "v3")

    # Delete every live key in namespace 'a'; namespace 'b' is left alone.
    for key in a.scan(""):
        a.delete(key)

    return [a.scan(""), b.scan("")]
