from kvhandle import kv


def solve(connect):
    conn = connect()
    a = kv(conn, "a")
    b = kv(conn, "b")

    a.put("k1", "v1")
    a.put("k2", "v2")
    b.put("k1", "v3")

    # Delete everything in namespace 'a' only.
    for key in a.scan(""):
        a.delete(key)

    # scan() returns sorted lists of bytes for live keys.
    return [a.scan(""), b.scan("")]
