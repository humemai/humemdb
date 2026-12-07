from kvhandle import kv


def solve(connect):
    # One connection and one handle per namespace, all on the same table.
    conn = connect()
    a = kv(conn, "a")
    b = kv(conn, "b")

    a.put("k1", "v1")
    a.put("k2", "v2")
    b.put("k1", "v3")

    # Delete everything in namespace 'a' only. Namespace 'b' is untouched.
    for key in a.scan(""):
        a.delete(key)

    # Sorted lists of live keys (bytes) that remain in each namespace.
    return [a.scan(""), b.scan("")]
