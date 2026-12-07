from kvhandle import kv


def solve(connect):
    # One connection for this task; the handles share its table but
    # each namespace only sees its own keys.
    conn = connect()
    a = kv(conn, "a")
    b = kv(conn, "b")

    a.put("k1", "v1")
    a.put("k2", "v2")
    b.put("k1", "v3")

    # Delete every live key in namespace 'a'. scan("") lists them all,
    # so collect the list first and then delete each one.
    for key in a.scan(""):
        a.delete(key)

    # Namespace 'b' is left untouched.
    # scan() returns sorted lists of bytes keys, as the handle documents.
    return [a.scan(""), b.scan("")]
