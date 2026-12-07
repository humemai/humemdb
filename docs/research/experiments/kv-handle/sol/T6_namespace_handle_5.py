from kvhandle import kv


def solve(connect):
    # One connection for this task; handles are per namespace on that connection.
    conn = connect()
    ha = kv(conn, "a")
    hb = kv(conn, "b")

    # Store the keys in namespace 'a' and 'b'.
    ha.put("k1", "v1")
    ha.put("k2", "v2")
    hb.put("k1", "v3")

    # Delete everything in namespace 'a' only.
    for k in ha.scan(""):
        name = k.decode("utf-8") if isinstance(k, bytes) else k
        ha.delete(name)

    # Collect the keys still present in each namespace, sorted.
    left_a = sorted(k.decode("utf-8") for k in ha.scan(""))
    left_b = sorted(k.decode("utf-8") for k in hb.scan(""))
    return [left_a, left_b]
