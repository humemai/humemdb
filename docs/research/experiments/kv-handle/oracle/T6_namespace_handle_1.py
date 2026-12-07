from kvhandle import kv
def solve(connect):
    a = kv(connect(), "a"); b = kv(connect(), "b")
    a.put("k1", "v1"); a.put("k2", "v2"); b.put("k1", "v3")
    for k in a.scan(""): a.delete(k)
    return [a.scan(""), b.scan("")]
