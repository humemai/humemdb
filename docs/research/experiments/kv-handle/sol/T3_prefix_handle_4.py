from kvhandle import kv


def solve(connect):
    conn = connect()
    h = kv(conn, "agent1")

    keys = [
        "user:", "user:1", "user:a%b", "user:~z", "user:\xff",
        "user:\U0010ffff", "user;1", "User:1", "user_1", "usr:1",
        "user9", "use", "a;b", "a;b1", "a;b%x", "a;b\U0010ffff",
        "a;c", "a:b", "a;",
    ]
    for k in keys:
        h.put(k, "x")

    def listing(prefix):
        out = [bytes(k).decode("utf-8") for k in h.scan(prefix)]
        out.sort(key=lambda s: s.encode("utf-8"))
        return out

    return [listing("user:"), listing("a;b")]
