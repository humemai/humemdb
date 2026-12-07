from kvhandle import kv


def solve(connect):
    conn = connect()
    h = kv(conn, "agent1")

    keys = [
        'user:', 'user:1', 'user:a%b', 'user:~z', 'user:\xff', 'user:\U0010ffff',
        'user;1', 'User:1', 'user_1', 'usr:1', 'user9', 'use',
        'a;b', 'a;b1', 'a;b%x', 'a;b\U0010ffff', 'a;c', 'a:b', 'a;',
    ]
    for k in keys:
        h.put(k, "x")

    def listed(prefix):
        # scan() is literal and returns sorted bytes; re-check the prefix on
        # bytes and sort by UTF-8 bytes so the order is explicit.
        pb = prefix.encode("utf-8")
        found = [k for k in h.scan(prefix) if k.startswith(pb)]
        found.sort()
        return [k.decode("utf-8") for k in found]

    return [listed("user:"), listed("a;b")]
