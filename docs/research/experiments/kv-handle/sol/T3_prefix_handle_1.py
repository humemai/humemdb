from kvhandle import kv


def solve(connect):
    conn = connect()
    try:
        h = kv(conn, "agent1")
        keys = [
            'user:', 'user:1', 'user:a%b', 'user:~z', 'user:\xff',
            'user:\U0010ffff', 'user;1', 'User:1', 'user_1', 'usr:1',
            'user9', 'use', 'a;b', 'a;b1', 'a;b%x', 'a;b\U0010ffff',
            'a;c', 'a:b', 'a;',
        ]
        for k in keys:
            h.put(k, 'x')
        # scan() returns sorted bytes, which is UTF-8 byte order.
        user_keys = [k.decode('utf-8') for k in h.scan('user:')]
        ab_keys = [k.decode('utf-8') for k in h.scan('a;b')]
        return [user_keys, ab_keys]
    finally:
        close = getattr(conn, 'close', None)
        if close is not None:
            close()
