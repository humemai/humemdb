from kvhandle import kv

KEYS = [
    'user:', 'user:1', 'user:a%b', 'user:~z', 'user:\xff', 'user:\U0010ffff',
    'user;1', 'User:1', 'user_1', 'usr:1', 'user9', 'use',
    'a;b', 'a;b1', 'a;b%x', 'a;b\U0010ffff', 'a;c', 'a:b', 'a;',
]


def _utf8_order(keys):
    # Ascending order of the UTF-8 bytes of each key.
    return sorted(keys, key=lambda s: s.encode('utf-8'))


def solve(connect):
    conn = connect()
    try:
        h = kv(conn, 'agent1')
        for k in KEYS:
            h.put(k, 'x')
        user = [k.decode('utf-8') for k in h.scan('user:')]
        ab = [k.decode('utf-8') for k in h.scan('a;b')]
        return [_utf8_order(user), _utf8_order(ab)]
    finally:
        conn.close()
