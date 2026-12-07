# HumemDB key-value convention: one WITHOUT ROWID table, plain SQL.
# Keys are stored as UTF-8 BLOBs, so BLOB comparison (memcmp) gives
# ascending UTF-8 byte order and a prefix scan is a half-open range
# [prefix, upper_bound(prefix)) with no LIKE and no wildcards.

DDL = ("CREATE TABLE kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
       "PRIMARY KEY (ns, k)) WITHOUT ROWID")
PUT = ("INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) "
       "DO UPDATE SET v=excluded.v, expires=excluded.expires")

NS = 'agent1'
KEYS = ['user:', 'user:1', 'user:a%b', 'user:~z', 'user:\xff', 'user:\U0010ffff',
        'user;1', 'User:1', 'user_1', 'usr:1', 'user9', 'use', 'a;b', 'a;b1',
        'a;b%x', 'a;b\U0010ffff', 'a;c', 'a:b', 'a;']


def _upper_bound(prefix):
    # Smallest byte string that is greater than every byte string starting
    # with `prefix`: drop trailing 0xFF bytes, then increment the last byte.
    p = bytearray(prefix)
    while p and p[-1] == 0xFF:
        p.pop()
    p[-1] += 1
    return bytes(p)


def solve(connect):
    c = connect()
    try:
        c.execute(DDL)
        for key in KEYS:
            c.execute(PUT, (NS, key.encode('utf-8'), b'x', None))

        def scan(prefix):
            pb = prefix.encode('utf-8')
            rows = c.execute(
                "SELECT k FROM kv WHERE ns=? AND k>=? AND k<? ORDER BY k",
                (NS, pb, _upper_bound(pb))).fetchall()
            return [bytes(r[0]).decode('utf-8') for r in rows]

        return [scan('user:'), scan('a;b')]
    finally:
        c.close()
