"""Key-value convention on one WITHOUT ROWID table, used with plain SQL.

Keys are stored as UTF-8 BLOBs, so BLOB comparison (memcmp) gives the required
ascending order of UTF-8 bytes. A literal prefix match is a half-open range
[prefix, next_prefix), where next_prefix is the prefix with its last byte
incremented. No LIKE, so no wildcard handling is needed.
"""

NS = 'agent1'

KEYS = [
    'user:', 'user:1', 'user:a%b', 'user:~z', 'user:\xff', 'user:\U0010ffff',
    'user;1', 'User:1', 'user_1', 'usr:1', 'user9', 'use',
    'a;b', 'a;b1', 'a;b%x', 'a;b\U0010ffff', 'a;c', 'a:b', 'a;',
]


def _prefix_bounds(prefix):
    lo = prefix
    hi = bytearray(prefix)
    while hi and hi[-1] == 0xFF:
        hi.pop()
    hi[-1] += 1
    return lo, bytes(hi)


def _scan(c, prefix):
    lo, hi = _prefix_bounds(prefix.encode('utf-8'))
    rows = c.execute(
        "SELECT k FROM kv WHERE ns = ? AND k >= ? AND k < ? ORDER BY k",
        (NS, lo, hi),
    ).fetchall()
    out = []
    for row in rows:
        k = row[0]
        if isinstance(k, str):
            out.append(k)
        else:
            out.append(bytes(k).decode('utf-8'))
    return out


def solve(connect):
    c = connect()
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv ("
        " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
        " PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )
    put = (
        "INSERT INTO kv VALUES (?,?,?,?) "
        "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    )
    for key in KEYS:
        c.execute(put, (NS, key.encode('utf-8'), b'x', None))
    return [_scan(c, 'user:'), _scan(c, 'a;b')]
