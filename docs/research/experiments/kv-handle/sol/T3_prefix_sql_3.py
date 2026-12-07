# HumemDB key-value convention: one WITHOUT ROWID table, plain SQL.
# Keys are stored as UTF-8 BLOBs, so SQLite compares them with memcmp,
# which gives ascending order of the UTF-8 bytes. Prefix scans use a
# half-open byte range [prefix, upper) on the primary key index, which is
# literal and case-sensitive (no LIKE, no GLOB).

PUT_SQL = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
)
SCAN_SQL = "SELECT k FROM kv WHERE ns=? AND k >= ? AND k < ? ORDER BY k"
SCAN_OPEN_SQL = "SELECT k FROM kv WHERE ns=? AND k >= ? ORDER BY k"

KEYS = [
    'user:',
    'user:1',
    'user:a%b',
    'user:~z',
    'user:\xff',
    'user:\U0010ffff',
    'user;1',
    'User:1',
    'user_1',
    'usr:1',
    'user9',
    'use',
    'a;b',
    'a;b1',
    'a;b%x',
    'a;b\U0010ffff',
    'a;c',
    'a:b',
    'a;',
]


def _upper_bound(prefix):
    # Smallest byte string greater than every string starting with prefix:
    # drop trailing 0xff bytes, then increment the last byte.
    b = bytearray(prefix)
    while b and b[-1] == 0xFF:
        b.pop()
    if not b:
        return None
    b[-1] += 1
    return bytes(b)


def _scan(c, ns, prefix):
    lo = prefix.encode("utf-8")
    hi = _upper_bound(lo)
    if hi is None:
        rows = c.execute(SCAN_OPEN_SQL, (ns, lo)).fetchall()
    else:
        rows = c.execute(SCAN_SQL, (ns, lo, hi)).fetchall()
    return [bytes(r[0]).decode("utf-8") for r in rows]


def solve(connect):
    c = connect()
    try:
        c.execute(
            "CREATE TABLE kv (ns TEXT NOT NULL, k BLOB NOT NULL, "
            "v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
        )
        for key in KEYS:
            c.execute(PUT_SQL, ("agent1", key.encode("utf-8"), b"x", None))
        user_keys = _scan(c, "agent1", "user:")
        ab_keys = _scan(c, "agent1", "a;b")
    finally:
        c.close()
    return [user_keys, ab_keys]
