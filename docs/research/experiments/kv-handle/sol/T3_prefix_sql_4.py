NS = "agent1"

KEYS = [
    'user:', 'user:1', 'user:a%b', 'user:~z', 'user:\xff', 'user:\U0010ffff',
    'user;1', 'User:1', 'user_1', 'usr:1', 'user9', 'use',
    'a;b', 'a;b1', 'a;b%x', 'a;b\U0010ffff', 'a;c', 'a:b', 'a;',
]

CREATE = (
    "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, "
    "v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) "
    "DO UPDATE SET v=excluded.v, expires=excluded.expires"
)


def _upper_bound(prefix):
    """Smallest byte string greater than every string starting with prefix.

    Trailing 0xff bytes are dropped and the last remaining byte is incremented.
    Returns None when no such bound exists (prefix is all 0xff bytes).
    """
    hi = bytearray(prefix)
    while hi and hi[-1] == 0xFF:
        hi.pop()
    if not hi:
        return None
    hi[-1] += 1
    return bytes(hi)


def _prefix_keys(c, prefix):
    # Keys are compared as BLOBs (memcmp on UTF-8 bytes), so the range scan is a
    # literal, case-sensitive byte prefix match and ORDER BY gives byte order.
    lo = prefix.encode("utf-8")
    hi = _upper_bound(lo)
    if hi is None:
        rows = c.execute(
            "SELECT k FROM kv WHERE ns=? AND k>=? ORDER BY k", (NS, lo)
        ).fetchall()
    else:
        rows = c.execute(
            "SELECT k FROM kv WHERE ns=? AND k>=? AND k<? ORDER BY k",
            (NS, lo, hi),
        ).fetchall()
    return [bytes(r[0]).decode("utf-8") for r in rows]


def solve(connect):
    c = connect()
    try:
        c.execute(CREATE)
        for key in KEYS:
            c.execute(PUT, (NS, key.encode("utf-8"), b"x", None))
        return [_prefix_keys(c, "user:"), _prefix_keys(c, "a;b")]
    finally:
        close = getattr(c, "close", None)
        if close is not None:
            close()
