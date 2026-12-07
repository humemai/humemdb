NS = "agent1"
KEYS = [
    "user:",
    "user:1",
    "user:a%b",
    "user:~z",
    "user:\xff",
    "user:\U0010ffff",
    "user;1",
    "User:1",
    "user_1",
    "usr:1",
    "user9",
    "use",
    "a;b",
    "a;b1",
    "a;b%x",
    "a;b\U0010ffff",
    "a;c",
    "a:b",
    "a;",
]

CREATE = (
    "CREATE TABLE kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
    "PRIMARY KEY (ns, k)) WITHOUT ROWID"
)
PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) "
    "DO UPDATE SET v=excluded.v, expires=excluded.expires"
)
SCAN = "SELECT k FROM kv WHERE ns = ? AND k >= ? AND k < ? ORDER BY k"


def _upper_bound(prefix):
    # Smallest byte string greater than every string that starts with prefix.
    # Prefixes here end in ':', ';' or 'c'-range bytes, so the last byte is never 0xff.
    b = bytearray(prefix)
    i = len(b) - 1
    while i >= 0 and b[i] == 0xFF:
        b.pop()
        i -= 1
    if i < 0:
        return None
    b[i] += 1
    return bytes(b)


def _scan(c, prefix):
    p = prefix.encode("utf-8")
    hi = _upper_bound(p)
    if hi is None:
        rows = c.execute(
            "SELECT k FROM kv WHERE ns = ? AND k >= ? ORDER BY k", (NS, p)
        ).fetchall()
    else:
        rows = c.execute(SCAN, (NS, p, hi)).fetchall()
    out = []
    for (k,) in rows:
        k = bytes(k)
        if k.startswith(p):
            out.append(k.decode("utf-8"))
    return out


def solve(connect):
    c = connect()
    try:
        c.execute(CREATE)
        for key in KEYS:
            c.execute(PUT, (NS, key.encode("utf-8"), b"x", None))
        return [_scan(c, "user:"), _scan(c, "a;b")]
    finally:
        c.close()
