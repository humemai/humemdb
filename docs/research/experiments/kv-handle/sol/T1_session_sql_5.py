import time

NS = "agent1"

CREATE_KV = (
    "CREATE TABLE IF NOT EXISTS kv ("
    "ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
    "PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
)

GET = (
    "SELECT v FROM kv WHERE ns=? AND k=? "
    "AND (expires IS NULL OR expires > ?)"
)


def _get(c, ns, key):
    rows = c.execute(GET, (ns, key, time.time())).fetchall()
    if not rows:
        return None
    value = rows[0][0]
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


def solve(connect):
    c = connect()
    c.execute(CREATE_KV)
    c.execute(PUT, (NS, b"session:42", b'{"cart":3}', None))
    c.execute(PUT, (NS, b"session:43", b'{"cart":1}', None))
    return [_get(c, NS, b"session:42"), _get(c, NS, b"session:99")]
