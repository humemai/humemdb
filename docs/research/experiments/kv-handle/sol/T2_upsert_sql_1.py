# HumemDB key-value convention: one WITHOUT ROWID table used with plain SQL.
# ns = namespace, k = key, v = value, expires = Unix seconds or NULL (no expiry).

SCHEMA = (
    "CREATE TABLE kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
    "PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
)

GET = "SELECT v FROM kv WHERE ns=? AND k=? AND (expires IS NULL OR expires > ?)"


def solve(connect):
    c = connect()
    c.execute(SCHEMA)

    # Two writes to the same key: the second upsert replaces the first.
    c.execute(PUT, ("agent1", b"user:7", b"Ada", None))
    c.execute(PUT, ("agent1", b"user:7", b"Ada L.", None))

    def read(key):
        rows = c.execute(GET, ("agent1", key, 0.0)).fetchall()
        if not rows:
            return None
        value = rows[0][0]
        if isinstance(value, bytes):
            return value.decode("utf-8")
        return value

    return [read(b"user:7"), read(b"user:9")]
