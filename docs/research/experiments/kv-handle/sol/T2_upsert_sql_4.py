# Key-value convention on HumemDB: one WITHOUT ROWID table, plain SQL.
# ns = namespace, k = key, v = value, expires = Unix seconds or NULL.

CREATE_KV = (
    "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, "
    "v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# Upsert: a second put on the same (ns, k) replaces v and expires.
PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) "
    "DO UPDATE SET v=excluded.v, expires=excluded.expires"
)

GET = "SELECT v FROM kv WHERE ns=? AND k=?"


def solve(connect):
    c = connect()
    c.execute(CREATE_KV)

    # Two writes to the same key: the second one must replace the first.
    c.execute(PUT, ("agent1", "user:7", "Ada", None))
    c.execute(PUT, ("agent1", "user:7", "Ada L.", None))

    def get(key):
        rows = c.execute(GET, ("agent1", key)).fetchall()
        # Missing key: no row, so return Python None.
        return rows[0][0] if rows else None

    return [get("user:7"), get("user:9")]
