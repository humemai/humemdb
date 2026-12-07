
# Key-value convention on HumemDB: one WITHOUT ROWID table, plain SQL.
# Upsert keeps one row per (ns, k); the second put replaces v and expires.

def solve(connect):
    c = connect()
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, "
        "v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )
    put = (
        "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) "
        "DO UPDATE SET v=excluded.v, expires=excluded.expires"
    )
    c.execute(put, ("agent1", b"user:7", b"Ada", None))
    c.execute(put, ("agent1", b"user:7", b"Ada L.", None))

    def get(ns, key):
        rows = c.execute(
            "SELECT v FROM kv WHERE ns=? AND k=?", (ns, key)
        ).fetchall()
        if not rows:
            return None
        return rows[0][0]

    return [get("agent1", b"user:7"), get("agent1", b"user:9")]
