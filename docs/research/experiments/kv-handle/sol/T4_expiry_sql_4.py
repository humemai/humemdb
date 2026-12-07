import time


def solve(connect):
    c = connect()
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, "
        "v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )

    put = (
        "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE "
        "SET v=excluded.v, expires=excluded.expires"
    )
    now = time.time()
    c.execute(put, ("agent1", b"tok:1", b"abc", now + 2))
    c.execute(put, ("agent1", b"tok:2", b"keep", None))

    def get(key):
        rows = c.execute(
            "SELECT v FROM kv WHERE ns=? AND k=? AND (expires IS NULL OR expires > ?)",
            ("agent1", key, time.time()),
        ).fetchall()
        if not rows:
            return None
        return bytes(rows[0][0])

    first = get(b"tok:1")

    time.sleep(3)

    second = get(b"tok:1")

    live = [
        bytes(r[0])
        for r in c.execute(
            "SELECT k FROM kv WHERE ns=? AND (expires IS NULL OR expires > ?) ORDER BY k",
            ("agent1", time.time()),
        ).fetchall()
    ]

    c.execute(
        "DELETE FROM kv WHERE expires IS NOT NULL AND expires <= ?",
        (time.time(),),
    )

    return [first, second, live]
