import time


def solve(connect):
    ns = "agent1"
    c = connect()
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, "
        "v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )
    put = (
        "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE "
        "SET v=excluded.v, expires=excluded.expires"
    )
    # tok:1 expires 2 seconds after it is stored; tok:2 never expires.
    c.execute(put, (ns, b"tok:1", b"abc", time.time() + 2))
    c.execute(put, (ns, b"tok:2", b"keep", None))

    def read(key):
        rows = c.execute(
            "SELECT v FROM kv WHERE ns=? AND k=? "
            "AND (expires IS NULL OR expires > ?)",
            (ns, key, time.time()),
        ).fetchall()
        return rows[0][0] if rows else None

    first = read(b"tok:1")
    time.sleep(3)
    second = read(b"tok:1")

    live = [
        row[0]
        for row in c.execute(
            "SELECT k FROM kv WHERE ns=? "
            "AND (expires IS NULL OR expires > ?) ORDER BY k",
            (ns, time.time()),
        ).fetchall()
    ]

    # Expiry sweep: physically delete rows whose expiry has passed.
    c.execute(
        "DELETE FROM kv WHERE expires IS NOT NULL AND expires <= ?",
        (time.time(),),
    )

    return [first, second, live]
