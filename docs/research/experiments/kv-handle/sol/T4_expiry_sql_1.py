import time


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
    get = (
        "SELECT v FROM kv WHERE ns=? AND k=? "
        "AND (expires IS NULL OR expires > ?)"
    )
    scan = (
        "SELECT k FROM kv WHERE ns=? AND (expires IS NULL OR expires > ?) "
        "ORDER BY k"
    )
    sweep = "DELETE FROM kv WHERE expires IS NOT NULL AND expires <= ?"

    ns = "agent1"
    stored_at = time.time()
    c.execute(put, (ns, b"tok:1", b"abc", stored_at + 2))
    c.execute(put, (ns, b"tok:2", b"keep", None))

    rows = c.execute(get, (ns, b"tok:1", time.time())).fetchall()
    first = rows[0][0] if rows else None

    time.sleep(3)

    rows = c.execute(get, (ns, b"tok:1", time.time())).fetchall()
    second = rows[0][0] if rows else None

    keys = [row[0] for row in c.execute(scan, (ns, time.time())).fetchall()]

    c.execute(sweep, (time.time(),))

    c.close()
    return [first, second, keys]
