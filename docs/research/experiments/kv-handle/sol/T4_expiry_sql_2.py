import time


def solve(connect):
    c = connect()

    c.execute(
        "CREATE TABLE IF NOT EXISTS kv ("
        " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
        " PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )

    ns = "agent1"
    put = (
        "INSERT INTO kv VALUES (?,?,?,?) "
        "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    )
    get = (
        "SELECT v FROM kv WHERE ns=? AND k=? "
        "AND (expires IS NULL OR expires > ?)"
    )

    # tok:1 expires 2 seconds after it is stored; tok:2 never expires.
    c.execute(put, (ns, b"tok:1", b"abc", time.time() + 2))
    c.execute(put, (ns, b"tok:2", b"keep", None))

    row = c.execute(get, (ns, b"tok:1", time.time())).fetchall()
    first = row[0][0] if row else None

    time.sleep(3)

    row = c.execute(get, (ns, b"tok:1", time.time())).fetchall()
    second = row[0][0] if row else None

    live = c.execute(
        "SELECT k FROM kv WHERE ns=? AND (expires IS NULL OR expires > ?) "
        "ORDER BY k",
        (ns, time.time()),
    ).fetchall()
    keys = [r[0] for r in live]

    # Physically remove expired rows (WITHOUT ROWID: the delete is permanent).
    c.execute(
        "DELETE FROM kv WHERE expires IS NOT NULL AND expires <= ?",
        (time.time(),),
    )

    return [first, second, keys]
