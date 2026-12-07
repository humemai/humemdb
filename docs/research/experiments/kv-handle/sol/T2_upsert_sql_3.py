import time


def solve(connect):
    c = connect()
    # Key-value convention: one WITHOUT ROWID table, composite primary key (ns, k).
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
    ns = "agent1"

    # Keys and values are stored as BLOB bytes so that every read and write
    # compares the same type (a BLOB never equals a TEXT value in SQLite).
    c.execute(put, (ns, "user:7".encode("utf-8"), "Ada".encode("utf-8"), None))
    # The second put replaces the first (upsert), leaving one row.
    c.execute(put, (ns, "user:7".encode("utf-8"), "Ada L.".encode("utf-8"), None))

    now = time.time()

    def read(key):
        rows = c.execute(get, (ns, key.encode("utf-8"), now)).fetchall()
        if not rows:
            return None
        return bytes(rows[0][0]).decode("utf-8")

    return [read("user:7"), read("user:9")]
