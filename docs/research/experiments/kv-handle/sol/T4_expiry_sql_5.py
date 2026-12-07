import time

# Namespace and keys used by the task.
NS = "agent1"

# Table from the brief: one WITHOUT ROWID table, composite primary key (ns, k).
DDL = (
    "CREATE TABLE IF NOT EXISTS kv ("
    " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
    " PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

# Upsert from the brief. Every execute autocommits.
PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) "
    "DO UPDATE SET v=excluded.v, expires=excluded.expires"
)

# Read one key, treating rows whose expiry is in the past as missing.
GET = (
    "SELECT v FROM kv WHERE ns=? AND k=? "
    "AND (expires IS NULL OR expires > ?)"
)

# Keys still alive in the namespace, in ascending order.
LIST_LIVE = (
    "SELECT k FROM kv WHERE ns=? AND (expires IS NULL OR expires > ?) "
    "ORDER BY k"
)

# Expiry sweep: physically delete rows whose expiry has passed.
SWEEP = "DELETE FROM kv WHERE expires IS NOT NULL AND expires <= ?"


def _key_text(b):
    # Keys and values are BLOBs; decode the bytes for the return value.
    if isinstance(b, (bytes, bytearray, memoryview)):
        return bytes(b).decode("utf-8")
    return b


def solve(connect):
    c = connect()
    c.execute(DDL)

    now = time.time()

    # tok:1 expires 2 seconds after it is stored; tok:2 never expires.
    c.execute(PUT, (NS, b"tok:1", b"abc", now + 2))
    c.execute(PUT, (NS, b"tok:2", b"keep", None))

    # First read: tok:1 must still be there.
    rows = c.execute(GET, (NS, b"tok:1", time.time())).fetchall()
    first = bytes(rows[0][0]).decode("utf-8") if rows else None

    # Wait past the expiry, then read again: tok:1 must now be missing.
    time.sleep(3)
    rows = c.execute(GET, (NS, b"tok:1", time.time())).fetchall()
    second = bytes(rows[0][0]).decode("utf-8") if rows else None

    # List the keys of the namespace that are still alive.
    rows = c.execute(LIST_LIVE, (NS, time.time())).fetchall()
    live = [_key_text(r[0]) for r in rows]

    # Physically remove expired rows.
    c.execute(SWEEP, (time.time(),))

    return [first, second, live]
