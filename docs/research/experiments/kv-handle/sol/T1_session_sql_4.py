# Key-value convention on HumemDB: one WITHOUT ROWID table, plain SQL.
# Values and keys are stored as BLOB, so read-back returns bytes, as in the brief's examples.

NS = "agent1"

SCHEMA = (
    "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, "
    "expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
)

PUT = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
)

GET = "SELECT v FROM kv WHERE ns=? AND k=?"


def _get(c, key):
    rows = c.execute(GET, (NS, key)).fetchall()
    if not rows:
        return None
    return rows[0][0]


def solve(connect):
    c = connect()
    c.execute(SCHEMA, ())
    # expires = None means no expiry.
    c.execute(PUT, (NS, b"session:42", b'{"cart":3}', None))
    c.execute(PUT, (NS, b"session:43", b'{"cart":1}', None))
    v42 = _get(c, b"session:42")
    v99 = _get(c, b"session:99")
    return [v42, v99]
