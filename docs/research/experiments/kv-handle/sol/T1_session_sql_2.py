import time

# HumemDB key-value convention: one WITHOUT ROWID table, plain SQL.
# Values and keys are stored as bytes, so reads return bytes (as in the brief's example).
CREATE_SQL = (
    "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, "
    "expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
)
PUT_SQL = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
)
# An expired row (expires in the past) reads as missing.
GET_SQL = "SELECT v FROM kv WHERE ns = ? AND k = ? AND (expires IS NULL OR expires > ?)"


def solve(connect):
    c = connect()
    c.execute(CREATE_SQL)

    ns = "agent1"
    c.execute(PUT_SQL, (ns, b"session:42", b'{"cart":3}', None))
    c.execute(PUT_SQL, (ns, b"session:43", b'{"cart":1}', None))

    now = time.time()

    def get(key):
        rows = c.execute(GET_SQL, (ns, key, now)).fetchall()
        return rows[0][0] if rows else None

    return [get(b"session:42"), get(b"session:99")]
