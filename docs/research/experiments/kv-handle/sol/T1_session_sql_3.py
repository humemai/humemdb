# Key-value convention on HumemDB (one WITHOUT ROWID table, plain SQL).
# Namespace 'agent1': store two sessions, read one back and one missing key.

PUT_SQL = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
)
GET_SQL = "SELECT v FROM kv WHERE ns=? AND k=? AND (expires IS NULL OR expires > ?)"


def solve(connect):
    c = connect()
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, "
        "v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )
    ns = "agent1"
    c.execute(PUT_SQL, (ns, b"session:42", b'{"cart":3}', None))
    c.execute(PUT_SQL, (ns, b"session:43", b'{"cart":1}', None))

    def get(key):
        rows = c.execute(GET_SQL, (ns, key, 0.0)).fetchall()
        return rows[0][0] if rows else None

    return [get(b"session:42"), get(b"session:99")]
