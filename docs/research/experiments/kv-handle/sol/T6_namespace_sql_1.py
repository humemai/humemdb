PUT_SQL = (
    "INSERT INTO kv VALUES (?,?,?,?) "
    "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
)


def solve(connect):
    c = connect()
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv ("
        "ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
        "PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )

    c.execute(PUT_SQL, ("a", b"k1", b"v1", None))
    c.execute(PUT_SQL, ("a", b"k2", b"v2", None))
    c.execute(PUT_SQL, ("b", b"k1", b"v3", None))

    # Delete everything in namespace 'a' only.
    c.execute("DELETE FROM kv WHERE ns = ?", ("a",))

    def keys(ns):
        rows = c.execute(
            "SELECT k FROM kv WHERE ns = ? ORDER BY k", (ns,)
        ).fetchall()
        return [row[0] for row in rows]

    return [sorted(keys("a")), sorted(keys("b"))]
