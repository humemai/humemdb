# HumemDB key-value convention in plain SQL: one WITHOUT ROWID table,
# composite primary key (ns, k), autocommit per execute.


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
    # Keys and values are stored as bytes, as the convention's BLOB columns expect.
    c.execute(put, ("a", b"k1", b"v1", None))
    c.execute(put, ("a", b"k2", b"v2", None))
    c.execute(put, ("b", b"k1", b"v3", None))

    # Delete everything in namespace 'a' only.
    c.execute("DELETE FROM kv WHERE ns = ?", ("a",))

    keys_a = c.execute(
        "SELECT k FROM kv WHERE ns = ? ORDER BY k", ("a",)
    ).fetchall()
    keys_b = c.execute(
        "SELECT k FROM kv WHERE ns = ? ORDER BY k", ("b",)
    ).fetchall()

    return [
        sorted(bytes(r[0]).decode() for r in keys_a),
        sorted(bytes(r[0]).decode() for r in keys_b),
    ]
