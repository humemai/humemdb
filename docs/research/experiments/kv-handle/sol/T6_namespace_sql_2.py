# Namespace key-value task on HumemDB, using plain SQL only.
# One WITHOUT ROWID table (ns, k) holds all keys; put is an upsert.


def solve(connect):
    c = connect()
    c.execute(
        "CREATE TABLE kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, "
        "expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID",
        (),
    )
    put = (
        "INSERT INTO kv VALUES (?,?,?,?) "
        "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    )
    # expires is NULL: no expiry.
    c.execute(put, ("a", "k1", "v1", None))
    c.execute(put, ("a", "k2", "v2", None))
    c.execute(put, ("b", "k1", "v3", None))

    # Delete everything in namespace 'a' only.
    c.execute("DELETE FROM kv WHERE ns = ?", ("a",))

    def keys(ns):
        rows = c.execute(
            "SELECT k FROM kv WHERE ns = ? ORDER BY k", (ns,)
        ).fetchall()
        out = []
        for (k,) in rows:
            # BLOB columns may come back as bytes; return text keys.
            out.append(k.decode("utf-8") if isinstance(k, bytes) else k)
        return sorted(out)

    result = [keys("a"), keys("b")]

    close = getattr(c, "close", None)
    if close is not None:
        close()
    return result
