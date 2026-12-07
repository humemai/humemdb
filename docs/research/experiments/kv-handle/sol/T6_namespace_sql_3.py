# Key-value convention on one table, plain SQL only (HumemDB / SQLite).
#
# kv: ns = namespace, k = key, v = value, expires = Unix seconds or NULL.
# Put is an upsert on the composite primary key (ns, k).


def solve(connect):
    c = connect()
    try:
        c.execute(
            "CREATE TABLE IF NOT EXISTS kv ("
            " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
            " PRIMARY KEY (ns, k)) WITHOUT ROWID"
        )

        put = (
            "INSERT INTO kv VALUES (?,?,?,?) "
            "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
        )
        c.execute(put, ("a", "k1", "v1", None))
        c.execute(put, ("a", "k2", "v2", None))
        c.execute(put, ("b", "k1", "v3", None))

        # Delete everything in namespace 'a' only.
        c.execute("DELETE FROM kv WHERE ns = ?", ("a",))

        def keys_in(ns):
            rows = c.execute(
                "SELECT k FROM kv WHERE ns = ? ORDER BY k", (ns,)
            ).fetchall()
            out = []
            for (k,) in rows:
                out.append(k.decode() if isinstance(k, bytes) else k)
            return sorted(out)

        return [keys_in("a"), keys_in("b")]
    finally:
        c.close()
