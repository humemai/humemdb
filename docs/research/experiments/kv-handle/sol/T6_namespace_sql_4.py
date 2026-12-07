def solve(connect):
    c = connect()
    # One table for the key-value convention (see brief): composite primary key, WITHOUT ROWID.
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
        " PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )
    put = (
        "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    )
    c.execute(put, ("a", "k1", "v1", None))
    c.execute(put, ("a", "k2", "v2", None))
    c.execute(put, ("b", "k1", "v3", None))

    # Delete everything in namespace 'a' only.
    c.execute("DELETE FROM kv WHERE ns = ?", ("a",))

    keys_a = [r[0] for r in c.execute("SELECT k FROM kv WHERE ns = ? ORDER BY k", ("a",)).fetchall()]
    keys_b = [r[0] for r in c.execute("SELECT k FROM kv WHERE ns = ? ORDER BY k", ("b",)).fetchall()]
    return [sorted(keys_a), sorted(keys_b)]
