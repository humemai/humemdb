def solve(connect):
    c = connect()
    c.execute("CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID")
    put = "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    for ns, k, v in [("a", b"k1", b"v1"), ("a", b"k2", b"v2"), ("b", b"k1", b"v3")]:
        c.execute(put, (ns, k, v, None))
    c.execute("DELETE FROM kv WHERE ns=?", ("a",))
    ks = lambda ns: [r[0] for r in c.execute("SELECT k FROM kv WHERE ns=? ORDER BY k", (ns,)).fetchall()]
    return [ks("a"), ks("b")]
