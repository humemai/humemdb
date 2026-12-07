def solve(connect):
    c = connect()
    c.execute("CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID")
    put = "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    c.execute(put, ("agent1", b"user:7", b"Ada", None))
    c.execute(put, ("agent1", b"user:7", b"Ada L.", None))
    def get(k):
        r = c.execute("SELECT v FROM kv WHERE ns=? AND k=?", ("agent1", k)).fetchall()
        return r[0][0] if r else None
    return [get(b"user:7"), get(b"user:9")]
