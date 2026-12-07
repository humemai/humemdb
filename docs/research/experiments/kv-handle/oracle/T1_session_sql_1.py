def solve(connect):
    c = connect()
    c.execute("CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID")
    put = "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    c.execute(put, ("agent1", b"session:42", b'{"cart":3}', None))
    c.execute(put, ("agent1", b"session:43", b'{"cart":1}', None))
    def get(k):
        r = c.execute("SELECT v FROM kv WHERE ns=? AND k=?", ("agent1", k)).fetchall()
        return r[0][0] if r else None
    return [get(b"session:42"), get(b"session:99")]
