import time
def solve(connect):
    c = connect()
    c.execute("CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID")
    put = "INSERT INTO kv VALUES (?,?,?,?) ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    c.execute(put, ("agent1", b"tok:1", b"abc", time.time() + 2))
    c.execute(put, ("agent1", b"tok:2", b"keep", None))
    def get(k):
        r = c.execute("SELECT v FROM kv WHERE ns=? AND k=? AND (expires IS NULL OR expires > ?)", ("agent1", k, time.time())).fetchall()
        return r[0][0] if r else None
    a = get(b"tok:1")
    time.sleep(3)
    b = get(b"tok:1")
    c.execute("DELETE FROM kv WHERE ns=? AND expires IS NOT NULL AND expires <= ?", ("agent1", time.time()))
    keys = [r[0] for r in c.execute("SELECT k FROM kv WHERE ns=? ORDER BY k", ("agent1",)).fetchall()]
    return [a, b, keys]
