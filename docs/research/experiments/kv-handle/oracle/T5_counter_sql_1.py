import threading
def solve(connect):
    c = connect()
    c.execute("CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID")
    def w():
        d = connect()
        for _ in range(100):
            d.execute("INSERT INTO kv VALUES ('agent1', ?, 1, NULL) ON CONFLICT (ns,k) DO UPDATE SET v = CAST(v AS INTEGER) + 1", (b"hits",))
    ts = [threading.Thread(target=w) for _ in range(2)]
    [t.start() for t in ts]; [t.join() for t in ts]
    return c.execute("SELECT v FROM kv WHERE ns='agent1' AND k=?", (b"hits",)).fetchall()[0][0]
