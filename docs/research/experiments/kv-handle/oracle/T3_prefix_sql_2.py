# deliberately naive: LIKE, and text keys
KEYS = ["user:", "user:1", "user:a%b", "user:~z", "user:ÿ", "user:\U0010ffff", "user;1",
         "User:1", "user_1", "usr:1", "user9", "use", "a;b", "a;b1", "a;b%x", "a;b\U0010ffff",
         "a;c", "a:b", "a;"]
def solve(connect):
    c = connect()
    c.execute("CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, PRIMARY KEY (ns, k)) WITHOUT ROWID")
    for k in KEYS:
        c.execute("INSERT INTO kv VALUES (?,?,?,NULL)", ("agent1", k, b"x"))
    def scan(p):
        return [r[0] for r in c.execute("SELECT k FROM kv WHERE ns=? AND k LIKE ? ORDER BY k", ("agent1", p + "%")).fetchall()]
    return [scan("user:"), scan("a;b")]
