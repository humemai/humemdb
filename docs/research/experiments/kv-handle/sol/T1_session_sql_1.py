def solve(connect):
    c = connect()

    # One table for the key-value convention (WITHOUT ROWID, composite primary key).
    c.execute(
        "CREATE TABLE IF NOT EXISTS kv ("
        " ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL,"
        " PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )

    # Upsert: a second put to the same (ns, k) replaces the value and expiry.
    put = (
        "INSERT INTO kv VALUES (?,?,?,?) "
        "ON CONFLICT (ns,k) DO UPDATE SET v=excluded.v, expires=excluded.expires"
    )
    c.execute(put, ("agent1", "session:42", '{"cart":3}', None))
    c.execute(put, ("agent1", "session:43", '{"cart":1}', None))

    def get_value(key):
        rows = c.execute(
            "SELECT v FROM kv WHERE ns=? AND k=?", ("agent1", key)
        ).fetchall()
        return rows[0][0] if rows else None

    result = [get_value("session:42"), get_value("session:99")]
    c.close()
    return result
