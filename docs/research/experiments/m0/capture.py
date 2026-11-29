"""Cost of change capture on the SQLite writer, and of applying changes to a DuckDB replica.

The replica never opens the SQLite file: the writer process reads the changes with its own SQLite connection and
hands them to DuckDB as an Arrow table.

Modes: none; triggers (a change log table written by AFTER triggers); session (SQLite session extension, one
changeset per transaction).

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 --with pyarrow python capture.py WORKDIR
"""

import os
import random
import statistics
import sys
import time

import apsw
import duckdb
import pyarrow as pa

BASE = 200_000


def fresh(db, sync):
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(db + suffix):
            os.remove(db + suffix)
    c = apsw.Connection(db)
    c.execute("PRAGMA journal_mode=WAL").fetchall()
    c.execute(f"PRAGMA synchronous={sync}")
    c.execute("CREATE TABLE m(id INTEGER PRIMARY KEY, agent INTEGER, score REAL, body TEXT)")
    with c:
        c.executemany("INSERT INTO m VALUES (?,?,?,?)", ((i, i % 20, 0.5, "x" * 200) for i in range(BASE)))
    return c


def triggers(c):
    c.execute("CREATE TABLE changes(seq INTEGER PRIMARY KEY AUTOINCREMENT, op TEXT NOT NULL, id INTEGER NOT NULL)")
    c.execute("CREATE TRIGGER m_i AFTER INSERT ON m BEGIN INSERT INTO changes(op,id) VALUES ('I', new.id); END")
    c.execute("CREATE TRIGGER m_u AFTER UPDATE ON m BEGIN INSERT INTO changes(op,id) VALUES ('U', new.id); END")
    c.execute("CREATE TRIGGER m_d AFTER DELETE ON m BEGIN INSERT INTO changes(op,id) VALUES ('D', old.id); END")


def workload(c, mode, txns, per_txn):
    """Half inserts, half updates. Returns (seconds, changeset bytes)."""
    random.seed(1)
    nxt, bytes_ = BASE, 0
    t = time.perf_counter()
    for _ in range(txns):
        session = None
        if mode == "session":
            session = apsw.Session(c, "main")
            session.attach("m")
        c.execute("BEGIN IMMEDIATE")
        for k in range(per_txn):
            if k % 2 == 0:
                c.execute("INSERT INTO m VALUES (?,?,?,?)", (nxt, nxt % 20, 0.5, "y" * 200))
                nxt += 1
            else:
                c.execute("UPDATE m SET score = score + 1 WHERE id = ?", (random.randrange(BASE),))
        c.execute("COMMIT")
        if session is not None:
            bytes_ += len(session.changeset())
            session.close()
    return time.perf_counter() - t, bytes_


def main(work):
    os.makedirs(work, exist_ok=True)
    db = os.path.join(work, "capture.db")
    print("sqlite", apsw.sqlite_lib_version(), "duckdb", duckdb.__version__, "base rows", BASE)
    print("pyarrow", pa.__version__)
    print("session extension available:", "ENABLE_SESSION" in apsw.compile_options)
    for sync, txns, per_txn in (("NORMAL", 4000, 2), ("NORMAL", 200, 500), ("FULL", 500, 2)):
        res = {}
        for _ in range(3):
            for mode in ("none", "triggers", "session"):
                c = fresh(db, sync)
                if mode == "triggers":
                    triggers(c)
                secs, nbytes = workload(c, mode, txns, per_txn)
                res.setdefault(mode, []).append((secs, nbytes))
                c.close()
        base = statistics.median(s for s, _ in res["none"])
        for mode, runs in res.items():
            m = statistics.median(s for s, _ in runs)
            print(
                f"sync={sync:6} {txns}x{per_txn} rows/txn {mode:8}: median {m:.3f}s "
                f"({txns*per_txn/m:,.0f} rows/s, {m/base:.2f}x of none; runs {min(s for s,_ in runs):.3f}-{max(s for s,_ in runs):.3f})"
                + (f" changeset {runs[0][1]/(txns*per_txn):.0f} B/row" if mode == "session" else "")
            )

    # Apply: replica in DuckDB, fed from the change log, batches of different sizes.
    c = fresh(db, "NORMAL")
    triggers(c)
    d = duckdb.connect(os.path.join(work, "replica.duckdb"), config={"threads": 4, "memory_limit": "2GB"})
    d.execute("DROP TABLE IF EXISTS m")

    def to_arrow(rows):
        cols = list(zip(*rows)) if rows else [[], [], [], []]
        return pa.table({
            "id": pa.array(cols[0], pa.int64()), "agent": pa.array(cols[1], pa.int64()),
            "score": pa.array(cols[2], pa.float64()), "body": pa.array(cols[3], pa.string()),
        })

    t = time.perf_counter()
    snapshot = to_arrow(c.execute("SELECT * FROM m").fetchall())
    d.register("snap", snapshot)
    d.execute("CREATE TABLE m AS SELECT * FROM snap")
    print(f"initial copy of {BASE} rows (own SQLite read, Arrow, DuckDB): {(time.perf_counter()-t)*1000:.0f} ms")
    for keyed in (False, True):
        if keyed:
            d.execute("CREATE UNIQUE INDEX m_id ON m(id)")
        for batch in (1, 100, 10_000):
            times = []
            for rep in range(5):
                c.execute("DELETE FROM changes")
                nxt = c.execute("SELECT max(id)+1 FROM m").fetchall()[0][0]
                with c:
                    for k in range(batch):
                        if k % 2 == 0:
                            c.execute("INSERT INTO m VALUES (?,?,?,?)", (nxt + k, 1, 0.5, "z" * 200))
                        else:
                            c.execute("UPDATE m SET score = score + 1 WHERE id = ?", (random.randrange(BASE),))
                t = time.perf_counter()
                with c:  # one SQLite snapshot for the log and the rows
                    ids = c.execute("SELECT DISTINCT id FROM changes").fetchall()
                    rows = c.execute("SELECT * FROM m WHERE id IN (SELECT id FROM changes)").fetchall()
                d.register("new", to_arrow(rows))
                d.register("gone", pa.table({"id": pa.array([i for (i,) in ids], pa.int64())}))
                d.execute("BEGIN")
                d.execute("DELETE FROM m WHERE id IN (SELECT id FROM gone)")
                d.execute("INSERT INTO m SELECT * FROM new")
                d.execute("COMMIT")
                times.append((time.perf_counter() - t) * 1000)
            print(f"apply {batch:6} changes (delete + insert, {'unique index' if keyed else 'no index'}): median {statistics.median(times):.1f} ms")
        a = c.execute("SELECT count(*), round(sum(score),3) FROM m").fetchall()[0]
        b = d.execute("SELECT count(*), round(sum(score),3) FROM m").fetchone()
        print(f"replica check: sqlite={a} duckdb={b} equal={tuple(a)==tuple(b)}")


if __name__ == "__main__":
    main(sys.argv[1])
