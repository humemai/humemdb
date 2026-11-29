"""Durability classes and the single writer.

1. fsync calls per commit and commit latency: SQLite WAL synchronous=OFF/NORMAL/FULL and DuckDB.
2. DuckDB settings that mention sync, commit, WAL or checkpoint.
3. kill -9 of a writer: invariant and acknowledged commits after reopening, NORMAL and FULL.
4. Writers in many processes with busy_timeout, against one writer that batches (group commit).
5. Lock behaviour: deferred upgrade, and a reader that keeps the WAL from being reset.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 python commit_and_writers.py WORKDIR
"""

import os
import random
import signal
import subprocess
import sys
import time

import apsw
import duckdb


def clean(db):
    for suffix in ("", "-wal", "-shm", ".wal"):
        if os.path.exists(db + suffix):
            os.remove(db + suffix)


def sqlite_open(db, sync, timeout=10_000):
    c = apsw.Connection(db)
    c.set_busy_timeout(timeout)
    c.execute("PRAGMA journal_mode=WAL").fetchall()
    c.execute(f"PRAGMA synchronous={sync}")
    return c


COMMITS = """
import sys, time, statistics, apsw, duckdb
engine, db, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
if engine == "duckdb":
    c = duckdb.connect(db)
else:
    c = apsw.Connection(db)
    c.execute("PRAGMA journal_mode=WAL").fetchall()
    c.execute("PRAGMA synchronous=" + engine)
c.execute("CREATE TABLE IF NOT EXISTS t(x BIGINT, y VARCHAR)")
ts = []
for i in range(n):
    t = time.perf_counter()
    c.execute("INSERT INTO t VALUES (?, ?)", [i, "p" * 200])
    ts.append((time.perf_counter() - t) * 1000)
ts.sort()
print(f"p50_ms={statistics.median(ts):.3f} p99_ms={ts[int(len(ts)*0.99)-1]:.3f}")
"""


def commits(work):
    for engine in ("OFF", "NORMAL", "FULL", "duckdb"):
        db = os.path.join(work, "commit.db")
        counts = {}
        for n in (200, 1200):
            clean(db)
            trace = os.path.join(work, "strace.txt")
            subprocess.run(["strace", "-f", "-c", "-o", trace, "-e", "trace=fsync,fdatasync", sys.executable, "-c", COMMITS, engine, db, str(n)], check=True, capture_output=True)
            total = 0
            for line in open(trace):
                f = line.split()
                if f and f[-1] in ("fsync", "fdatasync"):
                    total += int(f[3])
            counts[n] = total
        lat = []
        for _ in range(3):
            clean(db)
            lat.append(subprocess.run([sys.executable, "-c", COMMITS, engine, db, "1000"], check=True, capture_output=True, text=True).stdout.strip())
        per = (counts[1200] - counts[200]) / 1000
        print(f"{engine:7}: syncs at 200 commits={counts[200]}, at 1200={counts[1200]}, per extra commit={per:.3f} | latency over 3 runs (untraced): {lat}")


def duck_settings():
    d = duckdb.connect()
    rows = d.execute("SELECT name, value, description FROM duckdb_settings() WHERE regexp_matches(name || ' ' || description, '(?i)sync|commit|wal|checkpoint')").fetchall()
    for r in rows:
        print("  duckdb setting:", r[0], "=", r[1], "|", r[2][:140])


KILLED = """
import sys, apsw
db, sync, start = sys.argv[1], sys.argv[2], int(sys.argv[3])
c = apsw.Connection(db)
c.set_busy_timeout(5000)
c.execute("PRAGMA synchronous=" + sync)
i = start
while True:
    c.execute("BEGIN IMMEDIATE")
    c.execute("INSERT INTO log(n) VALUES (?)", (i,))
    c.execute("UPDATE total SET rows = rows + 1, sum = sum + ?", (i,))
    c.execute("COMMIT")
    print(i, flush=True)
    i += 1
"""


def kill_loop(work, sync, rounds=100):
    db = os.path.join(work, "kill.db")
    clean(db)
    c = sqlite_open(db, sync)
    c.execute("CREATE TABLE log(n INTEGER PRIMARY KEY)")
    c.execute("CREATE TABLE total(rows INTEGER, sum INTEGER)")
    c.execute("INSERT INTO total VALUES (0, 0)")
    c.close()
    random.seed(7)
    nxt, lost, broken, extra = 0, 0, 0, 0
    for _ in range(rounds):
        p = subprocess.Popen([sys.executable, "-c", KILLED, db, sync, str(nxt)], stdout=subprocess.PIPE, text=True)
        first = p.stdout.readline()
        time.sleep(random.random() * 0.05)
        p.send_signal(signal.SIGKILL)
        rest = p.communicate()[0]
        acked = [int(x) for x in (first + rest).split("\n")[:-1]]
        c = sqlite_open(db, sync)
        ok = c.execute("PRAGMA integrity_check").fetchall()[0][0] == "ok"
        rows, total, top = c.execute("SELECT count(*), coalesce(sum(n),0), coalesce(max(n),-1) FROM log").fetchall()[0]
        t_rows, t_sum = c.execute("SELECT rows, sum FROM total").fetchall()[0]
        c.close()
        if not ok or (rows, total) != (t_rows, t_sum) or rows != top + 1:
            broken += 1
        if acked and top < acked[-1]:
            lost += 1
        if acked and top > acked[-1]:
            extra += 1
        nxt = top + 1
    print(f"kill -9, synchronous={sync}: {rounds} kills, {nxt} commits, broken invariant={broken}, acknowledged commit lost={lost}, committed but not yet acknowledged={extra}")


MANY = """
import sys, time, apsw
db, sync, seconds = sys.argv[1], sys.argv[2], float(sys.argv[3])
c = apsw.Connection(db)
c.set_busy_timeout(5000)
c.execute("PRAGMA synchronous=" + sync)
print("ready", flush=True)
sys.stdin.readline()
end = time.monotonic() + seconds
lat, busy = [], 0
while time.monotonic() < end:
    t = time.perf_counter()
    try:
        c.execute("BEGIN IMMEDIATE")
        c.execute("INSERT INTO t(y) VALUES (?)", ("p" * 200,))
        c.execute("COMMIT")
        lat.append((time.perf_counter() - t) * 1000)
    except apsw.BusyError:
        busy += 1
print(busy, " ".join(f"{x:.3f}" for x in lat), flush=True)
"""


def pct(v, q):
    return v[min(len(v) - 1, int(len(v) * q))]


def many_writers(work, sync, n, seconds=5):
    db = os.path.join(work, "many.db")
    clean(db)
    c = sqlite_open(db, sync)
    c.execute("CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT)")
    c.close()
    ps = [subprocess.Popen([sys.executable, "-c", MANY, db, sync, str(seconds)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for _ in range(n)]
    for p in ps:
        p.stdout.readline()
    for p in ps:
        p.stdin.write("go\n")
        p.stdin.flush()
    lat, busy, per = [], 0, []
    for p in ps:
        f = p.communicate()[0].split()
        busy += int(f[0])
        mine = [float(x) for x in f[1:]]
        per.append(len(mine))
        lat += mine
    lat.sort()
    print(f"{sync:6} {n:2} writer processes: {len(lat)/seconds:8,.0f} commits/s  p50 {pct(lat,.5):.3f} ms  p99 {pct(lat,.99):.2f} ms  max {lat[-1]:.0f} ms  busy errors {busy}  commits per process min {min(per)} max {max(per)}")


def group_commit(work, sync, batch, seconds=5):
    db = os.path.join(work, "group.db")
    clean(db)
    c = sqlite_open(db, sync)
    c.execute("CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT)")
    end = time.monotonic() + seconds
    n, lat = 0, []
    while time.monotonic() < end:
        t = time.perf_counter()
        c.execute("BEGIN IMMEDIATE")
        for _ in range(batch):
            c.execute("SAVEPOINT w")
            c.execute("INSERT INTO t(y) VALUES (?)", ("p" * 200,))
            c.execute("RELEASE w")
        c.execute("COMMIT")
        lat.append((time.perf_counter() - t) * 1000)
        n += batch
    lat.sort()
    print(f"{sync:6} one writer, {batch:3} requests per commit (savepoint each): {n/seconds:8,.0f} requests/s  commit p50 {pct(lat,.5):.3f} ms  p99 {pct(lat,.99):.2f} ms")


def locking(work):
    db = os.path.join(work, "lock.db")
    clean(db)
    a = sqlite_open(db, "NORMAL", 5000)
    a.execute("CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT)")
    b = sqlite_open(db, "NORMAL", 5000)
    a.execute("BEGIN")
    a.execute("SELECT count(*) FROM t").fetchall()
    b.execute("INSERT INTO t(y) VALUES ('b')")
    t = time.perf_counter()
    try:
        a.execute("INSERT INTO t(y) VALUES ('a')")
        got = "ok"
    except apsw.BusyError as e:
        got = f"{type(e).__name__} extended={e.extendedresult} (SQLITE_BUSY_SNAPSHOT={apsw.SQLITE_BUSY_SNAPSHOT})"
    print(f"deferred transaction reads, another commits, then it writes (busy_timeout 5 s): {got} after {(time.perf_counter()-t)*1000:.1f} ms")
    a.execute("ROLLBACK")
    for held in (False, True):
        if held:
            a.execute("BEGIN")
            a.execute("SELECT count(*) FROM t").fetchall()
        for _ in range(20_000):
            b.execute("INSERT INTO t(y) VALUES (?)", ("p" * 200,))
        size = os.path.getsize(db + "-wal") / 2**20
        b.set_busy_timeout(200)
        res = b.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()[0]
        print(f"20,000 commits, long reader={'yes' if held else 'no '}: WAL {size:.0f} MiB before, wal_checkpoint(TRUNCATE) -> (busy, log, checkpointed)={res}, WAL after {os.path.getsize(db + '-wal')/2**20:.0f} MiB")
        if held:
            a.execute("ROLLBACK")


if __name__ == "__main__":
    work = sys.argv[1]
    os.makedirs(work, exist_ok=True)
    print("sqlite", apsw.sqlite_lib_version(), "duckdb", duckdb.__version__)
    commits(work)
    duck_settings()
    for sync in ("NORMAL", "FULL"):
        kill_loop(work, sync)
    for sync in ("NORMAL", "FULL"):
        for n in (1, 4, 8):
            many_writers(work, sync, n)
        for batch in (1, 8, 64):
            group_commit(work, sync, batch)
    locking(work)
