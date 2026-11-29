"""What a DuckDB reader sees when it attaches a SQLite file that another process is writing.

The writer runs in a child process (so no lock hazard) and keeps one invariant: every transaction moves money
between rows of two tables, so sum(a.bal) + sum(b.bal) never changes. A reader that sees one snapshot always
reads that total.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 python attach_consistency.py WORKDIR
"""

import os
import subprocess
import sys
import time

import apsw
import duckdb

ROWS = 1_000_000
START = 100

WRITER = """
import sys, time, random, apsw
db, seconds, rows = sys.argv[1], float(sys.argv[2]), int(sys.argv[3])
c = apsw.Connection(db)
c.set_busy_timeout(10000)
c.execute("PRAGMA synchronous=NORMAL")
end = time.monotonic() + seconds
n = busy = 0
worst = 0.0
size = 0
import os
print("ready", flush=True)
while time.monotonic() < end:
    t = time.monotonic()
    try:
        c.execute("BEGIN IMMEDIATE")
        i, j = random.randrange(1, rows + 1), random.randrange(1, rows + 1)
        k = random.randrange(1, rows + 1)
        c.execute("UPDATE a SET bal = bal - 2 WHERE id = ?", (i,))
        c.execute("UPDATE a SET bal = bal + 1 WHERE id = ?", (j,))
        c.execute("UPDATE b SET bal = bal + 1 WHERE id = ?", (k,))
        c.execute("COMMIT")
        n += 1
    except apsw.BusyError:
        busy += 1
        if not c.get_autocommit():
            c.execute("ROLLBACK")
    worst = max(worst, time.monotonic() - t)
    if n % 200 == 0 and os.path.exists(db + "-wal"):
        size = max(size, os.path.getsize(db + "-wal"))
print(f"commits={n} busy={busy} worst_ms={worst*1000:.0f} max_wal_mib={size/2**20:.0f}", flush=True)
"""


def build(db, journal):
    for suffix in ("", "-wal", "-shm", "-journal"):
        if os.path.exists(db + suffix):
            os.remove(db + suffix)
    c = apsw.Connection(db)
    c.execute(f"PRAGMA journal_mode={journal}").fetchall()
    with c:
        for t in ("a", "b"):
            c.execute(f"CREATE TABLE {t}(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, pad TEXT)")
            c.execute(
                f"INSERT INTO {t} WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<{ROWS}) "
                f"SELECT i, {START}, printf('%040d', i) FROM g"
            )
    c.close()


def writer(db, seconds):
    p = subprocess.Popen([sys.executable, "-c", WRITER, db, str(seconds), str(ROWS)], stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "ready"
    return p


TOTAL = 2 * ROWS * START
TWO_TABLES = "SELECT (SELECT sum(bal) FROM s.a) + (SELECT sum(bal) FROM s.b)"


def trial(db, journal, threads, seconds=20, explicit=False):
    build(db, journal)
    d = duckdb.connect(config={"threads": threads})
    d.execute("LOAD sqlite")
    d.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    p = writer(db, seconds)
    queries = wrong = errors = 0
    first_error = ""
    seen = []
    end = time.monotonic() + seconds
    while time.monotonic() < end - 1:
        try:
            if explicit:
                d.execute("BEGIN")
                got = d.execute(TWO_TABLES).fetchone()[0]
                d.execute("COMMIT")
            else:
                got = d.execute(TWO_TABLES).fetchone()[0]
            queries += 1
            if got != TOTAL:
                wrong += 1
                seen.append(got - TOTAL)
        except duckdb.Error as e:
            errors += 1
            first_error = first_error or str(e).splitlines()[0]
    out = p.communicate()[0].strip()
    d.close()
    print(
        f"journal={journal} threads={threads} explicit_transaction={explicit}: duckdb queries={queries} wrong_total={wrong} "
        f"errors={errors} first_error={first_error!r} drift_min_max={(min(seen), max(seen)) if seen else None} | writer {out}"
    )


def transaction_and_schema(db):
    build(db, "wal")
    d = duckdb.connect(config={"threads": 8})
    d.execute("LOAD sqlite")
    d.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    d.execute("BEGIN")
    first = d.execute("SELECT count(*), sum(bal) FROM s.a").fetchone()
    child = (
        "import sys, apsw; c = apsw.Connection(sys.argv[1]); c.set_busy_timeout(5000); "
        "c.execute('INSERT INTO a(bal) VALUES (5)'); c.execute('CREATE TABLE later(x)'); "
        "c.execute('ALTER TABLE b ADD COLUMN extra TEXT')"
    )
    r = subprocess.run([sys.executable, "-c", child, db], capture_output=True, text=True)
    second = d.execute("SELECT count(*), sum(bal) FROM s.a").fetchone()
    d.execute("COMMIT")
    third = d.execute("SELECT count(*), sum(bal) FROM s.a").fetchone()
    print(f"explicit DuckDB transaction: first={first} after another process committed={second} after COMMIT={third} writer_rc={r.returncode} {r.stderr.strip()[-200:]}")
    for q in ("SELECT count(*) FROM s.later", "SELECT extra FROM s.b LIMIT 1"):
        try:
            print(f"  after schema change, {q!r}: {d.execute(q).fetchall()}")
        except duckdb.Error as e:
            print(f"  after schema change, {q!r}: {str(e).splitlines()[0]}")
    d.execute("DETACH s")
    d.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    print("  after re-attach:", d.execute("SELECT count(*) FROM s.later").fetchone())
    d.close()


def writer_alone(db, journal, seconds=10):
    build(db, journal)
    p = writer(db, seconds)
    print(f"journal={journal} writer alone ({seconds}s): {p.communicate()[0].strip()}")


def main():
    work = sys.argv[1]
    os.makedirs(work, exist_ok=True)
    db = os.path.join(work, "bank.db")
    print("apsw SQLite", apsw.sqlite_lib_version(), "| duckdb", duckdb.__version__, "| rows per table", ROWS)
    if len(sys.argv) > 2:  # follow-up: does an explicit DuckDB transaction around each query help?
        for threads in (1, 8):
            trial(db, "wal", threads, explicit=True)
        trial(db, "wal", 8)
        return
    writer_alone(db, "wal")
    for threads in (1, 8):
        trial(db, "wal", threads)
    trial(db, "delete", 8)
    transaction_and_schema(db)


if __name__ == "__main__":
    main()
