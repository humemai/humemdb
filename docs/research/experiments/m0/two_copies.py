"""Two copies of SQLite in one process: the application's own and the one inside DuckDB's sqlite extension.

Scenario: connection A (apsw, its own SQLite) holds a write transaction. DuckDB, in the same process or in a child
process, attaches the same file, reads it and detaches. Then another process tries to write. If the second process
gets the write lock while A still believes it holds it, POSIX advisory locks were cancelled.

A last case replaces DuckDB with the sqlite3 module of the Python standard library, a second copy of SQLite too.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 python two_copies.py WORKDIR
"""

import os
import sqlite3
import subprocess
import sys

import apsw
import duckdb


def locks(db):
    inodes = {}
    for suffix in ("", "-shm", "-journal"):
        if os.path.exists(db + suffix):
            inodes[os.stat(db + suffix).st_ino] = suffix or "db"
    held = []
    for line in open("/proc/locks"):
        f = line.split()
        if f[1] == "->":
            continue
        pid, ino = int(f[4]), int(f[5].split(":")[2])
        if pid == os.getpid() and ino in inodes:
            held.append(f"{inodes[ino]}:{f[3]}:{f[6]}-{f[7]}")
    return sorted(held)


OTHER_WRITER = """
import sys, apsw
c = apsw.Connection(sys.argv[1])
c.set_busy_timeout(0)
try:
    c.execute("BEGIN IMMEDIATE")
    c.execute("INSERT INTO t(who) SELECT 'B' FROM generate")
    c.execute("COMMIT")
    print("committed")
except apsw.BusyError:
    print("busy")
except apsw.Error as e:
    print("error " + type(e).__name__ + " " + str(e))
"""

OTHER_DUCK = """
import sys, duckdb
d = duckdb.connect()
d.execute("LOAD sqlite")
d.execute(f"ATTACH '{sys.argv[1]}' AS s (TYPE sqlite, READ_ONLY)")
d.execute("SELECT count(*) FROM s.t").fetchall()
d.close()
"""


def attach_read_detach(db):
    d = duckdb.connect()
    d.execute("LOAD sqlite")
    d.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    d.execute("SELECT count(*) FROM s.t").fetchall()
    d.execute("DETACH s")
    d.close()


def run(db, journal, where):
    for suffix in ("", "-wal", "-shm", "-journal"):
        if os.path.exists(db + suffix):
            os.remove(db + suffix)
    a = apsw.Connection(db)
    a.execute(f"PRAGMA journal_mode={journal}").fetchall()
    a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT)")
    a.execute("CREATE VIEW generate AS WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<100) SELECT i FROM g")
    a.execute("INSERT INTO t(who) VALUES ('seed')")
    a.execute("BEGIN IMMEDIATE")
    a.execute("INSERT INTO t(who) VALUES ('A')")
    before = locks(db)
    if where == "same process":
        attach_read_detach(db)
    elif where == "child process":
        subprocess.run([sys.executable, "-c", OTHER_DUCK, db], check=True)
    elif where == "stdlib sqlite3, same process":  # a second SQLite without DuckDB: Python's own
        other = sqlite3.connect(db)
        other.execute("SELECT count(*) FROM t").fetchall()
        other.close()
    after = locks(db)
    b = subprocess.run([sys.executable, "-c", OTHER_WRITER, db], capture_output=True, text=True).stdout.strip()
    try:
        a.execute("INSERT INTO t(who) VALUES ('A')")
        a.execute("COMMIT")
        a_result = "committed"
    except apsw.Error as e:
        a_result = type(e).__name__ + ": " + str(e)
    a.close()
    c = apsw.Connection(db)
    try:
        check = c.execute("PRAGMA integrity_check").fetchall()[0][0]
        rows = dict(c.execute("SELECT who, count(*) FROM t GROUP BY who").fetchall())
    except apsw.Error as e:
        check, rows = type(e).__name__ + ": " + str(e), {}
    c.close()
    print(f"journal={journal} second reader={where}")
    print(f"  A's locks before: {before}")
    print(f"  A's locks after : {after}")
    print(f"  other writer B  : {b}")
    print(f"  A               : {a_result}")
    print(f"  integrity_check : {check.splitlines()[0]}  rows: {rows}")


if __name__ == "__main__":
    work = sys.argv[1]
    os.makedirs(work, exist_ok=True)
    d = duckdb.connect()
    d.execute("INSTALL sqlite")
    d.execute("LOAD sqlite")
    print("apsw SQLite", apsw.sqlite_lib_version(), "| stdlib sqlite3", sqlite3.sqlite_version, "| duckdb", duckdb.__version__)
    print(d.execute("SELECT extension_version, install_path FROM duckdb_extensions() WHERE extension_name='sqlite_scanner'").fetchall())
    d.close()
    for journal in ("wal", "delete"):
        for where in ("absent", "child process", "same process", "stdlib sqlite3, same process"):
            run(os.path.join(work, "locks.db"), journal, where)
