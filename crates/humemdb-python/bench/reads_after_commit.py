"""Reads of a few milliseconds that follow a commit, against `sqlite3` with the same SQL on the same data (#713).

    uv run --no-project -p 3.14 --with <wheel> python -I reads_after_commit.py [ROUNDS]

A synthetic stand-in for an application that writes a little and then reads a page of results: one
table of 200000 rows, a small write transaction before every group of reads, then a group of six
statements that return 5 to 400 rows. Each group is timed after its own write, so a page cache that
a commit emptied shows in the time. HumemDB and `sqlite3` run in the same process, interleaved
(ABBA), with the same PRAGMAs, and the script prints the median per group and the ratio. The
`sqlite3` side uses one connection, as most Python code does.
"""

import os
import sqlite3
import statistics
import sys
import tempfile
import time

import humemdb

ROWS = 200_000
GROUPS = {
    "lookups": [
        ("SELECT id, kind, n FROM items WHERE id BETWEEN ? AND ?", (1000, 1099)),
        ("SELECT id, name FROM items WHERE kind = ? ORDER BY n DESC LIMIT 20", ("k3",)),
        ("SELECT kind, count(*), max(n) FROM items WHERE id > ? GROUP BY kind", (190_000,)),
    ],
    "page": [
        ("SELECT id, kind, name, n, ts FROM items WHERE id > ? ORDER BY id LIMIT 400", (150_000,)),
        ("SELECT count(*) FROM items WHERE n = ?", (7,)),
        ("SELECT id, name FROM items WHERE id IN (5, 50, 500, 5000, 50000)", ()),
    ],
}
SETTINGS = (
    "PRAGMA journal_mode = WAL",
    "PRAGMA synchronous = NORMAL",
    "PRAGMA cache_size = -32768",
    "PRAGMA wal_autocheckpoint = 1000",
)


def fill(conn):
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, kind TEXT, name TEXT, n INTEGER, ts REAL)")
    conn.execute("CREATE INDEX items_kind_n ON items (kind, n)")
    conn.execute("CREATE INDEX items_n ON items (n)")
    with conn:
        conn.executemany(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?)",
            ((i, f"k{i % 11}", f"name {i}", (i * 7919) % 101, i * 0.5) for i in range(ROWS)),
        )


def timed(conn, group, i):
    # a small write transaction first, as the application does between two pages
    with conn:
        conn.execute("UPDATE items SET n = n + 1 WHERE id = ?", (i % ROWS,))
    t = time.perf_counter()
    for sql, params in GROUPS[group]:
        conn.execute(sql, params).fetchall()
    return (time.perf_counter() - t) * 1000


def main(rounds):
    d = tempfile.mkdtemp(prefix="reads-after-commit-")
    h = humemdb.connect(os.path.join(d, "h.db"))
    s = sqlite3.connect(os.path.join(d, "s.db"), isolation_level=None)
    for p in SETTINGS:
        s.execute(p).fetchall()

    # `with conn` of sqlite3 needs its own transaction control: use explicit BEGIN
    class Std:
        def __init__(self, c):
            self.c = c

        def execute(self, *a):
            return self.c.execute(*a)

        def executemany(self, *a):
            return self.c.executemany(*a)

        def __enter__(self):
            self.c.execute("BEGIN IMMEDIATE")

        def __exit__(self, et, *_):
            self.c.execute("ROLLBACK" if et else "COMMIT")

    class Hum(Std):
        def __enter__(self):
            self.tx = self.c.transaction()
            self.tx.__enter__()

        def __exit__(self, *a):
            return self.tx.__exit__(*a)

    arms = {"humemdb": Hum(h), "sqlite3": Std(s)}
    for c in arms.values():
        fill(c)
    out = {name: {g: [] for g in GROUPS} for name in arms}
    counter = {name: 0 for name in arms}
    for r in range(rounds):
        order = (
            ["humemdb", "sqlite3", "sqlite3", "humemdb"] if r % 2 == 0 else ["sqlite3", "humemdb", "humemdb", "sqlite3"]
        )
        for name in order:
            for g in GROUPS:
                counter[name] += 1  # the same rows are updated in both arms
                out[name][g].append(timed(arms[name], g, counter[name]))
    print(f"humemdb {humemdb.__version__}, sqlite3 {sqlite3.sqlite_version}, {rounds * 2} groups per arm")
    print("| group | humemdb (ms) | sqlite3 (ms) | ratio |")
    print("|---|---|---|---|")
    for g in GROUPS:
        a, b = (statistics.median(out[n][g]) for n in ("humemdb", "sqlite3"))
        print(f"| {g} | {a:.3f} | {b:.3f} | {a / b:.2f} |")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 200)
