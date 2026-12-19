"""Reads of a few milliseconds that follow a commit, against `sqlite3` with the same SQL on the same data (#713).

    uv run --no-project -p 3.14 --with <wheel> python -I reads_after_commit.py [ROUNDS] [OPTIONS]

Options (#713): `--mixed` uses a 300000-row file of TEXT, INTEGER, REAL, NULL and JSON text columns
with groups of many small rows, few wide rows, an aggregate over an index range, and a join;
`--file DIR` keeps the data files in DIR and fills them only when absent, `--fill-only` stops after the fill (a peak run then reads a file that a fresh process opens, so the memory of the fill is not in it); `--second-thread` runs one statement of the humemdb arm in another thread first, so that its reads go to the readers; `--large` swaps in two groups of hundreds of milliseconds (with `--mixed`); `--no-write` times a group with no write before it; `--control` runs `sqlite3` against a second
`sqlite3` (the A-against-A control: the noise of the run); `--sqlite-module M` takes the
`sqlite3` arm from module M (for example `sqlean`, to get the same SQLite version); `--peak ARM`
runs one arm alone in this process and prints its peak resident memory (VmHWM after writing 5 to
`/proc/self/clear_refs`), for the groups of the chosen data.

A synthetic stand-in for an application that writes a little and then reads a page of results: one
table of 200000 rows, a small write transaction before every group of reads, then a group of six
statements that return 5 to 400 rows. Each group is timed after its own write, so a page cache that
a commit emptied shows in the time. HumemDB and `sqlite3` run in the same process, interleaved
(ABBA), with the same PRAGMAs, and the script prints the median per group and the ratio. The
`sqlite3` side uses one connection, as most Python code does.
"""

import os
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
MIXED_ROWS = 300_000
MIXED_GROUPS = {
    "small_rows": [
        ("SELECT id, title, score, flag, parent, tags FROM docs WHERE id BETWEEN ? AND ?", (50_000, 52_999)),
        ("SELECT id, title, score, flag, parent, tags FROM docs WHERE id BETWEEN ? AND ?", (200_000, 201_999)),
    ],
    "wide_rows": [
        ("SELECT * FROM docs WHERE id BETWEEN ? AND ?", (120_000, 120_059)),
        ("SELECT * FROM docs WHERE id IN (7, 777, 7777, 77777, 177777)", ()),
    ],
    "aggregate": [
        (
            "SELECT flag, count(*), avg(score), max(parent) FROM docs WHERE score BETWEEN ? AND ? GROUP BY flag",
            (100.0, 106.0),
        ),
        ("SELECT count(*), sum(flag) FROM docs WHERE parent BETWEEN ? AND ?", (100, 105)),
    ],
    "join": [
        (
            "SELECT d.id, d.title, u.name, u.email FROM docs d JOIN users u ON u.id = d.owner WHERE d.id BETWEEN ? AND ?",
            (90_000, 90_599),
        ),
        (
            "SELECT u.name, count(*), sum(d.score) FROM docs d JOIN users u ON u.id = d.owner WHERE d.parent = ? GROUP BY u.name",
            (42,),
        ),
    ],
}
# a read of hundreds of milliseconds (`--large`): most of a table back, and a scan with a filter
LARGE_GROUPS = {
    "large_rows": [("SELECT id, title, score, flag, parent, tags, note, ts FROM docs WHERE id < ?", (150_000,))],
    "scan_filter": [("SELECT id, title FROM docs WHERE body LIKE ? AND flag = ?", ("%dolor sit%", 1))],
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


def fill_mixed(conn):
    """300000 rows: TEXT, INTEGER, REAL, NULL (one in seven parent, one in five note), JSON text, a 1 KB body."""
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT)")
    conn.execute(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT, score REAL, flag INTEGER, parent INTEGER,"
        " owner INTEGER, tags TEXT, note TEXT, ts REAL, big INTEGER, ref BLOB)"
    )
    conn.execute("CREATE INDEX docs_score ON docs (score)")
    conn.execute("CREATE INDEX docs_parent ON docs (parent)")
    body = "lorem ipsum dolor sit amet " * 40
    with conn:
        conn.executemany(
            "INSERT INTO users VALUES (?, ?, ?)", ((i, f"user {i}", f"u{i}@example.org") for i in range(1000))
        )
        conn.executemany(
            "INSERT INTO docs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                (
                    i,
                    f"title \u00e9 {i}",
                    body,
                    (i * 7919 % 100_000) / 100.0,
                    i % 3,
                    None if i % 7 == 0 else i % 1000,
                    i % 1000,
                    '{"a": %d, "b": ["x", "y"], "c": {"d": null}}' % i,
                    None if i % 5 == 0 else f"note {i}",
                    i * 0.5,
                    (1 << 62) + i,
                    bytes([i % 251]) * 16,
                )
                for i in range(MIXED_ROWS)
            ),
        )


def timed(conn, group, i, groups=GROUPS, write=None):
    # a small write transaction first, as the application does between two pages
    if write:
        with conn:
            conn.execute(write, (i % ROWS,))
    t = time.perf_counter()
    for sql, params in groups[group]:
        conn.execute(sql, params).fetchall()
    return (time.perf_counter() - t) * 1000


def peak_kib():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmHWM:"):
                return int(line.split()[1])


class Std:
    def __init__(self, c):
        self.c = c

    def execute(self, *a):
        return self.c.execute(*a)

    def executemany(self, *a):
        return self.c.executemany(*a)

    # `with conn` of sqlite3 needs its own transaction control: use explicit BEGIN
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


def open_arm(kind, path, sqlite_mod):
    if kind == "humemdb":
        return Hum(humemdb.connect(path))
    c = sqlite_mod.connect(path, isolation_level=None)
    for p in SETTINGS:
        c.execute(p).fetchall()
    return Std(c)


def main(rounds, opts):
    mixed = "--mixed" in opts
    write = (
        None
        if "--no-write" in opts
        else ("UPDATE docs SET flag = flag + 1 WHERE id = ?" if mixed else "UPDATE items SET n = n + 1 WHERE id = ?")
    )
    groups = LARGE_GROUPS if "--large" in opts else MIXED_GROUPS if mixed else GROUPS
    modname = opts.get("--sqlite-module", "sqlite3")
    sqlite_mod = __import__(modname)
    d = tempfile.mkdtemp(prefix="reads-after-commit-")
    names = ["sqlite3", "sqlite3b"] if "--control" in opts else ["humemdb", "sqlite3"]
    if "--peak" in opts:
        names = [opts["--peak"]]
    arms = {}
    for n in names:
        path = (
            os.path.join(opts["--file"] if "--file" in opts else d, n + ".db")
            if "--file" in opts
            else os.path.join(d, n + ".db")
        )
        have = os.path.exists(path)
        arms[n] = open_arm("humemdb" if n == "humemdb" else "sqlite3", path, sqlite_mod)
        if not have:
            (fill_mixed if mixed else fill)(arms[n])
        if "--fill-only" in opts:
            return
        if "--second-thread" in opts and n == "humemdb":
            # one statement from another thread ends the one-thread fast path of the handle (#718)
            import threading

            t = threading.Thread(target=lambda c=arms[n]: c.execute("SELECT 1").fetchall())
            t.start()
            t.join()
    if "--peak" in opts:
        # one arm alone: reset the high-water mark after the fill, then run the groups
        with open("/proc/self/clear_refs", "w") as f:
            f.write("5")
        base = peak_kib()
        c = arms[names[0]]
        for r in range(rounds):
            for g in groups:
                timed(c, g, r, groups, write)
        print(f"peak {names[0]} {peak_kib()} KiB (after clear_refs {base} KiB)")
        return
    a, b = names
    out = {name: {g: [] for g in groups} for name in arms}
    counter = {name: 0 for name in arms}
    for r in range(rounds):
        order = [a, b, b, a] if r % 2 == 0 else [b, a, a, b]
        for name in order:
            for g in groups:
                counter[name] += 1  # the same rows are updated in both arms
                out[name][g].append(timed(arms[name], g, counter[name], groups, write))
    print(
        f"humemdb {humemdb.__version__}, {modname} {sqlite_mod.sqlite_version}, {rounds * 2} groups per arm, write={bool(write)}"
    )
    print(f"| group | {a} p50 (ms) | {b} p50 (ms) | ratio p50 | {a} p99 | {b} p99 | ratio p99 |")
    print("|---|---|---|---|---|---|---|")

    def p(v, q):
        v = sorted(v)
        return v[min(len(v) - 1, int(q * len(v)))]

    for g in groups:
        x, y = out[a][g], out[b][g]
        print(
            f"| {g} | {p(x, 0.5):.3f} | {p(y, 0.5):.3f} | {p(x, 0.5) / p(y, 0.5):.3f} | {p(x, 0.99):.3f} | {p(y, 0.99):.3f} | {p(x, 0.99) / p(y, 0.99):.3f} |"
        )


if __name__ == "__main__":
    args = sys.argv[1:]
    opts = {}
    nums = []
    i = 0
    while i < len(args):
        if args[i] in ("--sqlite-module", "--peak", "--file"):
            opts[args[i]] = args[i + 1]
            i += 2
            continue
        if args[i].startswith("--"):
            opts[args[i]] = True
        else:
            nums.append(int(args[i]))
        i += 1
    main(nums[0] if nums else 200, opts)
