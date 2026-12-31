"""File-backed audit of the HumemDB Python binding against plain sqlite3 (humemai/humemdb#96).

    uv run --no-project -p 3.14 --with <wheel> --with numpy --with sqlite-vec --with pyarrow \
        python -I audit.py --out results/audit-YYYYMMDD [--scale smoke|full] [--only PREFIX,...]

Extends crates/humemdb-python/bench/bench.py (in-memory, per-call costs) to what an agent sees on
a file: connect and reopen, autocommit and batched writes, point and bulk reads, DDL, Cypher
against the hand-written SQL, full-text search, vector search, and one writer beside readers.
The baseline of every operation is the closest plain equivalent through the standard library
`sqlite3` on the same kind of file: WAL, synchronous=NORMAL (FULL for the strict arm), one
connection, the same schema and the same rows. Vectors are compared with sqlite-vec; the rows marked plain="bundled" compare
with SQL on the SQLite inside HumemDB, the one that has `vector_distance`. Each line needs a check that both sides gave the same answer.

Each result is one JSON line: op, size, per-arm median and p95 in seconds (a per-call op is
timed call by call; a bulk op is timed once per repetition on fresh data, setup outside the
clock), the ratio of medians, and a note. Nothing is typed by hand: report.py reads the lines.
"""

import argparse
import datetime
import gc
import json
import os
import shutil
import sqlite3
import statistics
import sys
import tempfile
import threading
import time
from contextlib import closing

import humemdb

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_BASE = os.environ.get("AUDIT_DATA", os.path.expanduser("~/build-scratch/hdb-audit-data"))
DATA = None  # a unique subdirectory of DATA_BASE, created by main() and the only thing it deletes
SCHEMA = "create table m(id integer primary key, a integer, b real, s text)"
GRAPH = "CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M)"
SYNC = {"relaxed": "NORMAL", "strict": "FULL"}


CHECKED = [0]  # answer checks since the last result line: a line without one is refused (Rec.add)


def flat(x):
    """One row as a flat tuple of its values (a dict, a Record, or a tuple), floats rounded."""
    if isinstance(x, dict) and "_labels" in x:  # a node: its properties
        x = [v for k, v in x.items() if k != "_labels"]
    elif callable(getattr(x, "values", None)):
        x = list(x.values())
    if isinstance(x, (list, tuple)):
        return tuple(v for y in x for v in flat(y))
    return (round(x, 6),) if isinstance(x, float) else (x,)


def answer(x, ordered):
    if not isinstance(x, list):
        return [flat(x)]
    rows_ = [flat(r) for r in x]
    return rows_ if ordered else sorted(rows_, key=repr)


def same(what, hdb, base, ordered=False):
    """Both sides must give the same answer; a difference ends the run."""
    h, b = answer(hdb, ordered), answer(base, ordered)
    if h != b:
        diff = next((p for p in zip(h, b) if p[0] != p[1]), (len(h), len(b)))
        sys.exit("%s: the two sides differ (hdb, sqlite3): %.400r" % (what, diff))
    CHECKED[0] += 1


def both(arms):
    return [next(a for a in arms if a.kind == k) for k in ("hdb", "sqlite3")]


def same_reads(what, arms, fn, ordered=False, key=None, calls=20):
    """fn(arm, i) returns its answer; the first calls are compared, outside the clock."""
    found = False
    for i in range(calls):
        h, b = (fn(a, i) for a in both(arms))
        if key:
            h, b = key(h), key(b)
        same("%s, call %d" % (what, i), h, b, ordered)
        found = found or any(any(row) for row in answer(h, ordered))  # a count of 0 is nothing too
    if not found:
        sys.exit("%s: every checked call returned nothing" % what)


def recall(what, arms, fn, calls=100, allowed=None):
    """found() for the answers of the first calls fn(arm, i)."""
    return found(what, *([ids(fn(a, i)) for i in range(calls)] for a in both(arms)), allowed)


def found(what, hdb, base, allowed=None, least=0.9):
    """The part of the plain side's nearest rows that HumemDB's vector index finds, over several answers: its search is approximate, so
    they need not be the same. An answer has as many rows as the plain one, each once and each allowed(i, id), and what both have
    stands in the same order. Too few hits end the run."""
    hits = 0
    for i, (h, b) in enumerate(zip(hdb, base, strict=True)):
        fits = b and len(h) == len(b) == len(set(h)) and all(allowed is None or allowed(i, x) for x in h)
        if not fits or [x for x in h if x in b] != [x for x in b if x in h]:
            sys.exit("%s, call %d: a wrong answer (hdb, sqlite3): %r" % (what, i, (h, b)))
        hits += len(set(h) & set(b))
    total = sum(map(len, base))
    if hits / total < least:
        sys.exit("%s: found %d of the %d nearest rows" % (what, hits, total))
    CHECKED[0] += 1
    return hits / total


def embeddings(seed, dim, like=32):
    """A maker of vectors that resemble real embeddings: they vary in a few directions and little in the others. Numbers that are random
    in every direction have no near neighbours to find."""
    import numpy as np

    rng = np.random.default_rng(seed)
    directions = rng.standard_normal((like, dim), dtype=np.float32)

    def make(n):
        near = rng.standard_normal((n, like), dtype=np.float32) @ directions
        return near + 0.5 * rng.standard_normal((n, dim), dtype=np.float32)

    return make


def same_state(arms, *queries):
    """The two files hold the same rows after the writes."""
    for q in queries:
        same(q, *(a.conn.execute(q).fetchall() for a in both(arms)), ordered=True)


def ids(rows_):
    return [flat(r)[0] for r in rows_]


def scores(rows_):
    """The scores of a top 10, and the ids of the hits above its lowest score."""
    rows_ = [flat(r) for r in rows_]
    # bm25 as HumemDB's score or FTS5's rank (the sign differs); rows of an equal score may come in any order,
    # so which rows of the lowest score made the ten is open, unless every hit is here
    got = [round(abs(r[-1]), 6) for r in rows_]
    cut = min(got) if len(got) == 10 else -1
    return got + sorted(r[0] for r, x in zip(rows_, got) if x > cut)


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def rows(n, start=0):
    return [(i, i % 97, i * 0.5, "t%d" % i) for i in range(start, start + n)]


class Arm:
    """One database file of one arm, opened the way a user opens it."""

    def __init__(self, kind, name, durability="relaxed", conn=None):
        self.kind, self.durability = kind, durability
        self.path = os.path.join(DATA, "%s-%s.db" % (name, kind))
        for ext in ("", "-wal", "-shm"):
            if os.path.exists(self.path + ext):
                os.remove(self.path + ext)
        self.conn = self.open() if conn is None else conn

    def open(self):
        if self.kind == "hdb":
            return humemdb.connect(self.path, durability=self.durability)
        c = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        c.execute("pragma journal_mode=wal")
        c.execute("pragma synchronous=%s" % SYNC[self.durability])
        return c

    def begin(self):
        self.conn.execute("BEGIN") if self.kind != "hdb" else None

    def end(self):
        self.conn.execute("COMMIT") if self.kind != "hdb" else None

    def txn(self):
        return self.conn.transaction() if self.kind == "hdb" else _Sqlite3Txn(self.conn)

    def close(self):
        self.conn.close()


class _Sqlite3Txn:
    def __init__(self, c):
        self.c = c

    def __enter__(self):
        self.c.execute("BEGIN")

    def __exit__(self, t, v, tb):
        self.c.execute("ROLLBACK" if t else "COMMIT")
        return False


def load_m(arm, n):
    arm.conn.execute(SCHEMA)
    with arm.txn():
        arm.conn.executemany("insert into m values (?,?,?,?)", rows(n))
    return arm


def result(op, size, h, b, note="", **extra):
    r = {
        "op": op,
        "size": size,
        "hdb": {"median": statistics.median(h), "p95": pct(h, 0.95), "n": len(h)},
        "base": {"median": statistics.median(b), "p95": pct(b, 0.95), "n": len(b)},
        "note": note,
    }
    r["ratio"] = r["hdb"]["median"] / r["base"]["median"] if r["base"]["median"] else None
    r.update(extra)
    return r


def per_call(arms, fn, calls, warm=200):
    """Time fn(arm, i) call by call on each arm, the arms interleaved in blocks of 500 calls."""
    out = {a.kind: [] for a in arms}
    for a in arms:
        for i in range(warm):
            fn(a, i)
    for start in range(0, calls, 500):
        for a in arms:
            for i in range(start, min(calls, start + 500)):
                t = time.perf_counter()
                fn(a, i)
                out[a.kind].append(time.perf_counter() - t)
    return out["hdb"], out["sqlite3"]


def bulk(make, run, reps, kinds=("hdb", "sqlite3"), close_state=True, check=None, ordered=False):
    """make(kind) -> state (untimed); run(kind, state) timed; the arms alternate each repetition.
    check(kind, state) -> the answer of the last repetition, compared between the arms, untimed."""
    out = {k: [] for k in kinds}
    got = {}
    for rep in range(reps):
        for k in kinds if rep % 2 == 0 else tuple(reversed(kinds)):
            st = make(k)
            gc.collect()
            t = time.perf_counter()
            run(k, st)
            out[k].append(time.perf_counter() - t)
            if check and rep == reps - 1:
                got[k] = check(k, st)
            close = getattr(st, "close", None)
            if close and close_state:
                close()
    if check:
        # as a set unless ordered: the order of a query without ORDER BY is not fixed, on either side
        same("after the bulk action", got["hdb"], got["sqlite3"], ordered)
    return out["hdb"], out["sqlite3"]


def matches(k, a):
    """The rows written, how many the full-text index holds, and which it finds, under its name on each side."""
    t = "humemdb_fts_ft" if k == "hdb" else "ft"
    return [
        *a.conn.execute("select id, body from doc").fetchall(),
        a.conn.execute("select count(*) from %s_docsize" % t).fetchone(),
        *a.conn.execute("select rowid from %s where %s match 'w7'" % (t, t)).fetchall(),
    ]


def rows_of(sql):
    """A check of bulk(): the rows of this query."""
    return lambda k, a: a.conn.execute(sql).fetchall()


class Rec:
    def __init__(self, path):
        self.f = open(path, "a")
        self.group = ""

    def add(self, r):
        if not CHECKED[0]:
            sys.exit("%s: no answer check" % r["op"])
        CHECKED[0] = 0
        r["group"] = self.group
        self.f.write(json.dumps(r) + "\n")
        self.f.flush()
        print(
            "%-34s %9s hdb %.6f  base %.6f  x%.2f  %s"
            % (r["op"], r["size"], r["hdb"]["median"], r["base"]["median"], r["ratio"] or 0, r["note"]),
            flush=True,
        )


def fresh_pair(name, n, durability="relaxed"):
    return [load_m(Arm(k, "%s%d" % (name, n), durability), n) for k in ("hdb", "sqlite3")]


# ---------------------------------------------------------------- operations


def op_open(rec, sc):
    # a new file: creating it and the first statement
    def make_new(k):
        a = Arm.__new__(Arm)
        a.kind, a.durability = k, "relaxed"
        a.path = os.path.join(DATA, "newfile-%s.db" % k)
        for ext in ("", "-wal", "-shm"):
            if os.path.exists(a.path + ext):
                os.remove(a.path + ext)
        a.conn = None
        return a

    def run_new(k, a):
        a.conn = a.open()
        a.conn.execute("create table t(x)")
        a.conn.execute("select 1").fetchone()

    h, b = bulk(make_new, run_new, 15, check=rows_of("select name from sqlite_master where name='t'"))
    rec.add(result("connect_new_file", 0, h, b, "connect to a path that does not exist, create a table, one select"))
    for n in sc["open"]:
        arms = fresh_pair("open", n)
        for a in arms:
            a.conn.execute("create index m_a on m(a)")
            a.close()

        def run_reopen(k, a):
            a.conn = a.open()
            return a.conn.execute("select * from m where id=?", (n // 2,)).fetchone()

        def pick(k):
            return next(x for x in arms if x.kind == k)

        h, b = bulk(pick, run_reopen, 9, check=run_reopen)
        rec.add(result("reopen_file", n, h, b, "connect to an existing file of N rows and read one row by key"))


def op_writes(rec, sc):
    for dur in ("relaxed", "strict"):
        n = sc["autocommit"] if dur == "relaxed" else sc["autocommit_strict"]
        arms = [load_m(Arm(k, "ac%s" % dur, dur), 0) for k in ("hdb", "sqlite3")]
        nxt = {"hdb": 0, "sqlite3": 0}

        def ins(a, i):
            nxt[a.kind] += 1
            a.conn.execute("insert into m values (?,?,?,?)", (nxt[a.kind], i, i * 0.5, "t"))

        h, b = per_call(arms, ins, n, warm=20)
        same_state(arms, "select * from m order by id")
        rec.add(result("insert_autocommit_" + dur, n, h, b, "one INSERT per commit, " + dur))

        def upd(a, i):
            a.conn.execute("update m set b=b+1 where id=?", (i % n + 1,))

        h, b = per_call(arms, upd, n, warm=20)
        same_state(arms, "select * from m order by id")
        rec.add(result("update_autocommit_" + dur, n, h, b, "one UPDATE by key per commit, " + dur))
        for a in arms:
            a.close()
    for n in sc["insert"]:

        def make(k):
            a = Arm(k, "ins%d" % n)
            a.conn.execute(SCHEMA)
            return a

        def run_many(k, a):
            with a.txn():
                a.conn.executemany("insert into m values (?,?,?,?)", rows_cache[n])

        rows_cache = {n: rows(n)}
        h, b = bulk(make, run_many, 5 if n <= 100_000 else 3, check=rows_of("select * from m order by id"))
        rec.add(result("insert_executemany", n, h, b, "executemany of N rows in one transaction"))

        def run_loop(k, a):
            with a.txn():
                for r in rows_cache[n]:
                    a.conn.execute("insert into m values (?,?,?,?)", r)

        if n <= 100_000:
            h, b = bulk(make, run_loop, 5, check=rows_of("select * from m order by id"))
            rec.add(result("insert_loop_in_txn", n, h, b, "N execute calls in one transaction"))
    for n in sc["bulkmod"]:

        def make(k):
            return load_m(Arm(k, "bm%d" % n), n)

        def run_upd(k, a):
            with a.txn():
                a.conn.execute("update m set b=b+1")

        h, b = bulk(make, run_upd, 3, check=rows_of("select * from m order by id"))
        rec.add(result("update_all_rows", n, h, b, "UPDATE of every row in one transaction"))

        def run_del(k, a):
            with a.txn():
                a.conn.execute("delete from m where a < 50")

        h, b = bulk(make, run_del, 3, check=rows_of("select * from m order by id"))
        rec.add(result("delete_half", n, h, b, "DELETE of about half of the rows"))


def mcp_point(rec, sc, arms, running, sql, n):
    """Reuse the wheel's stdio forwarder. Keep startup and initialization outside the samples."""
    import itertools
    import subprocess

    port = running.url.rsplit(":", 1)[1]
    command = [sys.executable, "-I", "-m", "humemdb", "mcp", "--port", port]
    env = {**os.environ, "HUMEMDB_TOKEN": running.token}
    with subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        ids = itertools.count()

        def send(message):
            proc.stdin.write(json.dumps({"jsonrpc": "2.0", **message}).encode() + b"\n")
            proc.stdin.flush()

        def request(method, params):
            ident = next(ids)
            send({"id": ident, "method": method, "params": params})
            reply = json.loads(proc.stdout.readline())
            if (
                reply.get("jsonrpc") != "2.0"
                or type(reply.get("id")) is not int
                or reply["id"] != ident
                or "error" in reply
            ):
                raise ValueError(f"{method}: invalid MCP reply for request {ident}")
            return reply["result"]

        def point(a, i):
            key = i * 7919 % n
            if a.kind == "sqlite3":
                return a.conn.execute(sql, (key,)).fetchall()
            result = request("tools/call", {"name": "read", "arguments": {"sql": sql, "params": [key]}})
            if result.get("isError"):
                raise ValueError("MCP read failed")
            rows = json.loads(result["content"][0]["text"])["rows"]
            if rows != [[key]]:
                raise ValueError(f"MCP read returned the wrong rows for key {key}")
            return rows

        # A missing newline or reply must not stall the runner indefinitely.
        deadline = threading.Timer(120, proc.kill)
        deadline.start()
        try:
            hello = request(
                "initialize",
                {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "audit", "version": "1"}},
            )
            if hello["serverInfo"]["name"] != "humemdb":
                raise ValueError("Unexpected MCP server")
            send({"method": "notifications/initialized"})
            timed_calls(rec, "mcp_stdio_point", n, arms, point, sc["calls"], "stdio to loopback MCP read", ordered=True)
            proc.stdin.close()
            if proc.wait() != 0:
                raise RuntimeError("MCP forwarder exited unsuccessfully")
        finally:
            deadline.cancel()
            if proc.poll() is None:
                proc.kill()


def op_mcp(rec, sc):
    op_loopback(rec, sc, forward=True)


def op_http(rec, sc):
    op_loopback(rec, sc, forward=False)


def op_loopback(rec, sc, *, forward):
    """One warm loopback connection, with embedded sqlite3 as local context."""
    from unittest.mock import patch

    from humemdb.testing import server

    n = 1000
    sql = "select id from m where id=?"
    blob = "select id, length(?) from m where id=?"
    payload = bytes(range(256)) * 12

    def point(a, i):
        return a.conn.execute(sql, (i * 7919 % n,)).fetchone()

    def length(a, i):
        return a.conn.execute(blob, (payload, i * 7919 % n)).fetchone()

    def batch(a, i):
        keys = [(i * 7919 + j) % n for j in range(16)]
        if a.kind == "hdb":
            cursors = a.conn.batch([{"sql": sql, "params": [k]} for k in keys])
            return [c.fetchone() for c in cursors]
        with a.txn():
            return [a.conn.execute(sql, (k,)).fetchone() for k in keys]

    # The helper starts a new Python process without the audit's -I. Keep
    # a checkout or another installation from shadowing the wheel there.
    with (
        patch.dict(os.environ, PYTHONSAFEPATH="1", PYTHONNOUSERSITE="1", PYTHONPATH=""),
        server(os.path.join(DATA, f"{rec.group}-server.db")) as running,
    ):
        remote = humemdb.connect(running.url, token=running.token)
        with closing(remote), closing(Arm("sqlite3", rec.group)) as base:
            arms = [Arm("hdb", "http", conn=remote), base]
            for a in arms:
                a.conn.execute("create table m(id integer primary key)")
            insert = "insert into m values (?)"
            params = [(k,) for k in range(n)]
            remote.executemany(insert, params)
            with base.txn():
                base.conn.executemany(insert, params)
            if forward:
                return mcp_point(rec, sc, arms, running, sql, n)
            for op, fn, note in (
                ("http_point", point, "point read"),
                ("http_blob_length", length, "length of a 3072-byte argument"),
                ("http_batch16", batch, "one atomic batch of 16 point reads"),
            ):
                timed_calls(rec, op, n, arms, fn, sc["calls"], note, ordered=True)


def op_reads(rec, sc):
    for n in sc["read"]:
        arms = fresh_pair("rd", n)
        for a in arms:
            a.conn.execute("create index m_a on m(a)")

        def pt(a, i):
            return a.conn.execute("select a, b, s from m where id=?", (i * 7919 % n,)).fetchone()

        h, b = per_call(arms, pt, 20000)
        same_reads("select_point", arms, pt)
        rec.add(result("select_point", n, h, b, "SELECT by primary key, fetchone"))

        def pt2(a, i):
            return a.conn.execute("select a, b, s from m where a=? limit 1", (i % 97,)).fetchone()

        h, b = per_call(arms, pt2, 5000)
        same_reads("select_secondary_index_one", arms, pt2)
        rec.add(result("select_secondary_index_one", n, h, b, "SELECT by indexed column, limit 1"))

        # bulk reads
        def one(arm_kind):
            return next(x for x in arms if x.kind == arm_kind)

        reps = 7 if n <= 100_000 else 4

        def make(k):
            return one(k)

        for name, sql, fetch in (
            ("fetchall_all_rows", "select id, a, b, s from m", lambda c: c.fetchall()),
            ("iterate_all_rows", "select id, a, b, s from m", lambda c: [r for r in c]),
            ("fetchmany_1000_all_rows", "select id, a, b, s from m", lambda c: _drain(c)),
            ("fetchall_indexed_1pct", "select id, a, b, s from m where a=5", lambda c: c.fetchall()),
            ("aggregate_group_by", "select a, count(*), sum(b), avg(b) from m group by a", lambda c: c.fetchall()),
            ("count_star", "select count(*) from m", lambda c: c.fetchone()),
            ("order_by_limit_unindexed", "select id, b from m order by b desc limit 10", lambda c: c.fetchall()),
            ("like_scan", "select count(*) from m where s like '%99%'", lambda c: c.fetchone()),
        ):

            def run(k, a, sql=sql, fetch=fetch):
                return fetch(a.conn.execute(sql))

            h, b = bulk(make, run, reps, close_state=False, check=run, ordered="order by" in sql)
            rec.add(result(name, n, h, b, sql))
        try:
            import pyarrow as pa

            def run_arrow(k, a):
                if k == "hdb":
                    return pa.table(a.conn.execute("select id, a, b, s from m"))
                else:
                    c = a.conn.execute("select id, a, b, s from m")
                    return pa.Table.from_pylist([dict(zip("iabs", r)) for r in c.fetchall()])

            h, b = bulk(make, run_arrow, reps, close_state=False, check=lambda k, a: run_arrow(k, a).to_pylist())
            rec.add(
                result(
                    "arrow_table_all_rows",
                    n,
                    h,
                    b,
                    "HumemDB: pa.table(cursor); sqlite3 has no Arrow stream, so fetchall + from_pylist",
                )
            )
        except ImportError:
            pass
        for a in arms:
            a.close()


def _drain(c):
    out = []
    while True:
        r = c.fetchmany(1000)
        if not r:
            return out
        out += r


def op_ddl(rec, sc):
    for n in sc["ddl"]:

        def make(k):
            return load_m(Arm(k, "ddl%d" % n), n)

        def run_idx(k, a):
            a.conn.execute("create index m_a on m(a)")

        h, b = bulk(make, run_idx, 3, check=rows_of("select name from sqlite_master where type='index' and name='m_a'"))
        rec.add(result("create_index_on_filled_table", n, h, b, "CREATE INDEX on one int column of N rows"))

        def run_alter(k, a):
            a.conn.execute("alter table m add column z text default 'x'")
            a.conn.execute("alter table m rename column z to zz")

        h, b = bulk(make, run_alter, 3, check=rows_of("select name, type from pragma_table_info('m')"))
        rec.add(result("alter_table", n, h, b, "ADD COLUMN and RENAME COLUMN"))

        def run_drop(k, a):
            a.conn.execute("drop table m")

        h, b = bulk(make, run_drop, 3, check=rows_of("select count(*) from sqlite_master where name='m'"))
        rec.add(result("drop_table", n, h, b, "DROP TABLE of N rows"))

    def make(k):
        a = Arm(k, "ddlsmall")
        return a

    def run_ct(k, a):
        for i in range(100):
            a.conn.execute("create table t%d(id integer primary key, x text, y real)" % i)

    h, b = bulk(
        make, run_ct, 5, check=rows_of("select count(*) from sqlite_master where type='table' and name glob 't[0-9]*'")
    )
    rec.add(result("create_table_x100", 100, h, b, "100 CREATE TABLE statements, autocommit"))


def op_cypher(rec, sc):
    n = sc["cypher"]
    arms = fresh_pair("cy", n)
    arms[0].conn.execute(GRAPH)
    nxt = {"hdb": n, "sqlite3": n}

    def point(a, i):
        j = i * 7919 % n
        if a.kind == "hdb":
            return a.conn.cypher("MATCH (m:M) WHERE m.id = $id RETURN m.a, m.b, m.s", {"id": j}).single()
        else:
            return a.conn.execute("select a, b, s from m where id=?", (j,)).fetchone()

    h, b = per_call(arms, point, 10000)
    same_reads("cypher_match_point", arms, point)
    rec.add(result("cypher_match_point", n, h, b, "Cypher MATCH by key, single(); baseline hand SQL on sqlite3"))

    # the unfiltered reads run before any CREATE, so both read exactly the n loaded rows
    def allrows(k, a):
        if k == "hdb":
            return a.conn.cypher("MATCH (m:M) RETURN m.id, m.a, m.b, m.s").data()
        else:
            return a.conn.execute("select id, a, b, s from m").fetchall()

    h, b = bulk(lambda k: next(x for x in arms if x.kind == k), allrows, 5, close_state=False, check=allrows)
    rec.add(
        result("cypher_match_all_data", n, h, b, "MATCH ... RETURN 4 properties, .data() (list of dicts) vs fetchall")
    )

    def allnodes(k, a):
        if k == "hdb":
            return a.conn.cypher("MATCH (m:M) RETURN m").data()
        else:
            return a.conn.execute("select id, a, b, s from m").fetchall()

    h, b = bulk(lambda k: next(x for x in arms if x.kind == k), allnodes, 5, close_state=False, check=allnodes)
    rec.add(result("cypher_return_nodes", n, h, b, "RETURN m (whole nodes as dicts) vs fetchall"))

    def create(a, i):
        nxt[a.kind] += 1
        if a.kind == "hdb":
            a.conn.cypher("CREATE (:M {id: $id, a: $a, b: $b, s: $s})", {"id": nxt[a.kind], "a": i, "b": 0.5, "s": "x"})
        else:
            a.conn.execute("insert into m values (?,?,?,?)", (nxt[a.kind], i, 0.5, "x"))

    h, b = per_call(arms, create, 1000, warm=20)
    same_state(arms, "select * from m order by id")
    rec.add(result("cypher_create_node_autocommit", 1000, h, b, "Cypher CREATE of one node per commit vs INSERT"))

    def merge(a, i):
        j = i * 7919 % n
        if a.kind == "hdb":
            a.conn.cypher("MERGE (m:M {id: $id}) SET m.a = $a", {"id": j, "a": i})
        else:
            a.conn.execute("insert into m(id,a) values (?,?) on conflict(id) do update set a=excluded.a", (j, i))

    h, b = per_call(arms, merge, 1000, warm=20)
    same_state(arms, "select * from m order by id")
    rec.add(result("cypher_merge_existing_autocommit", 1000, h, b, "MERGE of an existing node + SET vs upsert"))

    for a in arms:
        a.close()
    # traversal: people and a knows table, about 5 edges per person
    import random

    for people in sc["graph"]:
        rnd = random.Random(7)
        edges = [(i, rnd.randrange(people)) for i in range(people) for _ in range(5)]
        pa = []
        for k in ("hdb", "sqlite3"):
            a = Arm(k, "gr%d" % people)
            a.conn.execute("create table person(id integer primary key, name text)")
            a.conn.execute(
                "create table knows(src integer references person(id), dst integer references person(id), primary key(src,dst))"
            )
            with a.txn():
                a.conn.executemany("insert into person values (?,?)", [(i, "p%d" % i) for i in range(people)])
                a.conn.executemany("insert or ignore into knows values (?,?)", edges)
            a.conn.execute("create index knows_dst on knows(dst)")
            pa.append(a)

        def hop1(a, i):
            j = i * 7919 % people
            if a.kind == "hdb":
                return a.conn.cypher("MATCH (a:person {id: $id})-[:knows]->(b) RETURN b.id", {"id": j}).data()
            else:
                sql = "select p.id from knows k join person p on p.id=k.dst where k.src=?"
                return a.conn.execute(sql, (j,)).fetchall()

        h, b = per_call(pa, hop1, 5000)
        same_reads("cypher_traverse_1hop", pa, hop1)
        rec.add(result("cypher_traverse_1hop", people, h, b, "one hop from one node, all neighbours"))

        def hop2(a, i):
            j = i * 7919 % people
            if a.kind == "hdb":
                return a.conn.cypher(
                    "MATCH (a:person {id: $id})-[:knows]->()-[:knows]->(c) RETURN count(DISTINCT c)", {"id": j}
                ).single()
            else:
                return a.conn.execute(
                    "select count(distinct k2.dst) from knows k1 join knows k2 on k2.src=k1.dst "
                    "where k1.src=? and not (k2.src=k1.src and k2.dst=k1.dst)",
                    (j,),
                ).fetchone()

        h, b = per_call(pa, hop2, 2000)
        same_reads("cypher_traverse_2hop_count", pa, hop2)
        rec.add(result("cypher_traverse_2hop_count", people, h, b, "friends of friends, count distinct"))

        def hop3(a, i):
            j = i * 7919 % people
            if a.kind == "hdb":
                return a.conn.cypher(
                    "MATCH (a:person {id: $id})-[:knows*1..3]->(c) RETURN count(DISTINCT c)", {"id": j}
                ).single()
            else:
                return a.conn.execute(
                    "with recursive r(n,d) as (select dst,1 from knows where src=? union select k.dst,d+1 from r join knows k on k.src=r.n where d<3) select count(distinct n) from r",
                    (j,),
                ).fetchone()

        h, b = per_call(pa, hop3, 300, warm=10)
        same_reads("cypher_traverse_var_1_3", pa, hop3)
        rec.add(result("cypher_traverse_var_1_3", people, h, b, "variable length 1..3 vs recursive CTE"))
        for a in pa:
            a.close()


def op_dates(rec, sc):
    """One indexed day with a fixed result and unrelated rows on both sides."""
    day = datetime.date(2026, 3, 1)
    bounds = ("2026-03-01", "2026-03-02")
    arms = [Arm(k, "date_range") for k in ("hdb", "sqlite3")]
    try:
        for a in arms:
            a.conn.execute("CREATE TABLE event(id INTEGER PRIMARY KEY, at TEXT)")
            a.conn.execute("CREATE INDEX event_at ON event(at)")
            a.conn.execute("INSERT INTO event VALUES (1, '2026-03-01T10:00:00+00:00')")
        db = arms[0].conn
        db.execute(
            "CREATE PROPERTY GRAPH g VERTEX TABLES "
            "(event LABEL Event PROPERTIES (id, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at))"
        )
        direct = "MATCH (e:Event) WHERE date(e.at) = $day RETURN e.id AS id"
        try:
            db.cypher(direct, day=day).single()
        except humemdb.NotSupportedError as error:
            # Only the standard-form index on this fixture, outside the clock.
            ddl = str(error).partition("run: ")[2]
            if not ddl.startswith('CREATE INDEX "humemdb_form_event.at"'):
                raise
            db.execute(ddl)
        size = 1
        for n in sc["read"]:
            if n <= size:
                raise ValueError("date audit needs increasing table sizes")
            for a in arms:
                a.conn.execute(
                    "WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i < ?) "
                    "INSERT INTO event(at) SELECT CASE i%2 WHEN 0 THEN '2026-02-28T23:59:59+00:00' "
                    "ELSE '2026-03-02T00:00:00+00:00' END FROM seq",
                    (n - size,),
                )
                if a.conn.execute("SELECT count(*) FROM event").fetchone()[0] != n:
                    raise RuntimeError(f"{a.kind}: expected {n} events")
            size = n
            for name, query in (
                ("cypher_date_direct", direct),
                ("cypher_date_with", "WITH $day AS d MATCH (e:Event) WHERE date(e.at) = d RETURN e.id AS id"),
            ):

                def lookup(a, i, q=query):
                    if a.kind == "hdb":
                        return a.conn.cypher(q, day=day).data()
                    return a.conn.execute("SELECT id FROM event WHERE at >= ? AND at < ?", bounds).fetchall()

                same(name, lookup(arms[0], 0), [(1,)])
                same(name, lookup(arms[1], 0), [(1,)])
                h, b = per_call(arms, lookup, 100, warm=10)
                rec.add(result(name, n, h, b, "one day by timestamp index vs SQL range, one hit"))
    finally:
        for a in arms:
            a.close()


def op_point(rec, sc):
    """Same keys and columns for fresh Cypher, bound Cypher and replay of the emitted SQL (#1261)."""
    n = sc["cypher"]
    arms = fresh_pair("point", n)
    db = arms[0].conn
    try:
        db.execute(GRAPH)
        keys = [(i * 7919 + 1) % n for i in range(min(n, 3000))]
        if len(set(keys)) != len(keys):
            sys.exit("point: expected distinct keys")
        query = "MATCH (m:M) WHERE m.id = %s RETURN m.a, m.b, m.s"
        select = "select a, b, s from m where id=%s"
        cypher = [query % j for j in keys]
        sql = [select % j for j in keys]
        bound = query % "$id"
        prepared = select % "?"

        def literal(a, i):
            if a.kind == "hdb":
                return a.conn.cypher(cypher[i]).single()
            return a.conn.execute(sql[i]).fetchone()

        def parameter(a, i):
            if a.kind == "hdb":
                return a.conn.cypher(bound, {"id": keys[i]}).single()
            return a.conn.execute(prepared, (keys[i],)).fetchone()

        def measure(name, fn, warm, note):
            h, b = per_call(arms, fn, len(keys), warm=warm)
            for i, j in enumerate(keys):
                expected = rows(1, start=j)[0][1:]
                for a in arms:
                    same(f"{name}, {a.kind}, id {j}", fn(a, i), expected)
            rec.add(result(name, n, h, b, note))

        # Prime the reader connections and data pages without preparing any literal text.
        same_reads("point_warm", arms, parameter, calls=len(keys))
        measure("point_literal", literal, 0, "fresh literal Cypher vs literal SQL")
        measure("point_bound", parameter, 10, "reused Cypher vs SQL, binding the same keys")

        # Collect the engine's own statements outside the clock. A later plan may need a
        # different replay harness, so refuse extra steps and parameters.
        emitted = []
        for text in cypher:
            steps = db.explain(text)["steps"]
            if len(steps) != 1 or steps[0]["kind"] != "query" or steps[0]["parameters"]:
                sys.exit("point: expected a single literal query step")
            emitted.append(steps[0]["sql"])

        def replay(a, i):
            return a.conn.execute(emitted[i]).fetchone()

        measure("point_emitted_sql", replay, 0, "generated SQL through both SQL APIs, excluding Cypher compilation")
    finally:
        for a in arms:
            a.close()


def op_cypher2(rec, sc):
    """Cypher writes, scaling with the table and with the schema, and the cost of a new query text."""
    n = sc["cypher"]
    arms = fresh_pair("cy2", n)
    arms[0].conn.execute(GRAPH)
    nxt = {"hdb": n, "sqlite3": n}

    def create_txn(a, i):
        nxt[a.kind] += 1
        if a.kind == "hdb":
            a.conn.cypher("CREATE (:M {id: $id, a: $a, b: $b, s: $s})", {"id": nxt[a.kind], "a": i, "b": 0.5, "s": "x"})
        else:
            a.conn.execute("insert into m values (?,?,?,?)", (nxt[a.kind], i, 0.5, "x"))

    for a in arms:
        a.conn.execute("BEGIN") if a.kind == "sqlite3" else None
    ctx = arms[0].conn.transaction()
    ctx.__enter__()
    h, b = per_call(arms, create_txn, 1000, warm=20)
    ctx.__exit__(None, None, None)
    arms[1].conn.execute("COMMIT")
    same_state(arms, "select * from m order by id")
    rec.add(
        result(
            "cypher_create_node_in_txn",
            1000,
            h,
            b,
            "Cypher CREATE of one node, 1000 inside one transaction (no commit per call) vs INSERT",
        )
    )

    def setp(a, i):
        j = i * 7919 % n
        if a.kind == "hdb":
            a.conn.cypher("MATCH (m:M {id: $id}) SET m.a = $a", {"id": j, "a": i})
        else:
            a.conn.execute("update m set a=? where id=?", (i, j))

    h, b = per_call(arms, setp, 1000, warm=20)
    same_state(arms, "select * from m order by id")
    rec.add(result("cypher_match_set_autocommit", n, h, b, "MATCH by key + SET one property per commit vs UPDATE"))

    dn = {"hdb": 0, "sqlite3": 0}

    def delete(a, i):
        # warm-up and measured calls take different ids: every call deletes a row that exists
        j = n + 1 + dn[a.kind]
        dn[a.kind] += 1
        if a.kind == "hdb":
            a.conn.cypher("MATCH (m:M {id: $id}) DELETE m", {"id": j})
        else:
            a.conn.execute("delete from m where id=?", (j,))

    h, b = per_call(arms, delete, 500, warm=5)
    same_state(arms, "select * from m order by id")
    rec.add(result("cypher_delete_node_autocommit", n, h, b, "MATCH by key + DELETE per commit vs DELETE"))

    def novel(a, i):
        j = (i * 7919 + 1) % n
        if a.kind == "hdb":
            return a.conn.cypher("MATCH (m:M) WHERE m.id = %d RETURN m.a, m.b, m.s" % j).single()
        else:
            return a.conn.execute("select a, b, s from m where id=%d" % j).fetchone()

    # i * 7919 + 1 mod n is distinct for i < n (7919 is prime and does not divide n), so every text is new
    h, b = per_call(arms, novel, min(3000, n), warm=0)
    # ids below the ones the DELETE case removed
    same_reads("cypher_novel_text_each_call", arms, novel)
    rec.add(
        result(
            "cypher_novel_text_each_call",
            n,
            h,
            b,
            "a new query text every call (literal inlined): compile + run vs prepare + run",
        )
    )
    rows_ = [(10_000_000 + i, i, 0.5, "x") for i in range(10_000)]

    def make(k):
        a = next(x for x in arms if x.kind == k)
        # reset the rows of the previous repetition outside the timed interval
        a.conn.execute("delete from m where id >= 10000000")
        return a

    def unwind(k, a):
        with a.txn():
            if k == "hdb":
                a.conn.cypher(
                    "UNWIND $rows AS r CREATE (:M {id: r.id, a: r.a, b: r.b, s: r.s})",
                    {"rows": [{"id": r[0], "a": r[1], "b": r[2], "s": r[3]} for r in rows_]},
                )
            else:
                a.conn.executemany("insert into m values (?,?,?,?)", rows_)

    h, b = bulk(make, unwind, 5, close_state=False, check=rows_of("select * from m order by id"))
    rec.add(
        result(
            "cypher_unwind_create_10k",
            10000,
            h,
            b,
            "UNWIND $rows CREATE (10k nodes, one statement) vs executemany; list-of-dicts build included",
        )
    )
    for a in arms:
        a.close()
    # the usual way to load or update a graph: a list of rows merged on the key, or matched by it
    ten = fresh_pair("um", 10000)
    ten[0].conn.execute(GRAPH)
    # every sample writes values that differ from the ones stored: the arms count the samples
    # and add the count to each value
    upd = [(i, i + 1) for i in range(10_000)]
    sample = {"hdb": 0, "sqlite3": 0}

    def shifted(k):
        sample[k] += 1
        return [(i, v + sample[k]) for i, v in upd]

    def merge_rows(k, a):
        upd = shifted(k)
        if k == "hdb":
            with a.txn():
                a.conn.cypher(
                    "UNWIND $rows AS r MERGE (n:M {id: r.id}) SET n.a = r.a",
                    {"rows": [{"id": i, "a": v} for i, v in upd]},
                )
        else:
            with a.txn():
                a.conn.executemany("insert into m(id,a) values (?,?) on conflict(id) do update set a=excluded.a", upd)

    h, b = bulk(
        lambda k: next(x for x in ten if x.kind == k),
        merge_rows,
        5,
        close_state=False,
        check=rows_of("select * from m order by id"),
    )
    rec.add(
        result(
            "cypher_unwind_merge_10k",
            10000,
            h,
            b,
            "UNWIND $rows MERGE on the key + SET (10k existing nodes, one statement) vs executemany of an upsert; list-of-dicts build included",
        )
    )

    def match_rows(k, a):
        upd = shifted(k)
        if k == "hdb":
            with a.txn():
                a.conn.cypher(
                    "UNWIND $rows AS r MATCH (n:M {id: r.id}) SET n.a = r.a",
                    {"rows": [{"id": i, "a": v} for i, v in upd]},
                )
        else:
            with a.txn():
                a.conn.executemany("update m set a=? where id=?", [(v, i) for i, v in upd])

    h, b = bulk(
        lambda k: next(x for x in ten if x.kind == k),
        match_rows,
        5,
        close_state=False,
        check=rows_of("select * from m order by id"),
    )
    rec.add(
        result(
            "cypher_unwind_match_set_10k",
            10000,
            h,
            b,
            "UNWIND $rows MATCH by key + SET (10k nodes, one statement) vs executemany of an UPDATE; list-of-dicts build included",
        )
    )

    def refill(k):
        a = next(x for x in ten if x.kind == k)
        with a.txn():
            a.conn.executemany("insert or ignore into m(id,a) values (?,?)", upd)
        return a

    def delete_rows(k, a):
        with a.txn():
            if k == "hdb":
                a.conn.cypher(
                    "UNWIND $rows AS r MATCH (n:M {id: r.id}) DELETE n",
                    {"rows": [{"id": i} for i, _ in upd]},
                )
            else:
                a.conn.executemany("delete from m where id=?", [(i,) for i, _ in upd])

    h, b = bulk(refill, delete_rows, 5, close_state=False, check=rows_of("select * from m order by id"))
    rec.add(
        result(
            "cypher_unwind_match_delete_10k",
            10000,
            h,
            b,
            "UNWIND $rows MATCH by key + DELETE (10k nodes, one statement) vs executemany of a DELETE; list-of-dicts build included",
        )
    )
    for a in ten:
        a.close()
    # new nodes into a table that two relationship tables refer to, both with rows
    refd = []
    for k in ("hdb", "sqlite3"):
        a = Arm(k, "refd")
        a.conn.execute("create table n(id integer primary key, v integer)")
        a.conn.execute("create table r1(id integer primary key, nid integer references n(id))")
        a.conn.execute("create index r1_nid on r1(nid)")
        a.conn.execute("create table r2(id integer primary key, nid integer references n(id))")
        a.conn.execute("create index r2_nid on r2(nid)")
        with a.txn():
            a.conn.executemany("insert into n values (?,?)", [(i, i) for i in range(1000)])
            a.conn.executemany("insert into r1 values (?,?)", [(i, i) for i in range(1000)])
            a.conn.executemany("insert into r2 values (?,?)", [(i, i) for i in range(1000)])
        if k == "hdb":
            a.conn.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (n LABEL N, r1 LABEL R1, r2 LABEL R2)")
        refd.append(a)
    fresh = {"hdb": 0, "sqlite3": 0}

    def merge_new(k, a):
        fresh[k] += 1
        base = 1_000_000 * fresh[k]
        rows_ = [(base + i, i) for i in range(10_000)]
        with a.txn():
            if k == "hdb":
                a.conn.cypher(
                    "UNWIND $rows AS r MERGE (n:N {id: r.id}) ON CREATE SET n.v = r.v",
                    {"rows": [{"id": i, "v": v} for i, v in rows_]},
                )
            else:
                a.conn.executemany("insert into n(id,v) values (?,?) on conflict(id) do nothing", rows_)

    h, b = bulk(
        lambda k: next(x for x in refd if x.kind == k),
        merge_new,
        5,
        close_state=False,
        check=rows_of("select * from n order by id"),
    )
    rec.add(
        result(
            "cypher_unwind_merge_new_referred_10k",
            10000,
            h,
            b,
            "UNWIND $rows MERGE of 10k new nodes into a table that two relationship tables (1000 rows each, indexed) refer to vs executemany of an upsert",
        )
    )
    for a in refd:
        a.close()
    # text key: does a MERGE look at the whole table?
    for size in sc["textkey"]:
        pair = []
        for k in ("hdb", "sqlite3"):
            a = Arm(k, "tk%d" % size)
            a.conn.execute("create table t(k text primary key, v integer)")
            with a.txn():
                a.conn.executemany("insert into t values (?,?)", [("k%d" % i, i) for i in range(size)])
            pair.append(a)
        pair[0].conn.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (t LABEL T)")

        def mergek(a, i):
            key = "k%d" % (i * 7919 % size)
            if a.kind == "hdb":
                a.conn.cypher("MERGE (t:T {k: $k}) SET t.v = $v", {"k": key, "v": i})
            else:
                a.conn.execute("insert into t(k,v) values (?,?) on conflict(k) do update set v=excluded.v", (key, i))

        h, b = per_call(pair, mergek, 500, warm=10)
        same_state(pair, "select * from t order by k")
        rec.add(
            result(
                "cypher_merge_text_key",
                size,
                h,
                b,
                "MERGE of an existing node with a TEXT primary key vs upsert, table of N rows",
            )
        )

        def setk(a, i):
            key = "k%d" % (i * 7919 % size)
            if a.kind == "hdb":
                a.conn.cypher("MATCH (t:T {k: $k}) SET t.v = $v", {"k": key, "v": i})
            else:
                a.conn.execute("update t set v=? where k=?", (i, key))

        h, b = per_call(pair, setk, 500, warm=10)
        same_state(pair, "select * from t order by k")
        rec.add(
            result("cypher_set_text_key", size, h, b, "MATCH + SET with a TEXT primary key vs UPDATE, table of N rows")
        )
        for a in pair:
            a.close()
    # schema size: does a write pay for the number of tables?
    for tables in sc["schema_tables"]:
        pair = fresh_pair("sch%d" % tables, 1000)
        pair[0].conn.execute(GRAPH)
        for a in pair:
            with a.txn():
                for t in range(tables):
                    a.conn.execute("create table x%d(id integer primary key, v text, r integer references m(id))" % t)

        def setm(a, i):
            j = i * 7919 % 1000
            if a.kind == "hdb":
                a.conn.cypher("MATCH (m:M {id: $id}) SET m.a = $a", {"id": j, "a": i})
            else:
                a.conn.execute("update m set a=? where id=?", (i, j))

        h, b = per_call(pair, setm, 500, warm=10)
        same_state(pair, "select * from m order by id")
        rec.add(
            result(
                "cypher_set_schema_tables",
                tables,
                h,
                b,
                "MATCH + SET on one table while the file has N other tables (each with a foreign key to it)",
            )
        )
        ids = {"hdb": 100000, "sqlite3": 100000}

        def creat(a, i):
            ids[a.kind] += 1
            if a.kind == "hdb":
                a.conn.cypher("CREATE (:M {id: $id, a: 1, b: 1.0, s: 'x'})", {"id": ids[a.kind]})
            else:
                a.conn.execute("insert into m values (?,1,1.0,'x')", (ids[a.kind],))

        h, b = per_call(pair, creat, 500, warm=10)
        same_state(pair, "select * from m order by id")
        rec.add(
            result(
                "cypher_create_schema_tables",
                tables,
                h,
                b,
                "CREATE of one node per commit while the file has N other tables",
            )
        )
        for a in pair:
            a.close()


def op_relate(rec, sc):
    """CREATE and MERGE of a relationship between two nodes found by key, one per commit and 10k at once (#942)."""
    n = sc["cypher"]
    pair = []
    for k in ("hdb", "sqlite3"):
        a = Arm(k, "rel%d" % n)
        if k == "sqlite3":
            a.conn.execute("pragma foreign_keys=on")
        a.conn.execute("create table person(id integer primary key, name text)")
        a.conn.execute(
            "create table knows(a integer references person(id), b integer references person(id), primary key(a,b))"
        )
        with a.txn():
            a.conn.executemany("insert into person values (?,?)", [(i, "p%d" % i) for i in range(n)])
        pair.append(a)
    match = "MATCH (a:person {id: %s}), (b:person {id: %s}) "
    insert = "insert into knows values (?,?)"
    for verb in ("CREATE", "MERGE"):
        single = match % ("$i", "$j") + verb + " (a)-[:knows]->(b)"
        plain = insert if verb == "CREATE" else insert + " on conflict do nothing"
        # a distance of its own for each statement, so that every pair is new
        gap = 1 if verb == "CREATE" else 2
        done = {"hdb": 0, "sqlite3": 0}

        def one(a, _):
            i = done[a.kind]
            done[a.kind] += 1
            if a.kind == "hdb":
                a.conn.cypher(single, {"i": i % n, "j": (i + gap) % n})
            else:
                a.conn.execute(plain, (i % n, (i + gap) % n))

        h, b = per_call(pair, one, min(1000, n // 2), warm=20)
        same_state(pair, "select a, b from knows order by a, b")
        name = "cypher_%s_rel" % verb.lower()
        rec.add(result(name + "_autocommit", n, h, b, "%s of one relationship per commit vs INSERT" % verb))
        unwind = "UNWIND $rows AS r " + match % ("r.i", "r.j") + verb + " (a)-[:knows]->(b)"
        count = min(10_000, n)
        rows_ = [(i, (i + gap + 2) % n) for i in range(count)]

        def make(k):
            a = next(x for x in pair if x.kind == k)
            a.conn.execute("delete from knows")
            return a

        def many(k, a):
            with a.txn():
                if k == "hdb":
                    a.conn.cypher(unwind, {"rows": [{"i": i, "j": j} for i, j in rows_]})
                else:
                    a.conn.executemany(plain, rows_)

        h, b = bulk(
            make, many, 5, close_state=False, check=rows_of("select a, b from knows order by a, b"), ordered=True
        )
        rec.add(result(name + "_unwind_10k", count, h, b, "UNWIND $rows %s of relationships vs executemany" % verb))
        for a in pair:
            a.conn.execute("delete from knows")
    for a in pair:
        a.close()
    op_linked(rec, sc)


def op_linked(rec, sc):
    """One statement that creates a node and its relationship, to a topic that is there and to a
    new one, one per commit and 10k at once, against the same inserts (#987)."""
    n = sc["cypher"]
    pair = []
    for k in ("hdb", "sqlite3"):
        a = Arm(k, "link%d" % n)
        if k == "sqlite3":
            a.conn.execute("pragma foreign_keys=on")
        a.conn.execute("create table topic(id integer primary key, name text)")
        a.conn.execute("create table memory(id integer primary key, text text)")
        a.conn.execute(
            "create table about(src integer references memory(id), dst integer references topic(id), primary key(src,dst))"
        )
        a.conn.execute("create index about_dst on about(dst)")
        with a.txn():
            a.conn.executemany("insert into topic values (?,?)", [(i, "t%d" % i) for i in range(n)])
        pair.append(a)
    state = (
        "select id, name from topic order by id",
        "select id, text from memory order by id",
        "select src, dst from about order by src, dst",
    )
    shapes = (
        (
            "cypher_create_node_and_rel",
            "MATCH (t:topic {id: %(t)s}) CREATE (:memory {id: %(i)s, text: %(s)s})-[:about]->(t)",
            "a node and its relationship to a node that is there",
            False,
        ),
        (
            "cypher_create_two_nodes_and_rel",
            "CREATE (:memory {id: %(i)s, text: %(s)s})-[:about]->(:topic {id: %(t)s, name: %(s)s})",
            "two new nodes and their relationship",
            True,
        ),
    )
    next_id = {"hdb": n, "sqlite3": n}
    for name, statement, what, new_topic in shapes:
        single = statement % {"t": "$t", "i": "$i", "s": "$s"}

        def write(a, i, t):
            if new_topic:
                a.conn.execute("insert into topic values (?,?)", (t, "x"))
            a.conn.execute("insert into memory values (?,?)", (i, "x"))
            a.conn.execute("insert into about values (?,?)", (i, t))

        def one(a, _):
            next_id[a.kind] += 1
            i = next_id[a.kind]
            t = i if new_topic else i % n
            if a.kind == "hdb":
                a.conn.cypher(single, {"i": i, "t": t, "s": "x"})
            else:
                with a.txn():
                    write(a, i, t)

        h, b = per_call(pair, one, min(1000, n // 2), warm=20)
        for query in state:
            same_state(pair, query)
        rec.add(result(name + "_autocommit", n, h, b, "Cypher CREATE of %s per commit vs INSERTs" % what))
        count = min(10_000, n)
        unwind = "UNWIND $rows AS r " + statement % {"t": "r.t", "i": "r.i", "s": "r.s"}
        # ids of their own, above those of the single calls, deleted before each repetition
        first = 10 * n
        rows_ = [(first + i, first + i if new_topic else i % n) for i in range(count)]

        def reset(a):
            a.conn.execute("delete from about where src >= ?", (first,))
            a.conn.execute("delete from memory where id >= ?", (first,))
            a.conn.execute("delete from topic where id >= ?", (first,))

        def many(a):
            if a.kind == "hdb":
                a.conn.cypher(unwind, {"rows": [{"i": i, "t": t, "s": "x"} for i, t in rows_]})
            else:
                for i, t in rows_:
                    write(a, i, t)

        timed_bulk(
            rec,
            name + "_unwind_10k",
            count,
            pair,
            many,
            lambda k, a: [rows_of(query)(k, a) for query in state],
            "UNWIND $rows CREATE of %s vs INSERTs" % what,
            reset=reset,
        )
    for a in pair:
        a.close()


def op_fts(rec, sc):
    import random

    for n in sc["fts"]:
        rnd = random.Random(3)
        vocab = ["w%d" % i for i in range(5000)]
        weights = [1.0 / (i + 1) for i in range(5000)]
        docs = [(i, " ".join(rnd.choices(vocab, weights, k=40))) for i in range(n)]

        def make(k):
            a = Arm(k, "fts%d" % n)
            a.conn.execute("create table doc(id integer primary key, body text)")
            with a.txn():
                a.conn.executemany("insert into doc values (?,?)", docs)
            return a

        def build(k, a):
            if k == "hdb":
                a.conn.cypher("CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]")
            else:
                a.conn.execute(
                    "create virtual table ft using fts5(body, content='doc', content_rowid='id', tokenize='porter unicode61')"
                )
                a.conn.execute("insert into ft(ft) values('rebuild')")

        def found(k, a):
            if k == "hdb":
                sql = (
                    "CALL db.index.fulltext.queryNodes('ft', 'w7', {limit: 10}) YIELD node, score RETURN node.id, score"
                )
                return scores(a.conn.cypher(sql).data())
            return scores(a.conn.execute("select rowid, rank from ft where ft match 'w7' order by rank limit 10"))

        h, b = bulk(make, build, 3, check=found)
        rec.add(result("fts_build_index", n, h, b, "create the full-text index on N filled rows (40 words each)"))
        arms = [make("hdb"), make("sqlite3")]
        build("hdb", arms[0])
        build("sqlite3", arms[1])

        def q(a, i):
            w = "w%d" % (i * 13 % 300)
            if a.kind == "hdb":
                return a.conn.cypher(
                    "CALL db.index.fulltext.queryNodes('ft', $w, {limit: 10}) YIELD node, score "
                    "RETURN node.id AS id, score ORDER BY score DESC LIMIT 10",
                    w=w,
                ).data()
            else:
                sql = "select rowid, rank from ft where ft match ? order by rank limit 10"
                return a.conn.execute(sql, (w,)).fetchall()

        h, b = per_call(arms, q, 2000)
        same_reads("fts_query_top10", arms, q, ordered=True, key=scores)
        rec.add(
            result("fts_query_top10", n, h, b, "top 10 for one word; baseline FTS5 MATCH ... ORDER BY rank LIMIT 10")
        )
        # inserts with the index on: baseline has the triggers an FTS5 external-content user writes
        arms[1].conn.executescript(
            "create trigger doc_ai after insert on doc begin insert into ft(rowid, body) values (new.id, new.body); end;"
        )
        nxt = {"hdb": n, "sqlite3": n}

        def ins(a, i):
            nxt[a.kind] += 1
            a.conn.execute("insert into doc values (?,?)", (nxt[a.kind], docs[i % n][1]))

        h, b = per_call(arms, ins, 1000, warm=20)
        same_state(arms, "select * from doc order by id")
        same("rows in the full-text index", *(matches(a.kind, a) for a in both(arms)), ordered=True)
        rec.add(
            result("fts_insert_autocommit_indexed", n, h, b, "INSERT of one 40-word row per commit with the index kept")
        )
        for a in arms:
            a.close()


def op_vec(rec, sc):
    import numpy as np
    import sqlite_vec

    dim = sc["dim"]
    for n in sc["vec"]:
        some = embeddings(5, dim)
        vecs = some(n)
        blobs = [v.tobytes() for v in vecs]
        qs = list(some(200))

        def open_arm(k):
            a = Arm(k, "vec%d" % n)
            if k == "sqlite3":
                a.conn.enable_load_extension(True)
                sqlite_vec.load(a.conn)
            return a

        # load rows and build the index
        def make(k):
            a = open_arm(k)
            if k == "hdb":
                a.conn.execute("create table v(id integer primary key, embedding blob)")
                with a.txn():
                    a.conn.executemany("insert into v values (?,?)", list(zip(range(n), blobs)))
            else:
                a.conn.execute("create table v(id integer primary key, embedding blob)")
                with a.txn():
                    a.conn.executemany("insert into v values (?,?)", list(zip(range(n), blobs)))
            return a

        def build(k, a):
            if k == "hdb":
                a.conn.cypher(
                    "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:v) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: %d, `vector.similarity_function`: 'cosine'}}"
                    % dim
                )
            else:
                a.conn.execute("create virtual table vi using vec0(embedding float[%d] distance_metric=cosine)" % dim)
                a.conn.execute("insert into vi(rowid, embedding) select id, embedding from v")

        def indexed(k, a):
            if k == "hdb":
                sql = "select count(*) from humemdb_vector_search('ve', ?, ?)"
                return a.conn.execute(sql, (qs[0].tobytes(), 1_000_000)).fetchall()
            return a.conn.execute("select count(*) from vi").fetchall()

        nearest = {}

        def built(k, a):
            nearest[k] = [ids(q(a, i)) for i in range(100)]
            return indexed(k, a)

        def q(a, i):
            v = qs[i % 200]
            if a.kind == "hdb":
                return a.conn.cypher(
                    "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score RETURN node.id AS id, score",
                    v=v.tolist(),
                ).data()
            else:
                return a.conn.execute(
                    "select rowid, distance from vi where embedding match ? and k=10", (v.tobytes(),)
                ).fetchall()

        h, b = bulk(make, build, 2 if n >= 100_000 else 3, check=built)
        found("vector_build_index", nearest["hdb"], nearest["sqlite3"])
        rec.add(
            result(
                "vector_build_index",
                n,
                h,
                b,
                "index on N filled %d-d vectors, cosine; baseline sqlite-vec vec0 filled from the table" % dim,
            )
        )
        arms = [make("hdb"), make("sqlite3")]
        build("hdb", arms[0])
        build("sqlite3", arms[1])

        nm = []
        unit = vecs / np.linalg.norm(vecs, axis=1, keepdims=True)
        for i in range(30):
            t = time.perf_counter()
            sc_ = unit @ qs[i % 200]
            np.argpartition(-sc_, 10)[:10]
            nm.append(time.perf_counter() - t)
        h, b = per_call(arms, q, 300 if n >= 100_000 else 1000, warm=10)
        hit = recall("vector_search_top10", arms, q)
        rec.add(
            result(
                "vector_search_top10",
                n,
                h,
                b,
                "top 10 by cosine; HumemDB queryNodes (query as a list, recall %.3f) vs sqlite-vec vec0 knn" % hit,
                numpy_matmul_median_s=statistics.median(nm),
            )
        )

        def q2(a, i):
            v = qs[i % 200]
            if a.kind == "hdb":
                return a.conn.cypher(
                    "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score RETURN node.id AS id, score", v=v
                ).data()
            else:
                return a.conn.execute(
                    "select rowid, distance from vi where embedding match ? and k=10", (v.tobytes(),)
                ).fetchall()

        h, b = per_call(arms, q2, 300 if n >= 100_000 else 1000, warm=10)
        hit = recall("vector_search_top10_numpy_query", arms, q2)
        note = "as above, query passed as a float32 numpy array (recall %.3f)" % hit
        rec.add(result("vector_search_top10_numpy_query", n, h, b, note))

        def scan(a, i):
            v = qs[i % 200].tobytes()
            if a.kind == "hdb":
                sql = "select id from v where embedding is not null order by vector_distance(embedding, ?, 'cosine') limit 10"
            else:
                sql = "select id from v where embedding is not null order by vec_distance_cosine(embedding, ?) limit 10"
            return a.conn.execute(sql, (v,)).fetchall()

        h, b = per_call(arms, scan, 40 if n >= 100_000 else 200, warm=3)
        hit = recall("vector_sql_scan_top10", arms, scan, calls=20)
        rec.add(
            result(
                "vector_sql_scan_top10",
                n,
                h,
                b,
                "SELECT ... ORDER BY distance function LIMIT 10 over the base table (vector_distance vs vec_distance_cosine), recall %.3f"
                % hit,
            )
        )
        nxt = {"hdb": n, "sqlite3": n}

        def ins(a, i):
            nxt[a.kind] += 1
            if a.kind == "hdb":
                a.conn.execute("insert into v values (?,?)", (nxt[a.kind], blobs[i % n]))
            else:
                with a.txn():
                    a.conn.execute("insert into v values (?,?)", (nxt[a.kind], blobs[i % n]))
                    a.conn.execute("insert into vi(rowid, embedding) values (?,?)", (nxt[a.kind], blobs[i % n]))

        h, b = per_call(arms, ins, 300, warm=5)
        same_state(arms, "select id, embedding from v order by id")
        same("rows in the vector index", *(indexed(a.kind, a) for a in both(arms)))
        rec.add(
            result("vector_insert_autocommit_indexed", n, h, b, "INSERT of one vector per commit with the index kept")
        )
        for a in arms:
            a.close()


def op_conc(rec, sc):
    n = sc["conc"]
    arms = fresh_pair("conc", n)
    secs = sc["conc_secs"]
    for readers in (4, 8):
        for with_writer in (False, True):
            res = {}
            for a in arms:
                a.close()
                stop = threading.Event()
                counts = {"r": 0, "w": 0}
                lat = []
                conns = [a.open() for _ in range(readers)] if a.kind == "sqlite3" else None
                shared = a.open() if a.kind == "hdb" else None
                if a.kind == "hdb":
                    conns = [shared] * readers
                wconn = shared if a.kind == "hdb" else a.open()

                errors = []
                seen = []

                def reader(c, seed):
                    i = seed
                    try:
                        while not stop.is_set():
                            t = time.perf_counter()
                            j = i * 7919 % n
                            row = c.execute("select a, b, s from m where id=?", (j,)).fetchone()
                            lat.append(time.perf_counter() - t)
                            if not i % 100:
                                seen.append((j, row))
                            i += 1
                            counts["r"] += 1
                    except Exception as e:
                        errors.append("reader: %r" % e)
                        stop.set()

                def writer(c):
                    i = n + 1
                    try:
                        while not stop.is_set():
                            c.execute("insert into m values (?,?,?,?)", (i, 1, 1.0, "w"))
                            i += 1
                            counts["w"] += 1
                    except Exception as e:
                        errors.append("writer: %r" % e)
                        stop.set()

                ts = [threading.Thread(target=reader, args=(conns[j], j * 1000)) for j in range(readers)]
                if with_writer:
                    ts.append(threading.Thread(target=writer, args=(wconn,)))
                for t in ts:
                    t.start()
                time.sleep(secs)
                stop.set()
                for t in ts:
                    t.join()
                errors += ["reader: row %d is %r" % (j, row) for j, row in seen if row != (j % 97, j * 0.5, "t%d" % j)][
                    :3
                ]
                res[a.kind] = (counts, lat)
                if a.kind == "sqlite3":
                    for c in conns:
                        c.close()
                    wconn.close()
                else:
                    shared.close()
                a.conn = a.open()
                added = a.conn.execute("select count(*) from m where id > ?", (n,)).fetchone()[0]
                if not errors and added != counts["w"]:
                    sys.exit(
                        "concurrency, %s: the writer wrote %d rows, the file holds %d" % (a.kind, counts["w"], added)
                    )
                # drop the rows the writer added so the next case starts alike
                a.conn.execute("delete from m where id > ?", (n,))
                if errors:
                    # a failed worker means a partial window: no row for this case
                    raise RuntimeError(
                        "concurrency worker failed (%s, %d readers): %s" % (a.kind, readers, "; ".join(errors))
                    )
            for k in ("hdb", "sqlite3"):
                pass
            same_state(arms, "select count(*), sum(b) from m")
            same_reads(
                "concurrent point read",
                arms,
                lambda a, i: a.conn.execute("select a, b, s from m where id=?", (i * 7919 % n,)).fetchone(),
            )
            hc, hl = res["hdb"]
            bc, bl = res["sqlite3"]
            # throughput as seconds per read (median ratio of latency) and per-second counts in extra
            rec.add(
                result(
                    "concurrent_%dreaders%s" % (readers, "_1writer" if with_writer else ""),
                    n,
                    hl,
                    bl,
                    "%d reader threads, point reads, %.0f s%s; latency per read; the counts are reads and writes per second"
                    % (readers, secs, ", plus one thread inserting in autocommit" if with_writer else ""),
                    throughput={
                        "hdb": {"reads_s": hc["r"] / secs, "writes_s": hc["w"] / secs},
                        "sqlite3": {"reads_s": bc["r"] / secs, "writes_s": bc["w"] / secs},
                    },
                )
            )
    for a in arms:
        a.close()


# ---------------------------------------------------------------- the actions of #945 that the ones above leave out


def pair_of(name, setup):
    """The two arms of one case, the same statements run on each."""
    arms = [Arm(k, name) for k in ("hdb", "sqlite3")]
    for a in arms:
        with a.txn():
            setup(a)
    return arms


def one_of(arms):
    return lambda k: next(x for x in arms if x.kind == k)


def timed_bulk(rec, op, size, arms, run, query, note, reset=None, reps=5, **extra):
    """One transaction of many writes on each arm; reset(arm) undoes the repetition before, outside the clock."""

    def make(k):
        a = one_of(arms)(k)
        if reset:
            with a.txn():
                reset(a)
        return a

    def timed(k, a):
        with a.txn():
            run(a)

    check = query if callable(query) else rows_of(query)
    h, b = bulk(make, timed, reps, close_state=False, check=check)
    rec.add(result(op, size, h, b, note, **extra))


def timed_calls(rec, op, size, arms, fn, calls, note, state=None, ordered=False, key=None, warm=20, near=None, **extra):
    """One call at a time; a read (no state query) is checked by its answers, or by found() with `near`, which says what row is allowed, a write by the rows it left."""
    h, b = per_call(arms, fn, calls, warm=warm)
    if state:
        same_state(arms, *state)
    elif near:
        note += ", recall %.3f" % recall(op, arms, fn, allowed=near)
    else:
        same_reads(op, arms, fn, ordered=ordered, key=key)
    rec.add(result(op, size, h, b, note, **extra))


def counter():
    n = {"hdb": 0, "sqlite3": 0}

    def next_of(a):
        n[a.kind] += 1
        return n[a.kind]

    return next_of


ALL_M = "select * from m order by id"


def op_table(rec, sc):
    n, calls = sc["n"], sc["calls"]
    arms = pair_of(
        "tbl", lambda a: (a.conn.execute(SCHEMA), a.conn.executemany("insert into m values (?,?,?,?)", rows(n)))
    )
    nxt = counter()

    def delete(a, i):
        a.conn.execute("delete from m where id=?", (nxt(a) - 1,))

    calls = min(calls, n - 20)
    timed_calls(rec, "delete_autocommit", n, arms, delete, calls, "one DELETE by key per commit", state=[ALL_M])
    for a in arms:
        a.close()


def op_document(rec, sc):
    import json as js

    n, calls, batch = sc["n"], sc["calls"], sc["batch"]
    users = n // 20

    def doc(i):
        return js.dumps({"user": "u%d" % (i % users), "kind": "view" if i % 3 else "click", "n": i})

    def setup(a):
        a.conn.execute("create table event(id integer primary key, doc text not null check (json_valid(doc)))")
        a.conn.execute("create index event_user on event(json_extract(doc, '$.user'))")
        a.conn.executemany("insert into event values (?,?)", [(i, doc(i)) for i in range(n)])

    arms = pair_of("doc", setup)
    state = ["select * from event order by id"]

    def filt(a, i):
        sql = "select id, doc from event where json_extract(doc, '$.user') = ?"
        return a.conn.execute(sql, ("u%d" % (i * 7919 % users),)).fetchall()

    timed_calls(rec, "doc_filter_indexed", n, arms, filt, calls, "filter on an indexed JSON field, about 20 documents")

    def change(a, i):
        a.conn.execute("update event set doc = json_set(doc, '$.kind', ?) where id=?", ("k%d" % i, i * 7919 % n))

    timed_calls(rec, "doc_update_field_autocommit", n, arms, change, calls, "change one field per commit", state=state)
    nxt = counter()

    def insert(a, i):
        j = n + nxt(a)
        a.conn.execute("insert into event values (?,?)", (j, doc(j)))

    timed_calls(rec, "doc_insert_autocommit", n, arms, insert, calls, "one document per commit", state=state)
    more = [(10_000_000 + i, doc(i)) for i in range(batch)]
    timed_bulk(
        rec,
        "doc_insert_bulk",
        batch,
        arms,
        lambda a: a.conn.executemany("insert into event values (?,?)", more),
        state[0],
        "many documents in one transaction",
        reset=lambda a: a.conn.execute("delete from event where id >= 10000000"),
    )
    # another value in every repetition: SQLite does not rewrite a row that does not change
    changes = [[("b%d" % r, i * 7919 % n) for i in range(batch)] for r in range(5)]
    done = counter()
    timed_bulk(
        rec,
        "doc_update_field_bulk",
        batch,
        arms,
        lambda a: a.conn.executemany(
            "update event set doc = json_set(doc, '$.kind', ?) where id=?", changes[done(a) - 1]
        ),
        state[0],
        "one field of many documents in one transaction",
    )
    for a in arms:
        a.close()


KNOWS = "create table knows(src integer not null references person(id), dst integer not null references person(id), since integer, primary key(src, dst))"


def graph_pair(name, people):
    """People and about five relationships each; the plain side gets the indexes that HumemDB made."""

    def setup(a):
        a.conn.execute("create table person(id integer primary key, name text)")
        a.conn.execute(KNOWS)
        a.conn.executemany("insert into person values (?,?)", [(i, "p%d" % i) for i in range(people)])
        a.conn.executemany(
            "insert into knows values (?,?,1)", [(i, (i + d) % people) for i in range(people) for d in (1, 2, 3, 5, 8)]
        )

    arms = pair_of(name, setup)
    hdb, base = arms
    hdb.conn.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person) EDGE TABLES (knows SOURCE KEY (src) "
        "REFERENCES person DESTINATION KEY (dst) REFERENCES person LABEL KNOWS)"
    )
    made = "select sql from sqlite_master where type in ('index','trigger') and tbl_name in ('person','knows') and sql is not null"
    for (sql,) in hdb.conn.execute(made).fetchall():
        base.conn.execute(sql)
    base.conn.execute("pragma foreign_keys=on")  # HumemDB checks them; stdlib sqlite3 does not by default
    return arms


def op_graph(rec, sc):
    people, batch = sc["n"] // 10, sc["batch"]
    calls = min(sc["calls"], people // 2 - 40)
    state = ["select * from knows order by src, dst", "select * from person order by id"]
    arms = graph_pair("rel", people)

    def far(j, step):
        """The ends of a relationship `step` apart: the loaded ones are 1, 2, 3, 5, and 8 apart."""
        return j % people, (j % people + step) % people

    def add_rel(op, query, sql, pair, args):
        nxt = counter()

        def fn(a, i):
            x, y = pair(nxt(a))
            if a.kind == "hdb":
                a.conn.cypher("MATCH (a:Person {id: $a}), (b:Person {id: $b}) " + query, args(x, y, i))
            else:
                a.conn.execute(sql, tuple(args(x, y, i).values()))

        timed_calls(rec, op, people, arms, fn, calls, "one relationship per commit vs INSERT", state=state)

    create, insert = "CREATE (a)-[:KNOWS {since: $s}]->(b)", "insert into knows values (?,?,?)"
    # MERGE without SET: a SET on a relationship needs a key of one column, which this table does not have
    merge, keep = "MERGE (a)-[:KNOWS]->(b)", "insert into knows(src, dst) values (?,?) on conflict(src, dst) do nothing"

    def with_since(x, y, i):
        return {"a": x, "b": y, "s": i}

    def ends(x, y, i):
        return {"a": x, "b": y}

    add_rel("cypher_create_rel_autocommit", create, insert, lambda j: far(j, 20), with_since)
    add_rel("cypher_merge_rel_new_autocommit", merge, keep, lambda j: far(j, 30), ends)
    add_rel("cypher_merge_rel_existing_autocommit", merge, keep, lambda j: far(j, 1), ends)
    size = min(batch, people)
    for name, clause, step, sql in (
        ("cypher_unwind_create_rel", "CREATE (a)-[:KNOWS {since: 2}]->(b)", 40, "insert into knows values (?,?,2)"),
        ("cypher_unwind_merge_rel", merge, 50, keep),
    ):
        new = [{"a": x, "b": y} for x, y in (far(j, step) for j in range(size))]
        query = "UNWIND $rows AS r MATCH (a:Person {id: r.a}), (b:Person {id: r.b}) " + clause

        def run(a, new=new, query=query, sql=sql, tuples=[(p["a"], p["b"]) for p in new]):
            if a.kind == "hdb":
                a.conn.cypher(query, {"rows": new})
            else:
                a.conn.executemany(sql, tuples)

        def reset(a, step=step):
            a.conn.execute("delete from knows where (dst - src + ?) % ? = ?", (people, people, step % people))

        timed_bulk(rec, name, size, arms, run, state[0], "many relationships in one statement vs executemany", reset)
    for a in arms:
        a.close()

    unlink = ("delete from knows where src=?", "delete from knows where dst=?", "delete from person where id=?")
    arms = graph_pair("det", people)
    nxt = counter()

    def detach(a, i):
        j = 9 * (nxt(a) - 1)
        if a.kind == "hdb":
            a.conn.cypher("MATCH (p:Person {id: $id}) DETACH DELETE p", {"id": j})
        else:
            with a.txn():
                for sql in unlink:
                    a.conn.execute(sql, (j,))

    note = "a node and its 10 relationships per commit vs three DELETEs"
    alone = min(calls, people // 9 - 5)
    timed_calls(rec, "cypher_detach_delete_autocommit", people, arms, detach, alone, note, state=state, warm=5)
    for a in arms:
        a.close()
    arms = graph_pair("detb", people)
    size = min(batch, people // 2)
    gone = [{"id": i} for i in range(size)]
    gone_ids = [(i,) for i in range(size)]

    def refill(a):
        a.conn.executemany("insert or ignore into person values (?,?)", [(i, "p%d" % i) for i in range(size)])
        near = [(i, (i + d) % people) for i in range(size) for d in (1, 2, 3, 5, 8)]
        near += [((i - d) % people, i) for i in range(size) for d in (1, 2, 3, 5, 8)]
        a.conn.executemany("insert or ignore into knows values (?,?,1)", near)

    def detach_many(a):
        if a.kind == "hdb":
            a.conn.cypher("UNWIND $rows AS r MATCH (p:Person {id: r.id}) DETACH DELETE p", {"rows": gone})
        else:
            for sql in unlink:
                a.conn.executemany(sql, gone_ids)

    note = "many nodes and their relationships in one statement vs executemany"

    def left(k, a):
        return [row for q in state for row in a.conn.execute(q).fetchall()]

    timed_bulk(rec, "cypher_unwind_detach_delete", size, arms, detach_many, left, note, reset=refill)
    for a in arms:
        a.close()


def op_vector(rec, sc):
    """The plain side is hand-written SQL on the SQLite inside HumemDB, the one place that has `vector_distance`, on a table without a vector index."""

    n, dim, batch = sc["vec_n"], sc["dim"], min(sc["batch"], 2000)
    some = embeddings(9, dim)
    blobs = [v.tobytes() for v in some(n)]
    qs = list(some(200))
    hdb = Arm("hdb", "vecf")
    base = Arm("hdb", "vecf-plain")
    base.kind = "sqlite3"
    arms = [hdb, base]
    for a in arms:
        with a.txn():
            a.conn.execute("create table v(id integer primary key, grp integer, embedding blob)")
            a.conn.execute("create index v_grp on v(grp)")
            a.conn.executemany("insert into v values (?,?,?)", [(i, i % 10, b) for i, b in enumerate(blobs)])
    hdb.conn.cypher(
        "CREATE VECTOR INDEX vf IF NOT EXISTS FOR (n:v) ON n.embedding OPTIONS {indexConfig: "
        "{`vector.dimensions`: %d, `vector.similarity_function`: 'cosine'}}" % dim
    )

    def filtered(a, i):
        v, g = qs[i % 200], i % 10
        if a.kind == "hdb":
            return a.conn.cypher(
                "MATCH (n:v) SEARCH n IN (VECTOR INDEX vf FOR $v WHERE n.grp = $g LIMIT 10) SCORE AS s "
                "RETURN n.id AS id, s ORDER BY s DESC",
                v=v,
                g=g,
            ).data()
        sql = "select id from v where grp=? order by vector_distance(embedding, ?, 'cosine') limit 10"
        return a.conn.execute(sql, (g, v.tobytes())).fetchall()

    note = "nearest 10 of the rows of one group (a tenth), vs ORDER BY vector_distance on the bundled SQLite"
    op = "vector_search_top10_filtered"
    timed_calls(rec, op, n, arms, filtered, 200, note, warm=5, near=lambda i, x: x % 10 == i % 10, plain="bundled")
    more = [(10_000_000 + i, i % 10, blobs[i % n]) for i in range(batch)]
    note = "many vectors in one transaction with the index kept, vs the same table without an index"
    timed_bulk(
        rec,
        "vector_insert_bulk_indexed",
        batch,
        arms,
        lambda a: a.conn.executemany("insert into v values (?,?,?)", more),
        rows_of("select id, grp, embedding from v order by id"),
        note,
        reset=lambda a: a.conn.execute("delete from v where id >= 10000000"),
        reps=3,
        plain="bundled",
    )
    for a in arms:
        a.close()


def words(n, length=40):
    import random

    rnd = random.Random(3)
    vocab = ["w%d" % i for i in range(5000)]
    weights = [1.0 / (i + 1) for i in range(5000)]
    return [" ".join(rnd.choices(vocab, weights, k=length)) for _ in range(n)]


FTS = (
    "create virtual table ft using fts5(body, content='doc', content_rowid='id', tokenize='porter unicode61')",
    "create trigger doc_ai after insert on doc begin insert into ft(rowid, body) values (new.id, new.body); end",
    "create trigger doc_ad after delete on doc begin insert into ft(ft, rowid, body) values ('delete', old.id, old.body); end",
    "create trigger doc_au after update of id, body on doc begin insert into ft(ft, rowid, body) "
    "values ('delete', old.id, old.body); insert into ft(rowid, body) values (new.id, new.body); end",
)


def text_pair(name, docs):
    def setup(a):
        a.conn.execute("create table doc(id integer primary key, body text)")
        a.conn.executemany("insert into doc values (?,?)", list(enumerate(docs)))

    arms = pair_of(name, setup)
    arms[0].conn.cypher("CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]")
    for sql in FTS:
        arms[1].conn.execute(sql)
    arms[1].conn.execute("insert into ft(ft) values ('rebuild')")
    return arms


def op_text(rec, sc):
    n, batch = sc["n"], sc["batch"]
    docs = words(n)
    arms = text_pair("txt", docs)

    def search(text_of):
        def fn(a, i):
            body = docs[i * 7919 % n].split()
            text = text_of(body[10:12])
            if a.kind == "hdb":
                return a.conn.cypher(
                    "CALL db.index.fulltext.queryNodes('ft', $w, {limit: 10}) YIELD node, score "
                    "RETURN node.id AS id, score ORDER BY score DESC LIMIT 10",
                    w=text,
                ).data()
            return a.conn.execute(
                "select rowid, rank from ft where ft match ? order by rank limit 10", (text,)
            ).fetchall()

        return fn

    for op, text_of in (("fts_query_two_words", " ".join), ("fts_query_phrase", lambda w: '"%s"' % " ".join(w))):
        note = "top 10; baseline FTS5 MATCH ... ORDER BY rank LIMIT 10"
        timed_calls(rec, op, n, arms, search(text_of), sc["calls"] // 4, note, ordered=True, key=scores)
    more = [(10_000_000 + i, docs[i % n]) for i in range(batch)]
    timed_bulk(
        rec,
        "fts_insert_bulk_indexed",
        batch,
        arms,
        lambda a: a.conn.executemany("insert into doc values (?,?)", more),
        matches,
        "many 40-word rows in one transaction with the index kept",
        reset=lambda a: a.conn.execute("delete from doc where id >= 10000000"),
    )
    for a in arms:
        a.close()


KV = "create table kv(ns text not null, k text not null, v blob not null, primary key (ns, k)) without rowid"
PUT = "insert into kv values (?,?,?) on conflict (ns, k) do update set v = excluded.v"


def op_kv(rec, sc):
    n, calls, batch = sc["n"], sc["calls"], sc["batch"]

    def key(i):
        return "user:%04d:%03d" % (i // 100, i % 100)

    arms = pair_of(
        "kv", lambda a: (a.conn.execute(KV), a.conn.executemany(PUT, [("app", key(i), b"v%d" % i) for i in range(n)]))
    )
    state = ["select * from kv order by ns, k"]

    def get(a, i):
        return a.conn.execute("select v from kv where ns=? and k=?", ("app", key(i * 7919 % n))).fetchone()

    timed_calls(rec, "kv_get", n, arms, get, calls, "one value by key")

    def scan(a, i):
        p = "user:%04d:" % (i * 13 % (n // 100))
        sql = "select k, v from kv where ns=? and k >= ? and k < ? order by k"
        return a.conn.execute(sql, ("app", p, p[:-1] + ";")).fetchall()

    timed_calls(rec, "kv_scan_prefix", n, arms, scan, calls, "the 100 keys of one prefix, as a range", ordered=True)

    def put(a, i):
        # every second put replaces a value, the others add a key
        a.conn.execute(PUT, ("app", key(i * 7919 % n if i % 2 else n + i), b"new%d" % i))

    timed_calls(rec, "kv_put_autocommit", n, arms, put, calls, "one upsert per commit", state=state)
    more = [("bulk", key(i), b"v%d" % i) for i in range(batch)]
    timed_bulk(
        rec,
        "kv_put_bulk",
        batch,
        arms,
        lambda a: a.conn.executemany(PUT, more),
        state[0],
        "many upserts in one transaction",
        reset=lambda a: a.conn.execute("delete from kv where ns='bulk'"),
    )
    for a in arms:
        a.close()


POINT = "create table point(series text not null, ts integer not null, value real not null, primary key (series, ts)) without rowid"
T0 = 1767225600


def op_timeseries(rec, sc):
    n, calls, batch = sc["n"], sc["calls"], sc["batch"]
    names = ["s%d" % i for i in range(10)]
    per = n // len(names)  # a point every 60 seconds in each series

    def setup(a):
        a.conn.execute(POINT)
        a.conn.executemany(
            "insert into point values (?,?,?)", [(s, T0 + 60 * i, float(i % 10)) for s in names for i in range(per)]
        )

    arms = pair_of("ts", setup)
    state = ["select * from point order by series, ts"]

    def window(a, i):
        start = T0 + 60 * (i * 7919 % (per - 60))
        sql = "select ts, value from point where series=? and ts >= ? and ts < ? order by ts"
        return a.conn.execute(sql, (names[i % 10], start, start + 3600)).fetchall()

    timed_calls(rec, "ts_window", n, arms, window, calls, "one hour of one series, 60 points", ordered=True)

    def hourly(a, i):
        start = T0 + 3600 * (i % max(1, per // 60 - 24))
        sql = (
            "select ts / 3600 * 3600 as hour, avg(value), count(*) from point "
            "where series=? and ts >= ? and ts < ? group by hour order by hour"
        )
        return a.conn.execute(sql, (names[i % 10], start, start + 86400)).fetchall()

    timed_calls(rec, "ts_average_per_hour", n, arms, hourly, calls // 4, "one day of one series", ordered=True)
    nxt = counter()

    def append(a, i):
        a.conn.execute("insert into point values (?,?,?)", ("s0", T0 + 60 * (per + nxt(a)), 1.0))

    timed_calls(rec, "ts_append_autocommit", n, arms, append, calls, "one point per commit", state=state)
    more = [("bulk", T0 + 60 * i, float(i % 10)) for i in range(batch)]
    timed_bulk(
        rec,
        "ts_append_bulk",
        batch,
        arms,
        lambda a: a.conn.executemany("insert into point values (?,?,?)", more),
        state[0],
        "many points in one transaction",
        reset=lambda a: a.conn.execute("delete from point where series='bulk'"),
    )
    for a in arms:
        a.close()


def op_import(rec, sc):
    """import_file against reading the file with the csv or json module and executemany, one transaction."""
    import array
    import csv
    import json as js

    n, vn, dim = sc["n"], sc["vec_n"], sc["dim"]

    def write_csv(name, header, data):
        path = os.path.join(DATA, name)
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(data)
        return path

    def write_jsonl(name, data):
        path = os.path.join(DATA, name)
        with open(path, "w") as f:
            f.writelines(js.dumps(d) + "\n" for d in data)
        return path

    def csv_rows(path):
        with open(path, newline="") as f:
            r = csv.reader(f)
            next(r)
            yield from r  # the column types of the table convert the text, as import_file does

    def lines(path):
        with open(path) as f:
            for line in f:
                yield line.rstrip("\n")

    people = write_csv("people.csv", ["id", "name", "score"], [(i, "p%d" % i, i * 0.5) for i in range(n)])
    events = write_jsonl("events.jsonl", [{"user": "u%d" % (i % 100), "n": i} for i in range(n)])
    links = write_csv("links.csv", ["src", "dst", "since"], [(i, (i + 1) % n, i) for i in range(n)])
    kvs = write_csv("kv.csv", ["ns", "k", "v"], [("app", "k%08d" % i, "v%d" % i) for i in range(n)])
    points = write_csv("points.csv", ["series", "ts", "value"], [("s", T0 + i, float(i % 10)) for i in range(n)])
    notes = write_jsonl("notes.jsonl", [{"id": i, "body": b} for i, b in enumerate(words(n))])
    vectors = write_jsonl(
        "vectors.jsonl",
        [{"id": i, "embedding": [((i * 31 + d * 17) % 101) / 101 for d in range(dim)]} for i in range(vn)],
    )

    def nodes(a):
        a.conn.execute("create table person(id integer primary key, name text, score real)")
        a.conn.executemany("insert into person values (?,?,?)", csv_rows(people))

    def case(op, size, call, into, data, state, before=None, before_base=None, note=""):
        """before: what each side holds when the file is read, untimed (before_base: the plain side's, if it differs).
        The plain side creates, inside its time, the tables and indexes that the import made."""
        made = "select sql from sqlite_master where sql is not null and name not glob 'sqlite_*' "
        made += "and (name not glob 'humemdb_*' or name glob 'humemdb_traversal_*') order by type != 'table'"
        probe = Arm("hdb", op)
        if before:
            before(probe)
        had = probe.conn.execute(made).fetchall()
        call(probe)
        schema = [r[0] for r in probe.conn.execute(made).fetchall() if r not in had]
        probe.close()

        def make(k):
            a = Arm(k, op)
            if k == "sqlite3":
                a.conn.execute("pragma foreign_keys=on")
            setup = before if k == "hdb" or not before_base else before_base
            if setup:
                with a.txn():
                    setup(a)
            return a

        def run(k, a):
            if k == "hdb":
                call(a)
            else:
                with a.txn():
                    for sql in schema:
                        a.conn.execute(sql)
                    a.conn.executemany(into, data())

        h, b = bulk(make, run, 3, check=state if callable(state) else rows_of(state))
        rec.add(result(op, size, h, b, note or "import_file vs the csv or json module and executemany"))

    case(
        "import_table",
        n,
        lambda a: a.conn.import_file(people, table="person", key="id"),
        "insert into person values (?,?,?)",
        lambda: csv_rows(people),
        "select * from person order by id",
    )
    case(
        "import_documents",
        n,
        lambda a: a.conn.import_file(events, documents="event"),
        "insert into event(doc) values (?)",
        lambda: ((x,) for x in lines(events)),
        """select id, json_extract(doc, '$.user'), json_extract(doc, '$.n') from event order by id""",
    )
    case(
        "import_node",
        n,
        lambda a: a.conn.import_file(people, node="person", key="id"),
        "insert into person values (?,?,?)",
        lambda: csv_rows(people),
        "select * from person order by id",
    )
    case(
        "import_relationship",
        n,
        lambda a: a.conn.import_file(
            links, relationship="knows", source="person", target="person", source_key="src", target_key="dst"
        ),
        "insert into knows(src, dst, since) values (?,?,?)",
        lambda: csv_rows(links),
        "select src, dst, since from knows order by src",
        before=nodes,
    )
    for op, size, table, ddl, path, into, data, state in (
        (
            "import_kv",
            n,
            "kv",
            # a text value: import_file reads a BLOB column as a column of vectors
            KV.replace("v blob", "v text"),
            kvs,
            "insert into kv values (?,?,?)",
            lambda: csv_rows(kvs),
            "select * from kv order by ns, k",
        ),
        (
            "import_timeseries",
            n,
            "point",
            POINT,
            points,
            "insert into point values (?,?,?)",
            lambda: csv_rows(points),
            "select * from point order by series, ts",
        ),
    ):
        case(
            op,
            size,
            lambda a, path=path, table=table: a.conn.import_file(path, table=table),
            into,
            data,
            state,
            before=lambda a, ddl=ddl: a.conn.execute(ddl),
        )

    def note_table(a):
        a.conn.execute("create table doc(id integer primary key, body text)")

    def note_indexed(a):
        note_table(a)
        a.conn.cypher("CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]")

    def note_plain(a):
        note_table(a)
        for sql in FTS:
            a.conn.execute(sql)

    case(
        "import_text_indexed",
        n,
        lambda a: a.conn.import_file(notes, table="doc"),
        "insert into doc values (?,?)",
        lambda: ((d["id"], d["body"]) for d in map(js.loads, lines(notes))),
        matches,
        before=note_indexed,
        before_base=note_plain,
        note="into a table with a full-text index, vs executemany with the FTS5 table and triggers",
    )

    # vectors into an indexed column, against the same table without an index
    def vec_table(a):
        a.conn.execute("create table v(id integer primary key, embedding blob)")

    def vec_indexed(a):
        vec_table(a)
        a.conn.execute(
            "CREATE VECTOR INDEX IF NOT EXISTS v_embedding ON v(embedding) WITH (metric = 'cosine', dimensions = %d)"
            % dim
        )

    def make(k):
        a = Arm("hdb", "imvec" + k)
        if k == "hdb":
            vec_indexed(a)
        else:
            vec_table(a)
        return a

    def run(k, a):
        if k == "hdb":
            a.conn.import_file(vectors, table="v")
        else:
            with a.txn():
                a.conn.executemany(
                    "insert into v values (?,?)",
                    ((d["id"], array.array("f", d["embedding"]).tobytes()) for d in map(js.loads, lines(vectors))),
                )

    check = rows_of("select id, embedding from v order by id")
    h, b = bulk(make, run, 3, check=check)
    note = "into a table with a vector index, vs json + executemany into the same table without an index"
    rec.add(result("import_vector_indexed", vn, h, b, note, plain="bundled"))


def defaults(rec):
    out = {}
    a = Arm("hdb", "defaults")
    a.conn.execute(SCHEMA)
    a.conn.execute("insert into m values (1,1,1.0,'x')")
    for p in (
        "journal_mode",
        "synchronous",
        "cache_size",
        "mmap_size",
        "busy_timeout",
        "wal_autocheckpoint",
        "journal_size_limit",
        "page_size",
        "temp_store",
        "foreign_keys",
        "locking_mode",
        "auto_vacuum",
        "recursive_triggers",
        "secure_delete",
        "threads",
        "cache_spill",
        "read_uncommitted",
    ):
        try:
            out[p] = a.conn.execute("pragma " + p).fetchone()[0]
        except Exception as e:
            out[p] = "error: %s" % e
    out["sqlite_version"] = humemdb.sqlite_version
    out["humemdb_checksums"] = a.conn.checksums
    out["compile_options"] = [r[0] for r in a.conn.execute("pragma compile_options").fetchall()]
    a.close()
    b = sqlite3.connect(os.path.join(DATA, "defaults-plain.db"))
    out["sqlite3_default"] = {
        p: b.execute("pragma " + p).fetchone()[0]
        for p in (
            "journal_mode",
            "synchronous",
            "cache_size",
            "mmap_size",
            "busy_timeout",
            "wal_autocheckpoint",
            "page_size",
            "temp_store",
            "foreign_keys",
        )
    }
    out["sqlite3_version"] = sqlite3.sqlite_version
    b.close()
    return out


SCALES = {
    "smoke": dict(
        open=[1000],
        autocommit=100,
        autocommit_strict=20,
        insert=[1000],
        bulkmod=[1000],
        read=[1000],
        ddl=[1000],
        cypher=1000,
        textkey=[500],
        schema_tables=[5],
        graph=[200],
        fts=[500],
        vec=[200],
        dim=32,
        conc=1000,
        conc_secs=1,
        n=1000,
        calls=200,
        batch=500,
        vec_n=500,
    ),
    "full": dict(
        open=[100_000, 1_000_000],
        autocommit=2000,
        autocommit_strict=200,
        insert=[1000, 100_000, 1_000_000],
        bulkmod=[100_000, 1_000_000],
        read=[1000, 100_000, 1_000_000],
        ddl=[100_000, 1_000_000],
        cypher=100_000,
        textkey=[1000, 100_000],
        schema_tables=[10, 100, 1000],
        graph=[1000, 100_000],
        fts=[1000, 100_000],
        vec=[1000, 20_000, 100_000],
        dim=384,
        conc=100_000,
        conc_secs=4,
        n=100_000,
        calls=2000,
        batch=10_000,
        vec_n=20_000,
    ),
}
OPS = {
    "open": op_open,
    "writes": op_writes,
    "reads": op_reads,
    "ddl": op_ddl,
    "cypher": op_cypher,
    "relate": op_relate,
    "cypher2": op_cypher2,
    "dates": op_dates,
    "point": op_point,
    "fts": op_fts,
    "vec": op_vec,
    "conc": op_conc,
    "table": op_table,
    "document": op_document,
    "graph": op_graph,
    "vector": op_vector,
    "text": op_text,
    "kv": op_kv,
    "timeseries": op_timeseries,
    "import": op_import,
    "http": op_http,
    "mcp": op_mcp,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--scale", default="smoke", choices=SCALES)
    ap.add_argument("--only", default=",".join(op for op in OPS if op not in ("http", "mcp", "dates", "point")))
    args = ap.parse_args()
    # validate before anything is written: an exact op name, else every op name that starts with the token
    names = []
    for tok in args.only.split(","):
        hit = [tok] if tok in OPS else [o for o in OPS if o.startswith(tok)] if tok else []
        if not hit:
            ap.error("--only: %r matches no operation (known: %s)" % (tok, ", ".join(OPS)))
        names += [o for o in hit if o not in names]
    # a run directory holds one run: meta.json and results.jsonl must describe the same invocation
    if os.path.isdir(args.out) and os.listdir(args.out):
        ap.error("--out %s exists and is not empty; use a new directory" % args.out)
    global DATA
    os.makedirs(DATA_BASE, exist_ok=True)
    DATA = tempfile.mkdtemp(prefix="run-", dir=DATA_BASE)
    os.makedirs(args.out, exist_ok=True)
    meta = {
        "humemdb": getattr(humemdb, "__version__", None),
        "python": sys.version,
        "scale": args.scale,
        "defaults": defaults(None),
        "cpu": [x.split(":")[1].strip() for x in open("/proc/cpuinfo") if x.startswith("model name")][:1],
    }
    with open(os.path.join(args.out, "meta.json"), "w") as f:
        json.dump(meta, f, indent=1)
        f.write("\n")
    rec = Rec(os.path.join(args.out, "results.jsonl"))
    try:
        for name in names:
            rec.group = name
            OPS[name](rec, SCALES[args.scale])
    finally:
        shutil.rmtree(DATA, ignore_errors=True)


if __name__ == "__main__":
    main()
