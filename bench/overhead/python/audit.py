"""File-backed audit of the HumemDB Python binding against plain sqlite3 (humemai/humemdb#96).

    uv run --no-project -p 3.14 --with <wheel> --with numpy --with sqlite-vec --with pyarrow \
        python -I audit.py --out results/audit-YYYYMMDD [--scale smoke|full] [--only PREFIX,...]

Extends crates/humemdb-python/bench/bench.py (in-memory, per-call costs) to what an agent sees on
a file: connect and reopen, autocommit and batched writes, point and bulk reads, DDL, Cypher
against the hand-written SQL, full-text search, vector search, and one writer beside readers.
The baseline of every operation is the closest plain equivalent through the standard library
`sqlite3` on the same kind of file: WAL, synchronous=NORMAL (FULL for the strict arm), one
connection, the same schema and the same rows. Vectors are compared with sqlite-vec.

Each result is one JSON line: op, size, per-arm median and p95 in seconds (a per-call op is
timed call by call; a bulk op is timed once per repetition on fresh data, setup outside the
clock), the ratio of medians, and a note. Nothing is typed by hand: report.py reads the lines.
"""

import argparse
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

import humemdb

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_BASE = os.environ.get("AUDIT_DATA", os.path.expanduser("~/build-scratch/hdb-audit-data"))
DATA = None  # a unique subdirectory of DATA_BASE, created by main() and the only thing it deletes
SCHEMA = "create table m(id integer primary key, a integer, b real, s text)"
GRAPH = "CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M)"
SYNC = {"relaxed": "NORMAL", "strict": "FULL"}


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def rows(n, start=0):
    return [(i, i % 97, i * 0.5, "t%d" % i) for i in range(start, start + n)]


class Arm:
    """One database file of one arm, opened the way a user opens it."""

    def __init__(self, kind, name, durability="relaxed"):
        self.kind, self.durability = kind, durability
        self.path = os.path.join(DATA, "%s-%s.db" % (name, kind))
        for ext in ("", "-wal", "-shm"):
            if os.path.exists(self.path + ext):
                os.remove(self.path + ext)
        self.conn = self.open()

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


def bulk(make, run, reps, kinds=("hdb", "sqlite3"), close_state=True):
    """make(kind) -> state (untimed); run(kind, state) timed; the arms alternate each repetition."""
    out = {k: [] for k in kinds}
    for rep in range(reps):
        for k in kinds if rep % 2 == 0 else tuple(reversed(kinds)):
            st = make(k)
            gc.collect()
            t = time.perf_counter()
            run(k, st)
            out[k].append(time.perf_counter() - t)
            close = getattr(st, "close", None)
            if close and close_state:
                close()
    return out["hdb"], out["sqlite3"]


class Rec:
    def __init__(self, path):
        self.f = open(path, "a")

    def add(self, r):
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

    h, b = bulk(make_new, run_new, 15)
    rec.add(result("connect_new_file", 0, h, b, "connect to a path that does not exist, create a table, one select"))
    for n in sc["open"]:
        arms = fresh_pair("open", n)
        for a in arms:
            a.conn.execute("create index m_a on m(a)")
            a.close()

        def run_reopen(k, a):
            a.conn = a.open()
            a.conn.execute("select * from m where id=?", (n // 2,)).fetchone()

        def pick(k):
            return next(x for x in arms if x.kind == k)

        h, b = bulk(pick, run_reopen, 9)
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
        rec.add(result("insert_autocommit_" + dur, n, h, b, "one INSERT per commit, " + dur))

        def upd(a, i):
            a.conn.execute("update m set b=b+1 where id=?", (i % n + 1,))

        h, b = per_call(arms, upd, n, warm=20)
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
        h, b = bulk(make, run_many, 5 if n <= 100_000 else 3)
        rec.add(result("insert_executemany", n, h, b, "executemany of N rows in one transaction"))

        def run_loop(k, a):
            with a.txn():
                for r in rows_cache[n]:
                    a.conn.execute("insert into m values (?,?,?,?)", r)

        if n <= 100_000:
            h, b = bulk(make, run_loop, 5)
            rec.add(result("insert_loop_in_txn", n, h, b, "N execute calls in one transaction"))
    for n in sc["bulkmod"]:

        def make(k):
            return load_m(Arm(k, "bm%d" % n), n)

        def run_upd(k, a):
            with a.txn():
                a.conn.execute("update m set b=b+1")

        h, b = bulk(make, run_upd, 3)
        rec.add(result("update_all_rows", n, h, b, "UPDATE of every row in one transaction"))

        def run_del(k, a):
            with a.txn():
                a.conn.execute("delete from m where a < 50")

        h, b = bulk(make, run_del, 3)
        rec.add(result("delete_half", n, h, b, "DELETE of about half of the rows"))


def op_reads(rec, sc):
    for n in sc["read"]:
        arms = fresh_pair("rd", n)
        for a in arms:
            a.conn.execute("create index m_a on m(a)")

        def pt(a, i):
            a.conn.execute("select a, b, s from m where id=?", (i * 7919 % n,)).fetchone()

        h, b = per_call(arms, pt, 20000)
        rec.add(result("select_point", n, h, b, "SELECT by primary key, fetchone"))

        def pt2(a, i):
            a.conn.execute("select a, b, s from m where a=? limit 1", (i % 97,)).fetchone()

        h, b = per_call(arms, pt2, 5000)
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
                fetch(a.conn.execute(sql))

            h, b = bulk(make, run, reps, close_state=False)
            rec.add(result(name, n, h, b, sql))
        try:
            import pyarrow as pa

            def run_arrow(k, a):
                if k == "hdb":
                    pa.table(a.conn.execute("select id, a, b, s from m"))
                else:
                    c = a.conn.execute("select id, a, b, s from m")
                    pa.Table.from_pylist([dict(zip("iabs", r)) for r in c.fetchall()])

            h, b = bulk(make, run_arrow, reps, close_state=False)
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

        h, b = bulk(make, run_idx, 3)
        rec.add(result("create_index_on_filled_table", n, h, b, "CREATE INDEX on one int column of N rows"))

        def run_alter(k, a):
            a.conn.execute("alter table m add column z text default 'x'")
            a.conn.execute("alter table m rename column z to zz")

        h, b = bulk(make, run_alter, 3)
        rec.add(result("alter_table", n, h, b, "ADD COLUMN and RENAME COLUMN"))

        def run_drop(k, a):
            a.conn.execute("drop table m")

        h, b = bulk(make, run_drop, 3)
        rec.add(result("drop_table", n, h, b, "DROP TABLE of N rows"))

    def make(k):
        a = Arm(k, "ddlsmall")
        return a

    def run_ct(k, a):
        for i in range(100):
            a.conn.execute("create table t%d(id integer primary key, x text, y real)" % i)

    h, b = bulk(make, run_ct, 5)
    rec.add(result("create_table_x100", 100, h, b, "100 CREATE TABLE statements, autocommit"))


def op_cypher(rec, sc):
    n = sc["cypher"]
    arms = fresh_pair("cy", n)
    arms[0].conn.execute(GRAPH)
    nxt = {"hdb": n, "sqlite3": n}

    def point(a, i):
        j = i * 7919 % n
        if a.kind == "hdb":
            a.conn.cypher("MATCH (m:M) WHERE m.id = $id RETURN m.a, m.b, m.s", {"id": j}).single()
        else:
            a.conn.execute("select a, b, s from m where id=?", (j,)).fetchone()

    h, b = per_call(arms, point, 10000)
    rec.add(result("cypher_match_point", n, h, b, "Cypher MATCH by key, single(); baseline hand SQL on sqlite3"))

    # the unfiltered reads run before any CREATE, so both read exactly the n loaded rows
    def allrows(k, a):
        if k == "hdb":
            a.conn.cypher("MATCH (m:M) RETURN m.id, m.a, m.b, m.s").data()
        else:
            a.conn.execute("select id, a, b, s from m").fetchall()

    h, b = bulk(lambda k: next(x for x in arms if x.kind == k), allrows, 5, close_state=False)
    rec.add(
        result("cypher_match_all_data", n, h, b, "MATCH ... RETURN 4 properties, .data() (list of dicts) vs fetchall")
    )

    def allnodes(k, a):
        if k == "hdb":
            a.conn.cypher("MATCH (m:M) RETURN m").data()
        else:
            a.conn.execute("select id, a, b, s from m").fetchall()

    h, b = bulk(lambda k: next(x for x in arms if x.kind == k), allnodes, 5, close_state=False)
    rec.add(result("cypher_return_nodes", n, h, b, "RETURN m (whole nodes as dicts) vs fetchall"))

    def create(a, i):
        nxt[a.kind] += 1
        if a.kind == "hdb":
            a.conn.cypher("CREATE (:M {id: $id, a: $a, b: $b, s: $s})", {"id": nxt[a.kind], "a": i, "b": 0.5, "s": "x"})
        else:
            a.conn.execute("insert into m values (?,?,?,?)", (nxt[a.kind], i, 0.5, "x"))

    h, b = per_call(arms, create, 1000, warm=20)
    rec.add(result("cypher_create_node_autocommit", 1000, h, b, "Cypher CREATE of one node per commit vs INSERT"))

    def merge(a, i):
        j = i * 7919 % n
        if a.kind == "hdb":
            a.conn.cypher("MERGE (m:M {id: $id}) SET m.a = $a", {"id": j, "a": i})
        else:
            a.conn.execute("insert into m(id,a) values (?,?) on conflict(id) do update set a=excluded.a", (j, i))

    h, b = per_call(arms, merge, 1000, warm=20)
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
                a.conn.cypher("MATCH (a:person {id: $id})-[:knows]->(b) RETURN b.id", {"id": j}).data()
            else:
                a.conn.execute("select p.id from knows k join person p on p.id=k.dst where k.src=?", (j,)).fetchall()

        h, b = per_call(pa, hop1, 5000)
        rec.add(result("cypher_traverse_1hop", people, h, b, "one hop from one node, all neighbours"))

        def hop2(a, i):
            j = i * 7919 % people
            if a.kind == "hdb":
                a.conn.cypher(
                    "MATCH (a:person {id: $id})-[:knows]->()-[:knows]->(c) RETURN count(DISTINCT c)", {"id": j}
                ).single()
            else:
                a.conn.execute(
                    "select count(distinct k2.dst) from knows k1 join knows k2 on k2.src=k1.dst "
                    "where k1.src=? and not (k2.src=k1.src and k2.dst=k1.dst)",
                    (j,),
                ).fetchone()

        h, b = per_call(pa, hop2, 2000)
        rec.add(result("cypher_traverse_2hop_count", people, h, b, "friends of friends, count distinct"))

        def hop3(a, i):
            j = i * 7919 % people
            if a.kind == "hdb":
                a.conn.cypher(
                    "MATCH (a:person {id: $id})-[:knows*1..3]->(c) RETURN count(DISTINCT c)", {"id": j}
                ).single()
            else:
                a.conn.execute(
                    "with recursive r(n,d) as (select dst,1 from knows where src=? union select k.dst,d+1 from r join knows k on k.src=r.n where d<3) select count(distinct n) from r",
                    (j,),
                ).fetchone()

        h, b = per_call(pa, hop3, 300, warm=10)
        rec.add(result("cypher_traverse_var_1_3", people, h, b, "variable length 1..3 vs recursive CTE"))
        for a in pa:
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
    rec.add(result("cypher_delete_node_autocommit", n, h, b, "MATCH by key + DELETE per commit vs DELETE"))

    def novel(a, i):
        j = (i * 7919 + 1) % n
        if a.kind == "hdb":
            a.conn.cypher("MATCH (m:M) WHERE m.id = %d RETURN m.a, m.b, m.s" % j).single()
        else:
            a.conn.execute("select a, b, s from m where id=%d" % j).fetchone()

    # i * 7919 + 1 mod n is distinct for i < n (7919 is prime and does not divide n), so every text is new
    h, b = per_call(arms, novel, min(3000, n), warm=0)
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

    h, b = bulk(make, unwind, 5, close_state=False)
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

    h, b = bulk(lambda k: next(x for x in ten if x.kind == k), merge_rows, 5, close_state=False)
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

    h, b = bulk(lambda k: next(x for x in ten if x.kind == k), match_rows, 5, close_state=False)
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

    h, b = bulk(refill, delete_rows, 5, close_state=False)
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

    h, b = bulk(lambda k: next(x for x in refd if x.kind == k), merge_new, 5, close_state=False)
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
                    "create virtual table ft using fts5(body, content='doc', content_rowid='id', tokenize='unicode61')"
                )
                a.conn.execute("insert into ft(ft) values('rebuild')")

        h, b = bulk(make, build, 3)
        rec.add(result("fts_build_index", n, h, b, "create the full-text index on N filled rows (40 words each)"))
        arms = [make("hdb"), make("sqlite3")]
        build("hdb", arms[0])
        build("sqlite3", arms[1])

        def q(a, i):
            w = "w%d" % (i * 13 % 300)
            if a.kind == "hdb":
                a.conn.cypher(
                    "CALL db.index.fulltext.queryNodes('ft', $w, {limit: 10}) YIELD node, score "
                    "RETURN node.id AS id, score ORDER BY score DESC LIMIT 10",
                    w=w,
                ).data()
            else:
                a.conn.execute("select rowid, rank from ft where ft match ? order by rank limit 10", (w,)).fetchall()

        h, b = per_call(arms, q, 2000)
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
        rng = np.random.default_rng(5)
        vecs = rng.standard_normal((n, dim), dtype=np.float32)
        blobs = [v.tobytes() for v in vecs]
        qs = [rng.standard_normal(dim, dtype=np.float32) for _ in range(200)]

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

        h, b = bulk(make, build, 2 if n >= 100_000 else 3)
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

        def q(a, i):
            v = qs[i % 200]
            if a.kind == "hdb":
                a.conn.cypher(
                    "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score RETURN node.id AS id, score",
                    v=v.tolist(),
                ).data()
            else:
                a.conn.execute(
                    "select rowid, distance from vi where embedding match ? and k=10", (v.tobytes(),)
                ).fetchall()

        nm = []
        unit = vecs / np.linalg.norm(vecs, axis=1, keepdims=True)
        for i in range(30):
            t = time.perf_counter()
            sc_ = unit @ qs[i % 200]
            np.argpartition(-sc_, 10)[:10]
            nm.append(time.perf_counter() - t)
        h, b = per_call(arms, q, 300 if n >= 100_000 else 1000, warm=10)
        rec.add(
            result(
                "vector_search_top10",
                n,
                h,
                b,
                "top 10 by cosine; HumemDB queryNodes (query as a list) vs sqlite-vec vec0 knn",
                numpy_matmul_median_s=statistics.median(nm),
            )
        )

        def q2(a, i):
            v = qs[i % 200]
            if a.kind == "hdb":
                a.conn.cypher(
                    "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score RETURN node.id AS id, score", v=v
                ).data()
            else:
                a.conn.execute(
                    "select rowid, distance from vi where embedding match ? and k=10", (v.tobytes(),)
                ).fetchall()

        h, b = per_call(arms, q2, 300 if n >= 100_000 else 1000, warm=10)
        rec.add(result("vector_search_top10_numpy_query", n, h, b, "as above, query passed as a float32 numpy array"))

        def scan(a, i):
            v = qs[i % 200].tobytes()
            if a.kind == "hdb":
                a.conn.execute("select id from v order by vec1_cos_distance(embedding, ?) limit 10", (v,)).fetchall()
            else:
                a.conn.execute("select id from v order by vec_distance_cosine(embedding, ?) limit 10", (v,)).fetchall()

        h, b = per_call(arms, scan, 40 if n >= 100_000 else 200, warm=3)
        rec.add(
            result(
                "vector_sql_scan_top10",
                n,
                h,
                b,
                "SELECT ... ORDER BY distance function LIMIT 10 over the base table (vec1_cos_distance vs vec_distance_cosine)",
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

                def reader(c, seed):
                    i = seed
                    try:
                        while not stop.is_set():
                            t = time.perf_counter()
                            c.execute("select a, b, s from m where id=?", (i * 7919 % n,)).fetchone()
                            lat.append(time.perf_counter() - t)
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
                res[a.kind] = (counts, lat)
                if a.kind == "sqlite3":
                    for c in conns:
                        c.close()
                    wconn.close()
                else:
                    shared.close()
                a.conn = a.open()
                # drop the rows the writer added so the next case starts alike
                a.conn.execute("delete from m where id > ?", (n,))
                if errors:
                    # a failed worker means a partial window: no row for this case
                    raise RuntimeError(
                        "concurrency worker failed (%s, %d readers): %s" % (a.kind, readers, "; ".join(errors))
                    )
            for k in ("hdb", "sqlite3"):
                pass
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
    ),
}
OPS = {
    "open": op_open,
    "writes": op_writes,
    "reads": op_reads,
    "ddl": op_ddl,
    "cypher": op_cypher,
    "cypher2": op_cypher2,
    "fts": op_fts,
    "vec": op_vec,
    "conc": op_conc,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--scale", default="smoke", choices=SCALES)
    ap.add_argument("--only", default=",".join(OPS))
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
            OPS[name](rec, SCALES[args.scale])
    finally:
        shutil.rmtree(DATA, ignore_errors=True)


if __name__ == "__main__":
    main()
