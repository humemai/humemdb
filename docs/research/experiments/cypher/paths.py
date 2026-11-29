"""Variable-length and shortest paths as SQL on SQLite, DuckDB and PostgreSQL.

Synthetic social graph: N persons, 10*N directed KNOWS rows, skewed in-degree (a Zipf-like choice
of the target), fixed seed. Indexes on (a,b) and (b,a). Every query starts at one of 5 fixed
persons; the reported time is the median over those starts of one run each, after one warm-up run.
A query is interrupted after 20 s ("timeout"). Rows are the result counts (the same on all engines).

Forms:
  trails   *1..k, relationship-unique, counting every path (recursive CTE carrying the used edge ids)
  unroll   *1..k as a UNION ALL of k fixed join chains with <> between edge ids
  reach    *1..k, distinct end nodes only (recursive CTE with UNION on (node, depth))
  sp_cte   single-pair shortest path length, recursive CTE over (node, depth), outer LIMIT 1
  sp_key   same with DuckDB USING KEY and a stop condition
  sp_loop  breadth-first search driven by the host: one INSERT per level, visited table
  sp_bidi  host-driven search from both ends, always expanding the smaller frontier
Run: uv run --with "duckdb==2.0.1" --with "apsw==3.54.1.0" --with "psycopg[binary]" python paths.py <workdir> <out.json> <sizes> [engines]
The PostgreSQL database hdb2paths must exist.
"""

import csv
import json
import random
import statistics
import sys
import threading
import time
from pathlib import Path

PG = "host=127.0.0.1 port=55319 user=postgres password=hdb2 dbname=hdb2paths"  # a database of its own: other probes drop the public schema
LIMIT_S = 20.0
CAP = 15  # depth bound for shortest paths


def gen(n, work: Path):
    f = work / f"knows_{n}.csv"
    rng = random.Random(7)
    weights = [1 / (i + 10) ** 0.8 for i in range(n)]
    order = list(range(n))
    rng.shuffle(order)
    targets = rng.choices(order, weights=weights, k=10 * n)
    with f.open("w", newline="") as fh:
        w = csv.writer(fh)
        eid = 0
        for a in range(n):
            for j in range(10):
                b = targets[a * 10 + j]
                if b == a:
                    b = (b + 1) % n
                w.writerow((eid, a, b))
                eid += 1
    return f


class Eng:
    ph = "?"

    def run(self, sql, params=()):
        raise NotImplementedError

    def timed(self, fn):
        fired = []
        t = threading.Timer(LIMIT_S, lambda: (fired.append(1), self.interrupt()))
        t.start()
        start = time.perf_counter()
        try:
            r = fn()
            return (time.perf_counter() - start) * 1000, r, None
        except Exception as e:  # noqa: BLE001
            self.recover()
            return (time.perf_counter() - start) * 1000, None, "timeout" if fired else f"{type(e).__name__}: {str(e)[:150]}"
        finally:
            t.cancel()

    def recover(self):
        pass


class Sqlite(Eng):
    name = "sqlite"

    def __init__(self, csvf, work):
        import apsw

        self.version = apsw.sqlitelibversion()
        db = work / "g.sqlite"
        db.unlink(missing_ok=True)
        self.c = apsw.Connection(str(db))
        self.run("PRAGMA journal_mode=WAL")
        self.run("PRAGMA cache_size=-262144")
        self.run("CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER NOT NULL, b INTEGER NOT NULL)")
        with csvf.open() as fh, self.c:
            self.c.executemany("INSERT INTO knows VALUES (?,?,?)", ([int(x) for x in row] for row in csv.reader(fh)))
        self.run("CREATE INDEX k_ab ON knows(a,b)")
        self.run("CREATE INDEX k_ba ON knows(b,a)")
        self.run("ANALYZE")

    def run(self, sql, params=()):
        return list(self.c.cursor().execute(sql, tuple(params)))

    def interrupt(self):
        self.c.interrupt()

    guard = ("','", "p.rels || k.id || ','", "instr(p.rels, ',' || k.id || ',') = 0")
    join = "CROSS JOIN"


class Duck(Eng):
    name = "duckdb"

    def __init__(self, csvf, work):
        import duckdb

        self.version = duckdb.__version__
        db = work / "g.duckdb"
        db.unlink(missing_ok=True)
        self.c = duckdb.connect(str(db), config={"threads": 4, "memory_limit": "3GB"})
        self.c.execute("CREATE TABLE knows(id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL)")
        self.c.execute(f"INSERT INTO knows SELECT * FROM read_csv('{csvf}', header=false, columns={{'id':'BIGINT','a':'BIGINT','b':'BIGINT'}})")
        self.c.execute("CREATE INDEX k_ab ON knows(a)")
        self.c.execute("CREATE INDEX k_ba ON knows(b)")

    def run(self, sql, params=()):
        return self.c.execute(sql, list(params)).fetchall()

    def interrupt(self):
        self.c.interrupt()

    guard = ("CAST([] AS BIGINT[])", "list_append(p.rels, k.id)", "NOT list_contains(p.rels, k.id)")
    join = "JOIN"


class Postgres(Eng):
    name = "postgres"
    ph = "%s"

    def __init__(self, csvf, work):
        import psycopg

        self.c = psycopg.connect(PG, autocommit=True)
        self.version = self.c.execute("SHOW server_version").fetchone()[0].split()[0]
        self.run("DROP TABLE IF EXISTS knows")
        self.run("CREATE TABLE knows(id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL)")
        with self.c.cursor().copy("COPY knows FROM STDIN WITH (FORMAT csv)") as cp, csvf.open("rb") as fh:
            while chunk := fh.read(1 << 20):
                cp.write(chunk)
        self.run("CREATE INDEX k_ab ON knows(a,b)")
        self.run("CREATE INDEX k_ba ON knows(b,a)")
        self.run("ANALYZE knows")

    def run(self, sql, params=()):
        cur = self.c.execute(sql, tuple(params) if params else None)
        return cur.fetchall() if cur.description else []

    def interrupt(self):
        self.c.cancel()

    guard = ("CAST(ARRAY[] AS BIGINT[])", "p.rels || k.id", "k.id <> ALL(p.rels)")
    join = "JOIN"


def trails(e, s, k, join=None):
    empty, add, ok = e.guard
    sql = (f"WITH RECURSIVE p(node, depth, rels) AS (SELECT CAST({e.ph} AS BIGINT), 0, {empty} UNION ALL "
           f"SELECT k.b, p.depth+1, {add} FROM p {join or e.join} knows k ON k.a = p.node WHERE p.depth < {k} AND {ok}) "
           "SELECT count(*) FROM p WHERE depth >= 1")
    return e.run(sql, (s,))[0][0]


def unroll(e, s, k):
    parts = []
    for hops in range(1, k + 1):
        frm = "knows k1" + "".join(f" JOIN knows k{i} ON k{i}.a = k{i-1}.b" for i in range(2, hops + 1))
        uniq = "".join(f" AND k{i}.id <> k{j}.id" for j in range(2, hops + 1) for i in range(1, j))
        parts.append(f"SELECT k{hops}.b AS node FROM {frm} WHERE k1.a = {e.ph}{uniq}")
    return e.run("SELECT count(*) FROM (" + " UNION ALL ".join(parts) + ") u", [s] * k)[0][0]


def reach(e, s, k):
    sql = (f"WITH RECURSIVE p(node, depth) AS (SELECT CAST({e.ph} AS BIGINT), 0 UNION "
           f"SELECT k.b, p.depth+1 FROM p {e.join} knows k ON k.a = p.node WHERE p.depth < {k}) "
           "SELECT count(DISTINCT node) FROM p WHERE depth >= 1")
    return e.run(sql, (s,))[0][0]


def sp_cte(e, s, t):
    sql = (f"WITH RECURSIVE p(node, depth) AS (SELECT CAST({e.ph} AS BIGINT), 0 UNION "
           f"SELECT k.b, p.depth+1 FROM p {e.join} knows k ON k.a = p.node WHERE p.depth < {CAP}) "
           f"SELECT depth FROM p WHERE node = {e.ph} LIMIT 1")
    r = e.run(sql, (s, t))
    return r[0][0] if r else None


def sp_key(e, s, t):
    sql = (f"WITH RECURSIVE bfs(node, depth) USING KEY (node) AS (SELECT CAST(? AS BIGINT), 0 UNION "
           f"SELECT k.b, min(b.depth)+1 FROM bfs b JOIN knows k ON k.a = b.node WHERE b.depth < {CAP} "
           "AND k.b NOT IN (SELECT node FROM recurring.bfs) AND NOT EXISTS (SELECT 1 FROM recurring.bfs WHERE node = ?) GROUP BY k.b) "
           "SELECT depth FROM bfs WHERE node = ?")
    r = e.run(sql, (s, t, t))
    return r[0][0] if r else None


def temp(e, name):
    e.run(f"DROP TABLE IF EXISTS {name}")
    e.run(f"CREATE TEMP TABLE {name}(node BIGINT PRIMARY KEY, depth INTEGER NOT NULL)")


def sp_loop(e, s, t):
    temp(e, "seen")
    e.run(f"INSERT INTO seen VALUES ({e.ph}, 0)", (s,))
    for d in range(1, CAP + 1):
        n = e.run(f"INSERT INTO seen SELECT DISTINCT k.b, {d} FROM seen f {e.join} knows k ON k.a = f.node "
                  f"WHERE f.depth = {d-1} AND NOT EXISTS (SELECT 1 FROM seen v WHERE v.node = k.b) RETURNING node")
        if any(r[0] == t for r in n):
            return d
        if not n:
            return None
    return None


def sp_bidi(e, s, t):
    if s == t:
        return 0
    temp(e, "fw")
    temp(e, "bw")
    e.run(f"INSERT INTO fw VALUES ({e.ph}, 0)", (s,))
    e.run(f"INSERT INTO bw VALUES ({e.ph}, 0)", (t,))
    depth = {"fw": 0, "bw": 0}
    size = {"fw": 1, "bw": 1}
    while depth["fw"] + depth["bw"] < CAP:
        side = "fw" if size["fw"] <= size["bw"] else "bw"
        src, dst = ("a", "b") if side == "fw" else ("b", "a")
        d = depth[side] + 1
        other = "bw" if side == "fw" else "fw"
        n = e.run(f"INSERT INTO {side} SELECT DISTINCT k.{dst}, {d} FROM {side} f {e.join} knows k ON k.{src} = f.node "
                  f"WHERE f.depth = {d-1} AND NOT EXISTS (SELECT 1 FROM {side} v WHERE v.node = k.{dst}) RETURNING node")
        depth[side], size[side] = d, len(n)
        if not n:
            return None
        meet = e.run(f"SELECT min(f.depth + o.depth) FROM {side} f JOIN {other} o ON o.node = f.node WHERE f.depth = {d}")[0][0]
        if meet is not None:
            return meet
    return None


def measure(e, fn, argsets):
    times, rows = [], []
    ms, r, err = e.timed(lambda: fn(*argsets[0]))
    if err:
        return {"error": err, "ms_before_stop": round(ms)}
    for a in argsets:
        ms, r, err = e.timed(lambda: fn(*a))
        if err:
            return {"error": err, "ms_before_stop": round(ms), "completed_starts": len(times)}
        times.append(ms)
        rows.append(r)
    return {"median_ms": round(statistics.median(times), 3), "max_ms": round(max(times), 3), "results": rows}


def main():
    work, out, sizes = Path(sys.argv[1]), Path(sys.argv[2]), [int(x) for x in sys.argv[3].split(",")]
    work.mkdir(parents=True, exist_ok=True)
    allres = []
    for n in sizes:
        csvf = gen(n, work)
        rng = random.Random(11)
        starts = rng.sample(range(n), 5)
        pairs = [(a, b) for a, b in zip(starts, rng.sample(range(n), 5))]
        engines = sys.argv[4].split(",") if len(sys.argv) > 4 else ["sqlite", "duckdb", "postgres"]
        for cls in (c for c in (Sqlite, Duck, Postgres) if c.name in engines):
            e = cls(csvf, work)

            def rec(form, k, res):
                row = {"n": n, "edges": 10 * n, "engine": e.name, "version": e.version, "form": form, "k": k, **res}
                allres.append(row)
                print(json.dumps(row), flush=True)
                out.write_text(json.dumps(allres, indent=1))

            dead = set()
            for k in (1, 2, 3, 4, 5, 6):
                for form, fn in (("trails", trails), ("unroll", unroll), ("reach", reach)):
                    if form in dead:
                        continue
                    res = measure(e, lambda s, f=fn: f(e, s, k), [(s,) for s in starts])
                    rec(form, k, res)
                    if "error" in res:
                        dead.add(form)
            if e.name == "sqlite" and n <= 10000:
                for k in (2, 3):
                    rec("trails_plain_join", k, measure(e, lambda s: trails(e, s, k, "JOIN"), [(s,) for s in starts]))
            forms = [("sp_cte", sp_cte), ("sp_loop", sp_loop), ("sp_bidi", sp_bidi)] + ([("sp_key", sp_key)] if e.name == "duckdb" else [])
            for form, fn in forms:
                rec(form, CAP, measure(e, lambda s, t, f=fn: f(e, s, t), pairs))


if __name__ == "__main__":
    main()
