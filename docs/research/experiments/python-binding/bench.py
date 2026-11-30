"""What Python database bindings cost per call and per value: an indicative run on one laptop.

    uv run --no-project --with <pinned packages> python -I bench.py ARM > results/ARM.json

run.sh runs every arm with its pinned packages, one process per arm. report.py writes the tables
of docs/research/python-binding.md from results/. Every figure is the median of REPS repetitions
after one warm-up, on in-memory data: N rows of (id, a, b, s) = (i, i % 97, i * 0.5, 't' || i).

Measures, where the binding has them:
  trivial   one query that returns its parameter, per call (the fixed cost of a query)
  lookup    a key lookup of three columns with a parameter, first row only, per call
  fetchall  all N rows of 4 columns as the binding's row type (tuple, list, or dict)
  dicts     all N rows as dicts keyed by column name
  nodes     all N rows as graph nodes (the binding's node value) with 4 properties
  arrow     all N rows as a pyarrow Table
"""

import gc
import importlib.metadata as md
import json
import os
import platform
import shutil
import statistics
import sys
import tempfile
import time

N = int(os.environ.get("BENCH_ROWS", "200000"))
REPS = int(os.environ.get("BENCH_REPS", "7"))
LOOKUP_SQL = "select a, b, s from m where id = ?"
ALL_SQL = "select id, a, b, s from m"
LOOKUP_CYPHER = "MATCH (m:M) WHERE m.id = $id RETURN m.a, m.b, m.s"
ALL_CYPHER = "MATCH (m:M) RETURN m.id, m.a, m.b, m.s"
NODES_CYPHER = "MATCH (m:M) RETURN m"


def rows():
    return ((i, i % 97, i * 0.5, "t%d" % i) for i in range(N))


def timed(f, reps=REPS):
    f()
    xs = []
    for _ in range(reps):
        gc.collect()
        t = time.perf_counter()
        f()
        xs.append(time.perf_counter() - t)
    return {"median_s": statistics.median(xs), "min_s": min(xs), "max_s": max(xs), "reps": reps}


def per_call(call):
    """Time one call many times; the count is chosen so that one repetition takes about 0.3 s."""
    t = time.perf_counter()
    for i in range(50):
        call(i)
    one = (time.perf_counter() - t) / 50
    k = max(100, min(20_000, int(0.3 / max(one, 1e-9))))

    def run():
        for i in range(k):
            call(i * 7919 % N)

    r = timed(run)
    r.update(calls=k, per_call_us=r["median_s"] / k * 1e6)
    return r


def bulk(f, values_per_row=4, count=len):
    """Time a call that returns all N rows, and check that it did."""
    got = count(f())
    if got != N:
        raise AssertionError("expected %d rows, got %d" % (N, got))
    r = timed(f, max(3, REPS - 2))
    r.update(ms=r["median_s"] * 1e3, ns_per_value=r["median_s"] / (N * values_per_row) * 1e9,
             ns_per_row=r["median_s"] / N * 1e9)
    return r


def check_lookup(row, i=5):
    """The lookup must return (a, b, s) of row i, whatever container the binding uses."""
    if isinstance(row, dict):
        row = list(row.values())
    row = list(row)
    if len(row) == 1 and isinstance(row[0], (list, tuple)):
        row = list(row[0])
    if [row[0], float(row[1]), row[2]] != [i % 97, i * 0.5, "t%d" % i]:
        raise AssertionError("wrong lookup answer: %r" % (row,))


def measure(out, name, f):
    """Run one measure; a binding that lacks it or fails records the error, not a number."""
    try:
        out["measures"][name] = f()
    except Exception as e:  # noqa: BLE001 - recorded in the results, never hidden
        out["errors"][name] = "%s: %s" % (type(e).__name__, str(e)[:300])


class PyNode:
    """A node built in Python from a row, as a pure-Python layer over tuples would."""

    __slots__ = ("element_id", "labels", "properties")

    def __init__(self, element_id, labels, properties):
        self.element_id, self.labels, self.properties = element_id, labels, properties


# ------------------------------------------------------------------ arms

def arm_sqlite3(out):
    import sqlite3

    out["engine"] = "SQLite %s" % sqlite3.sqlite_version
    c = sqlite3.connect(":memory:")
    c.execute("create table m(id integer primary key, a integer, b real, s text)")
    c.executemany("insert into m values (?,?,?,?)", rows())
    c.commit()
    check_lookup(c.execute(LOOKUP_SQL, (5,)).fetchone())
    measure(out, "trivial", lambda: per_call(lambda i: c.execute("select ?", (i,)).fetchone()))
    measure(out, "lookup", lambda: per_call(lambda i: c.execute(LOOKUP_SQL, (i,)).fetchone()))
    measure(out, "fetchall", lambda: bulk(lambda: c.execute(ALL_SQL).fetchall()))

    def dicts():
        cur = c.execute(ALL_SQL)
        names = [d[0] for d in cur.description]
        return [dict(zip(names, r)) for r in cur]

    measure(out, "dicts", lambda: bulk(dicts))
    labels = ("M",)
    measure(out, "nodes", lambda: bulk(lambda: [PyNode("M:%d" % r[0], labels, {"a": r[1], "b": r[2], "s": r[3]})
                                               for r in c.execute(ALL_SQL)]))


def arm_apsw(out):
    import apsw

    out["engine"] = "SQLite %s" % apsw.sqlite_lib_version()
    c = apsw.Connection(":memory:")
    c.execute("create table m(id integer primary key, a integer, b real, s text)")
    with c:
        c.executemany("insert into m values (?,?,?,?)", rows())

    def one(sql, params):
        cur = c.execute(sql, params)
        return cur.fetchone() if hasattr(cur, "fetchone") else next(cur, None)

    check_lookup(one(LOOKUP_SQL, (5,)))
    measure(out, "trivial", lambda: per_call(lambda i: one("select ?", (i,))))
    measure(out, "lookup", lambda: per_call(lambda i: one(LOOKUP_SQL, (i,))))
    measure(out, "fetchall", lambda: bulk(lambda: c.execute(ALL_SQL).fetchall()))


def arm_duckdb(out):
    import duckdb

    out["engine"] = "DuckDB %s" % duckdb.__version__
    d = duckdb.connect()
    d.execute("create table m as select range as id, range % 97 as a, (range * 0.5)::double as b, "
              "'t' || range as s from range(?)", [N])
    check_lookup(d.execute(LOOKUP_SQL, [5]).fetchone())
    measure(out, "trivial", lambda: per_call(lambda i: d.execute("select ?", [i]).fetchone()))
    measure(out, "lookup", lambda: per_call(lambda i: d.execute(LOOKUP_SQL, [i]).fetchone()))
    measure(out, "fetchall", lambda: bulk(lambda: d.execute(ALL_SQL).fetchall()))
    measure(out, "arrow", lambda: bulk(lambda: d.sql(ALL_SQL).to_arrow_table(), count=lambda t: t.num_rows))


def arm_ladybug(out):
    import ladybug as lb
    import pyarrow as pa

    db = lb.Database(":memory:")
    c = lb.Connection(db)
    c.execute("CREATE NODE TABLE M(id INT64, a INT64, b DOUBLE, s STRING, PRIMARY KEY(id))")
    tbl = pa.table({"id": pa.array(range(N), pa.int64()), "a": pa.array((i % 97 for i in range(N)), pa.int64()),
                    "b": pa.array((i * 0.5 for i in range(N)), pa.float64()),
                    "s": pa.array(("t%d" % i for i in range(N)), pa.string())})
    c.execute("COPY M FROM tbl")  # LadybugDB finds the local variable by name
    del tbl
    out["engine"] = "LadybugDB %s" % md.version("ladybug")
    check_lookup(c.execute(LOOKUP_CYPHER, {"id": 5}).get_next())
    measure(out, "trivial", lambda: per_call(lambda i: c.execute("RETURN $x", {"x": i}).get_next()))
    measure(out, "lookup", lambda: per_call(lambda i: c.execute(LOOKUP_CYPHER, {"id": i}).get_next()))
    measure(out, "fetchall", lambda: bulk(lambda: c.execute(ALL_CYPHER).get_all()))
    measure(out, "nodes", lambda: bulk(lambda: c.execute(NODES_CYPHER).get_all()))
    measure(out, "arrow", lambda: bulk(lambda: c.execute(ALL_CYPHER).get_as_arrow(), count=lambda t: t.num_rows))


def arm_turso(out):
    import turso

    out["engine"] = "Turso %s" % md.version("pyturso")
    c = turso.connect(":memory:")
    c.execute("create table m(id integer primary key, a integer, b real, s text)")
    c.executemany("insert into m values (?,?,?,?)", list(rows()))
    c.commit()
    check_lookup(c.execute(LOOKUP_SQL, (5,)).fetchone())
    measure(out, "trivial", lambda: per_call(lambda i: c.execute("select ?", (i,)).fetchone()))
    measure(out, "lookup", lambda: per_call(lambda i: c.execute(LOOKUP_SQL, (i,)).fetchone()))
    measure(out, "fetchall", lambda: bulk(lambda: c.execute(ALL_SQL).fetchall()))


def arm_grafeo(out):
    import grafeo

    out["engine"] = "Grafeo %s" % md.version("grafeo")
    db = grafeo.GrafeoDB()
    batch = [{"id": i, "a": a, "b": b, "s": s} for i, a, b, s in rows()]
    db.execute_cypher("UNWIND $rows AS r CREATE (:M {id: r.id, a: r.a, b: r.b, s: r.s})", {"rows": batch})
    db.create_property_index("id")

    def first(q, p):
        return next(iter(db.execute(q, p)), None)

    check_lookup(first(LOOKUP_CYPHER, {"id": 5}))
    measure(out, "trivial", lambda: per_call(lambda i: first("RETURN $x AS x", {"x": i})))
    measure(out, "lookup", lambda: per_call(lambda i: first(LOOKUP_CYPHER, {"id": i})))
    measure(out, "fetchall", lambda: bulk(lambda: list(db.execute(ALL_CYPHER))))
    measure(out, "nodes", lambda: bulk(lambda: list(db.execute(NODES_CYPHER))))
    measure(out, "arrow", lambda: bulk(lambda: db.execute(ALL_CYPHER).to_arrow(), count=lambda t: t.num_rows))


def arm_falkordblite(out):
    from redislite.falkordb_client import FalkorDB

    out["engine"] = "FalkorDBLite %s" % md.version("falkordblite")
    work = tempfile.mkdtemp(prefix="bench-falkordblite-")
    try:
        db = FalkorDB(os.path.join(work, "f.db"))
        g = db.select_graph("g")
        g.query("UNWIND range(0, $n - 1) AS i CREATE (:M {id: i, a: i % 97, b: i * 0.5, s: 't' + toString(i)})",
                {"n": N})
        g.query("CREATE INDEX FOR (m:M) ON (m.id)")
        time.sleep(1)  # the index is built in the background
        check_lookup(g.ro_query(LOOKUP_CYPHER, {"id": 5}).result_set[0])
        measure(out, "trivial", lambda: per_call(lambda i: g.ro_query("RETURN $x", {"x": i}).result_set))
        measure(out, "lookup", lambda: per_call(lambda i: g.ro_query(LOOKUP_CYPHER, {"id": i}).result_set))
        measure(out, "fetchall", lambda: bulk(lambda: g.ro_query(ALL_CYPHER).result_set))
        measure(out, "nodes", lambda: bulk(lambda: g.ro_query(NODES_CYPHER).result_set))
        for name in ("shutdown", "close"):
            f = getattr(db, name, None) or getattr(getattr(db, "connection", None), name, None)
            if f:
                try:
                    f()
                except Exception:  # noqa: BLE001 - the server may already be gone
                    pass
                break
    finally:
        shutil.rmtree(work, ignore_errors=True)


def arm_probe(out):
    import humemdb_probe as hp
    import pyarrow as pa

    out["engine"] = "SQLite %s" % hp.sqlite_version
    db = hp.Db(":memory:")
    db.executescript("create table m(id integer primary key, a integer, b real, s text)")
    db.load(N)
    check_lookup(db.query_one(LOOKUP_SQL, (5,)))
    check_lookup(db.query_one(LOOKUP_SQL, (5,), detach=True))
    measure(out, "trivial", lambda: per_call(lambda i: db.query_one("select ?", (i,))))
    measure(out, "lookup", lambda: per_call(lambda i: db.query_one(LOOKUP_SQL, (i,))))
    measure(out, "lookup_detach", lambda: per_call(lambda i: db.query_one(LOOKUP_SQL, (i,), detach=True)))
    measure(out, "lookup_nocache", lambda: per_call(lambda i: db.query_one(LOOKUP_SQL, (i,), cache=False)))
    measure(out, "fetchall", lambda: bulk(lambda: db.query(ALL_SQL)))
    measure(out, "fetchall_detach", lambda: bulk(lambda: db.query(ALL_SQL, detach=True)))
    measure(out, "dicts", lambda: bulk(lambda: db.query_dicts(ALL_SQL)))
    measure(out, "nodes", lambda: bulk(lambda: db.query_nodes(ALL_SQL, "M")))
    measure(out, "arrow", lambda: bulk(lambda: pa.table(db.query_arrow(ALL_SQL)), count=lambda t: t.num_rows))
    t = pa.table(db.query_arrow(ALL_SQL))
    if t.column("s")[7].as_py() != "t7" or t.column("b")[7].as_py() != 3.5:
        raise AssertionError("wrong Arrow values")


ARMS = {"sqlite3": (arm_sqlite3, None), "apsw": (arm_apsw, "apsw"), "duckdb": (arm_duckdb, "duckdb"),
        "ladybug": (arm_ladybug, "ladybug"), "turso": (arm_turso, "pyturso"), "grafeo": (arm_grafeo, "grafeo"),
        "falkordblite": (arm_falkordblite, "falkordblite"), "probe": (arm_probe, "humemdb-probe"),
        "probe-abi3": (arm_probe, "humemdb-probe")}


def main():
    arm = sys.argv[1]
    f, dist = ARMS[arm]
    out = {"arm": arm, "package": dist or "stdlib", "version": md.version(dist) if dist else platform.python_version(),
           "python": platform.python_version(), "implementation": sys.implementation.name,
           "gil_enabled": getattr(sys, "_is_gil_enabled", lambda: True)(), "rows": N, "reps": REPS,
           "measures": {}, "errors": {}}
    f(out)
    json.dump(out, sys.stdout, indent=1, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
