"""What the Python binding costs per call and per value, against `sqlite3`, in one process (#161).

    uv run --no-project -p 3.14 --with <wheel> --with pyarrow==26.0.1 python -I bench.py [steps|targets|all]

Untimed screening: run it where other work may run, on pinned cores, and read the ratios (both
bindings run in the same process, interleaved), not the microseconds. The official timed run is
the one of the issue, on a quiet lane. Every figure is the median of REPS repetitions after one
warm-up, on in-memory data: N rows of (id, a, b, s) = (i, i % 97, i * 0.5, 't' || i), the rows of
docs/research/experiments/python-binding/bench.py.

`targets` measures the targets of docs/research/python-binding.md (measurement plan); `steps`
measures the pieces of one call, so that the cost of a call can be read as a sum:

  call_ro      conn.in_transaction: a call that takes and gives back the interpreter lock, one mutex
  cursor       conn.cursor(): one object made
  exec_lit     cur.execute("select 1"), the same cursor again: engine, no parameter, no new cursor
  exec_param   cur.execute("select ?", (i,)): the same, with one parameter
  conn_exec    conn.execute("select ?", (i,)): a new cursor each call
  trivial      conn.execute("select ?", (i,)).fetchone(): the fixed cost of a query
  lookup       a key lookup of three columns, fetchone()
  cypher_*     the same through conn.cypher(...), the compiled program cached
"""

import gc
import json
import os
import platform
import sqlite3
import statistics
import sys
import time

import humemdb

N = int(os.environ.get("BENCH_ROWS", "200000"))
REPS = int(os.environ.get("BENCH_REPS", "9"))
LOOKUP_SQL = "select a, b, s from m where id = ?"
ALL_SQL = "select id, a, b, s from m"
LOOKUP_CYPHER = "MATCH (m:M) WHERE m.id = $id RETURN m.a, m.b, m.s"
ALL_CYPHER = "MATCH (m:M) RETURN m.id, m.a, m.b, m.s"
NODES_CYPHER = "MATCH (m:M) RETURN m"
MAPPING = {
    "nodes": [{"table": "m", "labels": ["M"], "key": ["id"],
               "properties": {"id": "integer", "a": "integer", "b": "float", "s": "string"}}]
}


def rows():
    return ((i, i % 97, i * 0.5, "t%d" % i) for i in range(N))


def median_s(f, reps=REPS):
    f()
    xs = []
    for _ in range(reps):
        gc.collect()
        t = time.perf_counter()
        f()
        xs.append(time.perf_counter() - t)
    return statistics.median(xs)


def per_call_us(call):
    """One call, timed over many calls; the count makes one repetition take about 0.2 s."""
    t = time.perf_counter()
    for i in range(50):
        call(i)
    one = (time.perf_counter() - t) / 50
    k = max(200, min(100_000, int(0.2 / max(one, 1e-9))))

    def run():
        for i in range(k):
            call(i * 7919 % N)

    return median_s(run) / k * 1e6


def bulk_ms(f, count=len):
    got = count(f())
    assert got == N, "expected %d rows, got %d" % (N, got)
    return median_s(f, max(3, REPS - 3)) * 1e3


def setup():
    lite = sqlite3.connect(":memory:")
    lite.execute("create table m(id integer primary key, a integer, b real, s text)")
    lite.executemany("insert into m values (?,?,?,?)", rows())
    lite.commit()
    hdb = humemdb.connect(":memory:", mapping=MAPPING)
    hdb.executescript("create table m(id integer primary key, a integer, b real, s text)")
    with hdb.transaction():
        hdb.executemany("insert into m values (?,?,?,?)", rows())
    return lite, hdb


def check(lite, hdb):
    want = (5 % 97, 2.5, "t5")
    assert tuple(lite.execute(LOOKUP_SQL, (5,)).fetchone()) == want
    assert tuple(hdb.execute(LOOKUP_SQL, (5,)).fetchone()) == want
    assert tuple(hdb.cypher(LOOKUP_CYPHER, {"id": 5}).single().values()) == want
    assert hdb.execute("select count(*) from m").fetchone() == (N,)


def steps(lite, hdb, out):
    cur = hdb.cursor()
    # a sqlite3 cursor keeps its statement in use until it runs another, and a statement in use
    # is not taken from the connection's cache: the cursors that are held run on a connection of
    # their own, so that the calls that make a new cursor each time find their statements (#161)
    lite_held = sqlite3.connect(":memory:")
    lcur = lite_held.cursor()
    s = out["steps"] = {}
    s["call_ro"] = per_call_us(lambda i: hdb.in_transaction)
    s["cursor"] = per_call_us(lambda i: hdb.cursor())
    s["sqlite3.cursor"] = per_call_us(lambda i: lite.cursor())
    s["exec_lit"] = per_call_us(lambda i: cur.execute("select 1"))
    s["sqlite3.exec_lit"] = per_call_us(lambda i: lcur.execute("select 1"))
    s["exec_param"] = per_call_us(lambda i: cur.execute("select ?", (i,)))
    s["sqlite3.exec_param"] = per_call_us(lambda i: lcur.execute("select ?", (i,)))
    s["conn_exec"] = per_call_us(lambda i: hdb.execute("select ?", (i,)))
    s["sqlite3.conn_exec"] = per_call_us(lambda i: lite.execute("select ?", (i,)))
    s["trivial"] = per_call_us(lambda i: hdb.execute("select ?", (i,)).fetchone())
    s["sqlite3.trivial"] = per_call_us(lambda i: lite.execute("select ?", (i,)).fetchone())
    s["lookup"] = per_call_us(lambda i: hdb.execute(LOOKUP_SQL, (i,)).fetchone())
    s["sqlite3.lookup"] = per_call_us(lambda i: lite.execute(LOOKUP_SQL, (i,)).fetchone())
    s["cypher_trivial"] = per_call_us(lambda i: hdb.cypher("RETURN $x AS x", {"x": i}).single())
    s["cypher_lookup"] = per_call_us(lambda i: hdb.cypher(LOOKUP_CYPHER, {"id": i}).single())
    s["cypher_lookup_kw"] = per_call_us(lambda i: hdb.cypher(LOOKUP_CYPHER, id=i).single())


def targets(lite, hdb, out):
    t = out["targets"] = {}
    t["fetchall_ms"] = bulk_ms(lambda: hdb.execute(ALL_SQL).fetchall())
    t["sqlite3.fetchall_ms"] = bulk_ms(lambda: lite.execute(ALL_SQL).fetchall())
    t["cypher_rows_ms"] = bulk_ms(lambda: hdb.cypher(ALL_CYPHER).data())
    t["nodes_ms"] = bulk_ms(lambda: hdb.cypher(NODES_CYPHER).data())
    try:
        import pyarrow as pa

        t["arrow_ms"] = bulk_ms(lambda: pa.table(hdb.execute(ALL_SQL)), count=lambda x: x.num_rows)
        t["cypher_arrow_ms"] = bulk_ms(lambda: pa.table(hdb.cypher(ALL_CYPHER)), count=lambda x: x.num_rows)
    except ImportError:
        pass
    t["rows_ratio_vs_sqlite3"] = t["fetchall_ms"] / t["sqlite3.fetchall_ms"]
    t["nodes_ratio_vs_tuple_row"] = t["nodes_ms"] / t["fetchall_ms"]
    if "arrow_ms" in t:
        t["arrow_ratio_vs_tuple"] = t["arrow_ms"] / t["fetchall_ms"]


def main():
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    lite, hdb = setup()
    check(lite, hdb)
    out = {"python": platform.python_version(), "humemdb_sqlite": humemdb.sqlite_version,
           "sqlite3_sqlite": sqlite3.sqlite_version, "rows": N, "reps": REPS}
    if which in ("steps", "all"):
        steps(lite, hdb, out)
    if which in ("targets", "all"):
        targets(lite, hdb, out)
    json.dump(out, sys.stdout, indent=1, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
