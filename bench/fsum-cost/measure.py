"""Cost of fsum against sum in DuckDB over 10M REAL rows (humemai/humemdb#678): one claim, prints JSON lines.

The router asks the copy for `nullif(fsum(x), 'NaN'::DOUBLE)` where SQLite's `sum(x)` is meant; this measures
that form against plain `sum(x)`, for the whole table and for 1,000 groups, at 1 and 4 threads. The data is
deterministic. A first part checks, on the first 1,000,000 rows, that the form gives SQLite's bits.
"""

import json
import os
import platform
import sqlite3
import statistics
import struct
import sys
import time

import duckdb

ROWS = int(os.environ.get("FSUM_ROWS", "10000000"))  # a smoke run sets it small; the claim never does
CHECK_ROWS = min(1_000_000, ROWS)
REPEATS = 7
FORMS = {
    "sum": "sum(x)",
    "fsum": "fsum(x)",
    "router_sum": "nullif(fsum(x), 'NaN'::DOUBLE)",
    "avg": "avg(x)",
    "router_avg": "(nullif(fsum(x), 'NaN'::DOUBLE) / count(x))",
}


def emit(**kw):
    print(json.dumps(kw), flush=True)


def bits(v):
    return None if v is None else struct.unpack("<q", struct.pack("<d", v))[0]


con = duckdb.connect()
emit(
    kind="versions",
    duckdb=duckdb.__version__,
    sqlite=sqlite3.sqlite_version,
    python=sys.version.split()[0],
    machine=platform.node(),
)
# magnitudes from 1e-6 to 1e6 in both signs, 1% NULL, 1,000 groups
con.execute(
    f"""CREATE TABLE t AS SELECT i AS id, i % 1000 AS g,
        CASE WHEN hash(i) % 100 = 0 THEN NULL
             ELSE ((hash(i) % 2000000001)::DOUBLE / 1000.0 - 1000000.0) * power(10.0, (hash(i + 7) % 13)::INTEGER - 6) END::DOUBLE AS x
        FROM range({ROWS}) r(i)"""
)
emit(
    kind="data",
    rows=con.execute("SELECT count(*) FROM t").fetchone()[0],
    non_null=con.execute("SELECT count(x) FROM t").fetchone()[0],
)

# the form gives SQLite's bits
lite = sqlite3.connect(":memory:")
lite.execute("CREATE TABLE t (id INTEGER, g INTEGER, x REAL)")
lite.executemany(
    "INSERT INTO t VALUES (?, ?, ?)",
    con.execute(f"SELECT id, g, x FROM t WHERE id < {CHECK_ROWS} ORDER BY id").fetchall(),
)
want = lite.execute("SELECT sum(x), avg(x) FROM t").fetchone()
got = con.execute(f"SELECT {FORMS['router_sum']}, {FORMS['router_avg']} FROM t WHERE id < {CHECK_ROWS}").fetchone()
plain = con.execute(f"SELECT sum(x), avg(x) FROM t WHERE id < {CHECK_ROWS}").fetchone()
emit(
    kind="check",
    rows=CHECK_ROWS,
    router_sum_same_bits=bits(want[0]) == bits(got[0]),
    router_avg_same_bits=bits(want[1]) == bits(got[1]),
    plain_sum_same_bits=bits(want[0]) == bits(plain[0]),
    plain_avg_same_bits=bits(want[1]) == bits(plain[1]),
)

for threads in (1, 4):
    con.execute(f"SET threads = {threads}")
    for shape, sql in (("whole", "SELECT {f} FROM t"), ("grouped", "SELECT g, {f} FROM t GROUP BY g")):
        for name, form in FORMS.items():
            q = sql.format(f=form)
            con.execute(q).fetchall()  # warm up
            ns = []
            for _ in range(REPEATS):
                t0 = time.perf_counter_ns()
                con.execute(q).fetchall()
                ns.append(time.perf_counter_ns() - t0)
            emit(
                kind="time",
                threads=threads,
                shape=shape,
                form=name,
                median_ns=int(statistics.median(ns)),
                min_ns=min(ns),
                ns=ns,
            )
emit(kind="done")
