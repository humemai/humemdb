"""Cost of the exact `avg` of an INTEGER column against DuckDB's `avg` over 10M rows (humemai/humemdb#678): one claim, prints JSON lines.

The router asks the copy for an exact sum, one division and a guard where SQLite's `avg(x)` is meant; this
measures that form against plain `avg(x)` and plain `sum(x)`, for the whole table and for 1,000 groups, at 1
and 4 threads. The data is deterministic. A first part checks, on the first 1,000,000 rows, that the form gives
SQLite's bits.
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

ROWS = int(os.environ.get("AVGINT_ROWS", "10000000"))  # a smoke run sets it small; the claim never does
CHECK_ROWS = min(1_000_000, ROWS)
REPEATS = 7
FIT = "(count(x) = 0 OR CAST(count(x) AS HUGEINT) * greatest(CAST(max(x) AS HUGEINT), -CAST(min(x) AS HUGEINT)) <= 9223372036854775807)"
FORMS = {
    "sum": "sum(x)",
    "avg": "avg(x)",
    "guard": FIT,
    "router_avg": f"(CASE WHEN {FIT} THEN CAST(CAST(sum(x) AS BIGINT) AS DOUBLE) / count(x) ELSE error('no') END)",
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
# values from -5e8 to 5e8 (10M of them fit in 64 bits, so the guard passes), 1% NULL, 1,000 groups
con.execute(
    f"""CREATE TABLE t AS SELECT i AS id, i % 1000 AS g,
        CASE WHEN hash(i) % 100 = 0 THEN NULL
             ELSE (hash(i) % 1000000001)::BIGINT - 500000000 END::BIGINT AS x
        FROM range({ROWS}) r(i)"""
)
emit(
    kind="data",
    rows=con.execute("SELECT count(*) FROM t").fetchone()[0],
    non_null=con.execute("SELECT count(x) FROM t").fetchone()[0],
)

# the form gives SQLite's bits
lite = sqlite3.connect(":memory:")
lite.execute("CREATE TABLE t (id INTEGER, g INTEGER, x INTEGER)")
lite.executemany(
    "INSERT INTO t VALUES (?, ?, ?)",
    con.execute(f"SELECT id, g, x FROM t WHERE id < {CHECK_ROWS} ORDER BY id").fetchall(),
)
want = lite.execute("SELECT avg(x) FROM t").fetchone()
got = con.execute(f"SELECT {FORMS['router_avg']} FROM t WHERE id < {CHECK_ROWS}").fetchone()
plain = con.execute(f"SELECT avg(x) FROM t WHERE id < {CHECK_ROWS}").fetchone()
emit(
    kind="check",
    rows=CHECK_ROWS,
    router_avg_same_bits=bits(want[0]) == bits(got[0]),
    plain_avg_same_bits=bits(want[0]) == bits(plain[0]),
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
