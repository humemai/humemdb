"""Timed Ctrl-C figure of the Python binding (#468): how long after the signal does a long statement stop.

    uv run --no-project -p 3.14 --with <wheel> python -I ctrlc.py OUT.json [REPS]

The statement never ends by itself (a recursive count), so every repetition is cut by the signal. A
timer thread raises Ctrl-C (`_thread.interrupt_main`) one second in; the figure is the time from that
call to the `KeyboardInterrupt` reaching the caller, in milliseconds, wall clock. Two shapes, both
on an in-memory connection: a plain statement, and the same inside a transaction block (which rolls
back). After each stop the connection must answer `SELECT 1`. The rule is in
docs/research/python-binding.md (measurement plan): the stop is within 100 ms.
"""

import _thread
import json
import platform
import statistics
import sys
import threading
import time

import humemdb

FOREVER = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"
out = sys.argv[1]
reps = int(sys.argv[2]) if len(sys.argv) > 2 else 100


def once(conn, in_block):
    fired = []

    def fire():
        fired.append(time.perf_counter())
        _thread.interrupt_main()

    timer = threading.Timer(1.0, fire)
    timer.start()
    stopped = None
    try:
        if in_block:
            with conn.transaction():
                conn.execute("INSERT INTO t VALUES (1)")
                conn.execute(FOREVER).fetchone()
        else:
            conn.execute(FOREVER).fetchone()
    except KeyboardInterrupt:
        stopped = time.perf_counter()
    timer.join()
    if stopped is None or not fired:
        return None  # the statement ended without the signal, or the signal never came: not a figure
    assert conn.execute("SELECT 1").fetchone() == (1,)
    return (stopped - fired[0]) * 1000


res = {}
conn = humemdb.connect(":memory:")
conn.execute("CREATE TABLE t(x INTEGER)")
once(conn, False)  # warm-up, not kept
for name, in_block in (("statement", False), ("transaction_block", True)):
    ms, bad = [], 0
    for _ in range(reps):
        v = once(conn, in_block)
        if v is None:
            bad += 1
        else:
            ms.append(v)
    ms.sort()
    res[name] = {
        "n": len(ms),
        "no_figure": bad,
        "p50_ms": statistics.median(ms) if ms else None,
        "p99_ms": ms[int(len(ms) * 0.99)] if ms else None,
        "max_ms": ms[-1] if ms else None,
        "ms": ms,
    }
assert conn.execute("SELECT count(*) FROM t").fetchone() == (0,), "the block did not roll back"
report = {
    "humemdb_sqlite": humemdb.sqlite_version,
    "python": sys.version.split()[0],
    "gil_enabled": getattr(sys, "_is_gil_enabled", lambda: True)(),
    "platform": platform.platform(),
    "reps": reps,
    "results": res,
}
json.dump(report, open(out, "w"), indent=1)
for k, v in res.items():
    print(k, {a: b for a, b in v.items() if a != "ms"})
