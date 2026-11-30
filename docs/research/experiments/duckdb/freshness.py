"""Freshness of the maintained copy while a writer commits: memories (one million rows), trigger-filled change log.

A writer process commits at a fixed rate. The reader (this process) keeps a DuckDB copy of memories and runs the
analytical query 'mem-agent-kind' every 100 ms for 15 s, in one of two modes:

- catchup: apply everything pending, then query. The answer is current as of the apply; the cost is the apply time.
- interval: apply in the background every 1000 ms; query the copy as it is. Staleness at query time is the age of
  the oldest commit not yet in the copy (0 if none), from the commit time each trigger records.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 --with pyarrow python freshness.py WORKDIR STORE
(STORE: file, the copy in a DuckDB file that syncs each commit; memory, the copy in memory)
(the writer is the same file: freshness.py writer DB TXNS_PER_S ROWS_PER_TXN SECONDS)
"""

import json
import os
import subprocess
import sys
import time

import apsw
import duckdb
import pyarrow as pa

from common import dump, versions
from workload import STATEMENTS

QUERY = next(st["sql"] for st in STATEMENTS if st["id"] == "mem-agent-kind")
COLS = ["id", "agent_id", "session_id", "ts", "kind", "importance", "body"]
TYPES = [pa.int64(), pa.int64(), pa.int64(), pa.int64(), pa.string(), pa.float64(), pa.string()]


def pct(xs, q):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))], 3) if xs else None


def writer(db, rate, rows, seconds):
    s = apsw.Connection(db)
    s.execute("PRAGMA synchronous=NORMAL")
    s.set_busy_timeout(5000)
    nxt = s.execute("SELECT max(id) + 1 FROM memories").fetchall()[0][0]
    lat, start, k = [], time.time(), 0
    while time.time() - start < seconds:
        due = start + k / rate
        if due > time.time():
            time.sleep(due - time.time())
        t = time.perf_counter()
        with s:
            for j in range(rows):
                if j % 2 == 0:
                    s.execute("INSERT INTO memories VALUES (?, ?, ?, ?, 'event', 0.5, 'new memory')",
                              (nxt, nxt % 20, nxt % 20000, 1800000000 + nxt))
                    nxt += 1
                else:
                    s.execute("UPDATE memories SET importance = importance + 0.01 WHERE id = ?", ((nxt * 7919) % nxt,))
        lat.append((time.perf_counter() - t) * 1000)
        k += 1
    took = time.time() - start
    print(json.dumps({"txns": k, "txns_per_s": round(k / took, 1), "commit_p50_ms": pct(lat, 0.5),
                      "commit_p99_ms": pct(lat, 0.99)}))


def to_arrow(rows):
    cols = list(zip(*rows)) if rows else [[] for _ in COLS]
    return pa.table({n: pa.array(c, t) for n, c, t in zip(COLS, cols, TYPES)})


def main(work, store):
    db = os.path.join(work, "store.sqlite")
    s = apsw.Connection(db)
    s.set_busy_timeout(5000)
    s.execute("DROP TABLE IF EXISTS mchanges")
    s.execute("CREATE TABLE mchanges(seq INTEGER PRIMARY KEY AUTOINCREMENT, op TEXT, id INTEGER, at REAL)")
    for op, ref, ev in (("I", "new", "INSERT"), ("U", "new", "UPDATE"), ("D", "old", "DELETE")):
        s.execute(f"CREATE TRIGGER IF NOT EXISTS m_{op} AFTER {ev} ON memories BEGIN INSERT INTO mchanges(op, id, at) "
                  f"VALUES ('{op}', {ref}.id, unixepoch('now', 'subsec')); END")
    path = os.path.join(work, "memories_copy.duckdb") if store == "file" else ":memory:"
    d = duckdb.connect(path, config={"threads": 4, "memory_limit": "2GB"})
    d.execute("DROP TABLE IF EXISTS memories")
    with s:
        d.register("snap", to_arrow(s.execute("SELECT * FROM memories").fetchall()))
        start_seq = s.execute("SELECT coalesce(max(seq), 0) FROM mchanges").fetchall()[0][0]
    d.execute("CREATE TABLE memories AS SELECT * FROM snap")
    d.unregister("snap")
    applied = [start_seq]

    def apply():
        t = time.perf_counter()
        with s:
            last = s.execute("SELECT coalesce(max(seq), ?) FROM mchanges", (applied[0],)).fetchall()[0][0]
            ids = [i for (i,) in s.execute("SELECT DISTINCT id FROM mchanges WHERE seq > ? AND seq <= ?",
                                           (applied[0], last)).fetchall()]
            rows = s.execute("SELECT * FROM memories WHERE id IN (SELECT id FROM mchanges WHERE seq > ? AND seq <= ?)",
                             (applied[0], last)).fetchall()
        if ids:
            d.register("gone", pa.table({"id": pa.array(ids, pa.int64())}))
            d.register("new", to_arrow(rows))
            d.execute("BEGIN")
            d.execute("DELETE FROM memories WHERE id IN (SELECT id FROM gone)")
            d.execute("INSERT INTO memories SELECT * FROM new")
            d.execute("COMMIT")
        applied[0] = last
        return (time.perf_counter() - t) * 1000, len(ids)

    def staleness():
        r = s.execute("SELECT min(at) FROM mchanges WHERE seq > ?", (applied[0],)).fetchall()[0][0]
        return 0.0 if r is None else max(0.0, (time.time() - r) * 1000)

    out = {"versions": versions(), "query": "mem-agent-kind", "store": store, "runs": []}
    t = time.perf_counter()
    s.execute(QUERY).fetchall()
    out["sqlite_query_ms_idle"] = round((time.perf_counter() - t) * 1000, 2)
    for rate, rows in ((50, 1), (500, 10)):
        base = subprocess.run([sys.executable, __file__, "writer", db, str(rate), str(rows), "10"],
                              capture_output=True, text=True, check=True)
        out["runs"].append({"mode": "writer alone", "rate": rate, "rows": rows, "writer": json.loads(base.stdout)})
        apply()
        for mode in ("catchup", "interval"):
            w = subprocess.Popen([sys.executable, __file__, "writer", db, str(rate), str(rows), "15"],
                                 stdout=subprocess.PIPE, text=True)
            time.sleep(0.5)
            catch, pend, qms, stale, sq_ms = [], [], [], [], []
            last_apply, t_end, i = time.time(), time.time() + 14, 0
            while time.time() < t_end:
                if mode == "catchup":
                    a, n = apply()
                    catch.append(a)
                    pend.append(n)
                elif time.time() - last_apply >= 1.0:
                    a, n = apply()
                    catch.append(a)
                    pend.append(n)
                    last_apply = time.time()
                stale.append(staleness())
                t = time.perf_counter()
                d.execute(QUERY).fetchall()
                qms.append((time.perf_counter() - t) * 1000)
                if i % 10 == 0:
                    t = time.perf_counter()
                    s.execute(QUERY).fetchall()
                    sq_ms.append((time.perf_counter() - t) * 1000)
                i += 1
                time.sleep(0.1)
            wres = json.loads(w.communicate()[0])
            rec = {"mode": mode, "rate": rate, "rows": rows, "writer": wres, "queries": len(qms),
                   "apply_ms": {"p50": pct(catch, 0.5), "p95": pct(catch, 0.95), "max": pct(catch, 1.0)},
                   "changed_rows_per_apply": {"p50": pct(pend, 0.5), "max": pct(pend, 1.0)},
                   "staleness_ms_at_query": {"p50": pct(stale, 0.5), "p95": pct(stale, 0.95), "max": pct(stale, 1.0)},
                   "duckdb_query_ms_p50": pct(qms, 0.5), "sqlite_query_ms_p50_under_writes": pct(sq_ms, 0.5),
                   "log_rows_left": s.execute("SELECT count(*) FROM mchanges WHERE seq > ?",
                                              (applied[0],)).fetchall()[0][0]}
            print(rec, flush=True)
            out["runs"].append(rec)
            apply()
    a = s.execute("SELECT count(*), round(sum(importance), 2) FROM memories").fetchall()[0]
    b = d.execute("SELECT count(*), round(sum(importance), 2) FROM memories").fetchall()[0]
    out["equal_after"] = [list(a), list(b), tuple(a) == tuple(b)]
    out["median_query_note"] = "statistics over all queries of a run; apply_ms is the catch-up cost the query waited for"
    dump(os.path.join(work, f"freshness-{store}.json"), out)


if __name__ == "__main__":
    if sys.argv[1] == "writer":
        writer(sys.argv[2], float(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5]))
    else:
        main(sys.argv[1], sys.argv[2])
