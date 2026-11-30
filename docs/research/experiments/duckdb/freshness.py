"""Freshness of the maintained copy while a writer commits: memories (one million rows), trigger-filled change log.

A writer process commits at a fixed rate. The reader (this process) keeps a DuckDB copy of memories and runs the
analytical query 'mem-agent-kind' every 100 ms for 14 s, in one of two arms:

- catchup: apply everything pending, then query. The answer is current as of the apply; the query waits for it.
- background: a thread of this process applies the change log once a second, on its own SQLite connection and DuckDB
  cursor; the query reads the copy as it is and waits for nothing.

Staleness at query time is the age of the oldest commit not yet in the copy (0 if none), from the commit time each
trigger records, read just before the query runs. Each query reports its end-to-end time first (query in, rows out as
Python tuples), then its parts: the catch-up it waited for, DuckDB's execution, and turning the result into rows.
Routing and translation are not in this path (the route is fixed, and the statement is written once in a dialect both
engines read), so they are recorded as null. Each arm also reports the writer's commit latency while the apply runs,
the bytes and SQLite pages the reader read, and the run reports the reader's peak RSS, the file sizes and the load time
of the copy.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 --with pyarrow python freshness.py WORKDIR STORE [ORDER]
(STORE: file, the copy in a DuckDB file that syncs each commit; memory, the copy in memory. ORDER: the arms, default
catchup,background; a timed study alternates it between repetitions.)
(the writer is the same file: freshness.py writer DB TXNS_PER_S ROWS_PER_TXN SECONDS)
"""

import json
import os
import resource
import subprocess
import sys
import threading
import time

import apsw
import duckdb
import pyarrow as pa

from common import duck_config, dump, file_mib, proc_io, versions
from workload import STATEMENTS

QUERY = next(st["sql"] for st in STATEMENTS if st["id"] == "mem-agent-kind")
COLS = ["id", "agent_id", "session_id", "ts", "kind", "importance", "body"]
TYPES = [pa.int64(), pa.int64(), pa.int64(), pa.int64(), pa.string(), pa.float64(), pa.string()]
ARMS = ("catchup", "background")


def pct(xs, q):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))], 3) if xs else None


def spread(xs):
    return {"p50": pct(xs, 0.5), "p95": pct(xs, 0.95), "max": pct(xs, 1.0)}


def peak_rss_mib():
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def misses(conn):
    return conn.status(apsw.SQLITE_DBSTATUS_CACHE_MISS)[0]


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
                      "commit_p95_ms": pct(lat, 0.95), "commit_p99_ms": pct(lat, 0.99), "commit_max_ms": pct(lat, 1.0),
                      "peak_rss_mib": peak_rss_mib()}))


def to_arrow(rows):
    cols = list(zip(*rows)) if rows else [[] for _ in COLS]
    return pa.table({n: pa.array(c, t) for n, c, t in zip(COLS, cols, TYPES)})


def main(work, store, order):
    arms = order.split(",")
    assert sorted(arms) == sorted(ARMS), f"ORDER must name {', '.join(ARMS)} once each"
    db = os.path.join(work, "store.sqlite")
    s = apsw.Connection(db)
    s.set_busy_timeout(5000)
    s.execute("DROP TABLE IF EXISTS mchanges")
    s.execute("CREATE TABLE mchanges(seq INTEGER PRIMARY KEY AUTOINCREMENT, op TEXT, id INTEGER, at REAL)")
    for op, ref, ev in (("I", "new", "INSERT"), ("U", "new", "UPDATE"), ("D", "old", "DELETE")):
        s.execute(f"CREATE TRIGGER IF NOT EXISTS m_{op} AFTER {ev} ON memories BEGIN INSERT INTO mchanges(op, id, at) "
                  f"VALUES ('{op}', {ref}.id, unixepoch('now', 'subsec')); END")
    path = os.path.join(work, "memories_copy.duckdb") if store == "file" else ":memory:"
    cfg = duck_config("2GB")
    d = duckdb.connect(path, config=cfg)
    d.execute("DROP TABLE IF EXISTS memories")
    t = time.perf_counter()
    with s:
        d.register("snap", to_arrow(s.execute("SELECT * FROM memories").fetchall()))
        start_seq = s.execute("SELECT coalesce(max(seq), 0) FROM mchanges").fetchall()[0][0]
    d.execute("CREATE TABLE memories AS SELECT * FROM snap")
    d.unregister("snap")
    load_ms = round((time.perf_counter() - t) * 1000, 1)
    applied = [start_seq]

    def apply(sc, dc):
        """Bring the copy up to the log's end, from SQLite connection sc into DuckDB connection dc."""
        t = time.perf_counter()
        with sc:
            last = sc.execute("SELECT coalesce(max(seq), ?) FROM mchanges", (applied[0],)).fetchall()[0][0]
            ids = [i for (i,) in sc.execute("SELECT DISTINCT id FROM mchanges WHERE seq > ? AND seq <= ?",
                                            (applied[0], last)).fetchall()]
            rows = sc.execute("SELECT * FROM memories WHERE id IN (SELECT id FROM mchanges WHERE seq > ? AND seq <= ?)",
                              (applied[0], last)).fetchall()
        if ids:
            dc.register("gone", pa.table({"id": pa.array(ids, pa.int64())}))
            dc.register("new", to_arrow(rows))
            dc.execute("BEGIN")
            dc.execute("DELETE FROM memories WHERE id IN (SELECT id FROM gone)")
            dc.execute("INSERT INTO memories SELECT * FROM new")
            dc.execute("COMMIT")
        applied[0] = last  # after the commit: a query that starts now sees it
        return (time.perf_counter() - t) * 1000, len(ids)

    def staleness():
        r = s.execute("SELECT min(at) FROM mchanges WHERE seq > ?", (applied[0],)).fetchall()[0][0]
        return 0.0 if r is None else max(0.0, (time.time() - r) * 1000)

    def background(stop, catch, pend, bg_misses):
        sc = apsw.Connection(db)
        sc.set_busy_timeout(5000)
        dc = d.cursor()
        due = time.time()
        while not stop.is_set():
            due += 1.0
            a, n = apply(sc, dc)
            catch.append(a)
            pend.append(n)
            stop.wait(max(0.0, due - time.time()))
        bg_misses.append(misses(sc))
        dc.close()
        sc.close()

    out = {"versions": versions(), "query": "mem-agent-kind", "store": store, "order": arms, "duckdb_config": cfg,
           "copy_load_ms": load_ms, "routing_note": "routing and translation are not in this path: recorded as null",
           "runs": []}
    t = time.perf_counter()
    s.execute(QUERY).fetchall()
    out["sqlite_query_ms_idle"] = round((time.perf_counter() - t) * 1000, 2)
    for rate, rows in ((50, 1), (500, 10)):
        base = subprocess.run([sys.executable, __file__, "writer", db, str(rate), str(rows), "10"],
                              capture_output=True, text=True, check=True)
        out["runs"].append({"mode": "writer alone", "rate": rate, "rows": rows, "writer": json.loads(base.stdout)})
        apply(s, d)
        for mode in arms:
            w = subprocess.Popen([sys.executable, __file__, "writer", db, str(rate), str(rows), "15"],
                                 stdout=subprocess.PIPE, text=True)
            time.sleep(0.5)
            catch, pend, stale, sq_ms, bg_misses = [], [], [], [], []
            e2e, wait, exe, fetch = [], [], [], []
            io0, m0 = proc_io(), misses(s)
            stop = threading.Event()
            bg = None
            if mode == "background":
                bg = threading.Thread(target=background, args=(stop, catch, pend, bg_misses), daemon=True)
                bg.start()
            t_end, i = time.time() + 14, 0
            while time.time() < t_end:
                t0 = time.perf_counter()
                if mode == "catchup":
                    a, n = apply(s, d)
                    catch.append(a)
                    pend.append(n)
                t1 = time.perf_counter()
                stale.append(staleness())  # not timed: the clock restarts below
                t2 = time.perf_counter()
                cur = d.execute(QUERY)
                t3 = time.perf_counter()
                cur.fetchall()
                t4 = time.perf_counter()
                wait.append((t1 - t0) * 1000)
                exe.append((t3 - t2) * 1000)
                fetch.append((t4 - t3) * 1000)
                e2e.append((t1 - t0 + t4 - t2) * 1000)
                if i % 10 == 0:
                    t = time.perf_counter()
                    s.execute(QUERY).fetchall()
                    sq_ms.append((time.perf_counter() - t) * 1000)
                i += 1
                time.sleep(0.1)
            if bg is not None:
                stop.set()
                bg.join()
            io1 = proc_io()
            wres = json.loads(w.communicate()[0])
            rec = {"mode": mode, "rate": rate, "rows": rows, "writer": wres, "queries": len(e2e),
                   "e2e_ms": spread(e2e),
                   "parts_ms_p50": {"routing": None, "catch_up": pct(wait, 0.5), "translation": None,
                                    "execute": pct(exe, 0.5), "rows_to_results": pct(fetch, 0.5)},
                   "parts_ms_p95": {"routing": None, "catch_up": pct(wait, 0.95), "translation": None,
                                    "execute": pct(exe, 0.95), "rows_to_results": pct(fetch, 0.95)},
                   "applies": len(catch), "apply_ms": spread(catch),
                   "changed_rows_per_apply": {"p50": pct(pend, 0.5), "max": pct(pend, 1.0)},
                   "staleness_ms_at_query": spread(stale),
                   "duckdb_query_ms_p50": pct([x + y for x, y in zip(exe, fetch)], 0.5),
                   "sqlite_query_ms_p50_under_writes": pct(sq_ms, 0.5),
                   "read_bytes_mib": round((io1["read_bytes"] - io0["read_bytes"]) / 2**20, 2),
                   "rchar_mib": round((io1["rchar"] - io0["rchar"]) / 2**20, 2),
                   "sqlite_cache_misses": misses(s) - m0 + sum(bg_misses),
                   "log_rows_left": s.execute("SELECT count(*) FROM mchanges WHERE seq > ?",
                                              (applied[0],)).fetchall()[0][0]}
            print(rec, flush=True)
            out["runs"].append(rec)
            apply(s, d)
    a = s.execute("SELECT count(*), round(sum(importance), 2) FROM memories").fetchall()[0]
    b = d.execute("SELECT count(*), round(sum(importance), 2) FROM memories").fetchall()[0]
    out["equal_after"] = [list(a), list(b), tuple(a) == tuple(b)]
    d.execute("CHECKPOINT")
    out["peak_rss_mib"] = peak_rss_mib()
    out["files_mib"] = {"sqlite": file_mib(db, db + "-wal"),
                        "duckdb_copy": file_mib(path, path + ".wal") if store == "file" else None}
    out["median_query_note"] = ("statistics over all queries of a run; e2e_ms is query in to rows out, apply_ms is "
                                "the catch-up cost (the query waits for it in catchup only)")
    dump(os.path.join(work, f"freshness-{store}.json"), out)


if __name__ == "__main__":
    if sys.argv[1] == "writer":
        writer(sys.argv[2], float(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5]))
    else:
        main(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else ",".join(ARMS))
