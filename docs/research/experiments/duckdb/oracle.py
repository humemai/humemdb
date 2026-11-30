"""The routing oracle: every statement of workload.py on SQLite (the store) and on DuckDB (the copy), same process.

Per statement and engine: median latency, peak resident memory above the start, bytes read through the kernel,
and a checksum of the answer (both engines must agree). Per statement also SQLite's plan (EXPLAIN QUERY PLAN) with
two crude size estimates from sqlite_stat1, and how long getting the plan takes (the decision time of a cost rule).
Last, short write transactions on both engines.

DuckDB never opens the SQLite file here, so one process holding both is safe (docs/research/analytics-path.md).

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 python oracle.py WORKDIR [ID ...]
"""

import os
import re
import statistics
import sys
import time

import apsw
import duckdb

from common import dump, measure, rss_bytes, same_answer, versions, duck_config
from workload import STATEMENTS

TABLES = ["lineitem", "orders", "customer", "part", "supplier", "nation", "region", "memories", "person", "knows"]
WORDS = {"on", "where", "join", "left", "group", "order", "limit", "and", "inner", "outer", "using", "cross"}


def table_rows(s):
    rows = {}
    for tbl, stat in s.execute("SELECT tbl, stat FROM sqlite_stat1").fetchall():
        rows[tbl] = max(rows.get(tbl, 0), int(stat.split()[0]))
    return rows


def eq_rows(s):
    """Average rows per equality on the leading column of each index, from sqlite_stat1."""
    out = {}
    for idx, stat in s.execute("SELECT idx, stat FROM sqlite_stat1 WHERE idx IS NOT NULL").fetchall():
        parts = stat.split()
        if len(parts) > 1:
            out[idx] = int(parts[1])
    return out


def aliases(sql):
    out = {}
    for t in TABLES:
        out[t] = t
        for m in re.finditer(rf"\b{t}\s+(?:AS\s+)?([A-Za-z_]\w*)", sql, re.I):
            if m.group(1).lower() not in WORDS:
                out[m.group(1)] = t
    return out


def plan_estimate(plan, sql, nrows, eqrows):
    """scan_rows: rows of every full SCAN of a stored table. loop_rows: rows a nested-loop plan visits, multiplying
    the rows per loop at each level (SCAN = table rows, SEARCH on a key = 1 or the index's rows per key, a range
    SEARCH = a quarter of the table). Recursive CTEs and subqueries count once: SQLite gives no estimate for them."""
    names = aliases(sql)
    children = {}
    for nid, parent, _, detail in plan:
        children.setdefault(parent, []).append((nid, detail))
    scan_rows = 0

    def loop_cost(parent):
        nonlocal scan_rows
        total, outer = 0, 1
        for nid, detail in children.get(parent, []):
            m = re.match(r"(SCAN|SEARCH) (\w+)", detail)
            sub = loop_cost(nid)
            if not m or names.get(m.group(2)) is None:
                total += sub
                continue
            table = names[m.group(2)]
            n = nrows.get(table, 1)
            if m.group(1) == "SCAN":
                per = n
                scan_rows += n
            elif "rowid=?" in detail or re.search(r"PRIMARY KEY", detail):
                per = 1
            elif re.search(r"\(\w+=\?", detail):
                idx = re.search(r"INDEX (\w+)", detail)
                per = eqrows.get(idx.group(1), 1) if idx else 1
            else:
                per = max(1, n // 4)
            outer *= per
            total += outer + sub
        return total

    loop = loop_cost(0)
    return scan_rows, loop


def main(work, only):
    sq, du = os.path.join(work, "store.sqlite"), os.path.join(work, "copy.duckdb")
    s = apsw.Connection(sq)
    d = duckdb.connect(du, read_only=True, config=duck_config("4GB"))
    nrows, eqrows = table_rows(s), eq_rows(s)
    out = {"versions": versions(), "threads": duck_config()["threads"], "statements": [], "rss_mib_start": round(rss_bytes() / 2**20)}
    for st in STATEMENTS:
        if only and st["id"] not in only:
            continue
        sql = st["sql"]
        plan = s.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
        ts = []
        for _ in range(20):
            t = time.perf_counter()
            p = s.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
            plan_estimate(p, sql, nrows, eqrows)
            ts.append((time.perf_counter() - t) * 1000)
        scan_rows, loop_rows = plan_estimate(plan, sql, nrows, eqrows)
        rec = dict(st, plan=[r[3] for r in plan], scan_rows=scan_rows, loop_rows=loop_rows,
                   plan_ms=round(statistics.median(ts), 4))
        apsw.memory_high_water(True)
        rec["sqlite"] = measure(lambda: s.execute(sql).fetchall())
        rec["sqlite"]["sqlite_heap_high_water_mib"] = round(apsw.memory_high_water(True) / 2**20, 1)
        rec["duckdb"] = measure(lambda: d.execute(sql).fetchall())
        rec["same_answer"] = same_answer(rec["sqlite"]["checksum"], rec["duckdb"]["checksum"])
        print(f"{st['id']:20} sqlite {rec['sqlite']['median_ms']:10.3f} ms  duckdb {rec['duckdb']['median_ms']:9.3f} ms"
              f"  same={rec['same_answer']}  scan_rows={scan_rows} loop_rows={loop_rows}", flush=True)
        out["statements"].append(rec)
    out["duckdb_memory_mib"] = round(d.execute("SELECT sum(memory_usage_bytes) FROM duckdb_memory()").fetchall()[0][0]
                                     / 2**20, 1)
    out["rss_mib_end"] = round(rss_bytes() / 2**20)
    d.close()

    # Short write transactions: insert one row and update one row, then commit. The probe tables are dropped first, so a
    # second run on the same files measures the same thing instead of failing on DuckDB's key (timed_study.sh also gives
    # every arm a fresh copy of the files).
    txn = {}
    s.execute("DROP TABLE IF EXISTS probe")
    for sync in ("NORMAL", "FULL"):
        s.execute(f"PRAGMA synchronous={sync}")
        s.execute("CREATE TABLE IF NOT EXISTS probe(id INTEGER PRIMARY KEY, v INTEGER, body TEXT)")
        times = []
        for i in range(500):
            t = time.perf_counter()
            with s:
                s.execute("INSERT INTO probe(v, body) VALUES (?, ?)", (i, "x" * 200))
                s.execute("UPDATE probe SET v = v + 1 WHERE id = ?", (1 + i // 2,))
            times.append((time.perf_counter() - t) * 1000)
        txn[f"sqlite_wal_{sync.lower()}"] = {"median_ms": round(statistics.median(times), 4),
                                             "p99_ms": round(sorted(times)[int(0.99 * len(times))], 4)}
    w = duckdb.connect(du, config=duck_config("4GB"))
    w.execute("DROP TABLE IF EXISTS probe")
    w.execute("CREATE TABLE probe(id BIGINT PRIMARY KEY, v BIGINT, body VARCHAR)")
    times = []
    for i in range(500):
        t = time.perf_counter()
        w.execute("BEGIN")
        w.execute("INSERT INTO probe VALUES (?, ?, ?)", [i + 1, i, "x" * 200])
        w.execute("UPDATE probe SET v = v + 1 WHERE id = ?", [1 + i // 2])
        w.execute("COMMIT")
        times.append((time.perf_counter() - t) * 1000)
    txn["duckdb_file"] = {"median_ms": round(statistics.median(times), 4),
                          "p99_ms": round(sorted(times)[int(0.99 * len(times))], 4)}
    w.close()
    out["short_transactions"] = txn
    print(txn)
    dump(os.path.join(work, "oracle.json"), out)


if __name__ == "__main__":
    main(sys.argv[1], set(sys.argv[2:]))
