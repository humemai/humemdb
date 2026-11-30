"""The maintained copy on a large table: TPC-H lineitem (6 million rows at SF1).

1. Initial copy through the store's own SQLite connection (rows -> Arrow -> DuckDB), batches of 100,000 rows.
2. A trigger-filled change log on lineitem; the writer's transaction time with and without the triggers.
3. Apply: read the log and the changed rows in one SQLite read transaction, then delete and insert them in one
   DuckDB transaction. Batches of 1, 100, 10,000 and 100,000 changes (a third inserts, updates, deletes each),
   without an index on the copy's key and with one. Then CHECKPOINT, file sizes, memory, and an equality check.

DuckDB never opens the SQLite file. Python bounds the cost of a Rust implementation loosely, from above.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 --with pyarrow python copy_apply.py WORKDIR
"""

import os
import random
import statistics
import sys
import time

import apsw
import duckdb
import pyarrow as pa

from common import PeakRss, dump, file_mib, rss_bytes, versions

random.seed(7)
COLS = None


def arrow(rows, names, types):
    cols = list(zip(*rows)) if rows else [[] for _ in names]
    return pa.table({n: pa.array(c, t) for n, c, t in zip(names, cols, types)})


def main(work):
    sq, du = os.path.join(work, "store.sqlite"), os.path.join(work, "lineitem_copy.duckdb")
    for f in (du, du + ".wal"):
        if os.path.exists(f):
            os.remove(f)
    s = apsw.Connection(sq)
    s.execute("PRAGMA synchronous=NORMAL")
    s.set_busy_timeout(5000)
    info = s.execute("PRAGMA table_info(lineitem)").fetchall()
    names = [r[1] for r in info]
    pmap = {"INTEGER": pa.int64(), "REAL": pa.float64(), "TEXT": pa.string()}
    types = [pmap[r[2]] for r in info]
    dmap = {"INTEGER": "BIGINT", "REAL": "DOUBLE", "TEXT": "VARCHAR"}
    out = {"versions": versions(), "rss_mib_start": round(rss_bytes() / 2**20)}


    ins_cols = ", ".join(names[1:])
    marks = ", ".join("?" * (len(names) - 1))
    max_rid = s.execute("SELECT max(l_rid) FROM lineitem").fetchall()[0][0]
    template = s.execute("SELECT * FROM lineitem WHERE l_rid = 1").fetchall()[0][1:]

    def write_batch(n):
        nonlocal max_rid
        with s:
            for k in range(n):
                op = k % 3
                if op == 0:
                    s.execute(f"INSERT INTO lineitem({ins_cols}) VALUES ({marks})", template)
                    max_rid += 1
                elif op == 1:
                    s.execute("UPDATE lineitem SET l_quantity = l_quantity + 1 WHERE l_rid = ?",
                              (random.randrange(1, max_rid),))
                else:
                    s.execute("DELETE FROM lineitem WHERE l_rid = ?", (random.randrange(1, max_rid),))

    # Writer cost of the triggers on this table.
    trig = ["CREATE TRIGGER li_i AFTER INSERT ON lineitem BEGIN INSERT INTO changes(op, rid) VALUES ('I', new.l_rid); END",
            "CREATE TRIGGER li_u AFTER UPDATE ON lineitem BEGIN INSERT INTO changes(op, rid) VALUES ('U', new.l_rid); END",
            "CREATE TRIGGER li_d AFTER DELETE ON lineitem BEGIN INSERT INTO changes(op, rid) VALUES ('D', old.l_rid); END"]
    for name in ("li_i", "li_u", "li_d"):
        s.execute(f"DROP TRIGGER IF EXISTS {name}")
    s.execute("DROP TABLE IF EXISTS changes")
    s.execute("CREATE TABLE changes(seq INTEGER PRIMARY KEY AUTOINCREMENT, op TEXT NOT NULL, rid INTEGER NOT NULL)")
    writer = {}
    for with_triggers in (False, True):
        if with_triggers:
            for t_sql in trig:
                s.execute(t_sql)
        for per_txn, txns in ((1, 300), (100, 30), (10_000, 3)):
            times = []
            for _ in range(txns):
                t = time.perf_counter()
                write_batch(per_txn)
                times.append((time.perf_counter() - t) * 1000)
            writer[f"{'triggers' if with_triggers else 'none'}_{per_txn}"] = round(statistics.median(times), 4)
    out["writer_txn_median_ms"] = writer
    s.execute("DELETE FROM changes")

    # The copy starts here, after the writer measurements, so the log covers every later change.
    d = duckdb.connect(du, config={"threads": 4, "memory_limit": "4GB"})
    d.execute(f"CREATE TABLE lineitem({', '.join(f'{n} {dmap[r[2]]}' for n, r in zip(names, info))})")
    with PeakRss() as p:
        t = time.perf_counter()
        with s:  # one read transaction: one state of the table
            cur = s.execute("SELECT * FROM lineitem")
            while True:
                rows = cur.fetchmany(100_000) if hasattr(cur, "fetchmany") else None
                if rows is None:
                    rows = []
                    for r in cur:
                        rows.append(r)
                        if len(rows) == 100_000:
                            break
                if not rows:
                    break
                batch = arrow(rows, names, types)
                d.register("batch", batch)
                d.execute("INSERT INTO lineitem SELECT * FROM batch")
                d.unregister("batch")
        d.execute("CHECKPOINT")
        out["initial_copy_ms"] = round((time.perf_counter() - t) * 1000)
    out["initial_copy_peak_rss_delta_mib"] = round(p.delta_mib)
    out["copy_rows"] = d.execute("SELECT count(*) FROM lineitem").fetchall()[0][0]
    out["copy_size_mib"] = file_mib(du, du + ".wal")
    out["rss_mib_after_copy"] = round(rss_bytes() / 2**20)
    print(out, flush=True)

    def apply(target):
        t0 = time.perf_counter()
        with s:  # one SQLite read transaction for the log and the rows
            last = s.execute("SELECT max(seq) FROM changes").fetchall()[0][0]
            gone = [r for (r,) in s.execute("SELECT DISTINCT rid FROM changes WHERE seq <= ?", (last,)).fetchall()]
            rows = s.execute("SELECT * FROM lineitem WHERE l_rid IN (SELECT rid FROM changes WHERE seq <= ?)",
                             (last,)).fetchall()
        t1 = time.perf_counter()
        d.register("gone", pa.table({"rid": pa.array(gone, pa.int64())}))
        d.register("new", arrow(rows, names, types))
        d.execute("BEGIN")
        d.execute(f"DELETE FROM {target} WHERE l_rid IN (SELECT rid FROM gone)")
        d.execute(f"INSERT INTO {target} SELECT * FROM new")
        d.execute("COMMIT")
        d.unregister("gone")
        d.unregister("new")
        t2 = time.perf_counter()
        with s:
            s.execute("DELETE FROM changes WHERE seq <= ?", (last,))
        t3 = time.perf_counter()
        return (t1 - t0) * 1000, (t2 - t1) * 1000, (t3 - t2) * 1000

    def equal(target):
        a = s.execute("SELECT count(*), round(sum(l_quantity), 3), sum(l_rid) FROM lineitem").fetchall()[0]
        b = d.execute(f"SELECT count(*), round(sum(l_quantity), 3), sum(l_rid) FROM {target}").fetchall()[0]
        return [list(a), [int(b[0]), float(b[1]), int(b[2])], tuple(a) == (b[0], b[1], b[2])]

    applies = {}
    for variant, target in (("no_index", "lineitem"), ("index", "lineitem"), ("memory_no_index", "m.lineitem")):
        if variant == "index":
            t = time.perf_counter()
            d.execute("CREATE UNIQUE INDEX lineitem_rid ON lineitem(l_rid)")
            out["copy_index_build_ms"] = round((time.perf_counter() - t) * 1000)
        if variant == "memory_no_index":
            t = time.perf_counter()
            d.execute("CHECKPOINT")
            out["checkpoint_ms"] = round((time.perf_counter() - t) * 1000)
            out["copy_size_mib_end"] = file_mib(du, du + ".wal")
            out["equal_after_file"] = equal("lineitem")
            rss0 = rss_bytes()
            t = time.perf_counter()
            d.execute("ATTACH ':memory:' AS m")
            d.execute("CREATE TABLE m.lineitem AS SELECT * FROM lineitem")
            out["memory_copy_ms"] = round((time.perf_counter() - t) * 1000)
            out["memory_copy_rss_delta_mib"] = round((rss_bytes() - rss0) / 2**20)
        for n in (1, 100, 10_000, 100_000):
            reads, dk, trunc, peaks = [], [], [], []
            for _ in range(3):
                write_batch(n)
                with PeakRss() as p:
                    r, a, tr = apply(target)
                reads.append(r)
                dk.append(a)
                trunc.append(tr)
                peaks.append(p.delta_mib)
            key = f"{variant}_{n}"
            applies[key] = {"read_sqlite_ms": round(statistics.median(reads), 2),
                            "duckdb_txn_ms": round(statistics.median(dk), 2),
                            "truncate_log_ms": round(statistics.median(trunc), 2),
                            "total_ms": round(statistics.median([x + y + z for x, y, z in zip(reads, dk, trunc)]), 2),
                            "peak_rss_delta_mib": round(max(peaks), 1)}
            print(key, applies[key], flush=True)
    out["apply"] = applies
    out["equal_after_memory"] = equal("m.lineitem")
    out["duckdb_memory_mib"] = round(d.execute("SELECT sum(memory_usage_bytes) FROM duckdb_memory()").fetchall()[0][0]
                                     / 2**20, 1)
    out["rss_mib_end"] = round(rss_bytes() / 2**20)
    print(out, flush=True)
    dump(os.path.join(work, "copy.json"), out)


if __name__ == "__main__":
    main(sys.argv[1])
