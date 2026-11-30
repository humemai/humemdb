"""Two more arms, run in a process of their own that never loads another SQLite (so the file's locks are safe):

1. attach: DuckDB reads the SQLite file through its sqlite extension (READ_ONLY), with the threads of `duck_config`. It also stands in for a
   DuckDB scan pulled through HumemDB's own SQLite connection: both step SQLite rows and convert them one at a time.
2. parquet: a periodic snapshot. Each table is copied from the attached file to Parquet (timed: that is the cost
   of one refresh), then DuckDB queries the Parquet files.

Run: uv run --no-project --with duckdb==2.0.1 python attach_arm.py WORKDIR [ID ...]
"""

import os
import sys
import time

import duckdb

from common import dump, file_mib, measure, rss_bytes, versions, duck_config
from workload import STATEMENTS

TABLES = ["lineitem", "orders", "customer", "part", "supplier", "nation", "region", "memories", "person", "knows"]
CFG = duck_config("4GB")


def run_arm(con, only):
    res = {}
    for st in STATEMENTS:
        if only and st["id"] not in only:
            continue
        res[st["id"]] = measure(lambda: con.execute(st["sql"]).fetchall())
        print(f"{st['id']:20} {res[st['id']]['median_ms']:10.3f} ms", flush=True)
    return res


def main(work, only):
    sq = os.path.join(work, "store.sqlite")
    out = {"versions": versions(), "threads": CFG["threads"]}
    a = duckdb.connect(config=CFG)
    a.execute("INSTALL sqlite; LOAD sqlite")
    out["sqlite_extension_version"] = a.execute(
        "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'sqlite_scanner'").fetchall()
    a.execute(f"ATTACH '{sq}' AS s (TYPE sqlite, READ_ONLY)")
    a.execute("USE s")
    print("arm attach", flush=True)
    out["attach"] = run_arm(a, only)

    snap = os.path.join(work, "snapshot")
    os.makedirs(snap, exist_ok=True)
    out["snapshot_ms"] = {}
    t_all = time.perf_counter()
    for tb in TABLES:
        t = time.perf_counter()
        a.execute(f"COPY (SELECT * FROM s.{tb}) TO '{snap}/{tb}.parquet' (FORMAT parquet)")
        out["snapshot_ms"][tb] = round((time.perf_counter() - t) * 1000)
    out["snapshot_ms_total"] = round((time.perf_counter() - t_all) * 1000)
    out["snapshot_size_mib"] = file_mib(*[f"{snap}/{tb}.parquet" for tb in TABLES])
    a.close()

    p = duckdb.connect(config=CFG)
    for tb in TABLES:
        p.execute(f"CREATE VIEW {tb} AS SELECT * FROM read_parquet('{snap}/{tb}.parquet')")
    print("arm parquet", flush=True)
    out["parquet"] = run_arm(p, only)
    out["rss_mib_end"] = round(rss_bytes() / 2**20)
    dump(os.path.join(work, "attach.json"), out)


if __name__ == "__main__":
    main(sys.argv[1], set(sys.argv[2:]))
