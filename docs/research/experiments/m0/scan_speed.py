"""Scan, join and point-read speed: DuckDB on the attached SQLite file, DuckDB on a native copy, and SQLite itself.

TPC-H tables come from DuckDB's tpch extension; 'memories' is a small agent-memory shaped table.
Each query runs REPS times after one untimed run; the median is printed.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 python scan_speed.py WORKDIR SF THREADS
"""

import os
import random
import statistics
import sys
import time

import apsw
import duckdb

REPS = 5
TABLES = ["lineitem", "orders", "customer", "supplier", "nation", "region"]

Q = {
    "tpch q1": """SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice*(1-l_discount)), count(*)
        FROM {p}lineitem WHERE l_shipdate <= '1998-09-02' GROUP BY 1,2 ORDER BY 1,2""",
    "tpch q6": """SELECT sum(l_extendedprice*l_discount) FROM {p}lineitem
        WHERE l_shipdate >= '1994-01-01' AND l_shipdate < '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24""",
    "tpch q5": """SELECT n_name, sum(l_extendedprice*(1-l_discount)) AS revenue
        FROM {p}customer, {p}orders, {p}lineitem, {p}supplier, {p}nation, {p}region
        WHERE c_custkey=o_custkey AND l_orderkey=o_orderkey AND l_suppkey=s_suppkey AND c_nationkey=s_nationkey
          AND s_nationkey=n_nationkey AND n_regionkey=r_regionkey AND r_name='ASIA'
          AND o_orderdate >= '1994-01-01' AND o_orderdate < '1995-01-01' GROUP BY 1 ORDER BY 2 DESC""",
    "memory: per agent and kind": """SELECT agent_id, kind, count(*), avg(importance) FROM {p}memories
        GROUP BY 1,2 ORDER BY 1,2 LIMIT 50""",
    "memory: one session, 20 newest": """SELECT id, ts, kind FROM {p}memories WHERE session_id = 4242 ORDER BY ts DESC LIMIT 20""",
    "memory: point read by id": """SELECT body FROM {p}memories WHERE id = 777777""",
}


def timed(run):
    run()
    out = []
    for _ in range(REPS):
        t = time.perf_counter()
        run()
        out.append((time.perf_counter() - t) * 1000)
    return statistics.median(out)


def main(work, sf, threads):
    os.makedirs(work, exist_ok=True)
    sq = os.path.join(work, f"tpch{sf}.db")
    du = os.path.join(work, f"tpch{sf}.duckdb")
    for f in (sq, sq + "-wal", sq + "-shm", du, du + ".wal"):
        if os.path.exists(f):
            os.remove(f)

    cfg = {"threads": threads, "memory_limit": "4GB"}
    d = duckdb.connect(du, config=cfg)
    d.execute("INSTALL tpch; LOAD tpch; INSTALL sqlite; LOAD sqlite")
    d.execute(f"CALL dbgen(sf={sf})")
    d.execute(
        """CREATE TABLE memories AS SELECT i::BIGINT AS id, (i % 20)::BIGINT AS agent_id,
           (hash(i) % 20000)::BIGINT AS session_id, (1700000000 + i)::BIGINT AS ts,
           ['fact','event','task','note'][1 + (i % 4)::INT] AS kind, (i % 100)::DOUBLE / 100 AS importance,
           repeat(md5(i::VARCHAR), 6) AS body FROM range(1000000) r(i)"""
    )
    d.execute("CHECKPOINT")

    # Build the SQLite file with SQLite itself (DuckDB never writes it): declared types, primary keys, indexes.
    s = apsw.Connection(sq)
    s.execute("PRAGMA journal_mode=WAL").fetchall()
    s.execute("PRAGMA synchronous=NORMAL")
    keys = {"orders": "o_orderkey", "customer": "c_custkey", "supplier": "s_suppkey", "nation": "n_nationkey",
            "region": "r_regionkey", "memories": "id"}
    t0 = time.perf_counter()
    for table in TABLES + ["memories"]:
        cols = d.execute(f"DESCRIBE {table}").fetchall()
        decl, select = [], []
        for name, typ, *_ in cols:
            if typ in ("BIGINT", "INTEGER"):
                st = "INTEGER"
            elif typ == "DOUBLE" or typ.startswith("DECIMAL"):
                st = "REAL"
            else:
                st = "TEXT"
            decl.append(f"{name} {st}" + (" PRIMARY KEY" if keys.get(table) == name else ""))
            select.append(f"{name}::DOUBLE" if typ.startswith("DECIMAL") else (f"{name}::VARCHAR" if typ == "DATE" else name))
        s.execute(f"CREATE TABLE {table}({', '.join(decl)})")
        r = d.execute(f"SELECT {', '.join(select)} FROM {table}")
        marks = ",".join("?" * len(cols))
        with s:
            while batch := r.fetchmany(50_000):
                s.executemany(f"INSERT INTO {table} VALUES ({marks})", batch)
    s.execute("CREATE INDEX memories_session ON memories(session_id, ts)")
    s.execute("CREATE INDEX lineitem_order ON lineitem(l_orderkey)")
    s.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    load_s = time.perf_counter() - t0
    lines = s.execute("SELECT count(*) FROM lineitem").fetchall()[0][0]
    print(f"duckdb {duckdb.__version__} sqlite {apsw.sqlite_lib_version()} sf={sf} threads={threads} lineitem={lines}")
    print(f"file sizes MiB: sqlite={os.path.getsize(sq)/2**20:.0f} duckdb={os.path.getsize(du)/2**20:.0f}  (SQLite load took {load_s:.0f}s)")
    d.close()

    native = duckdb.connect(du, read_only=True, config=cfg)
    att = duckdb.connect(config=cfg)
    att.execute("LOAD sqlite")
    att.execute(f"ATTACH '{sq}' AS s (TYPE sqlite, READ_ONLY)")

    print(f"{'query':34} {'native ms':>10} {'attached ms':>12} {'sqlite ms':>10} {'attached/native':>16}")
    for name, sql in Q.items():
        n = timed(lambda: native.execute(sql.format(p="")).fetchall())
        a = timed(lambda: att.execute(sql.format(p="s.")).fetchall())
        if name == "tpch q5":
            s.execute("ANALYZE")
        q = timed(lambda: s.execute(sql.format(p="")).fetchall())
        rn = native.execute(sql.format(p="")).fetchall()
        ra = att.execute(sql.format(p="s.")).fetchall()
        same = len(rn) == len(ra)
        print(f"{name:34} {n:10.2f} {a:12.2f} {q:10.2f} {a/n:15.1f}x" + ("" if same else "  ROW COUNT DIFFERS"))

    # A copy made on demand: what a full replica refresh through the attach path costs.
    c = duckdb.connect(config=cfg)
    c.execute("LOAD sqlite")
    c.execute(f"ATTACH '{sq}' AS s (TYPE sqlite, READ_ONLY)")
    for table in ("lineitem", "memories"):
        t = time.perf_counter()
        c.execute(f"CREATE OR REPLACE TABLE {table}_copy AS SELECT * FROM s.{table}")
        print(f"full copy of {table} from the attached file: {(time.perf_counter()-t)*1000:.0f} ms")

    # Point reads, many ids: the transactional path.
    ids = [random.randrange(1_000_000) for _ in range(200)]
    for label, run in (
        ("native duckdb", lambda i: native.execute("SELECT body FROM memories WHERE id = ?", [i]).fetchall()),
        ("attached", lambda i: att.execute("SELECT body FROM s.memories WHERE id = ?", [i]).fetchall()),
        ("sqlite", lambda i: s.execute("SELECT body FROM memories WHERE id = ?", (i,)).fetchall()),
    ):
        ts = []
        for i in ids:
            t = time.perf_counter()
            run(i)
            ts.append((time.perf_counter() - t) * 1000)
        print(f"200 point reads, {label:14}: median {statistics.median(ts):.3f} ms")


if __name__ == "__main__":
    main(sys.argv[1], float(sys.argv[2]), int(sys.argv[3]))
