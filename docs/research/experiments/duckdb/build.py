"""Build the two copies of one dataset: a SQLite file (the store) and a DuckDB file (the analytical copy).

Data: TPC-H (DuckDB's tpch extension, seven tables), one 'memories' table of N rows (agent memory), and a graph of
N persons with 5 KNOWS edges each (in-degree skewed: dst = N * u^3). The DuckDB file holds the types a copy fed from
SQLite would hold: decimals as DOUBLE, dates as text. SQLite is written by SQLite (apsw); DuckDB never opens it.

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 python build.py WORKDIR SF N
"""

import os
import sys
import time

import apsw
import duckdb

from common import dump, file_mib, versions

TPCH = ["lineitem", "orders", "customer", "part", "supplier", "nation", "region"]
KEYS = {"orders": "o_orderkey", "customer": "c_custkey", "part": "p_partkey", "supplier": "s_suppkey",
        "nation": "n_nationkey", "region": "r_regionkey", "memories": "id", "person": "id", "lineitem": "l_rid"}
INDEXES = ["CREATE INDEX lineitem_order ON lineitem(l_orderkey)", "CREATE INDEX orders_cust ON orders(o_custkey)",
           "CREATE INDEX memories_session ON memories(session_id, ts)", "CREATE INDEX knows_src ON knows(src, dst)",
           "CREATE INDEX knows_dst ON knows(dst)"]


def main(work, sf, n):
    os.makedirs(work, exist_ok=True)
    sq, du = os.path.join(work, "store.sqlite"), os.path.join(work, "copy.duckdb")
    for f in (sq, sq + "-wal", sq + "-shm", du, du + ".wal"):
        if os.path.exists(f):
            os.remove(f)
    out = {"versions": versions(), "sf": sf, "n": n, "steps_ms": {}}

    t = time.perf_counter()
    g = duckdb.connect(config={"threads": 4, "memory_limit": "4GB"})
    g.execute("INSTALL tpch; LOAD tpch")
    g.execute(f"CALL dbgen(sf={sf})")
    g.execute(f"""CREATE TABLE memories AS SELECT i::BIGINT AS id, (i % 20)::BIGINT AS agent_id,
        (hash(i) % 20000)::BIGINT AS session_id, (1700000000 + i)::BIGINT AS ts,
        ['fact','event','task','note'][1 + (i % 4)::INT] AS kind, (i % 100)::DOUBLE / 100 AS importance,
        repeat(md5(i::VARCHAR), 6) AS body FROM range({n}) r(i)""")
    g.execute(f"""CREATE TABLE person AS SELECT i::BIGINT AS id, 'p' || i AS name, (hash(i) % 10)::BIGINT AS region,
        (18 + hash(i * 3 + 1) % 60)::BIGINT AS age FROM range({n}) r(i)""")
    g.execute(f"""CREATE TABLE knows AS SELECT i::BIGINT AS src,
        floor({n} * pow((hash(i * 5 + j) % 1000003) / 1000003.0, 3))::BIGINT AS dst,
        (2000 + hash(i * 5 + j + 1) % 26)::BIGINT AS since FROM range({n}) r(i), range(5) s(j)""")
    g.execute("""CREATE OR REPLACE TABLE lineitem AS SELECT row_number() OVER (ORDER BY l_orderkey, l_linenumber)::BIGINT
        AS l_rid, * FROM lineitem""")
    out["steps_ms"]["generate"] = round((time.perf_counter() - t) * 1000)

    g.execute(f"ATTACH '{du}' AS c")
    s = apsw.Connection(sq)
    s.execute("PRAGMA journal_mode=WAL").fetchall()
    s.execute("PRAGMA synchronous=NORMAL")
    t_sqlite = t_duck = 0.0
    for table in TPCH + ["memories", "person", "knows"]:
        cols = g.execute(f"DESCRIBE {table}").fetchall()
        decl, select, ddecl = [], [], []
        for name, typ, *_ in cols:
            if typ in ("BIGINT", "INTEGER", "HUGEINT", "UBIGINT"):
                st, dt, ex = "INTEGER", "BIGINT", f"{name}::BIGINT"
            elif typ == "DOUBLE" or typ.startswith("DECIMAL"):
                st, dt, ex = "REAL", "DOUBLE", f"{name}::DOUBLE"
            else:
                st, dt, ex = "TEXT", "VARCHAR", f"{name}::VARCHAR"
            decl.append(f"{name} {st}" + (" PRIMARY KEY" if KEYS.get(table) == name else ""))
            ddecl.append(f"{name} {dt}")
            select.append(ex)
        sel = f"SELECT {', '.join(select)} FROM {table}"
        t = time.perf_counter()
        g.execute(f"CREATE TABLE c.{table}({', '.join(ddecl)})")
        g.execute(f"INSERT INTO c.{table} {sel}")
        t_duck += time.perf_counter() - t
        t = time.perf_counter()
        s.execute(f"CREATE TABLE {table}({', '.join(decl)})")
        r = g.execute(sel)
        marks = ",".join("?" * len(cols))
        with s:
            while batch := r.fetchmany(50_000):
                s.executemany(f"INSERT INTO {table} VALUES ({marks})", batch)
        t_sqlite += time.perf_counter() - t
    g.execute("DETACH c")
    out["steps_ms"]["load_duckdb"] = round(t_duck * 1000)
    out["steps_ms"]["load_sqlite"] = round(t_sqlite * 1000)
    out["sqlite_size_mib_before_indexes"] = file_mib(sq, sq + "-wal")
    t = time.perf_counter()
    for ddl in INDEXES:
        s.execute(ddl)
    out["steps_ms"]["sqlite_indexes"] = round((time.perf_counter() - t) * 1000)
    t = time.perf_counter()
    s.execute("ANALYZE")
    out["steps_ms"]["sqlite_analyze"] = round((time.perf_counter() - t) * 1000)
    s.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    out["rows"] = {tb: s.execute(f"SELECT count(*) FROM {tb}").fetchall()[0][0] for tb in TPCH + ["memories", "person", "knows"]}
    out["sqlite_size_mib"] = file_mib(sq, sq + "-wal")
    out["duckdb_size_mib"] = file_mib(du, du + ".wal")
    out["sqlite_cache_size"] = s.execute("PRAGMA cache_size").fetchall()[0][0]
    s.close()
    dump(os.path.join(work, "build.json"), out)
    print(out)


if __name__ == "__main__":
    main(sys.argv[1], float(sys.argv[2]), int(sys.argv[3]))
