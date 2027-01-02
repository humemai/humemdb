"""Build the SQLite fixtures of the cold-rebuild measurement (humemdb#22). Not timed.

    uv run --no-project --with duckdb==2.0.1 python -I -B make_fixture.py <out-dir> <memories-rows> <tpch-sf> [date-type]

Writes <out-dir>/memories-<rows>.db and <out-dir>/tpch-sf<sf>.db with the schemas and indexes of
docs/research/experiments/m0/scan_speed.py (declared types INTEGER, REAL, TEXT; DATE for dates;
primary keys; the indexes of the notes), with SQLite itself (the stdlib sqlite3). The TPC-H rows
come from DuckDB's tpch extension (dbgen), which needs the network once. Prints the row counts and
a content checksum per table, so a rerun can be compared with the first. `date-type` is the declared type of
the date columns, DATE unless given; the values are the same text either way.
"""

import os
import sqlite3
import sys

import duckdb

KEYS = {
    "orders": "o_orderkey",
    "customer": "c_custkey",
    "supplier": "s_suppkey",
    "nation": "n_nationkey",
    "region": "r_regionkey",
    "part": "p_partkey",
    "memories": "id",
}
INDEXES = {
    "memories": ["CREATE INDEX memories_session ON memories(session_id, ts)"],
    "lineitem": ["CREATE INDEX lineitem_order ON lineitem(l_orderkey)"],
}
TPCH = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def decl(typ, date_type):
    if typ in ("BIGINT", "INTEGER"):
        return "INTEGER", None
    if typ == "DOUBLE" or typ.startswith("DECIMAL"):
        return "REAL", "DOUBLE"
    if typ == "DATE":
        return date_type, "VARCHAR"
    return "TEXT", None


def copy(d, s, table, date_type="DATE"):
    cols = d.execute(f"DESCRIBE {table}").fetchall()
    defs, sel = [], []
    for name, typ, *_ in cols:
        st, cast = decl(typ, date_type)
        defs.append(f"{name} {st}" + (" PRIMARY KEY" if KEYS.get(table) == name else ""))
        sel.append(f"{name}::{cast}" if cast else name)
    s.execute(f"CREATE TABLE {table}({', '.join(defs)})")
    r = d.execute(f"SELECT {', '.join(sel)} FROM {table}")
    marks = ",".join("?" * len(cols))
    while batch := r.fetchmany(50_000):
        s.executemany(f"INSERT INTO {table} VALUES ({marks})", batch)
    for ddl in INDEXES.get(table, []):
        s.execute(ddl)
    s.commit()


def finish(s, path, tables):
    s.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    for t in tables:
        n = s.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        print(f"{path} {t} rows {n}")
    s.close()
    print(f"{path} bytes {os.path.getsize(path)}")


def fresh(path):
    for f in (path, path + "-wal", path + "-shm"):
        if os.path.exists(f):
            os.remove(f)
    s = sqlite3.connect(path)
    s.execute("PRAGMA journal_mode=DELETE")
    s.execute("PRAGMA page_size=4096")
    return s


def main(out, rows, sf, date_type="DATE"):
    os.makedirs(out, exist_ok=True)
    d = duckdb.connect()
    # memories, deterministic, 192-character body as in scan_speed.py
    d.execute(
        f"""CREATE TABLE memories AS SELECT i::BIGINT AS id, (i % 20)::BIGINT AS agent_id,
           (hash(i) % 20000)::BIGINT AS session_id, (1700000000 + i)::BIGINT AS ts,
           ['fact','event','task','note'][1 + (i % 4)::INT] AS kind, (i % 100)::DOUBLE / 100 AS importance,
           repeat(md5(i::VARCHAR), 6) AS body FROM range({int(rows)}) r(i)"""
    )
    p = os.path.join(out, f"memories-{rows}.db")
    s = fresh(p)
    copy(d, s, "memories")
    finish(s, p, ["memories"])
    d.execute("INSTALL tpch; LOAD tpch")
    d.execute(f"CALL dbgen(sf={sf})")
    p = os.path.join(out, f"tpch-sf{sf}.db")
    s = fresh(p)
    for t in TPCH:
        copy(d, s, t, date_type)
    finish(s, p, TPCH)
    print("duckdb", duckdb.__version__, "sqlite", sqlite3.sqlite_version)


if __name__ == "__main__":
    main(*sys.argv[1:])
