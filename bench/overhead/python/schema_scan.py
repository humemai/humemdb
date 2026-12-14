"""In-memory control (`:memory:` in both arms, not the file-backed audit) for the cost of a Cypher CREATE with N other tables
(humemdb#96 audit): `python -I schema_scan.py`; plain sqlite3 runs the same pragma scan the generated checks use."""

import humemdb
import sqlite3
import time


def run(fk, tables):
    out = {}
    c = humemdb.connect(":memory:")
    c.execute("create table m(id integer primary key, a integer, b real, s text)")
    c.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M)")
    s = sqlite3.connect(":memory:", isolation_level=None)
    s.execute("pragma foreign_keys=on")
    s.execute("create table m(id integer primary key, a integer, b real, s text)")
    for i in range(tables):
        ddl = "create table x%d(id integer primary key, v text, r integer%s)" % (i, " references m(id)" if fk else "")
        c.execute(ddl)
        s.execute(ddl)
    n = 200
    t = time.perf_counter()
    for i in range(n):
        c.cypher("CREATE (:M {id: $id, a: 1, b: 1.0, s: 'x'})", {"id": i})
    out["cypher_create_us"] = (time.perf_counter() - t) / n * 1e6
    t = time.perf_counter()
    for i in range(n):
        s.execute("insert into m values (?,1,1.0,'x')", (i,))
    out["sqlite3_insert_cached_us"] = (time.perf_counter() - t) / n * 1e6
    t = time.perf_counter()
    for i in range(n):  # a new text each time: prepare every call
        s.execute("insert into m values (%d,1,1.0,'x')" % (1000 + i))
    out["sqlite3_insert_prepare_each_us"] = (time.perf_counter() - t) / n * 1e6
    t = time.perf_counter()
    for i in range(n):
        s.execute(
            "select count(*) from pragma_table_list t, pragma_foreign_key_list(t.name, t.schema) f where t.schema='main' and f.\"table\"='m'"
        ).fetchall()
    out["sqlite3_fk_pragma_scan_us"] = (time.perf_counter() - t) / n * 1e6
    return out


for fk in (True, False):
    for tables in (0, 100, 1000):
        print("fk" if fk else "nofk", tables, {k: round(v, 1) for k, v in run(fk, tables).items()}, flush=True)
