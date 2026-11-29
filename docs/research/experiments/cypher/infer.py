"""Throwaway mapping inference: apply the candidate rules of the mapping note to public schemas.

Needs: docker containers hdb2-pg19 on 127.0.0.1:55319, and the downloaded schema files.
Run: uv run --with "duckdb==2.0.1" --with "psycopg[binary]" python infer.py <dl-schemas dir> <out.json>

Rules, in order, per base table:
  K0  no primary key and no unique constraint            -> not mappable (needs a declared key)
  E1  primary key is exactly the columns of two FKs      -> edge table (other columns are edge properties)
  E2  exactly two FKs, a key that is not those columns,
      and no other table references this one             -> ambiguous: vertex (default) or edge (declare)
  V   every other table with a key                       -> vertex table, one label, one property per column
  F   each FK of a vertex table                          -> one edge type, from this vertex to the target
A FK of an edge table that is not one of its two end keys is reported (an edge cannot have a third end).
"""

import json
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

import duckdb
import psycopg

PG = "host=127.0.0.1 port=55319 user=postgres password=hdb2"


def read_sqlite(db: sqlite3.Connection):
    tables = {}
    names = [r for r in db.execute("SELECT name, type FROM pragma_table_list WHERE schema='main' AND type IN ('table','view') AND name NOT LIKE 'sqlite_%'")]
    for name, kind in names:
        q = '"' + name.replace('"', '""') + '"'
        t = {"kind": kind, "columns": [], "pk": [], "unique": [], "fks": []}
        try:
            cols = db.execute(f"PRAGMA table_xinfo({q})").fetchall()
        except sqlite3.OperationalError as e:
            t["error"] = str(e)
            tables[name] = t
            continue
        t["columns"] = [c[1] for c in cols]
        t["pk"] = [c[1] for c in sorted((c for c in cols if c[5]), key=lambda c: c[5])]
        for idx in db.execute(f"PRAGMA index_list({q})").fetchall():
            if idx[2] and idx[3] != "pk":
                iq = '"' + idx[1].replace('"', '""') + '"'
                t["unique"].append([r[2] for r in db.execute(f"PRAGMA index_info({iq})")])
        fks = {}
        for fid, seq, ref, src, dst, *_ in db.execute(f"PRAGMA foreign_key_list({q})"):
            fks.setdefault(fid, {"columns": [], "ref": ref, "ref_columns": []})
            fks[fid]["columns"].append(src)
            fks[fid]["ref_columns"].append(dst)
        t["fks"] = list(fks.values())
        tables[name] = t
    return tables


def read_duck(con):
    tables = {}
    db = con.execute("SELECT current_database()").fetchone()[0]
    for name, kind in con.execute("SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog=?", [db]).fetchall():
        tables[name] = {"kind": "view" if kind == "VIEW" else "table", "columns": [], "pk": [], "unique": [], "fks": []}
    for t, c in con.execute("SELECT table_name, column_name FROM duckdb_columns() WHERE database_name=? ORDER BY table_name, column_index", [db]).fetchall():
        tables[t]["columns"].append(c)
    for t, typ, cols, ref, rcols in con.execute(
            "SELECT table_name, constraint_type, constraint_column_names, referenced_table, referenced_column_names FROM duckdb_constraints() WHERE database_name=?", [db]).fetchall():
        if typ == "PRIMARY KEY":
            tables[t]["pk"] = list(cols)
        elif typ == "UNIQUE":
            tables[t]["unique"].append(list(cols))
        elif typ == "FOREIGN KEY":
            tables[t]["fks"].append({"columns": list(cols), "ref": ref, "ref_columns": list(rcols or [])})
    return tables


def read_pg(dbname):
    tables = {}
    with psycopg.connect(PG + f" dbname={dbname}") as c:
        for name, kind, ispart in c.execute("SELECT c.relname, c.relkind, c.relispartition FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m')").fetchall():
            if ispart:
                continue
            tables[name] = {"kind": "view" if kind in ("v", "m") else "table", "columns": [], "pk": [], "unique": [], "fks": [], "partitioned": kind == "p"}
        for t, col in c.execute("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema='public' ORDER BY table_name, ordinal_position").fetchall():
            if t in tables:
                tables[t]["columns"].append(col)
        sql = """SELECT r.relname, k.contype,
          (SELECT array_agg(a.attname::text ORDER BY u.o) FROM unnest(k.conkey) WITH ORDINALITY u(n,o) JOIN pg_attribute a ON a.attrelid=k.conrelid AND a.attnum=u.n),
          f.relname,
          (SELECT array_agg(a.attname::text ORDER BY u.o) FROM unnest(k.confkey) WITH ORDINALITY u(n,o) JOIN pg_attribute a ON a.attrelid=k.confrelid AND a.attnum=u.n)
          FROM pg_constraint k JOIN pg_class r ON r.oid=k.conrelid LEFT JOIN pg_class f ON f.oid=k.confrelid
          WHERE k.connamespace='public'::regnamespace AND k.contype IN ('p','u','f')"""
        for t, typ, cols, ref, rcols in c.execute(sql).fetchall():
            if t not in tables:
                continue
            typ = typ.decode() if isinstance(typ, bytes) else typ
            if typ == "p":
                tables[t]["pk"] = cols
            elif typ == "u":
                tables[t]["unique"].append(cols)
            else:
                tables[t]["fks"].append({"columns": cols, "ref": ref, "ref_columns": rcols})
        # foreign keys declared only on partitions
        part = c.execute("""SELECT p.relname, count(*) FROM pg_constraint k JOIN pg_inherits i ON i.inhrelid=k.conrelid JOIN pg_class p ON p.oid=i.inhparent
                            WHERE k.contype='f' AND k.coninhcount=0 GROUP BY p.relname""").fetchall()
        for t, n in part:
            if t in tables:
                tables[t]["fks_only_on_partitions"] = n
    return tables


def load_pg(dbname, files, extra_sql=()):
    run = lambda db, sql: subprocess.run(["docker", "exec", "-i", "hdb2-pg19", "psql", "-q", "-U", "postgres", "-d", db], input=sql, capture_output=True, check=True)
    run("postgres", f"DROP DATABASE IF EXISTS {dbname}; CREATE DATABASE {dbname};".replace("; ", ";\n").encode())
    errors = 0
    for f in files:
        if isinstance(f, str):
            data = f.encode()
        else:
            data = b"\n".join(line for line in f.read_bytes().split(b"\n")
                              if not re.match(rb"(?i)^(drop database|create database|\\c )", line.strip()))
        r = run(dbname, data)
        errors += r.stderr.count(b"ERROR:")
    return errors


def strip_prefix(table_cols):
    """TPC-H and LDBC prefix every column (l_, m_, ...). Drop a prefix shared by all columns."""
    m = [re.match(r"^([a-z]{1,5})_", c.lower()) for c in table_cols]
    return bool(table_cols) and all(m) and len({x.group(1) for x in m}) == 1


def canon(col, cols):
    c = col.lower()
    if strip_prefix(cols):
        c = c.split("_", 1)[1]
    return c.replace("_", "")


def suggest(tables):
    """Name heuristic: a column that looks like another table's single-column key."""
    keys = {}
    for u, t in tables.items():
        if t["kind"] == "table" and len(t["pk"]) == 1:
            keys[u] = canon(t["pk"][0], t["columns"])
    out = []
    for name, t in tables.items():
        if t["kind"] != "table":
            continue
        declared = {tuple(f["columns"]) for f in t["fks"]}
        for col in t["columns"]:
            if (col,) in declared or t["pk"] == [col]:
                continue
            c = canon(col, t["columns"])
            for u, k in keys.items():
                base = u.lower().replace("_", "").replace(" ", "")
                stems = {base, base.rstrip("s")}
                if base.endswith("ies"):
                    stems.add(base[:-3] + "y")
                named = {s + suf for s in stems for suf in ("id", "key")}
                if c in named or (c == k and k not in ("id", "key")):
                    out.append({"table": name, "columns": [col], "ref": u})
    return out


def apply_rules(tables):
    base = {n: t for n, t in tables.items() if t["kind"] == "table"}
    referenced = {f["ref"].lower() for t in base.values() for f in t["fks"]}
    r = {"tables": len(base), "views": len(tables) - len(base), "vertex": [], "edge_table": [], "ambiguous": [], "no_key": [],
         "fk_edges": 0, "self_ref": [], "composite_key": [], "composite_fk": [], "edge_table_extra_fk": [], "multi_fk_same_target": [], "partitioned": [], "fks_only_on_partitions": []}
    for n, t in sorted(base.items()):
        if t.get("partitioned"):
            r["partitioned"].append(n)
        if t.get("fks_only_on_partitions"):
            r["fks_only_on_partitions"].append(n)
        keys = ([t["pk"]] if t["pk"] else []) + t["unique"]
        fkcols = [set(f["columns"]) for f in t["fks"]]
        for f in t["fks"]:
            if f["ref"].lower() == n.lower():
                r["self_ref"].append(f"{n}({','.join(f['columns'])})")
            if len(f["columns"]) > 1:
                r["composite_fk"].append(f"{n}({','.join(f['columns'])})")
        targets = [f["ref"] for f in t["fks"]]
        for x in sorted(set(targets)):
            if targets.count(x) > 1:
                r["multi_fk_same_target"].append(f"{n}->{x}")
        if t["pk"] and len(t["pk"]) > 1:
            r["composite_key"].append(n)
        if not keys:
            r["no_key"].append(n)
            continue
        pair = None
        for i in range(len(fkcols)):
            for j in range(i + 1, len(fkcols)):
                if any(set(k) == fkcols[i] | fkcols[j] for k in keys) and not fkcols[i] & fkcols[j]:
                    pair = (i, j)
        if pair:
            r["edge_table"].append(n)
            if len(fkcols) > 2:
                r["edge_table_extra_fk"].append(n)
        elif len(fkcols) == 2 and n.lower() not in referenced:
            r["ambiguous"].append(n)
            r["vertex"].append(n)
            r["fk_edges"] += 2
        else:
            r["vertex"].append(n)
            r["fk_edges"] += len(fkcols)
    return r


def edge_set(fks):
    return {(f["table"].lower(), tuple(c.lower() for c in f["columns"]), f["ref"].lower()) for f in fks}


def declared(tables):
    return [{"table": n, "columns": f["columns"], "ref": f["ref"]} for n, t in tables.items() for f in t["fks"]]


def main():
    d = Path(sys.argv[1])
    schemas = {}
    errs = {}
    # SQLite
    for name, f in (("chinook/sqlite", "chinook_sqlite.sql"), ("sakila/sqlite", "sakila_sqlite.sql"), ("tpch/sqlite", "tpch_sqlite.sql")):
        db = sqlite3.connect(":memory:")
        text = (d / f).read_text(encoding="utf-8-sig", errors="replace")
        db.executescript(text)
        schemas[name] = read_sqlite(db)
    nw = sqlite3.connect(f"file:{d / 'northwind.db'}?mode=ro", uri=True)
    schemas["northwind/sqlite"] = read_sqlite(nw)
    # DuckDB: TPC-H generator, and SQLite files seen through the sqlite extension
    con = duckdb.connect()
    con.execute("INSTALL tpch; LOAD tpch; CALL dbgen(sf=0)")
    schemas["tpch/duckdb-dbgen"] = read_duck(con)
    chin = d / "chinook.db"
    chin.unlink(missing_ok=True)
    db = sqlite3.connect(chin)
    db.executescript((d / "chinook_sqlite.sql").read_text(encoding="utf-8-sig"))
    db.close()
    con = duckdb.connect()
    con.execute(f"INSTALL sqlite; LOAD sqlite; ATTACH '{chin}' AS ch (TYPE sqlite); USE ch")
    schemas["chinook/duckdb-attached-sqlite"] = read_duck(con)
    # PostgreSQL 19
    errs["chinook/postgres"] = load_pg("chinook", [d / "chinook_pg.sql"])
    errs["northwind/postgres"] = load_pg("northwind", [d / "northwind_pg.sql"])
    errs["pagila/postgres"] = load_pg("pagila", [d / "pagila_pg.sql"])
    msg = ("CREATE TABLE message AS SELECT m_messageid, m_ps_imagefile, m_creationdate, m_locationip, m_browserused, m_ps_language, m_content, m_length, m_creatorid, m_locationid, m_ps_forumid, NULL::bigint AS m_c_replyof FROM post "
           "UNION ALL SELECT m_messageid, NULL, m_creationdate, m_locationip, m_browserused, NULL, m_content, m_length, m_creatorid, m_locationid, NULL, coalesce(m_replyof_post, m_replyof_comment) FROM comment;")
    errs["ldbc-snb/postgres"] = load_pg("ldbc", [d / "ldbc_pg_schema.sql", msg, d / "ldbc_pg_schema_constraints.sql", d / "ldbc_pg_schema_foreign_keys.sql"])
    errs["ldbc-snb/postgres-no-fk-file"] = load_pg("ldbcnofk", [d / "ldbc_pg_schema.sql", msg, d / "ldbc_pg_schema_constraints.sql"])
    for name, dbn in (("chinook/postgres", "chinook"), ("northwind/postgres", "northwind"), ("pagila/postgres", "pagila"),
                      ("ldbc-snb/postgres", "ldbc"), ("ldbc-snb/postgres-no-fk-file", "ldbcnofk")):
        schemas[name] = read_pg(dbn)

    # reference edges per logical schema: the richest declared variant, or the TPC-H specification
    tpch = [("nation", "n_regionkey", "region"), ("supplier", "s_nationkey", "nation"), ("customer", "c_nationkey", "nation"),
            ("partsupp", "ps_partkey", "part"), ("partsupp", "ps_suppkey", "supplier"), ("orders", "o_custkey", "customer"),
            ("lineitem", "l_orderkey", "orders"), ("lineitem", "l_partkey", "part"), ("lineitem", "l_suppkey", "supplier"),
            ("lineitem", "l_partkey,l_suppkey", "partsupp")]
    truth = {"tpch": [{"table": a, "columns": b.split(","), "ref": c} for a, b, c in tpch],
             "chinook": declared(schemas["chinook/sqlite"]),
             "northwind": declared(schemas["northwind/postgres"]),
             "ldbc-snb": declared(schemas["ldbc-snb/postgres"]),
             "sakila": declared(schemas["sakila/sqlite"]),
             "pagila": declared(schemas["sakila/sqlite"])}
    out = {}
    for name, tables in schemas.items():
        logical = name.split("/")[0]
        ref = edge_set(truth[logical])
        # table names are compared without separators and a plural s (Regions and region are one table)
        key = lambda n: n.replace("_", "").replace(" ", "").rstrip("s")
        norm = lambda s: {(key(a), tuple(x.replace("_", "") for x in b), key(c)) for a, b, c in s}
        dec = norm(edge_set(declared(tables)))
        sug = norm(edge_set(suggest(tables)))
        ref = norm(ref)
        res = apply_rules(tables)
        res.update({"load_errors": errs.get(name, 0), "declared_fks": len(dec), "reference_edges": len(ref),
                    "declared_in_reference": len(dec & ref), "missed": len(ref - dec),
                    "name_suggestions": len(sug), "suggestions_recovering_missed": len(sug & (ref - dec)),
                    "suggestions_not_in_reference": len(sug - ref),
                    "missed_list": sorted(f"{a}.{','.join(b)}->{c}" for a, b, c in (ref - dec)),
                    "wrong_examples": sorted(f"{a}.{','.join(b)}->{c}" for a, b, c in (sug - ref))[:5],
                    "max_columns": max((len(t["columns"]) for t in tables.values() if t["kind"] == "table"), default=0)})
        out[name] = res
    Path(sys.argv[2]).write_text(json.dumps(out, indent=1))
    cols = ["tables", "declared_fks", "reference_edges", "missed", "name_suggestions", "suggestions_recovering_missed", "suggestions_not_in_reference", "load_errors"]
    for n, r in out.items():
        print(n, "vertex", len(r["vertex"]), "edge_table", len(r["edge_table"]), "ambiguous", len(r["ambiguous"]), "no_key", len(r["no_key"]), "fk_edges", r["fk_edges"], {k: r[k] for k in cols})
        print("   ", {k: v for k, v in r.items() if isinstance(v, list) and v and k not in ("vertex",)})


if __name__ == "__main__":
    main()
