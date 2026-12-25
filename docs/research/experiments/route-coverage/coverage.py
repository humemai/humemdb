"""Which statements may run on the DuckDB copy, and the first reason of each one that may not (#857).

    uv run --no-project python coverage.py --lane MMDBBENCH/experiments/table_lanes \
        --queries DATA/queries-validation --data DATA/data

Two sets of statements, each forced to DuckDB beside its answer on SQLite (nothing is timed):

* the 22 TPC-H texts as the table lanes of humemai/mmdbbench send them to HumemDB, on the schema, the
  types and the indexes of that lane, loaded from small `dbgen` files. `--lane` is that folder of a
  checkout of mmdbbench, `--data` and `--queries` what its kit makes (`qgen` texts, `.tbl` files).
  Without the three, this part is left out;
* the statements of ../sql-extras that `measure.py` calls analytic (their tasks' tables only).

Prints one table per set. An allowed statement whose answer differs from SQLite's is listed at the end
and makes the script exit with 1.
"""

import argparse
import collections
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

import measure


def probe():
    """Build probe.rs as an example of the crate, and give the path of the program."""
    example = measure.ROOT / "crates/humemdb/examples/route_coverage_probe.rs"
    shutil.copy(measure.HERE / "probe.rs", example)
    try:
        subprocess.run(
            ["cargo", "build", "-q", "-p", "humemdb", "--features", "analytics", "--example", "route_coverage_probe"],
            cwd=measure.ROOT,
            check=True,
        )
    finally:
        example.unlink()
    target = Path(os.environ.get("CARGO_TARGET_DIR", measure.ROOT / "target"))
    return target / "debug/examples/route_coverage_probe"


def ask(program, db, items, tmp):
    (tmp / "in.jsonl").write_text("".join(json.dumps(i) + "\n" for i in items))
    subprocess.run([program, db, tmp / "in.jsonl", tmp / "out.jsonl"], check=True)
    return [json.loads(line) for line in (tmp / "out.jsonl").read_text().splitlines()]


def verdict(o, sql):
    """`(allowed, reason, the answers are equal)`."""
    if "sqlite_error" in o:
        return False, "SQLite refuses it: " + o["sqlite_error"], True
    if "forced_error" in o:
        return False, "forced to DuckDB, it failed: " + o["forced_error"], True
    if o["engine"] != "duckdb":
        return False, o["reason"], True
    return True, "", measure.judged(o["sqlite"], o["forced"], sql) in ("same", "same value")


def tpch(program, args):
    sys.path[:0] = [str(args.lane), str(args.lane.parent)]
    import table_tpch as lane

    types = {"int": "INTEGER", "dec": "REAL", "text": "TEXT", "date": "TEXT"}
    rules = "interval-precision+fold-date-arith+extract-substring+fold-literal-arith+derived-column-names"
    out = []
    with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as tmp:
        tmp = Path(tmp)
        conn = sqlite3.connect(tmp / "data.db")
        for t in lane.LOAD_ORDER:
            cols = lane.TABLES[t]
            conn.execute(f"CREATE TABLE {t} ({', '.join(f'{c} {types[k]}' for c, k in cols)})")
            conn.executemany(
                f"INSERT INTO {t} VALUES ({', '.join('?' * len(cols))})",
                lane.read_table(args.data / f"{t}.tbl", t, as_decimal=False),
            )
        for t, cols, unique in lane.INDEXES:
            name = lane.index_name(t, cols, unique)
            conn.execute(f"CREATE {'UNIQUE ' if unique else ''}INDEX {name} ON {t} ({', '.join(cols)})")
        conn.execute("ANALYZE")
        conn.commit()
        conn.close()
        for n, q in lane.load_queries(args.queries).items():
            items = []
            for sql in lane.apply_form(q["stmts"], rules):
                read = re.match(r"\s*(select|with)\b", sql, re.I) is not None
                items.append({"key": len(items), "sql": sql, "execute": not read})
            for item, o in zip(items, ask(program, tmp / "data.db", items, tmp)):
                if not item["execute"]:
                    out.append((f"Q{n}", item["sql"], o))
    return out


def analytic(program):
    seen, wanted = set(), []
    for s in measure.statements():
        if s["task"] not in measure.LOOKUP:
            wanted.append((measure.SCHEMA_OF[s["task"]], s["sql"]))
    found = {}
    for schema in measure.tasks.SCHEMAS:
        sqls = [q for sc, q in wanted if sc == schema and not ((sc, q) in seen or seen.add((sc, q)))]
        with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as tmp:
            tmp = Path(tmp)
            measure.build_db(tmp / "data.db", schema)
            for o in ask(program, tmp / "data.db", [{"key": i, "sql": q} for i, q in enumerate(sqls)], tmp):
                found[schema, sqls[o["key"]]] = o
    return [(f"{i}", q, found[sc, q]) for i, (sc, q) in enumerate(wanted)]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--lane", type=Path)
    p.add_argument("--queries", type=Path)
    p.add_argument("--data", type=Path)
    p.add_argument("--out", type=Path, help="also write every verdict here, one JSON object per line")
    args = p.parse_args()
    program = probe()
    different, rows = [], []
    if args.lane and args.queries and args.data:
        print("| TPC-H | DuckDB | first reason |\n|---|---|---|")
        allowed = set()
        for name, sql, o in tpch(program, args):
            ok, reason, equal = verdict(o, sql)
            allowed |= {name} if ok else set()
            print(f"| {name} | {'yes' if ok else 'no'} | {reason} |")
            rows.append({"set": "tpch", "name": name, "allowed": ok, "reason": reason})
            if not equal:
                different.append((name, sql))
        print(f"\n{len(allowed)} of 22 TPC-H queries may run on DuckDB.\n")
    reasons = collections.Counter()
    total = count = 0
    for name, sql, o in analytic(program):
        if "sqlite_error" in o:
            continue
        ok, reason, equal = verdict(o, sql)
        total += 1
        count += ok
        if not ok:
            reasons[reason] += 1
        rows.append({"set": "analytic", "name": name, "allowed": ok, "reason": reason, "sql": sql})
        if not equal:
            different.append((name, sql))
    print(f"| analytic statements of sql-extras | count |\n|---|---:|\n| asked | {total} |\n| allowed | {count} |")
    print("\n| first reason of a refused one | statements |\n|---|---:|")
    for reason, n in reasons.most_common():
        print(f"| {reason} | {n} |")
    if args.out:
        args.out.write_text("".join(json.dumps(r) + "\n" for r in rows))
    for name, sql in different:
        print(f"\nDIFFERENT ANSWER: {name}\n{sql}")
    sys.exit(1 if different else 0)


if __name__ == "__main__":
    main()
