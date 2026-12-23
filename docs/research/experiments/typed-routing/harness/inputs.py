"""Write the inputs of the tree check: inputs.jsonl ({src, dbs, sql}) and schemas.json ({name: SQL}).

  uv run --no-project python inputs.py OUTDIR

Sources: the statements of ../../sql-extras that run on SQLite, and the SELECT, WITH and VALUES string
literals of tests/routing.rs and tests/differential.rs. A literal with a `{...}` hole is a template: it
is counted and left out. Every table gets extra rows with NULL, integers and reals mixed, text that
looks like a number, and integers at the limits.
"""

import json
import random
import re
import sqlite3
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
EXTRAS = HERE.parents[1] / "sql-extras"
sys.path.insert(0, str(EXTRAS))
import tasks  # noqa: E402

EDGES = [
    None,
    0,
    1,
    -1,
    2,
    5,
    1.0,
    1.5,
    -0.5,
    "1",
    "05",
    "5.0",
    " 5",
    "abc",
    "ABC",
    "",
    "true",
    9007199254740993,
    9223372036854775807,
    -9223372036854775808,
    1e16,
    b"a",
]


def edge_rows(conn, seed=857, rows=8):
    """Insert rows of edge values into every table; a row that a constraint refuses is skipped."""
    r = random.Random(seed)
    for (name,) in conn.execute("SELECT name FROM sqlite_schema WHERE type = 'table'").fetchall():
        cols = conn.execute(f'PRAGMA table_info("{name}")').fetchall()
        for i in range(rows):
            vals = []
            for c in cols:
                if c[5] and c[2].upper() == "INTEGER":
                    vals.append(1_000_000 + i)
                else:
                    vals.append(r.choice(EDGES))
            try:
                conn.execute(f'INSERT INTO "{name}" VALUES ({",".join("?" * len(cols))})', vals)
            except sqlite3.Error:
                pass


def dump(conn):
    return "\n".join(conn.iterdump())


def literals(text):
    """The Rust string literals of `text`, unescaped. Comments are dropped first."""
    pat = re.compile(r'//[^\n]*|r(#*)"(.*?)"\1|"((?:\\.|[^"\\])*)"', re.S)
    for m in pat.finditer(text):
        if m.group(2) is not None:
            yield m.group(2)
        elif m.group(3) is not None:
            s = re.sub(r"\\\n\s*", "", m.group(3))
            yield re.sub(r"\\(.)", lambda e: {"n": "\n", "t": "\t", "r": "\r", "0": "\0"}.get(e[1], e[1]), s)


def build(statements):
    conn = sqlite3.connect(":memory:")
    for s in statements:
        try:
            conn.executescript(s)
        except (sqlite3.Error, ValueError):
            pass
    edge_rows(conn)
    conn.commit()
    return dump(conn)


def main(out):
    schemas, inputs, counts = {}, [], {}

    # sql-extras: the database of each task's schema, and all 12 tables together
    for name, only in [("extras", None)] + [(f"extras-{k}", k) for k in tasks.SCHEMAS]:
        conn = sqlite3.connect(":memory:")
        tasks.R = random.Random(697)
        tasks.build(conn)
        if only:
            for other, ddl in tasks.SCHEMAS.items():
                if other != only:
                    for t in reversed(re.findall(r"CREATE TABLE (\w+)", ddl)):
                        conn.execute(f"DROP TABLE {t}")
        edge_rows(conn)
        conn.commit()
        schemas[name] = dump(conn)
    schema_of = {t["id"]: t["schema"] for t in tasks.T}
    seen = set()
    with open(EXTRAS / "results/classified.jsonl") as f:
        rows = [json.loads(line) for line in f]
    ran = 0
    for o in rows:
        if o["err_class"] is not None:
            continue
        ran += 1
        key = (schema_of[o["task"]], o["sql"])
        if key not in seen:
            seen.add(key)
            inputs.append({"src": "sql-extras", "dbs": [f"extras-{key[0]}"], "sql": o["sql"]})
    counts["sql-extras"] = {"statements": ran, "distinct": len(seen)}

    for file in ("routing", "differential"):
        text = (ROOT / f"crates/humemdb/tests/{file}.rs").read_text()
        setup = re.compile(r"\s*(CREATE|INSERT)\b", re.I)
        shared = [s for s in literals(text) if setup.match(s) and "{" not in s]
        # one database for each function that creates tables, on top of the file's shared tables
        names = []
        consts = [s for s in literals(text.split("\nfn ")[0]) if setup.match(s)]
        for i, block in enumerate(re.split(r"\n(?=(?:#\[test\]\n)?fn )", text)):
            own = [s for s in literals(block) if setup.match(s) and "{" not in s]
            if own:
                schemas[f"{file}-{i}"] = build(consts + own)
                names.append((i, f"{file}-{i}"))
        schemas[f"{file}-all"] = build(shared)
        total, templates, seen = 0, 0, set()
        for i, block in enumerate(re.split(r"\n(?=(?:#\[test\]\n)?fn )", text)):
            mine = [n for j, n in names if j == i]
            for s in literals(block):
                if not re.match(r"\s*(SELECT|WITH|VALUES)\b", s, re.I):
                    continue
                # a hole is a brace that is not inside a quoted string (JSON literals hold braces)
                if "{" in re.sub(r"'[^']*'", "''", s):
                    templates += 1
                    continue
                total += 1
                if s not in seen:
                    seen.add(s)
                    dbs = mine + [f"{file}-all"] + [n for _, n in names if n not in mine]
                    inputs.append({"src": f"{file}.rs", "dbs": dbs, "sql": s})
        counts[f"{file}.rs"] = {"statements": total, "distinct": len(seen), "templates_left_out": templates}

    out = Path(out)
    (out / "schemas.json").write_text(json.dumps(schemas))
    with open(out / "inputs.jsonl", "w") as f:
        for o in inputs:
            f.write(json.dumps(o) + "\n")
    (out / "input-counts.json").write_text(json.dumps(counts, indent=1))
    print(json.dumps(counts))


if __name__ == "__main__":
    main(sys.argv[1])
