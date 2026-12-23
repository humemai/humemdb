"""How many agent-written statements may run on the DuckDB copy, and what the rest would do there.

  uv run --no-project --with duckdb==2.0.1 python measure.py measure   # build the probe, run, write results/outcomes.jsonl
  uv run --no-project --with duckdb==2.0.1 python measure.py tables    # results/tables.md from the result files
  ...                                        python measure.py rules    # results/rules.jsonl, needs a patched library

The statements are the 1,200 of ../sql-extras (no model is called here). `measure` copies probe.rs
into crates/humemdb/examples/, runs it, and removes it. Set CARGO_TARGET_DIR to reuse a build.

`rules` needs all-reasons.patch (`git apply` it at the commit named in results/outcomes.jsonl, and do
not commit the result). It changes `meaning_kept` in crates/humemdb/src/routing.rs: instead of returning
at the first failed rule it records every failed rule, and returns their messages joined by U+001F as the
reason. results/rules.jsonl is what it wrote for the commit named in results/outcomes.jsonl; `tables`
reads it as data.
"""

import json
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
EXTRAS = HERE.parent / "sql-extras"
RES = HERE / "results"
sys.path.insert(0, str(EXTRAS))
import tasks  # noqa: E402

# Heavy: the answer needs an aggregate, a window, or a join or correlated subquery over a whole
# table. Lookup: everything else, that is a filter, a projection, or a walk or aggregate that starts
# from one given entity (one person, one sensor, one company). Decided per task from its text.
LOOKUP = set("m01 m06 m07 m10 e01 e08 e09 t09 t12 t13 g01 g02 g03 g06 g07 g11".split())


def statements():
    with open(EXTRAS / "results/classified.jsonl") as f:
        return [json.loads(line) for line in f]


def build(conn):
    """The fixed rows. tasks.py draws them from one module-wide generator, so it is seeded again."""
    tasks.R = random.Random(697)
    tasks.build(conn)


# Two layouts of the database a statement meets: `own` holds only the tables of its task's schema (2 to 4
# tables), `all` holds the 12 tables of the four schemas together. The router reads column types by
# name across every table, so the two can differ.
LAYOUTS = ("own", "all")
SCHEMA_OF = {t["id"]: t["schema"] for t in tasks.T}


def tables_of(ddl):
    return re.findall(r"CREATE TABLE (\w+)", ddl)


def build_db(path, schema=None):
    conn = sqlite3.connect(path)
    build(conn)
    if schema:
        for other, ddl in tasks.SCHEMAS.items():
            if other != schema:
                for name in reversed(tables_of(ddl)):
                    conn.execute(f"DROP TABLE {name}")
    conn.commit()
    conn.close()


def probe():
    """Run probe.rs on every statement in both layouts; returns {(layout, schema, sql): outcome}."""
    example = ROOT / "crates/humemdb/examples/route_coverage_probe.rs"
    shutil.copy(HERE / "probe.rs", example)
    try:
        subprocess.run(
            ["cargo", "build", "-q", "-p", "humemdb", "--features", "analytics", "--example", "route_coverage_probe"],
            cwd=ROOT,
            check=True,
        )
    finally:
        example.unlink()
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
    wanted = list(dict.fromkeys((SCHEMA_OF[s["task"]], s["sql"]) for s in statements()))
    found = {}
    for layout in LAYOUTS:
        for schema in tasks.SCHEMAS:
            sqls = [q for sc, q in wanted if sc == schema]
            with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as tmp:
                tmp = Path(tmp)
                build_db(tmp / "data.db", schema if layout == "own" else None)
                (tmp / "in.jsonl").write_text(
                    "".join(json.dumps({"key": i, "sql": q}) + "\n" for i, q in enumerate(sqls))
                )
                subprocess.run(
                    [
                        target / "debug/examples/route_coverage_probe",
                        tmp / "data.db",
                        tmp / "in.jsonl",
                        tmp / "out.jsonl",
                    ],
                    check=True,
                )
                out = [json.loads(line) for line in (tmp / "out.jsonl").read_text().splitlines()]
            assert len(out) == len(sqls)
            found.update({(layout, schema, sqls[o["key"]]): o for o in out})
    return found


def duck(sqls):
    """The text unchanged on a plain DuckDB database with the same rows, typed as HumemDB's copy types them."""
    import duckdb

    conn = duckdb.connect(":memory:")

    class W:
        def executescript(self, s):
            body = "\n".join(ln for ln in s.splitlines() if not ln.strip().startswith("--"))
            body = body.replace(" REAL", " DOUBLE").replace(" INTEGER", " BIGINT")
            for part in [p for p in body.split(";") if p.strip()]:
                conn.execute(part)

        def executemany(self, q, rows):
            conn.executemany(q, rows)

    build(W())
    out = {}
    for q in sqls:
        try:
            out[q] = {"rows": [[cell(v) for v in row] for row in conn.execute(q).fetchall()]}
        except Exception as e:  # noqa: BLE001
            out[q] = {"error": f"{type(e).__name__}: {e}".splitlines()[0][:300]}
    return out


def cell(v):
    """A value in the probe's tagged form."""
    if v is None:
        return None
    if isinstance(v, int):  # bool too
        return {"i": int(v)}
    if type(v).__name__ in ("float", "Decimal"):
        return {"r": repr(float(v))}
    if isinstance(v, str) or type(v).__name__ in ("date", "datetime"):
        return {"t": str(v)}
    return {"o": repr(v)}


def plain(c):
    """A cell as run_sql.py compares it: numbers rounded to 6 places, 3 equal to 3.0."""
    if c is None:
        return None
    ((k, v),) = c.items()
    return round(float(v), 6) if k == "r" else v


def compare(want, got):
    """'same' (to the type and the bit), 'same value' (6 places, int equal to real), 'order' or 'different'."""
    if want == got:
        return "same"
    a = [[plain(c) for c in r] for r in want]
    b = [[plain(c) for c in r] for r in got]
    if a == b:
        return "same value"
    if sorted(map(repr, a)) == sorted(map(repr, b)):
        return "order"

    # an integer and the equal real must still sort alike
    def norm(rows):
        return sorted(repr([float(x) if isinstance(x, int) else x for x in r]) for r in rows)

    return "order" if norm(a) == norm(b) else "different"


def unordered(sql):
    return "order by" not in " ".join(sql.lower().split())


def judged(want, got, sql):
    c = compare(want, got)
    # without ORDER BY the order of rows is no part of the answer
    return "same value" if c == "order" and unordered(sql) else c


def measure():
    found = probe()
    plain_duck = duck(list(dict.fromkeys(q for (_, _, q), o in found.items() if "sqlite" in o)))
    commit = subprocess.run(
        ["git", "merge-base", "HEAD", "origin/main"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout.strip()
    with open(RES / "outcomes.jsonl", "w") as f:
        for s in statements():
            both = {layout: found[layout, SCHEMA_OF[s["task"]], s["sql"]] for layout in LAYOUTS}
            r = {"key": s["key"], "task": s["task"], "model": s["model"], "prompt": s["prompt"], "commit": commit}
            own = both["own"]
            assert ("sqlite" in own) == ("sqlite" in both["all"])
            if "sqlite" not in own:
                r["sqlite_error"] = own["sqlite_error"]
            else:
                assert own["sqlite"] == both["all"]["sqlite"] or unordered(s["sql"])
                for layout, o in both.items():
                    assert "forced_error" not in o, o
                    r[layout] = {"engine": o["engine"], "reason": o["reason"]}
                    if o["engine"] == "duckdb":
                        r[layout]["copy_vs_sqlite"] = judged(o["sqlite"], o["forced"], s["sql"])
                d = plain_duck[s["sql"]]
                if "error" in d:
                    r["duck"] = "raises"
                    r["duck_error"] = d["error"]
                else:
                    r["duck"] = judged(own["sqlite"], d["rows"], s["sql"])
            f.write(json.dumps(r) + "\n")


def rules():
    found = probe()
    with open(RES / "rules.jsonl", "w") as f:
        for s in statements():
            r = {"key": s["key"]}
            for layout in LAYOUTS:
                o = found[layout, SCHEMA_OF[s["task"]], s["sql"]]
                if "sqlite" in o:
                    r[layout] = [] if o["engine"] == "duckdb" else o["reason"].split("\x1f")
            if len(r) > 1:
                f.write(json.dumps(r) + "\n")


if __name__ == "__main__":
    {"measure": measure, "rules": rules, "tables": lambda: __import__("report").write()}[sys.argv[1]]()
