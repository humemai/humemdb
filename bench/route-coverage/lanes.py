"""The MMDBBench document reads, graph lane, and SNB statements sent as SQL, forced to DuckDB."""

import ast
import datetime as dt  # noqa: F401  (the definitions taken from snb.py use it)
import json
import os
import subprocess
import sys
import re
import random
import types
from pathlib import Path

S = Path(".")
MM = Path(os.environ["MMDBBENCH"]) / "experiments"
BIN = os.environ["RUNNER"]


def run(tag, ops):
    (S / f"{tag}.in").write_text("".join(json.dumps(o) + "\n" for o in ops))
    for f in S.glob(f"{tag}.db*"):
        f.unlink()
    subprocess.run([BIN, f"{tag}.db", f"{tag}.in", f"{tag}.out"], check=True)
    res = [json.loads(l) for l in open(f"{tag}.out")]
    errs = [o["error"][:150] for o in res if "error" in o]
    if errs:
        sys.exit(f"{tag}: {len(errs)} load errors, so the reads would compare nothing: {errs[:3]}")
    out = []
    for o in res:
        if o.get("id"):
            r = {
                "id": o["id"],
                "engine": o.get("engine"),
                "reason": o.get("reason"),
                "err": o.get("sqlite_error") or o.get("forced_error"),
                "same": o.get("sqlite") == o.get("forced"),
                "rows": len(o.get("sqlite", [])),
            }
            out.append(r)
            print(
                tag,
                r["id"],
                r["engine"],
                r["rows"],
                "same" if r["same"] else "DIFF",
                (r["err"] or r["reason"] or "")[:150],
            )
    (S / f"{tag}.res.json").write_text(json.dumps(out))


R = random.Random(7)
# documents: the 13 reads of the MMDBBench document lane, texts taken from the SQLite class
src = (MM / "document_lanes/document_engines.py").read_text()
cls = next(n for n in ast.parse(src).body if isinstance(n, ast.ClassDef) and n.name == "DocSQLite")
j = lambda p: f"json_extract(doc, '{p}')"


class Rec:
    def __init__(self):
        self.sql = None

    def execute(self, sql, params=()):
        self.sql = (sql, list(params))
        raise StopIteration


ns = {"json": json}
ops = [{"op": "exec", "text": "CREATE TABLE works (id TEXT PRIMARY KEY, doc TEXT NOT NULL)"}]
docs = []
for i in range(3000):
    d = {
        "id": f"W{i}",
        "type": R.choice(["article", "book", "dataset"]),
        "publication_year": R.randint(2015, 2020),
        "publication_date": f"20{R.randint(15, 20)}-0{R.randint(1, 9)}-1{R.randint(0, 9)}",
        "cited_by_count": R.randint(0, 50),
        "open_access": {"oa_status": R.choice(["gold", "green", "closed"])},
        "ids": {"doi": f"10.1/{i}"},
        "primary_location": {"source": {"id": f"S{R.randint(0, 30)}"}},
        "topics": [{"id": f"T{R.randint(0, 40)}"} for _ in range(R.randint(0, 3))],
        "authorships": [{"countries": [R.choice(["NL", "US", "KR"])], "is_corresponding": R.choice([True, False])}],
        "referenced_works": [f"W{R.randint(0, 2999)}" for _ in range(R.randint(0, 3))],
    }
    docs.append([d["id"], json.dumps(d)])
ops.append({"op": "insert", "text": "INSERT INTO works VALUES (?, ?)", "rows": docs})
for cols in (
    ["type", "publication_year", "cited_by_count"],
    ["cited_by_count"],
    ["publication_year"],
    ["publication_date"],
):
    ops.append(
        {"op": "exec", "text": f"CREATE INDEX ix_{'_'.join(cols)} ON works ({', '.join(j('$.' + c) for c in cols)})"}
    )
ops.append({"op": "exec", "text": "ANALYZE"})
args = {
    "d01": ("W1",),
    "d08": ("article", 2018),
    "d09": (5, 10),
    "d10": ("gold", 2017),
    "d11": ("T3",),
    "d12": (),
    "d13": ("10.1/1*",),
    "d14": (),
    "d15": ("NL",),
    "d16": (2018,),
    "d17": (),
    "d18": ("2016-01-01", "2019-01-01"),
    "d19": ("gold", 2017),
}
for fn in cls.body:
    if isinstance(fn, ast.FunctionDef) and fn.name in args:
        mod = ast.Module(body=[fn], type_ignores=[])
        env = {"json": json}
        exec(compile(mod, "d", "exec"), env)
        self = types.SimpleNamespace(cx=Rec(), j=j)
        try:
            env[fn.name](self, *args[fn.name])
        except StopIteration:
            pass
        sql, p = self.cx.sql
        ops.append({"op": "q", "id": fn.name.upper(), "text": sql, "params": p})
run("doc", ops)
# the nine Cypher texts of the MMDBBench graph lane, on a small graph of the lane's schema
g = (MM / "graph_lanes/graph_engine_bolt.py").read_text()
tree = ast.parse(g)
env = {"DEPTH": 6}
for n in tree.body:
    if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") in ("CYPHER",):
        exec(compile(ast.Module(body=[n], type_ignores=[]), "g", "exec"), env)
hg = (MM / "graph_lanes/graph_engine_humemdb.py").read_text()
schema = re.search(r'SCHEMA = """(.*?)"""', hg, re.S)[1]
ops = [{"op": "cy", "text": s} for s in schema.split(";") if s.strip()]
ops += [
    {
        "op": "cy",
        "text": "CREATE (:Person {id:$i, first_name:$n, city:$c})",
        "params": {"i": i, "n": R.choice(["a", "b", "c"]), "c": R.randint(0, 5)},
    }
    for i in range(200)
]
ops += [{"op": "cy", "text": "CREATE (:Message {id:$i})", "params": {"i": i}} for i in range(600)]
ops += [{"op": "cy", "text": "CREATE (:Tag {id:$i})", "params": {"i": i}} for i in range(20)]
for a, b in {(R.randrange(200), R.randrange(200)) for _ in range(1200)}:
    ops.append(
        {
            "op": "cy",
            "text": "MATCH (x:Person {id:$a}),(y:Person {id:$b}) CREATE (x)-[:KNOWS {since:$s}]->(y)",
            "params": {"a": a, "b": b, "s": R.randint(2000, 2020)},
        }
    )
for m in range(600):
    ops.append(
        {
            "op": "cy",
            "text": "MATCH (x:Message {id:$a}),(y:Person {id:$b}) CREATE (x)-[:HAS_CREATOR]->(y)",
            "params": {"a": m, "b": R.randrange(200)},
        }
    )
    for t in {R.randrange(20) for _ in range(R.randint(0, 3))}:
        ops.append(
            {
                "op": "cy",
                "text": "MATCH (x:Message {id:$a}),(y:Tag {id:$b}) CREATE (x)-[:HAS_TAG]->(y)",
                "params": {"a": m, "b": t},
            }
        )
ops.append({"op": "exec", "text": "ANALYZE"})
for q, t in env["CYPHER"].items():
    p = {"p": 1, "name": "a", "a": 1, "b": 50}
    ops.append({"op": "cq", "id": q, "text": t, "params": {n: p[n] for n in set(re.findall(r"\$(\w+)", t))}})
run("g", ops)
# the SNB reads that MMDBBench sends to HumemDB as SQL, on the per-file tables
_t = ast.parse((Path(__file__).parent / "snb.py").read_text())
_keep = [
    n
    for n in _t.body
    if isinstance(n, (ast.Import, ast.ImportFrom, ast.FunctionDef))
    or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") in ("MM", "DATA", "Q"))
]
_r = R
for n in _keep:
    if not isinstance(n, (ast.Import, ast.ImportFrom)):
        exec(compile(ast.Module(body=[n], type_ignores=[]), "snbhead", "exec"))
sys.path.insert(0, str(Q))
sys.modules["graph_data"] = types.SimpleNamespace(LOAD="load")
import snb_data as sd

S = Path(".")


def snbsql(tag, folder_files, date_text):
    ops = []
    for n in sd.NODES:
        cols = sd.columns(n)

        def ty(c, k):
            return (
                "TEXT"
                if (date_text and c in ("creationDate", "joinDate", "birthday"))
                else ("INTEGER" if k == "int" else "TEXT")
            )

        ops.append(
            {
                "op": "exec",
                "text": f"CREATE TABLE {n}({', '.join(c + ' ' + ty(c, k) + (' PRIMARY KEY' if c == 'id' else '') for c, k in cols)})",
            }
        )
        rows = [
            [
                instant(v)
                if (date_text and c in ("creationDate", "joinDate", "birthday") and v is not None)
                else (json.dumps(v) if isinstance(v, list) else v)
                for (c, _), v in zip(cols, r)
            ]
            for r in sd.rows(str(DATA), n)
        ]
        ops.append({"op": "insert", "text": f"INSERT INTO {n} VALUES ({','.join('?' * len(cols))})", "rows": rows})
    for f, t, a, b, prop in sd.EDGES:
        dated = date_text and prop in ("creationDate", "joinDate")
        ops.append(
            {
                "op": "exec",
                "text": f"CREATE TABLE {f}(src INTEGER NOT NULL REFERENCES {a}(id), dst INTEGER NOT NULL REFERENCES {b}(id){(', ' + prop + (' TEXT' if dated else ' INTEGER')) if prop else ''}, PRIMARY KEY(src,dst))",
            }
        )
        rows = [r[:2] + ([instant(r[2]) if dated else r[2]] if prop else []) for r in sd.rows(str(DATA), f)]
        ops.append(
            {"op": "insert", "text": f"INSERT INTO {f} VALUES ({','.join('?' * (3 if prop else 2))})", "rows": rows}
        )
    ops.append({"op": "exec", "text": "ANALYZE"})
    return ops


def named(text):
    names = []
    st = re.sub(r"(?<![\w\'])[:$]([A-Za-z]\w*)", lambda m: names.append(m[1]) or "?", strip(text))
    return st, names


BI = True
bp = bi_params()
ops = snbsql("bisql", None, True)
for i in (1, 4, 13, 16):
    st, names = named(re.sub(r"(?m)^\s*--.*$", "", (Q / f"snb_bi_queries/humemdb/bi-{i}.sql").read_text()))
    ops.append(
        {
            "op": "q",
            "id": f"BI{i}",
            "text": st.rstrip(";"),
            "params": [(v["$dt"] if isinstance(v, dict) else v) for v in (bp[n] for n in names)],
        }
    )
run("bisql", ops)
ops = snbsql("icsql", None, False)
for k, part in enumerate(
    s for s in (Q / "snb_queries/humemdb/interactive-complex-14.sql").read_text().split(";") if s.strip()
):
    st, names = named(re.sub(r"(?m)^\s*--.*$", "", part))
    ops.append(
        {
            "op": "q",
            "id": f"IC14.{k}",
            "text": st,
            "params": [{"frontier": "[45,47]", "x": 45, "y": 47}[n] for n in names],
        }
    )
run("icsql", ops)
