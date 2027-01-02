"""The SNB interactive complex reads (with --bi, the BI reads) of MMDBBench in Cypher, forced to DuckDB."""

import json
import os
import re
import subprocess
import sys
import collections
import datetime as dt
from pathlib import Path

S = Path(".")
MM = Path(os.environ["MMDBBENCH"])
sys.path[:0] = [str(MM / "experiments/graph_lanes")]
import types

sys.modules.setdefault("graph_data", types.SimpleNamespace(LOAD="load"))
import snb_data as sd

DATA = Path(os.environ["SNB_DATA"])
BIN = os.environ["RUNNER"]
Q = MM / "experiments/graph_lanes"
BI = "--bi" in sys.argv


def instant(ms):
    return dt.datetime.fromtimestamp(ms // 1000, dt.UTC).isoformat()


def graph_ops():
    ops = []
    stamp = {"creationDate", "joinDate"} if BI else set()

    def val(c, v):
        if v is None:
            return None
        if BI and c in stamp:
            return {"$dt": instant(v)}
        if BI and c == "birthday":
            return {"$d": instant(v)[:10]}
        return v

    def typ(c, k):
        if BI and c in stamp:
            return "TIMESTAMPTZ"
        if BI and c == "birthday":
            return "DATE"
        return {"int": "INT64", "list": "STRING[]", "str": "STRING"}[k]

    for n in sd.NODES:
        cols = sd.columns(n)
        ops.append(
            {
                "op": "cy",
                "text": f"CREATE NODE TABLE {n}({', '.join(f'{c} {typ(c, k)}' for c, k in cols)}, PRIMARY KEY (id))",
            }
        )
    for t in sd.TYPES:
        es = [e for e in sd.EDGES if e[1] == t]
        pairs = ", ".join(f"FROM {e[2]} TO {e[3]}" for e in es)
        prop = next((e[4] for e in es if e[4]), None)
        ops.append(
            {"op": "cy", "text": f"CREATE REL TABLE {t}({pairs}{', ' + prop + ' ' + typ(prop, 'int') if prop else ''})"}
        )
    for w in ("BI15_WEIGHT", "BI19_WEIGHT", "BI20_WEIGHT"):
        ops.append({"op": "cy", "text": f"CREATE REL TABLE {w}(FROM Person TO Person, weight DOUBLE)"})
    for n in sd.NODES:
        cols = sd.columns(n)
        for r in sd.rows(str(DATA), n):
            p = {c: val(c, v) for (c, _), v in zip(cols, r) if v is not None and v != []}
            ops.append({"op": "cy", "text": f"CREATE (:{n} {{{', '.join(f'{c}: ${c}' for c in p)}}})", "params": p})
    for f, t, a, b, prop in sd.EDGES:
        for r in sd.rows(str(DATA), f):
            p = {"a": r[0], "b": r[1]}
            extra = ""
            if prop:
                p["p"] = val(prop, r[2])
                extra = f" {{{prop}: $p}}"
            ops.append(
                {
                    "op": "cy",
                    "text": f"MATCH (x:{a} {{id: $a}}), (y:{b} {{id: $b}}) CREATE (x)-[:{t}{extra}]->(y)",
                    "params": p,
                }
            )
    if BI:
        ops.append({"op": "exec", "text": "__dates__"})
    ops.append({"op": "exec", "text": "ANALYZE"})
    return ops


def relabel(t):
    for sup, subs in (
        ("Message", "Post|Comment"),
        ("Place", "City|Country|Continent"),
        ("Organisation", "University|Company"),
    ):
        t = re.sub(rf":{sup}\b", ":" + subs, t)
    return t


def text_of(folder, name):
    for sub in ["humemdb"] + ([] if BI else ["fixed"]) + ["cypher"]:
        for ext in (".cypher", ".sql"):
            p = Q / folder / sub / (name + ext)
            if p.exists():
                return p.read_text(), ext


def strip(t):
    return re.sub(r"(?m)(^|\s)//.*$", "", re.sub(r"/\*.*?\*/", "", t, flags=re.S)).strip()


def bi_params():
    name = lambda f: [r[1] for r in sd.rows(str(DATA), f)]
    rows = {n: list(sd.rows(str(DATA), n)) for n in ("Person", "Post", "Country", "Tag", "TagClass", "City")}
    msg = sorted(r[2] for r in rows["Post"])
    mid = msg[len(msg) // 2]
    lo = msg[0]
    hi = msg[-1]
    d = lambda ms: {"$dt": instant(ms)}
    langs = sorted({r[5] for r in rows["Post"] if r[5]})
    tag = name("Tag")
    tc = name("TagClass")
    co = name("Country")
    ids = [r[0] for r in rows["Person"]]
    return {
        "datetime": d(mid),
        "date": d(mid),
        "dateA": d(mid),
        "dateB": d(hi),
        "startDate": d(lo),
        "endDate": d(hi),
        "tag": tag[0],
        "tagA": tag[0],
        "tagB": tag[-1],
        "tagClass": tc[0],
        "country": co[0],
        "country1": co[0],
        "country2": co[-1],
        "company": name("Company")[0],
        "personId": ids[0],
        "person1Id": ids[0],
        "person2Id": ids[-1],
        "city1Id": rows["City"][0][0],
        "city2Id": rows["City"][-1][0],
        "languages": langs,
        "lengthThreshold": 100,
        "maxPathDistance": 3,
        "minPathDistance": 1,
        "delta": 12,
        "maxKnowsLimit": 5,
    }


def queries():
    out = []
    if BI:
        params = bi_params()
        for i in range(1, 21):
            text, ext = text_of("snb_bi_queries", f"bi-{i}")
            if ext == ".sql":
                continue
            stmts = [s for s in strip(text).split(";") if s.strip()]
            out.append((f"BI{i}", [relabel(s) for s in stmts], params))
    else:
        ops = [json.loads(l) for l in open(DATA / "ops.jsonl")]
        for i in range(1, 15):
            q = f"IC{i}"
            p = next(o["p"] for o in ops if o["q"] == q)
            text, ext = text_of("snb_queries", f"interactive-complex-{i}")
            if ext == ".sql":
                continue
            out.append((q, [relabel(strip(text))], p))
    return out


ops = graph_ops()
n_load = len(ops)
if BI:
    # what HumemDB asks for before it compares a date column
    i = next(i for i, o in enumerate(ops) if o.get("text") == "__dates__")
    ops[i : i + 1] = []
qs = queries()
for q, stmts, p in qs:
    for k, s in enumerate(stmts):
        used = {n: p[n] for n in set(re.findall(r"\$(\w+)", s)) if n in p}
        ops.append({"op": "cq", "id": f"{q}.{k}", "text": s, "params": used})
tag = "bi" if BI else "ic"
(S / f"{tag}.in").write_text("".join(json.dumps(o) + "\n" for o in ops))
db = S / f"{tag}.db"
for f in S.glob(f"{tag}.db*"):
    f.unlink()
subprocess.run([BIN, db, S / f"{tag}.in", S / f"{tag}.out"], check=True)
res = [json.loads(l) for l in open(S / f"{tag}.out")]
errs = collections.Counter(o["error"][:250] for o in res if "error" in o)
print("load errors", sum(errs.values()), list(errs.items())[:5])
for o in res:
    if o.get("id"):
        print(
            o["id"],
            o.get("engine"),
            "rows",
            len(o.get("sqlite", [])),
            "same" if o.get("sqlite") == o.get("forced") else "DIFF",
            "|",
            (o.get("reason") or o.get("sqlite_error") or o.get("forced_error") or "")[:600],
        )
# a second pass with the date indexes HumemDB asked for, and the planner's own flags
idx = []
for _ in range(4):
    new = []
    for o in res:
        m = re.search(r"run: (CREATE INDEX .*)$", o.get("sqlite_error") or o.get("error") or "", re.S)
        if m and m[1] not in idx:
            new.append(m[1])
            idx.append(m[1])
    full = ops[: n_load - 1] + [{"op": "exec", "text": i} for i in idx] + ops[n_load - 1 :]
    (S / f"{tag}.in").write_text("".join(json.dumps(o) + "\n" for o in full))
    for f in S.glob(f"{tag}.db*"):
        f.unlink()
    p = subprocess.run(
        [BIN, db, S / f"{tag}.in", S / f"{tag}.out"],
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, "COPYDIAG": "1"},
    )
    res = [json.loads(l) for l in open(S / f"{tag}.out")]
    if not new:
        break
diag, cur = {}, None
for line in p.stderr.splitlines():
    if line.startswith("ID "):
        cur = json.loads(line[3:])
    elif cur and line.startswith(("DIAG ", "PLAN ")):
        diag.setdefault(cur, {})[line[:4]] = line[5:]
print("indexes", len(idx), "errors", [o["error"][:200] for o in res if "error" in o][:3])
failed = [o["error"][:200] for o in res if "error" in o]
if failed:
    sys.exit(f"{len(failed)} setup errors, so the reads would see part of the graph: {failed[:3]}")
out = []
for o in res:
    if o.get("id"):
        d = diag.get(o["id"], {})
        r = {
            "id": o["id"],
            "engine": o.get("engine"),
            "reason": o.get("reason"),
            "err": o.get("sqlite_error") or o.get("forced_error"),
            "same": o.get("sqlite") == o.get("forced"),
            "rows": len(o.get("sqlite", [])),
            "diag": d.get("DIAG"),
            "plan": sorted(set((d.get("PLAN") or "").split())),
        }
        out.append(r)
        print(
            r["id"],
            r["engine"],
            r["rows"],
            "same" if r["same"] else "DIFF",
            r["diag"],
            r["plan"],
            (r["err"] or r["reason"] or "")[:200],
        )
(S / f"{tag}.res.json").write_text(json.dumps(out))
