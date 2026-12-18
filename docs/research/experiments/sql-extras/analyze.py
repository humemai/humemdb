"""Judge the recorded responses, classify their syntax, and write the count tables (issue #697).

  uv run --no-project --python 3.12 python -I analyze.py RAW.jsonl WORKDIR OUTDIR WHEEL_MAIN

Runs every statement on humemdb 0.4.0, on the wheel built from main, and on DuckDB (through
run_sql.py), compares with the reference answers, classifies the syntax, and writes
OUTDIR/classified.jsonl, OUTDIR/summary.json, and OUTDIR/tables.md.
"""

import collections
import json
import os
import random
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import classify
import tasks

raw, work, outdir, wheel = sys.argv[1:5]
os.makedirs(work, exist_ok=True)
os.makedirs(outdir, exist_ok=True)
TASK = {x["id"]: x for x in tasks.T}
COMMON_TASKS = 3  # the limit for "common" in the plan: distinct tasks, in both models, under the sqlite prompt


def extract(text):
    blocks = re.findall(r"```(?:sql)?\s*\n(.*?)```", text, re.S)
    if len(blocks) > 1:
        return None, "multi"
    body = blocks[0] if blocks else text
    parts = classify.split_statements(body)
    if len(parts) != 1:
        return None, "multi" if parts else "empty"
    return parts[0], None


def ident(src, label):
    import hashlib

    h = hashlib.sha256(open(src, "rb").read() + open(os.path.join(HERE, "run_sql.py"), "rb").read())
    h.update((wheel if label == "main" else label).encode())
    if label == "main":
        h.update(open(wheel, "rb").read())
    return h.hexdigest()


def run(engine, label, src, dst):
    if os.path.exists(dst) and os.path.exists(dst + ".src") and open(dst + ".src").read() == ident(src, label):
        return
    cmd = ["uv", "run", "--no-project", "--python", "3.12"]
    cmd += ["--with", {"v040": "humemdb==0.4.0", "main": wheel, "duck": "duckdb"}[label]]
    cmd += ["python", "-I", os.path.join(HERE, "run_sql.py"), engine, src, dst]
    subprocess.run(cmd, check=True)
    open(dst + ".src", "w").write(ident(src, label))


rows = [json.loads(line) for line in open(raw)]
stm = []
for i, r in enumerate(rows):
    sql, why = extract(r["text"])
    stm.append(dict(r, key=str(i), sql=sql, nosql=why))
src = os.path.join(work, "in.jsonl")
with open(src, "w") as f:
    for s in stm:
        if s["sql"]:
            f.write(json.dumps({"key": s["key"], "sql": s["sql"]}) + "\n")
with open(os.path.join(work, "ref_in.jsonl"), "w") as f:
    for x in tasks.T:
        f.write(json.dumps({"key": x["id"], "sql": x["ref"]}) + "\n")
run("humemdb", "v040", os.path.join(work, "ref_in.jsonl"), os.path.join(work, "ref.jsonl"))
for engine, label in (("humemdb", "v040"), ("humemdb", "main"), ("duckdb", "duck")):
    run(engine, label, src, os.path.join(work, f"out_{label}.jsonl"))
ref = {}
for line in open(os.path.join(work, "ref.jsonl")):
    r = json.loads(line)
    assert r["ok"], r
    ref[r["key"]] = r["rows"]
res = {lab: {json.loads(l)["key"]: json.loads(l) for l in open(os.path.join(work, f"out_{lab}.jsonl"))} for lab in ("v040", "main", "duck")}


def same(task, got):
    want = ref[task]
    if TASK[task]["ordered"]:
        return got == want
    return sorted(map(repr, got)) == sorted(map(repr, want))


def error_class(err):
    e = err.split(": ", 1)[-1]
    m = re.search(r"no such function: (\w+)", e)
    if m:
        return "fn:" + m.group(1).lower()
    m = re.search(r'near "([^"]*)": syntax error', e)
    if m:
        return "near:" + m.group(1).lower()
    return "err:" + re.sub(r"\W+", " ", e)[:40].strip().lower()


for s in stm:
    s["classes"] = sorted(classify.classes(s["sql"])) if s["sql"] else []
    for lab in ("v040", "main", "duck"):
        if not s["sql"]:
            s[lab] = "no_sql"
            continue
        r = res[lab][s["key"]]
        if not r["ok"]:
            s[lab] = "refused"
            s[lab + "_err"] = r["error"]
        else:
            s[lab] = "right" if same(s["task"], r["rows"]) else "wrong"
    s["err_class"] = error_class(s["v040_err"]) if s["v040"] == "refused" else None
with open(os.path.join(outdir, "classified.jsonl"), "w") as f:
    for s in stm:
        f.write(json.dumps({k: v for k, v in s.items() if k not in ("tin", "tout", "usd")}) + "\n")

# ---- tables
CELLS = [(m, p) for p in ("sqlite", "plain") for m in ("haiku", "sonnet")]
out = []


def table(head, body):
    out.append("| " + " | ".join(head) + " |")
    out.append("|" + "|".join("---" if i == 0 else "---:" for i in range(len(head))) + "|")
    for r in body:
        out.append("| " + " | ".join(" ".join(str(c).split()).replace("|", "\\|") for c in r) + " |")
    out.append("")


# outcomes
out.append("### Outcomes of all statements\n")
body = []
for m, p in CELLS:
    sel = [s for s in stm if s["model"] == m and s["prompt"] == p]
    for lab, name in (("v040", "0.4.0"), ("main", "main"), ("duck", "DuckDB")):
        c = collections.Counter(s[lab] for s in sel)
        body.append([m, p, name, len(sel), c["right"], c["wrong"], c["refused"], c["no_sql"]])
table(["model", "prompt", "engine", "statements", "right", "wrong", "refused", "no statement"], body)

# per class
allc = collections.Counter()
for s in stm:
    for c in s["classes"]:
        allc[c] += 1
errc = collections.Counter(s["err_class"] for s in stm if s["err_class"])


def stats(c, m, p):
    sel = [s for s in stm if s["model"] == m and s["prompt"] == p and c in s["classes"]]
    return len(sel), len({s["task"] for s in sel})


def verdict(c):
    cm = all(stats(c, m, "sqlite")[1] >= COMMON_TASKS for m in ("haiku", "sonnet"))
    seen = any(stats(c, m, p)[0] for m, p in CELLS)
    only_plain = not any(stats(c, m, "sqlite")[0] for m in ("haiku", "sonnet")) and seen
    return "common" if cm else ("seen only with plain" if only_plain else ("seen" if seen else "-"))


out.append("### Syntax pieces: statements (tasks) by model and prompt\n")
CANDIDATES = ["asof_join", "pivot", "unpivot", "group_by_all", "qualify", "distinct_on", "ilike", "cast_colon", "star_exclude",
              "rollup", "cube", "grouping_sets", "semi_join", "anti_join", "positional_join", "interval_literal", "typed_literal",
              "from_generate_series", "fn:greatest", "fn:least", "fn:date_trunc", "fn:to_char", "fn:string_agg", "fn:array_agg", "fn:time_bucket"]
for c in CANDIDATES:
    allc.setdefault(c, 0)
order = sorted(allc, key=lambda c: (-sum(stats(c, m, "sqlite")[0] for m in ("haiku", "sonnet")), -allc[c], c))
body = []
for c in order:
    cells = [f"{stats(c, m, p)[0]} ({stats(c, m, p)[1]})" for m, p in CELLS]
    sel = [s for s in stm if c in s["classes"]]
    k = collections.Counter(s["v040"] for s in sel)
    kd = collections.Counter(s["duck"] for s in sel)
    body.append([f"`{c}`"] + cells + [verdict(c), f"{k['right']}/{k['wrong']}/{k['refused']}", f"{kd['right']}/{kd['wrong']}/{kd['refused']}"])
table(["piece", "haiku sqlite", "sonnet sqlite", "haiku plain", "sonnet plain", "class", "0.4.0 right/wrong/refused", "DuckDB right/wrong/refused"], body)

out.append("### What HumemDB 0.4.0 refused, by the first thing SQLite did not accept\n")
body = [[f"`{c}`", n] for c, n in errc.most_common(25)]
table(["error", "statements"], body)

# DuckDB on the statements that are right on SQLite
out.append("### Statements right on 0.4.0 that DuckDB does not answer the same (point 3 of the rule)\n")
dd = [x for x in stm if x["v040"] == "right" and x["duck"] != "right"]
by = collections.Counter()
for x in dd:
    if x["duck"] == "refused":
        by[("refused", x["duck_err"].split(":", 1)[-1].strip()[:70])] += 1
    else:
        by[("wrong", x["task"])] += 1
table(["DuckDB outcome", "cause or task", "statements"], [[a, f"`{b}`", n] for (a, b), n in by.most_common(30)])
out.append(f"{len(dd)} of {sum(1 for x in stm if x['v040'] == 'right')} statements that are right on 0.4.0 are not right on DuckDB.\n")

# wrong answers
out.append("### Runs but gives a wrong answer on 0.4.0\n")
wr = [s for s in stm if s["v040"] == "wrong"]
byc = collections.Counter()
for s in wr:
    for c in (s["classes"] or ["(sqlite syntax only)"]):
        byc[c] += 1
table(["piece in the statement", "wrong statements"], [[f"`{c}`", n] for c, n in byc.most_common()])
withc = [s for s in wr if s["classes"]]
out.append(f"Of {len(wr)} wrong statements, {len(withc)} contain a DuckDB or PostgreSQL piece from the list.\n")

# main vs 0.4.0
diff = [s for s in stm if s["v040"] != s["main"]]
out.append(f"### 0.4.0 against main\n\n{len(diff)} statements get another outcome on main than on 0.4.0.\n")
body = [[s["task"], s["model"], s["prompt"], ",".join(s["classes"]) or "-", f"{s['v040']} -> {s['main']}"] for s in diff[:40]]
if body:
    table(["task", "model", "prompt", "pieces", "outcome"], body)

open(os.path.join(outdir, "tables.md"), "w").write("\n".join(out))
summary = dict(statements=len(stm), common_limit_tasks=COMMON_TASKS, classes={c: dict(total=allc[c], verdict=verdict(c)) for c in order})
json.dump(summary, open(os.path.join(outdir, "summary.json"), "w"), indent=1)
rnd = random.Random(1697)
sample = rnd.sample(stm, 50)
with open(os.path.join(work, "sample50.txt"), "w") as f:
    for s in sample:
        f.write(f"--- key {s['key']} task {s['task']} found: {s['classes']}\n{s['sql']}\n")
print(f"{len(stm)} statements; {len(diff)} differ main vs 0.4.0; wrote tables")
