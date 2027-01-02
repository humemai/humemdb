"""How many refused statements another rule would free: each construct is replaced by an allowed stand-in."""

import json
import subprocess
import sys
import tempfile
import os
import re
import collections
import itertools
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [
    str(REPO / "docs/research/experiments/route-coverage"),
    str(REPO / "docs/research/experiments/sql-extras"),
]
import measure

BIN = os.environ["PROBE"]
rows = [json.loads(l) for l in open("sql.jsonl")]
ref = [r for r in rows if "sqlite_error" not in r and r["heavy"] and r["own"]["engine"] != "duckdb"]


def unquoted(sql, f):
    return "".join(p if p.startswith("'") else f(p) for p in re.split(r"('[^']*')", sql))


def args_of(s, start):
    """s[start] is '('; the top-level arguments and the index after ')'."""
    d, i, cut, out, q = 0, start, start + 1, [], False
    while i < len(s):
        c = s[i]
        if c == "'":
            q = not q
        elif not q:
            if c == "(":
                d += 1
            elif c == ")":
                d -= 1
                if d == 0:
                    return out + [s[cut:i]], i + 1
            elif c == "," and d == 1:
                out.append(s[cut:i])
                cut = i + 1
        i += 1
    raise ValueError(s)


def calls(sql, name, f):
    pos = 0
    while True:
        m = re.compile(r"(?i)\b(%s)\s*\(" % name).search(sql, pos)
        if not m:
            return sql
        a, end = args_of(sql, m.end() - 1)
        new = f([x.strip() for x in a])
        if new is None:
            pos = m.end()
            continue
        sql = sql[: m.start()] + new + sql[end:]
        pos = m.start() + 1


def group_concat(s):
    return calls(s, "group_concat|string_agg", lambda a: f"max({re.split(r'(?i) order by ', a[0])[0]})")


def dates(s):
    s = calls(s, "date", lambda a: f"substr({a[0]}, 1, 10)" if len(a) == 1 else None)
    s = calls(s, "julianday", lambda a: "(u.id * 1.5)")
    return calls(s, "strftime", lambda a: f"({a[1]} / 3600)" if len(a) == 3 else None)


def frame(s):
    return re.sub(r"(?i)(ROWS|RANGE)\s+BETWEEN\s+\d+\s+PRECEDING", r"\1 BETWEEN UNBOUNDED PRECEDING", s)


def modulo(s):
    return unquoted(s, lambda p: p.replace("%", "/"))


def real_int(s):
    return re.sub(r"\b(p\.age) >", r"CAST(\1 AS REAL) >", s)


def int_sum(s):
    def f(a):
        x = " ".join(a[0].split())
        m = re.fullmatch(r"(?i)CASE WHEN (.*) THEN 1( ELSE 0)? END", x)
        if m:
            return f"count(CASE WHEN {m[1]} THEN 1 END)"
        if re.fullmatch(r"\w+ = ('[^']*'|\d+)", x):
            return f"count(CASE WHEN {x} THEN 1 END)"
        return None

    return calls(s, "sum", f)


def mixed_case(s):
    # a REAL sum with the INTEGER 0 as its fallback: write the fallback as a REAL
    return re.sub(r"(THEN r\.value END\)(, 2\))?), 0\)", r"\1, 0.0)", s)


LIFTS = {
    "group_concat (ordered)": group_concat,
    "date functions": dates,
    "moving window frame": frame,
    "% operator": modulo,
    "INTEGER compared with REAL": real_int,
    "SUM of conditions": int_sum,
    "CASE/coalesce of mixed types": mixed_case,
}
texts = list(dict.fromkeys((measure.SCHEMA_OF[r["task"]], r["sql"]) for r in ref))
weight = collections.Counter((measure.SCHEMA_OF[r["task"]], r["sql"]) for r in ref)
names = list(LIFTS)
subsets = [c for n in (1, 2, 3, len(names)) for c in itertools.combinations(names, n)]
variants = collections.defaultdict(list)
vm = {}
for sc, q in texts:
    for sub in subsets:
        n = q
        for name in sub:
            n = LIFTS[name](n)
        vm[sc, q, sub] = n
        if n != q:
            variants[sc].append(n)
res = {}
for sc, v in variants.items():
    v = list(dict.fromkeys(v))
    with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as t:
        t = Path(t)
        measure.build_db(t / "d.db", sc)
        (t / "in").write_text("".join(json.dumps({"key": i, "sql": q}) + "\n" for i, q in enumerate(v)))
        subprocess.run([BIN, t / "d.db", t / "in", t / "out"], check=True)
        for l in (t / "out").read_text().splitlines():
            o = json.loads(l)
            res[sc, v[o["key"]]] = o


def ok(k, sub):
    o = res.get((k[0], vm[(*k, sub)]))
    return bool(o) and o.get("engine") == "duckdb"


for sub in subsets:
    freed = sum(weight[k] for k in texts if ok(k, sub))
    if len(sub) == 1 or len(sub) == len(names):
        print(freed, " + ".join(sub))
for n in (2, 3):
    best = sorted(((sum(weight[k] for k in texts if ok(k, s)), s) for s in subsets if len(s) == n), reverse=True)[:4]
    for f, s in best:
        print("best", n, f, s)
print("still refused with all lifted")
for k in texts:
    if not ok(k, tuple(names)):
        o = res.get((k[0], vm[(*k, tuple(names))]))
        print(
            weight[k],
            o and (o.get("reason") or o.get("sqlite_error") or o.get("forced_error")),
            " ".join(k[1].split())[:200],
        )
