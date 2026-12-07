"""Print the task x arm table from results.jsonl and the sol/ files (python summarize.py RUNDIR)."""
import json, os, statistics, sys
d = sys.argv[1]
rows = [json.loads(l) for l in open(os.path.join(d, "results.jsonl"))]
def loc(sol):
    n = 0
    for l in open(os.path.join(d, "sol", sol)):
        s = l.strip()
        if s and not s.startswith("#"):
            n += 1
    return n
tasks = sorted({r["task"] for r in rows})
print("| task | arm | pass | median ops | errors hit | median code lines |")
print("|---|---|---|---|---|---|")
tot = {}
for t in tasks:
    for arm in ("sql", "handle"):
        c = [r for r in rows if r["task"] == t and r["arm"] == arm]
        ok = sum(r["ok"] for r in c)
        errs = sum(len(r["errors"]) for r in c)
        print(f"| {t} | {arm} | {ok}/{len(c)} | {statistics.median(r['ops'] for r in c):g} | {errs} | {statistics.median(loc(r['sol']) for r in c):g} |")
        a = tot.setdefault(arm, [0, 0, 0]); a[0] += ok; a[1] += len(c); a[2] += errs
print()
for arm, (ok, n, e) in tot.items():
    print(f"total {arm}: pass {ok}/{n}, errors hit {e}")
print("runs:", len(rows))
