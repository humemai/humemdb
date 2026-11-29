"""Summarize parse-results.jsonl: per parser, what it accepts and rejects. Usage: parse_summary.py results.jsonl out.json"""
import json, sys
from collections import Counter, defaultdict
rows = [json.loads(l) for l in open(sys.argv[1])]
S = defaultdict(Counter); msgs = defaultdict(Counter); snb_fail = defaultdict(list); times = defaultdict(list)
for r in rows:
    p = r["parser"]; times[p].append(r["us"])
    syn = "SyntaxError" in r["error"] and "compile time" in r["error"]
    if r["source"] == "snb":
        S[p]["snb_total"] += 1; S[p]["snb_ok"] += r["verdict"] == "accept"
        if r["verdict"] != "accept": snb_fail[p].append(r["id"].replace("interactive-", ""))
        continue
    if r["verdict"] == "panic": S[p]["panic"] += 1
    if syn:
        S[p]["syntax_err_total"] += 1; S[p]["syntax_err_rejected"] += r["verdict"] != "accept"
        continue
    S[p]["valid_total"] += 1; S[p]["valid_ok"] += r["verdict"] == "accept"
    if r["v0"]:
        S[p]["v0_total"] += 1; S[p]["v0_ok"] += r["verdict"] == "accept"
        if r["verdict"] != "accept": msgs[p][r["group"]] += 1
out = {}
for p, c in S.items():
    t = sorted(times[p])
    out[p] = dict(c, median_us=t[len(t)//2], max_ms=round(t[-1]/1000, 1), snb_fail=snb_fail[p], v0_fail_groups=dict(msgs[p].most_common(6)))
json.dump(out, open(sys.argv[2], "w"), indent=1)
for p, v in out.items(): print(p, json.dumps(v))
