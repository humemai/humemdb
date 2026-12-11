"""The tables of the agent check, from raw/ and ledger.jsonl (so no figure is typed)."""
import collections
import json
import pathlib
import re

HERE = pathlib.Path(__file__).parent
rows = [json.loads(p.read_text()) for p in sorted((HERE / "raw").glob("*.json"))]
models = sorted({r["model"] for r in rows})
for form in sorted({r["form"] for r in rows}):
    print(f"Cell `{form}`:\n")
    print("| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |")
    print("|---|---|---|---|---|---|---|")
    for m in models:
        rs = [r for r in rows if r["model"] == m and r["form"] == form]
        if not rs:
            continue

        def within(k):
            return sum(1 for r in rs if r["full_round"] is not None and r["full_round"] <= k)

        never = sum(1 for r in rs if r["full_round"] is None)
        print(f"| {m} | {len(rs)} | {within(0)} | {within(1)} | {within(2)} | {within(3)} | {never} |")
    print()
    print("| model | refusal or notice seen | times | followed by the next answer |")
    print("|---|---|---|---|")
    for m in models:
        seen, fol = collections.Counter(), collections.Counter()
        for r in rows:
            if r["model"] != m or r["form"] != form:
                continue
            for k, rd in enumerate(r["rounds"]):
                ref = rd.get("refused")
                if ref:
                    seen[ref["class"]] += 1
                    fol[ref["class"]] += bool(ref.get("followed"))
                nxt = "\n".join(r["rounds"][k + 1]["accepted"]) if k + 1 < len(r["rounds"]) else ""
                for msg in rd.get("notices") or []:
                    # a notice of a script that ran (#520): followed when the next answer types the
                    # property it names, on the label it names
                    t = re.search(r"the property (`(?:[^`]|``)+`|\w+) of (`(?:[^`]|``)+`|\w+) has no type", msg)
                    cls = "notice: key leaves its property untyped, IS :: named" if t else "notice: other"
                    seen[cls] += 1
                    if t:
                        prop, label = (re.escape(n.strip("`").replace("``", "`")) for n in t.groups())
                        fol[cls] += bool(
                            re.search(rf"\(\s*\w*\s*:\s*`?{label}`?\s*\)\s*REQUIRE\s+\w+\.`?{prop}`?\s+IS\s*::", nxt, re.I)
                        )
        for c, k in seen.most_common():
            print(f"| {m} | {c} | {k} | {fol[c]} |")
    print()
calls = [json.loads(x) for x in (HERE / "ledger.jsonl").read_text().splitlines() if x.strip()]
print(f"{len(calls)} calls, {sum(c['usd'] for c in calls):.4f} USD")
