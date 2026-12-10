"""Generate the markdown tables from summary.json and ledger.jsonl (numbers are never typed by hand)."""
import json, pathlib, collections
H = pathlib.Path(__file__).parent
S = json.loads((H / "summary.json").read_text())
led = [json.loads(l) for l in (H / "ledger.jsonl").read_text().splitlines() if l.strip()]
short = lambda m: m.replace("claude-", "")
FN = {"ladybug": "graph-table DDL (`CREATE NODE TABLE`)", "neo4j_constraints": "Neo4j constraints", "graph_type": "graph type (`ALTER CURRENT GRAPH TYPE SET`)"}
rows = ["| form | model | well-formed | typed (mean share of properties) | keyed | endpoints declared |", "| --- | --- | --- | --- | --- | --- |"]
for k, v in S["forms"].items():
    f, m = k.split("|")
    if f.startswith("unprompted"): continue
    ep = "not expressible" if f == "neo4j_constraints" else f"{v['endpoints']}/{v['n']}"
    rows.append(f"| {FN[f]} | {short(m)} | {v['wf']}/{v['n']} | {v['typed_mean']:.2f} | {v['keyed']}/{v['n']} | {ep} |")
forms = "\n".join(rows)
un = collections.defaultdict(dict)
for k, n in S["unprompted"].items():
    m, c = k.split("|"); un[m][c] = n
choices = sorted({c for d in un.values() for c in d})
CN = {"ladybug": "graph-table DDL", "neo4j_constraints": "Neo4j constraints", "graph_type": "graph type", "none": "no DDL", "sql_tables": "SQL tables", "sql_pgq": "SQL/PGQ", "index_only": "index only"}
rows = ["| model | " + " | ".join(CN[c] for c in choices) + " | samples |", "| --- | " + " | ".join("---" for _ in choices) + " | --- |"]
for m, d in un.items():
    rows.append(f"| {short(m)} | " + " | ".join(str(d.get(c, 0)) for c in choices) + f" | {sum(d.values())} |")
unp = "\n".join(rows)
rows = ["| model | chosen form | samples | well-formed | typed (mean) | keyed |", "| --- | --- | --- | --- | --- | --- |"]
for k, v in S["forms"].items():
    f, m = k.split("|")
    if f.startswith("unprompted>"):
        rows.append(f"| {short(m)} | {CN[f.split('>')[1]]} | {v['n']} | {v['wf']}/{v['n']} | {v['typed_mean']:.2f} | {v['keyed']}/{v['n']} |")
unq = "\n".join(rows)
spend = f"{sum(x['usd'] for x in led):.2f}"
(H / "tables.md").write_text(f"### Forms with a one-paragraph hint\n\n{forms}\n\n### Unprompted choice\n\n{unp}\n\nQuality of the unprompted statements, by the same scorer:\n\n{unq}\n\nTotal spend: {spend} USD over {len(led)} calls.\n")
print((H / "tables.md").read_text())

# ---- repair loop tables
R = json.loads((H / "repair_scores.json").read_text())
agg = collections.OrderedDict()
for r in R:
    a = agg.setdefault((r["variant"], r["model"]), collections.Counter())
    a["n"] += 1; a["full0"] += r["rounds"] == 0; a["full1"] += r["rounds"] == 1
    if r["start"] == "constraints":
        a["nc"] += 1; a["refused"] += r["refused"]; a["stm"] += r["statements"]; a["cfull1"] += r["rounds"] == 1
        x = r["after"]
        if r["rounds"] is None:
            a["short_ep"] += not x["endpoints"]; a["short_ty"] += x["typed"] < 1
rows = ["| variant | model | samples | started from constraints | refused statements per such sample | full with no repair (started with graph-table DDL) | full after one grouped round, of all samples | full after one grouped round, of constraint-started |", "| --- | --- | --- | --- | --- | --- | --- | --- |"]
for (v, m), a in sorted(agg.items()):
    avg = f"{a['refused'] / a['nc']:.1f} of {a['stm'] / a['nc']:.1f}" if a["nc"] else "n/a"
    rows.append(f"| {v} | {short(m)} | {a['n']} | {a['nc']} | {avg} | {a['full0']} | {a['full0'] + a['full1']}/{a['n']} | {a['cfull1']}/{a['nc']} |")
rep = "\n".join(rows)
why = ["| variant | model | not full: endpoints missing | not full: a property untyped |", "| --- | --- | --- | --- |"]
for (v, m), a in sorted(agg.items()):
    why.append(f"| {v} | {short(m)} | {a['short_ep']} | {a['short_ty']} |")
# real statement-by-statement loop
L2 = json.loads((H / "repair2_summary.json").read_text())
rows = ["| variant | model | samples | started from constraints | refusals seen per constraint-started sample | full at round 0 | full within 1 round | full within 2 rounds | full within 3 rounds |", "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
for k, a in sorted(L2.items()):
    v, m = k.split("|")
    cell = lambda i: f"{a.get(f'full{i}', 0)}/{a['n']} ({a.get(f'cfull{i}', 0)}/{a['nc']})"
    rows.append(f"| {v} | {short(m)} | {a['n']} | {a['nc']} | {a['refusals'] / a['nc']:.2f} | {a.get('full0', 0)}/{a['n']} | {cell(1)} | {cell(2)} | {cell(3)} |")
loop = "\n".join(rows) + "\n\nEach cell is the count over all samples of the model, and in brackets the count over the samples that started from constraints."
spend = f"{sum(x['usd'] for x in led):.2f}"
(H / "repair_tables.md").write_text(f"#### Statement by statement (the real shape)\n\n{loop}\n\n#### Simulation of grouped feedback (one refusal message built from all constraints)\n\n{rep}\n\n{chr(10).join(why)}\n\nTotal spend, all calls so far: {spend} USD over {len(led)} calls.\n")
print((H / "repair_tables.md").read_text())
