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
