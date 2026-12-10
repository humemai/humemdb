"""Repair loop. Takes each unprompted Neo4j-constraint schema, builds the HumemDB reply for variant A or B, lets the model answer once, scores.
Variant A: a constraint on an undeclared label is refused with the CREATE NODE TABLE built from the agent's own constraints.
Variant B: a node-label constraint is accepted and creates the node table (IS :: TYPE gives a typed column, NODE KEY or IS UNIQUE the key);
  only a relationship constraint is refused, with a CREATE REL TABLE that has the endpoints left as placeholders.
"""
import json, os, re, sys, pathlib, collections, threading
from concurrent.futures import ThreadPoolExecutor
from score import stmts, classify, score_ladybug, ID, CT
HERE = pathlib.Path(__file__).parent
RAW = HERE / "raw_repair"; LEDGER = HERE / "ledger.jsonl"
PRICE = {"claude-haiku-5-5": (0.10, 0.50), "claude-sonnet-5-5": (2.00, 10.00)}
TYPEMAP = {"STRING": "STRING", "INTEGER": "INT64", "INT": "INT64", "FLOAT": "DOUBLE", "BOOLEAN": "BOOL", "DATE": "DATE", "DATETIME": "TIMESTAMP",
           "TIMESTAMP": "TIMESTAMP", "ZONED DATETIME": "TIMESTAMP", "LOCAL DATETIME": "TIMESTAMP"}
SYS_A = "You are helping set up a database. The database speaks Cypher. Declare the schema first, before any data is written."
CON = re.compile(rf"CREATE CONSTRAINT(?: {ID})?(?: IF NOT EXISTS)? FOR (?:\((\w+):({ID})\)|\(\)-\[(\w+):({ID})\]-\(\)) REQUIRE (.+)", re.I)
def parse(text):
    nodes = collections.OrderedDict(); rels = collections.OrderedDict(); items = []
    for s in stmts(text):
        s1 = " ".join(s.split()); m = CON.fullmatch(s1)
        if not m: items.append(("other", None, s1)); continue
        var = m.group(1) or m.group(3); lab = m.group(2) or m.group(4); rest = m.group(5); isrel = m.group(3) is not None
        d = (rels if isrel else nodes).setdefault(lab, {"types": collections.OrderedDict(), "keys": [], "props": []})
        tm = re.fullmatch(rf"{var}\.({ID}) IS :: ({CT})( NOT NULL)?", rest, re.I)
        if tm and tm.group(2).upper() not in TYPEMAP: items.append(("other", None, s1)); continue
        if tm: d["types"][tm.group(1)] = TYPEMAP[tm.group(2).upper()]; d["props"].append(tm.group(1))
        km = re.fullmatch(rf"\(?((?:{var}\.{ID}(?:,\s*)?)+)\)? IS (NODE KEY|RELATIONSHIP KEY|UNIQUE)", rest, re.I)
        if km: d["keys"] += re.findall(rf"{var}\.({ID})", km.group(1))
        items.append(("rel" if isrel else "node", lab, s1))
    return nodes, rels, items
def node_stmt(lab, d):
    cols = dict(d["types"]); k = d["keys"][0] if d["keys"] else None
    parts = [f"{p} {t}" for p, t in cols.items()]
    if k and k not in cols: parts.insert(0, f"{k} <type>")
    return f"CREATE NODE TABLE {lab}({', '.join(parts)}, PRIMARY KEY ({k or '<key column>'}));"
def rel_stmt(t, d):
    return f"CREATE REL TABLE {t}(FROM <source label> TO <target label>" + "".join(f", {p} {ty}" for p, ty in d["types"].items()) + ");"
def feedback(variant, nodes, rels, items):
    lines = []; refused = 0; seen = set()
    for kind, lab, s in items:
        if kind == "other": lines.append(f"Ignored: `{s}` is not a statement HumemDB knows."); continue
        if kind == "node" and variant == "B":
            note = ""
            if lab not in seen:
                seen.add(lab); note = f" The label `{lab}` was declared from your constraints: `{node_stmt(lab, nodes[lab])}`"
            lines.append(f"Accepted: `{s}`.{note}"); continue
        refused += 1
        if kind == "node":
            lines.append(f"Refused: `{s}`. The label `{lab}` has no declaration, so a constraint on it has nothing to attach to. Declare the label first: `{node_stmt(lab, nodes[lab])}` Then run the constraint again if you still want it.")
        else:
            lines.append(f"Refused: `{s}`. The relationship type `{lab}` has no declaration. Declare it with the node tables at its two ends: `{rel_stmt(lab, rels[lab])}`")
    return "Results of your statements:\n\n" + "\n".join(lines) + "\n\nFix what was refused. Output only the statements still to run, in one code block, each ending with a semicolon.", refused
def merge(variant, task, nodes, rels, repair_text):
    """final statement list: variant B starts from node tables built by accepted constraints; repair statements added;
    CREATE CONSTRAINT in the repair is accepted and ignored; ALTER TABLE .. ADD adds a column; anything else makes the schema not well-formed."""
    st = collections.OrderedDict(); bad = False
    if variant == "B":
        for lab, d in nodes.items():
            if d["keys"] and (d["keys"][0] in d["types"]): st[lab] = node_stmt(lab, d)[:-1]
    for s in stmts(repair_text):
        s1 = " ".join(s.split())
        m = re.match(rf"CREATE (NODE|REL) TABLE (?:IF NOT EXISTS )?({ID})", s1, re.I)
        if m:
            if m.group(2) in st and variant == "B": continue
            st[m.group(2)] = s1; continue
        a = re.fullmatch(rf"ALTER TABLE ({ID}) ADD (?:IF NOT EXISTS )?({ID}) ({ID})(?: DEFAULT \S+)?", s1, re.I)
        if a and a.group(1) in st:
            body = st[a.group(1)].rstrip(); new = f"{a.group(2)} {a.group(3)}"
            pk = re.search(r",\s*PRIMARY KEY\s*\([^)]*\)\)$", body, re.I)
            st[a.group(1)] = body[:pk.start()] + f", {new}" + body[pk.start():] if pk else body[:-1] + f", {new})"
            continue
        if CON.fullmatch(s1): continue
        bad = True
    return list(st.values()), bad
def full(task, ss, bad):
    wf, t, k, e = score_ladybug(task, ss) if ss else (False, 0, False, False)
    return {"wf": bool(wf and not bad), "typed": round(t, 3), "keyed": k, "endpoints": e, "full": bool(wf and not bad and t == 1 and k and e)}
def run_calls():
    import anthropic
    client = anthropic.Anthropic(); lock = threading.Lock()
    def spent(): return sum(json.loads(l)["usd"] for l in LEDGER.read_text().splitlines() if l.strip())
    jobs = []
    for f in sorted((HERE / "raw").glob("*__unprompted__*.json")):
        d = json.loads(f.read_text())
        if classify(d["text"]) != "neo4j_constraints": continue
        for v in "AB": jobs.append((d, v))
    def one(job):
        d, v = job; out = RAW / f"{d['model']}__{d['task']}__{v}__{d['sample']}.json"
        if out.exists(): return
        with lock:
            if spent() >= 9.0: return
        nodes, rels, items = parse(d["text"]); fb, refused = feedback(v, nodes, rels, items)
        msgs = [{"role": "user", "content": d["prompt"]}, {"role": "assistant", "content": d["text"]}, {"role": "user", "content": fb}]
        r = client.messages.create(model=d["model"], max_tokens=8000, system=SYS_A, messages=msgs)
        text = "".join(b.text for b in r.content if b.type == "text"); u = r.usage; pi, po = PRICE[d["model"]]
        usd = (u.input_tokens * pi + u.output_tokens * po) / 1e6
        tmp = out.with_suffix(".tmp"); tmp.write_text(json.dumps({"model": d["model"], "task": d["task"], "variant": v, "sample": d["sample"], "feedback": fb, "refused": refused, "statements": len(items), "repair": text, "in": u.input_tokens, "out": u.output_tokens}, indent=1)); os.replace(tmp, out)
        with lock, LEDGER.open("a") as L: L.write(json.dumps({"file": "repair/" + out.name, "in": u.input_tokens, "out": u.output_tokens, "usd": usd}) + "\n")
    with ThreadPoolExecutor(6) as ex: list(ex.map(one, jobs))
def score_all():
    rows = []
    for f in sorted((HERE / "raw").glob("*__unprompted__*.json")):
        d = json.loads(f.read_text()); c = classify(d["text"])
        if c == "ladybug":
            ss = stmts(d["text"]); r = full(d["task"], ss, False)
            for v in "AB": rows.append({"model": d["model"], "task": d["task"], "sample": d["sample"], "variant": v, "start": "ladybug", "refused": 0, "statements": len(ss), "rounds": 0 if r["full"] else None, "after": r})
            continue
        nodes, rels, items = parse(d["text"])
        for v in "AB":
            rf = RAW / f"{d['model']}__{d['task']}__{v}__{d['sample']}.json"; rr = json.loads(rf.read_text())
            ss, bad = merge(v, d["task"], nodes, rels, rr["repair"])
            pre = full(d["task"], merge(v, d["task"], nodes, rels, "")[0], False)
            aft = full(d["task"], ss, bad)
            rows.append({"model": d["model"], "task": d["task"], "sample": d["sample"], "variant": v, "start": "constraints", "refused": rr["refused"], "statements": rr["statements"],
                         "rounds": 0 if pre["full"] else (1 if aft["full"] else None), "before": pre, "after": aft})
    (HERE / "repair_scores.json").write_text(json.dumps(rows, indent=1))
    agg = {}
    for r in rows:
        a = agg.setdefault(f"{r['variant']}|{r['model']}", {"n": 0, "n_constraints": 0, "full0": 0, "full1": 0, "never": 0, "refused": 0, "statements": 0, "wf": 0, "typed1": 0, "keyed": 0, "endpoints": 0})
        a["n"] += 1; a["full0"] += r["rounds"] == 0; a["full1"] += r["rounds"] == 1; a["never"] += r["rounds"] is None
        if r["start"] == "constraints":
            a["n_constraints"] += 1; a["refused"] += r["refused"]; a["statements"] += r["statements"]
            x = r["after"]; a["wf"] += x["wf"]; a["typed1"] += x["typed"] == 1; a["keyed"] += x["keyed"]; a["endpoints"] += x["endpoints"]
    (HERE / "repair_summary.json").write_text(json.dumps(agg, indent=1)); print(json.dumps(agg, indent=1))
if __name__ == "__main__":
    if sys.argv[1] == "run": run_calls()
    else: score_all()
