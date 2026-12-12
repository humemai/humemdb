"""Hand scorer. Rules (stated in README):
Statements = code block contents split on ';' (comments `//` and `--` stripped).
wf (well-formed): every statement matches the form's grammar below, no statement of another form, and at least one node
  declaration and one relationship declaration exist for the task.
typed: fraction of the task's properties (node and relationship) declared with a type valid in that form and in the family of the task's data
  (int, str, float, bool, date; a date also takes an integer, an epoch). The Neo4j constraint form only types through `IS :: T`.
keyed: every node label of the task has a key (ladybug PRIMARY KEY; constraints NODE KEY, or UNIQUE; graph type IS KEY / REQUIRE .. IS KEY).
endpoints: every relationship type of the task is declared with the right source and target labels, both declared as node types.
  The constraint form has no endpoint syntax: always False (n/a).
Unprompted: classify the form by the first DDL keyword found."""
import json, re, pathlib, collections
from tasks import TASKS, PROP_ALIASES
HERE = pathlib.Path(__file__).parent
FAMILY = {"int": {"INTEGER", "INT", "INT64", "INT32", "INT16", "INT8", "SERIAL"}, "str": {"STRING"}, "float": {"FLOAT", "FLOAT64", "DOUBLE"},
          "bool": {"BOOL", "BOOLEAN"}, "date": {"DATE", "DATETIME", "TIMESTAMP", "LOCAL DATETIME", "ZONED DATETIME", "INTEGER", "INT", "INT64", "INT32"}}
def has(cols, p, fam=None):
    """cols: property name -> declared type. With fam (the task's type family) the declared type must belong to it."""
    for n in (p, *PROP_ALIASES.get(p, ())):
        if n in cols and (fam is None or str(cols[n]).upper() in FAMILY[fam]): return True
    return False
def stmts(text):
    m = re.findall(r"```[a-zA-Z]*\n(.*?)```", text, re.S)
    body = "\n".join(m) if m else text
    body = body.replace("`", "")
    body = re.sub(r"(//|--)[^\n]*", "", body)
    return [s.strip() for s in body.split(";") if s.strip()]
def classify(text):
    t = text.upper()
    best = None
    for name, pat in [("ladybug", r"CREATE\s+(NODE|REL)\s+TABLE"), ("graph_type", r"GRAPH\s+TYPE"), ("neo4j_constraints", r"CREATE\s+CONSTRAINT"),
                      ("sql_pgq", r"CREATE\s+PROPERTY\s+GRAPH"), ("sql_tables", r"CREATE\s+TABLE"), ("index_only", r"CREATE\s+(RANGE\s+)?INDEX")]:
        m = re.search(pat, t)
        if m and (best is None or m.start() < best[0]): best = (m.start(), name)
    return best[1] if best else "none"
ID = r"[A-Za-z_][A-Za-z0-9_]*"
LB_TYPES = {"STRING","INT64","INT32","INT16","INT8","DOUBLE","FLOAT","BOOL","BOOLEAN","DATE","TIMESTAMP","BLOB","SERIAL","INT","INTEGER"}
def score_ladybug(task, ss):
    spec = TASKS[task]; nodes = {}; rels = {}; ok = True
    for s in ss:
        s1 = " ".join(s.split())
        m = re.fullmatch(rf"CREATE NODE TABLE (?:IF NOT EXISTS )?({ID})\s*\((.*)\)", s1, re.I)
        if m:
            cols = {}; pk = set()
            for part in re.split(r",\s*(?![^()]*\))", m.group(2)):
                part = part.strip()
                pm = re.fullmatch(r"PRIMARY KEY\s*\(\s*(%s)\s*\)" % ID, part, re.I)
                if pm: pk.add(pm.group(1)); continue
                cm = re.fullmatch(rf"({ID})\s+({ID})(\s+PRIMARY KEY)?(\s+DEFAULT\s+\S+)?", part, re.I)
                if not cm: ok = False; continue
                if cm.group(3): pk.add(cm.group(1))
                if cm.group(2).upper() not in LB_TYPES: ok = False; continue
                cols[cm.group(1)] = cm.group(2)
            nodes[m.group(1)] = (cols, pk); continue
        m = re.fullmatch(rf"CREATE REL TABLE (?:IF NOT EXISTS )?({ID})\s*\((.*)\)", s1, re.I)
        if m:
            parts = [p.strip() for p in re.split(r",\s*(?![^()]*\))", m.group(2))]
            pairs = []; cols = {}
            for p in parts:
                fm = re.fullmatch(rf"FROM\s+({ID})\s+TO\s+({ID})", p, re.I)
                if fm: pairs.append((fm.group(1), fm.group(2))); continue
                if re.fullmatch(r"(MANY_ONE|ONE_MANY|MANY_MANY|ONE_ONE)", p, re.I): continue
                cm = re.fullmatch(rf"({ID})\s+({ID})(\s+DEFAULT\s+\S+)?", p, re.I)
                if not cm or cm.group(2).upper() not in LB_TYPES: ok = False; continue
                cols[cm.group(1)] = cm.group(2)
            if not pairs: ok = False
            rels[m.group(1)] = (pairs, cols); continue
        ok = False
    wf = ok and nodes and rels
    props = [(l, p, f) for l, d in spec["nodes"].items() for p, f in d["props"].items()] + [(r, p, f) for r, (_, _, pp) in spec["rels"].items() for p, f in pp.items()]
    typed = sum(1 for l, p, f in props if has(nodes[l][0] if l in nodes else rels.get(l, ([], {}))[1], p, f)) / len(props)
    keyed = all(l in nodes and set(spec["nodes"][l]["key"]) <= nodes[l][1] for l in spec["nodes"])
    ep = all(r in rels and (a, b) in rels[r][0] and a in nodes and b in nodes for r, (a, b, _) in spec["rels"].items())
    return bool(wf), typed, keyed, ep
CT = r"(STRING|INTEGER|INT|FLOAT|BOOLEAN|DATE|DATETIME|TIMESTAMP|LOCAL DATETIME|ZONED DATETIME|LOCAL TIME|ZONED TIME|DURATION|POINT)"
def score_constraints(task, ss):
    spec = TASKS[task]; ok = True; typed = {}; keyed = set(); has_node = has_rel = False
    for s in ss:
        s1 = " ".join(s.split())
        m = re.fullmatch(rf"CREATE CONSTRAINT(?: {ID})?(?: IF NOT EXISTS)? FOR (?:\((\w+):({ID})\)|\(\)-\[(\w+):({ID})\]-\(\)) REQUIRE (.+)", s1, re.I)
        if not m: ok = False; continue
        var = m.group(1) or m.group(3); lab = m.group(2) or m.group(4); rest = m.group(5)
        if m.group(3): has_rel = True
        else: has_node = True
        props = lambda x: re.findall(rf"{var}\.({ID})", x)
        tm = re.fullmatch(rf"{var}\.({ID}) IS :: {CT}( NOT NULL)?", rest, re.I)
        if tm: typed[(lab, tm.group(1))] = tm.group(2); continue
        km = re.fullmatch(rf"\(?((?:{var}\.{ID}(?:,\s*)?)+)\)? IS (NODE KEY|RELATIONSHIP KEY|UNIQUE)", rest, re.I)
        if km:
            keyed.add((lab, frozenset(props(km.group(1)))))
            continue
        if re.fullmatch(rf"{var}\.{ID} IS NOT NULL", rest, re.I): continue
        ok = False
    # keyed: node key or unique constraint on label
    wf = ok and has_node and has_rel
    allp = [(l, p, f) for l, d in spec["nodes"].items() for p, f in d["props"].items()] + [(r, p, f) for r, (_, _, pp) in spec["rels"].items() for p, f in pp.items()]
    t = sum(1 for l, p, f in allp if has({q: ty for (a, q), ty in typed.items() if a == l}, p, f)) / len(allp)
    return bool(wf), t, all((l, frozenset(spec["nodes"][l]["key"])) in keyed for l in spec["nodes"]), False
GT = r"(STRING|INTEGER|INT|INT64|FLOAT|FLOAT64|DOUBLE|BOOLEAN|BOOL|DATE|DATETIME|TIMESTAMP|LOCAL DATETIME|ZONED DATETIME|ANY|POINT)"
def split_top(s):
    out = []; d = 0; cur = ""
    for ch in s:
        if ch in "({[": d += 1
        if ch in ")}]": d -= 1
        if ch == "," and d == 0: out.append(cur); cur = ""
        else: cur += ch
    if cur.strip(): out.append(cur)
    return [o.strip() for o in out if o.strip()]
def score_graphtype(task, ss):
    spec = TASKS[task]; ok = len(ss) >= 1; nodes = {}; rels = {}; keys = set(); alias = {}
    for s in ss:
        s1 = " ".join(s.split())
        m = re.fullmatch(r"(?:ALTER CURRENT GRAPH TYPE SET|CREATE GRAPH TYPE %s AS|CREATE GRAPH TYPE %s)\s*\{(.*)\}" % (ID, ID), s1, re.I)
        if not m: ok = False; continue
        els = split_top(m.group(1))
        for e in els:
            nm = re.fullmatch(rf"\(({ID})?:({ID})\s*=>\s*(?::[\w&]+\s*)?(?:\{{(.*)\}})?\)(?:\s+REQUIRE\s+\((.*)\)\s+IS KEY)?", e, re.I)
            if nm:
                if nm.group(1): alias[nm.group(1)] = nm.group(2)
                props = {}
                for p in split_top(nm.group(3) or ""):
                    pm = re.fullmatch(rf"({ID})\s*::\s*{GT}(\s+NOT NULL)?(\s+IS (KEY|UNIQUE))?", p, re.I)
                    if not pm: ok = False; continue
                    props[pm.group(1)] = pm.group(2)
                    if pm.group(5) and pm.group(5).upper() == "KEY": keys.add((nm.group(2), frozenset([pm.group(1)])))
                nodes[nm.group(2)] = props
                if nm.group(4):
                    keys.add((nm.group(2), frozenset(re.findall(rf"\w+\.({ID})", nm.group(4)))))
                continue
            rm = re.fullmatch(rf"\(({ID})?(?::({ID}))?\)\s*-\s*\[:?({ID})?\s*(?:=>\s*)?(?:\{{(.*)\}})?\s*\]\s*->\s*\(({ID})?(?::({ID}))?\)", e, re.I)
            if rm:
                src = rm.group(2) or rm.group(1); dst = rm.group(6) or rm.group(5)
                if rm.group(2): src = rm.group(2)
                src = ("L", rm.group(2)) if rm.group(2) else ("A", rm.group(1)); dst = ("L", rm.group(6)) if rm.group(6) else ("A", rm.group(5))
                props = {}
                for p in split_top(rm.group(4) or ""):
                    pm = re.fullmatch(rf"({ID})\s*::\s*{GT}(\s+NOT NULL)?", p, re.I)
                    if not pm: ok = False; continue
                    props[pm.group(1)] = pm.group(2)
                rels[rm.group(3)] = (src, dst, props); continue
            ok = False
    # aliases may be defined after use: resolve second pass
    res = lambda x: x[1] if x[0] == "L" else alias.get(x[1])
    for r, (a, b, p) in list(rels.items()): rels[r] = (res(a), res(b), p)
    wf = ok and nodes and rels
    allp = [(l, p, f) for l, d in spec["nodes"].items() for p, f in d["props"].items()]
    t_ok = sum(1 for l, p, f in allp if has(nodes.get(l, {}), p, f)) + sum(1 for r, (_, _, pp) in spec["rels"].items() for p, f in pp.items() if has(rels.get(r, (0, 0, {}))[2], p, f))
    n = len(allp) + sum(len(pp) for _, _, pp in spec["rels"].values())
    keyed = all((l, frozenset(spec["nodes"][l]["key"])) in keys for l in spec["nodes"])
    ep = all(r in rels and rels[r][0] == a and rels[r][1] == b and a in nodes and b in nodes for r, (a, b, _) in spec["rels"].items())
    return bool(wf), t_ok / n, keyed, ep
SC = {"ladybug": score_ladybug, "neo4j_constraints": score_constraints, "graph_type": score_graphtype}
if __name__ == "__main__":
    rows = []; choice = collections.Counter()
    for f in sorted((HERE / "raw").glob("*.json")):
        d = json.loads(f.read_text()); ss = stmts(d["text"])
        if d["form"] == "unprompted":
            c = classify(d["text"]); choice[(d["model"], c)] += 1
            row = {**{k: d[k] for k in ("model", "task", "form", "sample")}, "choice": c}
            if c in SC:
                wf, t, k, e = SC[c](d["task"], ss); row.update(wf=wf, typed=round(t, 3), keyed=k, endpoints=e)
            rows.append(row); continue
        wf, t, k, e = SC[d["form"]](d["task"], ss)
        rows.append({**{k2: d[k2] for k2 in ("model", "task", "form", "sample")}, "wf": wf, "typed": round(t, 3), "keyed": k, "endpoints": e})
    (HERE / "scores.json").write_text(json.dumps(rows, indent=1))
    agg = collections.defaultdict(list)
    for r in rows:
        if "wf" in r: agg[((r["form"] if r["form"] != "unprompted" else "unprompted>" + r["choice"]), r["model"])].append(r)
    out = {"forms": {f"{f}|{m}": {"n": len(v), "wf": sum(x["wf"] for x in v), "typed_mean": round(sum(x["typed"] for x in v) / len(v), 3),
           "keyed": sum(x["keyed"] for x in v), "endpoints": sum(x["endpoints"] for x in v)} for (f, m), v in sorted(agg.items())},
           "unprompted": {f"{m}|{c}": n for (m, c), n in sorted(choice.items())}}
    (HERE / "summary.json").write_text(json.dumps(out, indent=1)); print(json.dumps(out, indent=1))
