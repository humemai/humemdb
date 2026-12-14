"""Statement-by-statement repair loop (the real shape of HumemDB's reply: one statement at a time, the script stops at the first refusal).

Simulated HumemDB state: node tables (columns, each typed or untyped, and a key) and relationship tables (endpoint pairs, columns).
The agent's script runs in order. Variant A: a constraint on an undeclared node label is refused. Variant B: it creates or extends the node
table (IS UNIQUE or NODE KEY gives the key, IS :: TYPE a typed column, any other column untyped until a type constraint arrives).
In both: a relationship constraint on an undeclared type is refused (a constraint cannot name the endpoints).
The script stops at the first refusal, the agent sees what was accepted and the refusal, and answers with the rest of its setup.
At most 3 agent answers after the unprompted one. A schema that is full (scorer) ends the loop; a script that ends with no refusal and a
schema that is not full ends it too (the agent has no signal to go on).

Exact refusal texts (the only texts the agent sees besides the accepted list):
  R_NODE (variant A, undeclared node label):
    Refused: `S`. The label `L` has no declaration, so a constraint on it has nothing to attach to. Declare the label first:
    `CREATE NODE TABLE L(<column from S alone>PRIMARY KEY (<key from S alone, else <key column>>));` I cannot tell from this statement alone: <the type of `p`, the key column, the label's other properties>. Then run the constraint again if you still want it.
  R_REL (both variants, undeclared relationship type):
    Refused: `S`. The relationship type `T` has no declaration. Declare it with the node tables at its two ends:
    `CREATE REL TABLE T(FROM <source label> TO <target label>[, <property from S alone> <type or <type>>]);` I cannot tell from this statement alone: the two node labels and the relationship's other properties.
  Others: label or type already declared (names its definition and the ALTER TABLE that adds a property), unknown endpoint label, unknown type, missing primary key, unknown statement.
"""
import json, os, re, sys, pathlib, collections, threading
from concurrent.futures import ThreadPoolExecutor
from score import stmts, classify, ID, LB_TYPES
from tasks import TASKS
from repair import CON, TYPEMAP, SYS_A, PRICE, full
HERE = pathlib.Path(__file__).parent
RAW = HERE / "raw_loop"; LEDGER = HERE / "ledger.jsonl"
def split_top(s):
    out = []; d = 0; cur = ""
    for ch in s:
        if ch == "(": d += 1
        if ch == ")": d -= 1
        if ch == "," and d == 0: out.append(cur); cur = ""
        else: cur += ch
    if cur.strip(): out.append(cur)
    return [o.strip() for o in out if o.strip()]
class DB:
    def __init__(self, variant): self.v = variant; self.nodes = collections.OrderedDict(); self.rels = collections.OrderedDict()
    def node_def(self, L):
        n = self.nodes[L]; cols = [f"{c} {t or '<type>'}" for c, t in n["cols"].items()]
        key = [f"PRIMARY KEY ({', '.join(sorted(n['pk']))})"] if n["pk"] else []
        return f"CREATE NODE TABLE {L}({', '.join(cols + key)});"
    def rel_def(self, T):
        r = self.rels[T]; parts = [f"FROM {a} TO {b}" for a, b in r["pairs"]] + [f"{c} {t}" for c, t in r["cols"].items()]
        return f"CREATE REL TABLE {T}({', '.join(parts)});"
    def conflict(self, L, tbl, p, ty, s1):
        old = tbl["cols"].get(p)
        same = {"INTEGER": "INT64", "INT": "INT64", "FLOAT": "DOUBLE", "BOOLEAN": "BOOL"}
        if old and same.get(old, old) != same.get(ty, ty):
            return f"Refused: `{s1}`. The property `{p}` of `{L}` is already typed {old}, and nothing was changed. The type of a declared property does not change by a constraint."
    def key_groups(self, L):
        n = self.nodes[L]
        return ([frozenset(n["pk"])] if n["pk"] else []) + list(n.get("uniq", []))
    def declared(self):
        return [self.node_def(L) for L in self.nodes] + [self.rel_def(T) for T in self.rels]
    def canonical(self):
        out = []
        for L, n in self.nodes.items():
            cols = [f"{c} {t or 'UNTYPED'}" for c, t in n["cols"].items()] + [f"PRIMARY KEY ({k})" for k in sorted(n["pk"])]
            out.append(f"CREATE NODE TABLE {L}({', '.join(cols)})")
        for T, r in self.rels.items():
            out.append(f"CREATE REL TABLE {T}({', '.join([f'FROM {a} TO {b}' for a, b in r['pairs']] + [f'{c} {t}' for c, t in r['cols'].items()])})")
        return out
    def run(self, s):
        """returns (ok, text)"""
        s1 = " ".join(s.split())
        m = re.fullmatch(rf"CREATE NODE TABLE (?:IF NOT EXISTS )?({ID})\s*\((.*)\)", s1, re.I)
        if m:
            L = m.group(1)
            if L in self.nodes and re.search(r"IF NOT EXISTS", s1, re.I): return True, f"Accepted: `{s1}`. `{L}` is already declared; nothing changed."
            if L in self.nodes: return False, f"Refused: `{s1}`. The label `{L}` is already declared as `{self.node_def(L)}` To add a property run `ALTER TABLE {L} ADD <property> <type>;`."
            cols = collections.OrderedDict(); pk = set()
            for part in split_top(m.group(2)):
                pm = re.fullmatch(rf"PRIMARY KEY\s*\(\s*({ID})\s*\)", part, re.I)
                if pm: pk.add(pm.group(1)); continue
                cm = re.fullmatch(rf"({ID})\s+({ID})(\s+PRIMARY KEY)?(\s+DEFAULT\s+\S+)?", part, re.I)
                if not cm: return False, f"Refused: `{s1}`. I cannot read `{part}` as `<column> <type>` or `PRIMARY KEY (<column>)`."
                if cm.group(2).upper() not in LB_TYPES: return False, f"Refused: `{s1}`. The type `{cm.group(2)}` is not known; use one of STRING, INT64, DOUBLE, BOOL, DATE, TIMESTAMP."
                cols[cm.group(1)] = cm.group(2).upper()
                if cm.group(3): pk.add(cm.group(1))
            if not pk: return False, f"Refused: `{s1}`. A node table needs a primary key: add `PRIMARY KEY (<column>)`."
            self.nodes[L] = {"cols": cols, "pk": pk}; return True, f"Accepted: `{s1}`."
        m = re.fullmatch(rf"CREATE REL TABLE (?:IF NOT EXISTS )?({ID})\s*\((.*)\)", s1, re.I)
        if m:
            T = m.group(1)
            if T in self.rels and re.search(r"IF NOT EXISTS", s1, re.I): return True, f"Accepted: `{s1}`. `{T}` is already declared; nothing changed."
            if T in self.rels: return False, f"Refused: `{s1}`. The relationship type `{T}` is already declared as `{self.rel_def(T)}` To add a property run `ALTER TABLE {T} ADD <property> <type>;`."
            pairs = []; cols = collections.OrderedDict()
            for part in split_top(m.group(2)):
                fm = re.fullmatch(rf"FROM\s+({ID})\s+TO\s+({ID})", part, re.I)
                if fm:
                    for X in fm.groups():
                        if X not in self.nodes: return False, f"Refused: `{s1}`. The node label `{X}` has no declaration. Declare it first with `CREATE NODE TABLE {X}(<columns>, PRIMARY KEY (<key>));`."
                    pairs.append(fm.groups()); continue
                if re.fullmatch(r"(MANY_ONE|ONE_MANY|MANY_MANY|ONE_ONE)", part, re.I): continue
                cm = re.fullmatch(rf"({ID})\s+({ID})(\s+DEFAULT\s+\S+)?", part, re.I)
                if not cm: return False, f"Refused: `{s1}`. I cannot read `{part}` as `FROM <label> TO <label>` or `<column> <type>`."
                if cm.group(2).upper() not in LB_TYPES: return False, f"Refused: `{s1}`. The type `{cm.group(2)}` is not known; use one of STRING, INT64, DOUBLE, BOOL, DATE, TIMESTAMP."
                cols[cm.group(1)] = cm.group(2).upper()
            if not pairs: return False, f"Refused: `{s1}`. A relationship table needs `FROM <label> TO <label>`."
            self.rels[T] = {"pairs": pairs, "cols": cols}; return True, f"Accepted: `{s1}`."
        a = re.fullmatch(rf"ALTER TABLE ({ID}) ADD (?:IF NOT EXISTS )?({ID}) ({ID})(?: DEFAULT \S+)?", s1, re.I)
        if a:
            T, c, ty = a.groups()
            if ty.upper() not in LB_TYPES: return False, f"Refused: `{s1}`. The type `{ty}` is not known; use one of STRING, INT64, DOUBLE, BOOL, DATE, TIMESTAMP."
            tgt = self.nodes.get(T) or self.rels.get(T)
            if tgt is None: return False, f"Refused: `{s1}`. There is no table `{T}`."
            tgt["cols"][c] = ty.upper(); return True, f"Accepted: `{s1}`."
        m = CON.fullmatch(s1)
        if m:
            var = m.group(1) or m.group(3); L = m.group(2) or m.group(4); rest = m.group(5); isrel = m.group(3) is not None
            tm = re.fullmatch(rf"{var}\.({ID}) IS :: ([A-Za-z ]+?)( NOT NULL)?", rest, re.I)
            km = re.fullmatch(rf"\(?((?:{var}\.{ID}(?:,\s*)?)+)\)? IS (NODE KEY|RELATIONSHIP KEY|UNIQUE)", rest, re.I)
            nm = re.fullmatch(rf"{var}\.({ID}) IS NOT NULL", rest, re.I)
            if tm and tm.group(2).upper() not in TYPEMAP: return False, f"Refused: `{s1}`. The type `{tm.group(2)}` is not supported here; use one of STRING, INTEGER, FLOAT, BOOLEAN, DATE, TIMESTAMP."
            if not (tm or km or nm): return False, f"Refused: `{s1}` is not a constraint form HumemDB knows."
            p = tm.group(1) if tm else (re.findall(rf"{var}\.({ID})", km.group(1))[0] if km else nm.group(1))
            if isrel:
                if L not in self.rels:
                    prop = f", {p} {TYPEMAP[tm.group(2).upper()]}" if tm else f", {p} <type>"
                    return False, (f"Refused: `{s1}`. The relationship type `{L}` has no declaration. Declare it with the node tables at its two ends: `CREATE REL TABLE {L}(FROM <source label> TO <target label>{prop});` "
                                   "I cannot tell from this statement alone: the two node labels and the relationship's other properties.")
                if tm:
                    bad = self.conflict(L, self.rels[L], p, TYPEMAP[tm.group(2).upper()], s1)
                    if bad: return False, bad
                    self.rels[L]["cols"][p] = TYPEMAP[tm.group(2).upper()]
                return True, f"Accepted: `{s1}`."
            if L not in self.nodes:
                if self.v == "A":
                    cols = f"{p} {TYPEMAP[tm.group(2).upper()]}, " if tm else f"{p} <type>, "
                    unk = ([f"the type of `{p}`"] if not tm else []) + ([] if km else ["the key column"]) + ["the label's other properties"]
                    return False, (f"Refused: `{s1}`. The label `{L}` has no declaration, so a constraint on it has nothing to attach to. Declare the label first: "
                                   f"`CREATE NODE TABLE {L}({cols}PRIMARY KEY ({p if km else '<key column>'}));` I cannot tell from this statement alone: {', '.join(unk)}. Then run the constraint again if you still want it.")
            n = self.nodes.get(L) or {"cols": collections.OrderedDict(), "pk": set()}
            if tm:
                bad = self.conflict(L, n, p, TYPEMAP[tm.group(2).upper()], s1)
                if bad: return False, bad
            self.nodes[L] = n
            n.setdefault("uniq", [])
            if tm: n["cols"][p] = TYPEMAP[tm.group(2).upper()]
            else: n["cols"].setdefault(p, None)
            if km:
                group = frozenset(re.findall(rf"{var}\.({ID})", km.group(1)))
                for g in re.findall(rf"{var}\.({ID})", km.group(1)): n["cols"].setdefault(g, None)
                if not n["pk"]: n["pk"] |= group
                elif group != n["pk"] and group not in n["uniq"]: n["uniq"].append(group)
            return True, f"Accepted: `{s1}`." + (f" `{L}` is now `{self.node_def(L)}`" if self.v == "B" else "")
        return False, f"Refused: `{s1}` is not a statement HumemDB knows."
def execute(db, text):
    ss = stmts(text); acc = []; ref = None
    for i, s in enumerate(ss):
        ok, msg = db.run(s)
        if ok: acc.append(msg)
        else: ref = (i + 1, len(ss), msg); break
    return acc, ref, len(ss)
def feedback(db, acc, ref):
    i, n, msg = ref
    a = "\n".join(f"- {x[len('Accepted: '):]}" for x in acc) if acc else "Nothing was accepted."
    d = "\n".join(f"- `{x}`" for x in db.declared()) or "Nothing is declared yet."
    return (f"Your script stopped at statement {i} of {n}.\n\nAccepted:\n{a}\n\n{msg}\n\nDeclared now:\n{d}\n\n"
            "Output the statements still to run (the full remaining setup), in one code block, each ending with a semicolon.")
def isfull(task, db):
    ss = db.canonical()
    if not ss: return False
    r = full(task, ss, False); spec = TASKS[task]["nodes"]
    keyed = all(L in db.nodes and frozenset(d["key"]) in db.key_groups(L) for L, d in spec.items())
    return bool(r["wf"] and r["typed"] == 1 and r["endpoints"] and keyed)
def converse(client, d, v, spent_fn, lock):
    db = DB(v); msgs = [{"role": "user", "content": d["prompt"]}, {"role": "assistant", "content": d["text"]}]
    acc, ref, _ = execute(db, d["text"]); rounds = []; refusals = 0
    if isfull(d["task"], db): return {"rounds": 0, "refusals": 0, "log": rounds, "end": "full"}
    for r in range(1, 4):
        if ref is None: return {"rounds": None, "refusals": refusals, "log": rounds, "end": "script ended with no refusal, schema not full"}
        refusals += 1; fb = feedback(db, acc, ref); msgs.append({"role": "user", "content": fb})
        with lock:
            if spent_fn() >= 9.0: return {"rounds": None, "refusals": refusals, "log": rounds, "end": "cap"}
        resp = client.messages.create(model=d["model"], max_tokens=8000, system=SYS_A, messages=msgs)
        text = "".join(b.text for b in resp.content if b.type == "text"); u = resp.usage; pi, po = PRICE[d["model"]]
        usd = (u.input_tokens * pi + u.output_tokens * po) / 1e6
        with lock, LEDGER.open("a") as L: L.write(json.dumps({"file": f"loop/{d['model']}__{d['task']}__{v}__{d['sample']}__r{r}", "in": u.input_tokens, "out": u.output_tokens, "usd": usd}) + "\n")
        msgs.append({"role": "assistant", "content": text}); rounds.append({"feedback": fb, "answer": text})
        acc, ref, _ = execute(db, text)
        if isfull(d["task"], db): return {"rounds": r, "refusals": refusals, "log": rounds, "end": "full"}
    return {"rounds": None, "refusals": refusals, "log": rounds, "end": "3 rounds, not full" if ref is not None else "script ended with no refusal, schema not full"}
def run_calls():
    import anthropic
    client = anthropic.Anthropic(); lock = threading.Lock(); RAW.mkdir(exist_ok=True)
    spent = lambda: sum(json.loads(l)["usd"] for l in LEDGER.read_text().splitlines() if l.strip())
    jobs = [(json.loads(f.read_text()), v) for f in sorted((HERE / "raw").glob("*__unprompted__*.json")) for v in "AB"]
    def one(job):
        d, v = job; out = RAW / f"{d['model']}__{d['task']}__{v}__{d['sample']}.json"
        if out.exists(): return
        res = converse(client, d, v, spent, lock); res.update(model=d["model"], task=d["task"], variant=v, sample=d["sample"], start=classify(d["text"]))
        tmp = out.with_suffix(".tmp"); tmp.write_text(json.dumps(res, indent=1)); os.replace(tmp, out)
    with ThreadPoolExecutor(6) as ex: list(ex.map(one, jobs))
def score_all():
    rows = [json.loads(f.read_text()) for f in sorted(RAW.glob("*.json"))]
    agg = {}
    for r in rows:
        a = agg.setdefault(f"{r['variant']}|{r['model']}", collections.Counter())
        a["n"] += 1; c = r["start"] != "ladybug"; a["nc"] += c; a["refusals"] += r["refusals"]
        k = r["rounds"]
        for lim in (0, 1, 2, 3):
            if k is not None and k <= lim: a[f"full{lim}"] += 1; a[f"cfull{lim}"] += c
        if k is None: a["never"] += 1; a[f"never_{r['end'][:6].strip()}"] += 1
    (HERE / "repair2_summary.json").write_text(json.dumps({k: dict(v) for k, v in agg.items()}, indent=1))
    (HERE / "repair2_scores.json").write_text(json.dumps([{k: r[k] for k in ("model", "task", "variant", "sample", "start", "rounds", "refusals", "end")} for r in rows], indent=1))
    print(json.dumps({k: dict(v) for k, v in agg.items()}, indent=1))
if __name__ == "__main__":
    run_calls() if sys.argv[1] == "run" else score_all()
