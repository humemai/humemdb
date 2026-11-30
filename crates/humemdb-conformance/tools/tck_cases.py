"""Turn the openCypher TCK scenarios of tck/scope.jsonl into cases that the TCK runner runs.

Run through tck_record.sh, which starts a throwaway Neo4j pinned by digest and removes it afterwards:
    tools/tck_record.sh <openCypher checkout at tck_scope.TCK_COMMIT>

Neo4j only builds each scenario's graph: the setup (the named graph, then every `having executed`
block) runs on an empty database, and the graph is exported into tables by the rules of the agent
corpus (record_neo4j.tables_from_graph: one table per label set, one per relationship type and pair
of end tables, a hidden key `_key`). The expected answer is the scenario's own (its result table or
its error), never Neo4j's. Writes:

  tck/fixtures.jsonl  one fixture per distinct graph: name, schema, data, mapping
  tck/cases.jsonl     one case per scenario that a table per label set can hold: statement,
                      parameters, fixture, whether order counts, whether lists compare as multisets,
                      and the expected rows or error in the tagged JSON of README.md ("Answers")

A scenario whose exported graph turns out not representable (a node without a label, a property with
several types on one table, a list or map property) is listed in tck/exported-not-representable.txt
and gets no case; the runner counts it as not representable.
"""

import hashlib
import json
import math
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
sys.path.insert(0, str(HERE))

import record_neo4j as rec  # noqa: E402
import tck_scope  # noqa: E402

census = tck_scope.census
NOT_REPRESENTABLE_NEEDS = {"a property with several types": "a property with two types on one label set in the setup",
                           "a list property": "a list or map property in the setup",
                           "a map property": "a list or map property in the setup"}


# -- the steps the census parser does not read ------------------------------------------------------

GHERKIN_CELL_ESCAPES = {"\\": "\\", "|": "|", "n": "\n"}


def cells(row):
    """The cells of a table row as Gherkin reads them: split on the bars that are not escaped, each
    cell trimmed, then `\\\\` is one backslash, `\\|` a bar, and `\\n` a newline; a backslash before
    anything else stays (Literals6.feature: "\\\\\\\\ for \\\\")."""
    out, cur, i = [], [], 0
    while i < len(row):
        c = row[i]
        if c == "\\" and i + 1 < len(row):
            cur.append(c + row[i + 1])
            i += 2
            continue
        if c == "|":
            out.append("".join(cur))
            cur = []
        else:
            cur.append(c)
        i += 1
    out.append("".join(cur))
    return [re.sub(r"\\([\\|n])", lambda m: GHERKIN_CELL_ESCAPES[m.group(1)], x.strip()) for x in out]


def table_rows(lines, j):
    rows = []
    while j < len(lines) and lines[j].strip().startswith("|"):
        rows.append(cells(lines[j].strip()[1:-1]))
        j += 1
    return rows, j


class Uncommented:
    """A feature file with its comment lines outside docstrings blanked, as Gherkin skips them; it
    has the `read_text` of a path, for census.parse_feature and extras. The census parser reads a
    commented-out `When executing query:` as a step, so in Literals3.feature and Literals7.feature
    scenario [14] took the query of the commented-out [15] and the query and outcome of [16] (the
    census does not list [16], so it gets no case either way)."""

    def __init__(self, path):
        lines, inside = path.read_text(encoding="utf-8").split("\n"), False
        for i, line in enumerate(lines):
            if line.strip() == '"""':
                inside = not inside
            elif not inside and line.lstrip().startswith("#"):
                lines[i] = ""
        self.text = "\n".join(lines)

    def read_text(self, encoding="utf-8"):
        return self.text


def extras(path):
    """Per scenario, in file order: parameters, result table, order and list flags, control query.
    Also the setup blocks of the file's Background, which census.parse_feature does not read."""
    lines = path.read_text(encoding="utf-8").split("\n")
    out, cur, i, background = [], None, 0, []
    while i < len(lines):
        t = lines[i].strip()
        low = t.lower()
        if cur is None and low.endswith("having executed:"):  # in the Background
            j, block = i + 2, []
            while lines[j].strip() != '"""':
                block.append(lines[j])
                j += 1
            background.append("\n".join(block))
            i = j + 1
            continue
        if t == '"""':  # a query or setup block, which census.parse_feature reads
            i += 1
            while lines[i].strip() != '"""':
                i += 1
        elif t.startswith("Scenario Outline:") or t.startswith("Scenario:"):
            cur = {"name": t.split(":", 1)[1].strip(), "params": [], "result": None, "ordered": False,
                   "lists_unordered": False, "control": False}
            out.append(cur)
        elif cur is not None:
            if low == "and parameters are:":
                cur["params"], i = table_rows(lines, i + 1)
                continue
            if "executing control query" in low:
                cur["control"] = True
            if low.startswith("then the result should be"):
                cur["ordered"] = "in order" in low
                cur["lists_unordered"] = "ignoring element order for lists" in low
                if low == "then the result should be empty":
                    cur["result"] = {"header": None, "rows": []}
                else:
                    rows, i = table_rows(lines, i + 1)
                    cur["result"] = {"header": rows[0], "rows": rows[1:]}
                    continue
        i += 1
    return out, background


# -- TCK values to tagged JSON ----------------------------------------------------------------------

class Values:
    """The value syntax of the TCK's result and parameter tables."""

    def __init__(self, text):
        self.s, self.i = text, 0

    def ws(self):
        while self.i < len(self.s) and self.s[self.i].isspace():
            self.i += 1

    def peek(self, k=1):
        self.ws()
        return self.s[self.i:self.i + k]

    def eat(self, tok):
        self.ws()
        if not self.s.startswith(tok, self.i):
            raise ValueError(f"expected {tok!r} at {self.i} in {self.s!r}")
        self.i += len(tok)

    def done(self):
        self.ws()
        if self.i != len(self.s):
            raise ValueError(f"trailing text at {self.i} in {self.s!r}")

    def name(self):
        self.ws()
        if self.s[self.i] == "`":
            j = self.s.index("`", self.i + 1)
            n, self.i = self.s[self.i + 1:j], j + 1
            return n
        m = re.compile(r"[A-Za-z_][\w]*").match(self.s, self.i)
        if not m:
            raise ValueError(f"expected a name at {self.i} in {self.s!r}")
        self.i = m.end()
        return m.group()

    def string(self):
        q = self.s[self.i]
        self.i += 1
        out = []
        esc = {"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f", "\\": "\\", "'": "'", '"': '"'}
        while self.s[self.i] != q:
            c = self.s[self.i]
            if c == "\\":
                nxt = self.s[self.i + 1]
                if nxt == "u":
                    out.append(chr(int(self.s[self.i + 2:self.i + 6], 16)))
                    self.i += 6
                    continue
                out.append(esc.get(nxt, "\\" + nxt))
                self.i += 2
                continue
            out.append(c)
            self.i += 1
        self.i += 1
        return "".join(out)

    def props(self):
        out = {}
        self.eat("{")
        if self.peek() != "}":
            while True:
                k = self.name()
                self.eat(":")
                out[k] = self.value()
                if self.peek() != ",":
                    break
                self.eat(",")
        self.eat("}")
        return {k: out[k] for k in sorted(out)}

    def labels(self):
        labs = []
        while self.peek() == ":":
            self.eat(":")
            labs.append(self.name())
        return labs

    def node(self):
        self.eat("(")
        labs = self.labels()
        props = self.props() if self.peek() == "{" else {}
        self.eat(")")
        return {"$node": {"labels": sorted(labs), "properties": props}}

    def rel(self):
        self.eat("[")
        labs = self.labels()
        if len(labs) != 1:
            raise ValueError(f"a relationship with {len(labs)} types in {self.s!r}")
        props = self.props() if self.peek() == "{" else {}
        self.eat("]")
        return {"$relationship": {"type": labs[0], "properties": props}}

    def path(self):
        self.eat("<")
        nodes, rels = [self.node()], []
        while self.peek() in ("-", "<"):
            if self.peek(2) == "<-":
                self.eat("<-")
            else:
                self.eat("-")
            rels.append(self.rel())
            self.eat("->" if self.peek(2) == "->" else "-")
            nodes.append(self.node())
        self.eat(">")
        return {"$path": {"nodes": nodes, "relationships": rels}}

    def value(self):
        c = self.peek()
        if c in ("'", '"'):
            self.ws()
            return self.string()
        if c == "(":
            return self.node()
        if c == "<":
            return self.path()
        if c == "{":
            return self.props()
        if c == "[":
            j = self.i + 1
            while self.s[j].isspace():
                j += 1
            if self.s[j] == ":":
                return self.rel()
            self.eat("[")
            out = []
            if self.peek() != "]":
                while True:
                    out.append(self.value())
                    if self.peek() != ",":
                        break
                    self.eat(",")
            self.eat("]")
            return out
        m = re.compile(r"-?(?:\d+\.\d*(?:[eE][-+]?\d+)?|\.\d+(?:[eE][-+]?\d+)?|\d+[eE][-+]?\d+)|-?\d+|true|false|null"
                       r"|NaN|-?Inf(?:inity)?").match(self.s, self.i)
        if not m:
            raise ValueError(f"no value at {self.i} in {self.s!r}")
        self.i = m.end()
        t = m.group()
        if t in ("true", "false"):
            return t == "true"
        if t == "null":
            return None
        if t in ("NaN", "Inf", "Infinity", "-Inf", "-Infinity"):
            return {"$float": t}  # JSON has no such number: only an answer with the same tag matches
        if re.fullmatch(r"-?\d+", t):
            return int(t)
        f = float(t)
        assert math.isfinite(f)
        return f


def parse_value(text):
    p = Values(text)
    v = p.value()
    p.done()
    return v


# -- graphs ---------------------------------------------------------------------------------------

def build(driver, setups):
    """Each setup block is one statement, run in its own transaction on an empty database. The TCK
    is older than Cypher 25 (which refuses, for example, a CREATE that reads a node it creates), so
    the setup runs as `CYPHER 5`. Returns None when Neo4j refuses a setup even so."""
    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n").consume()
        for q in setups:
            try:
                s.run("CYPHER 5 " + q.strip().rstrip(";")).consume()
            except rec.neo4j.exceptions.Neo4jError as e:
                return e.code
    return rec.tables_from_graph(*rec.export(driver))


def main():
    tck, uri, password = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
    head = tck_scope.subprocess.run(["git", "-C", str(tck), "rev-parse", "HEAD"], capture_output=True, text=True,
                                    check=True).stdout.strip()
    if head != tck_scope.TCK_COMMIT:
        sys.exit(f"the checkout is at {head}, expected {tck_scope.TCK_COMMIT}")
    scope = {json.loads(line)["id"]: json.loads(line) for line in (CRATE / "tck" / "scope.jsonl").read_text().splitlines()}
    graphs = {g.stem: g.read_text() for g in (tck / "tck" / "graphs").rglob("*.cypher")}
    root = tck / "tck" / "features"
    driver = rec.GraphDatabase.driver(uri, auth=("neo4j", password))
    driver.verify_connectivity()
    fixtures, cases, dropped, by_setup = {}, [], [], {}
    for f in sorted(root.rglob("*.feature")):
        rel = f.relative_to(root)
        group = "/".join(rel.parts[:2]) if len(rel.parts) > 2 else rel.parts[0] + "/" + rel.stem
        text = Uncommented(f)
        parsed, more = census.parse_feature(text), {}
        scenario_extras, background = extras(text)
        for m in scenario_extras:  # by name, so that a scenario one parser skips cannot shift the others
            more.setdefault(m["name"], []).append(m)
        for sc in parsed:
            ex = more[sc["name"]].pop(0)
            rows = sc["examples"] if sc["outline"] else [{}]
            for n, (e, row) in enumerate(zip(census.expand(sc), rows), start=1):
                sid = f"{rel}::{e['name']}" + (f"#{n}" if sc["outline"] else "")
                listed = scope.get(sid)
                if listed is None or listed["not_representable"]:
                    continue

                def sub(text, row=row):
                    for k, v in row.items():
                        text = text.replace(f"<{k}>", v)
                    return text

                setups = ([graphs[e["graph"]]] if e["graph"] in graphs else []) + background + list(e["setup"])
                key = json.dumps(setups)
                if key not in by_setup:
                    built = build(driver, setups)
                    if isinstance(built, str):
                        by_setup[key] = (None, None, [f"the setup does not run on Neo4j as CYPHER 5 ({built})"])
                        dropped.append(f"{sid}\t{by_setup[key][2][0]}")
                        continue
                    ddl, data, mapping, _ = built
                    body = {"schema": "\n".join(ddl) + "\n" if ddl else "", "data": "\n".join(data) + "\n" if data else "",
                            "mapping": mapping}
                    name = "g" + hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()[:10]
                    unlabeled = any(not n["labels"] for n in mapping["nodes"])
                    why = sorted({NOT_REPRESENTABLE_NEEDS[x] for x in mapping["needs"] if x in NOT_REPRESENTABLE_NEEDS}
                                 | ({"a node without a label in the setup"} if unlabeled else set()))
                    by_setup[key] = (name, body, why)
                name, body, why = by_setup[key]
                if why:
                    dropped.append(f"{sid}\t{'; '.join(why)}")
                    continue
                fixtures[name] = body
                params = {sub(k): parse_value(sub(v)) for k, v in ex["params"]}
                if e["error"]:
                    m = re.search(r"an? (\w+) should be raised at ([a-z ]+?)(?::\s*(\S+))?\s*$", e["error"])
                    assert m, (sid, e["error"])
                    expected = {"ok": False, "code": f"Neo.ClientError.Statement.{m.group(1)}", "class": m.group(1),
                                "message": f"{m.group(2)}: {m.group(3) or ''}".strip()}
                else:
                    res = ex["result"]
                    assert res is not None, sid
                    header = [sub(h) for h in res["header"]] if res["header"] is not None else None
                    expected = {"ok": True, "columns": header,
                                "rows": [[parse_value(sub(c)) for c in r] for r in res["rows"]]}
                queries = list(e["control"] or e["query"])
                cases.append({"id": sid, "suite": "tck", "group": group, "fixture": name,
                              "statement": "\n".join(queries), "params": params, "ordered": ex["ordered"],
                              "lists_unordered": ex["lists_unordered"], "expected": expected})
    driver.close()
    out = CRATE / "tck"
    (out / "fixtures.jsonl").write_text("".join(json.dumps({"name": k, **fixtures[k]}, ensure_ascii=False, sort_keys=True) + "\n"
                                                for k in sorted(fixtures)))
    (out / "cases.jsonl").write_text("".join(json.dumps(c, ensure_ascii=False, sort_keys=True) + "\n" for c in cases))
    (out / "exported-not-representable.txt").write_text("".join(d + "\n" for d in dropped))
    print(json.dumps({"cases": len(cases), "fixtures": len(fixtures), "graphs_built": len(by_setup),
                      "exported_not_representable": len(dropped)}))


if __name__ == "__main__":
    main()
