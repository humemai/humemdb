"""Census of the openCypher TCK and the LDBC SNB interactive Cypher queries.

Run: uv run --no-project python tck_census.py <openCypher checkout> <ldbc_snb_interactive_v1_impls checkout> [--json out.json]

It reads .feature files with a small line parser (no Gherkin library), expands Scenario Outlines
by their Examples rows, and tags each scenario with the language features of its setup queries and
its query under test. Tags are found with regular expressions on the query text after string
literals and comments are removed, so they are a census, not a parser.
"""

import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path


def strip_literals(q: str) -> str:
    q = re.sub(r"//[^\n]*", " ", q)
    q = re.sub(r"/\*.*?\*/", " ", q, flags=re.S)
    q = re.sub(r"'(?:\\.|[^'\\])*'", "''", q)
    q = re.sub(r'"(?:\\.|[^"\\])*"', "''", q)
    return q


AGG = r"\b(count|sum|avg|min|max|collect|stdev|stdevp|percentilecont|percentiledisc)\s*\("
FEATURES = {
    "MATCH": r"\bMATCH\b",
    "OPTIONAL MATCH": r"\bOPTIONAL\s+MATCH\b",
    "WITH": r"(?<!STARTS )(?<!ENDS )\bWITH\b",
    "WHERE": r"\bWHERE\b",
    "ORDER BY": r"\bORDER\s+BY\b",
    "SKIP": r"\bSKIP\b",
    "LIMIT": r"\bLIMIT\b",
    "DISTINCT": r"\bDISTINCT\b",
    "UNWIND": r"\bUNWIND\b",
    "UNION": r"\bUNION\b",
    "CREATE": r"\bCREATE\b",
    "MERGE": r"\bMERGE\b",
    "SET": r"\bSET\b",
    "REMOVE": r"\bREMOVE\b",
    "DELETE": r"\bDELETE\b",
    "DETACH DELETE": r"\bDETACH\s+DELETE\b",
    "CALL": r"\bCALL\b",
    "var-length": r"\[[^\]]*\*[^\]]*\]",
    "var-length unbounded": r"\[[^\]]*\*(?:\s*\d*\s*\.\.\s*(?=[\]{])|\s*(?=[\]{]))[^\]]*\]",
    "named path": r"(?:\bMATCH\b|\bCREATE\b|\bMERGE\b|,)\s*[A-Za-z_]\w*\s*=\s*(?:shortestPath|allShortestPaths|\()",
    "shortestPath": r"\b(shortestPath|allShortestPaths)\s*\(",
    "undirected rel": r"(?<![<])-\s*(?:\[[^\]]*\]\s*)?-(?![>\[])",
    "type alternation": r"\[[^\]]*:[^\]]*\|[^\]]*\]",
    "multi-label pattern": r"\(\s*[A-Za-z_]?\w*\s*:\s*`?\w+`?\s*:\s*`?\w+",
    "aggregation": AGG,
    "collect": r"\bcollect\s*\(",
    "CASE": r"\bCASE\b",
    "list comprehension": r"\[\s*[A-Za-z_]\w*\s+IN\s+",
    "pattern comprehension": r"\[\s*(?:[A-Za-z_]\w*\s*=\s*)?\([^\]]*\)\s*<?-[^\]]*\|",
    "pattern predicate": r"(?:\bWHERE\b|\bNOT\b|\bAND\b|\bOR\b)\s*\(\s*\w*[^()]*\)\s*<?-\s*(?:\[[^\]]*\])?\s*->?\s*\(",
    "quantifier": r"\b(all|any|none|single)\s*\(\s*\w+\s+IN\b",
    "reduce": r"\breduce\s*\(",
    "exists subquery": r"\bEXISTS\s*\{",
    "map literal in RETURN/WITH": r"\b(?:RETURN|WITH)\b[^\n]*\{",
    "parameter": r"\$\w+",
    "temporal": r"\b(date|datetime|localdatetime|localtime|time|duration)\s*(?:\.\w+)?\s*\(",
    "IN list": r"\bIN\b",
    "string predicate": r"\b(STARTS\s+WITH|ENDS\s+WITH|CONTAINS)\b",
    "IS NULL": r"\bIS\s+(NOT\s+)?NULL\b",
    "regex": r"=~",
    "labels()": r"\blabels\s*\(",
    "type()": r"\btype\s*\(",
    "id()": r"\bid\s*\(",
    "properties/keys()": r"\b(properties|keys)\s*\(",
    "path functions": r"\b(length|nodes|relationships)\s*\(",
}
COMPILED = {k: re.compile(v, re.I) for k, v in FEATURES.items()}


def tags(q: str) -> set:
    s = strip_literals(q)
    return {k for k, r in COMPILED.items() if r.search(s)}


def parse_feature(path: Path):
    lines = path.read_text(encoding="utf-8").split("\n")
    scenarios, cur = [], None
    i = 0

    def block(j):
        # a docstring starting at line j (the opening quotes)
        out = []
        j += 1
        while lines[j].strip() != '"""':
            out.append(lines[j])
            j += 1
        return "\n".join(out), j

    while i < len(lines):
        t = lines[i].strip()
        if t.startswith("#"):
            # a comment line outside a docstring (block() reads docstrings whole): a commented-out
            # step or scenario, as [15] of Literals3.feature and Literals7.feature (#124)
            i += 1
            continue
        if t.startswith("Scenario Outline:") or t.startswith("Scenario:"):
            cur = {
                "name": t.split(":", 1)[1].strip(),
                "outline": t.startswith("Scenario Outline"),
                "setup": [],
                "query": [],
                "control": [],
                "examples": [],
                "error": None,
                "result": False,
                "side_effects": False,
                "graph": None,
                "any_graph": False,
            }
            scenarios.append(cur)
        elif cur is not None:
            low = t.lower()
            if low.endswith("having executed:"):
                q, i = block(i + 1)
                cur["setup"].append(q)
            elif "executing query:" in low or "executing control query:" in low:
                q, i = block(i + 1)
                (cur["control"] if "control" in low else cur["query"]).append(q)
            elif low.startswith("given the ") and low.endswith(" graph"):
                cur["graph"] = t[len("given the ") : -len(" graph")]
            elif low == "given any graph":
                cur["any_graph"] = True
            elif "should be raised" in low:
                cur["error"] = t
            elif low.startswith("then the result should be"):
                cur["result"] = True
            elif "side effects should be" in low:
                cur["side_effects"] = True
            elif t.startswith("Examples:"):
                j = i + 1
                while j < len(lines) and (not lines[j].strip() or lines[j].strip().startswith("#")):
                    j += 1
                header = [c.strip() for c in lines[j].strip().strip("|").split("|")]
                j += 1
                while j < len(lines) and lines[j].strip().startswith("|"):
                    row = [c.strip().replace("\\|", "|") for c in re.split(r"(?<!\\)\|", lines[j].strip().strip("|"))]
                    cur["examples"].append(dict(zip(header, row)))
                    j += 1
                i = j - 1
        i += 1
    return scenarios


def expand(sc):
    if not sc["outline"]:
        return [sc]
    out = []
    for row in sc["examples"]:

        def sub(text):
            for k, v in row.items():
                text = text.replace(f"<{k}>", v)
            return text

        c = dict(sc)
        c["setup"] = [sub(q) for q in sc["setup"]]
        c["query"] = [sub(q) for q in sc["query"]]
        c["control"] = [sub(q) for q in sc["control"]]
        if sc["error"]:
            c["error"] = sub(sc["error"])
        out.append(c)
    return out


NODE_RE = re.compile(r"\(\s*([A-Za-z_]\w*)?\s*((?::\s*`?[^\s:{}()`]+`?\s*)*)(\{[^{}]*\})?\s*\)")
PROP_RE = re.compile(r"`?(\w+)`?\s*:\s*([^,{}]+|\[[^\]]*\])")


def literal_type(v: str) -> str:
    v = v.strip()
    if v.startswith("'") or v.startswith('"'):
        return "string"
    if re.fullmatch(r"-?\d+", v):
        return "int"
    if re.fullmatch(r"-?(\d+\.\d*|\.\d+|\d+(\.\d+)?[eE]-?\d+)", v):
        return "float"
    if v.lower() in ("true", "false"):
        return "bool"
    if v.startswith("["):
        return "list"
    return "expr"


def setup_shape(setups, by_label_set=False):
    """What a table per label would need, from the CREATE statements of the setup. With by_label_set,
    property types are compared per table of one label set, the mapping of humemdb#102."""
    res = {
        "multi_label": False,
        "unlabeled": False,
        "conflict": False,
        "list_or_map": False,
        "has_setup": bool(setups),
        "unwind_or_computed": False,
    }
    types = defaultdict(set)
    for q in setups:
        raw = q
        s = strip_literals(q)
        if re.search(r"\bUNWIND\b|\bFOREACH\b", s, re.I):
            res["unwind_or_computed"] = True
        if re.search(r":\s*\[", s) or re.search(r"\{[^{}]*:\s*\{", s):
            res["list_or_map"] = True
        bound = {}
        for m in NODE_RE.finditer(raw):
            var, labels, props = m.group(1), m.group(2) or "", m.group(3)
            labs = re.findall(r":\s*`?([^\s:{}()`]+)`?", labels)
            if var and var in bound and not labs and not props:
                continue  # reuse of an earlier node
            if var:
                bound[var] = labs
            if len(labs) > 1:
                res["multi_label"] = True
            if not labs:
                res["unlabeled"] = True
            if props:
                key = (":".join(sorted(labs)) if by_label_set else labs[0]) if labs else "(none)"
                for k, v in PROP_RE.findall(props[1:-1]):
                    t = literal_type(v)
                    if t != "expr":
                        types[(key, k)].add(t)
        for m in re.finditer(r"\[\s*\w*\s*:\s*(\w+)\s*(\{[^{}]*\})", raw):
            for k, v in PROP_RE.findall(m.group(2)[1:-1]):
                t = literal_type(v)
                if t != "expr":
                    types[("rel:" + m.group(1), k)].add(t)
    res["conflict"] = any(len(v - set()) > 1 for v in types.values())
    return res


def main():
    tck = Path(sys.argv[1])
    snb = Path(sys.argv[2])
    files = sorted((tck / "tck" / "features").rglob("*.feature"))
    all_sc = []
    for f in files:
        rel = f.relative_to(tck / "tck" / "features")
        group = "/".join(rel.parts[:2]) if len(rel.parts) > 2 else rel.parts[0] + "/" + rel.stem
        for sc in parse_feature(f):
            for e in expand(sc):
                e = dict(e)
                e["group"] = group
                e["file"] = str(rel)
                all_sc.append(e)
    graphs = {}
    for g in (tck / "tck" / "graphs").rglob("*.cypher"):
        graphs[g.stem] = g.read_text()
    out = {"features_files": len(files), "scenarios": len(all_sc)}
    by_group = Counter(s["group"] for s in all_sc)
    out["by_group"] = dict(sorted(by_group.items()))
    write_re = re.compile(r"\b(CREATE|MERGE|SET|REMOVE|DELETE)\b", re.I)
    kinds = Counter()
    ftags = Counter()
    shape = Counter()
    for s in all_sc:
        q = "\n".join(s["query"])
        s["tags"] = tags(q)
        s["is_write"] = bool(write_re.search(strip_literals(q)))
        s["is_error"] = s["error"] is not None
        setups = list(s["setup"])
        if s["graph"] and s["graph"] in graphs:
            setups.append(graphs[s["graph"]])
        s["shape"] = setup_shape(setups)
        kinds["error expected"] += s["is_error"]
        kinds["write query"] += s["is_write"]
        kinds["read query"] += not s["is_write"]
        kinds["with setup"] += bool(setups)
        kinds["named graph"] += bool(s["graph"])
        kinds["has side effects table"] += s["side_effects"]
        ftags.update(s["tags"])
        sh = s["shape"]
        if sh["has_setup"]:
            for k in ("multi_label", "unlabeled", "conflict", "list_or_map", "unwind_or_computed"):
                shape[k] += sh[k]
        a_ok = not (sh["multi_label"] or sh["conflict"] or sh["list_or_map"] or sh["unwind_or_computed"])
        s["gen_tables_ok"] = a_ok
        # strict: also every node labelled, and the query uses no feature that needs open schema
        s["gen_tables_strict_ok"] = a_ok and not sh["unlabeled"] and "multi-label pattern" not in s["tags"]
        s["dyn_ok"] = not sh["multi_label"] and "multi-label pattern" not in s["tags"]
    out["kinds"] = dict(kinds)
    out["feature_tags_in_query"] = dict(ftags.most_common())
    out["setup_shape_counts"] = dict(shape)
    strat = {
        "A generate one table per label (setup has no multi-label node, no type conflict, no list/map property, no computed setup)": sum(
            s["gen_tables_ok"] for s in all_sc
        ),
        "A strict (also no unlabeled node and no multi-label pattern in the query)": sum(
            s["gen_tables_strict_ok"] for s in all_sc
        ),
        "B single dynamic label column plus JSON properties (no multi-label node or pattern)": sum(
            s["dyn_ok"] for s in all_sc
        ),
        "C read query only (any setup loaded outside the library)": sum(not s["is_write"] for s in all_sc),
        "A strict and read query": sum(s["gen_tables_strict_ok"] and not s["is_write"] for s in all_sc),
        "A strict and write query": sum(s["gen_tables_strict_ok"] and s["is_write"] for s in all_sc),
    }
    out["strategies"] = strat

    # first subset: features that stay out of version 0
    v0_out = {
        "CALL",
        "shortestPath",
        "list comprehension",
        "pattern comprehension",
        "quantifier",
        "reduce",
        "exists subquery",
        "temporal",
        "regex",
        "multi-label pattern",
        "var-length unbounded",
        "UNION",
    }
    read_in = [s for s in all_sc if not s["is_write"] and not (s["tags"] & v0_out) and s["gen_tables_strict_ok"]]
    out["v0_read_candidate"] = {
        "scenarios": len(read_in),
        "expect_error": sum(s["is_error"] for s in read_in),
        "by_group": dict(sorted(Counter(s["group"] for s in read_in).items())),
    }
    write_in = [s for s in all_sc if s["is_write"] and not (s["tags"] & v0_out) and s["gen_tables_strict_ok"]]
    out["v0_write_candidate"] = {"scenarios": len(write_in), "expect_error": sum(s["is_error"] for s in write_in)}
    excl = Counter()
    for s in all_sc:
        for t in s["tags"] & v0_out:
            excl[t] += 1
    out["v0_excluded_tag_counts"] = dict(excl.most_common())

    # SNB interactive v1 Cypher
    snb_dir = snb / "cypher" / "queries"
    snb_tags = {}
    for f in sorted(
        snb_dir.glob("interactive-*.cypher"), key=lambda p: (p.stem.rsplit("-", 1)[0], int(p.stem.rsplit("-", 1)[1]))
    ):
        text = f.read_text()
        snb_tags[f.stem] = sorted(tags(text))
        extra = []
        s = strip_literals(text)
        for name, rx in (
            ("FOREACH", r"\bFOREACH\b"),
            ("gds/apoc procedure", r"\b(gds|apoc)\."),
            ("duration arithmetic", r"\bduration\b"),
            ("datetime()", r"\bdatetime\s*\("),
            ("CALL subquery", r"\bCALL\s*\{"),
            ("reduce", r"\breduce\s*\("),
            ("WHERE NOT pattern", r"\bNOT\s*\(+\s*\w*\)?\s*<?-"),
            ("labels(x) or label test", r"\bWHERE\b[^\n]*\b\w+:\w+"),
        ):
            if re.search(rx, s, re.I):
                extra.append(name)
        snb_tags[f.stem] += extra
    out["snb"] = snb_tags
    funcs = Counter()
    for f in snb_dir.glob("interactive-*.cypher"):
        funcs.update(
            x.lower()
            for x in re.findall(r"\b([A-Za-z_][\w.]*)\s*\(", strip_literals(f.read_text()))
            if x.upper()
            not in (
                "MATCH",
                "WHERE",
                "AND",
                "OR",
                "NOT",
                "RETURN",
                "WITH",
                "IN",
                "CREATE",
                "MERGE",
                "SET",
                "CASE",
                "WHEN",
                "THEN",
                "ELSE",
                "DELETE",
            )
        )
    out["snb_functions"] = dict(funcs.most_common())
    text = json.dumps(out, indent=1)
    if "--json" in sys.argv:
        Path(sys.argv[sys.argv.index("--json") + 1]).write_text(text)
    # dump every query for the parser evaluation
    if "--queries" in sys.argv:
        dump = []
        for s in all_sc:
            for q in s["query"]:
                dump.append(
                    {
                        "source": "tck",
                        "id": f"{s['file']}::{s['name']}",
                        "q": q,
                        "error": s["error"] or "",
                        "group": s["group"],
                        "v0": (not (s["tags"] & v0_out)) and s["gen_tables_strict_ok"],
                    }
                )
        for f in sorted(snb_dir.glob("interactive-*.cypher")):
            dump.append({"source": "snb", "id": f.stem, "q": f.read_text(), "error": "", "group": "snb", "v0": False})
        Path(sys.argv[sys.argv.index("--queries") + 1]).write_text("\n".join(json.dumps(d) for d in dump))
    print(text)


if __name__ == "__main__":
    main()
