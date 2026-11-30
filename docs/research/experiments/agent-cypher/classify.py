"""Tag each corpus statement with the features it uses, and classify it against the design.

Run: uv run --no-project python -I classify.py

Reads corpus/statements.jsonl and results/neo4j.jsonl. Writes results/classified.jsonl,
results/features.csv and results/summary.json.

Features are matrix ids from ../../cypher-support-matrix.csv where one fits, and `ext.*` ids for
what the matrix has no row for. They are found with regular expressions on the statement after
string literals and comments are removed, as in ../cypher/tck_census.py: a census, not a parser.

The design used (the brief of 2026-11-30 and the decisions in ../../../README.md): a mapping over
existing tables, standard openCypher with no extensions of its own, search as `CALL` procedures
with Neo4j's names, a refusal that names the fix, and writes later. So a statement is
- `v0` when every feature it uses is a read feature the matrix puts in the first slice or v0;
- `later` when it also uses a matrix `later` feature, any write, a search procedure, or an `ext`
  feature marked later;
- `never` when it uses a feature the design refuses (other procedures, label writes, schema
  commands, Neo4j functions and clauses outside openCypher). Each has the fix the refusal names.
`verdict_v0_writes` is the same with the matrix's version 0 write rows counted as version 0, as the
decision on writes of 2026-11-30 lists them.
"""

import csv
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
MATRIX = HERE.parent.parent / "cypher-support-matrix.csv"

V0_FUNCS = {
    "coalesce", "tointeger", "tofloat", "tostring", "size", "head", "abs", "floor", "round", "substring",
    "toupper", "tolower", "trim", "replace", "split", "id", "labels", "type", "keys", "properties",
    "startnode", "endnode", "count", "sum", "avg", "min", "max", "collect",
}
COVERED = {  # functions with a feature of their own
    "date", "datetime", "localdatetime", "localtime", "time", "duration", "shortestpath", "allshortestpaths",
    "reduce", "all", "any", "none", "single", "nodes", "relationships", "length", "elementid", "timestamp",
    "exists", "count", "collect",
}
NOT_FUNCS = {"in", "and", "or", "not", "xor", "match", "merge", "create", "where", "return", "with", "call", "yield",
             "unwind", "as", "on", "set", "is", "case", "when", "then", "else", "end", "foreach", "union", "distinct",
             "by", "limit", "skip", "exists", "count", "collect", "contains", "of", "rows", "transactions", "index",
             "for", "options", "require", "delete", "remove", "detach", "optional", "order", "search", "vector"}

# (verdict, fix named by the refusal). Matrix rows get their verdict from the matrix.
EXT = {
    "read.match.untyped_rel": ("v0", "a union over the edge tables between the two labels, as for [:A|B]"),
    "read.match.unlabeled_free": ("later", "give the node a label; a node with neither label nor typed relationship scans every node table"),
    "ext.call_subquery": ("later", ""),
    "ext.count_subquery": ("later", ""),
    "ext.collect_subquery": ("later", ""),
    "ext.in_transactions": ("never", "send the batches from the host, one transaction each"),
    "ext.foreach": ("later", "UNWIND the list and write per row"),
    "ext.element_id": ("never", "use id(), which is the same opaque id"),
    "call.search": ("later", ""),
    "ext.label_predicate": ("later", "put the label in the pattern"),
    "ext.timestamp": ("later", "pass the time as a parameter"),
    "ext.list_slice": ("later", ""),
    "ext.schema": ("never", "create indexes and constraints in SQL on the mapped tables"),
    "ext.load_csv": ("never", "read the file in the host and send UNWIND $rows"),
    "ext.vector_function": ("never", "use CALL db.index.vector.queryNodes, the search procedure"),
    "ext.vector_search_clause": ("never", "use CALL db.index.vector.queryNodes, the search procedure"),
    "ext.dynamic_label": ("never", "the label is the table: name it in the query text"),
    "ext.apoc_function": ("never", "write the expression in Cypher or in the host"),
    "read.call": ("never", "procedures are not Cypher over tables: see the procedure's own fix"),
    "write.set.label": ("never", "the label is the table: write to the other table"),
}
PROC_FIX = [
    (r"^db\.create\.set(Node|Relationship)VectorProperty$", "SET n.embedding = $vector (a write, later)"),
    (r"^(db\.labels|db\.relationshipTypes|db\.schema\.|db\.propertyKeys|apoc\.meta\.|db\.indexes|apoc\.schema\.)", "read the mapping through the HumemDB schema API"),
    (r"^apoc\.(merge|create)\.", "write the MERGE or CREATE with the label and type in the text"),
    (r"^gds\.", "graph algorithms are out of scope; run them in the host"),
    (r"^db\.awaitIndexes$", "not needed: SQL indexes are built in the transaction"),
]


def strip(q):
    q = re.sub(r"//[^\n]*", " ", q)
    q = re.sub(r"/\*.*?\*/", " ", q, flags=re.S)
    q = re.sub(r"'(?:\\.|[^'\\])*'", "''", q)
    q = re.sub(r'"(?:\\.|[^"\\])*"', "''", q)
    return q


R = {
    "read.match.node": r"\bMATCH\b",
    "read.match.rel": r"\)\s*<?-\s*(\[[^\]]*\])?\s*->?\s*\(",
    "read.match.undirected": r"\)\s*(?<!<)-\s*(\[[^\]]*\])?\s*-(?!>)\s*\(",
    "read.match.comma": r"\bMATCH\b[^;]*?\)\s*,\s*\(",
    "read.match.type_alternation": r"\[[^\]]*:[^\]]*\|[^\]]*\]",
    "read.match.multi_label": r"\(\s*\w*\s*:\s*`?\w+`?\s*[:&|]\s*`?\w+",
    "read.optional": r"\bOPTIONAL\s+MATCH\b",
    "read.where": r"\bWHERE\b",
    "read.where.string": r"\b(STARTS\s+WITH|ENDS\s+WITH|CONTAINS)\b",
    "read.where.pattern": r"(?:\bWHERE\b|\bNOT\b|\bAND\b|\bOR\b)\s*\(\s*\w*[^()]*\)\s*<?-\s*(?:\[[^\]]*\])?\s*->?\s*\(",
    "read.where.exists_subquery": r"\bEXISTS\s*\{",
    "read.where.regex": r"=~",
    "read.return": r"\bRETURN\b",
    "read.order": r"\b(ORDER\s+BY|SKIP|LIMIT)\b",
    "read.aggregation": r"\b(count|sum|avg|min|max|collect|stdev|stdevp|percentilecont|percentiledisc)\s*\(",
    "read.params": r"\$\w+",
    "read.with": r"(?<!STARTS )(?<!ENDS )\bWITH\b",
    "read.unwind": r"\bUNWIND\b",
    "read.case": r"\bCASE\b",
    "read.functions.graph": r"\b(id|labels|type|keys|properties|startNode|endNode)\s*\(",
    "read.map_list": r"\w\s*\{\s*(\.\w+|\.\*|`?\w+`?\s*:)|\[\s*['$\d\-]|\w\]?\[\s*\$?\w+\s*\]|\{\s*`?\w+`?\s*:",
    "read.var_length.bounded": r"\[[^\]]*\*\s*\d*\s*\.\.\s*\d+\s*[\]{]|\[[^\]]*\*\s*\d+\s*[\]{]",
    "read.var_length.unbounded": r"\[[^\]]*\*(?:\s*\d*\s*\.\.\s*(?=[\]{])|\s*(?=[\]{]))[^\]]*\]",
    "read.shortest_path": r"\bshortestPath\s*\(",
    "read.all_shortest": r"\ballShortestPaths\s*\(",
    "read.named_path": r"(?:\bMATCH\b|\bCREATE\b|\bMERGE\b|,)\s*[A-Za-z_]\w*\s*=\s*(?:shortestPath|allShortestPaths|\()",
    "read.list_comprehension": r"\[\s*[A-Za-z_]\w*\s+IN\s+",
    "read.pattern_comprehension": r"\[\s*(?:[A-Za-z_]\w*\s*=\s*)?\([^\]]*\)\s*<?-[^\]]*\|",
    "read.quantifier": r"\b(all|any|none|single)\s*\(\s*\w+\s+IN\b",
    "read.reduce": r"\breduce\s*\(",
    "read.temporal": r"\b(date|datetime|localdatetime|localtime|time|duration)\s*(?:\.\w+)?\s*\(",
    "read.union": r"\bUNION\b",
    "read.call": r"\bCALL\s+[A-Za-z_][\w\.]*\s*\(",
    "ext.call_subquery": r"\bCALL\s*(\([^()]*\))?\s*\{",
    "ext.in_transactions": r"\bIN\s+TRANSACTIONS\b",
    "ext.count_subquery": r"\bCOUNT\s*\{",
    "ext.collect_subquery": r"\bCOLLECT\s*\{",
    "ext.foreach": r"\bFOREACH\s*\(",
    "ext.load_csv": r"\bLOAD\s+CSV\b",
    "ext.schema": r"\b(CREATE|DROP)\s+(OR\s+REPLACE\s+)?(RANGE\s+|TEXT\s+|POINT\s+|VECTOR\s+|FULLTEXT\s+|LOOKUP\s+)?(INDEX|CONSTRAINT)\b|^\s*SHOW\b",
    "ext.vector_function": r"\bvector\.similarity\.\w+\s*\(",
    "ext.vector_search_clause": r"\bSEARCH\s+\w+\s+IN\s*\(\s*VECTOR\s+INDEX",
    "ext.element_id": r"\belementId\s*\(",
    "ext.dynamic_label": r":\s*\$\(",
    "ext.label_predicate": r"(?:\bWHERE|\bAND|\bOR|\bNOT|\bWHEN)\s+\(?\s*[a-z_]\w*\s*:\s*`?[A-Za-z_]",
    "ext.timestamp": r"\btimestamp\s*\(\s*\)",
    "ext.list_slice": r"\[\s*\$?\w*\s*\.\.\s*\$?\w*\s*\]",
    "write.create.node": r"\bCREATE\b(?!\s+(OR\s+REPLACE\s+)?(RANGE\s+|TEXT\s+|POINT\s+|VECTOR\s+|FULLTEXT\s+|LOOKUP\s+)?(INDEX|CONSTRAINT)\b)",
    "write.create.rel": r"\bCREATE\b[^;]*?\)\s*<?-\s*\[",
    "write.merge.node": r"\bMERGE\s*\(",
    "write.merge.rel": r"\bMERGE\s*\([^()]*\)\s*<?-\s*\[",
    "write.set.property": r"\bSET\b",
    "write.set.replace": r"\bSET\s+\w+\s*=(?!=)",
    "write.set.label": r"\b(SET|REMOVE)\s+\w+\s*:\s*[`\w$]|\bapoc\.create\.(addLabels|setLabels|removeLabels)\b",
    "write.remove.property": r"\bREMOVE\s+\w+\.",
    "write.delete": r"(?<!DETACH )\bDELETE\b",
    "write.detach_delete": r"\bDETACH\s+DELETE\b",
}
RC = {k: re.compile(v, re.I if k not in ("ext.label_predicate",) else 0) for k, v in R.items()}
SEARCH = re.compile(r"^db\.index\.(vector|fulltext)\.query(Nodes|Relationships)$")
NODE = re.compile(r"(?<![\w.])\(\s*([A-Za-z_]\w*)?\s*(:[^(){}]*?)?\s*(\{[^{}]*\})?\s*\)")


def free_unlabeled(s):
    """A named node with no label anywhere in the statement, bound by no alias, and next to no typed
    relationship; or a MATCH of one anonymous unlabeled node."""
    labeled = set(re.findall(r"\(\s*([A-Za-z_]\w*)\s*:", s))
    yields = " ".join(re.findall(r"\bYIELD\b(.*?)(?:\bWHERE\b|\bRETURN\b|\bWITH\b|$)", s, re.I | re.S))
    aliased = set(re.findall(r"\bAS\s+([A-Za-z_]\w*)", s, re.I)) | set(re.findall(r"\b([A-Za-z_]\w*)\b", yields))
    withs = set()
    for w in re.findall(r"\bWITH\b(.*?)(?=\bMATCH\b|\bOPTIONAL\b|\bWHERE\b|\bRETURN\b|\bUNWIND\b|\bCREATE\b|\bMERGE\b|\bSET\b|\bCALL\b|$)", s, re.I | re.S):
        withs |= set(re.findall(r"\b([A-Za-z_]\w*)\b", w))
    for m in NODE.finditer(s):
        var, label = m.group(1), m.group(2)
        if label:
            continue
        before = s[max(0, m.start() - 200):m.start()]
        after = s[m.end():m.end() + 200]
        typed_after = re.match(r"\s*<?-\s*\[[^\]]*:", after)
        typed_before = re.search(r"\[[^\]]*:[^\]]*\]\s*->?\s*$", before)
        in_match = re.search(r"\b(MATCH|MERGE|CREATE)\b[^;]*$", before, re.I | re.S)
        if not in_match or re.search(r"\bCALL\b\s*$", before):
            continue
        if var and (var in labeled or var in aliased or var in withs):
            continue
        if var and re.search(rf"\b(MATCH|OPTIONAL MATCH|MERGE|CREATE)\b[^;]*\(\s*{var}\s*:", s):
            continue
        if typed_after or typed_before:
            continue
        rel_after = re.match(r"\s*<?-", after)
        rel_before = re.search(r"-\s*>?\s*$", before)
        if not var and not rel_after and not rel_before:
            continue  # () alone is not a pattern a framework sends
        if var and re.search(rf"\bWITH\b[^;]*\b{var}\b[^;]*\bMATCH\b[^;]*\(\s*{var}\s*\)", s, re.I | re.S):
            continue
        return True
    return False


PATTERN_MAP = re.compile(r"(\(\s*\w*\s*(?::[^(){}]*)?\s*|\[\s*\w*\s*(?::[^\[\]{}]*)?\s*)\{[^{}]*\}")
SCHEMA = re.compile(r"^\s*(CREATE|DROP|SHOW)\b[^;]*?\b(INDEX|INDEXES|CONSTRAINT|CONSTRAINTS)\b", re.I | re.S)


def features(stmt):
    s = strip(stmt)
    if SCHEMA.match(s):
        return {"ext.schema"}, []
    f = {k for k, r in RC.items() if r.search(s)}
    f.discard("read.map_list")
    if RC["read.map_list"].search(PATTERN_MAP.sub(r"\1", s)):
        f.add("read.map_list")  # a map or list in an expression, not a property map in a pattern
    if re.search(r"-\s*\[\s*\w*\s*(\{[^\]]*\})?\s*(\*[^\]]*)?\]\s*-|\)\s*-->?\s*\(|\)\s*<--\s*\(", s):
        f.add("read.match.untyped_rel")
    if free_unlabeled(s):
        f.add("read.match.unlabeled_free")
    if NODE.search(s) and any(not m.group(2) for m in NODE.finditer(s)):
        f.add("read.match.unlabeled")
    if "write.merge.rel" in f and not re.search(r"\bMERGE\s*\([^()]*\)\s*(?![-<])", s, re.I):
        f.discard("write.merge.node")
    if "write.create.node" in f and "ext.schema" in f and not re.search(r"\bCREATE\s*\(", s, re.I):
        f.discard("write.create.node")
    procs = sorted(set(re.findall(r"\bCALL\s+([A-Za-z_][\w\.]*)\s*\(", s, re.I)))
    if procs:
        f.discard("read.call")
        if any(SEARCH.match(p) for p in procs):
            f.add("call.search")
        if any(not SEARCH.match(p) for p in procs):
            f.add("read.call")
    funcs = set()
    for name in re.findall(r"(?<![\.\w:$])([A-Za-z_][\w]*(?:\.[A-Za-z_]\w*)*)\s*\(", s):
        low = name.lower()
        if low in NOT_FUNCS or name in procs or low in V0_FUNCS or low in COVERED or low.startswith("vector.similarity"):
            continue
        if re.search(rf"\bCALL\s+{re.escape(name)}\s*\(", s):
            continue
        if re.search(rf"\b(shortestPath|allShortestPaths)\b|\(\s*{re.escape(name)}\s*\)", name):
            continue
        funcs.add(name)
    for fn in funcs:
        if "." in fn and fn.split(".")[0].lower() in ("apoc", "gds", "db", "genai"):
            f.add("ext.apoc_function")
        else:
            f.add(f"ext.function.{fn}")
    if "read.var_length.unbounded" in f:
        f.discard("read.var_length.bounded")
    if "read.all_shortest" in f:
        f.discard("read.shortest_path")
    if "read.functions.graph" not in f and re.search(r"\b(id|type)\s*\(", s):
        f.add("read.functions.graph")
    return f, procs


def verdict_of(feat, matrix, v0_writes=False):
    if feat in matrix:
        st = matrix[feat]
        if feat.startswith("write.") and feat != "write.set.label" and not (v0_writes and st == "v0"):
            return "later"
        return {"first": "v0", "v0": "v0", "later": "later", "refused": "never"}[st]
    if feat in EXT:
        return EXT[feat][0]
    if feat.startswith("ext.function."):
        return "later"
    return "later"


def main():
    matrix = {}
    with open(MATRIX) as fh:
        for row in csv.DictReader(fh):
            matrix[row["id"]] = row["status"]
    rows = [json.loads(line) for line in (HERE / "corpus" / "statements.jsonl").read_text().splitlines()]
    neo = {}
    p = HERE / "results" / "neo4j.jsonl"
    if p.exists():
        for line in p.read_text().splitlines():
            r = json.loads(line)
            neo[r["id"]] = r
    out = []
    for row in rows:
        if row["status"] != "statement":
            continue
        feats, procs = features(row["statement"])
        v = {f: verdict_of(f, matrix) for f in feats}
        blockers = sorted(f for f, x in v.items() if x != "v0")
        verdict = "never" if "never" in v.values() else "later" if blockers else "v0"
        vw = {f: verdict_of(f, matrix, True) for f in feats}
        verdict_w = "never" if "never" in vw.values() else "later" if any(x != "v0" for x in vw.values()) else "v0"
        n = neo.get(row["id"], {})
        fixes = sorted({fx for pr in procs for pat, fx in PROC_FIX if re.search(pat, pr)} |
                       {EXT[f][1] for f in blockers if f in EXT and EXT[f][0] == "never" and f != "read.call"})
        out.append({"id": row["id"], "kind": row["kind"], "repo": row["repo"], "verdict": verdict, "verdict_v0_writes": verdict_w,
                    "features": sorted(feats), "blockers": blockers, "procedures": procs, "fixes": fixes,
                    "neo4j_ok": n.get("ok"), "neo4j_error": n.get("error_code"), "neo4j_rows": n.get("row_count")})
    with open(HERE / "results" / "classified.jsonl", "w") as fh:
        for r in out:
            fh.write(json.dumps(r) + "\n")

    kinds = ["framework", "prompt-example", "agent-written"]
    use = defaultdict(Counter)
    sole = Counter()
    for r in out:
        for f in r["features"]:
            use[f][r["kind"]] += 1
            use[f]["all"] += 1
        if len(r["blockers"]) == 1:
            sole[r["blockers"][0]] += 1
    with open(HERE / "results" / "features.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["feature", "verdict", "statements", *kinds, "only_blocker", "fix_named_by_refusal"])
        for f in sorted(use, key=lambda k: (-use[k]["all"], k)):
            fix = EXT.get(f, ("", ""))[1] if verdict_of(f, matrix) == "never" else ""
            w.writerow([f, verdict_of(f, matrix), use[f]["all"], *[use[f][k] for k in kinds], sole[f], fix])

    # Greedy build order over the later features: each step adds the feature that makes the most
    # further statements expressible (statements with a never feature are left out).
    open_rows = [set(r["blockers"]) for r in out if r["verdict"] == "later"]
    chosen, steps, done = set(), [], sum(1 for r in out if r["verdict"] == "v0")
    for _ in range(12):
        gain = Counter()
        cand = {f for b in open_rows for f in b} - chosen
        for f in cand:
            gain[f] = sum(1 for b in open_rows if b <= chosen | {f} and not b <= chosen)
        if not gain or gain.most_common(1)[0][1] == 0:
            # no single feature completes a statement: take the most used one
            use_open = Counter(f for b in open_rows if not b <= chosen for f in b - chosen)
            if not use_open:
                break
            f, g = use_open.most_common(1)[0][0], 0
        else:
            f, g = sorted(gain.items(), key=lambda kv: (-kv[1], kv[0]))[0]
        chosen.add(f)
        done += g
        steps.append({"add": f, "statements_now_expressible": done})
    summary = {
        "statements": len(out),
        "by_kind_verdict": {k: dict(Counter(r["verdict"] for r in out if r["kind"] == k)) for k in kinds},
        "by_kind_verdict_v0_writes": {k: dict(Counter(r["verdict_v0_writes"] for r in out if r["kind"] == k)) for k in kinds},
        "by_repo_verdict": {repo: dict(Counter(r["verdict"] for r in out if r["repo"] == repo))
                            for repo in sorted({r["repo"] for r in out})},
        "neo4j": {"ran": sum(1 for r in out if r["neo4j_ok"] is not None),
                  "ok": sum(1 for r in out if r["neo4j_ok"]),
                  "ok_with_rows": sum(1 for r in out if r["neo4j_ok"] and r["neo4j_rows"]),
                  "errors": dict(Counter(r["neo4j_error"] for r in out if r["neo4j_ok"] is False))},
        "procedures": dict(Counter(p for r in out for p in r["procedures"]).most_common()),
        "fixes": dict(Counter(fx for r in out for fx in r["fixes"]).most_common()),
        "greedy_build_order": steps,
        "write_share": sum(1 for r in out if any(f.startswith("write.") for f in r["features"])),
    }
    (HERE / "results" / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
