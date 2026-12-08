"""Parser coverage of decypher on the openCypher TCK and the Neo4j Cypher manual, by feature.

Run (from this directory):
  uv run --no-project python -I coverage_cases.py <openCypher at TCK commit> <docs-cypher checkout> cases.jsonl
  parser-corpus/target/release/parser-corpus corpus cases.jsonl > rows.jsonl
  uv run --no-project python -I coverage_report.py <cases.jsonl> <rows.jsonl> <agent-cases.jsonl> <agent-rows.jsonl> <parser-corpus binary> results/coverage.json results/coverage.md

`agent-cases.jsonl` and `agent-rows.jsonl` are the cases and rows of `parser_corpus.py cases` and the
`corpus` run; only the statements as sent (`mutation` none) count. Only the `decypher` rows are read.

A statement the crate must accept and does not is a failure. It goes to the first feature of
FEATURES whose pattern it matches, or to `unclassified`. Each feature's minimal example is parsed
here by the same binary, and the script stops if an example does not fail. A statement that must be
rejected (a TCK scenario with a compile time error, a manual listing marked `test-fail`) is a pass
when the crate rejects it. The crate's `parse` finds only the syntax errors among them; the names and
types the TCK expects to be rejected at compile time are for `analyze`.
"""

import json
import re
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict

F = re.I | re.S | re.M
# name, pattern on the statement, minimal example (must fail to parse)
FEATURES = [
    ("CREATE VECTOR INDEX ... WITH [properties]", r"CREATE\s+VECTOR\s+INDEX[^;]*\bWITH\s*\[",
     "CREATE VECTOR INDEX i FOR (n:A) ON n.e WITH [n.p]"),
    ("Query annotations `@Name(...)`", r"^\s*@\w+\s*\(", '@Description("x") MATCH (n) RETURN n'),
    ("Chronological predicates IS [NOT] BEFORE, AFTER, SAME INSTANT", r"\bIS\s+(NOT\s+)?(BEFORE|AFTER|SAME)\b",
     "RETURN 1 IS BEFORE 2"),
    ("SHOW FUNCTIONS, PROCEDURES EXECUTABLE BY", r"\bSHOW\s+(FUNCTIONS|PROCEDURES)\s+EXECUTABLE\b",
     "SHOW FUNCTIONS EXECUTABLE BY CURRENT USER"),
    ("SHOW INDEXES, CONSTRAINTS WHERE", r"^\s*SHOW\s+(\w+\s+)*(INDEXES|CONSTRAINTS)\s+WHERE\b",
     "SHOW INDEXES WHERE name = 'x'"),
    ("SHOW ... YIELD as a query part (ORDER BY, UNION, no RETURN)", r"^\s*SHOW\b[^;]*\b(ORDER\s+BY|UNION)\b",
     "SHOW CONSTRAINTS YIELD name ORDER BY name"),
    ("count(ALL x)", r"\bcount\s*\(\s*ALL\b", "MATCH (n) RETURN count(ALL n)"),
    ("SHORTEST with a parenthesised path pattern that has WHERE or a path variable", r"\bSHORTEST\b[^)]*\(\s*\w+\s*=|\bSHORTEST\b.*\bWHERE\b",
     "MATCH SHORTEST 1 (p = (a)--+(b) WHERE length(p) > 1) RETURN b"),
    ("Keyword `order` as a variable", r"\bAS\s+order\b", "WITH 1 AS order RETURN order"),
]


def run(binary, cases):
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl") as fh:
        for i, q in enumerate(cases):
            fh.write(json.dumps({"id": str(i), "kind": "x", "v0": False, "mutation": "none", "expected": None, "q": q}) + "\n")
        fh.flush()
        out = subprocess.run([binary, "corpus", fh.name], capture_output=True, text=True, check=True).stdout
    return [json.loads(l) for l in out.splitlines() if '"parser":"decypher"' in l]


def feature_of(q):
    for name, pat, _ in FEATURES:
        if re.search(pat, q, F):
            return name
    return "unclassified"


def main():
    cases_p, rows_p, acases_p, arows_p, binary, out_json, out_md = sys.argv[1:8]
    cases = [json.loads(l) for l in open(cases_p)]
    rows = [json.loads(l) for l in open(rows_p) if '"parser":"decypher"' in l]
    assert len(cases) == len(rows) and all(c["id"] == r["id"] for c, r in zip(cases, rows))
    acases = [json.loads(l) for l in open(acases_p)]
    arows = [json.loads(l) for l in open(arows_p) if '"parser":"decypher"' in l]
    agent = [(c, r) for c, r in zip(acases, arows) if c["mutation"] == "none"]
    assert len(agent) == 468

    ex = run(binary, [e[2] for e in FEATURES])
    for (name, _, q), r in zip(FEATURES, ex):
        if r["verdict"] == "accept":
            sys.exit(f"the example of {name!r} parses: {q}")

    stat = Counter()
    fails = defaultdict(list)
    for c, r in zip(cases, rows):
        ok = (r["verdict"] == "accept") == (c["expect"] == "accept")
        stat[(c["source"], c["expect"], ok)] += 1
        if c["expect"] == "accept" and not ok:
            fails[feature_of(c["q"])].append({"id": c["id"], "source": c["source"], "error": r["msg"].split("\n")[0]})
    total = {f"{s}/{e}": [stat[(s, e, True)], stat[(s, e, True)] + stat[(s, e, False)]]
             for s in ("tck", "manual") for e in ("accept", "reject")}

    feats = []
    for name, pat, q in FEATURES + [("unclassified", None, None)]:
        fl = fails.get(name, [])
        users = [(c, r) for c, r in agent if pat and re.search(pat, c["q"], F)]
        feats.append({
            "feature": name, "failing_tck": sum(f["source"] == "tck" for f in fl),
            "failing_manual": sum(f["source"] == "manual" for f in fl), "example": q,
            "agent_statements": len(users), "agent_failing": sum(r["verdict"] != "accept" for _, r in users),
            "failing_ids": [f["id"] for f in fl],
        })
    agent_fail = sum(r["verdict"] != "accept" for _, r in agent)
    json.dump({"totals": total, "agent_corpus": {"statements": len(agent), "failing": agent_fail}, "features": feats},
              open(out_json, "w"), indent=1)

    L = ["| feature | failing TCK | failing manual | agent statements using it | of them not parsed | minimal example |", "|---|---|---|---|---|---|"]
    for f in feats:
        if f["failing_tck"] + f["failing_manual"] or f["agent_failing"]:
            ex_md = f"`{f['example']}`" if f["example"] else "see `failing_ids` in `coverage.json`"
            L.append(f"| {f['feature']} | {f['failing_tck']} | {f['failing_manual']} | {f['agent_statements']} | {f['agent_failing']} | {ex_md} |")
    T = ["| source | statements the parser must accept | accepted | statements it must reject | rejected |", "|---|---|---|---|---|"]
    for s, label in (("tck", "openCypher TCK"), ("manual", "Neo4j Cypher manual")):
        a, r = total[f"{s}/accept"], total[f"{s}/reject"]
        T.append(f"| {label} | {a[1]} | {a[0]} | {r[1]} | {r[0]} |")
    open(out_md, "w").write("\n".join(T) + "\n\n" + "\n".join(L) + "\n")
    print("\n".join(T)); print(); print("\n".join(L))


if __name__ == "__main__":
    main()
