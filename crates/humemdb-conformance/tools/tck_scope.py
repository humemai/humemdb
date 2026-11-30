"""List the openCypher TCK scenarios that the version 0 subset covers, with their outcome today.

Run: uv run --no-project python -I tools/tck_scope.py <openCypher checkout at TCK_COMMIT>

It reuses the census of docs/research/experiments/cypher/tck_census.py (the same line parser, the
same tags, the same definition of a version 0 read: no write clause and none of the features kept
out of version 0). Every listed scenario gets one of the four outcomes of
docs/research/cypher-conformance-and-testing.md:

  passed            same rows, or the expected error
  failed            anything else
  unsupported       refused with a support matrix id and a named fix
  not representable strategy A (one table per label, built from the setup) cannot hold its graph

There is no compiler yet, so every representable scenario is `unsupported` today: the stub of
src/stub.rs refuses every query. Writes tck/scope.jsonl (one scenario per line) and
tck/summary.json (counts per TCK group).
"""

import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
sys.path.insert(0, str(CRATE.parents[1] / "docs" / "research" / "experiments" / "cypher"))

import tck_census as census  # noqa: E402

TCK_REPO = "https://github.com/opencypher/openCypher"
TCK_COMMIT = "677cbafabb8c3c5eed458fd3b1ec0daec8d67d23"
V0_OUT = {"CALL", "shortestPath", "list comprehension", "pattern comprehension", "quantifier", "reduce",
          "exists subquery", "temporal", "regex", "multi-label pattern", "var-length unbounded", "UNION"}
REASONS = [("multi_label", "a node with several labels in the setup"),
           ("conflict", "a property with two types in the setup"),
           ("list_or_map", "a list or map property in the setup"),
           ("unwind_or_computed", "a setup computed with UNWIND or FOREACH"),
           ("unlabeled", "a node without a label in the setup")]


def scenarios(tck):
    root = tck / "tck" / "features"
    graphs = {g.stem: g.read_text() for g in (tck / "tck" / "graphs").rglob("*.cypher")}
    for f in sorted(root.rglob("*.feature")):
        rel = f.relative_to(root)
        group = "/".join(rel.parts[:2]) if len(rel.parts) > 2 else rel.parts[0] + "/" + rel.stem
        for sc in census.parse_feature(f):
            for n, e in enumerate(census.expand(sc), start=1):
                setups = list(e["setup"]) + ([graphs[e["graph"]]] if e["graph"] in graphs else [])
                yield {"file": str(rel), "group": group, "scenario": e["name"],
                       "example": n if e["outline"] else None, "e": e, "setups": setups}


def main():
    tck = Path(sys.argv[1])
    head = subprocess.run(["git", "-C", str(tck), "rev-parse", "HEAD"], capture_output=True, text=True,
                          check=True).stdout.strip()
    if head != TCK_COMMIT:
        sys.exit(f"the checkout is at {head}, expected {TCK_COMMIT}")
    rows, total = [], 0
    for s in scenarios(tck):
        total += 1
        e = s["e"]
        query = "\n".join(e["query"])
        tags = census.tags(query)
        is_write = bool(census.re.search(r"\b(CREATE|MERGE|SET|REMOVE|DELETE)\b", census.strip_literals(query), census.re.I))
        if is_write or tags & V0_OUT:
            continue
        shape = census.setup_shape(s["setups"])
        reasons = [text for key, text in REASONS if shape[key]]
        if "multi-label pattern" in tags:
            reasons.append("a label conjunction in the query")
        outcome = "not representable" if reasons else "unsupported"
        sid = f"{s['file']}::{s['scenario']}" + (f"#{s['example']}" if s["example"] else "")
        rows.append({"id": sid, "group": s["group"], "file": s["file"], "scenario": s["scenario"],
                     "example": s["example"], "query": query, "setup": bool(s["setups"]),
                     "expects": "error" if e["error"] else "side effects" if e["side_effects"] else "rows",
                     "error": e["error"], "outcome": outcome,
                     "reason": "; ".join(reasons) if reasons else "refused: no compiler yet (stub)"})
    ids = [r["id"] for r in rows]
    assert len(ids) == len(set(ids)), "scenario ids are not unique"
    (CRATE / "tck").mkdir(exist_ok=True)
    (CRATE / "tck" / "scope.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows))
    groups = {}
    for r in rows:
        g = groups.setdefault(r["group"], Counter())
        g[r["outcome"]] += 1
    outcomes = ["passed", "failed", "unsupported", "not representable"]
    summary = {"tck": TCK_REPO, "commit": TCK_COMMIT, "scenarios_in_tck": total, "scenarios_in_scope": len(rows),
               "outcomes": outcomes,
               "totals": {o: sum(g[o] for g in groups.values()) for o in outcomes},
               "with_setup": {o: sum(r["setup"] and r["outcome"] == o for r in rows) for o in outcomes},
               "expect_error": {o: sum(r["expects"] == "error" and r["outcome"] == o for r in rows) for o in outcomes},
               "groups": {k: {o: groups[k][o] for o in outcomes} for k in sorted(groups)}}
    (CRATE / "tck" / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    print(json.dumps({k: summary[k] for k in ("scenarios_in_tck", "scenarios_in_scope", "totals", "with_setup",
                                                 "expect_error")}))


if __name__ == "__main__":
    main()
