"""List the openCypher TCK scenarios that the version 0 subset covers, with their outcome today.

Run: uv run --no-project python -I tools/tck_scope.py <openCypher checkout at TCK_COMMIT>

It reuses the census of docs/research/experiments/cypher/tck_census.py (the same line parser, the
same tags, the same definition of a version 0 read: no write clause and none of the features kept
out of version 0). Every listed scenario gets one of the four outcomes of
docs/research/cypher-conformance-and-testing.md (passed, failed, unsupported, not representable).
This listing decides only the last one: strategy A (a table per label set, built from the setup, a
label on every table that carries it) cannot hold the graph of a scenario whose setup has a node
without a label, a property with two types on one label set, a list or map property, or UNWIND or
FOREACH. The other three come from running the scenarios (src/tck.rs, after tools/tck_record.sh).
Writes tck/scope.jsonl (one scenario per line, `not_representable` empty or the reasons) and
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
V0_OUT = {
    "CALL",
    "shortestPath",
    "list comprehension",
    "pattern comprehension",
    "quantifier",
    "reduce",
    "exists subquery",
    "temporal",
    "regex",
    "var-length unbounded",
    "UNION",
}
REASONS = [
    ("conflict", "a property with two types on one label set in the setup"),
    ("list_or_map", "a list or map property in the setup"),
    ("unwind_or_computed", "a setup computed with UNWIND or FOREACH"),
    ("unlabeled", "a node without a label in the setup"),
]


def scenarios(tck):
    root = tck / "tck" / "features"
    graphs = {g.stem: g.read_text() for g in (tck / "tck" / "graphs").rglob("*.cypher")}
    for f in sorted(root.rglob("*.feature")):
        rel = f.relative_to(root)
        group = "/".join(rel.parts[:2]) if len(rel.parts) > 2 else rel.parts[0] + "/" + rel.stem
        for sc in census.parse_feature(f):
            for n, e in enumerate(census.expand(sc), start=1):
                setups = list(e["setup"]) + ([graphs[e["graph"]]] if e["graph"] in graphs else [])
                yield {
                    "file": str(rel),
                    "group": group,
                    "scenario": e["name"],
                    "example": n if e["outline"] else None,
                    "e": e,
                    "setups": setups,
                }


def main():
    tck = Path(sys.argv[1])
    head = subprocess.run(
        ["git", "-C", str(tck), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    if head != TCK_COMMIT:
        sys.exit(f"the checkout is at {head}, expected {TCK_COMMIT}")
    rows, total = [], 0
    for s in scenarios(tck):
        total += 1
        e = s["e"]
        query = "\n".join(e["query"])
        tags = census.tags(query)
        is_write = bool(
            census.re.search(r"\b(CREATE|MERGE|SET|REMOVE|DELETE)\b", census.strip_literals(query), census.re.I)
        )
        if is_write or tags & V0_OUT:
            continue
        shape = census.setup_shape(s["setups"], by_label_set=True)
        reasons = [text for key, text in REASONS if shape[key]]
        sid = f"{s['file']}::{s['scenario']}" + (f"#{s['example']}" if s["example"] else "")
        rows.append(
            {
                "id": sid,
                "group": s["group"],
                "file": s["file"],
                "scenario": s["scenario"],
                "example": s["example"],
                "query": query,
                "setup": bool(s["setups"]),
                "expects": "error" if e["error"] else "side effects" if e["side_effects"] else "rows",
                "error": e["error"],
                "not_representable": "; ".join(reasons),
            }
        )
    ids = [r["id"] for r in rows]
    assert len(ids) == len(set(ids)), "scenario ids are not unique"
    (CRATE / "tck").mkdir(exist_ok=True)
    (CRATE / "tck" / "scope.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows))
    groups = {}
    for r in rows:
        g = groups.setdefault(r["group"], Counter())
        g["scenarios"] += 1
        g["not representable"] += bool(r["not_representable"])
    kinds = ["scenarios", "not representable"]
    summary = {
        "tck": TCK_REPO,
        "commit": TCK_COMMIT,
        "scenarios_in_tck": total,
        "scenarios_in_scope": len(rows),
        "totals": {k: sum(g[k] for g in groups.values()) for k in kinds},
        "with_setup": {
            k: sum(r["setup"] and (k == "scenarios" or bool(r["not_representable"])) for r in rows) for k in kinds
        },
        "expect_error": {
            k: sum(r["expects"] == "error" and (k == "scenarios" or bool(r["not_representable"])) for r in rows)
            for k in kinds
        },
        "groups": {k: {x: groups[k][x] for x in kinds} for k in sorted(groups)},
    }
    (CRATE / "tck" / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    print(
        json.dumps(
            {k: summary[k] for k in ("scenarios_in_tck", "scenarios_in_scope", "totals", "with_setup", "expect_error")}
        )
    )


if __name__ == "__main__":
    main()
