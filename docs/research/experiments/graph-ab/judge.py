"""Apply rules.py to the raw results. Reads /out/*.json, writes results/summary.json.

    uv run --no-project python judge.py OUT_DIR RESULTS_DIR
"""

import json
import statistics
import sys
from pathlib import Path

from rules import graph_difference, judge

SKIP = {"inputs", "cases", "neo4j", "views"}


def load(out, name):
    path = out / f"{name}.json"
    return json.loads(path.read_text()) if path.exists() else None


def reference(ref, case, arm_meta):
    if arm_meta.get("reduced") and case["id"] in ref.get("reduced", {}):
        return ref["reduced"][case["id"]]
    return ref["cases"][case["id"]]


def outcome(case, ref, got, start, meta):
    if got.get("no_sql"):
        return "no-sql", {}
    if "load_error" in got:
        return "cannot-load", {"error": got["load_error"]}
    if meta.get("compare_graph") is not False:
        wrong = graph_difference(start, got["before"])
        if wrong:
            return "cannot-load", {"error": "the graph read back after the load differs", "differences": wrong[:6],
                                   "count": len(wrong)}
    else:
        got = dict(got, before=ref["before"], after=ref["after"], before_error=ref["before"])
        if "before_error" in got and any("error" in s for s in got["steps"]):
            got["after"] = ref["before"]
    return judge(case, ref, got)


def main():
    out, results = Path(sys.argv[1]), Path(sys.argv[2])
    inputs = load(out, "inputs")
    cases = {c["id"]: c for c in inputs["cases"]}
    ref = load(out, "neo4j")
    summary = {"reference": ref["meta"], "arms": {}}
    for name in sorted(p.stem for p in out.glob("*.json") if p.stem not in SKIP and not p.stem.startswith("probes")):
        arm = load(out, name)
        meta = arm["meta"]
        rows, counts = {}, {}
        for cid, got in arm["cases"].items():
            case = cases[cid]
            reference_run = reference(ref, case, meta)
            start = case.get("reduced_start") if meta.get("reduced") and cid in ref.get("reduced", {}) else case["start_graph"]
            kind, detail = outcome(case, reference_run, got, start, meta)
            entry = {"outcome": kind, "group": case["group"], "title": case["title"], **detail}
            ms = [s["ms"] for s in got.get("steps", []) if "ms" in s]
            if ms:
                entry["ms"] = round(sum(ms), 3)
            if cid in arm.get("adapted", {}):
                adapted = arm["adapted"][cid]
                a_kind, a_detail = outcome(case, reference_run, adapted, start, meta)
                entry["adapted"] = {"outcome": a_kind, "note": adapted["note"], "statements": adapted.get("statements"),
                                    **a_detail}
            rows[cid] = entry
            bucket = counts.setdefault(case["group"], {})
            bucket[kind] = bucket.get(kind, 0) + 1
            if kind != "same" and entry.get("adapted", {}).get("outcome") == "same":
                bucket["same-after-adaptation"] = bucket.get("same-after-adaptation", 0) + 1
        times = [e["ms"] for e in rows.values() if e["outcome"] == "same" and "ms" in e]
        summary["arms"][name] = {"meta": meta, "counts": counts, "cases": rows,
                                 "median_ms_of_same": round(statistics.median(times), 3) if times else None}
    results.mkdir(exist_ok=True)
    (results / "summary.json").write_text(json.dumps(summary, indent=1, ensure_ascii=False) + "\n")
    for name, arm in summary["arms"].items():
        print(name, json.dumps(arm["counts"]), "median ms", arm["median_ms_of_same"])


if __name__ == "__main__":
    main()
