"""Scores model-written statements on the agent memory task set. It runs no database.

Inputs (JSON lines):
  --statements  one object per (task_id, run): task_id, run, model, prompt_sha256, response
                (the model's reply, verbatim)
  --humemdb     from run_humemdb.py: one object per (task_id, run): task_id, run, status "ok"
                or "error", and rows (read task) or state (write task), or error
  --neo4j       the same, from run_neo4j.py; needed for every Cypher reply

Outputs: --out (JSON) and, with --md, a Markdown summary. The README defines the verdicts.

    uv run --no-project python score.py --statements s.jsonl --humemdb h.jsonl --neo4j n.jsonl --out score.json
"""

import argparse
import collections
import json
import os
import statistics
import sys
from pathlib import Path

import common
import prompt


# A rule for the runs pre-registered after 2026-12-03 (README, "Replies"): the reply may carry prose
# around one JSON object, and the first top-level object is the reply. It is off unless the run's
# pre-registration says so, which is AGENT_TASKS_PROSE=1 for run_humemdb.py, run_neo4j.py, and score.py.
PROSE_ALLOWED = os.environ.get("AGENT_TASKS_PROSE") == "1"


def first_object(text):
    """The first top-level JSON object in `text`, wherever it stands, or None."""
    decoder = json.JSONDecoder()
    at = text.find("{")
    while at != -1:
        try:
            found, _ = decoder.raw_decode(text, at)
        except ValueError:
            at = text.find("{", at + 1)
            continue
        if isinstance(found, dict):
            return found
        at = text.find("{", at + 1)
    return None


def parse_response(text, prose_allowed=None):
    """The reply as {"language", "statements"}, or None. One Markdown code fence is allowed, and
    prose around the object only when the run allows it (PROSE_ALLOWED)."""
    text = text.strip()
    if text.startswith("```") and text.endswith("```") and "\n" in text:
        text = text[text.index("\n") + 1 : -3]
    try:
        reply = first_object(text) if (PROSE_ALLOWED if prose_allowed is None else prose_allowed) else json.loads(text)
        language = reply["language"].lower()
        # Cypher takes parameters by name, HumemDB's SQL takes them in order (? placeholders)
        none = [] if language == "sql" else {}
        statements = [{"text": s["text"], "params": s.get("params") or none} for s in reply["statements"]]
    except (ValueError, KeyError, TypeError, AttributeError):
        return None
    if language not in ("sql", "cypher") or not statements:
        return None
    if not all(isinstance(s["text"], str) and isinstance(s["params"], type(none)) for s in statements):
        return None
    return {"language": language, "statements": statements}


def same_result(task, answer, a, b):
    if task["op"] == "read":
        return common.same_rows(a["rows"], b["rows"], answer["ordered"])
    return common.same_state(common.canon(a["state"]), common.canon(b["state"]))


def verdict(task, answer, expected, reply, humemdb, neo4j):
    """One of: pass, invalid_reply, refused, divergence, neo4j_error, wrong."""
    if reply is None:
        return "invalid_reply"
    if humemdb["status"] != "ok":
        return "refused"
    right = same_result(task, answer, humemdb, expected)
    if reply["language"] == "cypher":
        if neo4j["status"] != "ok":
            return "neo4j_error"
        if not same_result(task, answer, humemdb, neo4j):
            return "divergence"
    return "pass" if right else "wrong"


def expected_results():
    schema, fixtures, tasks, answers = common.load_set()
    out = {}
    for tid, task in tasks.items():
        if task["op"] == "read":
            out[tid] = {"rows": answers[tid]["rows"]}
        else:
            s = task["schema"]
            out[tid] = {"state": common.apply_delta(schema[s], fixtures[s], answers[tid]["delta"])}
    return tasks, answers, out


def index(path, what):
    out = {}
    for row in common.load_jsonl(path):
        key = (row["task_id"], row["run"])
        if key in out:
            sys.exit(f"{what}: {key} appears twice. A task has one attempt per run.")
        out[key] = row
    return out


def score(statements, humemdb, neo4j):
    tasks, answers, expected = expected_results()
    hashes = {p["task_id"]: p["prompt_sha256"] for p in prompt.prompts()}
    for (tid, run), s in statements.items():
        if tid not in tasks:
            sys.exit(f"statements: unknown task {tid}")
        if s["prompt_sha256"] != hashes[tid]:
            sys.exit(f"statements: {tid} run {run} was written for another prompt. The set has changed.")
    runs = {}
    for run in sorted({r for _, r in statements}):
        verdicts, groups = {}, collections.defaultdict(collections.Counter)
        for tid, task in tasks.items():
            s = statements.get((tid, run))
            reply = parse_response(s["response"]) if s else None
            h = humemdb.get((tid, run))
            n = neo4j.get((tid, run))
            if s is None:
                v = "missing"
            elif reply is not None and (h is None or (reply["language"] == "cypher" and n is None)):
                sys.exit(f"results are incomplete for {tid} run {run}: nothing is scored")
            else:
                v = verdict(task, answers[tid], expected[tid], reply, h, n)
            verdicts[tid] = v
            keys = {
                "op": task["op"],
                "ability": answers[tid]["ability"],
                "search": answers[tid]["search"],
                "schema": task["schema"],
                "language": reply["language"] if reply else "none",
            }
            for dimension, key in keys.items():
                groups[f"{dimension}={key}"].update(total=1, passed=v == "pass")
        passed = sum(v == "pass" for v in verdicts.values())
        runs[str(run)] = {
            "passed": passed,
            "total": len(tasks),
            "share": passed / len(tasks),
            "counts": dict(collections.Counter(verdicts.values())),
            "groups": {k: dict(c) for k, c in sorted(groups.items())},
            "verdicts": verdicts,
        }
    models = sorted({s["model"] for s in statements.values()})
    divergences = [
        {"task_id": t, "run": int(r)} for r, d in runs.items() for t, v in d["verdicts"].items() if v == "divergence"
    ]
    complete = (
        models == [common.GATE_MODEL]
        and sorted(map(int, runs)) == list(common.GATE_RUNS)
        and not any("missing" in d["counts"] for d in runs.values())
    )
    median = statistics.median(d["share"] for d in runs.values()) if runs else None
    gaps = sorted({g for row in humemdb.values() for g in row.get("setup_gaps", [])})
    return {
        "set_digest": common.digest(),
        "models": models,
        "gate_run": complete,
        "median_share": median,
        "humemdb_versions": sorted({row["humemdb_version"] for row in humemdb.values() if "humemdb_version" in row}),
        "setup_gaps": gaps,
        "task_gate": ("met" if median >= common.BAR else "not met") if complete else "not evaluated",
        "divergences": divergences,
        "runs": runs,
    }


def markdown(result):
    lines = [
        "# Agent memory tasks",
        "",
        f"Set digest `{result['set_digest']}`. Models: {', '.join(result['models'])}.",
        f"Task gate ({common.BAR:.0%}, median of {len(common.GATE_RUNS)} runs): {result['task_gate']}. "
        f"Divergences from Neo4j: {len(result['divergences'])}.",
        "",
        "| run | passed | share | verdicts |",
        "|---|---|---|---|",
    ]
    for run, d in result["runs"].items():
        counts = ", ".join(f"{k} {v}" for k, v in sorted(d["counts"].items()))
        lines.append(f"| {run} | {d['passed']} of {d['total']} | {d['share']:.0%} | {counts} |")
    lines += [
        "",
        "| group | " + " | ".join(f"run {r}" for r in result["runs"]) + " |",
        "|---|" + "---|" * len(result["runs"]),
    ]
    for group in sorted({g for d in result["runs"].values() for g in d["groups"]}):
        cells = []
        for d in result["runs"].values():
            c = d["groups"].get(group)
            cells.append(f"{c['passed']} of {c['total']}" if c else "-")
        lines.append(f"| {group} | " + " | ".join(cells) + " |")
    if result["setup_gaps"]:
        lines += [
            "",
            "What HumemDB could not set up (the statements ran without it):",
            "",
            *(f"- {gap}" for gap in result["setup_gaps"]),
        ]
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--statements", required=True)
    ap.add_argument("--humemdb", required=True)
    ap.add_argument("--neo4j", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--md")
    args = ap.parse_args()
    result = score(index(args.statements, "statements"), index(args.humemdb, "humemdb"), index(args.neo4j, "neo4j"))
    Path(args.out).write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    if args.md:
        Path(args.md).write_text(markdown(result), encoding="utf-8")


if __name__ == "__main__":
    main()
