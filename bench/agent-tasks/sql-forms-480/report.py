"""The result tables of #480, generated from scores.jsonl and usage.jsonl.

    uv run --no-project python report.py --scores scores.jsonl --usage usage.jsonl --md results.md

The decision rule is the one of preregistration.md: with documentation, all tasks, both models, three runs;
a form wins when it leads the second by 5 points or more and is first or tied first for each model.
"""

import argparse
import collections
import json
import os

FORMS = ["A", "B", "C"]
LABEL = {"A": "A pgvector `<=>`", "B": "B `vector_distance`", "C": "C vec1 table-valued"}
MARGIN = 5.0
MODELS = ["claude-haiku-5-5", "claude-sonnet-5-5"]
TASK_IDS = [f"S{i}" for i in range(1, 9)] + [f"I{i}" for i in range(1, 4)]
RUNS = [1, 2, 3]


def cell_problems(scores):
    """The expected cells (form, docs, model, task, run) that are missing or doubled; empty when complete."""
    seen = collections.Counter((r["form"], r["docs"], r["model"], r["task"], r["run"]) for r in scores)
    expected = [
        (f, d, m, t, n) for f in FORMS for d in ("docs", "none") for m in MODELS for t in TASK_IDS for n in RUNS
    ]
    out = [f"missing {c}" for c in expected if seen[c] == 0]
    out += [f"doubled {c} x{n}" for c, n in seen.items() if n > 1]
    out += [f"unexpected {c}" for c in seen if c not in set(expected)]
    return out


def share(rows):
    return (100.0 * sum(r["verdict"] == "right" for r in rows) / len(rows)) if rows else float("nan")


def cell(rows):
    n = sum(r["verdict"] == "right" for r in rows)
    return f"{n}/{len(rows)} ({share(rows):.0f}%)"


def decide(scores, docs):
    problems = cell_problems(scores)
    if problems:
        shown = "; ".join(problems[:8]) + (f"; and {len(problems) - 8} more" if len(problems) > 8 else "")
        return f"not evaluated: the rule needs all {len(FORMS) * 2 * len(MODELS) * len(TASK_IDS) * len(RUNS)} cells ({shown})"
    return decide_complete(scores, docs)


def decide_complete(scores, docs):
    by = {f: [r for r in scores if r["form"] == f and r["docs"] == docs] for f in FORMS}
    pooled = sorted(FORMS, key=lambda f: -share(by[f]))
    lead = share(by[pooled[0]]) - share(by[pooled[1]])
    models = sorted({r["model"] for r in scores})
    first_each = all(
        share([r for r in by[pooled[0]] if r["model"] == m])
        >= max(share([r for r in by[f] if r["model"] == m]) for f in FORMS)
        for m in models
    )
    if lead >= MARGIN and first_each:
        return f"{pooled[0]} wins: {share(by[pooled[0]]):.1f}% against {share(by[pooled[1]]):.1f}% for {pooled[1]} (lead {lead:.1f} points, first for every model)"
    return (
        f"no pick: the leader {pooled[0]} ({share(by[pooled[0]]):.1f}%) is {lead:.1f} points ahead of {pooled[1]} "
        f"({share(by[pooled[1]]):.1f}%), and first for every model: {first_each}"
    )


def void_banner(path):
    """The top lines of results.md for a run with a VOID file; none otherwise. The file's text is the reason."""
    if not os.path.exists(path):
        return []
    reason = open(path, encoding="utf-8").read().strip()
    return ["**VOID RUN: not counted, not used in any figure.** " + reason, ""]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scores", required=True)
    ap.add_argument("--usage", required=True)
    ap.add_argument("--md", required=True)
    ap.add_argument("--void", help="a file whose existence marks the run as void (default: VOID next to --scores)")
    args = ap.parse_args()
    scores = [json.loads(line) for line in open(args.scores, encoding="utf-8") if line.strip()]
    usage = [json.loads(line) for line in open(args.usage, encoding="utf-8") if line.strip()]
    models = sorted({r["model"] for r in scores})
    out = void_banner(args.void or os.path.join(os.path.dirname(os.path.abspath(args.scores)), "VOID"))
    for docs, title in (
        ("docs", "With the short reference of the form (the primary condition)"),
        ("none", "Without it (secondary)"),
    ):
        out += [
            f"### {title}",
            "",
            "Right statements of all, search and index tasks together, both models, three runs each:",
            "",
            "| form | all | search | index | " + " | ".join(models) + " |",
            "|---|---|---|---|" + "---|" * len(models),
        ]
        for f in FORMS:
            rows = [r for r in scores if r["form"] == f and r["docs"] == docs]
            out.append(
                f"| {LABEL[f]} | {cell(rows)} | {cell([r for r in rows if r['op'] == 'search'])} | "
                f"{cell([r for r in rows if r['op'] == 'index'])} | "
                + " | ".join(cell([r for r in rows if r["model"] == m]) for m in models)
                + " |"
            )
        out += ["", f"By the rule: {decide(scores, docs)}.", ""]
    out += [
        "### Verdicts",
        "",
        "| form | docs | model | right | wrong | error | invalid_reply |",
        "|---|---|---|---:|---:|---:|---:|",
    ]
    for f in FORMS:
        for d in ("docs", "none"):
            for m in models:
                c = collections.Counter(
                    r["verdict"] for r in scores if r["form"] == f and r["docs"] == d and r["model"] == m
                )
                out.append(f"| {f} | {d} | {m} | {c['right']} | {c['wrong']} | {c['error']} | {c['invalid_reply']} |")
    out += [
        "",
        "### Right statements per task (both models, three runs: out of 6)",
        "",
        "| task | " + " | ".join(f"{f} docs | {f} none" for f in FORMS) + " |",
        "|---|" + "---:|" * 6,
    ]
    for t in sorted({r["task"] for r in scores}, key=lambda x: (x[0] != "S", int(x[1:]))):
        cells = []
        for f in FORMS:
            for d in ("docs", "none"):
                rows = [r for r in scores if r["form"] == f and r["docs"] == d and r["task"] == t]
                cells.append(str(sum(r["verdict"] == "right" for r in rows)))
        out.append(f"| {t} | " + " | ".join(cells) + " |")
    out += ["", "### Spend", "", "| model | calls | cost (USD) |", "|---|---:|---:|"]
    total = 0.0
    for m in sorted({u["model"] for u in usage}):
        us = [u for u in usage if u["model"] == m]
        cost = sum(u["cost_usd"] for u in us)
        total += cost
        out.append(f"| {m} | {len(us)} | {cost:.4f} |")
    out.append(f"| total | {len(usage)} | {total:.4f} |")
    out += ["", "### Most common errors and wrong results", ""]
    bad = collections.Counter(
        (r["form"], r["docs"], r["verdict"], r["detail"][:110]) for r in scores if r["verdict"] in ("error", "wrong")
    )
    out += ["| form | docs | verdict | message | count |", "|---|---|---|---|---:|"]
    for (f, d, v, msg), n in bad.most_common(25):
        out.append(f"| {f} | {d} | {v} | `{msg.replace('|', '/')}` | {n} |")
    open(args.md, "w", encoding="utf-8").write("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
