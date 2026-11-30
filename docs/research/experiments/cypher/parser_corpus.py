"""Parser candidates on the agent Cypher corpus: cases, then a summary.

  uv run --no-project python parser_corpus.py cases   results/parser-corpus-cases.jsonl
  parser-corpus/target/release/parser-corpus corpus results/parser-corpus-cases.jsonl > rows.jsonl
  uv run --no-project python parser_corpus.py summary rows.jsonl results/parser-corpus.json

The statements are the 468 classified ones of `../agent-cypher` (verdict `v0` marks version 0).
Each version 0 statement also gets three broken copies, with the byte offset of the fault:

- `keyword_typo`: the first whole word RETURN (any case) spelled RETRUN; the fault is that word.
- `stray_paren`: `) ` inserted before the first pattern after the first MATCH; the fault is the `)`.
- `missing_bracket`: the first `]` deleted; the fault is the next non-space character after it.

A reported position is `exact` when it equals the fault offset, and `near` when it is within 10
bytes of it. A word RETURN inside a string literal would be changed too; `cases` prints how many
statements have an odd number of quotes before their first RETURN (1 of the version 0 statements).
"""

import json
import re
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
CORPUS = HERE.parent / "agent-cypher"


def boff(q: str, i: int) -> int:
    return len(q[:i].encode())


def mutations(q: str):
    m = re.search(r"\bRETURN\b", q, re.I)
    if m:
        word = m.group(0)
        typo = word[:3] + word[4] + word[3] + word[5:]
        yield "keyword_typo", q[: m.start()] + typo + q[m.end() :], boff(q, m.start())
    m = re.search(r"\bMATCH\s+", q, re.I)
    if m:
        i = m.end()
        yield "stray_paren", q[:i] + ") " + q[i:], boff(q, i)
    i = q.find("]")
    if i >= 0:
        r = q[:i] + q[i + 1 :]
        j = i
        while j < len(r) and r[j].isspace():
            j += 1
        yield "missing_bracket", r, boff(r, j)


def cases(out: str) -> None:
    stmts = {}
    for line in open(CORPUS / "corpus" / "statements.jsonl"):
        s = json.loads(line)
        stmts[s["id"]] = s
    rows = []
    literal_hits = 0
    for line in open(CORPUS / "results" / "classified.jsonl"):
        c = json.loads(line)
        q = stmts[c["id"]]["statement"]
        v0 = c["verdict"] == "v0"
        rows.append({"id": c["id"], "kind": c["kind"], "v0": v0, "mutation": "none", "expected": None, "q": q})
        if not v0:
            continue
        m = re.search(r"\bRETURN\b", q, re.I)
        if m and (q[: m.start()].count("'") % 2 or q[: m.start()].count('"') % 2):
            literal_hits += 1
        for name, mq, at in mutations(q):
            rows.append({"id": c["id"], "kind": c["kind"], "v0": v0, "mutation": name, "expected": at, "q": mq})
    with open(out, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    print(f"{len(rows)} cases, literal_hits={literal_hits}")


def summary(rows_path: str, out: str) -> None:
    rows = [json.loads(l) for l in open(rows_path)]
    S = defaultdict(Counter)
    dist = defaultdict(list)
    times = defaultdict(list)
    fails = defaultdict(list)
    for r in rows:
        p = r["parser"]
        times[p].append(r["us"])
        if r["verdict"] == "panic":
            S[p]["panic"] += 1
        if r["mutation"] == "none":
            group = "v0" if r["v0"] else "other"
            S[p][f"{group}_total"] += 1
            S[p][f"{group}_{r['kind']}_total"] += 1
            if r["verdict"] == "accept":
                S[p][f"{group}_ok"] += 1
                S[p][f"{group}_{r['kind']}_ok"] += 1
            elif r["v0"]:
                fails[p].append({"id": r["id"], "msg": r["msg"][:120]})
            continue
        key = r["mutation"]
        S[p][f"{key}_total"] += 1
        S[p]["broken_total"] += 1
        if r["verdict"] == "accept":
            S[p][f"{key}_accepted"] += 1
            S[p]["broken_accepted"] += 1
            continue
        if r["at"] is None:
            S[p]["broken_no_position"] += 1
            continue
        d = abs(r["at"] - r["expected"])
        dist[p].append(d)
        S[p][f"{key}_exact"] += d == 0
        S[p]["broken_exact"] += d == 0
        S[p]["broken_near"] += d <= 10
    result = {}
    for p, c in S.items():
        t = sorted(times[p])
        result[p] = dict(
            sorted(c.items()),
            broken_median_distance=statistics.median(dist[p]) if dist[p] else None,
            median_us=t[len(t) // 2],
            max_ms=round(t[-1] / 1000, 1),
            v0_failures=fails[p],
        )
    json.dump(result, open(out, "w"), indent=1)
    for p, v in result.items():
        print(
            p,
            f"v0 {v.get('v0_ok', 0)}/{v.get('v0_total', 0)}",
            f"other {v.get('other_ok', 0)}/{v.get('other_total', 0)}",
            f"broken rejected {v['broken_total'] - v.get('broken_accepted', 0)}/{v['broken_total']}",
            f"exact {v.get('broken_exact', 0)} near {v.get('broken_near', 0)} nopos {v.get('broken_no_position', 0)}",
            f"median dist {v['broken_median_distance']}",
            f"panic {v.get('panic', 0)} median_us {v['median_us']} max_ms {v['max_ms']}",
        )


REPOS = {
    "decypher": "sunsided/decypher",
    "open-cypher": "a-poor/open-cypher",
    "opencypher": "rockstar/opencypher",
    "relate-parser": "relatedb/relate",
}


def facts(out: str) -> None:
    """Crates pulled in (`cargo tree -e normal`, unique, the crate included), and repository facts."""
    import subprocess

    def run(*cmd):
        return subprocess.run(cmd, capture_output=True, text=True, cwd=HERE / "parser-corpus").stdout

    res = {}
    for crate, repo in REPOS.items():
        tree = {l for l in run("cargo", "tree", "-q", "-e", "normal", "-p", crate, "--prefix", "none").splitlines() if l}
        meta = json.loads(run("gh", "api", f"repos/{repo}") or "{}")
        contrib = json.loads(run("gh", "api", f"repos/{repo}/contributors?per_page=100&anon=1") or "[]")
        if not isinstance(contrib, list):  # the repository does not resolve
            contrib = []
        humans = [c for c in contrib if not (c.get("login") or "").endswith("[bot]") and c.get("login") != "Copilot"]
        total = sum(c["contributions"] for c in humans)
        top = max((c["contributions"] for c in humans), default=0)
        res[crate] = {
            "repo": repo,
            "crates": len(tree),
            "created": (meta.get("created_at") or "")[:10] or None,
            "top_author_commits": top,
            "human_commits": total,
            "stars": meta.get("stargazers_count"),
        }
    json.dump(res, open(out, "w"), indent=1)
    print(json.dumps(res))


def table(summary_path: str, limits_path: str, facts_path: str) -> None:
    S = json.load(open(summary_path))
    F = json.load(open(facts_path))
    L = defaultdict(dict)
    for line in open(limits_path).read().splitlines()[1:]:
        p, kind, n, v = line.split("\t")
        L[p][f"{kind} {n}"] = v
    print("| crate | version 0 statements parsed | other statements parsed | broken copies rejected | fault position exact | `]` deleted: exact | 20,000 nested parentheses | `OR` chain of 500 / 5,000 | crates pulled in | top author's share of commits |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for p, v in S.items():
        f = F[p]
        rej = v["broken_total"] - v.get("broken_accepted", 0)
        share = f"{f['top_author_commits']} of {f['human_commits']}" if f["human_commits"] else "?"
        print(
            f"| `{p}` | {v.get('v0_ok', 0)} of {v['v0_total']} | {v.get('other_ok', 0)} of {v['other_total']} "
            f"| {rej} of {v['broken_total']} | {v.get('broken_exact', 0)} of {v['broken_total']} "
            f"| {v.get('missing_bracket_exact', 0)} of {v['missing_bracket_total']} | {L[p]['nested 20000']} "
            f"| {L[p]['or 500']} / {L[p]['or 5000']} | {f['crates']} | {share} |"
        )


if __name__ == "__main__":
    {"cases": cases, "summary": summary, "facts": facts, "table": table}[sys.argv[1]](*sys.argv[2:])
