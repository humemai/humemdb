"""Write README.md of this folder from the results, so that no figure in it is typed by hand.

Run: uv run --no-project python -I render.py
"""

import csv
import json
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
def pct(a, b):
    return f"{100 * a / b:.0f}%" if b else "n/a"


def main():
    summary = json.loads((HERE / "results" / "summary.json").read_text())
    sources = {s["repo"]: s for s in json.loads((HERE / "sources.json").read_text())}
    cl = [json.loads(line) for line in (HERE / "results" / "classified.jsonl").read_text().splitlines()]
    corpus = [json.loads(line) for line in (HERE / "corpus" / "statements.jsonl").read_text().splitlines()]
    neo = [json.loads(line) for line in (HERE / "results" / "neo4j.jsonl").read_text().splitlines()]
    version = json.loads((HERE / "results" / "neo4j-version.json").read_text())
    image = (HERE / "results" / "neo4j-image.txt").read_text().strip()
    feats = list(csv.DictReader(open(HERE / "results" / "features.csv")))
    n = len(cl)
    fw = [r for r in cl if r["kind"] == "framework"]
    ag = [r for r in cl if r["kind"] == "agent-written"]
    pe = [r for r in cl if r["kind"] == "prompt-example"]
    vc = Counter(r["verdict"] for r in cl)
    vf = Counter(r["verdict"] for r in fw)
    va = Counter(r["verdict"] for r in ag)
    vw = Counter(r["verdict_v0_writes"] for r in fw)
    ok = sum(1 for r in neo if r["ok"])
    rows_ok = sum(1 for r in neo if r["ok"] and r.get("row_count"))
    errs = Counter(r["error_code"] for r in neo if not r["ok"])
    writes = sum(1 for r in fw if any(f.startswith("write.") for f in r["features"]))
    status = Counter((r["repo"], r["status"]) for r in corpus)
    fragments = sum(v for (repo, st), v in status.items() if st != "statement")
    server = version["server"][0]
    fv = {f["feature"]: f for f in feats}

    def count(feature, kind="framework"):
        return int(fv[feature][kind]) if feature in fv else 0

    L = []
    w = L.append
    w("# What agents send: a Cypher corpus")
    w("")
    w("Research note, 2026-11-30, for issue [#39](https://github.com/humemai/humemdb/issues/39). HumemDB will be used mostly by agents, so its Cypher has to work on what agent frameworks and coding agents really send. This folder holds that corpus, the answers Neo4j gives on small fixtures, and a classification against the design decided on 2026-11-30 ([state of the research](../../../README.md)). Nothing is decided here.")
    w("")
    w("## Answer")
    w("")
    nfw = len({r["repo"] for r in fw})
    npe = len({r["repo"] for r in pe})
    w(f"- The corpus has {n} statements: {len(fw)} that {nfw} framework sources send to Neo4j at pinned releases, {len(pe)} few-shot examples from {npe} source{"s" if npe != 1 else ""} of prompts and tutorials, and {len(ag)} that I wrote as a coding agent would for typical memory tasks.")
    w(f"- Against the decided design (a mapping over existing tables, standard openCypher, search as `CALL` procedures with Neo4j's names, refusals that name the fix, writes later), version 0 runs {vf['v0']} of {len(fw)} framework statements ({pct(vf['v0'], len(fw))}), {vf['later']} work later, and {vf['never']} never work as sent. Of the agent-written ones, {va['v0']} of {len(ag)} run in version 0.")
    w(f"- A large share writes: {writes} of {len(fw)} framework statements ({pct(writes, len(fw))}) contain a write clause. With the version 0 writes of the decision on writes counted, version 0 runs {vw['v0']} of {len(fw)}.")
    top_never = sorted((f for f in feats if f["verdict"] == "never"), key=lambda f: -int(f["framework"]))[:5]
    w("- The refusals come from a few Neo4j features: " + ", ".join(f"`{f['feature']}` ({f['framework']})" for f in top_never) + ". Each refusal can name a fix, listed below.")
    order = summary["greedy_build_order"][:5]
    w("- To build first, by statements made expressible: " + ", then ".join(f"`{s['add']}` ({s['statements_now_expressible']})" for s in order) + ". The count after each step is the total of statements that run, version 0 included.")
    w(f"- Neo4j {server['versions'][0]} ({server['edition']}) ran all {len(neo)} statements over the fixtures: {ok} without error, {rows_ok} of them with at least one row. The answers are in `results/neo4j.jsonl`.")
    w("")
    w("## Sources")
    w("")
    w(f"One row per source. Statements are the complete ones, after the branches for other databases and the fragments of larger strings are left out. All {len(sources)} licences allow keeping the statements here, with the notice in `NOTICE`.")
    w("")
    w("| source | release | licence | statements | v0 | later | never | Neo4j ran ok |")
    w("|---|---|---|---|---|---|---|---|")
    okset = {r["id"] for r in neo if r["ok"]}
    for repo in sorted(sources):
        rs = [r for r in cl if r["repo"] == repo]
        c = Counter(r["verdict"] for r in rs)
        s = sources[repo]
        w(f"| [{repo}](https://github.com/{repo}/tree/{s['commit']}) | `{s['tag']}` | {s['licence'].split(' ')[0]} | {len(rs)} | {c['v0']} | {c['later']} | {c['never']} | {sum(1 for r in rs if r['id'] in okset)} |")
    rs = ag
    c = Counter(r["verdict"] for r in rs)
    w(f"| agent-written (this note) | | Apache-2.0 | {len(rs)} | {c['v0']} | {c['later']} | {c['never']} | {sum(1 for r in rs if r['id'] in okset)} |")
    w("")
    w("## Features by frequency")
    w("")
    w("Statements of each kind that use a feature. `only` counts the statements for which this feature is the one thing outside version 0, so building it alone makes them work. Matrix ids are from [`cypher-support-matrix.csv`](../../cypher-support-matrix.csv); `ext.*` ids are features the matrix has no row for.")
    w("")
    w("| feature | verdict | framework | prompt | agent | only |")
    w("|---|---|---|---|---|---|")
    for f in feats[:40]:
        w(f"| `{f['feature']}` | {f['verdict']} | {f['framework']} | {f['prompt-example']} | {f['agent-written']} | {f['only_blocker']} |")
    w("")
    w(f"The full list ({len(feats)} features) is `results/features.csv`.")
    w("")
    w("## Build order")
    w("")
    w("Each step adds the later feature that makes the most further statements expressible. Statements with a refused feature are left out of this count.")
    w("")
    w("| step | add | statements that run |")
    w("|---|---|---|")
    w(f"| 0 | version 0 | {vc['v0']} |")
    for i, s in enumerate(summary["greedy_build_order"][:10], 1):
        w(f"| {i} | `{s['add']}` | {s['statements_now_expressible']} |")
    w("")
    w("## The fixes the refusals name")
    w("")
    w("| fix | statements |")
    w("|---|---|")
    for fx, k in summary["fixes"].items():
        w(f"| {fx} | {k} |")
    w("")
    w("Procedures called, by name:")
    w("")
    w("| procedure | statements |")
    w("|---|---|")
    for p, k in list(summary["procedures"].items())[:15]:
        w(f"| `{p}` | {k} |")
    w("")
    w("## What Neo4j said")
    w("")
    w(f"Neo4j `{image}` in a container that was removed afterwards, Python driver {version['python_driver']}, APOC core from the image. Every statement ran in its own transaction over its fixture, and the transaction was rolled back. Errors by code:")
    w("")
    w("| error | statements |")
    w("|---|---|")
    for code, k in errs.most_common():
        w(f"| `{code}` | {k} |")
    w("")
    w("An error is still an expected answer: a translation must fail where Neo4j fails. Some errors come from my fixtures or parameters and not from the statement; `results/neo4j.jsonl` has the message of each.")
    w("")
    w("## How the corpus was made")
    w("")
    w("1. `fetch.sh` reads the files that hold Cypher at the pinned commits through the GitHub API. Nothing is installed or run. `extract.py` parses them with Python's `ast` (notebooks as JSON) and keeps every string expression that starts with a Cypher clause, with its function and the `if` or `match` branch it sits in.")
    w(f"2. `build.py` drops the branches for other databases (FalkorDB, Neptune, Memgraph, and Relate), fills each f-string field with what the framework puts there for Neo4j with default settings (`concretize.json`), and keeps identical statements once. {fragments} strings are fragments of larger statements and are kept but not run.")
    w("3. `fixtures.cypher` has one small graph per source, with the labels, types, properties, and index names the framework uses. `run.sh` starts Neo4j, and `run_neo4j.py` runs each statement with parameters from `concretize.json` or a default by name.")
    w("4. `classify.py` tags features with regular expressions after string literals are removed, as the TCK census does, so it is a census and not a parser. `render.py` writes this page.")
    w("")
    w("Limits: the parameters and fixtures are mine, so many reads return few rows; a framework may send a statement this extraction does not see (built at run time from several strings); the agent-written statements are my own and not a sample of model output; the tags were checked by hand on 12 random statements, where I fixed two mistakes (pattern property maps and schema commands).")
    w("")
    w("## Credibility of the sources")
    w("")
    w("| source | stars | contributors | commits in the 30 days to the run | pinned commit dated |")
    w("|---|---|---|---|---|")
    health = json.loads((HERE / "results" / "health.json").read_text())
    for repo, h in sorted(health["repos"].items()):
        cm = h["commits_30d"]
        w(f"| {repo} | {h['stars']} | {h['contributors']} | {'100 or more' if cm >= 100 else cm} | {h['pinned_commit_date']} |")
    w("")
    w("Flags: `mcp-neo4j` and `agent-memory` had no commit on the default branch in the last 30 days, and `langchain-neo4j` has 40 stars, so their share of the corpus says more about Neo4j's own style than about wide use. Mem0's graph memory is gone: [v2.0.0](https://github.com/mem0ai/mem0/releases/tag/v2.0.0) (2026-04-16) \"replaces graph memory with no external store to manage\", so its rows describe what Mem0 sent until then.")
    w("")
    w("## What this changes")
    w("")
    w(f"1. **`elementId()`.** {count('ext.element_id')} framework statements use it, and the design refuses it with \"use id()\". Recommendation: accept `elementId()` as Neo4j's name for the same opaque id, as the decision does for search procedures; it is one function.")
    w(f"2. **Vector similarity in expressions.** {count('ext.vector_function')} framework statements rank with `vector.similarity.cosine()` and {count('ext.vector_search_clause')} use Neo4j's new `SEARCH ... IN (VECTOR INDEX ...)` clause, while {count('call.search')} call the search procedures. Recommendation: keep the procedures as the one way in, and let the refusal name `db.index.vector.queryNodes`.")
    w(f"3. **Schema commands at start-up.** {count('ext.schema')} framework statements create, drop, or list indexes and constraints. Where a framework sends one before its first query, a refusal stops it there (inferred, not checked per framework). Recommendation: decide whether `CREATE ... IF NOT EXISTS` on a mapped table may succeed as a no-op with a notice; that choice belongs to the open graph decision.")
    w(f"4. **Writes.** {pct(writes, len(fw))} of framework statements write, so with writes later these frameworks could read from HumemDB but not ingest into it (inferred from the counts). Recommendation: none here; this is the open writes decision, and the counts above give its size.")
    w(f"5. **Nodes with neither label nor typed relationship.** {count('read.match.unlabeled_free')} framework statements use a node with neither label nor typed relationship, for example `MATCH (n {{uuid: $uuid}})` or `MATCH (n) DETACH DELETE n`. Recommendation: refuse with the fix \"add the label\", and count how many of them have only one possible table in the mapping before building a scan over every table.")
    w("")
    w("## The case against")
    w("")
    w("These frameworks talk to Neo4j through a driver of their own, and several already have drivers for other stores: Graphiti has FalkorDB and Neptune branches beside Neo4j, and users asked for more ([embedded FalkorDB Lite](https://github.com/getzep/graphiti/issues/1240), [Postgres with Apache AGE](https://github.com/getzep/graphiti/issues/1095)). A HumemDB driver per framework could send SQL and skip Cypher compatibility. Mem0 went further and dropped its graph store. The corpus also shows how much of what frameworks send is Neo4j and not openCypher (procedures, APOC, schema commands, `elementId()`), so \"works with the frameworks\" and \"standard openCypher\" pull in different directions.")
    w("")
    w("## Reproduce")
    w("")
    w("```")
    w("./fetch.sh ~/build-scratch/agent-cypher-src")
    w("uv run --no-project python -I extract.py ~/build-scratch/agent-cypher-src > ~/build-scratch/extracted.jsonl")
    w("uv run --no-project python -I build.py ~/build-scratch/agent-cypher-src ~/build-scratch/extracted.jsonl")
    w("./run.sh")
    w("uv run --no-project python -I classify.py")
    w("uv run --no-project python -I render.py")
    w("```")
    (HERE / "README.md").write_text("\n".join(L) + "\n")


if __name__ == "__main__":
    main()
