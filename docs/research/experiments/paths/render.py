"""Write docs/research/cypher-paths-checked.md from the files in results/.

Every figure in the note comes from those files through this script. `--check` fails when the note
on disk differs from what the results give.

Run:  uv run --no-project python render.py [--check]
"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
NOTE = HERE.parent.parent / "cypher-paths-checked.md"
ENGINES = ["sqlite", "duckdb", "postgres"]
NICE = {"sqlite": "SQLite", "duckdb": "DuckDB", "postgres": "PostgreSQL"}


def load(name):
    return json.loads((HERE / "results" / f"{name}.json").read_text())


def one(rows, **want):
    got = [r for r in rows if all(r.get(k) == v for k, v in want.items())]
    assert len(got) == 1, (want, len(got))
    return got[0]


def n(x):
    return f"{x:,}"


def ms(x):
    return f"{x:,.1f}" if x < 10 else f"{x:,.0f}"


def table(head, rows):
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


def timed_cell(row):
    if row["ok"]:
        return ms(row["ms"])
    return row["stopped"]


def agreement(agree):
    out = {}
    for group in ("correct", "expected to differ"):
        rows = [r for r in agree["tally"] if r["group"] == group]
        forms = sorted({r["form"] for r in rows})
        body = []
        for form in forms:
            cells = [form]
            for e in ENGINES:
                got = [r for r in rows if r["form"] == form and r["engine"] == e]
                cells.append(f"{n(got[0]['compared'])} / {n(got[0]['differ'])}" if got else "")
            body.append(cells)
        out[group] = table(["form (compared / different)"] + [NICE[e] for e in ENGINES], body)
    return out


def feature_table(features):
    probes = []
    for p in features["probes"]:
        if p["probe"] not in probes:
            probes.append(p["probe"])
    body = []
    for probe in probes:
        cells = [probe]
        for e in ENGINES:
            got = [p for p in features["probes"] if p["probe"] == probe and p["engine"] == e]
            if not got:
                cells.append("not run")
            elif got[0]["ok"]:
                rows = got[0]["rows"]
                cells.append("ends: " + ", ".join(str(v) for v in rows[0]) if got[0]["n_rows"] == 1 else f"ends: {got[0]['n_rows']} rows")
            elif got[0]["stopped"] == "time limit":
                cells.append("**does not end**")
            else:
                cells.append("refused")
        body.append(cells)
    return table(["on a ring of 3 nodes"] + [NICE[e] for e in ENGINES], body)


def main():
    agree, check, features = load("agree"), load("check"), load("features")
    rows, ladder, work = load("rows"), load("ladder"), load("work")["rows"]
    cap, budget, shortest = load("cap")["rows"], load("budget")["rows"], load("shortest")
    versions = load("versions")
    sp = shortest["rows"]

    correct = [r for r in agree["tally"] if r["group"] == "correct"]
    compared, differ = sum(r["compared"] for r in correct), sum(r["differ"] for r in correct)
    assert differ == 0 and check["differ"] == 0, "a form that should be right differs: rewrite the note"
    assert all(r["agrees"] for r in sp if r["ok"]), "a shortest path answer differs"

    def exp(form):
        got = {(r["compared"], r["differ"]) for r in agree["tally"] if r["group"] == "expected to differ" and r["form"] == form}
        assert len(got) == 1, (form, got)
        c, d = got.pop()
        return f"{n(d)} of {n(c)}"

    case = {c["case"]: c for c in rows["cases"]}

    def at(name, semantics, k):
        value = case[name][semantics][k - 1]
        return "over 3 million" if value is None else n(value)

    totals = {t["graph"]: t["trails from node 0"] for t in rows["all trails, no depth bound"]}

    def total(graph):
        value = totals[graph]
        return value if isinstance(value, str) else n(value)

    shown = ["grid 20 x 20", "ring, either direction", "complete graph of 10", "hub of degree 100, from a leaf",
             "hub of degree 1,000, from a leaf", "social 1,000 x 10", "social 1,000 x 10, either direction"]
    depths = (2, 4, 6, 8, 10)
    row_table = table(["graph", "rows"] + [f"`*1..{k}`" for k in depths],
                      [[name, s] + [at(name, s, k) for k in depths]
                       for name in shown for s in ("walk", "trail", "acyclic", "reach (node, depth)")])

    ladder_body = []
    labels = []
    for r in ladder["rows"]:
        if r["case"] not in labels:
            labels.append(r["case"])
    for label in labels:
        for e in ENGINES:
            series = [r for r in ladder["rows"] if r["case"] == label and r["engine"] == e]
            good = [r for r in series if r["ok"]]
            bad = [r for r in series if not r["ok"]]
            last = good[-1]
            after = f"`{bad[0]['k']}`: {bad[0]['stopped']}" if bad else "every bound tried finished"
            ladder_body.append([label, NICE[e], last["k"], n(last["rows"]), ms(last["ms"]), after])
    ladder_table = table(["series", "database", "deepest bound finished", "rows", "ms", "next bound"], ladder_body)

    def counter(r):
        if "vm steps" in r:
            return f"{n(r['vm steps'])} VM steps"
        if "intermediate rows" in r:
            return f"{n(r['intermediate rows'])} intermediate rows, {n(r['rows scanned from tables'])} scanned"
        return f"{n(r['rows built by the recursion'])} recursion rows, {n(r['buffer pages touched'])} buffer pages"

    big = "social 10,000 x 10"
    work_table = table(["database", "form", "direction", "k", "ms", "work"],
                       [[NICE[r["engine"]], r["form"], r["direction"], r["k"], timed_cell(r), counter(r)]
                        for r in work if r["graph"] == big])

    def w(engine, form, direction="out", graph=big):
        return one(work, engine=engine, form=form, direction=direction, graph=graph)

    union = "any: UNION ALL of both directions"
    sq_union, sq_two, sq_or = w("sqlite", "trail", union), w("sqlite", "trail", "any: two recursive terms"), w("sqlite", "trail", "any: OR in the join")
    sq_union_small = w("sqlite", "trail", union, "social 1,000 x 10")
    sq_two_small = w("sqlite", "trail", "any: two recursive terms", "social 1,000 x 10")
    dk_union, dk_or = w("duckdb", "trail", union), w("duckdb", "trail", "any: OR in the join")
    json_ratio = w("sqlite", "trail, JSON guard")["vm steps"] / w("sqlite", "trail")["vm steps"]

    cap_table = table(["database", "cap", "statement", "ms", "work"],
                      [[NICE[r["engine"]], r["cap"], r["form"], timed_cell(r), counter(r)] for r in cap])
    c_sq = one(cap, engine="sqlite", cap=5, form="count to the cap")
    c_sq_e = one(cap, engine="sqlite", cap=5, form="exists beyond the cap")
    c_sq_d = one(cap, engine="sqlite", cap=5, form="exists beyond the cap, depth first")
    c_pg = one(cap, engine="postgres", cap=5, form="count to the cap")
    c_pg_e = one(cap, engine="postgres", cap=5, form="exists beyond the cap")
    c_dk = one(cap, engine="duckdb", cap=5, form="count to the cap")
    c_dk_e = one(cap, engine="duckdb", cap=5, form="exists beyond the cap")

    assert all(r["ok"] and r["rows returned"] == r["budget"] + 1 for r in budget)
    budget_table = table(["graph", "database", "form", "ms", "deepest row", "other"],
                         [[r["case"], NICE[r["engine"]], r["form"], ms(r["ms"]), r["deepest"],
                           f"{r['extra memory, MiB']} MiB more memory" if "extra memory, MiB" in r
                           else (f"{n(r['intermediate rows'])} intermediate rows" if "intermediate rows" in r else "")]
                          for r in budget])
    hub_case = "hub of degree 2,000, trails, bound 6"
    dfs = "outer LIMIT, depth first (ORDER BY d DESC in the recursion)"
    b_sq = one(budget, engine="sqlite", case=hub_case, form="outer LIMIT")
    b_sq_d = one(budget, engine="sqlite", case=hub_case, form=dfs)
    b_dk = one(budget, engine="duckdb", case=hub_case, form="outer LIMIT")

    cases, sp_forms = [], []
    for r in sp:
        if r["case"] not in cases:
            cases.append(r["case"])
        if r["form"] not in sp_forms:
            sp_forms.append(r["form"])
    sp_body = []
    for c in cases:
        for f in sp_forms:
            got = {r["engine"]: r for r in sp if r["case"] == c and r["form"] == f}
            if got:
                sp_body.append([c, f] + [timed_cell(got[e]) if e in got else "" for e in ENGINES])
    sp_table = table(["case", "form (ms)"] + [NICE[e] for e in ENGINES], sp_body)
    graph_info = []
    for c in cases:
        r = next(r for r in sp if r["case"] == c)
        graph_info.append([c, r["expected length"] if r["expected length"] is not None else "no path", r["cap"],
                           n(r["rows (node, depth) to the cap"]), n(r["nodes a breadth-first search visits"])])
    sp_info = table(["case", "length", "cap", "rows (node, depth) up to the cap", "nodes reachable"], graph_info)
    near = "social 10,000 x 10, 3 hops"
    pg_plain = one(sp, engine="postgres", case=near, form="parents, join written y.d = x.d + 1 (path)")
    pg_fixed = one(sp, engine="postgres", case=near, form="parents in one statement (path)")
    host = [r["ms"] for r in sp if r["form"] == "host search from both ends (path)" and r["ok"] and r["case"].startswith("social")]
    chain_key = one(sp, engine="duckdb", case="chain of 4,000", form="USING KEY (path)")
    chain_min = one(sp, engine="duckdb", case="chain of 4,000", form="minimum depth (length)")
    enum = {e: one(sp, engine=e, case="18 diamonds in a row", form="enumerate trails (path)") for e in ENGINES}
    all_sp = shortest["all shortest paths"][-1]

    def deepest(label, engine):
        return [r for r in ladder["rows"] if r["case"] == label and r["engine"] == engine and r["ok"]][-1]

    soc = "social 1,000 x 10, trails"
    soc7 = {e: deepest(soc, e) for e in ENGINES}
    assert {r["k"] for r in soc7.values()} == {7}

    agreement_tables = agreement(agree)
    random_graphs = sum(1 for g in agree["graphs"] if g["name"].startswith("random-"))

    text = f"""# Paths on three dialects, checked against a breadth-first search

Research note, 2026-11-30, for issue #37. It follows [dialects and paths](cypher-dialects-and-paths.md), which measured speed on one graph shape. This note asks whether the SQL returns the right rows, and where each form blows up. This file is written by `experiments/paths/render.py` from `experiments/paths/results/`; change the script, not the file.

Versions: SQLite {versions['sqlite']} (apsw), DuckDB {versions['duckdb']}, and PostgreSQL {versions['postgres']}. Row counts and work counters repeat exactly. **Times are indicative only**: one run each, on a laptop that was doing other work, with the scripts at the lowest priority.

## Short answer

1. The forms agree with the Python reference: {n(compared)} comparisons on {len(agree['graphs'])} small graphs ({random_graphs} of them random, with self loops and parallel relationships), {n(differ)} differences. The row counts of the recursion also matched in {n(check['compared'])} further cases.
2. The cheap "reach" form is **wrong for a lower bound of 2 or more** ({exp('reach, lower bound 2 or more')} answers differ). The [earlier note](cypher-dialects-and-paths.md) did not state this condition.
3. **A depth cap does not bound the work.** `*1..6` builds {at('grid 20 x 20', 'trail', 6)} trails on a grid and {at('social 1,000 x 10', 'trail', 6)} on a graph with 10 relationships per node. From a leaf of a hub of degree 1,000, `*1..4` already builds {at('hub of degree 1,000, from a leaf', 'trail', 4)}.
4. An outer `LIMIT` stops the recursion early in all three databases, so a row budget can be written in SQL.
5. Without a bound, a walk never ends on a cycle. Trails always end, but 12 relationships (complete graph of 4) already give {total('complete-4')} trails from one node, and 20 relationships (a hub of degree 10) give {total('hub-10')}.

## Method

- Reference: `oracle.py`, plain breadth-first searches in Python, with no SQL.
- Same graphs and indexes in every database (`graphs.py`, `engines.py`): chains, rings, complete graphs, diamonds, parallel relationships, grids, hubs, skewed "social" graphs, and tiny random multigraphs.
- Forms in `forms.py`: walk, trail (no relationship twice, Cypher's default), acyclic (no node twice), fixed join chains ("unroll"), reach (distinct end nodes), and shortest paths.
- Directions: `out` follows a relationship, `any` is an undirected pattern.
- DuckDB ran with 4 threads and 3 GB. PostgreSQL ran in a container limited to 4 CPUs and 4 GB, with `temp_file_limit` 4 GB. SQLite ran in memory.

## Agreement

{agreement_tables['correct']}

Forms used outside their range, to show that the condition is needed:

{agreement_tables['expected to differ']}

- **Reach and the lower bound.** On two nodes with one relationship each way, `*3..4` from node 0 has no trail (there are only two relationships), but the reach form walks around the ring and returns both nodes. A walk can always be shortened to a path when the lower bound is 0 or 1, and not when it is higher.
- **Undirected start node.** A walk may go out and come back over the same relationship. One extra statement (`closed_trail`: leave by each relationship of the start node and search back without it) fixed every case, bounded and unbounded.
- **Two patterns in one `MATCH`.** Cypher also forbids reuse between `()-[*1..2]->()` and the next `-[r]->`. The recursion must return its list of used relationships, and the outer query must exclude them. Leaving that out gave wrong counts in {exp('variable then fixed, not excluded')} cases. Two variable parts need a disjointness test (`list_has_any` on DuckDB, `&&` on PostgreSQL, two `json_each` calls over the text list on SQLite).

## What each database offers

{feature_table(features)}

- `CYCLE` and `SEARCH` exist on PostgreSQL only. `CYCLE` on the relationship id gives the same rows as the array guard; it did not do less work here.
- `USING KEY` exists on DuckDB only. SQLite alone accepts `ORDER BY` and `LIMIT` inside the recursive term, and two recursive terms.
- PostgreSQL {versions['postgres']} refused `CREATE PROPERTY GRAPH` and `GRAPH_TABLE`. The DuckPGQ extension was not tested.
- The one-statement "first arrival, `LIMIT 1`" form and the outer `LIMIT` rely on the databases producing rows lazily and level by level. That is how these versions behaved; SQL does not promise it.

## Where it blows up

Rows the recursion has to build, counted by the reference (lengths 1 to k, from one start node):

{row_table}

A walk and a trail are the same on a graph without cycles (grid, diamonds). On an undirected ring walks double with every step while trails grow by a constant. On a hub, acyclic paths stop after two steps (nothing new to visit) while trails keep growing.

With no bound at all: complete graph of 3, {total('complete-3')} trails; of 4, {total('complete-4')}; of 5, {total('complete-5')}; 16 diamonds, {total('diamonds-16')}; ring of 1,000, {total('ring-1000')}.

How far each database got when the bound was raised one step at a time (limit {int(ladder['limit_s'])} s; a statement predicted above {n(ladder['ceiling'])} rows was not started):

{ladder_table}

At bound 7 on the social graph ({n(soc7['sqlite']['rows'])} trails) the times were {ms(soc7['sqlite']['ms'])} ms on SQLite, {ms(soc7['duckdb']['ms'])} on DuckDB, and {ms(soc7['postgres']['ms'])} on PostgreSQL. Reach grows with nodes times depth, so it survives any bound here, but it keeps working long after the set of end nodes has stopped changing.

## Work per form

{n(10000)} nodes with 10 relationships each. Directed forms use bound 4, undirected ones bound 3. Counters are per database and cannot be compared across databases.

{work_table}

- **SQLite, undirected.** Joining a `UNION ALL` of both directions took {n(sq_union['vm steps'])} VM steps, against {n(sq_two['vm steps'])} with two recursive terms and {n(sq_or['vm steps'])} with `OR` in the join. Per row of the recursion the first and second cost {sq_union['vm steps'] / w('postgres', 'trail', union)['rows built by the recursion']:.0f} and {sq_two['vm steps'] / w('postgres', 'trail', union)['rows built by the recursion']:.0f} steps here, and {sq_union_small['vm steps'] / w('postgres', 'trail', union, 'social 1,000 x 10')['rows built by the recursion']:.0f} and {sq_two_small['vm steps'] / w('postgres', 'trail', union, 'social 1,000 x 10')['rows built by the recursion']:.0f} on a graph a tenth the size, so the first grows with the graph and the second does not. I infer that SQLite builds the union of all relationships once per statement.
- **DuckDB, undirected.** The reverse choice: `OR` in the join took {ms(dk_or['ms'])} ms against {ms(dk_union['ms'])} for `UNION ALL`.
- **DuckDB, any recursion.** It scanned {n(w('duckdb', 'trail')['rows scanned from tables'])} rows, the whole relationship table, for one start node.
- **SQLite guard.** A JSON array instead of the delimited text took {json_ratio:.1f} times the VM steps.

## Is there a longer path? The price of "reaching the cap is an error"

A silently shorter answer is avoided by asking whether any trail longer than the cap exists. Social graph with 1,000 nodes, where one always does:

{cap_table}

- PostgreSQL stops at the first deeper row: {n(c_pg_e['rows built by the recursion'])} rows against {n(c_pg['rows built by the recursion'])} for the query itself, so the check costs about as much as the query again.
- SQLite in its default order builds the whole next level: {c_sq_e['vm steps'] / c_sq['vm steps']:.1f} times the query's VM steps at cap 5. With `ORDER BY` depth descending inside the recursion it took {n(c_sq_d['vm steps'])} steps.
- DuckDB builds the next level: {c_dk_e['intermediate rows'] / c_dk['intermediate rows']:.1f} times the intermediate rows at cap 5.
- When no longer path exists, the check has to explore everything up to the cap in any database (not measured separately).

## A row budget

`LIMIT` of one row more than a budget of {n(budget[0]['budget'])}, over a recursion that would build far more:

{budget_table}

- All three stopped. The outer `LIMIT` only works while nothing between it and the recursion sorts or aggregates (see the probes above).
- SQLite was faster depth first ({ms(b_sq_d['ms'])} ms against {ms(b_sq['ms'])} on the hub), I infer because the default order keeps a long queue.
- DuckDB goes far past the budget: {n(b_dk['intermediate rows'])} intermediate rows on the hub for a budget of {n(b_dk['budget'])}. I infer it finishes the level it is on.
- How a statement reports that the budget was hit (so that it becomes an error) is not built or tested here.

## Shortest paths

{sp_info}

{sp_table}

- The search from both ends, driven by the host, agreed everywhere and took {ms(min(host))} to {ms(max(host))} ms on the social graph. It was not run on the chains.
- The "minimum depth" form always explores up to the cap. "First arrival" stops early when there is a path, and explores up to the cap when there is none (SQLite: {ms(one(sp, engine='sqlite', case=near, form='first arrival, LIMIT 1 (length)')['ms'])} ms for a 3 hop path, {ms(one(sp, engine='sqlite', case='social 10,000 x 10, no path', form='first arrival, LIMIT 1 (length)')['ms'])} for no path).
- Enumerating trails and keeping the shortest grows with the number of paths: {ms(enum['sqlite']['ms'])} ms on SQLite, {ms(enum['duckdb']['ms'])} on DuckDB, and {ms(enum['postgres']['ms'])} on PostgreSQL for 55 nodes (18 diamonds).
- **PostgreSQL join estimates.** Returning the path in one statement joins the recursion's output to itself. Written `y.d = x.d + 1` it took {ms(pg_plain['ms'])} ms on PostgreSQL for a 3 hop path; written `y.d - x.d = 1` it took {ms(pg_fixed['ms'])} ms. `EXPLAIN ANALYZE` of the first showed it joining the two copies to each other before the relationship table, a join of millions of rows, because it can only guess how large they are. Neither spelling wins everywhere: on the chain of 4,000 the second was slower ({ms(one(sp, engine='postgres', case='chain of 4,000', form='parents in one statement (path)')['ms'])} ms against {ms(one(sp, engine='postgres', case='chain of 4,000', form='parents, join written y.d = x.d + 1 (path)')['ms'])}).
- DuckDB `USING KEY` is good on short paths and slow on long ones: {ms(chain_key['ms'])} ms on a chain of 4,000, against {ms(chain_min['ms'])} for the plain recursion.
- `allShortestPaths` can be exponential in its result: {all_sp['diamonds']} diamonds ({all_sp['relationships']} relationships) have {n(all_sp['shortest paths from end to end'])} shortest paths. DuckDB can count them level by level with `USING KEY` (checked); listing them needs the same row budget as trails.

## What this means for version 0 (recommendations, nothing decided)

| open point | recommendation | why |
|---|---|---|
| cap on bounded paths | keep the proposed default of 6 as a compile-time rule, but do not treat it as a safety limit | item 3 above |
| row budget (new) | add one per statement, default 10 million rows of the recursion, settable, exceeding it is an error; keep the time limit as the backstop | the social graph at `*1..6` needs {at('social 1,000 x 10', 'trail', 6)} rows, so 1 million would refuse it; at bound 7 the three databases built {n(soc7['sqlite']['rows'])} in the times above |
| unbounded `*` | later, as proposed: a cap that raises; run the "longer path" check as its own statement, depth first on SQLite | the check costs up to a whole extra level |
| `count(DISTINCT end)` and existence | use reach only for a lower bound of 0 or 1; add the start-node check for undirected patterns; these need no cap even when unbounded (`UNION` on the node ends on any graph) | agreement tables |
| uniqueness | one trail guard per dialect that returns the used list, so other patterns of the same `MATCH` can exclude it | {exp('variable then fixed, not excluded')} wrong without |
| undirected step | two recursive terms on SQLite, `UNION ALL` on DuckDB; PostgreSQL either | work table |
| `shortestPath` | later, the host search from both ends; no trail enumeration | shortest path tables |

Not decided and not measured here: the budget's default on a server-sized machine, memory use on DuckDB and PostgreSQL, weighted paths, filters on relationships inside the path, and graphs larger than these.

## Run it

```
cd docs/research/experiments/paths
docker run -d --name paths-pg --cpus 4 --memory 4g --shm-size 1g -e POSTGRES_PASSWORD=hdb37 -p 127.0.0.1:55437:5432 postgres:19 -c shared_buffers=1GB -c work_mem=64MB -c temp_file_limit=4GB -c fsync=off
W=(--with 'apsw==3.54.1.0' --with 'duckdb==2.0.1' --with 'psycopg[binary]==3.3.9')
uv run "${{W[@]}}" python features.py results/features.json
uv run "${{W[@]}}" python agree.py results/agree.json
uv run "${{W[@]}}" python blowup.py results
uv run --no-project python render.py
docker rm -f -v paths-pg
```
"""
    if "--check" in sys.argv:
        assert NOTE.read_text() == text, "the note differs from the results"
        print("note matches the results")
        return
    NOTE.write_text(text)
    print("wrote", NOTE)


if __name__ == "__main__":
    main()
