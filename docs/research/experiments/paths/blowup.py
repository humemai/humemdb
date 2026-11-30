"""Where each form blows up: rows a statement must build, work counters, and what stops it.

Sections (choose with a comma separated third argument):
  rows      rows per semantics and depth bound, from the Python reference alone
  ladder    raise the depth bound per database until a statement passes the time limit
  check     rows built by SQL equal the rows predicted by Python
  work      work counters for one query shape per form (does not depend on load)
  cap       the cost of finding out that a path longer than the cap exists
  budget    stopping after a fixed number of rows with LIMIT
  shortest  shortest path forms on larger and adversarial graphs

Row counts and work counters repeat exactly. Times come from a shared laptop and are indicative.

Run:  uv run --with "apsw==3.54.1.0" --with "duckdb==2.0.1" --with "psycopg[binary]==3.3.9" python blowup.py results [sections]
"""

import json
import sys
from pathlib import Path

import forms
import graphs as G
import oracle
from engines import Stopped, open_engines

LIMIT_S = 10.0
RUN_CEILING = 60_000_000  # a statement predicted to build more rows than this is not started


def save(out, name, data):
    (out / f"{name}.json").write_text(json.dumps(data, indent=1) + "\n")
    print("wrote", name, flush=True)


def attempt(engine, statement, limit_s=LIMIT_S):
    try:
        rows, ms = engine.timed(*statement, limit_s=limit_s)
        return {"ok": True, "ms": round(ms, 2)}, rows
    except Stopped as stop:
        return {"ok": False, "stopped": stop.reason, "detail": stop.detail}, None


# ---------------------------------------------------------------------------------------------
# name, graph, start, direction, what it shows
CASES = [
    ("ring, one direction", G.ring(1000), 0, "out"),
    ("ring, either direction", G.ring(1000), 0, "any"),
    ("complete graph of 5", G.complete(5), 0, "out"),
    ("complete graph of 10", G.complete(10), 0, "out"),
    ("grid 20 x 20", G.grid(20), 0, "out"),
    ("16 diamonds in a row", G.diamonds(16), 0, "out"),
    ("hub of degree 10, from a leaf", G.hub(10), 1, "out"),
    ("hub of degree 100, from a leaf", G.hub(100), 1, "out"),
    ("hub of degree 1,000, from a leaf", G.hub(1000), 1, "out"),
    ("social 1,000 x 10", G.social(1000, 10), 0, "out"),
    ("social 1,000 x 10, either direction", G.social(1000, 10), 0, "any"),
]


def section_rows(out):
    data = {"depths": list(range(1, 11)), "cases": []}
    for label, g, start, direction in CASES:
        case = {"case": label, "graph": g.name, "nodes": g.n, "relationships": g.m, "start": start, "direction": direction}
        for semantics in ("walk", "trail", "acyclic"):
            per = oracle.rows_per_depth(g, start, 10, semantics, direction, budget=3_000_000)
            # cumulative rows of paths of length 1..k; None where the reference gave up
            case[semantics] = [sum(per[1:k + 1]) if k < len(per) else None for k in range(1, 11)]
        reach = oracle.reach_depth_rows(g, start, 10, direction)
        case["reach (node, depth)"] = [sum(reach[1:k + 1]) for k in range(1, 11)]
        case["nodes reachable"] = len(oracle.distances(g, start, direction))
        data["cases"].append(case)
        print(label, flush=True)
    totals = []
    for g in (G.ring(1000), G.complete(3), G.complete(4), G.complete(5), G.diamonds(16), G.hub(10)):
        try:
            total, longest = oracle.count_trails(g, 0, "out", budget=20_000_000)
            totals.append({"graph": g.name, "relationships": g.m, "trails from node 0": total, "longest": longest})
        except oracle.TooMany:
            totals.append({"graph": g.name, "relationships": g.m, "trails from node 0": "more than 20,000,000", "longest": None})
        print(totals[-1], flush=True)
    data["all trails, no depth bound"] = totals
    save(out, "rows", data)


def predicted(g, start, semantics, direction, k):
    if semantics == "walk":
        return sum(oracle.rows_per_depth(g, start, k, "walk", direction))
    if semantics == "reach":
        return sum(oracle.reach_depth_rows(g, start, k, direction))
    per = oracle.rows_per_depth(g, start, k, semantics, direction, budget=3_000_000)
    return sum(per) if len(per) == k + 1 or per[-1] == 0 else None


def reach_count(start, k, direction):
    sql, params = forms.reach_depth(start, 0, k, direction)
    return sql.replace("SELECT DISTINCT node FROM p WHERE d >= 0", "SELECT count(*) FROM p"), params


def section_check(out):
    """count(*) of the recursive table against the Python prediction."""
    rows = []
    for engine in open_engines():
        for label, g, start, direction in CASES:
            engine.load(g)
            for semantics in ("walk", "trail", "acyclic", "reach"):
                for k in (2, 4, 6):
                    want = predicted(g, start, semantics, direction, k)
                    if want is None or want > 2_000_000:
                        continue
                    statement = (reach_count(start, k, direction) if semantics == "reach"
                                 else forms.counted(engine.name, semantics, start, k, direction))
                    res, got = attempt(engine, statement, 30.0)
                    rows.append({"engine": engine.name, "case": label, "semantics": semantics, "k": k, "predicted": want,
                                 "sql": int(got[0][0]) if got else None, **res})
        print(engine.name, sum(1 for r in rows if r["engine"] == engine.name), "checked", flush=True)
    bad = [r for r in rows if r["sql"] != r["predicted"]]
    print("row count differences:", len(bad), bad[:3])
    save(out, "check", {"compared": len(rows), "differ": len(bad), "rows": rows})


LADDERS = [
    # label, graph, start, direction, form, depth bounds
    ("social 1,000 x 10, trails", G.social(1000, 10), 0, "out", "trail", range(1, 11)),
    ("social 1,000 x 10, either direction, trails", G.social(1000, 10), 0, "any", "trail", range(1, 9)),
    ("hub of degree 1,000, trails", G.hub(1000), 1, "out", "trail", range(1, 9)),
    ("complete graph of 10, trails", G.complete(10), 0, "out", "trail", range(1, 11)),
    ("complete graph of 10, acyclic", G.complete(10), 0, "out", "acyclic", range(1, 11)),
    ("social 1,000 x 10, reach", G.social(1000, 10), 0, "out", "reach", (2, 4, 6, 10, 20, 50, 100, 200, 500, 1000, 2000)),
]


def section_ladder(out):
    rows = []
    for engine in open_engines():
        for label, g, start, direction, form, depths in LADDERS:
            engine.load(g)
            for k in depths:
                want = predicted(g, start, "reach" if form == "reach" else "walk", direction, k)
                if form != "reach":
                    exact = predicted(g, start, form, direction, k)
                    want_row = exact
                    # walks are an upper bound for trails and acyclic paths
                    too_big = (exact if exact is not None else want) > RUN_CEILING
                else:
                    want_row, too_big = want, want > RUN_CEILING
                row = {"engine": engine.name, "case": label, "k": k, "rows": want_row, "walks (upper bound)": want if form != "reach" else None}
                if too_big:
                    rows.append({**row, "ok": False, "stopped": "not run", "detail": "predicted rows above the ceiling"})
                    break
                statement = reach_count(start, k, direction) if form == "reach" else forms.counted(engine.name, form, start, k, direction)
                res, got = attempt(engine, statement)
                if got:
                    row["rows"] = int(got[0][0])
                rows.append({**row, **res})
                print(json.dumps(rows[-1]), flush=True)
                save(out, "ladder", {"limit_s": LIMIT_S, "rows": rows})
                if not res["ok"]:
                    break
    save(out, "ladder", {"limit_s": LIMIT_S, "ceiling": RUN_CEILING, "rows": rows})


# --- work counters -----------------------------------------------------------------------------

def pg_work(engine, statement):
    sql, params = statement
    plan = engine.run("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)[0][0][0]
    totals = {"rows built by the recursion": 0, "rows thrown away by filters": 0, "buffer pages touched": 0}
    root = plan["Plan"]
    totals["buffer pages touched"] = root.get("Shared Hit Blocks", 0) + root.get("Shared Read Blocks", 0)

    def walk(node):
        loops = node.get("Actual Loops", 1)
        if node["Node Type"] == "Recursive Union":
            totals["rows built by the recursion"] += round(node["Actual Rows"] * loops)
        for key in ("Rows Removed by Filter", "Rows Removed by Join Filter"):
            totals["rows thrown away by filters"] += round(node.get(key, 0) * loops)
        for child in node.get("Plans", []):
            walk(child)

    walk(root)
    return totals


def duck_work(engine, statement):
    sql, params = statement
    text = engine.run("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, params)[0][1]
    query = json.loads(text)["query"]
    return {"rows scanned from tables": query["total_rows_scanned"], "intermediate rows": query["total_intermediate_rows"]}


def work_row(engine, statement):
    res, _ = attempt(engine, statement, 60.0)
    if not res["ok"]:
        return res
    if engine.name == "sqlite":
        _rows, steps = engine.vm_steps(*statement, limit_s=120.0)
        return {**res, "vm steps": steps}
    try:
        return {**res, **(pg_work if engine.name == "postgres" else duck_work)(engine, statement)}
    except Stopped as stop:
        return {**res, "work": f"{stop.reason}: {stop.detail}"}


def section_work(out):
    rows = []
    shapes = [("social 1,000 x 10", G.social(1000, 10), 0, 4), ("social 10,000 x 10", G.social(10000, 10), 0, 4)]
    for engine in open_engines():
        name = engine.name
        for label, g, start, k in shapes:
            engine.load(g)
            todo = [("walk", "out", forms.counted(name, "walk", start, k)),
                    ("trail", "out", forms.counted(name, "trail", start, k)),
                    ("acyclic", "out", forms.counted(name, "acyclic", start, k)),
                    ("unroll (trail)", "out", forms.unroll(start, 1, k)),
                    ("reach", "out", reach_count(start, k, "out")),
                    ("trail", "any: UNION ALL of both directions", forms.counted(name, "trail", start, 3, "any")),
                    ("trail", "any: OR in the join", forms.with_count(forms.or_join(name, start, 3))),
                    ("unroll (trail)", "any: UNION ALL of both directions", forms.unroll(start, 1, 3, "any"))]
            if name == "sqlite":
                todo.append(("trail, JSON guard", "out", forms.trail_json(start, 1, k)))
                todo.append(("trail", "any: two recursive terms", forms.with_count(forms.two_terms(start, 3))))
                sql, params = forms.counted(name, "trail", start, k)
                todo.append(("trail, join order forced with CROSS JOIN", "out", (sql.replace("FROM p JOIN", "FROM p CROSS JOIN"), params)))
            if name == "postgres":
                todo.append(("trail, CYCLE clause", "out", forms.trail_cycle_clause(start, 1, k)))
            for form, direction, statement in todo:
                row = {"engine": name, "graph": label, "k": 3 if direction.startswith("any") else k, "form": form,
                       "direction": direction, **work_row(engine, statement)}
                rows.append(row)
                print(json.dumps(row), flush=True)
            save(out, "work", {"rows": rows})


def section_cap(out):
    """Is there a trail longer than the cap? One statement that stops at the first one."""
    rows = []
    g = G.social(1000, 10)
    for engine in open_engines():
        engine.load(g)
        for cap in (3, 4, 5):
            sql, params = forms.recursive(engine.name, "trail", 0, cap + 1)
            variants = [("count to the cap", (forms.counted(engine.name, "trail", 0, cap))),
                        ("exists beyond the cap", (sql + f"SELECT 1 FROM p WHERE d > {cap} LIMIT 1", params))]
            if engine.name == "sqlite":
                dfs = sql.rstrip()[:-1] + " ORDER BY 2 DESC) "
                variants.append(("exists beyond the cap, depth first", (dfs + f"SELECT 1 FROM p WHERE d > {cap} LIMIT 1", params)))
            for form, statement in variants:
                row = {"engine": engine.name, "cap": cap, "form": form, **work_row(engine, statement)}
                rows.append(row)
                print(json.dumps(row), flush=True)
    save(out, "cap", {"graph": g.name, "rows": rows})


def section_budget(out):
    """Stop after BUDGET rows with LIMIT, on graphs where the next level is far larger than the budget."""
    import apsw

    budget = 100_000
    rows = []
    cases = [("complete graph of 12, trails, bound 8", G.complete(12), 0, 8),
             ("hub of degree 2,000, trails, bound 6", G.hub(2000), 1, 6)]
    for engine in open_engines():
        for label, g, start, hi in cases:
            engine.load(g)
            sql, params = forms.recursive(engine.name, "trail", start, hi)
            outer = f"SELECT count(*), max(d) FROM (SELECT d FROM p LIMIT {budget + 1}) q"
            variants = [("outer LIMIT", sql + outer)]
            if engine.name == "sqlite":
                variants.append(("outer LIMIT, depth first (ORDER BY d DESC in the recursion)",
                                 sql.rstrip()[:-1] + " ORDER BY 2 DESC) " + outer))
                variants.append(("LIMIT inside the recursion",
                                 sql.rstrip()[:-1] + f" LIMIT {budget + 1}) SELECT count(*), max(d) FROM p"))
            for form, text in variants:
                if engine.name == "sqlite":
                    apsw.memory_high_water(True)
                    before = apsw.memory_used()
                res, got = attempt(engine, (text, params), 30.0)
                row = {"engine": engine.name, "case": label, "form": form, "budget": budget, **res}
                if got:
                    row["rows returned"], row["deepest"] = int(got[0][0]), int(got[0][1])
                if engine.name == "sqlite":
                    row["extra memory, MiB"] = round((apsw.memory_high_water() - before) / 2**20, 1)
                if engine.name == "duckdb" and got:
                    row.update(duck_work(engine, (text, params)))
                rows.append(row)
                print(json.dumps(row), flush=True)
    save(out, "budget", {"rows": rows})


def section_shortest(out):
    rows = []
    social = G.social(10000, 10)
    dist = oracle.distances(social, 0)
    far = max(dist, key=lambda n: (dist[n], -n))
    unreachable = sorted(set(range(social.n)) - set(dist))
    near = min(n for n in dist if dist[n] == 3)
    chain_a, chain_b = G.chain(2000), G.chain(4000)
    cases = [("social 10,000 x 10, 3 hops", social, 0, near, 15),
             (f"social 10,000 x 10, {dist[far]} hops (farthest)", social, 0, far, 15)]
    if unreachable:
        cases.append(("social 10,000 x 10, no path", social, 0, unreachable[0], 15))
    cases += [("16 diamonds in a row", G.diamonds(16), 0, G.diamonds(16).n - 1, 32),
              ("18 diamonds in a row", G.diamonds(18), 0, G.diamonds(18).n - 1, 36),
              ("chain of 2,000", chain_a, 0, chain_a.n - 1, 2000),
              ("chain of 4,000", chain_b, 0, chain_b.n - 1, 4000)]
    for engine in open_engines():
        name = engine.name
        loaded = None
        for label, g, start, end, cap in cases:
            if loaded != g.name:
                engine.load(g)
                loaded = g.name
            want = oracle.distances(g, start).get(end)
            info = {"engine": name, "case": label, "cap": cap, "expected length": want,
                    "rows (node, depth) to the cap": sum(oracle.reach_depth_rows(g, start, cap)),
                    "nodes a breadth-first search visits": len(oracle.distances(g, start))}
            todo = [("minimum depth (length)", forms.shortest_min(start, end, cap)),
                    ("first arrival, LIMIT 1 (length)", forms.shortest_limit(start, end, cap)),
                    ("parents in one statement (path)", forms.shortest_path_parents(name, start, end, cap)),
                    ("parents, join written y.d = x.d + 1 (path)",
                     forms.shortest_path_parents(name, start, end, cap, plain_join=True))]
            if name == "duckdb":
                todo.append(("USING KEY (path)", forms.shortest_path_usingkey(start, end, cap)))
            if "diamonds" in label:
                todo.append(("enumerate trails (path)", forms.shortest_path_all_prefixes(name, start, end, cap)))
            for form, statement in todo:
                res, got = attempt(engine, statement, 20.0)
                found = None
                if got:
                    found = got[0][0]
                row = {**info, "form": form, **res, "found": found, "agrees": res["ok"] and found == want}
                if name == "sqlite" and res["ok"]:
                    row["vm steps"] = engine.vm_steps(*statement, limit_s=60.0)[1]
                rows.append(row)
                print(json.dumps(row), flush=True)
            try:
                import time

                began = time.perf_counter()
                if "chain" in label:
                    raise Stopped("not run", "thousands of round trips on a chain")
                got = forms.bidirectional(engine, start, end, cap)
                res = {"ok": True, "ms": round((time.perf_counter() - began) * 1000, 2)}
                found = got[0] if got else None
            except Stopped as stop:
                res, found = {"ok": False, "stopped": stop.reason, "detail": stop.detail}, None
            rows.append({**info, "form": "host search from both ends (path)", **res, "found": found, "agrees": res["ok"] and found == want})
            print(json.dumps(rows[-1]), flush=True)
            save(out, "shortest", {"rows": rows})
    # all shortest paths: how many there are, and what listing them costs
    counts = []
    for k in (8, 12, 16, 20):
        g = G.diamonds(k)
        counts.append({"diamonds": k, "relationships": g.m, "shortest paths from end to end": oracle.shortest_counts(g, 0)[g.n - 1]})
    save(out, "shortest", {"rows": rows, "all shortest paths": counts})


SECTIONS = {"rows": section_rows, "check": section_check, "ladder": section_ladder, "work": section_work,
            "cap": section_cap, "budget": section_budget, "shortest": section_shortest}


def main():
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    chosen = sys.argv[2].split(",") if len(sys.argv) > 2 else list(SECTIONS)
    versions = {e.name: e.version for e in open_engines()}
    save(out, "versions", versions)
    for name in chosen:
        print("== section", name, flush=True)
        SECTIONS[name](out)


if __name__ == "__main__":
    main()
