"""Do the SQL forms return what a plain search in Python returns?

Every form runs on every graph, from several start nodes, in both directions, for several bounds.
The result counts, per database and form, how many answers were compared and how many differed.
Forms that are expected to differ (reach used outside its range, a missing uniqueness condition)
are listed under "expected to differ" with the same counts.

Run:  uv run --with "apsw==3.54.1.0" --with "duckdb==2.0.1" --with "psycopg[binary]==3.3.9" python agree.py results/agree.json
"""

import json
import sys
import time
from collections import Counter
from pathlib import Path

import forms
import graphs as G
import oracle
from engines import Stopped, open_engines

BOUNDS = [(0, 2), (1, 1), (1, 3), (2, 3), (1, 5), (3, 4), (2, 5)]


def graph_set():
    fixed = [G.ring(5), G.ring(2), G.chain(6), G.complete(4), G.diamonds(3), G.parallel(3, 3), G.grid(3), G.hub(4),
             G.social(30, 3)]
    return fixed + [G.random_multi(i) for i in range(40)]


def spread(n, k):
    """Up to k node ids spread over 0..n-1."""
    if n <= k:
        return list(range(n))
    return sorted({round(i * (n - 1) / (k - 1)) for i in range(k)})


class Tally:
    def __init__(self):
        self.rows = {}

    def add(self, group, engine, form, same, example):
        key = (group, engine, form)
        row = self.rows.setdefault(key, {"group": group, "engine": engine, "form": form, "compared": 0, "differ": 0, "examples": []})
        row["compared"] += 1
        if not same:
            row["differ"] += 1
            if len(row["examples"]) < 2:
                row["examples"].append(example)

    def out(self):
        return [self.rows[k] for k in sorted(self.rows)]


def as_counter(rows):
    out = Counter()
    for node, d, c in rows:
        out[(node, d)] += int(c)
    return out


def check(tally, engine, group, form, expected, run, example):
    try:
        got = run()
    except Stopped as stop:
        got = f"stopped: {stop}"
    same = got == expected
    if not same:
        example = {**example, "expected": str(expected)[:200], "got": str(got)[:200]}
    tally.add(group, engine.name, form, same, example)
    return got


def check_bounded(tally, engine, graph):
    name = engine.name
    for start in spread(graph.n, 4):
        for direction in ("out", "any"):
            for lo, hi in BOUNDS:
                where = {"graph": graph.name, "start": start, "direction": direction, "bounds": [lo, hi]}
                truth = {s: oracle.paths(graph, start, lo, hi, s, direction) for s in ("walk", "trail", "acyclic")}
                for semantics in ("walk", "trail", "acyclic"):
                    check(tally, engine, "correct", semantics, truth[semantics],
                          lambda: as_counter(engine.run(*forms.grouped(name, semantics, start, lo, hi, direction))), where)
                check(tally, engine, "correct", "unroll (trail)", truth["trail"],
                      lambda: as_counter(engine.run(*forms.unroll(start, lo, hi, direction))), where)
                if name == "postgres":
                    check(tally, engine, "correct", "CYCLE clause (trail)", truth["trail"],
                          lambda: as_counter(engine.run(*forms.trail_cycle_clause(start, lo, hi, direction))), where)
                if name == "sqlite":
                    check(tally, engine, "correct", "JSON guard (trail)", truth["trail"],
                          lambda: as_counter(engine.run(*forms.trail_json(start, lo, hi, direction))), where)
                if direction == "any":
                    check(tally, engine, "correct", "undirected, OR in the join (trail)", truth["trail"],
                          lambda: as_counter(engine.run(*forms.with_groups(forms.or_join(name, start, hi), lo))), where)
                    if name == "sqlite":
                        check(tally, engine, "correct", "undirected, two recursive terms (trail)", truth["trail"],
                              lambda: as_counter(engine.run(*forms.with_groups(forms.two_terms(start, hi), lo))), where)

                # reach as a stand-in for "distinct end nodes of the trails"
                ends = {node for node, _d in truth["trail"]}
                got = None
                try:
                    got = {r[0] for r in engine.run(*forms.reach_depth(start, lo, hi, direction))}
                except Stopped as stop:
                    got = f"stopped: {stop}"
                if lo <= 1 and (direction == "out" or lo == 0):
                    group, form = "correct", "reach, lower bound 0 or 1"
                elif lo <= 1:
                    group, form = "expected to differ", "reach, undirected, lower bound 1"
                else:
                    group, form = "expected to differ", "reach, lower bound 2 or more"
                tally.add(group, name, form, got == ends, {**where, "expected": sorted(ends), "got": str(sorted(got))})
                if direction == "any" and lo == 1 and isinstance(got, set):
                    closed = bool(engine.run(*forms.closed_trail(start, hi)))
                    check(tally, engine, "correct", "reach, undirected, plus the closed-trail check", ends,
                          lambda: (got - {start}) | ({start} if closed else set()), where)


def check_patterns(tally, engine, graph):
    """Two relationship patterns in one MATCH share the uniqueness rule."""
    name = engine.name
    hi = 2
    for start in spread(graph.n, 4):
        where = {"graph": graph.name, "start": start}
        expected = oracle.paths(graph, start, 2, hi + 1, "trail")
        check(tally, engine, "correct", "variable then fixed, excluded", expected,
              lambda: as_counter(engine.run(*forms.var_then_fixed(name, start, hi))), where)
        check(tally, engine, "expected to differ", "variable then fixed, not excluded", expected,
              lambda: as_counter(engine.run(*forms.var_then_fixed(name, start, hi, exclude=False))), where)
        split = Counter()
        for (node, length), c in oracle.paths(graph, start, 2, 2 * hi, "trail").items():
            ways = sum(1 for k in range(1, hi + 1) if 1 <= length - k <= hi)
            split[(node, length)] += c * ways
        check(tally, engine, "correct", "two variable parts, disjoint", split,
              lambda: as_counter(engine.run(*forms.two_var(name, start, hi))), where)


def check_unbounded(tally, engine, graph, skipped):
    name = engine.name
    for start in spread(graph.n, 4):
        for direction in ("out", "any"):
            try:
                truth = oracle.paths(graph, start, 1, graph.m, "trail", direction, budget=150_000)
            except oracle.TooMany:
                skipped.add((graph.name, start, direction))
                continue
            ends = {node for node, _d in truth}
            where = {"graph": graph.name, "start": start, "direction": direction}
            got = {r[0] for r in engine.run(*forms.reach_unbounded(start, direction))}
            if direction == "out":
                tally.add("correct", name, "unbounded reach", got == ends, {**where, "expected": sorted(ends), "got": sorted(got)})
            else:
                tally.add("expected to differ", name, "unbounded reach, undirected", got == ends,
                          {**where, "expected": sorted(ends), "got": sorted(got)})
                closed = bool(engine.run(*forms.closed_trail(start, graph.m)))
                fixed = (got - {start}) | ({start} if closed else set())
                tally.add("correct", name, "unbounded reach, undirected, plus the closed-trail check", fixed == ends,
                          {**where, "expected": sorted(ends), "got": sorted(fixed)})


def check_shortest(tally, engine, graph):
    name = engine.name
    for direction in ("out", "any"):
        for start in spread(graph.n, 3):
            dist = oracle.distances(graph, start, direction)
            counts = oracle.shortest_counts(graph, start, direction)
            for cap in (2, graph.n + 1):
                where = {"graph": graph.name, "start": start, "direction": direction, "cap": cap}
                if name == "duckdb":
                    expected = {node: (d, counts[node]) for node, d in dist.items() if d <= cap}
                    check(tally, engine, "correct", "all shortest paths counted (USING KEY)", expected,
                          lambda: {n_: (d, int(c)) for n_, d, c in engine.run(*forms.all_shortest_count_usingkey(start, cap, direction))},
                          where)
                for end in spread(graph.n, 6):
                    length = dist.get(end)
                    length = length if length is not None and length <= cap else None
                    pair = {**where, "end": end}

                    def only_length(statement):
                        rows = engine.run(*statement)
                        return rows[0][0] if rows else None

                    def with_path(rows):
                        if not rows:
                            return None
                        found, used = rows[0][0], rows[0][1]
                        ids = [int(x) for x in used.split(",") if x] if isinstance(used, str) else list(used)
                        if len(ids) != found or not oracle.is_path(graph, start, end, ids, direction):
                            return f"not a path: {ids}"
                        return found

                    check(tally, engine, "correct", "shortest: minimum depth (length)", length,
                          lambda: only_length(forms.shortest_min(start, end, cap, direction)), pair)
                    check(tally, engine, "correct", "shortest: first arrival, LIMIT 1 (length)", length,
                          lambda: only_length(forms.shortest_limit(start, end, cap, direction)), pair)
                    # Enumerating every trail is only affordable to depth 6; longer answers are not compared.
                    if graph.m <= 30 and (length is None or length <= 6):
                        check(tally, engine, "correct", "shortest: enumerate trails (path)", length,
                              lambda: with_path(engine.run(*forms.shortest_path_all_prefixes(name, start, end, min(cap, 6), direction))),
                              pair)
                    check(tally, engine, "correct", "shortest: parents in one statement (path)", length,
                          lambda: with_path(engine.run(*forms.shortest_path_parents(name, start, end, cap, direction))), pair)
                    if name == "duckdb":
                        check(tally, engine, "correct", "shortest: USING KEY (path)", length,
                              lambda: with_path(engine.run(*forms.shortest_path_usingkey(start, end, cap, direction))), pair)
                    if cap > 2 or end in spread(graph.n, 3):
                        check(tally, engine, "correct", "shortest: host search from both ends (path)", length,
                              lambda: with_path([r] if (r := forms.bidirectional(engine, start, end, cap, direction)) else []), pair)


def main():
    out = Path(sys.argv[1])
    only = sys.argv[2].split(",") if len(sys.argv) > 2 else ["sqlite", "duckdb", "postgres"]
    limit = int(sys.argv[3]) if len(sys.argv) > 3 else None
    gs = graph_set()[:limit]
    tally = Tally()
    versions, skipped, seconds = {}, set(), {}
    for engine in open_engines(only):
        versions[engine.name] = engine.version
        began = time.perf_counter()
        for graph in gs:
            engine.load(graph)
            check_bounded(tally, engine, graph)
            check_patterns(tally, engine, graph)
            if graph.m <= 14:
                check_unbounded(tally, engine, graph, skipped)
            check_shortest(tally, engine, graph)
        seconds[engine.name] = round(time.perf_counter() - began)
        print(engine.name, engine.version, "done in", seconds[engine.name], "s", flush=True)
        result = {"versions": versions, "graphs": [{"name": g.name, "nodes": g.n, "relationships": g.m} for g in gs],
                  "bounds": BOUNDS, "unbounded cases skipped (too many trails for the reference)": len(skipped), "tally": tally.out()}
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(result, indent=1) + "\n")
    for row in tally.out():
        print(f"{row['group']:19} {row['engine']:8} {row['form']:55} compared {row['compared']:6} differ {row['differ']:6}")
    bad = sum(r["differ"] for r in tally.out() if r["group"] == "correct")
    print("differences in forms that should be correct:", bad)


if __name__ == "__main__":
    main()
