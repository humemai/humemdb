"""Score routing approaches against the oracle (oracle.json from oracle.py; copy.json and attach.json if present).

The oracle label of a statement is the engine with the lower median. Each approach picks an engine per statement;
it is scored by agreement with the oracle, the time lost on wrong picks (chosen median minus best median), and its own
decision time. No paid API is called: the LLM row uses published latency, passed in on the command line.

Run: uv run --no-project python route_eval.py RESULTS_DIR [LLM_LATENCY_MS ...]
"""

import json
import os
import re
import sys
import time

AGG = re.compile(r"\b(count|sum|avg|min|max)\s*\(", re.I)


def shape(sql):
    """The statement-shape features of the March 2026 classifier (sqlglot counts there; regular expressions here)."""
    s = sql.upper()
    froms = len(re.findall(r"\bFROM\b", s))
    commas_in_from = sum(len(re.findall(r",", m)) for m in re.findall(r"\bFROM\b(.*?)(?:\bWHERE\b|\bGROUP\b|\)|$)", s))
    return {
        "aggregate": len(AGG.findall(sql)), "group_by": "GROUP BY" in s, "window": " OVER (" in s,
        "exists": "EXISTS" in s, "distinct": "DISTINCT" in s, "cte": s.startswith("WITH"),
        "recursive": "WITH RECURSIVE" in s, "joins": len(re.findall(r"\bJOIN\b", s)) + commas_in_from,
        "order_or_limit": "ORDER BY" in s or "LIMIT" in s, "froms": froms,
    }


def march_2026(f):
    """The owner's March 2026 rule (_has_broad_sql_analytical_shape in legacy e14358f:src/humemdb/db.py), default
    thresholds (all zero): a read with a broad analytical shape goes to DuckDB."""
    if f["window"] or f["exists"]:
        return True
    if f["aggregate"] and (f["group_by"] or f["distinct"] or f["joins"] or f["cte"] or f["order_or_limit"]):
        return True
    if f["distinct"] and f["joins"]:
        return True
    if f["cte"] and (f["joins"] or f["distinct"] or f["order_or_limit"]):
        return True
    return f["joins"] > 1 and (f["distinct"] or f["order_or_limit"])


def anchored(plan):
    """The first access to a stored table in SQLite's plan goes through an index (SEARCH), so an index bounds it."""
    for line in plan:
        m = re.match(r"(SCAN|SEARCH) (\w+)", line)
        if not m or m.group(2) in ("r", "CONSTANT") or line.startswith("SCAN CONSTANT"):
            continue
        return m.group(1) == "SEARCH"
    return False


def shape_plan(st):
    """Shape plus plan: unbounded recursion goes to DuckDB; an index-anchored read stays in SQLite; then any
    aggregate, grouping, window or DISTINCT goes to DuckDB."""
    f = shape(st["sql"])
    if f["recursive"] and not re.search(r"\.d\s*<", st["sql"]):
        return True
    if anchored(st["plan"]):
        return False
    return bool(f["aggregate"] or f["group_by"] or f["window"] or f["distinct"])


def decision_us(fn, st, n=2000):
    t = time.perf_counter()
    for _ in range(n):
        fn(st)
    return (time.perf_counter() - t) / n * 1e6


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def fmt(ms):
    return f"{ms:.3f}" if ms < 1 else (f"{ms:.1f}" if ms < 100 else f"{ms:.0f}")


def main(res, llm_ms):
    o = json.load(open(os.path.join(res, "oracle.json")))
    att = json.load(open(os.path.join(res, "attach.json"))) if os.path.exists(os.path.join(res, "attach.json")) else None
    cp = json.load(open(os.path.join(res, "copy.json"))) if os.path.exists(os.path.join(res, "copy.json")) else None
    sts = o["statements"]
    lines = [f"Results: {res}. Versions: {o['versions']}. DuckDB threads: {o['threads']}.", ""]

    # 1. The oracle.
    rows = []
    for st in sts:
        a, b = st["sqlite"]["median_ms"], st["duckdb"]["median_ms"]
        st["best"] = "duckdb" if b < a else "sqlite"
        st["ratio"] = max(a, b) / max(min(a, b), 1e-6)
        r = [st["id"], st["family"], fmt(a), fmt(b), st["best"], f"{st['ratio']:.1f}x", "yes" if st["same_answer"] else "**no**"]
        if att:
            r += [fmt(att["attach"][st["id"]]["median_ms"]), fmt(att["parquet"][st["id"]]["median_ms"])]
        rows.append(r)
    head = ["statement", "family", "SQLite ms", "DuckDB copy ms", "faster", "by", "same answer"]
    if att:
        head += ["attached ms", "Parquet ms"]
    lines += ["## Oracle (medians)", "", table(head, rows), ""]

    rows = [[st["id"], st["sqlite"]["peak_rss_delta_mib"], st["duckdb"]["peak_rss_delta_mib"],
             st["sqlite"]["rchar_mib_per_run"], st["duckdb"]["rchar_mib_per_run"],
             st["sqlite"]["sqlite_heap_high_water_mib"], st["scan_rows"], st["loop_rows"]] for st in sts]
    lines += ["## Memory, reads and plan estimates per run", "",
              table(["statement", "SQLite peak RSS +MiB", "DuckDB peak RSS +MiB", "SQLite read MiB",
                     "DuckDB read MiB", "SQLite heap high water MiB", "plan scan rows", "plan loop rows"], rows), ""]

    # 2. The approaches.
    for st in sts:
        st["f"] = shape(st["sql"])
    approaches = {
        "a. hard rules only (every other read to SQLite)": (lambda st: False, None),
        "always DuckDB": (lambda st: True, None),
        "b1. statement shape, March 2026 rule": (lambda st: march_2026(shape(st["sql"])), None),
        "b2. shape plus plan anchor": (shape_plan, None),
        "c. plan estimate, loop rows >= 100,000": (lambda st: st["loop_rows"] >= 100_000, "plan"),
        "f. caller hint (reports marked analytics)": (lambda st: st["caller_hint"] == "analytics", None),
    }
    best_total = sum(min(st["sqlite"]["median_ms"], st["duckdb"]["median_ms"]) for st in sts)
    score_rows = []

    def score(name, pick, dec_ms):
        agree, lost, worst, total = 0, 0.0, (0.0, ""), 0.0
        for st in sts:
            choice = "duckdb" if pick(st) else "sqlite"
            t = st[choice]["median_ms"]
            total += t
            agree += choice == st["best"]
            loss = t - min(st["sqlite"]["median_ms"], st["duckdb"]["median_ms"])
            lost += loss
            if loss > worst[0]:
                worst = (loss, st["id"])
        score_rows.append([name, f"{agree}/{len(sts)}", fmt(lost), f"{fmt(worst[0])} ({worst[1]})" if worst[1] else "0",
                           dec_ms, fmt(total)])

    for name, (pick, kind) in approaches.items():
        if kind == "plan":
            dec = "%.3f ms median (EXPLAIN QUERY PLAN + estimate)" % sorted(st["plan_ms"] for st in sts)[len(sts) // 2]
        elif name.startswith("b1"):
            dec = "%.0f us (Python regular expressions)" % max(decision_us(lambda s: pick(s), st) for st in sts)
        elif name.startswith("b2"):
            dec = "%.0f us + the plan (see c)" % max(decision_us(lambda s: pick(s), st) for st in sts)
        else:
            dec = "0"
        score(name, pick, dec)

    # c, swept: the best threshold in hindsight (optimistic: tuned on the same statements).
    sweep = []
    for th in (1_000, 10_000, 100_000, 1_000_000, 10_000_000):
        agree = sum(("duckdb" if st["loop_rows"] >= th else "sqlite") == st["best"] for st in sts)
        sweep.append([f"{th:,}", f"{agree}/{len(sts)}"])

    # d. feedback: per statement fingerprint, K executions; first on SQLite (or on b2's pick), the other engine once,
    # then the faster one. Time lost is summed over the K executions; agreement is the pick at the last execution.
    def feedback(st, k, seed, explore_ms, bounded):
        t = {e: st[e]["median_ms"] for e in ("sqlite", "duckdb")}
        best = min(t.values())
        first = "duckdb" if seed(st) else "sqlite"
        other = "sqlite" if first == "duckdb" else "duckdb"
        losses, last = [t[first] - best], first
        if k >= 2 and t[first] >= explore_ms:
            if bounded and t[other] >= t[first]:
                losses.append(t[first])  # the other engine is stopped at the first one's time, then the first reruns
            else:
                losses.append(t[other] - best)
                last = min(t, key=t.get)
            losses += [t[last] - best] * (k - 2)
        else:
            losses += [t[first] - best] * (k - 1)
        return sum(losses), last

    variants = (("SQLite first", lambda st: False, 0, False),
                ("b2 first, explore at 10 ms+", shape_plan, 10, False),
                ("b2 first, explore at 10 ms+, the other engine stopped at the first one's time", shape_plan, 10, True))
    for k in (1, 10):
        for seed_name, seed, explore_ms, bounded in variants:
            if k == 1 and seed_name != "SQLite first" and bounded:
                continue
            lost, agree, worst = 0.0, 0, (0.0, "")
            for st in sts:
                loss, last = feedback(st, k, seed, explore_ms, bounded)
                lost += loss
                agree += last == st["best"]
                if loss > worst[0]:
                    worst = (loss, st["id"])
            score_rows.append([f"d. feedback, {seed_name}, {k} run{'s' if k > 1 else ''} per statement",
                               f"{agree}/{len(sts)} (last run)", fmt(lost) + f" over {k} runs each",
                               f"{fmt(worst[0])} ({worst[1]})", "under 1 us (a lookup by fingerprint)", "n/a"])

    for ms in llm_ms:
        total = best_total + ms * len(sts)
        score_rows.append([f"e. LLM classifier, {ms:g} ms per call, assumed always right", f"{len(sts)}/{len(sts)} (assumed)",
                           fmt(ms * len(sts)) + " (its own calls)", f"{ms:g} per statement", f"{ms:g} ms", fmt(total)])

    lines += ["## Routing approaches", "", f"Sum of the best engine's medians over all statements: {fmt(best_total)} ms.", "",
              table(["approach", "agrees with oracle", "time lost ms", "worst single loss ms", "decision time",
                     "sum of chosen medians ms"], score_rows), "",
              "Threshold sweep for c (agreement; tuned on the same statements, so optimistic):", "",
              table(["loop rows >=", "agrees"], sweep), ""]

    # Per statement picks, for the note's details block.
    rows = []
    for st in sts:
        rows.append([st["id"], st["best"], "D" if march_2026(shape(st["sql"])) else "S", "D" if shape_plan(st) else "S",
                     "D" if st["loop_rows"] >= 100_000 else "S", "D" if st["caller_hint"] == "analytics" else "S"])
    lines += ["## Picks per statement (S = SQLite, D = DuckDB)", "",
              table(["statement", "oracle", "b1", "b2", "c", "f"], rows), ""]

    # 3. Freshness: the copy must catch up first. DuckDB's time plus the apply cost of P pending changes.
    if cp:
        lines += ["## When the copy must catch up first", ""]
        rows = []
        for p in (100, 10_000):
            cost = min(cp["apply"][f"{v}_{p}"]["total_ms"] for v in ("no_index", "index", "memory_no_index"))
            flips = [st["id"] for st in sts if st["best"] == "duckdb" and st["duckdb"]["median_ms"] + cost >= st["sqlite"]["median_ms"]]
            rows.append([f"{p:,}", fmt(cost), len(flips), ", ".join(flips) or "none"])
        lines += [table(["pending changes", "apply ms (lineitem copy, fastest variant)","statements that flip to SQLite", "which"], rows), ""]

    lines += ["## Short write transactions (insert one row, update one row, commit; 500 each)", "",
              table(["engine", "median ms", "p99 ms"], [[k, v["median_ms"], v["p99_ms"]] for k, v in o["short_transactions"].items()]), ""]
    text = "\n".join(lines)
    print(text)
    with open(os.path.join(res, "routing.md"), "w") as f:
        f.write(text + "\n")


if __name__ == "__main__":
    main(sys.argv[1], [float(x) for x in sys.argv[2:]])
