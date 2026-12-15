"""Tables of the calibration study of humemdb#616, from the JSON lines of route-calibration.

    uv run --no-project python -I -B summarize.py <results-dir-or-files...>

Prints markdown: the constant of each cost term per fixture and DuckDB thread count (the catch-up
terms are a least-squares line through the measured points), how often the rule picks the faster
engine, and the time lost against the oracle (always the faster engine) for the rule, always-SQLite
and always-DuckDB, per class and in total. A statement the copy cannot answer (outside the closed
list) counts as SQLite for both engines. Nothing here is a threshold; the figures are for a person
to read before the constants in crates/humemdb/src/worth.rs are changed.
"""

import json
import pathlib
import sys
from collections import defaultdict


def lines(args):
    for a in args:
        p = pathlib.Path(a)
        for f in sorted(p.glob("*.jsonl")) if p.is_dir() else [p]:
            for line in f.read_text().splitlines():
                if line.strip():
                    yield json.loads(line)


def fit(points):
    n = len(points)
    mx = sum(x for x, _ in points) / n
    my = sum(y for _, y in points) / n
    sxx = sum((x - mx) ** 2 for x, _ in points)
    b = sum((x - mx) * (y - my) for x, y in points) / sxx if sxx else 0.0
    return my - b * mx, b


def main(args):
    recs = list(lines(args))
    if not any(r["kind"] == "cell" for r in recs):
        sys.exit("no scored cells: the run is not a result")

    def key(r):
        return (r["fixture"], r["duckdb_threads"])

    print("## Cost terms\n")
    print("| fixture | DuckDB threads | term | value | unit | how |\n|---|---|---|---|---|---|")
    catch = defaultdict(list)
    for r in recs:
        if r["kind"] == "const":
            print(
                f"| {r['fixture']} | {r['duckdb_threads']} | {r['term']} | {r['value']:.4g} | {r['unit']} | {r['how']} |"
            )
        elif r["kind"] == "catchup":
            catch[key(r)].append((r["changes"], r["ns"]))
    for (fx, th), pts in catch.items():
        a, b = fit(pts)
        print(f"| {fx} | {th} | catchup_fixed | {a:.4g} | ns | line through {len(pts)} points, intercept |")
        print(f"| {fx} | {th} | catchup_per_change | {b:.4g} | ns per change | the same line, slope |")
    for r in recs:
        if r["kind"] == "memory":
            print(
                f"| {r['fixture']} | {r['duckdb_threads']} | peak_rss | {r['peak_rss_kib'] / 1024:.0f} | MiB | VmHWM of the study process |"
            )

    cells = [r for r in recs if r["kind"] == "cell"]
    groups = defaultdict(list)
    for c in cells:
        groups[("all", "all")].append(c)
        groups[("class", c["class"])].append(c)
        groups[("pending", c["pending"])].append(c)
        groups[("threads", c["duckdb_threads"])].append(c)
        groups[("fixture", c["fixture"])].append(c)
    print("\n## The rule against the oracle\n")
    print(
        "Times are ms summed over the cells of the group. Regret is time above the oracle (the faster engine each cell). The rule's time is the measured `query_routed`, catch-up included.\n"
    )
    print(
        "| group | cells | rule picks the faster engine | oracle | rule regret | always-SQLite regret | always-DuckDB regret |\n|---|---|---|---|---|---|---|"
    )
    for (g, v), cs in sorted(groups.items(), key=lambda kv: (kv[0][0], str(kv[0][1]))):
        oracle = rule = sq = du = 0.0
        right = 0
        for c in cs:
            d = c["duckdb_ns"] if c["duckdb_eligible"] else c["sqlite_ns"]
            best = min(c["sqlite_ns"], d)
            oracle += best
            rule += c["rule_ns"]
            sq += c["sqlite_ns"]
            du += d
            faster = "DuckDb" if d < c["sqlite_ns"] else "Sqlite"
            # a tie within 5 percent or 0.1 ms is not a wrong pick
            tie = abs(d - c["sqlite_ns"]) <= max(0.05 * best, 1e5)
            right += tie or c["rule_engine"] == faster

        def ms(x):
            return x / 1e6

        print(
            f"| {g} {v} | {len(cs)} | {right} of {len(cs)} | {ms(oracle):.1f} | {ms(max(rule - oracle, 0)):.1f} | {ms(sq - oracle):.1f} | {ms(du - oracle):.1f} |"
        )


if __name__ == "__main__":
    main(sys.argv[1:] or ["."])
