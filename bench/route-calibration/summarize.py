"""Fit the cost constants of crates/humemdb/src/worth.rs and judge the rule (humemdb#616).

    uv run --no-project python -I -B summarize.py <host>=<kit-folder-or-jsonl-folder>...

Reads every cells.jsonl below each folder. A cell is one read at one size and DuckDB thread count on one host; each
of its figures is the median of its repetitions. Below a kit folder only the finished, valid cells-* claims count; a
folder that holds a cells.jsonl itself is read as it is (the smoke). The reading rule is in README.md and was written
before any result.
"""

import itertools
import json
import math
import pathlib
import re
import statistics
import sys
from collections import defaultdict

# worth.rs on main when the study was written: the constants that a fit replaces
NOW = {
    "SQLITE_FIXED_NS": 30_000.0,
    "SQLITE_NS_PER_ROW": 450.0,
    "SQLITE_NS_PER_COVERED_ROW": 4.0,
    "DUCK_FIXED_NS": 500_000.0,
    "DUCK_NS_PER_ROW": 8.0,
}
QUICK_SHARE, QUICK_MIN_NS = 0.25, 100_000.0
# the whole study at one thread count: two hosts, four sizes, the reads of src/main.rs
HOSTS, SIZES, READS = 2, (10_000, 100_000, 1_000_000, 10_000_000), 40


def estimate(text):
    """touched rows that are not covered, covered rows, rows DuckDB scans, may end early, whole table; or None."""
    m = re.search(
        r"sqlite_ns: ([\d.e+-]+), duck_rows: ([\d.e+-]+), touched: ([\d.e+-]+).*?may_end_early: (\w+).*?whole_table: (\w+)",
        text,
    )
    if not m:
        return None
    sqlite_ns, duck_rows, touched = (float(m[i]) for i in (1, 2, 3))
    # the estimate was priced with NOW's two row prices, so the two kinds of row follow from its sum
    other = (sqlite_ns - NOW["SQLITE_NS_PER_COVERED_ROW"] * touched) / (
        NOW["SQLITE_NS_PER_ROW"] - NOW["SQLITE_NS_PER_COVERED_ROW"]
    )
    other = min(max(other, 0.0), touched)
    return other, touched - other, duck_rows, m[4] == "true", m[5] == "true"


def cells(folders):
    raw = defaultdict(list)
    for host, folder in folders:
        root = pathlib.Path(folder)
        for f in sorted(root.rglob("cells.jsonl")):
            if f.parent != root:
                if not f.parent.name.startswith("cells-"):
                    continue
                if (f.parent / "INVALID.txt").exists() or not (f.parent / "done").exists():
                    print(f"left out, not a finished valid run: {f}", file=sys.stderr)
                    continue
            for line in f.read_text().splitlines():
                r = json.loads(line)
                raw[host, r["threads"], r["rows"], r["set"], r["class"], r["query"]].append(r)
    out = []
    for (host, threads, rows, part, cls, query), rs in sorted(raw.items()):
        c = dict(
            host=host, threads=threads, rows=rows, set=part, cls=cls, query=query, reps=len({r["rep"] for r in rs})
        )
        for k in ("sqlite_ns", "duckdb_ns", "routed_ns", "first_ns"):
            c[k] = statistics.median(r[k] for r in rs)
        c["eligible"] = all(r["eligible"] for r in rs)
        c["equal"] = all(r["equal"] for r in rs)
        c["engine"] = statistics.mode(r["engine"] for r in rs)
        c["first_engine"] = statistics.mode(r["first_engine"] for r in rs)
        c["est"] = estimate(rs[0]["estimate"])
        out.append(c)
    return out


def solve(a, b):
    """Gaussian elimination; None when the system has no single solution."""
    n = len(b)
    m = [row[:] + [v] for row, v in zip(a, b)]
    for i in range(n):
        p = max(range(i, n), key=lambda r: abs(m[r][i]))
        if abs(m[p][i]) < 1e-30:
            return None
        m[i], m[p] = m[p], m[i]
        for r in range(n):
            if r != i:
                f = m[r][i] / m[i][i]
                m[r] = [x - f * y for x, y in zip(m[r], m[i])]
    return [m[i][n] / m[i][i] for i in range(n)]


def fit(rows):
    """Non-negative least squares on the relative error: minimise sum of ((x . k - t) / t) ** 2."""
    n = len(rows[0][0])
    scaled = [[x / t for x in xs] for xs, t in rows]
    best = None
    for size in range(1, n + 1):
        for used in itertools.combinations(range(n), size):
            a = [[sum(r[i] * r[j] for r in scaled) for j in used] for i in used]
            k = solve(a, [sum(r[i] for r in scaled) for i in used])
            if k is None or min(k) < 0:
                continue
            full = [0.0] * n
            for i, v in zip(used, k):
                full[i] = v
            err = sum((sum(x * v for x, v in zip(r, full)) - 1.0) ** 2 for r in scaled)
            if best is None or err < best[0]:
                best = (err, full)
    return best[1]


def constants(cs):
    sized = [c for c in cs if c["set"] == "fit" and c["est"]]
    lite = fit([((1.0, c["est"][0], c["est"][1]), c["sqlite_ns"]) for c in sized])
    duck = fit([((1.0, c["est"][2]), c["duckdb_ns"]) for c in sized if c["eligible"]])
    return dict(zip(NOW, lite + duck))


def replay(c, k):
    """What the first read of the statement does with the constants k: (picks DuckDB, time it takes)."""
    duck = c["duckdb_ns"] if c["eligible"] else c["sqlite_ns"]
    if not (c["eligible"] and c["est"]):
        return False, c["sqlite_ns"]
    other, covered, rows, early, whole = c["est"]
    lite_pred = k["SQLITE_FIXED_NS"] + other * k["SQLITE_NS_PER_ROW"] + covered * k["SQLITE_NS_PER_COVERED_ROW"]
    duck_pred = k["DUCK_FIXED_NS"] + rows * k["DUCK_NS_PER_ROW"]
    if whole or lite_pred <= duck_pred:
        return False, c["sqlite_ns"]
    if early:
        first = max(duck_pred * QUICK_SHARE, QUICK_MIN_NS)
        if c["sqlite_ns"] <= first:
            return False, c["sqlite_ns"]
        return True, first + duck
    return True, duck


def judge(cs, picked):
    """picked(cell) -> (picks DuckDB, ns). Returns right picks, regret ms, and regret of the two fixed choices."""
    right = 0
    regret = lite = duck = 0.0
    for c in cs:
        d = c["duckdb_ns"] if c["eligible"] else c["sqlite_ns"]
        best = min(c["sqlite_ns"], d)
        chose, ns = picked(c)
        chosen = d if chose else c["sqlite_ns"]
        # a tie within 5 percent or 0.1 ms is not a wrong pick
        right += chosen - best <= max(0.05 * best, 1e5)
        regret += max(ns - best, 0.0)
        lite += c["sqlite_ns"] - best
        duck += d - best
    return right, regret / 1e6, lite / 1e6, duck / 1e6


def table(title, cs, rules):
    print(f"\n### {title}\n")
    print(
        "| group | cells | "
        + " | ".join(f"{n}: right, regret ms" for n, _ in rules)
        + " | always SQLite ms | always DuckDB ms |"
    )
    print("|---" * (len(rules) + 4) + "|")
    groups = [("all", cs)]
    for key in ("set", "cls", "rows"):
        for v in sorted({c[key] for c in cs}, key=str):
            groups.append((f"{key} {v}", [c for c in cs if c[key] == v]))
    for name, part in groups:
        out = []
        for _, picked in rules:
            right, regret, lite, duck = judge(part, picked)
            out.append(f"{right}, {regret:.1f}")
        print(f"| {name} | {len(part)} | " + " | ".join(out) + f" | {lite:.1f} | {duck:.1f} |")


def rounded(v):
    if v == 0:
        return 0.0
    return round(v, 1 - math.floor(math.log10(abs(v))))


def main(args):
    folders = [a.split("=", 1) for a in args]
    cs = cells(folders)
    if not cs:
        sys.exit("no scored cells: the run is not a result")
    bad = [c for c in cs if not c["equal"]]
    print(
        f"cells {len(cs)}, with another answer {len(bad)}, refused by the copy {sum(not c['eligible'] for c in cs)}, unsized {sum(not c['est'] for c in cs)}, with under 3 repetitions {sum(c['reps'] < 3 for c in cs)}"
    )
    for c in bad:
        print(f"  DIFFERENT ANSWER: {c['host']} t{c['threads']} {c['rows']} {c['query']}")

    print("\n## Constants\n")
    print("| host | DuckDB threads | " + " | ".join(NOW) + " |")
    print("|---" * (len(NOW) + 2) + "|")
    print("| now in worth.rs | | " + " | ".join(f"{v:g}" for v in NOW.values()) + " |")
    fitted = {}
    for key in sorted({(c["host"], c["threads"]) for c in cs}):
        fitted[key] = constants([c for c in cs if (c["host"], c["threads"]) == key])
        print(f"| {key[0]} | {key[1]} | " + " | ".join(f"{v:.4g}" for v in fitted[key].values()) + " |")
    four = [k for (_, t), k in fitted.items() if t == 4] or list(fitted.values())
    new = {n: rounded(math.prod(k[n] for k in four) ** (1 / len(four))) for n in NOW}
    print(
        "| candidate (geometric mean of the hosts at 4 threads) | | "
        + " | ".join(f"{v:g}" for v in new.values())
        + " |"
    )

    def now(c):
        return replay(c, NOW)

    def cand(c):
        return replay(c, new)

    def measured(c):
        return c["engine"] == "DuckDb", c["routed_ns"]

    print("\n## The rule against the faster engine\n")
    print(
        "`right`: cells where the engine picked is the faster one or within 5% or 0.1 ms of it. Regret: time above the faster engine, summed. `measured` is the repeated statement through `query_routed` with today's constants and the router's memory; `now` and `candidate` are the first read of a statement, replayed from the estimate."
    )
    rules = [("measured", measured), ("now", now), ("candidate", cand)]
    for t in sorted({c["threads"] for c in cs}):
        table(f"{t} DuckDB threads", [c for c in cs if c["threads"] == t], rules)

    differ = [c for c in cs if c["est"] and not c["est"][3] and (replay(c, NOW)[0] != (c["first_engine"] == "DuckDb"))]
    print(
        f"\nreplay check: {len(differ)} of {len(cs)} first reads that cannot end early went to another engine than the replay with today's constants says"
    )

    print("\n## Small reads (10,000 rows, 4 threads), measured\n")
    print("| host | read | SQLite ms | DuckDB ms | routed ms | above the faster ms |\n|---|---|---:|---:|---:|---:|")
    for c in cs:
        if c["rows"] == 10_000 and c["threads"] == 4:
            d = c["duckdb_ns"] if c["eligible"] else c["sqlite_ns"]
            lost = c["routed_ns"] - min(c["sqlite_ns"], d)
            if lost > 1e5:
                print(
                    f"| {c['host']} | {c['query']} | {c['sqlite_ns'] / 1e6:.2f} | {d / 1e6:.2f} | {c['routed_ns'] / 1e6:.2f} | {lost / 1e6:.2f} |"
                )

    print("\n## Verdict on the candidate (4 threads)\n")
    at4 = [c for c in cs if c["threads"] == 4]
    want = HOSTS * len(SIZES) * READS
    have = sum(c["reps"] == 3 and c["rows"] in SIZES for c in at4)
    if have != want or len({c["host"] for c in at4}) != HOSTS:
        print(f"not decided: {have} of {want} cells have their 3 repetitions")
        return
    ok = True
    for part in ("fit", "held"):
        p = [c for c in at4 if c["set"] == part]
        if not p:
            print(f"no {part} cell at 4 threads: not decided")
            ok = False
            continue
        a, b = judge(p, now), judge(p, cand)
        good = b[0] >= a[0] and b[1] <= a[1]
        ok &= good
        print(f"{part}: right {a[0]} -> {b[0]}, regret {a[1]:.1f} -> {b[1]:.1f} ms: {'passes' if good else 'fails'}")
    print("adopt the candidate" if ok and not bad else "do not adopt the candidate")


if __name__ == "__main__":
    main(sys.argv[1:])
