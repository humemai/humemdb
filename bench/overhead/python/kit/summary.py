"""The speed test: uv run python summary.py RUN_DIR [RUN_DIR ...]

A RUN_DIR is one run of audit.py (it holds results.jsonl), or one audit-rN folder of the kit, which holds
<op>-<pos>-<arm>/results.jsonl: arm B, and with two commits also A, in the order A, B, B, A. Every ratio is a same-process ratio
(HumemDB median / sqlite3 median of the arm's own process). Per (op, size) the halves of an arm are averaged inside a run, and
the table holds the median over the runs. "slowest 5% from" is the 95th percentile: 5 of 100 calls took at least that long (with
the few repetitions of a bulk action it is the slowest one). An action above 3 times plain SQLite is marked.

With two commits the SQLite table adds the ratio for A and the change in ratios. A second table compares HumemDB's
median and p95 directly, using the same paired verdict rule for each statistic."""

import json
import statistics as st
import sys
from pathlib import Path

MARK = 3.0


def load_run(d):
    """Keep pass positions so a repeated half cannot stand in for its missing partner."""
    folders = sorted(d.glob("*-?-[AB]"))
    files = [(p.name.rsplit("-", 2), p / "results.jsonl") for p in folders]
    if not files and (d / "results.jsonl").is_file():
        files = [(("", "1", "B"), d / "results.jsonl")]
    res = {}
    for (group, pos, arm), p in files:
        if not p.is_file():
            print(f"Missing results in {p.parent}.")
            continue
        with p.open() as f:
            for line in f:
                r = json.loads(line)
                key = r["op"], r["size"]
                res.setdefault(key, {}).setdefault(arm, []).append(r)
                r["pass"] = (group, pos, arm)
    if not res:
        print(f"No actions in {d}.")
    return res


def kit_info(d):
    """Read the kit's recorded pins and completion status. Standalone audits have no env.txt."""
    if any((d / marker).exists() for marker in ("INVALID.txt", "REFUSED.txt")):
        sys.exit(f"Invalid run: {d}")
    env = d / "env.txt"
    if not env.is_file():
        return None
    lines = env.read_text().splitlines()
    commits = next((line.split() for line in lines if line.startswith("commits A ")), [])
    if len(commits) == 5 and commits[3] == "B":
        pins = commits[2], commits[4]
    elif len(commits) == 4 and commits[2] == "B":
        pins = "", commits[3]
    else:
        sys.exit(f"Missing commit IDs in {env}")
    finished = next((line for line in lines if line.startswith("finished ")), None)
    if not finished:
        sys.exit(f"Unfinished run: {d}")
    if "label smoke" not in lines and " rc 0 " not in finished:
        sys.exit(f"No successful audit in {d}")
    if "label smoke" in lines or "dry 1" in lines:
        print(f"Setup check only: {d}")
    host = next((line for line in lines if line.startswith("host ")), None)
    return pins, host, "label smoke" in lines, "dry 1" in lines


def complete(arms, two):
    expected = [("1", "A"), ("2", "B"), ("3", "B"), ("4", "A")] if two else [("1", "B")]
    passes = [r["pass"] for halves in arms.values() for r in halves]
    return sorted(p[1:] for p in passes) == expected and len({p[0] for p in passes}) == 1


def mean(halves, side, stat):
    return st.mean(r[side][stat] for r in halves)


def ratio(halves):
    return mean(halves, "hdb", "median") / mean(halves, "base", "median")


def half_spread(values):
    return (max(values) - min(values)) / st.mean(values)


def us(s):
    if s >= 1:
        return "%.2f s" % s
    if s >= 1e-3:
        return "%.2f ms" % (s * 1e3)
    return "%.1f µs" % (s * 1e6)


def compare(per_run, measure, single, setup):
    """Pair B with A inside each run, then apply the same stability rule to either measure."""
    a = [measure(r["A"]) for r in per_run]
    b = [measure(r["B"]) for r in per_run]
    ba = [after / before for before, after in zip(a, b)]
    med = st.median(ba)
    half = max(half_spread([single(x) for x in r[arm]]) for r in per_run for arm in "AB")
    same_side = all(x > 1 for x in ba) or all(x < 1 for x in ba)
    readable = len(ba) > 1 and same_side and abs(med - 1) > half and abs(med - 1) > max(ba) - min(ba)
    verdict = ("lower" if med < 1 else "higher") if readable else "unreadable"
    if setup:
        verdict = "setup only"
    return st.median(a), st.median(b), med, min(ba), max(ba), half, verdict


def sqlite_comparison(per_run, setup):
    a, _, med, _, _, _, verdict = compare(per_run, ratio, lambda x: ratio([x]), setup)
    return "%.2f | %.3f | %s" % (a, med, verdict)


def direct(rows, setup):
    print("\n## HumemDB latency by wheel\n")
    print("| action | size | statistic | A | B | B/A | min B/A | max B/A | max half spread | verdict |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for _, (op, size), _, _, per_run in rows:
        for stat in ("median", "p95"):
            a, b, med, low, high, half, verdict = compare(
                per_run, lambda h: mean(h, "hdb", stat), lambda x: x["hdb"][stat], setup
            )
            print(
                f"| {op} | {size:,} | {stat} | {us(a)} | {us(b)} | {med:.3f} | {low:.3f} | "
                f"{high:.3f} | {half:.2%} | {verdict} |"
            )


def per_second(runs, k, arm, side, what):
    return st.median(st.mean(x["throughput"][side][what] for x in r[k][arm]) for r in runs)


def throughput(runs, keys, two):
    """The readers beside a writer: reads and writes per second of B (and of A), and SQLite's rate over HumemDB's."""
    keys = [k for k in keys if "throughput" in runs[0][k]["B"][0]]
    if not keys:
        return
    head = ["action", "what", "HumemDB per second", "SQLite per second", "SQLite / HumemDB", "above 3 times"]
    head += ["HumemDB A per second"] if two else []
    print("\n| %s |" % " | ".join(head))
    print("|%s" % ("---|" * len(head)))
    for k in keys:
        for what in ("reads_s", "writes_s"):
            rate = [per_second(runs, k, "B", side, what) for side in ("hdb", "sqlite3")]
            if not rate[1]:  # no writer in this case
                continue
            x = rate[1] / rate[0] if rate[0] else float("inf")
            mark = "**yes**" if x > MARK else ""
            before = " %.0f |" % per_second(runs, k, "A", "hdb", what) if two else ""
            print("| %s | %s | %.0f | %.0f | %.2f | %s |%s" % (k[0], what[:-2], *rate, x, mark, before))


def server_metrics(row):
    """Keep resource use per process and samples per operation, with independent reads counted separately."""
    for role in ("client", "server"):
        if usage := row[role]:
            yield (role, "CPU s"), usage["cpu_s"]
            yield (role, "peak RSS KiB"), usage["peak_rss_kib"]
    yield ("database", "bytes after close"), row["disk_bytes"]
    for op in ("point", "independent16", "atomic16", "range16", "write16"):
        data = [client[op] for client in row["results"]]
        if len(data) != row["clients"] or any(len(d["groups"]) != 1000 for d in data):
            sys.exit(f"Incomplete server samples for {op}")
        for i, unit in enumerate(("requests", "sent bytes", "received bytes")):
            yield (op, unit), sum(d["wire"][i] for d in data)
        calls, delays, groups = [], [], []
        for d in data:
            for due, times in d["groups"]:
                if len(times) != (16 if op == "independent16" else 1):
                    sys.exit(f"Incomplete calls for {op}")
                groups.append(times[-1][1] - times[0][0])
                for before, after in times:
                    calls.append(after - before)
                    delays.append(before - due)
        for name, values in (("call", calls), ("delay", delays), ("group", groups)):
            values.sort()
            for pct in (50, 99):
                yield (op, f"{name} p{pct} µs"), values[(len(values) * pct - 1) // 100] / 1000


def server_summary(dirs, commits, setup):
    if setup or not commits:
        sys.exit("Server report requires completed full kit runs")
    two = bool(commits[0])
    order = "ABBA" if two else "B"
    cases = {(mode, n) for mode in ("embedded", "http") for n in (1, 4)}
    by_run = []
    for d in dirs:
        expected = [d / f"server-{pos}-{arm}" for pos, arm in enumerate(order, 1)]
        if set(d.glob("*-?-[AB]")) != set(expected):
            sys.exit(f"Incomplete server passes in {d}")
        results = {}
        for arm, folder in zip(order, expected, strict=True):
            rows = [json.loads(line) for line in (folder / "results.jsonl").read_text().splitlines()]
            if len(rows) != 4 or {(r["mode"], r["clients"]) for r in rows} != cases or any(r["smoke"] for r in rows):
                sys.exit(f"Incomplete server cases in {folder}")
            for row in rows:
                for metric, value in server_metrics(row):
                    key = (row["mode"], row["clients"], *metric)
                    results.setdefault(key, {}).setdefault(arm, []).append(value)
        by_run.append(results)
    if any(run.keys() != by_run[0].keys() for run in by_run):
        sys.exit("Inconsistent server metrics")
    print(f"Server suite, {len(dirs)} runs. Median [min, max] over runs after averaging each arm's passes.\n")
    print("| mode | clients | operation | metric | B |" + (" A | B/A |" if two else ""))
    print("|---|" + "---|" * (6 if two else 4))
    for key in by_run[0]:
        b = [st.mean(run[key]["B"]) for run in by_run]
        cells = [f"{st.median(b):.5g} [{min(b):.5g}, {max(b):.5g}]"]
        if two:
            a = [st.mean(run[key]["A"]) for run in by_run]
            cells.append(f"{st.median(a):.5g} [{min(a):.5g}, {max(a):.5g}]")
            ratios = [y / x for x, y in zip(a, b, strict=True)] if all(a) else []
            cells.append(f"{st.median(ratios):.3f} [{min(ratios):.3f}, {max(ratios):.3f}]" if ratios else "")
        print("| " + " | ".join([*map(str, key), *cells]) + " |")


def main():
    dirs = [Path(d) for d in sys.argv[1:]]
    if not dirs:
        sys.exit(__doc__)
    if len({d.resolve() for d in dirs}) != len(dirs):
        sys.exit("Repeated run directory")
    pins = {kit_info(d) for d in dirs}
    if len(pins) > 1:
        sys.exit("Inconsistent commit IDs, hosts, run modes, or missing kit metadata")
    info = pins.pop()
    commits = info[0] if info else None
    setup = info is not None and any(info[2:])
    if any(any(d.glob("server-?-[AB]")) for d in dirs):
        if commits:
            if commits[0]:
                print(f"Wheel A: {commits[0]}\n")
            print(f"Wheel B: {commits[1]}\n")
        return server_summary(dirs, commits, setup)
    runs = [load_run(d) for d in dirs]
    every = dict.fromkeys(k for r in runs for k in r)  # in the order first seen
    two = bool(commits[0]) if commits else any("A" in arms for r in runs for arms in r.values())
    if two:
        if commits:
            print(f"Wheel A: {commits[0]}\n\nWheel B: {commits[1]}\n")
        else:
            print("Commit IDs and run status unavailable (no env.txt).\n")
    keys = [k for k in every if all(complete(r.get(k, {}), two) for r in runs)]
    rows = []
    for k in keys:
        b = [r[k]["B"] for r in runs]
        cells = [
            us(st.median(mean(h, side, stat) for h in b)) for side in ("hdb", "base") for stat in ("median", "p95")
        ]
        if b[0][0].get("plain") == "bundled":
            cells[2] += " (bundled)"
        rows.append((st.median(ratio(h) for h in b), k, b[0][0].get("group", ""), cells, [r[k] for r in runs]))
    rows.sort(key=lambda row: -row[0])
    head = ["action", "group", "size", "HumemDB median", "slowest 5% from", "SQLite median", "slowest 5% from", "ratio"]
    head += ["above 3 times"] + (["ratio A", "B/A", "verdict"] if two else [])
    print(
        "%d run(s), %d actions, %d above 3 times plain SQLite by latency\n"
        % (len(runs), len(rows), sum(r[0] > MARK and r[2] not in ("http", "mcp") for r in rows))
    )
    print(
        "(bundled): that plain side is SQL on the SQLite inside HumemDB, the one that has vector_distance, not the stdlib sqlite3.\n"
    )
    if any(r[2] in ("http", "mcp") for r in rows):
        print(
            "Server calls include the loopback round trip. MCP also includes the stdio forwarder. Embedded SQLite has no network and is context only.\n"
        )
    print("| %s |" % " | ".join(head))
    print("|%s" % ("---|" * len(head)))
    for x, (op, size), group, cells, per_run in rows:
        line = [op, group, "{:,}".format(size) if size else "", *cells, "%.2f" % x, "**yes**" if x > MARK else ""]
        before = " %s |" % sqlite_comparison(per_run, setup) if two else ""
        if group in ("http", "mcp"):
            line[-1] = "context only"
            if two:
                before = before.rsplit("|", 2)[0] + "| context only |"
        if two and cells[2].endswith("(bundled)"):
            # the plain side runs on each wheel's own SQLite, so B/A says nothing about HumemDB alone
            before = before.rsplit("|", 2)[0] + "| own plain side |"
        print("| %s |%s" % (" | ".join(line), before))
    throughput(runs, keys, two)
    if two:
        direct(rows, setup)
    left = [k for k in every if k not in keys]
    if left:
        print("\nLeft out (missing actions or incomplete passes):")
        for k in left:
            missing = ", ".join(str(d) for d, r in zip(dirs, runs) if not complete(r.get(k, {}), two))
            print(f"- {k[0]}/{k[1]} in {missing}")
    if not keys:
        sys.exit("No complete actions to compare")


main()
