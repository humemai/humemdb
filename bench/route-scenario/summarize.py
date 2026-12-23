"""The tables and the verdict of the scenario study (humemdb#651), from the result files of route-scenario.

    uv run --no-project python -I -B summarize.py <results-dir> [--threads 4]
    uv run --no-project python -I -B summarize.py --small-ops <result-file-or-folder>

Reads every `*.jsonl` in the folder (the files of the counted attempts). The reading rule is the one in
README.md, written before any run; the thresholds below are that rule and nothing else.

`--small-ops` prints only the small reads and write transactions by state (humemdb#748), from one result file
or from every result file below a folder (the runs of one cell are pooled), and exits 1 when a state has no rows.
"""

import collections
import json
import os
import statistics
import sys

# README.md, "Reading rule per model"
# The sizes (rows) with a written bar for DuckDB's heavy-read time over SQLite's, on both traces: not slower at 1M, half
# at 10M. Every other size is information about speed. A wrong answer counts at any size.
BARS = {1_000_000: 1.0, 10_000_000: 0.5}
ROUTER_P99 = 1.1  # router lookup p99 over always-SQLite's
ROUTER_GAP = 0.10  # the router leaves at most this share of the oracle's gain over SQLite untaken (heavy reads)

MODEL = {
    "table_agg": "table",
    "table_join": "table",
    "table_intsum": "table",
    "ts_hourly": "time series (rowid table)",
    "ts_series": "time series (rowid table)",
    "ts_hourly_wr": "time series (WITHOUT ROWID)",
    "ts_series_wr": "time series (WITHOUT ROWID)",
    "doc_total": "document",
    "doc_avg": "document",
    "graph_triangles": "graph",
    "graph_paths": "graph",
}
MODELS = ["table", "time series (rowid table)", "time series (WITHOUT ROWID)", "document", "graph"]


def load(folder):
    runs, seen = {}, {}
    for name in sorted(os.listdir(folder)):
        if not name.endswith(".jsonl"):
            continue
        for line in open(os.path.join(folder, name)):
            d = json.loads(line)
            key = (d["trace"], d["rows"], d["arm"], d["threads"] if d["arm"] != "sqlite" else 0)
            if seen.setdefault(key, name) != name:
                sys.exit(f"two result files for one claim {key}: {seen[key]} and {name}")
            runs.setdefault(key, collections.defaultdict(list))[d["k"]].append(d)
    return runs


def secs(ns):
    return ns / 1e9


def size(rows):
    """1k, 10k, 100k, 1M, 10M."""
    for unit, letter in ((1_000_000, "M"), (1_000, "k")):
        if rows >= unit and rows % unit == 0:
            return f"{rows // unit}{letter}"
    return str(rows)


# the states in which each arm must have small reads and write transactions (humemdb#748)
NEEDED_STATES = {"sqlite": ["none"], "router": ["present", "running"]}
# Below these sizes a run can lack a row for a reason of its size, not a fault: a `series` trace has no lookup before
# 1,000 points (so its small reads are asked for from READS_FROM rows), and background work may never start, or end
# before the next operation.
READS_FROM = 10_000
RUNNING_FROM = 1_000_000


def small_ops(files):
    """The table of small reads and write transactions by state, and the states that have no rows."""
    cells = collections.defaultdict(list)
    missing = []
    for path in files:
        seen = set()
        meta = None
        with open(path) as f:
            for line in f:
                d = json.loads(line)
                meta = meta or (d["trace"], d["rows"], d["arm"])
                if d["k"] == "read_state":
                    op, cls = "small read", d["class"]
                elif d["k"] == "write_state" and not d["burst"]:
                    op, cls = "write transaction", "all"
                else:
                    continue
                if d["n"] > 0:
                    cells[(d["trace"], d["rows"], d["arm"], op, cls, d["state"])].append(d)
                    seen.add((op, cls, d["state"]))
        if meta is None:
            missing.append(f"{path}: no rows at all")
            continue
        for state in NEEDED_STATES.get(meta[2], []):
            if state == "running" and meta[1] < RUNNING_FROM:
                continue
            for op in ("small read", "write transaction"):
                if op == "small read" and meta[0].startswith("series") and meta[1] < READS_FROM:
                    continue
                if (op, "all", state) not in seen:
                    missing.append(f"{path}: no {op} in the state `{state}`")
    out = [
        "| trace | rows | arm | operation | class | state | runs | count | p50 (us) | p99 (us) | slowest (ms) |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    order = {"none": 0, "present": 1, "given_up": 2, "running": 3}
    for key in sorted(cells, key=lambda k: (k[0], k[1], k[3], k[4] != "all", k[4], order[k[5]], k[2])):
        t, r, a, op, cls, state = key
        v = cells[key]
        out.append(
            f"| {t} | {r:,} | {a} | {op} | {cls} | {state} | {len(v)} | {sum(x['n'] for x in v):,} | "
            f"{statistics.median(x['p50'] for x in v) / 1e3:.2f} | {statistics.median(x['p99'] for x in v) / 1e3:.2f} | "
            f"{max(x['max'] for x in v) / 1e6:.3f} |"
        )
    return out, missing


SMALL_OPS_TEXT = (
    "Small reads (the lookups) and steady write transactions by the state when the operation began: `none` (the `sqlite` arm, "
    "SQLite alone), `present` (copy there, nothing running), `given_up` (copy dropped, nothing running), `running` (a build or "
    "a catch-up of the copy runs in the background). Count is the sum over the runs, p50 and p99 are the median over the runs, "
    "slowest is the largest of any run.\n"
)


def result_files(path):
    if os.path.isfile(path):
        return [path]
    return sorted(os.path.join(d, n) for d, _, names in os.walk(path) for n in names if n.endswith(".jsonl"))


def main():
    if sys.argv[1] == "--small-ops":
        files = result_files(sys.argv[2])
        table, missing = small_ops(files)
        if not files:
            missing.append(f"{sys.argv[2]}: no result files")
        print(SMALL_OPS_TEXT)
        print("\n".join(table))
        if missing:
            print("\n".join(missing), file=sys.stderr)
            sys.exit(1)
        return
    folder = sys.argv[1]
    threads = int(sys.argv[sys.argv.index("--threads") + 1]) if "--threads" in sys.argv else 4
    runs = load(folder)
    all_groups = sorted({(t, r) for (t, r, _, _) in runs})
    groups = [g for g in all_groups if not g[0].startswith("series")]
    series_groups = [g for g in all_groups if g[0] == "series"]

    def arms(t, r):
        return {a: runs.get((t, r, a, 0 if a == "sqlite" else threads)) for a in ("sqlite", "duckdb", "router")}

    out = []
    p = out.append
    problems = []
    incomplete = False
    if not runs:
        problems.append("no result files: nothing to decide")
        incomplete = True

    p("## Validity\n")
    p(
        "| trace | rows | arms present | same trace (digest) | same rows | heavy reads | wrong answers (arm vs sqlite) | not in the copy |"
    )
    p("|---|---|---|---|---|---|---|---|")
    wrong_by = collections.Counter()
    for t, r in all_groups:
        A = arms(t, r)
        have = [a for a, v in A.items() if v]
        done = {a: v["done"][0] for a, v in A.items() if v and v["done"]}
        same = len({d["digest"] for d in done.values()}) <= 1
        samerows = len({d["rows_done"] for d in done.values()}) <= 1
        ref = {(h["cp"], h["class"]): h["sum"] for h in (A["sqlite"] or {}).get("heavy", [])}
        wrong = []
        for a in ("duckdb", "router") if same and samerows else ():
            for h in (A[a] or {}).get("heavy", []):
                if (h["cp"], h["class"]) in ref and ref[(h["cp"], h["class"])] != h["sum"]:
                    wrong.append(f"{a}:{h['class']}")
                    wrong_by[(t, r, MODEL.get(h["class"], "series"))] += 1
        reads = {a: {(h["cp"], h["class"]) for h in v["heavy"]} for a, v in A.items() if v}
        for a in ("sqlite", "duckdb", "router"):
            if not A[a]:
                problems.append(f"{t} {r}: the {a} arm is missing")
                incomplete |= r in BARS
            elif not A[a]["done"]:
                problems.append(f"{t} {r}: the {a} arm has no done record (a truncated run)")
                incomplete |= r in BARS
            elif a != "sqlite" and A["sqlite"] and reads.get(a) != reads.get("sqlite"):
                problems.append(f"{t} {r}: the {a} arm did not run the same heavy reads as sqlite")
                incomplete |= r in BARS
        if not same or not samerows:
            incomplete |= r in BARS
            problems.append(f"{t} {r}: the arms did not replay the same trace")
        if wrong:
            problems.append(f"{t} {r}: {len(wrong)} answers differ from SQLite's: {sorted(set(wrong))}")
        # the sqlite arm must be SQLite alone: a copy on disk means that DuckDB ran in it, and its times and memory are void
        if done.get("sqlite", {}).get("duckdb_bytes", 0) > 0:
            incomplete |= r in BARS
            problems.append(f"{t} {r}: the sqlite arm has a DuckDB copy, so it is not SQLite alone")
        unavail = sum(d["unavailable"] for d in done.values())
        heavy = max((d["heavy_reads"] for d in done.values()), default=0)
        p(
            f"| {t} | {r:,} | {', '.join(have)} | {'yes' if same else 'NO'} | {'yes' if samerows else 'NO'} | {heavy} | {len(wrong)} {sorted(set(wrong))[:4] if wrong else ''} | {unavail} |"
        )

    if problems:
        p("\nProblems (nothing below is decided while a run at 1M or 10M is missing or incomplete):\n")
        for x in problems:
            p(f"* {x}")

    p("\n## Heavy reads by model (seconds over the whole trace)\n")
    p(
        "Oracle: the faster of the `sqlite` and `duckdb` arm for each read, after the fact. A read the copy cannot hold counts as SQLite's time in the `duckdb` arm.\n"
    )
    p(
        "| trace | rows | model | sqlite | duckdb | router | oracle | duckdb/sqlite | oracle/sqlite | router/sqlite | router gap (share of the oracle's gain not taken) |"
    )
    p("|---|---|---|---|---|---|---|---|---|---|---|")
    totals = {}
    for t, r in groups:
        A = arms(t, r)
        if not (A["sqlite"] and A["duckdb"]):
            continue
        per = {a: {(h["cp"], h["class"]): h["ns"] for h in (A[a] or {}).get("heavy", [])} for a in A}
        for m in MODELS:
            ks = [k for k in per["sqlite"] if MODEL[k[1]] == m and k in per["duckdb"]]
            if not ks:
                continue
            s = sum(per["sqlite"][k] for k in ks)
            d = sum(per["duckdb"][k] for k in ks)
            o = sum(min(per["sqlite"][k], per["duckdb"][k]) for k in ks)
            rt = sum(per["router"].get(k, per["sqlite"][k]) for k in ks) if A["router"] else None
            gap = ((rt - o) / (s - o)) if rt is not None and s > o else None
            totals[(t, r, m)] = (s, d, o, rt)
            p(
                f"| {t} | {r:,} | {m} | {secs(s):.2f} | {secs(d):.2f} | {'' if rt is None else f'{secs(rt):.2f}'} | {secs(o):.2f} | {d / s:.2f} | {o / s:.2f} | {'' if rt is None else f'{rt / s:.2f}'} | {'' if gap is None else f'{gap:.2f}'} |"
            )

    p("\n## Lookups and writes\n")
    p(
        "| trace | rows | arm | lookup p50 (us) | lookup p99 (us) | lookups run on DuckDB | write p50 (us) | write p99 (us) | write time total (s) |"
    )
    p("|---|---|---|---|---|---|---|---|---|")
    look = {}
    for t, r in all_groups:
        for a, v in arms(t, r).items():
            if not v:
                continue
            ls = [x for x in v["lookup"] if x["decile"] == 10]
            n = sum(x["n"] for x in ls)
            # classes differ in cost: the p99 over all lookups is read from the class with the most samples
            # of each; here the p50 and p99 are the sample-weighted means of the class values
            p50 = sum(x["p50"] * x["n"] for x in ls) / max(n, 1)
            p99 = max((x["p99"] for x in ls), default=0)
            w = [x for x in v["write"] if x["decile"] == 10]
            look[(t, r, a)] = (p99, w[0]["sum_ns"] if w else 0)
            d = v["done"][0] if v["done"] else {}
            p(
                f"| {t} | {r:,} | {a} | {p50 / 1e3:.1f} | {p99 / 1e3:.1f} | {d.get('lookups_duckdb', 0)} | {w[0]['p50'] / 1e3:.1f} | {w[0]['p99'] / 1e3:.1f} | {secs(w[0]['sum_ns']):.1f} |"
                if w
                else f"| {t} | {r:,} | {a} | | | | | | |"
            )
    p(
        "\nThe lookup p99 column is the worst class p99 of the arm (the class table is in the result files, `k: lookup`).\n"
    )

    p("\n## Writes by the state of the copy (humemdb#783)\n")
    p(
        "Steady writes (one transaction of 1 to 8 rows), by the state when the write began: `none` (no copy yet, and every write of the `sqlite` arm), `present` (triggers and log on), `given_up` (they were there and were dropped), `running` (a build or a catch-up of the copy runs in the background, whatever the copy is, humemdb#748). `vs sqlite` is the state's median over the `sqlite` arm's median of all steady writes of the same trace and size; the issue asks for at most 1.10 or 1 us more once the copy is given up. Bursts are in the result files (`k: write_state`, `burst: true`).\n"
    )
    p("| trace | rows | arm | state | writes | p50 (us) | p99 (us) | p50 vs sqlite | extra p50 (us) |")
    p("|---|---|---|---|---|---|---|---|---|")
    for t, r in all_groups:
        A = arms(t, r)
        base = None
        if A["sqlite"]:
            b0 = [x for x in A["sqlite"]["write_state"] if not x["burst"]]
            base = b0[0]["p50"] if b0 else None
        for a, v in A.items():
            if not v:
                continue
            for x in sorted(v["write_state"], key=lambda x: x["state"]):
                if x["burst"]:
                    continue
                rel = f"{x['p50'] / base:.2f}" if base else ""
                extra = f"{(x['p50'] - base) / 1e3:.2f}" if base else ""
                p(
                    f"| {t} | {r:,} | {a} | {x['state']} | {x['n']:,} | {x['p50'] / 1e3:.2f} | {x['p99'] / 1e3:.2f} | {rel} | {extra} |"
                )
    p("")

    p("## Small reads and writes while the copy is built or catches up (humemdb#748)\n")
    p(SMALL_OPS_TEXT)
    for line in small_ops(result_files(folder))[0]:
        p(line)
    p("")

    p("## Cost of keeping the copy\n")
    p(
        "| trace | rows | arm | write overhead vs sqlite (s) | sqlite file (MiB) | copy file (MiB) | peak RSS (MiB) | wall (s) |"
    )
    p("|---|---|---|---|---|---|---|---|")
    for t, r in all_groups:
        A = arms(t, r)
        for a, v in A.items():
            if not v or not v["done"]:
                continue
            d = v["done"][0]
            base = look.get((t, r, "sqlite"), (0, 0))[1]
            ov = (look.get((t, r, a), (0, 0))[1] - base) if A["sqlite"] else float("nan")
            p(
                f"| {t} | {r:,} | {a} | {secs(ov):.1f} | {d['sqlite_bytes'] / 2**20:.0f} | {d['duckdb_bytes'] / 2**20:.0f} | {d['peak_rss_kib'] / 1024:.0f} | {d['wall_s']:.0f} |"
            )

    p("\n## Verdict per model (the reading rule of README.md)\n")
    p(
        f"Pays: DuckDB heavy-read time at most {BARS[10_000_000]} of SQLite's at 10M on every trace, at most {BARS[1_000_000]} at 1M, and no wrong answer on any run of the model's reads. Not worth it: any of those fails. Reaches DuckDB today: at those sizes the router arm's heavy-read time for the model leaves at most {ROUTER_GAP:.0%} of the oracle's gain over SQLite untaken. The speed at other sizes is information and decides nothing.\n"
    )
    p("| model | pays on DuckDB | wrong answers | reaches DuckDB today | numbers |")
    p("|---|---|---|---|---|")
    sizes = sorted({r for (_, r) in groups})
    traces = ["held", "tune"]  # a trace with no file at all is a missing run
    for m in MODELS:
        notes, pays, known = [], True, True
        for r in sorted({*sizes, *BARS}):
            for t in traces:
                x = totals.get((t, r, m))
                if not x:
                    known = known and r not in BARS
                    continue
                ratio = x[1] / x[0]
                if r in BARS and ratio > BARS[r]:
                    pays = False
                notes.append(f"{t} {size(r)} {ratio:.2f}" + ("" if r in BARS else " (information)"))
        wrong = sum(v for (_, _, mm), v in wrong_by.items() if mm == m)
        reach = []
        for r in BARS:
            for t in traces:
                x = totals.get((t, r, m))
                if x and x[3] is not None and x[0] > x[2]:
                    reach.append((x[3] - x[2]) / (x[0] - x[2]) <= ROUTER_GAP)
        if wrong:
            verdict = "NO (wrong answers)"
        elif not known or incomplete:
            verdict = "NOT DECIDED (a run is missing or incomplete)"
        else:
            verdict = "yes" if pays else "NO"
        p(
            f"| {m} | {verdict} | {wrong} | {'NOT DECIDED' if incomplete or not known else 'yes' if reach and all(reach) else 'no' if reach else 'n/a'} | duckdb/sqlite: {'; '.join(notes)} |"
        )

    if series_groups:
        p("\n## Time series trace (read alone)\n")
        p(
            "`_wr` is the layout of MMDBBench's HumemDB and SQLite classes (`WITHOUT ROWID`, which the copy cannot hold: the `duckdb` arm runs it on SQLite). The unsuffixed read is the same question on a rowid table with the same indexes, the form the copy holds. Bucket reads: seconds over the trace; sync is the catch-up the `duckdb` arm paid before the reads (included in its time); lookups: p50 / p99 in microseconds.\n"
        )
        p("| rows | read | sqlite | duckdb | router | oracle | duckdb/sqlite | router/sqlite | sync paid (s) |")
        p("|---|---|---|---|---|---|---|---|---|")
        kinds = ["series_bucket_one", "series_bucket_many"]
        for t, r in series_groups:
            A = arms(t, r)
            if not (A["sqlite"] and A["duckdb"]):
                continue
            per = {a: {(h["cp"], h["class"]): h for h in (A[a] or {}).get("heavy", [])} for a in A}
            for cls in kinds + [k + "_wr" for k in kinds]:
                ks = [k for k in per["sqlite"] if k[1] == cls and k in per["duckdb"]]
                if not ks:
                    continue
                s_ = sum(per["sqlite"][k]["ns"] for k in ks)
                d_ = sum(per["duckdb"][k]["ns"] for k in ks)
                o_ = sum(min(per["sqlite"][k]["ns"], per["duckdb"][k]["ns"]) for k in ks)
                rt = sum(per["router"][k]["ns"] for k in ks if k in per["router"]) if A["router"] else None
                sy = sum(per["duckdb"][k]["sync_ns"] for k in ks)
                p(
                    f"| {r:,} | {cls} | {secs(s_):.2f} | {secs(d_):.2f} | {'' if rt is None else f'{secs(rt):.2f}'} | {secs(o_):.2f} | {d_ / s_:.2f} | {'' if rt is None else f'{rt / s_:.2f}'} | {secs(sy):.2f} |"
                )
        p("\n| rows | lookup | sqlite p50 / p99 (us) | duckdb p50 / p99 (us) | router p50 / p99 (us) |")
        p("|---|---|---|---|---|")
        for t, r in series_groups:
            A = arms(t, r)
            for cls in ["series_latest", "series_latest_wr", "series_recent", "series_recent_wr"]:
                cells = []
                for a in ("sqlite", "duckdb", "router"):
                    x = [y for y in (A[a] or {}).get("lookup", []) if y["decile"] == 10 and y["class"] == cls]
                    cells.append(f"{x[0]['p50'] / 1e3:.0f} / {x[0]['p99'] / 1e3:.0f}" if x else "")
                p(f"| {r:,} | {cls} | " + " | ".join(cells) + " |")
        p(
            "\nWrite cost with the change log on, and disk with and without the copy, are in the two tables above for the trace `series`.\n"
        )
        p(
            f"Series verdict (README.md): the time series pays on DuckDB when `series_bucket_many` on the rowid table, sync included, is at most {BARS[10_000_000]} of `series_bucket_many_wr` on SQLite at 10M and at most {BARS[1_000_000]} at 1M, with no wrong answer on any run. The speed at other sizes is information.\n"
        )
        sizes_s = sorted({r for (_, r) in series_groups})
        notes, ok, known = [], True, True
        wrong_series = any(mm == "series" for _, _, mm in wrong_by)
        for r in sorted({*sizes_s, *BARS}):
            A = arms("series", r)
            if not (A["sqlite"] and A["duckdb"]):
                known = known and r not in BARS
                continue
            sq = sum(h["ns"] for h in A["sqlite"]["heavy"] if h["class"] == "series_bucket_many_wr")
            dk = sum(h["ns"] for h in A["duckdb"]["heavy"] if h["class"] == "series_bucket_many")
            ratio = dk / sq if sq else float("inf")
            if r in BARS:
                ok = ok and ratio <= BARS[r]
            notes.append(f"{size(r)} {ratio:.2f}" + ("" if r in BARS else " (information)"))
        p(
            f"| time series | pays on DuckDB | numbers |\n|---|---|---|\n| write in SQLite, read in DuckDB | {'NO (wrong answers)' if wrong_series else 'NOT DECIDED' if not known or incomplete else 'yes' if ok else 'NO'} | duckdb(rowid)/sqlite(WITHOUT ROWID): {'; '.join(notes)} |"
        )

    p("\n## Router against always-SQLite on lookups\n")
    p("| trace | rows | router lookup p99 / sqlite lookup p99 | within the limit |")
    p("|---|---|---|---|")
    for t, r in all_groups:
        a, b = look.get((t, r, "router")), look.get((t, r, "sqlite"))
        if a and b and b[0]:
            within = "yes" if a[0] / b[0] <= ROUTER_P99 else "NO"
            if r not in BARS:
                within = "information only"
            elif incomplete:
                within = "NOT DECIDED"
            p(f"| {t} | {r:,} | {a[0] / b[0]:.2f} | {within} |")
    print("\n".join(out))
    if "--strict" in sys.argv and problems:
        print("\n".join(problems), file=sys.stderr)
        sys.exit(1)


main()
