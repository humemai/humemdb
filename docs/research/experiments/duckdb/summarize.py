"""Tables for the note from the result files (build-*.json, oracle.json, attach.json, copy.json, freshness-*.json,
*.time). Every figure of the note outside routing.md comes from here.

Run: uv run --no-project python summarize.py RESULTS_DIR > RESULTS_DIR/summary.md
"""

import glob
import json
import math
import os
import re
import sys


def load(res, name):
    p = os.path.join(res, name)
    return json.load(open(p)) if os.path.exists(p) else None


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"]
    return "\n".join(out + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows])


def gmean(xs):
    return math.exp(sum(math.log(x) for x in xs) / len(xs))


def main(res):
    b = load(res, "build-oracle.json")
    o = load(res, "oracle.json")
    a = load(res, "attach.json")
    c = load(res, "copy.json")
    out = []

    out += ["## Data and files", "", table(["item", "value"], [
        ["rows", ", ".join(f"{k} {v:,}" for k, v in sorted(b["rows"].items(), key=lambda kv: -kv[1]))],
        ["SQLite file with indexes (MiB)", b["sqlite_size_mib"]],
        ["DuckDB copy file, same tables (MiB)", b["duckdb_size_mib"]],
        ["Parquet snapshot, same tables (MiB)", a["snapshot_size_mib"]],
        ["load into SQLite (ms)", f"{b['steps_ms']['load_sqlite']:,}"],
        ["SQLite indexes and ANALYZE (ms)", f"{b['steps_ms']['sqlite_indexes'] + b['steps_ms']['sqlite_analyze']:,}"],
        ["load into DuckDB (ms)", f"{b['steps_ms']['load_duckdb']:,}"],
        ["SQLite page cache", f"PRAGMA cache_size = {b['sqlite_cache_size']} (the default)"],
    ]), ""]

    # Options: speed against SQLite, geometric mean over the statements where each family wins.
    sts = o["statements"]
    ana = [s for s in sts if s["duckdb"]["median_ms"] < s["sqlite"]["median_ms"]]
    look = [s for s in sts if s not in ana]
    rows = []
    for label, get in (("DuckDB copy", lambda s: s["duckdb"]["median_ms"]),
                       ("DuckDB on the attached file (separate process)", lambda s: a["attach"][s["id"]]["median_ms"]),
                       ("DuckDB on a Parquet snapshot", lambda s: a["parquet"][s["id"]]["median_ms"])):
        sp = gmean([s["sqlite"]["median_ms"] / get(s) for s in ana])
        lk = gmean([get(s) / s["sqlite"]["median_ms"] for s in look])
        worst = max(ana, key=lambda s: get(s) / s["sqlite"]["median_ms"])
        slower = sum(get(s) > s["sqlite"]["median_ms"] for s in ana)
        rows.append([label, f"{sp:.1f}x faster", f"{gmean([get(s) / s['duckdb']['median_ms'] for s in ana]):.1f}x",
                     f"{slower} of {len(ana)}", f"{worst['id']}, {get(worst) / worst['sqlite']['median_ms']:.2f}",
                     f"{lk:.0f}x slower"])
    out += [f"## Speed of each option against SQLite ({len(ana)} analytical statements, {len(look)} lookups; "
            "geometric means of the per-statement median ratios)", "",
            table(["option", "analytical, against SQLite", "analytical, time against the copy",
                   "analytical statements slower than SQLite", "worst analytical statement, time / SQLite's",
                   "lookups, against SQLite"], rows), ""]
    out += [f"Answers: {sum(s['same_answer'] for s in sts)} of {len(sts)} statements returned the same answer in SQLite "
            "and in the DuckDB copy.", ""]
    out += [f"Parquet snapshot: {a['snapshot_ms_total']:,} ms for all tables through the attached file "
            f"(lineitem {a['snapshot_ms']['lineitem']:,} ms), {a['snapshot_size_mib']} MiB.", ""]

    # The maintained copy.
    ap = c["apply"]
    rows = []
    for n in (1, 100, 10_000, 100_000):
        rows.append([f"{n:,}"] + [ap[f"{v}_{n}"]["total_ms"] for v in ("no_index", "index", "memory_no_index")]
                    + [ap[f"no_index_{n}"]["read_sqlite_ms"], ap[f"no_index_{n}"]["peak_rss_delta_mib"]])
    out += [f"## Applying changes to a copy of lineitem ({c['copy_rows']:,} rows; medians of 3, ms)", "",
            table(["changes (a third each inserts, updates, deletes)", "file copy, no index", "file copy, unique index on the key",
                   "copy in memory, no index", "of which reading SQLite (no index)", "peak RSS +MiB (no index)"], rows), ""]
    w = c["writer_txn_median_ms"]
    out += [table(["item", "value"], [
        ["initial copy of lineitem through the store's own connection (ms)", f"{c['initial_copy_ms']:,}"],
        ["peak RSS above start during it (MiB)", c["initial_copy_peak_rss_delta_mib"]],
        ["lineitem copy file after the initial copy, then after all applies (MiB)", f"{c['copy_size_mib']}, {c['copy_size_mib_end']}"],
        ["building the unique index on the copy's key (ms)", c["copy_index_build_ms"]],
        ["copying the file copy into memory (ms), and its RSS growth (MiB)", f"{c['memory_copy_ms']:,}, {c['memory_copy_rss_delta_mib']:,}"],
        ["process RSS at the end, with the file and the memory copy open (MiB)", f"{c['rss_mib_end']:,}"],
        ["copy equals SQLite afterwards (rows, sum, key sum): file, memory", f"{c['equal_after_file'][2]}, {c['equal_after_memory'][2]}"],
        ["writer transaction, 1 row, without and with the triggers (ms)", f"{w['none_1']}, {w['triggers_1']}"],
        ["writer transaction, 100 rows, without and with the triggers (ms)", f"{w['none_100']}, {w['triggers_100']}"],
    ]), ""]

    # Freshness.
    rows = []
    for store in ("file", "memory"):
        f = load(res, f"freshness-{store}.json")
        alone = {r["rate"]: r["writer"] for r in f["runs"] if r["mode"] == "writer alone"}
        for r in f["runs"]:
            if r["mode"] == "writer alone":
                continue
            rows.append([store, f"{r['rate']:g} x {r['rows']}", r["mode"], r["apply_ms"]["p50"], r["apply_ms"]["p95"],
                         r["changed_rows_per_apply"]["p50"], r["staleness_ms_at_query"]["p50"], r["staleness_ms_at_query"]["p95"],
                         r["staleness_ms_at_query"]["max"], r["duckdb_query_ms_p50"], r["sqlite_query_ms_p50_under_writes"],
                         f"{alone[r['rate']]['commit_p99_ms']} / {r['writer']['commit_p99_ms']}"])
        out_eq = f["equal_after"][2]
    out += ["## Freshness while a writer commits (memories, 15 s per row, a query every 100 ms)", "",
            table(["copy", "commits/s x rows", "mode", "apply p50 ms", "apply p95 ms", "changed rows per apply p50",
                   "staleness p50 ms", "staleness p95 ms", "staleness max ms", "DuckDB query p50 ms",
                   "SQLite same query p50 ms", "writer commit p99 ms alone / with reader"], rows), "",
            f"Copy equals SQLite after the runs: {out_eq}.", ""]

    # Peak memory of each step's process (GNU time).
    rows = []
    for p in sorted(glob.glob(os.path.join(res, "*.time"))):
        txt = open(p).read()
        m = re.search(r"Maximum resident set size \(kbytes\): (\d+)", txt)
        e = re.search(r"Elapsed \(wall clock\) time \(h:mm:ss or m:ss\): (\S+)", txt)
        if m:
            rows.append([os.path.basename(p)[:-5], f"{int(m.group(1)) / 1024:,.0f}", e.group(1) if e else ""])
    out += ["## Peak resident memory and wall time of each step's process", "",
            table(["step", "peak RSS MiB", "wall time"], rows), ""]
    print("\n".join(out))


if __name__ == "__main__":
    main(sys.argv[1])
