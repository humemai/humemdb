"""The parts of one read on the DuckDB copy (humemdb#695, first box), from the files of `sync-parts`: read only.

Usage: summarize.py <file.jsonl> [...]            one table per number of rows and pending changes
       summarize.py --check <pending,...> <file.jsonl>   exit 1 unless every arm has every part, no rebuild in any call,
                                                         and the catch-up parts are nonzero exactly when changes were pending

Reading rule (written before any number exists): per part, the median over the repetitions of the p50 and of the p99 of its
calls. The parts are leaves that never nest; `total` is the library's whole call. The parts must sum to the total within 5%:
the check is on the means over all calls of all repetitions (the sum of the leaves' means plus the mean of `unaccounted` is the mean of `total` by construction,
so the share that matters is the mean of `unaccounted` over the mean of `total`). Over 5% the table says NOT within 5% and the
part that no stamp covers is the finding. `outside` is the harness's wall time minus the library's total (routing, result copy).
"""

import json
import statistics as st
import sys
from collections import defaultdict

WHAT = {
    "entry": "checks of the text, the holder test, the one-statement test, the lock of the copy",
    "snapshot_lease": "taking a reader (or the writer) for the SQLite snapshot",
    "snapshot_begin": "BEGIN on the SQLite snapshot",
    "read_state": "the copy's state rows, schema version, log position (one prepared statement and a pragma)",
    "path_exists": "stat of the copy's file",
    "tables": "listing the tables and their columns in SQLite",
    "cu_log": "catch-up: reading the log window and grouping by table",
    "cu_token": "catch-up: the new token committed in SQLite",
    "cu_begin": "catch-up: BEGIN on the copy",
    "cu_delete": "catch-up: the changed rowids into a temp table, and the DELETE of those rows in the copy",
    "cu_copy": "catch-up: reading the rows again from SQLite and appending them to the copy",
    "cu_meta": "catch-up: the watermark and token written in the copy",
    "cu_commit": "catch-up: COMMIT on the copy",
    "cu_rows": "catch-up: the copy's row estimate after the commit",
    "counts": "the row recount of the guarded tables (skipped when the log has not moved)",
    "rebuild": "a rebuild of the copy (must be 0: the arm is a catch-up)",
    "snapshot_end": "ROLLBACK ending the SQLite snapshot",
    "trim": "deleting the log entries the copy has taken",
    "duck_set": "SET default_null_order on the copy",
    "duck_begin": "BEGIN TRANSACTION READ ONLY on the copy",
    "duck_prepare": "preparing the statement in DuckDB",
    "duck_exec": "executing the statement in DuckDB",
    "duck_fetch": "fetching the rows and converting them",
    "duck_end": "ROLLBACK ending the read transaction on the copy",
    "total": "the library's whole call (analytical_gated)",
    "unaccounted": "per call: total minus the sum of the parts above (no stamp covers it)",
    "wall": "the call as the harness times it",
    "outside": "per call: wall minus total (routing, the result copy)",
}
LEAVES = list(WHAT)[: list(WHAT).index("total")]
CATCH = ["cu_log", "cu_token", "cu_begin", "cu_delete", "cu_copy", "cu_meta", "cu_commit", "cu_rows"]


def load(paths):
    rows = []
    for p in paths:
        with open(p) as f:
            rows += [json.loads(x) for x in f if x.strip()]
    return rows


def cells(rows):
    by = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["kind"] == "parts":
            by[(r["rows"], r["pending"])][r["part"]].append(r)
    return by


def med(rs, key):
    return st.median(r[key] for r in rs)


def wmean(rs):
    """The mean over all calls of all repetitions (the mean of each repetition weighted by its number of calls)."""
    return sum(r["mean_ns"] * r["n"] for r in rs) / sum(r["n"] for r in rs)


def check(pending, rows):
    bad = []
    if not any(r["kind"] == "done" for r in rows):
        bad.append("no done line")
    by = cells(rows)
    for k in pending:
        arm = [v for (n, p), v in by.items() if p == k]
        if not arm:
            bad.append(f"pending {k}: no rows")
            continue
        v = arm[0]
        for part in list(WHAT):
            if part not in v:
                bad.append(f"pending {k}: no {part} row")
        for part, rs in v.items():
            if any(r["n"] <= 0 for r in rs):
                bad.append(f"pending {k} {part}: no calls")
        if "total" in v and not med(v["total"], "p50_ns") > 0:
            bad.append(f"pending {k}: total p50 is 0")
        if "rebuild" in v and any(r["rebuilt"] > 0 for r in v["rebuild"]):
            bad.append(f"pending {k}: a call took the rebuild path, so it is not a catch-up")
        for part in CATCH:
            if part not in v:
                continue
            ran = wmean(v[part]) > 0
            if k > 0 and not ran:
                bad.append(f"pending {k}: {part} was not timed, so the catch-up did not run")
            if k == 0 and ran:
                bad.append(f"pending 0: {part} ran with nothing pending")
        if k == 0 and "counts" in v and med(v["counts"], "mean_ns") > 0:
            bad.append("pending 0: the recount ran (the log did not move, it must be skipped)")
    for b in bad:
        print("CHECK FAILED:", b, file=sys.stderr)
    return 1 if bad else 0


def table(rows):
    def ms(ns):
        return f"{ns / 1e6:.3f}"

    for (n, k), v in sorted(cells(rows).items()):
        reps = len({r["rep"] for r in v["total"]})
        print(f"\n### {n:,} rows, {k:,} changes pending ({reps} repetitions, ms; median over repetitions)\n")
        print("| part | p50 | p99 | mean | what it times |")
        print("|---|---:|---:|---:|---|")
        for part in list(WHAT):
            if part in v:
                rs = v[part]
                print(
                    f"| {part} | {ms(med(rs, 'p50_ns'))} | {ms(med(rs, 'p99_ns'))} | {ms(med(rs, 'mean_ns'))} | {WHAT[part]} |"
                )
        tot = wmean(v["total"])
        leaves = sum(wmean(v[p]) for p in LEAVES if p in v)
        un = wmean(v["unaccounted"])
        share = abs(un) / tot * 100 if tot else 0
        verdict = "within 5%" if share <= 5 else "NOT within 5%"
        print(
            f"\nMeans: parts sum {ms(leaves)} ms, unaccounted {ms(un)} ms, total {ms(tot)} ms: "
            f"unaccounted is {share:.1f}% of the total ({verdict}).\n"
        )
        rebuilt = max(r["rebuilt"] for r in v["rebuild"]) if "rebuild" in v else 0
        if rebuilt:
            print(f"WARNING: {rebuilt} calls took the rebuild path; this arm is not a catch-up.\n")


def main(argv):
    if argv and argv[0] == "--check":
        pending = [int(x) for x in argv[1].split(",")]
        return check(pending, load(argv[2:]))
    table(load(argv))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
