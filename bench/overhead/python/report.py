"""Markdown tables from the audit results: uv run python report.py results/audit-YYYYMMDD [--over 1.5]."""

import json
import os
import sys


def us(s):
    if s >= 1:
        return "%.2f s" % s
    if s >= 1e-3:
        return "%.2f ms" % (s * 1e3)
    return "%.1f µs" % (s * 1e6)


def defaults(d):
    m = json.load(open(os.path.join(d, "meta.json")))
    h, p = m["defaults"], m["defaults"]["sqlite3_default"]
    print("| setting | HumemDB (file) | SQLite default (stdlib sqlite3 %s) |" % h["sqlite3_version"])
    print("|---|---|---|")
    for k in (
        "journal_mode",
        "synchronous",
        "cache_size",
        "mmap_size",
        "busy_timeout",
        "wal_autocheckpoint",
        "journal_size_limit",
        "page_size",
        "temp_store",
        "foreign_keys",
        "recursive_triggers",
    ):
        print("| %s | %s | %s |" % (k, h[k], p.get(k, "")))
    print("| SQLite library | %s | %s |" % (h["sqlite_version"], h["sqlite3_version"]))


def main():
    d = sys.argv[1]
    if "--defaults" in sys.argv:
        return defaults(d)
    over = float(sys.argv[sys.argv.index("--over") + 1]) if "--over" in sys.argv else 0
    rows = [json.loads(line) for line in open(os.path.join(d, "results.jsonl"))]
    print("| op | size | HumemDB median | p95 | sqlite3 median | p95 | ratio |")
    print("|---|---|---|---|---|---|---|")
    for r in rows:
        if r["ratio"] is None or r["ratio"] < over:
            continue
        print(
            "| %s | %s | %s | %s | %s | %s | %.2f |"
            % (
                r["op"],
                "{:,}".format(r["size"]) if r["size"] else "",
                us(r["hdb"]["median"]),
                us(r["hdb"]["p95"]),
                us(r["base"]["median"]),
                us(r["base"]["p95"]),
                r["ratio"],
            )
        )
    th = [r for r in rows if "throughput" in r]
    if th:
        print()
        print("| case | HumemDB reads/s | HumemDB writes/s | sqlite3 reads/s | sqlite3 writes/s |")
        print("|---|---|---|---|---|")
        for r in th:
            t = r["throughput"]
            print(
                "| %s | %.0f | %.0f | %.0f | %.0f |"
                % (
                    r["op"],
                    t["hdb"]["reads_s"],
                    t["hdb"]["writes_s"],
                    t["sqlite3"]["reads_s"],
                    t["sqlite3"]["writes_s"],
                )
            )


main()
