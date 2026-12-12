"""#430: read the result files of model_storage.py and apply the pre-registered rules of README.md.

Usage: summarize.py OUT_100K.json OUT_1M.json, or summarize.py OUT.json --no-rules (tables only, one file)
Prints the ratio tables (median over runs of the p50, candidate over baseline) and one verdict per rule:
HOLDS, DOES NOT HOLD, or NOT DECIDED (a figure the rule reads is unstable, or the run is not a result).
Exit 0 when every rule holds or does not hold, 1 when a rule is NOT DECIDED or the run is invalid, 2 on usage.
"""

import json
import sys

args = [a for a in sys.argv[1:] if not a.startswith("--")]
no_rules = "--no-rules" in sys.argv
if len(args) != (1 if no_rules else 2):
    print(__doc__)
    sys.exit(2)
SIZES = (100_000, 1_000_000)
files = [json.load(open(p)) for p in args]
by_size = {f["size"]: f for f in files}
if not no_rules and sorted(by_size) != sorted(SIZES):
    print(f"INVALID: need the sizes {SIZES}, got {sorted(by_size)}")
    sys.exit(1)

SPREAD = 0.5  # rule 2: (max - min) / median of the run p50s of a figure a rule reads
problems = []
if not no_rules:
    for f in files:
        if f["runs"] != 5 or f["ops"] != 2000:
            problems.append(f"size {f['size']}: runs {f['runs']}, ops {f['ops']} (rule 1 needs exactly 5 and 2000)")
if not no_rules:
    for f in files:
        t, w = f.get("throttle_ms"), f.get("wall_s")
        if t is None or w is None:
            problems.append(f"size {f['size']}: no throttle counters in the run file (rule 3 reads them)")
        elif t > 10 * w:  # 1 percent of the wall time, in ms
            problems.append(f"size {f['size']}: throttled {t} ms of {w:.0f} s (rule 3 allows 1 percent)")
if problems:
    print("INVALID: " + "; ".join(problems))
    sys.exit(1)


def cell(model, cand, stat, size):
    return by_size[size]["summary"][model][cand][stat]


def val(model, cand, stat, size):
    c = cell(model, cand, stat, size)
    return c["p50"] if isinstance(c, dict) else c


def spread(model, cand, stat, size):
    c = cell(model, cand, stat, size)
    return (c["p50_max"] - c["p50_min"]) / c["p50"] if isinstance(c, dict) else 0.0


def ratio(model, cand, base, stat, size):
    return val(model, cand, stat, size) / val(model, base, stat, size)


for f in files:
    print(
        f"\n#### {f['size']:,} rows (SQLite {f['sqlite']}, Python {f.get('python', '?')}, {f['runs']} runs, {f['ops']} statements per kind)"
    )
    for model, cands in f["summary"].items():
        print(f"\n**{model}** (p50 / p99 in us, median over runs; spread = (max - min) / median of the run p50)\n")
        stats = [k for k in next(iter(cands.values())) if k != "load_s"]
        print("| candidate | " + " | ".join(stats) + " |")
        print("|---|" + "---|" * len(stats))
        for cand, row in cands.items():
            out = []
            for s in stats:
                c = row[s]
                out.append(
                    f"{c['p50']:.1f} / {c['p99']:.1f} ({(c['p50_max'] - c['p50_min']) / c['p50']:.2f})"
                    if isinstance(c, dict)
                    else f"{c} MiB"
                )
            print(f"| {cand} | " + " | ".join(out) + " |")

if no_rules:
    sys.exit(0)

# a rule: name, baseline, list of (candidate, statement, test on the ratio, text)
verdicts = []


def rule(name, text, checks):
    """checks: list of (model, cand, base, stat, test) read at both sizes; test(ratio) -> bool."""
    detail, ok, unstable = [], True, False
    for model, cand, base, stat, test, label in checks:
        for size in SIZES:
            r = ratio(model, cand, base, stat, size)
            sp = max(spread(model, cand, stat, size), spread(model, base, stat, size))
            if sp > SPREAD:
                unstable = True
            passed = test(r)
            ok = ok and passed
            detail.append(
                f"{cand} {stat} {size // 1000}k {r:.2f}{' unstable' if sp > SPREAD else ''}{'' if passed else ' FAILS'} ({label})"
            )
    verdicts.append((name, text, "NOT DECIDED" if unstable else ("HOLDS" if ok else "DOES NOT HOLD"), detail))


def lt(x):
    return lambda r: r < x


def le(x):
    return lambda r: r <= x


K = "kv"
base = "rowid_blob"
rule(
    "K1",
    "key-value: WITHOUT ROWID with a BLOB value is the choice",
    [
        (K, "without_rowid_blob", base, "file_mib", lt(0.9), "< 0.9"),
        (K, "without_rowid_blob", base, "put_new", lt(0.9), "< 0.9"),
        (K, "without_rowid_blob", base, "get", le(1.1), "<= 1.1"),
        (K, "without_rowid_blob", base, "put_existing", le(1.25), "<= 1.25"),
        (K, "without_rowid_blob", base, "prefix_scan_100", le(1.25), "<= 1.25"),
        (K, "without_rowid_blob", base, "delete", le(1.25), "<= 1.25"),
    ],
)
rule(
    "K2",
    "key-value: typed value columns do not pay",
    [
        (K, "typed_columns", base, "get", lambda r: r >= 0.9, ">= 0.9"),
        (K, "typed_columns", base, "file_mib", lambda r: r >= 0.9, ">= 0.9"),
    ],
)
D, jb = "doc", "json_text_expr_index"
rule(
    "D1",
    "document: an unindexed filter on a field is at least 100 times slower than the indexed one",
    [
        (D, "json_text", jb, "filter_by_field", lambda r: r >= 100, ">= 100"),
    ],
)
rule(
    "D2",
    "document: an expression index and a generated column read the same",
    [
        (D, "json_generated_column", jb, s, lambda r: 0.9 <= r <= 1.1, "0.9 to 1.1")
        for s in ("get_by_id", "filter_by_field", "update_one_field", "insert")
    ],
)
rule(
    "D3",
    "document: JSONB is the size option (smaller, no statement more than 1.25 slower)",
    [
        (D, "jsonb_expr_index", jb, "file_mib", lt(0.9), "< 0.9"),
    ]
    + [
        (D, "jsonb_expr_index", jb, s, le(1.25), "<= 1.25")
        for s in ("get_by_id", "filter_by_field", "update_one_field", "insert")
    ],
)
# D4 is an OR within each size, and must hold at both sizes
_d4, _unstable, _ok = [], False, True
for size in SIZES:
    rf = ratio(D, "shredded_side_table", jb, "file_mib", size)
    ru = ratio(D, "shredded_side_table", jb, "update_one_field", size)
    sp = max(spread(D, c, st, size) for c in ("shredded_side_table", jb) for st in ("file_mib", "update_one_field"))
    _unstable = _unstable or sp > SPREAD
    passed = rf > 1.5 or ru > 1.25
    _ok = _ok and passed
    _d4.append(
        f"{size // 1000}k: file {rf:.2f} (> 1.5), update {ru:.2f} (> 1.25){'' if passed else ' FAILS'}{' unstable' if sp > SPREAD else ''}"
    )
verdicts.append(
    (
        "D4",
        "document: a shredded side table is rejected (file > 1.5 times or update > 1.25 times, at each size)",
        "NOT DECIDED" if _unstable else ("HOLDS" if _ok else "DOES NOT HOLD"),
        _d4,
    )
)
T, tb = "ts", "plain_rowid"
rule(
    "T1",
    "time series: WITHOUT ROWID with key (series, ts) is the choice",
    [
        (T, "without_rowid", tb, "window_1000_points", lt(0.9), "< 0.9"),
        (T, "without_rowid", tb, "avg_whole_series", lt(0.9), "< 0.9"),
        (T, "without_rowid", tb, "append_one_point", le(1.1), "<= 1.1"),
        (T, "without_rowid", tb, "file_mib", lt(1.0), "< 1"),
    ],
)
rule(
    "T2",
    "time series: bucketed rows only if size dominates (against WITHOUT ROWID: file < 0.7, append <= 1.5, window <= 1)",
    [
        (T, "bucketed_blob", "without_rowid", "file_mib", lt(0.7), "< 0.7"),
        (T, "bucketed_blob", "without_rowid", "append_one_point", le(1.5), "<= 1.5"),
        (T, "bucketed_blob", "without_rowid", "window_1000_points", le(1.0), "<= 1"),
    ],
)

print("\n#### Verdicts (rules of README.md)\n")
for name, text, v, detail in verdicts:
    print(f"- {name} {v}: {text}")
    for d in detail:
        print(f"    - {d}")
undecided = [n for n, _, v, _ in verdicts if v == "NOT DECIDED"]
sys.exit(1 if undecided else 0)
