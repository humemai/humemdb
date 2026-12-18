"""Replay the break-even rule of `worth.rs` on the router arm of the `route-scenario` kit (humemdb#651, #688).

Usage: replay_scenario.py <results-dir> [worth.rs]. The folder holds `<trace>-<size>-router-t4.jsonl`, `-sqlite.jsonl` and
`-duckdb-t4.jsonl` of one run. For each trace and size it takes the reads that the cost rule alone sent to SQLite (reason
`SQLite is enough`, every one of them ran on SQLite in the run), recomputes the verdict read by read with the old constants
(7.35 ms plus 29.9 us a change; it must reproduce the run's `wait`) and with the constants of `worth.rs`, keeping the sum of missed savings
and the backlog as the router does (a catch-up zeroes both), and prints how many reads the new rule sends to DuckDB, and the seconds of
those reads: as they ran on SQLite, as the new rule would run them (the always-DuckDB arm's read time without its own sync, plus the
predicted catch-up when one is taken), and the oracle (the faster of SQLite and the always-DuckDB arm with its sync, per read).
The predicted catch-up is the rule's own line, which the 36 cells of the kit stay within 1.45 times of, so the new time is a
replay and not a measurement. Nothing is written.
"""

import json
import pathlib
import re
import sys

res = pathlib.Path(sys.argv[1])
src = (
    pathlib.Path(sys.argv[2])
    if len(sys.argv) > 2
    else pathlib.Path(__file__).resolve().parent.parent.parent / "crates/humemdb/src/worth.rs"
)
text = src.read_text()


def const(name):
    return float(re.search(rf"pub const {name}: f64 = ([0-9_.]+);", text).group(1).replace("_", ""))


BASE, PER_ROW, PER_CHANGE = const("CATCHUP_BASE_NS"), const("CATCHUP_NS_PER_ROW"), const("CATCHUP_NS_PER_CHANGE")
SQLITE_FIXED = 0.03e6  # ns, as in `cost::SQLITE_FIXED_NS`


def OLD(rows, pending):
    return (7.35e6 + pending * 29_900.0) if pending > 0 else 0.0


def NEW(rows, pending):
    return (BASE + PER_ROW * rows + PER_CHANGE * pending) if pending > 0 else 0.0


def load(name):
    return [r for r in map(json.loads, open(res / name)) if r["k"] == "heavy"]


def replay(reads, wait):
    """Reads the rule alone refused: indexes that go to DuckDB with this wait function, and the catch-ups taken."""
    missed, offset, out, catchups = 0.0, 0, {}, []
    for i, (x, rows, sav) in enumerate(reads):
        pending = x["pending_rows"] - offset
        w = wait(rows, pending)
        if sav > 0 and sav + missed > w:
            out[i] = w
            missed, offset = 0.0, x["pending_rows"]
            catchups.append(pending)
        elif sav > 0:
            missed += sav
    return out, catchups


print(
    "| trace | size | refused reads | old rule: to DuckDB | new rule: to DuckDB | catch-ups taken | SQLite s (as run) | new rule s | oracle s | gained s | left to the oracle s |"
)
print("|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|")
for size in ("1m", "10m"):
    for trace in ("tune", "held"):
        r, s, d = (load(f"{trace}-{size}-{a}.jsonl") for a in ("router-t4", "sqlite", "duckdb-t4"))
        assert len(r) == len(s) == len(d)
        idx, reads = [], []
        for j, (x, y, z) in enumerate(zip(r, s, d)):
            p = re.findall(r"\(predicted ([\d.]+) ms", x["reason"])
            rows = re.search(r"DuckDB scans (\d+) rows", x["reason"])
            if not x["reason"].startswith("SQLite is enough") or len(p) < 2 or not rows:
                continue
            idx.append(j)
            reads.append((x, float(rows.group(1)), SQLITE_FIXED + (float(p[0]) - float(p[1])) * 1e6))
        # the router arm never caught up in this run, so its backlog only grows; the replay's offset relies on it
        backlog = [x["pending_rows"] for x in r]
        assert backlog == sorted(backlog), "the router arm caught up: the replay cannot take its backlog as cumulative"
        # the old rule must reproduce the run: no read of this set went to DuckDB
        old, _ = replay(reads, OLD)
        new, catchups = replay(reads, NEW)
        sq = sum(s[j]["ns"] for j in idx)
        # the replay's read time on DuckDB: the always-DuckDB arm's read without its own sync, and the rule's catch-up
        after = sum((d[j]["ns"] - d[j]["sync_ns"] + new[i]) if i in new else s[j]["ns"] for i, j in enumerate(idx))
        oracle = sum(min(s[j]["ns"], d[j]["ns"]) for j in idx)
        print(
            f"| {trace} | {size} | {len(idx)} | {len(old)} | {len(new)} | {', '.join(f'{c:,}' for c in catchups[:6])}{' ...' if len(catchups) > 6 else ''} | "
            f"{sq / 1e9:.1f} | {after / 1e9:.1f} | {oracle / 1e9:.1f} | {(sq - after) / 1e9:.1f} | {(after - oracle) / 1e9:.1f} |"
        )
