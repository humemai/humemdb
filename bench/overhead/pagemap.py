"""Medians of the page map cost study (bench/overhead/pagemap.sh): one markdown table, numbers
read from the run files, so that nothing is typed by hand.

    uv run --no-project python bench/overhead/pagemap.py OUTDIR
"""

import json
import statistics
import sys
from pathlib import Path

out = Path(sys.argv[1])
cases = ["scan", "lookup", "commit", "checkpoint"]


def perf(case: str, b: str, rep: int) -> dict[str, float]:
    got: dict[str, float] = {}
    for line in (out / f"perf-{case}-{b}-{rep}.txt").read_text().splitlines():
        f = line.split(",")
        if len(f) > 2 and f[0].replace(".", "").isdigit():
            # a hybrid CPU names the event cpu_core/instructions/u; the cores 0-3 are all cpu_core
            got[f[2].split("/", 1)[-1].replace("/", ":") if "/" in f[2] else f[2]] = float(f[0])
    return got


def run(case: str, b: str, rep: int) -> dict:
    lines = (out / f"{case}-{b}-{rep}.jsonl").read_text().splitlines()
    return next(json.loads(l) for l in lines if json.loads(l).get("case") == case)


reps = sorted({int(p.stem.rsplit("-", 1)[1]) for p in out.glob("perf-scan-old-*.txt")})
pages = run("scan", "new", reps[0])["pages"]
print(f"file: {pages} pages of 4096 bytes; {len(reps)} repetitions, order alternating, medians\n")
print("| case | measure | without the map | with the map | change |")
print("|---|---|---:|---:|---:|")


R: dict[tuple[str, str], tuple[float, float]] = {}


def row(case: str, name: str, old: float, new: float, unit: str = "") -> None:
    R[(case, name.split(" per ")[0].split(" (")[0])] = (old, new)
    print(f"| {case} | {name} | {old:,.0f}{unit} | {new:,.0f}{unit} | {100 * (new - old) / old:+.1f} percent |")


for case in cases:
    med = {}
    for b in ("old", "new"):
        user = statistics.median(perf(case, b, r)["instructions:u"] for r in reps)
        kern = statistics.median(perf(case, b, r)["instructions:k"] for r in reps)
        wall = statistics.median(run(case, b, r)["wall_ns"] for r in reps)
        med[b] = (user, kern, wall)
    ops = run(case, "new", reps[0]).get("ops")
    scale = ops or 1
    label = f"per {'scan' if case == 'scan' else 'lookup' if case == 'lookup' else 'commit'}" if ops else "per run"
    row(case, f"user instructions {label}", med["old"][0] / scale, med["new"][0] / scale)
    row(case, f"kernel instructions {label}", med["old"][1] / scale, med["new"][1] / scale)
    row(case, f"wall time {label} (ns)", med["old"][2] / scale, med["new"][2] / scale)
    if case == "checkpoint":
        for b in ("old", "new"):
            ns = [x for r in reps for x in run(case, b, r)["checkpoint_ns"]]
            med[b] = statistics.median(ns)
        row(case, "wal_checkpoint(TRUNCATE) alone (ns)", med["old"], med["new"])
        frames = [x for r in reps for x in run(case, "new", r)["log_frames"]]
        print(f"\nEach timed checkpoint wrote {min(frames):,} to {max(frames):,} frames of the log (median "
              f"{statistics.median(frames):,.0f}) to the database file.")


# the same rows with and without checksums
sizes = json.loads((out / "size-new.jsonl").read_text().splitlines()[1])["sizes"]
print("\n| workload | rows | file with checksums (bytes) | without (bytes) | larger | rows per page, with / without |")
print("|---|---:|---:|---:|---:|---:|")
for z in sizes:
    on, off = z["with_checksums_bytes"], z["without_bytes"]
    print(f"| {z['workload']} | {z['rows']:,} | {on:,} | {off:,} | {100 * (on - off) / off:.3f} percent | "
          f"{z['rows'] / (on / 4096):.2f} / {z['rows'] / (off / 4096):.2f} |")
print(f"\nThe bound: 8 / 4088 = {100 * 8 / 4088:.3f} percent more pages; the map is 8 / 4096 = {100 * 8 / 4096:.3f} percent of the file.")


# the sentences that docs/transactions.md quotes, from the numbers above
def pct(case: str, name: str) -> float:
    old, new = R[(case, name)]
    return 100 * (new - old) / old


def spread(z: dict) -> float:
    return z["rows"] / (z["with_checksums_bytes"] / 4096)


small, big = sizes
frames = statistics.median(x for r in reps for x in run("checkpoint", "new", r)["log_frames"])
ck_old, ck_new = R[("checkpoint", "wal_checkpoint(TRUNCATE) alone")]
scan_extra = (
    (R[("scan", "user instructions")][1] - R[("scan", "user instructions")][0])
    + (R[("scan", "kernel instructions")][1] - R[("scan", "kernel instructions")][0])
) / pages
numbers = {
    "size_sentence": (
        f"in a test of the same rows with and without checksums, {small['rows']:,} small rows made files of "
        f"{small['with_checksums_bytes']:,} and {small['without_bytes']:,} bytes "
        f"({100 * (small['with_checksums_bytes'] - small['without_bytes']) / small['without_bytes']:.1f} percent larger), "
        f"and {big['rows']:,} rows of about 1,000 bytes made a file "
        f"{100 * (big['with_checksums_bytes'] - big['without_bytes']) / big['without_bytes']:.1f} percent larger, "
        f"because a page then holds {spread(big):.2f} rows on average and not {big['rows'] / (big['without_bytes'] / 4096):.2f}: "
        "the bound is the 8 bytes only while rows are small against a page"
    ),
    "cost_sentence": (
        f"8 bytes per page in a file of its own ({8 / 4096 * 100:.3f} percent of the file). Measured against the same build "
        f"without the map, on cores 0-3 of the laptop (5 runs in alternating order, medians; a file of {pages:,} pages): "
        f"a scan that reads all {pages:,} pages from the file takes {pct('scan', 'user instructions'):+.1f} percent user "
        f"instructions ({scan_extra:+.1f} instructions, user and kernel, for each page read); a key lookup "
        f"{pct('lookup', 'user instructions'):+.1f} percent user instructions and {pct('lookup', 'wall time'):+.1f} percent "
        f"time; a commit of 4 row updates with strict durability {pct('commit', 'wall time'):+.1f} percent time "
        f"({pct('commit', 'kernel instructions'):+.1f} percent kernel instructions, the 8-byte writes and one more sync "
        f"for each checkpoint); a checkpoint of about {frames:,.0f} pages {pct('checkpoint', 'wal_checkpoint(TRUNCATE) alone'):+.1f} percent "
        f"time ({ck_old / frames:,.0f} to {ck_new / frames:,.0f} ns for each page)"
    ),
}
(out / "numbers.json").write_text(json.dumps(numbers, indent=1))
