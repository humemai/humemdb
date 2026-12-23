"""Checks and tables of the DuckDB settings study (humemai/humemdb#839).

summarize.py check <result.jsonl> scored <n> starved <m>   n arms built a copy and answered every query on DuckDB,
                                                            and m arms failed over to SQLite
summarize.py check <result.jsonl> tight                     one line per arm: finished, failed over, or died
summarize.py table <results folder>                         Markdown tables over every label
"""

import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

QUERIES = 5


def read(path):
    rows = []
    for line in Path(path).read_text().splitlines():
        if line.startswith("{"):
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                pass  # a line cut off by a kill
    return rows


def arms(rows):
    """The lines of each process, split at its `exit` line."""
    out, lines = [], []
    for r in rows:
        lines.append(r)
        if r["phase"] == "exit":
            out.append(lines)
            lines = []
    return out


def outcome(lines):
    rc = lines[-1]["rc"]
    done = any(r["phase"] == "done" for r in lines)
    works = [r for r in lines if r["phase"] == "build" or r["phase"].startswith("catchup-")]
    queries = [r for r in lines if r["phase"] == "query"]
    answered = len(queries) == QUERIES and all("error" not in q and q["result_rows"] > 0 for q in queries)
    on_duck = sum(q.get("engine") == "DuckDb" for q in queries)
    errors = sum(r[side]["errors"] for r in lines for side in ("write", "read") if side in r)
    if rc != 0 or not done:
        verdict = f"DIED (exit {rc})"
    elif not answered:
        verdict = "a query failed"
    elif on_duck == QUERIES and len(works) == 4 and all(w["ok"] for w in works):
        verdict = "finished on DuckDB"
    else:
        verdict = f"failed over to SQLite ({QUERIES - on_duck} of {QUERIES} queries)"
    return verdict, errors


def check(path, mode, rest):
    found = [(a[-1], *outcome(a)) for a in arms(read(path))]
    for last, verdict, errors in found:
        print(f"{last['arm']} cap {last['cap']} rows {last['rows']}: {verdict}, {errors} failed reads or writes")
    if mode == "tight":
        return 0
    want = {"scored": int(rest[0]), "starved": int(rest[2])}
    scored = sum(v == "finished on DuckDB" and e == 0 for last, v, e in found if last["arm"] != "starved")
    starved = sum(
        v == f"failed over to SQLite ({QUERIES} of {QUERIES} queries)" and e == 0
        for last, v, e in found
        if last["arm"] == "starved"
    )
    print(f"scored arms {scored} of {want['scored']}, starved arms that failed over {starved} of {want['starved']}")
    return 0 if (scored, starved) == (want["scored"], want["starved"]) else 1


def mid(values, digits=1):
    values = [v for v in values if v is not None]
    if not values:
        return "-"
    f = f"{{:,.{digits}f}}".format
    if len(values) == 1:
        return f(values[0])
    return f"{f(statistics.median(values))} ({f(min(values))} to {f(max(values))})"


def table(folder):
    works, queries, ends = defaultdict(list), defaultdict(list), defaultdict(list)
    labels = []
    for path in sorted(Path(folder).glob("*/result.jsonl")):
        if path.parent.name == "smoke":
            continue
        labels.append(path.parent.name)
        for a in arms(read(path)):
            last = a[-1]
            key = (last["rows"], last["cap"])
            ends[(*key, last["arm"])].append(outcome(a))
            for r in a:
                if r["phase"] in ("idle", "build") or r["phase"].startswith("catchup-"):
                    works[(*key, r["phase"], r.get("changed", 0), last["arm"])].append(r)
                elif r["phase"] == "query":
                    queries[(*key, r["query"], last["arm"])].append(r)
    print(f"Labels read: {', '.join(labels)}. Each figure is the median (lowest to highest) over rounds.\n")
    print("## Outcome\n")
    print("| rows | cap | arm | runs | outcome | failed reads or writes |\n|---:|---|---|---:|---|---:|")
    for (rows, cap, arm), found in sorted(ends.items()):
        verdicts = sorted({v for v, _ in found})
        print(f"| {rows:,} | {cap} | {arm} | {len(found)} | {'; '.join(verdicts)} | {sum(e for _, e in found)} |")
    print("\n## Build and catch-up, with one writer and one reader beside it\n")
    print(
        "Threads and RSS are of the whole process, the 4 threads of the harness included (`idle`, with no copy, shows them alone; 2 in the query table). "
        "Latencies in µs.\n"
    )
    print(
        "| rows | cap | phase | changed | arm | ok | copy | wall ms | CPU ms | peak RSS MB | threads | write p50 "
        "| write p99 | write max | writes n | read p50 | read p99 | read max |"
    )
    print("|---:|---|---|---:|---|---|---|" + "---:|" * 11)
    order = {"idle": 0, "build": 1}
    for key, found in sorted(
        works.items(), key=lambda kv: (kv[0][0], kv[0][1], order.get(kv[0][2], 2), kv[0][2], kv[0][4])
    ):
        rows, cap, phase, changed, arm = key
        ok = "-" if phase == "idle" else f"{sum(r['ok'] for r in found)}/{len(found)}"
        how = "; ".join(sorted({r.get("copy", "-") for r in found}))
        cells = [
            mid([r["wall_ms"] for r in found]),
            mid([r["cpu_ms"] for r in found], 0),
            mid([r["rss_peak_kb"] / 1024 for r in found], 0),
            mid([r["threads_peak"] for r in found], 0),
            *[mid([r["write"][k] for r in found], 0) for k in ("p50_us", "p99_us", "max_us", "n")],
            *[mid([r["read"][k] for r in found], 0) for k in ("p50_us", "p99_us", "max_us")],
        ]
        print(f"| {rows:,} | {cap} | {phase} | {changed:,} | {arm} | {ok} | {how} | " + " | ".join(cells) + " |")
    print("\n## Grouping queries\n")
    print("`ms` is the median of the 3 runs after the first one (the first one alone when there was no copy).\n")
    print("| rows | cap | query | arm | engine | first ms | ms | peak RSS MB | threads | SQLite ms |")
    print("|---:|---|---|---|---|" + "---:|" * 5)
    for (rows, cap, query, arm), found in sorted(queries.items()):
        print(
            f"| {rows:,} | {cap} | {query} | {arm} | {'; '.join(sorted({r.get('engine', 'error') for r in found}))} | "
            + " | ".join(
                [
                    mid([r["ms"][0] for r in found]),
                    mid([statistics.median(r["ms"][1:] or r["ms"]) for r in found]),
                    mid([r["rss_peak_kb"] / 1024 for r in found], 0),
                    mid([r["threads_peak"] for r in found], 0),
                    mid([r["sqlite_ms"] for r in found]),
                ]
            )
            + " |"
        )


if __name__ == "__main__":
    if sys.argv[1] == "check":
        sys.exit(check(sys.argv[2], sys.argv[3], sys.argv[4:]))
    table(sys.argv[2])
