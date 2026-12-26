"""The Python side of the full read of humemdb#985, and the table of all results.

measure <narrow|mixed|long> <rows> <reps> <work-folder> <out.jsonl>
    `execute(...).fetchall()` on two files with the same table: one opened with `duckdb=False` (SQLite), one with
    the defaults. The binding cannot force the copy, so on the second a grouped read is run until the copy is there,
    then each plain read until `cursor.engine` says "duckdb"; only samples that the copy answered count, and a read
    that the router never gives to the copy is written as such.
summary <out.jsonl> <results.json> <cells-per-api>
    The medians and spread. Exits 1 when a cell has no rows, a cell is missing, or the two engines differ.
"""

import gc
import json
import statistics
import sys
import time
from pathlib import Path

WARMUPS = 2
# the same text as `table()` of src/full_read.rs
TABLES = {
    "narrow": (
        "CREATE TABLE narrow(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        "INSERT INTO narrow SELECT n, n * 7919 % 100003, n * 104729 % 1000003 FROM seq",
        [("all", "SELECT * FROM narrow")],
    ),
    "mixed": (
        "CREATE TABLE mixed(id INTEGER PRIMARY KEY, i1 INTEGER, i2 INTEGER, i3 INTEGER, r1 REAL, r2 REAL, "
        "r3 REAL, s1 TEXT, s2 TEXT, s3 TEXT)",
        "INSERT INTO mixed SELECT n, n * 7919 % 100003, n * 104729 % 1000003, n % 10, n / 7.0, n * 0.25, "
        "(n * 31 % 1000) / 1000.0, 'user-' || (n % 5000), 'item number ' || n, "
        "CASE WHEN n % 7 = 0 THEN NULL ELSE 'tag' || (n % 20) END FROM seq",
        [("all", "SELECT * FROM mixed"), ("one", "SELECT i1 FROM mixed")],
    ),
    "long": (
        "CREATE TABLE long(id INTEGER PRIMARY KEY, body TEXT)",
        "INSERT INTO long SELECT n, hex(randomblob(500)) FROM seq",
        [("all", "SELECT * FROM long"), ("one", "SELECT id FROM long")],
    ),
}
# how long the router gets to hand a read to the copy, the build of the copy included
ROUTE_TRIES, ROUTE_SECONDS = 40, 120


def sample(db, sql):
    gc.collect()
    start = time.perf_counter_ns()
    cursor = db.execute(sql)
    rows = cursor.fetchall()
    ns = time.perf_counter_ns() - start
    # independent of the order; both engines are read in this one process, so `hash` agrees
    return ns, cursor.engine, len(rows), sum(map(hash, rows)) & 0xFFFFFFFFFFFFFFFF


def measure(name, rows, reps, work, out):
    import humemdb

    create, fill, reads = TABLES[name]
    connections = {}
    for engine, options in (("sqlite", {"duckdb": False}), ("duckdb", {})):
        path = Path(work) / f"py-{engine}.db"
        for old in Path(work).glob(f"py-{engine}.db*"):
            old.unlink()
        db = humemdb.connect(str(path), **options)
        db.execute(create)
        db.execute(f"WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < {rows}) {fill}")
        db.commit()
        connections[engine] = db
    # the body of `long` is random per file: give the second file the rows of the first
    if name == "long":
        connections["duckdb"].execute("ATTACH DATABASE ? AS other", (str(Path(work) / "py-sqlite.db"),))
        connections["duckdb"].execute("UPDATE long SET body = (SELECT body FROM other.long o WHERE o.id = long.id)")
        connections["duckdb"].commit()
        connections["duckdb"].execute("DETACH DATABASE other")
    # plain reads neither start nor pay for the copy (#1019): a grouped read pays for it first
    build = f"SELECT id, count(*), sum(id) FROM {name} GROUP BY id"
    deadline = time.monotonic() + ROUTE_SECONDS
    for _ in range(ROUTE_TRIES):
        if sample(connections["duckdb"], build)[1] == "duckdb" or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    for read, sql in reads:
        deadline = time.monotonic() + ROUTE_SECONDS
        routed = False
        for _ in range(ROUTE_TRIES):
            if sample(connections["duckdb"], sql)[1] == "duckdb":
                routed = True
                break
            if time.monotonic() > deadline:
                break
            time.sleep(0.5)
        engines = ["sqlite", "duckdb"] if routed else ["sqlite"]
        ns = {engine: [] for engine in engines}
        seen, want, missed = {}, None, 0
        for rep in range(WARMUPS + reps):
            for engine in engines if rep % 2 == 0 else engines[::-1]:
                t, answered, count, total = sample(connections[engine], sql)
                want = want or (count, total)
                if count != rows or (count, total) != want:
                    sys.exit(f"ROWS DIFFER: {sql} on {engine}: {count} rows, sum {total:016x}, first {want}")
                seen[engine] = (count, total)
                if rep >= WARMUPS:
                    if answered == engine:
                        ns[engine].append(t)
                    else:
                        missed += 1
        with open(out, "a") as f:
            for engine in ["sqlite", "duckdb"]:
                count, total = seen.get(engine, (0, 0))
                line = dict(api="python", table=name, read=read, rows=rows, engine=engine, ns=ns.get(engine, []))
                line |= dict(count=count, checksum=f"{total:016x}", routed=routed, samples_on_other_engine=missed)
                f.write(json.dumps(line) + "\n")
    for db in connections.values():
        db.close()
    for old in Path(work).glob("py-*.db*"):
        old.unlink()


def summary(lines, result, per_api):
    cells = {}
    for text in Path(lines).read_text().splitlines():
        line = json.loads(text)
        cells.setdefault((line["api"], line["table"], line["read"], line["rows"]), {})[line["engine"]] = line
    Path(result).write_text(json.dumps([line for cell in cells.values() for line in cell.values()], indent=1) + "\n")
    bad, not_routed, scored = [], [], 0
    print("| api | table | read | rows | SQLite ms: median (min-max) | DuckDB ms: median (min-max) | SQLite / DuckDB |")
    print("|---|---|---|---|---|---|---|")
    for key, cell in cells.items():
        label = " ".join(map(str, key))
        sqlite, duck = cell.get("sqlite"), cell.get("duckdb")
        if not sqlite or not duck or not sqlite["ns"]:
            bad.append(f"no rows: {label}")
            continue
        texts, medians = [], []
        for line in (sqlite, duck):
            if line["ns"]:
                ms = [n / 1e6 for n in line["ns"]]
                medians.append(statistics.median(ms))
                texts.append(f"{medians[-1]:.3f} ({min(ms):.3f}-{max(ms):.3f}), n={len(ms)}")
        if not duck["ns"]:
            # only the Python side may lack the copy: the router, not the harness, picks there
            if key[0] != "python":
                bad.append(f"no rows on duckdb: {label}")
            not_routed.append(label)
            texts.append("not routed")
        elif (sqlite["count"], sqlite["checksum"]) != (duck["count"], duck["checksum"]):
            bad.append(f"rows differ: {label}")
        ratio = f"{medians[0] / medians[1]:.2f}" if len(medians) == 2 else "-"
        print(f"| {' | '.join(map(str, key))} | {texts[0]} | {texts[1]} | {ratio} |")
        scored += 1
    for api in ("rust", "python"):
        n = sum(1 for key in cells if key[0] == api)
        if n != per_api:
            bad.append(f"{api}: {n} cells, expected {per_api}")
    print(f"scored {scored} cells; Python reads the router did not give to the copy: {len(not_routed)}")
    for why in bad:
        print(f"FAIL {why}", file=sys.stderr)
    sys.exit(1 if bad or not scored else 0)


if __name__ == "__main__":
    command, *args = sys.argv[1:]
    if command == "measure":
        measure(args[0], int(args[1]), int(args[2]), args[3], args[4])
    elif command == "summary":
        summary(args[0], args[1], int(args[2]))
    else:
        sys.exit(__doc__)
