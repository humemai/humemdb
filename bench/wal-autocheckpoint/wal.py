"""humemai/humemdb#911: what a higher wal_autocheckpoint does to commit latency, and what it costs.

run    one repetition: every arm, at both durability settings, without and with a reader process
summary  the tables over several repetitions
The other commands (reader, reads, checkpointer, fill, reopen) are the child processes of `run`."""

import argparse
import atexit
import importlib.metadata
import json
import os
import random
import shutil
import signal
import statistics as st
import subprocess
import sys
import time

import humemdb
import numpy as np

# name: (the writer's wal_autocheckpoint, a second process that runs PRAGMA wal_checkpoint(PASSIVE))
ARMS = {"1000": (1000, False), "4000": (4000, False), "16000": (16000, False), "4000+passive": (4000, True)}
THRESHOLDS = (1000, 4000, 16000)
FRAME = 4120  # bytes of one log frame: a 4096-byte page and its 24-byte header
LOG_LIMIT = 67108864  # HumemDB's journal_size_limit
DIM = 384
BODY = "b" * 200
KINDS = ("row", "node", "vector")
SCALES = {
    "full": {
        "preload": 200_000,
        "preload_vec": 20_000,
        "commits": {"relaxed": 240_000, "strict": 20_000},
        "reads": 3000,
        "reopens": 3,
    },
    "smoke": {
        "preload": 3000,
        "preload_vec": 500,
        "commits": {"relaxed": 6000, "strict": 900},
        "reads": 200,
        "reopens": 1,
    },
}


def size(path):
    try:
        return os.stat(path).st_size
    except FileNotFoundError:
        return 0


def pragma(cur, text):
    cur.execute("PRAGMA " + text)
    return cur.fetchall()


def written_bytes():
    with open("/proc/self/io") as f:
        return int(dict(line.split(": ") for line in f.read().splitlines())["write_bytes"])


def pct(values, q):
    """The smallest value that at least q percent of the values do not exceed."""
    return float(np.percentile(values, q, method="higher"))


def stats(ns):
    ms = np.asarray(ns) / 1e6
    return {"n": len(ms), "p50": pct(ms, 50), "p99": pct(ms, 99), "p999": pct(ms, 99.9), "max": float(ms.max())}


def vector(i):
    v = np.random.default_rng(i % 997).standard_normal(DIM).astype("<f4")
    return (v / np.linalg.norm(v)).tobytes()


VECTORS = [vector(i) for i in range(997)]


def build_template(path, scale):
    db = humemdb.connect(path)
    cur = db.cursor()
    cur.execute("CREATE TABLE mem (id INTEGER PRIMARY KEY, tag INTEGER NOT NULL, body TEXT NOT NULL)")
    cur.execute("CREATE INDEX mem_tag ON mem (tag)")
    cur.execute("CREATE TABLE note (id INTEGER PRIMARY KEY, body TEXT)")
    cur.execute("CREATE TABLE emb (id INTEGER PRIMARY KEY, v BLOB NOT NULL)")
    rng = random.Random(1)
    with db.transaction():
        cur.executemany(
            "INSERT INTO mem VALUES (?, ?, ?)", [(i, rng.randrange(1_000_000), BODY) for i in range(scale["preload"])]
        )
        cur.executemany("INSERT INTO emb VALUES (?, ?)", [(i, VECTORS[i % 997]) for i in range(scale["preload_vec"])])
    cur.execute(f"CREATE VECTOR INDEX emb_v ON emb (v) WITH (metric = 'cosine', dimensions = {DIM})")
    pragma(cur, "wal_checkpoint(TRUNCATE)")
    db.close()


def fresh(template, cell):
    shutil.rmtree(cell, ignore_errors=True)
    os.makedirs(cell)
    path = os.path.join(cell, "w.db")
    shutil.copyfile(template, path)
    os.sync()
    return path


def commit_one(db, cur, i, rng):
    """One small commit (autocommit): a row, a node, or a vector, in turn."""
    kind = i % 3
    if kind == 0:
        cur.execute("INSERT INTO mem VALUES (?, ?, ?)", (10_000_000 + i, rng.randrange(1_000_000), BODY))
    elif kind == 1:
        db.cypher("CREATE (:note {id: $id, body: $body})", {"id": 10_000_000 + i, "body": BODY})
    else:
        cur.execute("INSERT INTO emb VALUES (?, ?)", (10_000_000 + i, VECTORS[i % 997]))


def point(cur, rng, rows):
    cur.execute("SELECT tag, body FROM mem WHERE id = ?", (rng.randrange(rows),))
    cur.fetchall()


def ranged(cur, rng):
    low = rng.randrange(999_000)
    cur.execute("SELECT count(*), sum(length(body)) FROM mem WHERE tag BETWEEN ? AND ?", (low, low + 1000))
    cur.fetchall()


def reader(path, rows):
    """A steady reader in its own process: about one read a millisecond until the stop file appears."""
    db = humemdb.connect(path)
    cur = db.cursor()
    rng = random.Random(2)
    point(cur, rng, rows)
    open(path + ".reading", "w").close()
    ns, i = [], 0
    while i % 64 or not os.path.exists(path + ".stop"):
        t = time.perf_counter_ns()
        ranged(cur, rng) if i % 10 == 9 else point(cur, rng, rows)
        ns.append(time.perf_counter_ns() - t)
        i += 1
        time.sleep(0.001)
    print(json.dumps(stats(ns)))


def checkpointer(path):
    """PRAGMA wal_checkpoint(PASSIVE) through HumemDB in a process of its own, whenever the log has
    changed. It must be HumemDB: another SQLite library writes pages without HumemDB's checksums."""
    db = humemdb.connect(path)
    cur = db.cursor()
    open(path + ".checkpointing", "w").close()
    last, ns, busy, copied = 0, [], 0, 0
    while not os.path.exists(path + ".stop"):
        try:
            now = os.stat(path + "-wal").st_mtime_ns
        except FileNotFoundError:
            now = 0
        if now != last:
            last = now
            t = time.perf_counter_ns()
            was_busy, _, frames = pragma(cur, "wal_checkpoint(PASSIVE)")[0]
            ns.append(time.perf_counter_ns() - t)
            busy += was_busy != 0
            copied += not was_busy and frames > 0
        time.sleep(0.05)
    print(
        json.dumps(
            {
                "runs": len(ns),
                "max_ms": max(ns, default=0) / 1e6,
                "busy": busy,
                "with_frames": copied,
                "written": written_bytes(),
            }
        )
    )
    sys.stdout.flush()
    os._exit(0)  # no close: closing must not add a checkpoint of its own


def child(*args):
    proc = subprocess.Popen(
        [sys.executable, "-I", os.path.abspath(__file__), *map(str, args)], stdout=subprocess.PIPE, text=True
    )
    # a failed run must not leave a reader or a checkpointer behind on the host
    atexit.register(proc.kill)
    return proc


def result_of(proc):
    out, _ = proc.communicate(timeout=600)
    if proc.returncode != 0:
        raise SystemExit(f"a child process failed with {proc.returncode}")
    return json.loads(out)


def wait_for(path, proc):
    end = time.monotonic() + 120
    while not os.path.exists(path):
        if proc.poll() is not None or time.monotonic() > end:
            raise SystemExit(f"a child process did not start: {path}")
        time.sleep(0.01)


def workload(template, work, scale, arm, durability, with_reader, check):
    auto, passive = ARMS[arm]
    path = fresh(template, os.path.join(work, "cell"))
    db = humemdb.connect(path, durability=durability)
    cur = db.cursor()
    pragma(cur, f"wal_autocheckpoint = {auto}")
    settings = {
        k: pragma(cur, k)[0][0]
        for k in ("wal_autocheckpoint", "synchronous", "journal_mode", "journal_size_limit", "page_size")
    }
    if settings["wal_autocheckpoint"] != auto:
        raise SystemExit(f"wal_autocheckpoint did not take: {settings}")
    kids = {}
    if with_reader:
        kids["reader"] = child("reader", path, scale["preload"])
        wait_for(path + ".reading", kids["reader"])
    if passive:
        kids["passive"] = child("checkpointer", path)
        wait_for(path + ".checkpointing", kids["passive"])
    n = scale["commits"][durability]
    rng = random.Random(3)
    ns = np.zeros(n, dtype=np.int64)
    ckpt = np.zeros(n, dtype=bool)
    shrunk = np.zeros(n, dtype=bool)
    wal, max_wal = path + "-wal", 0
    mtime, wal_before = os.stat(path).st_mtime_ns, size(wal)
    io0, total0 = written_bytes(), time.perf_counter()
    for i in range(n):
        t = time.perf_counter_ns()
        commit_one(db, cur, i, rng)
        ns[i] = time.perf_counter_ns() - t
        # only a checkpoint writes the database file, and only journal_size_limit shortens the log
        now, wal_now = os.stat(path).st_mtime_ns, size(wal)
        ckpt[i], mtime = now != mtime, now
        shrunk[i], wal_before = wal_now < wal_before, wal_now
        max_wal = max(max_wal, wal_now)
    total = time.perf_counter() - total0
    open(path + ".stop", "w").close()
    kid = {name: result_of(p) for name, p in kids.items()}
    end_wal = size(wal)
    t = time.perf_counter()
    cur.execute("SELECT (SELECT count(*) FROM mem) + (SELECT count(*) FROM note) + (SELECT count(*) FROM emb)")
    rows = cur.fetchall()[0][0]
    if rows != scale["preload"] + scale["preload_vec"] + n:
        raise SystemExit(f"{rows} rows after {n} commits")
    if check and pragma(cur, "integrity_check") != [("ok",)]:
        raise SystemExit("integrity_check failed")
    t = time.perf_counter()
    db.close()
    close_s = time.perf_counter() - t
    written = written_bytes() - io0 + kid.get("passive", {}).get("written", 0)

    slow = ns >= np.percentile(ns, 99, method="higher")
    r = {
        "what": "workload",
        "arm": arm,
        "durability": durability,
        "reader": with_reader,
        "commits": n,
        "settings": settings,
        "total_s": total,
        "total_with_close_s": total + close_s,
        "close_s": close_s,
        "written_bytes": written,
        "max_wal_bytes": max_wal,
        "end_wal_bytes": end_wal,
        "db_bytes": size(path),
        "all": stats(ns),
        "kinds": {k: stats(ns[j::3]) for j, k in enumerate(KINDS)},
    }
    # with the second checkpointer the database file changes outside the writer's commits: no attribution
    if not passive:
        only = ckpt & ~shrunk
        r["checkpoint_commits"] = stats(ns[only]) if only.any() else {"n": 0}
        r["truncating_commits"] = stats(ns[shrunk]) if shrunk.any() else {"n": 0}
        r["slowest1pct_checkpoint_share"] = float((ckpt | shrunk)[slow].mean())
        r["other_commits"] = stats(ns[~(ckpt | shrunk)])
    else:
        r["truncating_commits"] = stats(ns[shrunk]) if shrunk.any() else {"n": 0}
        r["passive"] = {k: kid["passive"][k] for k in ("runs", "busy", "with_frames", "max_ms")}
    if with_reader:
        r["reads"] = kid["reader"]
    return r


def reads(path, rows, count):
    """Timed reads in a process of their own, which starts with an empty HumemDB cache."""
    db = humemdb.connect(path)
    cur = db.cursor()
    kinds = {}
    for name, call, n in (
        ("point", lambda r: point(cur, r, rows), count),
        ("range", lambda r: ranged(cur, r), count // 3),
    ):
        rng = random.Random(5)
        ns = []
        for _ in range(n):
            t = time.perf_counter_ns()
            call(rng)
            ns.append(time.perf_counter_ns() - t)
        kinds[name] = stats(ns)
    print(json.dumps(kinds))
    sys.stdout.flush()
    os._exit(0)  # no close: closing must not add a checkpoint


def reads_at_log_size(template, work, scale):
    """Reads with a log of 0, 1,000, 4,000, and 16,000 pages, nothing else running. The writer stays open
    (closing the last connection would checkpoint the log)."""
    path = fresh(template, os.path.join(work, "cell"))
    db = humemdb.connect(path)
    cur = db.cursor()
    pragma(cur, "wal_autocheckpoint = 0")
    pragma(cur, "wal_checkpoint(TRUNCATE)")
    rng, i, out = random.Random(4), 0, []
    for pages in (0, *THRESHOLDS):
        while size(path + "-wal") < pages * FRAME:
            commit_one(db, cur, i, rng)
            i += 1
        kinds = result_of(child("reads", path, scale["preload"], scale["reads"]))
        out.append({"what": "reads_at_log", "pages": pages, "wal_bytes": size(path + "-wal"), **kinds})
    db.close()
    return out


def fill(path, pages):
    """Write until the log holds `pages` frames, with no checkpoint, and die by SIGKILL."""
    db = humemdb.connect(path)
    cur = db.cursor()
    pragma(cur, "wal_autocheckpoint = 0")
    pragma(cur, "wal_checkpoint(TRUNCATE)")
    rng, i = random.Random(6), 0
    # stop a few commits short of the threshold, so the log is full and no checkpoint is due
    while size(path + "-wal") < (pages - 30) * FRAME:
        commit_one(db, cur, i, rng)
        i += 1
    os.kill(os.getpid(), signal.SIGKILL)


def reopen(path, pages):
    t = time.perf_counter()
    db = humemdb.connect(path)
    cur = db.cursor()
    point(cur, random.Random(7), 1000)
    opened = time.perf_counter() - t
    pragma(cur, f"wal_autocheckpoint = {pages}")
    t = time.perf_counter()
    cur.execute("INSERT INTO mem VALUES (?, ?, ?)", (99_000_000, 1, BODY))
    first_commit = time.perf_counter() - t
    t = time.perf_counter()
    db.close()
    print(json.dumps({"open_s": opened, "first_commit_s": first_commit, "close_s": time.perf_counter() - t}))


def reopen_after_kill(template, work, scale, pages):
    path = fresh(template, os.path.join(work, "killed"))
    p = child("fill", path, pages)
    p.communicate(timeout=1200)
    if p.returncode != -signal.SIGKILL:
        raise SystemExit(f"fill ended with {p.returncode}, not by SIGKILL")
    r = {"what": "reopen", "pages": pages, "wal_bytes": size(path + "-wal"), "db_bytes": size(path)}
    for cache in ("cold", "warm"):
        runs = []
        for _ in range(scale["reopens"]):
            d = os.path.join(work, "reopen")
            shutil.rmtree(d, ignore_errors=True)
            os.makedirs(d)
            copy = os.path.join(d, "w.db")
            for suffix in ("", "-wal"):
                shutil.copyfile(path + suffix, copy + suffix)
                fd = os.open(copy + suffix, os.O_RDWR)
                os.fsync(fd)
                if cache == "cold":
                    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
                os.close(fd)
            runs.append(result_of(child("reopen", copy, pages)))
        r[cache] = {k: st.median(x[k] for x in runs) for k in runs[0]}
    return r


def run(out, work, scale_name, rotation, version):
    have = importlib.metadata.version("humemdb")
    if have != version:
        raise SystemExit(f"humemdb {have} is installed, the kit pins {version}")
    scale = SCALES[scale_name]
    os.makedirs(work, exist_ok=True)
    template = os.path.join(work, "template.db")
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(template + suffix):
            os.remove(template + suffix)
    build_template(template, scale)
    names = list(ARMS)
    names = names[rotation % len(names) :] + names[: rotation % len(names)]
    with open(os.path.join(out, "results.jsonl"), "w") as f:

        def put(r):
            f.write(json.dumps(r) + "\n")
            f.flush()
            print(
                time.strftime("%H:%M:%S"),
                r["what"],
                r.get("arm", r.get("pages")),
                r.get("durability", ""),
                r.get("reader", ""),
                flush=True,
            )

        put(
            {
                "what": "versions",
                "humemdb": have,
                "sqlite": humemdb.sqlite_version,
                "python": sys.version,
                "scale": scale_name,
                "sizes": scale,
                "order": names,
                "template_bytes": size(template),
            }
        )
        for durability in ("relaxed", "strict"):
            for with_reader in (False, True):
                for arm in names:
                    put(workload(template, work, scale, arm, durability, with_reader, scale_name == "smoke"))
        for r in reads_at_log_size(template, work, scale):
            put(r)
        for pages in THRESHOLDS[rotation % 3 :] + THRESHOLDS[: rotation % 3]:
            put(reopen_after_kill(template, work, scale, pages))
    shutil.rmtree(work, ignore_errors=True)


def load(d):
    with open(os.path.join(d, "results.jsonl")) as f:
        return [json.loads(line) for line in f]


def med(runs, key, path):
    """The median over the runs of one number of the line with `key`; None when the line lacks it."""
    values = []
    for lines in runs:
        r = next(x for x in lines if all(x.get(k) == v for k, v in key.items()))
        for p in path.split("."):
            r = r.get(p) if isinstance(r, dict) else None
        values.append(r)
    return None if any(v is None for v in values) else st.median(values)


def ratios(runs, key, base, path):
    """arm / 1000 in each run."""
    return [med([lines], key, path) / med([lines], base, path) for lines in runs]


def verdict(values):
    """ "clearly" means every run on the same side of 1 and the median more than 10% away."""
    m = st.median(values)
    text = f"{m:.2f} ({min(values):.2f}-{max(values):.2f})"
    if all(v < 1 for v in values) and m < 0.9:
        return text + " better"
    if all(v > 1 for v in values) and m > 1.1:
        return text + " worse"
    return text + " no clear change"


def number(x):
    return f"{x:.0f}" if abs(x) >= 1000 else f"{x:.3g}"


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += [
        "| " + " | ".join("n/a" if c is None else number(c) if isinstance(c, float) else str(c) for c in r) + " |"
        for r in rows
    ]
    return "\n".join(out) + "\n"


def summary(dirs):
    runs = [load(d) for d in dirs]
    v = runs[0][0]
    print(f"# wal_autocheckpoint, {len(runs)} runs (medians)\n")
    print(f"humemdb {v['humemdb']}, SQLite {v['sqlite']}, scale {v['scale']}, sizes {json.dumps(v['sizes'])}\n")
    cells = [(d, rd) for d in ("relaxed", "strict") for rd in (False, True)]
    for durability, rd in cells:
        print(f"## durability {durability}, {'with one reader' if rd else 'no reader'}\n")
        rows, extra, kinds, reads, judged = [], [], [], [], []
        for arm in ARMS:
            key = {"what": "workload", "arm": arm, "durability": durability, "reader": rd}
            g = lambda p: med(runs, key, p)  # noqa: E731
            mib = lambda x: None if x is None else x / 2**20  # noqa: E731
            rows.append(
                [
                    arm,
                    g("all.p50"),
                    g("all.p99"),
                    g("all.p999"),
                    g("all.max"),
                    g("total_s"),
                    mib(g("max_wal_bytes")),
                    mib(g("written_bytes")),
                    g("close_s"),
                ]
            )
            extra.append(
                [
                    arm,
                    g("checkpoint_commits.n"),
                    g("checkpoint_commits.p50"),
                    g("checkpoint_commits.max"),
                    g("truncating_commits.n"),
                    g("truncating_commits.max"),
                    g("other_commits.p99"),
                    g("other_commits.p999"),
                    g("slowest1pct_checkpoint_share"),
                    g("passive.runs"),
                ]
            )
            kinds.append([arm] + [g(f"kinds.{k}.{q}") for k in KINDS for q in ("p99", "p999")])
            if rd:
                reads.append([arm, g("reads.n"), g("reads.p50"), g("reads.p99"), g("reads.p999"), g("reads.max")])
            if arm != "1000":
                base = dict(key, arm="1000")
                judged.append(
                    [arm]
                    + [
                        verdict(ratios(runs, key, base, p))
                        for p in ("all.p50", "all.p99", "all.p999", "total_with_close_s")
                    ]
                )
        print("Commit latency in ms, all kinds.\n")
        print(
            table(
                ["arm", "p50", "p99", "p99.9", "slowest", "total s", "largest log MiB", "written MiB", "close s"], rows
            )
        )
        print("Against 1000, median of the per-run ratios (range), below 1 is faster.\n")
        print(table(["arm", "p50", "p99", "p99.9", "total time with close"], judged))
        print("p99 and p99.9 in ms per kind of commit.\n")
        print(table(["arm"] + [f"{k} {q}" for k in KINDS for q in ("p99", "p99.9")], kinds))
        print(
            "Checkpoint and truncation (ms). A truncating commit is one after which the log file was shorter. "
            "n/a: the second checkpointer writes the database file, so commits cannot be told apart.\n"
        )
        print(
            table(
                [
                    "arm",
                    "checkpoint commits",
                    "their p50",
                    "their slowest",
                    "truncating commits",
                    "their slowest",
                    "other p99",
                    "other p99.9",
                    "share of slowest 1% that checkpoint or truncate",
                    "passive runs",
                ],
                extra,
            )
        )
        if rd:
            print("Reads in the reader process, ms.\n")
            print(table(["arm", "reads", "p50", "p99", "p99.9", "slowest"], reads))
    print("## Reads by size of the log (nothing else running, ms)\n")
    print(
        table(
            ["log pages", "log MiB", "point p50", "point p99", "range p50", "range p99"],
            [
                [
                    p,
                    med(runs, k, "wal_bytes") / 2**20,
                    med(runs, k, "point.p50"),
                    med(runs, k, "point.p99"),
                    med(runs, k, "range.p50"),
                    med(runs, k, "range.p99"),
                ]
                for p in (0, *THRESHOLDS)
                for k in [{"what": "reads_at_log", "pages": p}]
            ],
        )
    )
    print("## Open after SIGKILL with a full log\n")
    rows = []
    for p in THRESHOLDS:
        k = {"what": "reopen", "pages": p}
        rows.append(
            [p, med(runs, k, "wal_bytes") / 2**20]
            + [
                1000 * med(runs, k, f"{c}.{m}")
                for c in ("cold", "warm")
                for m in ("open_s", "first_commit_s", "close_s")
            ]
        )
    print(
        table(
            [
                "threshold",
                "log MiB",
                "cold open ms",
                "cold first commit ms",
                "cold close ms",
                "warm open ms",
                "warm first commit ms",
                "warm close ms",
            ],
            rows,
        )
    )
    for c in ("cold", "warm"):
        for p in THRESHOLDS[1:]:
            r = ratios(runs, {"what": "reopen", "pages": p}, {"what": "reopen", "pages": 1000}, f"{c}.open_s")
            print(f"- {c} open, {p} against 1000: {verdict(r)}")


def main():
    cmd, args = sys.argv[1], sys.argv[2:]
    if cmd == "reader":
        reader(args[0], int(args[1]))
    elif cmd == "reads":
        reads(args[0], int(args[1]), int(args[2]))
    elif cmd == "checkpointer":
        checkpointer(args[0])
    elif cmd == "fill":
        fill(args[0], int(args[1]))
    elif cmd == "reopen":
        reopen(args[0], int(args[1]))
    elif cmd == "summary":
        summary(args)
    elif cmd == "run":
        p = argparse.ArgumentParser()
        for name in ("out", "work", "scale", "version"):
            p.add_argument("--" + name, required=True)
        p.add_argument("--rotation", type=int, required=True)
        a = p.parse_args(args)
        run(a.out, a.work, a.scale, a.rotation, a.version)
    else:
        raise SystemExit(f"unknown command {cmd}")


if __name__ == "__main__":
    main()
