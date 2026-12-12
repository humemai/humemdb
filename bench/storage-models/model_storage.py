"""#430: candidates for key-value, document and time-series storage on SQLite, wall-clock p50 and p99 per statement.

Usage: uv run --no-project python -I model_storage.py OUT.json WORKDIR SIZE [RUNS] [OPS]
Environment: MODELS is a comma list of kv, doc, ts (default all three).
Each run builds a fresh file per candidate (WAL, synchronous NORMAL, one transaction per write statement).
The first version of this script is the one of the screening in the issue; the changes since are MODELS, the
Python version in the report, and the removal of each candidate's files after its measurement. Fixed after
review, before any timed run: the key-value prefix scan covers 100 keys (the screening's covered 10), the bucketed
append opens a new bucket when the last one holds 1,000 points, and the bucketed average is one number per series.
"""

import json
import os
import random
import sqlite3
import statistics
import struct
import sys
import time

out, work, size = sys.argv[1], sys.argv[2], int(sys.argv[3])
runs = int(sys.argv[4]) if len(sys.argv) > 4 else 5
ops = int(sys.argv[5]) if len(sys.argv) > 5 else 2000


def connect(name):
    p = os.path.join(work, name + ".db")
    for s in ("", "-wal", "-shm"):
        if os.path.exists(p + s):
            os.remove(p + s)
    c = sqlite3.connect(p, isolation_level=None)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    return c, p


def drop(p):
    for s in ("", "-wal", "-shm"):
        if os.path.exists(p + s):
            os.remove(p + s)


def bulk(c, sql, rows):
    c.execute("BEGIN")
    c.executemany(sql, rows)
    c.execute("COMMIT")


def timeit(fn, items):
    ts = []
    for it in items:
        t = time.perf_counter_ns()
        fn(it)
        ts.append((time.perf_counter_ns() - t) / 1000)
    ts.sort()
    return {"p50": ts[len(ts) // 2], "p99": ts[int(len(ts) * 0.99)]}


def avg_buckets(rows):
    total = n = 0
    for (v,) in rows:
        k = len(v) // 8
        total += sum(struct.unpack(f"<{k}d", v))
        n += k
    return total / n


def mib(p):
    k = sqlite3.connect(p)
    k.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    k.close()
    return round(os.path.getsize(p) / 2**20, 1)


# ---- key-value: 24 byte keys, 100 byte values
def kv(rng):
    keys = [f"user:{i:014d}:pref" for i in range(size)]

    def val(i):
        return (f"v{i}" * 40)[:100].encode()

    cands = {
        "rowid_blob": (
            "CREATE TABLE kv(k TEXT PRIMARY KEY, v BLOB)",
            "INSERT INTO kv VALUES(?,?)",
            lambda i: (keys[i], val(i)),
            "kv",
        ),
        "without_rowid_blob": (
            "CREATE TABLE kv(k TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID",
            "INSERT INTO kv VALUES(?,?)",
            lambda i: (keys[i], val(i)),
            "kv",
        ),
        "typed_columns": (
            "CREATE TABLE kv(k TEXT PRIMARY KEY, t INT, i INT, r REAL, s TEXT, b BLOB)",
            "INSERT INTO kv VALUES(?,?,?,?,?,?)",
            lambda i: (keys[i], 3, None, None, None, val(i)),
            "kv",
        ),
    }
    res = {}
    for name, (ddl, ins, row, tbl) in cands.items():
        c, p = connect("kv_" + name)
        c.execute(ddl)
        bulk(c, ins, (row(i) for i in range(size)))
        pick = [rng.randrange(size) for _ in range(ops)]
        r = {"file_mib": mib(p)}
        if name == "typed_columns":
            r["get"] = timeit(lambda i: c.execute("SELECT t,i,r,s,b FROM kv WHERE k=?", (keys[i],)).fetchone(), pick)
            r["put_existing"] = timeit(lambda i: c.execute("UPDATE kv SET b=? WHERE k=?", (val(i + 1), keys[i])), pick)
            r["put_new"] = timeit(
                lambda i: c.execute(
                    "INSERT INTO kv VALUES(?,?,?,?,?,?)", (f"new:{i:020d}", 3, None, None, None, val(i))
                ),
                range(ops),
            )
        else:
            r["get"] = timeit(lambda i: c.execute("SELECT v FROM kv WHERE k=?", (keys[i],)).fetchone(), pick)
            r["put_existing"] = timeit(
                lambda i: c.execute(
                    "INSERT INTO kv VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (keys[i], val(i + 1))
                ),
                pick,
            )
            r["put_new"] = timeit(
                lambda i: c.execute("INSERT INTO kv VALUES(?,?)", (f"new:{i:020d}", val(i))), range(ops)
            )
        r["prefix_scan_100"] = timeit(
            lambda i: c.execute(
                "SELECT k FROM kv WHERE k >= ? AND k < ? LIMIT 100", (keys[i][:-7], keys[i][:-7] + "~")
            ).fetchall(),
            pick[: ops // 4],
        )
        r["delete"] = timeit(
            lambda i: c.execute("DELETE FROM kv WHERE k=?", (keys[i],)), list(dict.fromkeys(pick))[: ops // 2]
        )
        res[name] = r
        c.close()
        drop(p)
    return res


# ---- document: 12 fields, query by one field value (about 10 docs share a value)
def doc(rng):
    def mk(i):
        return {
            "id": i,
            "kind": f"k{i % 7}",
            "owner": i % (size // 10 or 1),
            "score": i % 1000,
            "name": f"name{i}",
            "tags": ["a", "b", f"t{i % 50}"],
            "text": "x" * 60,
            "created": 1_700_000_000 + i,
            "flag": bool(i % 2),
            "n1": i * 3,
            "n2": i * 7,
            "n3": i * 11,
        }

    docs = [mk(i) for i in range(size)]
    js = [json.dumps(d) for d in docs]
    nowners = size // 10 or 1
    res = {}
    cands = {
        "json_text": ["CREATE TABLE d(id INTEGER PRIMARY KEY, j TEXT)"],
        "json_text_expr_index": [
            "CREATE TABLE d(id INTEGER PRIMARY KEY, j TEXT)",
            "CREATE INDEX di ON d(json_extract(j,'$.owner'))",
        ],
        "jsonb_expr_index": [
            "CREATE TABLE d(id INTEGER PRIMARY KEY, j BLOB)",
            "CREATE INDEX di ON d(json_extract(j,'$.owner'))",
        ],
        "json_generated_column": [
            "CREATE TABLE d(id INTEGER PRIMARY KEY, j TEXT, owner INT GENERATED ALWAYS AS (json_extract(j,'$.owner')) VIRTUAL)",
            "CREATE INDEX di ON d(owner)",
        ],
        "shredded_side_table": [
            "CREATE TABLE d(id INTEGER PRIMARY KEY, j TEXT)",
            "CREATE TABLE f(id INT, k TEXT, v, PRIMARY KEY(id,k)) WITHOUT ROWID",
            "CREATE INDEX fi ON f(k, v)",
        ],
    }
    for name, ddl in cands.items():
        c, p = connect("doc_" + name)
        for s in ddl:
            c.execute(s)
        wrap = "jsonb(?)" if name == "jsonb_expr_index" else "?"
        t0 = time.perf_counter()
        bulk(c, f"INSERT INTO d(id,j) VALUES(?,{wrap})", ((i, js[i]) for i in range(size)))
        if name == "shredded_side_table":
            bulk(
                c,
                "INSERT INTO f VALUES(?,?,?)",
                (
                    (i, k, v if not isinstance(v, (list, bool)) else json.dumps(v))
                    for i in range(size)
                    for k, v in docs[i].items()
                    if k != "id"
                ),
            )
        r = {"file_mib": mib(p), "load_s": round(time.perf_counter() - t0, 2)}
        pick = [rng.randrange(size) for _ in range(ops)]
        sel = "json(j)" if name == "jsonb_expr_index" else "j"
        r["get_by_id"] = timeit(lambda i: c.execute(f"SELECT {sel} FROM d WHERE id=?", (i,)).fetchone(), pick)
        if name == "shredded_side_table":
            r["filter_by_field"] = timeit(
                lambda o: c.execute("SELECT id FROM f WHERE k='owner' AND v=?", (o,)).fetchall(),
                [rng.randrange(nowners) for _ in range(ops // 4)],
            )

            def upd(i):
                c.execute("BEGIN")
                c.execute("UPDATE d SET j=json_set(j,'$.score',?) WHERE id=?", (i, i))
                c.execute("UPDATE f SET v=? WHERE id=? AND k='score'", (i, i))
                c.execute("COMMIT")

            r["update_one_field"] = timeit(upd, pick)
        else:
            q = "owner" if name == "json_generated_column" else "json_extract(j,'$.owner')"
            r["filter_by_field"] = timeit(
                lambda o: c.execute(f"SELECT id FROM d WHERE {q}=?", (o,)).fetchall(),
                [rng.randrange(nowners) for _ in range(ops // 4 if name != "json_text" else 5)],
            )
            fn = "jsonb_set" if name == "jsonb_expr_index" else "json_set"
            r["update_one_field"] = timeit(
                lambda i: c.execute(f"UPDATE d SET j={fn}(j,'$.score',?) WHERE id=?", (i, i)), pick
            )
        r["insert"] = timeit(
            lambda i: c.execute(f"INSERT INTO d(id,j) VALUES(?,{wrap})", (size + i, json.dumps(mk(size + i)))),
            range(ops // 2),
        )
        res[name] = r
        c.close()
        drop(p)
    return res


# ---- time series: 100 series, size points each series interleaved in time; append, one-series window of 1000 points
def ts(rng):
    nser = 100
    per = size // nser
    t0 = 1_700_000_000
    res = {}
    for name in ["plain_rowid", "without_rowid", "bucketed_blob"]:
        c, p = connect("ts_" + name)
        if name == "plain_rowid":
            c.execute("CREATE TABLE t(series INT, ts INT, v REAL)")
            c.execute("CREATE INDEX ti ON t(series, ts)")
            bulk(c, "INSERT INTO t VALUES(?,?,?)", ((s, t0 + k, float(k)) for k in range(per) for s in range(nser)))
        elif name == "without_rowid":
            c.execute("CREATE TABLE t(series INT, ts INT, v REAL, PRIMARY KEY(series, ts)) WITHOUT ROWID")
            bulk(c, "INSERT INTO t VALUES(?,?,?)", ((s, t0 + k, float(k)) for s in range(nser) for k in range(per)))
        else:  # one row per series and 1000 points: first timestamp and packed doubles, one per second
            c.execute("CREATE TABLE t(series INT, b0 INT, vals BLOB, PRIMARY KEY(series, b0)) WITHOUT ROWID")
            bulk(
                c,
                "INSERT INTO t VALUES(?,?,?)",
                (
                    (s, t0 + b * 1000, struct.pack("<1000d", *[float(b * 1000 + j) for j in range(1000)]))
                    for s in range(nser)
                    for b in range(per // 1000)
                ),
            )
        r = {"file_mib": mib(p)}
        nxt = [t0 + per]
        if name != "bucketed_blob":

            def app(i):
                c.execute("INSERT INTO t VALUES(?,?,?)", (i % nser, nxt[0] + i // nser, 1.0))

            r["append_one_point"] = timeit(app, range(ops))
        else:

            def app(i):  # a point into the open bucket: read, extend, write back; a full bucket opens the next one
                s = i % nser
                row = c.execute("SELECT b0, vals FROM t WHERE series=? ORDER BY b0 DESC LIMIT 1", (s,)).fetchone()
                if len(row[1]) // 8 >= 1000:
                    c.execute("INSERT INTO t VALUES(?,?,?)", (s, row[0] + 1000, struct.pack("<d", 1.0)))
                else:
                    c.execute(
                        "UPDATE t SET vals=? WHERE series=? AND b0=?", (row[1] + struct.pack("<d", 1.0), s, row[0])
                    )

            r["append_one_point"] = timeit(app, range(ops))
        starts = [rng.randrange(max(1, per - 1000)) for _ in range(ops // 4)]
        sers = [rng.randrange(nser) for _ in starts]
        pairs = list(zip(sers, starts))
        if name != "bucketed_blob":
            r["window_1000_points"] = timeit(
                lambda a: c.execute(
                    "SELECT ts, v FROM t WHERE series=? AND ts >= ? AND ts < ?", (a[0], t0 + a[1], t0 + a[1] + 1000)
                ).fetchall(),
                pairs,
            )
            r["avg_whole_series"] = timeit(
                lambda s: c.execute("SELECT avg(v) FROM t WHERE series=?", (s,)).fetchone(), sers[:50]
            )
        else:

            def win(a):
                s, st = a
                lo = (st // 1000) * 1000
                out = []
                for b0, vals in c.execute(
                    "SELECT b0, vals FROM t WHERE series=? AND b0 >= ? AND b0 < ?", (s, t0 + lo, t0 + st + 1000)
                ).fetchall():
                    n = len(vals) // 8
                    out.extend(zip(range(b0, b0 + n), struct.unpack(f"<{n}d", vals)))
                return [x for x in out if t0 + st <= x[0] < t0 + st + 1000]

            r["window_1000_points"] = timeit(win, pairs)
            r["avg_whole_series"] = timeit(
                lambda s: avg_buckets(c.execute("SELECT vals FROM t WHERE series=?", (s,)).fetchall()), sers[:50]
            )
        res[name] = r
        c.close()
        drop(p)
    return res


def throttle_ms():
    """Thermal throttle time (ms) of the cores this process may run on: the largest core counter
    and the largest package counter, summed; None where the counters are not readable."""
    core, pkg = [], []
    for c in os.sched_getaffinity(0):
        d = f"/sys/devices/system/cpu/cpu{c}/thermal_throttle/"
        try:
            core.append(int(open(d + "core_throttle_total_time_ms").read()))
            pkg.append(int(open(d + "package_throttle_total_time_ms").read()))
        except OSError:
            return None
    return max(core) + max(pkg) if core else None


models = os.environ.get("MODELS", "kv,doc,ts").split(",")
assert all(m in ("kv", "doc", "ts") for m in models), models
report = {
    "sqlite": sqlite3.sqlite_version,
    "python": sys.version.split()[0],
    "size": size,
    "runs": runs,
    "ops": ops,
    "models": models,
    "results": {},
}
t_start, throttle_start = time.time(), throttle_ms()
for r in range(runs):
    rng = random.Random(1000 + r)
    for model, fn in (("kv", kv), ("doc", doc), ("ts", ts)):
        if model not in models:
            continue
        report["results"].setdefault(model, []).append(fn(rng))
# summary: median over runs of p50 and p99, and min to max of the p50
summ = {}
for model, rl in report["results"].items():
    summ[model] = {}
    for cand in rl[0]:
        summ[model][cand] = {}
        for k, v in rl[0][cand].items():
            if isinstance(v, dict):
                p50 = [x[cand][k]["p50"] for x in rl]
                p99 = [x[cand][k]["p99"] for x in rl]
                summ[model][cand][k] = {
                    "p50": statistics.median(p50),
                    "p99": statistics.median(p99),
                    "p50_min": min(p50),
                    "p50_max": max(p50),
                }
            else:
                summ[model][cand][k] = statistics.median([x[cand][k] for x in rl])
report["summary"] = summ
report["wall_s"] = time.time() - t_start
end = throttle_ms()
report["throttle_ms"] = None if end is None or throttle_start is None else end - throttle_start
json.dump(report, open(out, "w"), indent=1)
print("done")
