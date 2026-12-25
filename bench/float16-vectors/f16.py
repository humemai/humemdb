"""humemai/humemdb#658: what a float16 vector column would cost and save against float32.

HumemDB 0.6.0 has no float16 column: its vector functions and its index read a BLOB as 32-bit floats. So this is
  stored   both forms written into HumemDB as BLOBs: bytes on disk, load time, and the time to read and score k'
           candidates of the rerank; for float32 also the index build and the query HumemDB answers today
  recall   a numpy study of recall@10 against the exact float32 answer: an exact scan of each form, and a first
           stage on compact codes (8-bit scalar, 1-bit sign) without and with a rerank from either form
run     one repetition (the order of the two forms rotated by --rotation)
summary  the tables over several repetitions"""

import argparse
import hashlib
import importlib.metadata
import json
import os
import shutil
import statistics as st
import subprocess
import sys
import time

import humemdb
import numpy as np

FORMS = {"float32": np.dtype("<f4"), "float16": np.dtype("<f2")}
CANDIDATES = (20, 50, 100, 200)
SCALES = {
    "full": {"rows": None, "queries": 1000, "sql_queries": 100, "rerank_queries": 500, "scan_queries": 30},
    "smoke": {"rows": 3000, "queries": 100, "sql_queries": 10, "rerank_queries": 30, "scan_queries": 5},
}


def peak_rss_mib():
    """This process's own peak (ru_maxrss would carry the parent's over)."""
    with open("/proc/self/status") as f:
        return int(next(line for line in f if line.startswith("VmHWM")).split()[1]) / 1024


def median_ms(ns):
    return float(np.median(ns)) / 1e6


def clustered(dim, rows, queries):
    """Unit vectors around 100 centres: for the smoke on a machine without the public sets."""
    rng = np.random.default_rng(dim)
    centres = rng.standard_normal((100, dim))
    x = centres[rng.integers(0, 100, rows + queries)] + 0.6 * rng.standard_normal((rows + queries, dim))
    x = (x / np.linalg.norm(x, axis=1, keepdims=True)).astype("<f4")
    return x[:rows], x[rows:]


def load_set(data, name, sums, scale):
    d = os.path.join(data, name)
    if not os.path.isdir(d):
        if scale["rows"] is None:
            raise SystemExit(f"{d} is missing: the full run needs the public set")
        dim = int(name.split("-")[2])
        base, q = clustered(dim, scale["rows"], scale["queries"])
        return base, q, None, f"generated clustered unit vectors, {dim} dimensions"
    for f in ("base.npy", "q.npy", "gt.npy"):
        h = hashlib.sha256()
        with open(os.path.join(d, f), "rb") as fh:
            while chunk := fh.read(1 << 22):
                h.update(chunk)
        if h.hexdigest() != sums[f"{name}/{f}"]:
            raise SystemExit(f"{d}/{f} differs from the pinned SHA-256")
    with open(os.path.join(d, "meta.json")) as fh:
        meta = json.load(fh)
    base = np.load(os.path.join(d, "base.npy")).astype("<f4")[: scale["rows"]]
    q = np.load(os.path.join(d, "q.npy")).astype("<f4")[: scale["queries"]]
    gt = np.load(os.path.join(d, "gt.npy"))[: scale["queries"]] if scale["rows"] is None else None
    return base, q, gt, f"{meta['source']}, {meta['dim']} dimensions"


def topk(scores, k):
    """The ids of the k highest scores of each row, in order of score and then id. Which of several rows tied
    for the last place gets in is numpy's partition order (the same in every run)."""
    part = np.argpartition(-scores, k - 1, axis=1)[:, :k]
    s = np.take_along_axis(scores, part, axis=1)
    order = np.lexsort((part, -s), axis=1)
    return np.take_along_axis(part, order, axis=1)


def search(x, q, k, dtype=np.float32):
    """Exact inner-product top k of the unit vectors x for each query, 100 queries at a time."""
    x = x.astype(dtype, copy=False)
    out = [topk(q[i : i + 100].astype(dtype) @ x.T, k) for i in range(0, len(q), 100)]
    return np.concatenate(out)


def recall(found, truth):
    return float(np.mean([len(set(a) & set(b)) / len(b) for a, b in zip(found.tolist(), truth.tolist())]))


def rerank(values, q, candidates, k=10):
    out = np.empty((len(q), k), dtype=np.int64)
    for i, cand in enumerate(candidates):
        cand = np.sort(cand)
        s = values[cand].astype(np.float32) @ q[i]
        out[i] = cand[np.lexsort((cand, -s))[:k]]
    return out


def codes_sq8(x):
    """8 bits a dimension between its minimum and maximum, decoded again for scoring."""
    low, high = x.min(axis=0), x.max(axis=0)
    step = np.where(high > low, (high - low) / 255, 1).astype(np.float32)
    code = np.rint((x - low) / step).astype(np.uint8)
    return code.astype(np.float32) * step + low


def codes_bit(x, mean):
    """1 bit a dimension: the side of the mean. An inner product of these ranks as Hamming distance does."""
    return np.where(x > mean, np.float32(1), np.float32(-1))


def recall_study(base, q, gt):
    truth = search(base, q, 10, np.float64)
    out = {"what": "recall", "queries": len(q), "rows": len(base), "candidates": list(CANDIDATES), "recall": {}}
    if gt is not None:
        out["truth_matches_published"] = recall(truth, gt[:, :10])
    half = base.astype("<f2")
    values = {"float32": base, "float16": half}
    for form, v in values.items():
        out["recall"][f"exact scan|{form}"] = recall(search(v.astype(np.float32), q, 10), truth)
    for code in ("8-bit codes", "1-bit codes"):
        for form, v in values.items():
            x = v.astype(np.float32)
            mean = x.mean(axis=0)
            if code == "8-bit codes":
                cands = search(codes_sq8(x), q, max(CANDIDATES))
            else:
                cands = search(codes_bit(x, mean), codes_bit(q, mean), max(CANDIDATES))
            # the codes are built from the column that is stored, so each form has its own first stage
            out["recall"][f"{code}, no rerank|{form}"] = recall(cands[:, :10], truth)
            for k in CANDIDATES:
                out["recall"][f"{code}, rerank {k}|{form}"] = recall(rerank(v, q, cands[:, :k]), truth)
            if form == "float32":
                np.save(out_path("candidates-" + code[0] + ".npy"), cands)
    a = np.abs(base)
    back = half.astype(np.float32)
    out["range"] = {
        "values": int(base.size),
        "above_65504": int((a > 65504).sum()),
        "nonzero_rounding_to_zero": int(((base != 0) & (half == 0)).sum()),
        "rows_with_one_rounding_to_zero": int(((base != 0) & (half == 0)).any(axis=1).sum()),
        "below_float16_normal": int(((base != 0) & (a < 6.104e-5)).sum()),
        "largest_abs": float(a.max()),
        "max_abs_change": float(np.abs(back - base).max()),
    }
    return out


WORK = ""


def out_path(name):
    return os.path.join(WORK, name)


def database_bytes(path):
    return sum(os.stat(path + s).st_size for s in ("", "-wal") if os.path.exists(path + s))


def settle(cur, path):
    cur.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    cur.fetchall()
    return database_bytes(path)


def drop_cache(path):
    fd = os.open(path, os.O_RDONLY)
    os.fsync(fd)
    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    os.close(fd)


def stored(form, q, scale, truth10):
    """One form in HumemDB. Runs in a process of its own, so that its peak memory is its own."""
    path = out_path(form + ".db")
    x = np.load(out_path(form + ".npy"))
    n, dim = x.shape
    db = humemdb.connect(path)
    cur = db.cursor()
    cur.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, v BLOB NOT NULL)")
    empty = settle(cur, path)
    t = time.perf_counter()
    for i in range(0, n, 1000):
        with db.transaction():
            cur.executemany("INSERT INTO item VALUES (?, ?)", [(j, x[j].tobytes()) for j in range(i, min(i + 1000, n))])
    load_s = time.perf_counter() - t
    table = settle(cur, path)
    r = {
        "what": "stored",
        "form": form,
        "rows": n,
        "dim": dim,
        "value_bytes_per_row": x[0].nbytes,
        "load_s": load_s,
        "table_bytes_per_row": (table - empty) / n,
        "db_bytes": table,
    }
    if form == "float32":
        t = time.perf_counter()
        cur.execute(f"CREATE VECTOR INDEX item_v ON item (v) WITH (metric = 'cosine', dimensions = {dim})")
        r["index_build_s"] = time.perf_counter() - t
        r["index_bytes_per_row"] = (settle(cur, path) - table) / n
        ns, found = [], []
        sql = "SELECT id FROM item ORDER BY vector_distance(v, ?, 'cosine') LIMIT 10"
        cur.execute(sql, (q[0].tobytes(),))
        cur.fetchall()
        for qv in q[: scale["sql_queries"]]:
            blob = qv.tobytes()
            t = time.perf_counter_ns()
            cur.execute(sql, (blob,))
            rows = cur.fetchall()
            ns.append(time.perf_counter_ns() - t)
            found.append([row[0] for row in rows])
        r["sql_query_ms"] = median_ms(ns)
        r["sql_recall"] = recall(np.array(found), truth10[: scale["sql_queries"]])
        r["db_bytes_with_index"] = settle(cur, path)
        r["peak_rss_mib_load_index_query"] = peak_rss_mib()
    db.close()
    return r


def rerank_stored(form, q, scale):
    """The rerank: read k' candidates by key from HumemDB and score them, what the exact stage of a vector
    index does. In a process that holds only the queries and the candidate keys."""
    path = out_path(form + ".db")
    dim = q.shape[1]
    r = {"what": "rerank", "form": form}
    db = humemdb.connect(path)
    cur = db.cursor()
    cands = np.load(out_path("candidates-1.npy"))[: scale["rerank_queries"]]
    for cache in ("warm", "cold"):
        for k in CANDIDATES:
            sql = f"SELECT id, v FROM item WHERE id IN ({','.join('?' * k)})"
            ns = []
            count = len(cands) if cache == "warm" else max(5, len(cands) // 10)
            if cache == "warm":
                for c in cands:
                    cur.execute(sql, [int(i) for i in c[:k]])
                    cur.fetchall()
            for qi in range(count):
                ids = [int(i) for i in cands[qi][:k]]
                if cache == "cold":
                    # HumemDB's own page cache goes with the connection, the system's with fadvise
                    db.close()
                    drop_cache(path)
                    db = humemdb.connect(path)
                    cur = db.cursor()
                    # the schema is read untimed: the float32 file has the index's objects too
                    cur.execute("SELECT id FROM item WHERE id = -1")
                    cur.fetchall()
                t = time.perf_counter_ns()
                cur.execute(sql, ids)
                rows = cur.fetchall()
                v = np.frombuffer(b"".join(row[1] for row in rows), dtype=FORMS[form]).reshape(len(rows), dim)
                s = v.astype(np.float32, copy=False) @ q[qi]
                np.array([row[0] for row in rows])[np.argsort(-s)[:10]]
                ns.append(time.perf_counter_ns() - t)
            r[f"rerank_{cache}_{k}_ms"] = median_ms(ns)
    db.close()
    r["peak_rss_mib"] = peak_rss_mib()
    return r


def scan(form, q):
    """An exact scan in memory with numpy, in a process that holds only this form. numpy has no float16 kernel:
    float16 is converted 4096 rows at a time and scored in float32."""
    x = np.load(out_path(form + ".npy"))
    ns = []
    for qv in q:
        t = time.perf_counter_ns()
        if form == "float32":
            s = x @ qv
        else:
            s = np.concatenate([x[i : i + 4096].astype(np.float32) @ qv for i in range(0, len(x), 4096)])
        np.argpartition(-s, 9)[:10]
        ns.append(time.perf_counter_ns() - t)
    return {
        "what": "scan",
        "form": form,
        "array_bytes": int(x.nbytes),
        "scan_ms": median_ms(ns),
        "peak_rss_mib": peak_rss_mib(),
    }


def misread(dim):
    """What HumemDB 0.6.0 does today with float16 bytes in a vector function: two random unit vectors."""
    db = humemdb.connect(":memory:")
    cur = db.cursor()
    x = np.random.default_rng(1).standard_normal((2, dim))
    x = (x / np.linalg.norm(x, axis=1, keepdims=True)).astype("<f4")
    out = {"what": "misread", "dim": dim, "true cosine distance": float(1 - x[0] @ x[1])}
    for name, args in (
        ("float16 against float16", (x[0].astype("<f2"), x[1].astype("<f2"))),
        ("float16 against a float32 query", (x[0].astype("<f2"), x[1])),
    ):
        try:
            cur.execute("SELECT vector_distance(?, ?, 'cosine')", tuple(a.tobytes() for a in args))
            out[name] = f"answers {cur.fetchall()[0][0]} without an error"
        except humemdb.Error as e:
            out[name] = f"error: {e}"
    db.close()
    return out


def run(a):
    global WORK
    have = importlib.metadata.version("humemdb")
    if have != a.version:
        raise SystemExit(f"humemdb {have} is installed, the kit pins {a.version}")
    scale = SCALES[a.scale]
    with open(a.sums) as f:
        sums = {name: h for h, name in (line.split() for line in f if line.strip())}
    with open(os.path.join(a.out, "results.jsonl"), "w") as f:

        def put(r, **more):
            r.update(more)
            f.write(json.dumps(r) + "\n")
            f.flush()
            print(time.strftime("%H:%M:%S"), r["what"], r.get("set", ""), r.get("form", ""), flush=True)

        put(
            {
                "what": "versions",
                "humemdb": have,
                "sqlite": humemdb.sqlite_version,
                "numpy": np.__version__,
                "python": sys.version,
                "scale": a.scale,
                "sizes": scale,
                "threads": os.environ.get("OMP_NUM_THREADS"),
            }
        )
        forms = list(FORMS)[:: 1 if a.rotation % 2 == 0 else -1]
        for name in a.sets.split(","):
            WORK = os.path.join(a.work, name)
            shutil.rmtree(WORK, ignore_errors=True)
            os.makedirs(WORK)
            base, q, gt, source = load_set(a.data, name, sums, scale)
            put(recall_study(base, q, gt), set=name, source=source)
            np.save(out_path("q.npy"), q)
            np.save(out_path("truth.npy"), search(base, q[: scale["sql_queries"]], 10, np.float64))
            for form in forms:
                np.save(out_path(form + ".npy"), base.astype(FORMS[form]))
            del base
            for what in ("stored", "rerank", "scan"):
                for form in forms:
                    os.sync()
                    p = subprocess.run(
                        [sys.executable, "-I", os.path.abspath(__file__), what, WORK, form, a.scale],
                        stdout=subprocess.PIPE,
                        text=True,
                        check=True,
                    )
                    put(json.loads(p.stdout), set=name)
            put(misread(int(name.split("-")[2])), set=name)
            shutil.rmtree(WORK)


def summary(dirs):
    runs = []
    for d in dirs:
        with open(os.path.join(d, "results.jsonl")) as f:
            runs.append([json.loads(line) for line in f])
    v = runs[0][0]
    print(f"# float16 against float32, {len(runs)} runs (medians)\n")
    print(
        f"humemdb {v['humemdb']}, SQLite {v['sqlite']}, numpy {v['numpy']}, {v['threads']} threads, scale "
        f"{v['scale']}\n"
    )

    def rows_of(what, name, form=None):
        return [
            next(x for x in r if x["what"] == what and x.get("set") == name and (form is None or x["form"] == form))
            for r in runs
        ]

    def fmt(x):
        return "n/a" if x is None else f"{x:.4g}"

    def table(head, rows):
        print("| " + " | ".join(head) + " |")
        print("|" + "---|" * len(head))
        for row in rows:
            print("| " + " | ".join(row) + " |")
        print()

    for name in [r["set"] for r in runs[0] if r["what"] == "recall"]:
        rec = rows_of("recall", name)
        first = rec[0]
        print(f"## {name}: {first['source']}, {first['rows']} rows, {first['queries']} queries\n")
        if "truth_matches_published" in first:
            print(f"Exact answer of this run against the published one: {first['truth_matches_published']:.4f}\n")
        print("Recall@10 against the exact float32 answer (numpy; the same in every run unless the spread says so).\n")
        rows = []
        for key in [k.split("|")[0] for k in first["recall"] if k.endswith("float32")]:
            a, b = ([r["recall"][f"{key}|{form}"] for r in rec] for form in FORMS)
            rows.append(
                [
                    key,
                    f"{st.median(a):.4f}",
                    f"{st.median(b):.4f}",
                    f"{st.median(b) - st.median(a):+.4f}",
                    f"{max(max(a) - min(a), max(b) - min(b)):.4f}",
                ]
            )
        table(["search", "float32", "float16", "float16 minus float32", "spread over runs"], rows)
        print("Range of the stored values: " + ", ".join(f"{k} {x}" for k, x in first["range"].items()) + "\n")
        print("Stored in HumemDB (the index row and the SQL query exist for float32 only).\n")
        keys = [
            "value_bytes_per_row",
            "table_bytes_per_row",
            "load_s",
            "index_build_s",
            "index_bytes_per_row",
            "db_bytes",
            "db_bytes_with_index",
            "sql_query_ms",
            "sql_recall",
            "peak_rss_mib_load_index_query",
        ]
        got = {form: rows_of("stored", name, form) for form in FORMS}

        def med(lines, key):
            return st.median(x[key] for x in lines) if key in lines[0] else None

        table(
            ["measure", "float32", "float16"],
            [[k, fmt(med(got["float32"], k)), fmt(med(got["float16"], k))] for k in keys],
        )
        print("Rerank from HumemDB in a process of its own: median ms a query, and the process's peak memory.\n")
        got = {form: rows_of("rerank", name, form) for form in FORMS}
        keys = [f"rerank_{c}_{k}_ms" for c in ("warm", "cold") for k in CANDIDATES] + ["peak_rss_mib"]
        table(
            ["measure", "float32", "float16"],
            [[k, fmt(med(got["float32"], k)), fmt(med(got["float16"], k))] for k in keys],
        )
        print("The vectors alone in memory, exact scan with numpy (float16 converted 4096 rows at a time).\n")
        got = {form: rows_of("scan", name, form) for form in FORMS}
        table(
            ["measure", "float32", "float16"],
            [
                [k, fmt(med(got["float32"], k)), fmt(med(got["float16"], k))]
                for k in ("array_bytes", "scan_ms", "peak_rss_mib")
            ],
        )
        m = rows_of("misread", name)[0]
        print(
            "HumemDB 0.6.0 given float16 bytes: "
            + "; ".join(f"{k}: {x}" for k, x in m.items() if k not in ("what", "set", "dim"))
            + "\n"
        )
    print(
        "Left out: there is no float16 column in HumemDB, so no index, query, or insert check over float16 runs "
        "in it. The rerank time is Python: it includes the client's row reading and numpy's conversion, not a Rust "
        "kernel with F16C. The first-stage codes are numpy's own (8-bit scalar and 1-bit sign), not tiervec's."
    )


def main():
    global WORK
    cmd = sys.argv[1]
    if cmd in ("stored", "rerank", "scan"):
        WORK, form, scale_name = sys.argv[2], sys.argv[3], sys.argv[4]
        scale = SCALES[scale_name]
        q = np.load(out_path("q.npy"))
        if cmd == "stored":
            r = stored(form, q, scale, np.load(out_path("truth.npy")))
        elif cmd == "rerank":
            r = rerank_stored(form, q, scale)
        else:
            r = scan(form, q[: scale["scan_queries"]])
        print(json.dumps(r))
    elif cmd == "summary":
        summary(sys.argv[2:])
    elif cmd == "run":
        p = argparse.ArgumentParser()
        for name in ("out", "work", "scale", "version", "data", "sums", "sets"):
            p.add_argument("--" + name, required=True)
        p.add_argument("--rotation", type=int, required=True)
        run(p.parse_args(sys.argv[2:]))
    else:
        raise SystemExit(f"unknown command {cmd}")


if __name__ == "__main__":
    main()
