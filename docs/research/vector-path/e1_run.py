"""Vector path experiment for humemdb#14: vec1 and sqlite-vec on one SQLite file.

usage: e1_run.py STEP [ARM]    (run from the work directory that holds vec1.so and data/)
Every step appends JSON lines to out.jsonl. Latency is directional: shared laptop, not pinned.
"""
import json
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

import apsw
import numpy as np
import sqlite_vec

DIM, K = 768, 10
DATA = Path("data")
SHARES = [0.5, 0.1, 0.01, 0.001]
NPROBES = [4, 8, 16, 32, 64]
NQ = 200


def emit(**kw):
    line = json.dumps(kw)
    print(line, flush=True)
    with open("out.jsonl", "a") as f:
        f.write(line + "\n")


def connect(db):
    c = apsw.Connection(db)
    c.enable_load_extension(True)
    c.load_extension("./vec1.so")
    sqlite_vec.load(c)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.setbusytimeout(10000)
    return c


def vectors(name):
    return np.memmap(DATA / name, dtype=np.float32, mode="r").reshape(-1, DIM)


def buckets(n):
    # random attribute 0..999, independent of the vector; share s allows bucket < s*1000
    return np.random.default_rng(7).permutation(n) % 1000


def db_bytes(c, db):
    c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    return os.path.getsize(db)


def create(c, arm):
    if arm == "plain":
        c.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, emb BLOB, bucket INTEGER)")
    elif arm == "sqlitevec":
        c.execute(f"CREATE VIRTUAL TABLE v USING vec0(id INTEGER PRIMARY KEY, emb float[{DIM}] distance_metric=cosine, bucket INTEGER)")
    else:
        c.execute("CREATE VIRTUAL TABLE v USING vec1(vector, bucket)")


def insert_sql(arm):
    if arm == "plain":
        return "INSERT INTO items(id, emb, bucket) VALUES(?,?,?)"
    if arm == "sqlitevec":
        return "INSERT INTO v(id, emb, bucket) VALUES(?,?,?)"
    return "INSERT INTO v(rowid, vector, bucket) VALUES(?,?,?)"


def load(c, arm, x, b, n):
    with c:
        c.executemany(insert_sql(arm), ((i, x[i].tobytes(), int(b[i])) for i in range(n)))


def step_build(arm):
    x = vectors("vectors.f32")
    n = len(x)
    b = buckets(n)
    db = f"{arm}.db"
    for s in ("", "-wal", "-shm"):
        Path(db + s).unlink(missing_ok=True)
    c = connect(db)
    create(c, "vec1" if arm.startswith("vec1") else arm)
    t = time.time()
    load(c, "vec1" if arm.startswith("vec1") else arm, x, b, n)
    res = dict(step="build", arm=arm, n=n, load_s=round(time.time() - t, 1))
    if arm == "vec1flat":
        t = time.time()
        c.execute("INSERT INTO v(cmd, arg) VALUES('rebuild', '{index:\"flat\", distance:\"cos\"}')")
        res["rebuild_s"] = round(time.time() - t, 1)
    if arm == "vec1ivf":
        t = time.time()
        # model trained on every third row (about 100 vectors per bucket, the manual's advice)
        model = c.execute(
            "SELECT vec1_train(vector, '{distance:\"cos\", quantizer:\"opq\", codesize:64, nbucket:315, nthread:4}') "
            "FROM v WHERE rowid % 3 = 0"
        ).fetchall()[0][0]
        res["train_s"] = round(time.time() - t, 1)
        res["model_bytes"] = len(model)
        t = time.time()
        c.execute("SELECT vec1_config('nthread', 4)").fetchall()
        c.execute("INSERT INTO v(cmd, arg) VALUES('rebuild', ?)", (model,))
        res["rebuild_s"] = round(time.time() - t, 1)
    res["db_bytes"] = db_bytes(c, db)
    res["raw_bytes"] = n * DIM * 4
    emit(**res)


def step_truth():
    x = np.array(vectors("vectors.f32"))
    q = np.array(vectors("queries.f32"))[:NQ]
    b = buckets(len(x))
    sims = q @ x.T
    out = {}
    for s in [1.0] + SHARES:
        mask = b < int(round(s * 1000))
        m = np.where(mask[None, :], sims, -np.inf)
        top = np.argsort(-m, axis=1, kind="stable")[:, :K]
        out[str(s)] = top.tolist()
        out["allowed_" + str(s)] = int(mask.sum())
    Path("truth.json").write_text(json.dumps(out))
    emit(step="truth", allowed={k: v for k, v in out.items() if k.startswith("allowed_")})


def vm_hwm_kb():
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmHWM"):
            return int(line.split()[1])


def run_queries(c, sql, params, qs, truth, nq=NQ):
    lat, hit, ret = [], 0, 0
    for i in range(nq):
        p = params(qs[i].tobytes())
        t = time.perf_counter()
        rows = c.execute(sql, p).fetchall()
        lat.append((time.perf_counter() - t) * 1000)
        ids = [r[0] for r in rows]
        ret += len(ids)
        hit += len(set(ids) & set(truth[i]))
    return dict(recall=round(hit / (nq * K), 4), returned=round(ret / nq, 2), p50_ms=round(float(np.median(lat)), 2), queries=nq)


def step_query(arm):
    c = connect(f"{'vec1ivf' if arm == 'vec1ivf' else arm}.db")
    qs = np.fromfile(DATA / "queries.f32", dtype=np.float32, count=NQ * DIM).reshape(NQ, DIM)
    truth = json.loads(Path("truth.json").read_text())
    if arm == "vec1ivf":
        c.execute("ATTACH 'plain.db' AS p")  # the join plans need an ordinary table with the filter column
    base_kb = vm_hwm_kb()
    for s in [1.0] + SHARES:
        t = truth[str(s)]
        lim = int(round(s * 1000))
        plans = []
        if arm == "sqlitevec":
            plans.append(("metadata filter", "SELECT id FROM v WHERE emb MATCH ? AND k = 10 AND bucket < ?", lambda q: (q, lim)))
        elif arm == "vec1flat":
            plans.append(("metadata filter", "SELECT rowid FROM v(?, '{K:10}') WHERE bucket < ?", lambda q: (q, lim)))
        elif arm == "plain":
            plans.append(("SQL filter then exact scan", "SELECT id FROM items WHERE bucket < ? ORDER BY vec1_cos_distance(?, emb) LIMIT 10", lambda q: (lim, q)))
        else:
            for np_ in NPROBES:
                plans.append((
                    f"metadata filter, nprobe {np_}, rerank 100",
                    f"SELECT rowid FROM v(?, '{{K:100, nprobe:{np_}}}') WHERE bucket < ? ORDER BY vec1_cos_distance(?, vector) LIMIT 10",
                    lambda q: (q, lim, q),
                ))
            if s < 1.0:
                plans.append((
                    "post-filter by join, nprobe 16, K 100",
                    "SELECT a.rowid FROM v(?, '{K:100, nprobe:16}') a JOIN items i ON i.id = a.rowid WHERE i.bucket < ? ORDER BY vec1_cos_distance(?, a.vector) LIMIT 10",
                    lambda q: (q, lim, q),
                ))
                plans.append((
                    "streaming join, nprobe 16, rerank 100",
                    "WITH b(id, vector) AS (SELECT a.rowid, a.vector FROM v(?, '{K:200, streaming:1, nprobe:16}') a JOIN items i ON i.id = a.rowid "
                    "WHERE i.bucket < ? LIMIT 100) SELECT id FROM b ORDER BY vec1_cos_distance(?, vector) LIMIT 10",
                    lambda q: (q, lim, q),
                ))
        for name, sql, params in plans:
            nq = 50 if arm == "plain" else NQ
            emit(step="query", arm=arm, share=s, plan=name, **run_queries(c, sql, params, qs, t, nq))
    emit(step="memory", arm=arm, vmhwm_kb_before=base_kb, vmhwm_kb_after=vm_hwm_kb())


def step_writes(arm):
    # one row per transaction, on a copy of the built file
    src = f"{arm}.db"
    db = f"w-{arm}.db"
    for s in ("", "-wal", "-shm"):
        Path(db + s).unlink(missing_ok=True)
    apsw.Connection(src).execute(f"VACUUM INTO '{db}'")
    c = connect(db)
    kind = "vec1" if arm.startswith("vec1") else arm
    new = np.fromfile(DATA / "queries.f32", dtype=np.float32).reshape(-1, DIM)
    table = "items" if kind == "plain" else "v"
    key = "rowid" if kind == "vec1" else "id"
    col = {"plain": "emb", "sqlitevec": "emb", "vec1": "vector"}[kind]
    n = 99000
    rng = random.Random(3)
    victims = rng.sample(range(n), 1000)
    c.execute("PRAGMA wal_autocheckpoint=0")
    ops = {
        "insert": [(insert_sql(kind), (n + 10 + i, new[i].tobytes(), i % 1000)) for i in range(500)],
        "delete": [(f"DELETE FROM {table} WHERE {key} = ?", (victims[i],)) for i in range(500)],
        "update": [(f"UPDATE {table} SET {col} = ? WHERE {key} = ?", (new[500 + i].tobytes(), victims[500 + i])) for i in range(500)],
    }
    for op, stmts in ops.items():
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
        lat = []
        for sql, p in stmts:
            t = time.perf_counter()
            c.execute(sql, p).fetchall()
            lat.append((time.perf_counter() - t) * 1000)
        wal = os.path.getsize(db + "-wal")
        emit(step="writes", arm=arm, op=op, commits=len(stmts), wal_kib_per_commit=round(wal / len(stmts) / 1024, 1),
             p50_ms=round(float(np.median(lat)), 3), p99_ms=round(float(np.percentile(lat, 99)), 3))
    check = c.execute("PRAGMA integrity_check").fetchall()
    emit(step="writes-integrity", arm=arm, result=check[0][0])


def step_small():
    x = vectors("vectors.f32")
    qs = np.fromfile(DATA / "queries.f32", dtype=np.float32, count=NQ * DIM).reshape(NQ, DIM)
    for n in (1000, 10000):
        b = buckets(n)
        exact = np.argsort(-(qs @ np.array(x[:n]).T), axis=1, kind="stable")[:, :K].tolist()
        for arm, sql in (
            ("plain", "SELECT id FROM items ORDER BY vec1_cos_distance(?, emb) LIMIT 10"),
            ("sqlitevec", "SELECT id FROM v WHERE emb MATCH ? AND k = 10"),
            ("vec1flat", "SELECT rowid FROM v(?, '{K:10}')"),
        ):
            db = f"s-{arm}-{n}.db"
            for s in ("", "-wal", "-shm"):
                Path(db + s).unlink(missing_ok=True)
            c = connect(db)
            kind = "vec1" if arm == "vec1flat" else arm
            create(c, kind)
            load(c, kind, x, b, n)
            if arm == "vec1flat":
                c.execute("INSERT INTO v(cmd, arg) VALUES('rebuild', '{index:\"flat\", distance:\"cos\"}')")
            emit(step="small", arm=arm, n=n, **run_queries(c, sql, lambda q: (q,), qs, exact))


def step_semantics(arm):
    db = f"t-{arm}.db"
    for s in ("", "-wal", "-shm"):
        Path(db + s).unlink(missing_ok=True)
    x = vectors("vectors.f32")
    c = connect(db)
    create(c, arm)
    load(c, arm, x, buckets(2000), 2000)
    if arm == "vec1":
        model = c.execute("SELECT vec1_train(vector, '{distance:\"cos\", quantizer:\"pq\", codesize:16, nbucket:16}') FROM v").fetchall()[0][0]
        c.execute("INSERT INTO v(cmd, arg) VALUES('rebuild', ?)", (model,))
    probe = x[5000].tobytes()
    if arm == "sqlitevec":
        sql, args = "SELECT id FROM v WHERE emb MATCH ? AND k = 1", (probe,)
    else:
        sql = "SELECT rowid FROM v(?, '{K:50, nprobe:16}') ORDER BY vec1_cos_distance(?, vector) LIMIT 1"
        args = (probe, probe)
    top = lambda con: con.execute(sql, args).fetchall()[0][0]
    other = connect(db)
    c.execute("BEGIN")
    c.execute(insert_sql(arm), (900001, probe, 1))
    res = dict(step="semantics", arm=arm, own_txn_sees_insert=top(c) == 900001, other_conn_before_commit=top(other) == 900001)
    c.execute("ROLLBACK")
    res["after_rollback_visible"] = top(c) == 900001
    c.execute("BEGIN")
    c.execute("SAVEPOINT s1")
    c.execute(insert_sql(arm), (900002, probe, 1))
    c.execute("ROLLBACK TO s1")
    res["after_rollback_to_savepoint_visible"] = top(c) == 900002
    c.execute(insert_sql(arm), (900003, probe, 1))
    c.execute("COMMIT")
    res["other_conn_after_commit"] = top(other) == 900003
    res["integrity"] = c.execute("PRAGMA integrity_check").fetchall()[0][0]
    emit(**res)


def step_crashchild(db):
    c = connect(db)
    x = vectors("vectors.f32")
    i = c.execute("SELECT coalesce(max(id), 100000) FROM ledger").fetchall()[0][0]
    while True:
        i += 1
        with c:
            c.execute("INSERT INTO ledger(id) VALUES(?)", (i,))
            c.execute("INSERT INTO v(rowid, vector, bucket) VALUES(?,?,?)", (i, x[i % len(x)].tobytes(), i % 1000))
        print(i, flush=True)


def step_crash():
    db = "crash.db"
    for s in ("", "-wal", "-shm"):
        Path(db + s).unlink(missing_ok=True)
    apsw.Connection("w-vec1ivf.db").execute(f"VACUUM INTO '{db}'")
    c = connect(db)
    c.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)")
    c.close()
    rng = random.Random(11)
    bad, acked_lost, trials = 0, 0, 20
    total = 0
    for _ in range(trials):
        p = subprocess.Popen([sys.executable, __file__, "crashchild", db], stdout=subprocess.PIPE, text=True)
        first = p.stdout.readline()
        time.sleep(rng.uniform(0.01, 0.4))
        p.send_signal(signal.SIGKILL)
        rest = p.stdout.read().split()
        p.wait()
        last_ack = int(rest[-1]) if rest else int(first)
        c = connect(db)
        ok = c.execute("PRAGMA integrity_check").fetchall()[0][0] == "ok"
        led = c.execute("SELECT count(*), coalesce(max(id),0) FROM ledger").fetchall()[0]
        both = c.execute("SELECT count(*) FROM ledger l WHERE EXISTS (SELECT 1 FROM v_base b WHERE b.id = l.id)").fetchall()[0][0]
        extra = c.execute("SELECT count(*) FROM v_base WHERE id > 100000").fetchall()[0][0]
        bad += not (ok and both == led[0] == extra)
        acked_lost += led[1] < last_ack
        total = led[0]
        c.close()
    emit(step="crash", arm="vec1ivf", trials=trials, rows_committed=total, inconsistent=bad, acknowledged_lost=acked_lost,
         note="process kill only, synchronous=NORMAL, not a power cut")


if __name__ == "__main__":
    globals()["step_" + sys.argv[1]](*sys.argv[2:])
