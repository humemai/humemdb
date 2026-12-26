"""One cell of the vector index measurements (#1081), run in its own process with one wheel of HumemDB.

Every measured row is one JSON line `{"cell", "arm", "key", "val"}` appended to --rows-file. A wrong answer is an error.
The arm A is HumemDB 0.7.0 (a vector index is a flat table of vec1), the arm B the new index. Both are driven by the same statements.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

K = 10
QUERIES = 100
FILTERS = {"all": None, "tenth": ("p10", 10, 3), "hundredth": ("p100", 100, 7)}
# above this many rows the new index walks its graph and may miss a row; up to it every row is compared
EXACT_UP_TO = 100_000
# rows that the write cells add and change, past the rows of the table
POOL = 20_000


def args():
    p = argparse.ArgumentParser()
    p.add_argument("cmd", choices=["data", "build", "search", "write", "churn", "writer", "answers", "convert", "opener", "kill"])
    p.add_argument("--arm", default="")
    p.add_argument("--rows-file", dest="out")
    p.add_argument("--data", help="folder of the vectors")
    p.add_argument("--source", help="folder of the wiki-cohere-768 files")
    p.add_argument("--n", type=int, default=0)
    p.add_argument("--dim", type=int, default=0)
    p.add_argument("--metric", default="cosine")
    p.add_argument("--db")
    p.add_argument("--work", help="folder of the copy that a cell writes")
    p.add_argument("--mode", default="index", choices=["index", "plain"])
    p.add_argument("--single", type=int, default=500)
    p.add_argument("--batch", type=int, default=1000)
    p.add_argument("--batches", type=int, default=5)
    p.add_argument("--seconds", type=float, default=10.0, help="time cap of one timed loop")
    p.add_argument("--answers", help="file of the answers before a conversion")
    p.add_argument("--after", type=float, default=0.0, help="kill: seconds after the open started")
    p.add_argument("--point", default="")
    return p.parse_args()


def emit(a, cell, key, val):
    key = {"rows": a.n, "dim": a.dim, "metric": a.metric, **key}
    with open(a.out, "a") as f:
        f.write(json.dumps({"cell": cell, "arm": a.arm, "key": key, "val": val}) + "\n")


def connect(path, arm):
    import humemdb

    db = humemdb.connect(path, duckdb=False)
    try:
        db.execute("SELECT vec1_from_json('[1]')").fetchall()
        has_vec1 = True
    except Exception:
        has_vec1 = False
    if has_vec1 != (arm == "A"):
        sys.exit(f"the wheel of arm {arm} is not the expected one (vec1: {has_vec1})")
    return db


def proc_bytes(field):
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(field):
            return int(line.split()[1]) * 1024
    raise RuntimeError(field)


def reset_peak():
    Path("/proc/self/clear_refs").write_text("5")
    return proc_bytes("VmRSS:")


def mb(b):
    return round(b / 1e6, 2)


def peak_mb():
    return mb(proc_bytes("VmHWM:"))


def size_mb(db, path):
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    return mb(os.path.getsize(path))


def pct(ms, q):
    return round(float(np.percentile(ms, q)), 4)


def locked(e):
    return "locked" in str(e) or "busy" in str(e)


def copy_db(src, dst):
    for suffix in ("", "-wal", "-journal", "-shm"):
        Path(f"{dst}{suffix}").unlink(missing_ok=True)
        if suffix != "-shm" and Path(f"{src}{suffix}").exists():
            shutil.copyfile(f"{src}{suffix}", f"{dst}{suffix}")


# ------------------------------------------------------------------ vectors and exact answers


def vectors(a):
    base = np.load(Path(a.data) / f"base-{a.dim}.npy", mmap_mode="r")
    queries = np.load(Path(a.data) / f"query-{a.dim}.npy")
    return base, queries


def distances(x, q, metric):
    """Of every row of x from every query; smaller is nearer."""
    if metric == "cosine":
        x = x / np.linalg.norm(x, axis=1, keepdims=True)
        q = q / np.linalg.norm(q, axis=1, keepdims=True)
        return 1.0 - q @ x.T
    sq = (x * x).sum(1)[None, :] + (q * q).sum(1)[:, None] - 2.0 * (q @ x.T)
    return np.sqrt(np.maximum(sq, 0.0))


def make_data(a):
    """base-DIM.npy (the rows of the largest table and the pool of new rows) and query-DIM.npy. 768 is the real set, other sizes
    are clustered vectors with a fixed seed."""
    out = Path(a.data)
    out.mkdir(parents=True, exist_ok=True)
    total = a.n + POOL
    if a.dim == 768:
        def read(name, rows):
            path = Path(a.source) / name
            n, d = np.fromfile(path, dtype="<u4", count=2)
            # a prefix of a file keeps the header of the whole file, so the size says how many rows are there
            assert d == 768 and n >= rows and path.stat().st_size >= 8 + rows * 768 * 4, (name, n, d)
            return np.array(np.memmap(path, dtype="<f4", mode="r", offset=8, shape=(rows, 768)))

        base, queries = read("wikipedia_base_prefix1M.bin", total), read("wikipedia_query.bin", QUERIES)
    else:
        rng = np.random.default_rng(1081)
        centers = rng.standard_normal((1000, a.dim), dtype=np.float32)

        def draw(rows):
            noise = rng.standard_normal((rows, a.dim), dtype=np.float32)
            return centers[rng.integers(0, len(centers), rows)] + 0.5 * noise

        base, queries = draw(total), draw(QUERIES)
    np.save(out / f"base-{a.dim}.npy", base)
    np.save(out / f"query-{a.dim}.npy", queries)


def kept(ids, name):
    if FILTERS[name] is None:
        return ids
    _, mod, rest = FILTERS[name]
    return ids[ids % mod == rest]


def truth(x, ids, queries, metric):
    """The distances, and for each filter the distance of the k-th nearest row that it keeps."""
    d = distances(np.asarray(x), queries, metric)
    out = {}
    for name in FILTERS:
        columns = np.searchsorted(ids, kept(ids, name))
        k = min(K, len(columns))
        out[name] = (np.partition(d[:, columns], k - 1, axis=1)[:, k - 1], k)
    return d, out


def score(found, d_row, ids, bound, k, name):
    """recall@k of one answer; a row as near as the k-th counts, so that ties are not misses."""
    found = np.asarray(found, dtype=np.int64)
    if len(found) == 0 or len(set(found.tolist())) != len(found) or len(kept(found, name)) != len(found) \
            or not np.isin(found, ids).all():
        raise SystemExit(f"wrong answer: no row, a row twice, outside the filter {name}, or not in the table: {found.tolist()}")
    return float((d_row[np.searchsorted(ids, found)] <= bound + 1e-5).sum()) / k


# ------------------------------------------------------------------ statements


def search(db, a, q, name):
    if FILTERS[name] is None:
        sql = f"SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, '{a.metric}') LIMIT {K}"
        return [r[0] for r in db.execute(sql, (q,)).fetchall()]
    column, _, rest = FILTERS[name]
    cypher = (f"MATCH (d:doc) SEARCH d IN (VECTOR INDEX doc_v FOR $q WHERE d.{column} = $p LIMIT {K}) "
              "SCORE AS s RETURN d.id AS id ORDER BY s DESC")
    return [r[0] for r in db.cypher(cypher, {"q": q, "p": rest}).fetchall()]


def row_values(i, v):
    return (int(i), int(i % 10), int(i % 100), v.tobytes())


INSERT = "INSERT INTO doc(id, p10, p100, embedding) VALUES(?1, ?2, ?3, ?4)"
UPDATE = "UPDATE doc SET embedding = ?2 WHERE id = ?1"
DELETE = "DELETE FROM doc WHERE id = ?1"


# ------------------------------------------------------------------ cells


def build(a):
    """Load the table, keep a copy without index (DB.plain), then make the index over the rows that are there."""
    base, _ = vectors(a)
    for suffix in ("", "-wal", "-shm", ".plain"):
        Path(f"{a.db}{suffix}").unlink(missing_ok=True)
    db = connect(a.db, a.arm)
    db.execute("CREATE TABLE doc(id INTEGER PRIMARY KEY, p10 INTEGER, p100 INTEGER, embedding BLOB)")
    clock = time.perf_counter()
    for start in range(0, a.n, 10_000):
        with db.transaction():
            db.executemany(INSERT, [row_values(i + 1, base[i]) for i in range(start, min(start + 10_000, a.n))])
    load_s = time.perf_counter() - clock
    plain_mb = size_mb(db, a.db)
    shutil.copyfile(a.db, f"{a.db}.plain")
    before = reset_peak()
    clock = time.perf_counter()
    db.execute(f"CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = '{a.metric}')")
    build_s = time.perf_counter() - clock
    peak = peak_mb()
    emit(a, "build", {}, {"build_s": round(build_s, 3), "build_peak_mb": peak, "build_added_mb": round(peak - mb(before), 2),
                          "file_mb": size_mb(db, a.db), "file_without_index_mb": plain_mb, "load_s": round(load_s, 3)})
    db.close()


def search_cell(a):
    base, queries = vectors(a)
    ids = np.arange(1, a.n + 1)
    d, want = truth(base[: a.n], ids, queries, a.metric)
    blobs = [q.tobytes() for q in queries]
    before = reset_peak()
    db = connect(a.db, a.arm)
    clock = time.perf_counter()
    search(db, a, blobs[0], "all")
    first_ms = (time.perf_counter() - clock) * 1e3
    first_peak = peak_mb()
    emit(a, "first_search", {}, {"ms": round(first_ms, 3), "peak_mb": first_peak, "added_mb": round(first_peak - mb(before), 2)})
    for name in FILTERS:
        for q in blobs[:3]:
            search(db, a, q, name)
        reset_peak()
        ms, recalls, began = [], [], time.perf_counter()
        for i, q in enumerate(blobs):
            clock = time.perf_counter()
            found = search(db, a, q, name)
            ms.append((time.perf_counter() - clock) * 1e3)
            bound, k = want[name]
            recalls.append(score(found, d[i], ids, bound[i], k, name))
            if i >= 19 and time.perf_counter() - began > a.seconds:
                break
        recall = float(np.mean(recalls))
        # 0.7.0 compares every row at every size; the new index does so up to EXACT_UP_TO
        floor = 0.999 if a.arm == "A" or a.n <= EXACT_UP_TO else 0.5 if name == "all" else 0.0
        if recall < floor:
            raise SystemExit(f"wrong answer: recall {recall} under {floor}, arm {a.arm}, {a.n} rows, filter {name}")
        emit(a, "search", {"filter": name}, {"p50_ms": pct(ms, 50), "p99_ms": pct(ms, 99), "recall": round(recall, 4),
                                             "peak_mb": peak_mb(), "queries": len(ms)})
    db.close()


def recall_now(db, a, queries, count=20):
    """recall@k of the index against every row that the table holds now."""
    rows = sorted(db.execute("SELECT id, embedding FROM doc").fetchall())
    ids = np.array([r[0] for r in rows], dtype=np.int64)
    x = np.frombuffer(b"".join(r[1] for r in rows), dtype="<f4").reshape(len(ids), a.dim)
    d, want = truth(x, ids, queries[:count], a.metric)
    bound, k = want["all"]
    got = [score(search(db, a, q.tobytes(), "all"), d[i], ids, bound[i], k, "all") for i, q in enumerate(queries[:count])]
    recall = float(np.mean(got))
    floor = 0.999 if a.arm == "A" or len(ids) <= EXACT_UP_TO else 0.5
    if recall < floor:
        raise SystemExit(f"wrong answer after writes: recall {recall} under {floor}, arm {a.arm}")
    return round(recall, 4)


def write(a):
    """One row in each transaction, then batches in one transaction each, on a copy on the disk of --work."""
    base, queries = vectors(a)
    path = f"{a.work}/write.db"
    copy_db(a.db + (".plain" if a.mode == "plain" else ""), path)
    os.sync()
    db = connect(path, a.arm)
    db.execute("SELECT count(*) FROM doc WHERE id < 100").fetchall()
    old = np.random.default_rng(7).permutation(np.arange(1, a.n + 1))
    pool = base[len(base) - POOL :]
    used = {"insert": 0, "update": 0, "delete": 0}

    def statement(kind):
        i = used[kind]
        used[kind] += 1
        if kind == "insert":
            return INSERT, row_values(a.n + 1 + i, pool[i % POOL])
        if kind == "update":
            return UPDATE, (int(old[i]), pool[(i + POOL // 2) % POOL].tobytes())
        return DELETE, (int(old[len(old) - 1 - i]),)

    reset_peak()
    for kind in used:
        ms, began = [], time.perf_counter()
        while len(ms) < a.single and (len(ms) < 20 or time.perf_counter() - began < a.seconds):
            sql, values = statement(kind)
            clock = time.perf_counter()
            db.execute(sql, values)
            ms.append((time.perf_counter() - clock) * 1e3)
        emit(a, "write_single", {"mode": a.mode, "op": kind}, {"p50_ms": pct(ms, 50), "p99_ms": pct(ms, 99), "ops": len(ms)})
    for kind in used:
        ms = []
        for _ in range(a.batches):
            todo = [statement(kind) for _ in range(a.batch)]
            clock = time.perf_counter()
            with db.transaction():
                for sql, values in todo:
                    db.execute(sql, values)
            ms.append((time.perf_counter() - clock) * 1e3)
        emit(a, "write_batch", {"mode": a.mode, "op": kind, "batch": a.batch}, {"batch_ms": pct(ms, 50), "batch_max_ms": pct(ms, 100)})
    peak = peak_mb()
    val = {"peak_mb": peak, "file_mb": size_mb(db, path)}
    if a.mode == "index":
        val["recall"] = recall_now(db, a, queries)
    emit(a, "write_end", {"mode": a.mode}, val)
    db.close()


def writer(a):
    """Inserts, updates, and deletes, one in each transaction, until the file `stop` is there."""
    base, _ = vectors(a)
    pool = base[len(base) - POOL :]
    db = connect(a.db, a.arm)
    old = np.random.default_rng(11).permutation(np.arange(1, a.n + 1))
    done = busy = i = 0
    print("ready", flush=True)
    began = time.perf_counter()
    while not Path(f"{a.work}/stop").exists():
        try:
            turn = i % 3
            if turn == 0:
                db.execute(INSERT, row_values(a.n + 1 + i, pool[i % POOL]))
            elif turn == 1:
                db.execute(UPDATE, (int(old[i % len(old)]), pool[(i + POOL // 2) % POOL].tobytes()))
            else:
                db.execute(DELETE, (int(old[len(old) - 1 - i % len(old)]),))
            done += 1
        except Exception as e:
            if not locked(e):
                raise
            busy += 1
        i += 1
    print(json.dumps({"writes_per_s": round(done / (time.perf_counter() - began), 1), "writer_busy": busy}), flush=True)


def churn(a):
    """Searches alone, then the same searches while another process writes."""
    _, queries = vectors(a)
    path = f"{a.work}/churn.db"
    Path(f"{a.work}/stop").unlink(missing_ok=True)
    copy_db(a.db, path)
    os.sync()
    db = connect(path, a.arm)
    blobs = [q.tobytes() for q in queries]
    for q in blobs[:5]:
        search(db, a, q, "all")

    def loop():
        ms, busy, began, i = [], 0, time.perf_counter(), 0
        while time.perf_counter() - began < a.seconds or len(ms) < 20:
            clock = time.perf_counter()
            try:
                found = search(db, a, blobs[i % len(blobs)], "all")
                if len(found) != K:
                    raise SystemExit(f"wrong answer: {len(found)} rows during writes")
                ms.append((time.perf_counter() - clock) * 1e3)
            except Exception as e:
                if not locked(e):
                    raise
                busy += 1
            i += 1
        return {"p50_ms": pct(ms, 50), "p99_ms": pct(ms, 99), "max_ms": pct(ms, 100), "searches": len(ms), "reader_busy": busy}

    reset_peak()
    alone = loop()
    emit(a, "churn", {"writer": "off"}, alone | {"peak_mb": peak_mb()})
    child = subprocess.Popen(
        [sys.executable, "-I", __file__, "writer", "--arm", a.arm, "--db", path, "--data", a.data, "--work", a.work,
         "--n", str(a.n), "--dim", str(a.dim), "--metric", a.metric],
        stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == "ready"
        reset_peak()
        during = loop() | {"peak_mb": peak_mb()}
    finally:
        Path(f"{a.work}/stop").touch()
    out, _ = child.communicate(timeout=120)
    if child.returncode != 0:
        raise SystemExit("the writer failed")
    emit(a, "churn", {"writer": "on"}, during | json.loads(out) | {"file_mb": size_mb(db, path), "recall_after": recall_now(db, a, queries)})
    db.close()


# ------------------------------------------------------------------ conversion of a file of 0.7.0


def all_answers(db, a):
    _, queries = vectors(a)
    return {name: [search(db, a, q.tobytes(), name) for q in queries[:20]] for name in FILTERS}


def same(a, got):
    """The share of the rows answered before the conversion that are answered now (both compare every row up to EXACT_UP_TO)."""
    want = json.loads(Path(a.answers).read_text())
    pairs = [(x, y) for name in FILTERS for x, y in zip(want[name], got[name], strict=True)]
    share = sum(len(set(x) & set(y)) for x, y in pairs) / sum(len(x) for x, _ in pairs)
    if a.n <= EXACT_UP_TO and share < 0.999:
        raise SystemExit(f"wrong answer: only {share:.4f} of the rows of before the conversion")
    return round(share, 4)


def answers(a):
    """Without --point: keep what 0.7.0 answers. With it: a file whose conversion was killed, opened by the wheel of --arm."""
    db = connect(a.db, a.arm)
    ok = db.execute("PRAGMA integrity_check").fetchall()[0][0]
    if ok != "ok":
        raise SystemExit(f"integrity_check: {ok}")
    got = all_answers(db, a)
    if not a.point:
        Path(a.answers).write_text(json.dumps(got))
    else:
        emit(a, "after_kill", {"point": a.point, "opened_by": a.arm}, {"same_share": same(a, got)})
    db.close()


def convert(a):
    path = f"{a.work}/convert.db"
    copy_db(a.db, path)
    before_mb = mb(os.path.getsize(path))
    import humemdb  # before the clock

    before = reset_peak()
    clock = time.perf_counter()
    db = humemdb.connect(path, duckdb=False)
    seconds = time.perf_counter() - clock
    peak = peak_mb()
    after_mb = size_mb(db, path)
    share = same(a, all_answers(db, a))
    emit(a, "convert", {}, {"convert_s": round(seconds, 3), "peak_mb": peak, "added_mb": round(peak - mb(before), 2),
                            "file_before_mb": before_mb, "file_after_mb": after_mb, "same_share": share})
    Path(f"{a.work}/convert-seconds").write_text(f"{seconds:.3f}")
    db.close()


def opener(a):
    import humemdb

    print("ready", flush=True)
    humemdb.connect(a.db, duckdb=False)
    print("opened", flush=True)
    time.sleep(600)


def kill(a):
    """Open a copy of the 0.7.0 file and kill the process --after seconds into the conversion."""
    path = f"{a.work}/kill.db"
    copy_db(a.db, path)
    child = subprocess.Popen([sys.executable, "-I", __file__, "opener", "--db", path], stdout=subprocess.PIPE, text=True)
    assert child.stdout.readline().strip() == "ready"
    time.sleep(a.after)
    child.send_signal(signal.SIGKILL)
    out, _ = child.communicate()
    finished = "opened" in out
    log = Path(f"{path}-wal")
    emit(a, "kill", {"point": a.point}, {"killed_before_the_end": int(not finished), "log_mb": mb(log.stat().st_size) if log.exists() else 0})
    if a.point == "half" and finished:
        raise SystemExit("the conversion was over before the kill at half its time")


def main():
    a = args()
    {"data": make_data, "build": build, "search": search_cell, "write": write, "churn": churn, "writer": writer,
     "answers": answers, "convert": convert, "opener": opener, "kill": kill}[a.cmd](a)


main()
