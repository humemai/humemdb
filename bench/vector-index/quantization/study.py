"""Code width comparison: MinMax and spherical codes, float16, and float32. See README.md for the run order and scoring rules."""

import argparse
import hashlib
import json
import mmap
import resource
import tempfile
import time
from contextlib import closing
from pathlib import Path

import humemdb
import numpy as np

K = 10
LIMITS = (10, 100, 200, 400, 800)
WIDTHS = (32, 16, 8, 4, 2, 1)
TARGET = 0.97
TUNE, SCORE = 500, 1000
DIM = {"sift": 128, "cohere": 768}
METRIC = {"sift": "l2", "cohere": "cosine"}
HASHES = {
    "base_prefix10M.u8bin": "24f9c72cb7cf4cb388a2e6e2eeb939f671739be16e84edc9b3b52813063c918f",
    "query.public.10K.u8bin": "eca755831fc9a8004e14886df48b81109a8ed3bfc6b632509c93c0460a30d552",
    "wikipedia_base_prefix1M.bin": "57b355849f913305452c8d93a6a271334eb9bd36fef622395bae9e4a8515b9c4",
    "wikipedia_query.bin": "b695b4e50b09a3eecdbb678f0548eabcc5b3bcd9e9a618a0153db218ee5ceffe",
    "wikipedia-100K-cosine": "d0a3f81f76c375696be4d2eda259339574589a94988c3694d5077a66f3263863",
    "wikipedia-1M-cosine": "49aafa2a4154f297d15916196274f484cb1df6ac0bf5146efd53cbbd4727f649",
}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def read(path, dtype, count, dim):
    check(digest(path) == HASHES[path.name], f"wrong input: {path}")
    rows, width = np.fromfile(path, "<u4", 2)
    check(rows >= count and width == dim, path)
    return np.memmap(path, dtype, "r", offset=8, shape=(count, dim))


def exact(base, queries, metric):
    """Streaming float64 top-k. SIFT distances are integers, including ties at the cutoff."""
    q = queries.astype("f8")
    top = np.full((len(q), K), np.inf)
    ids = np.full(top.shape, -1, dtype="i8")
    for start in range(0, len(base), 8192):
        x = base[start : start + 8192].astype("f8")
        if metric == "cosine":
            d = 1 - (q @ x.T) / np.linalg.norm(q, axis=1)[:, None] / np.linalg.norm(x, axis=1)
        else:
            d = (q * q).sum(1)[:, None] + (x * x).sum(1) - 2 * (q @ x.T)
        take = min(K, len(x))
        near = np.argpartition(d, take - 1, axis=1)[:, :take]
        candidates = np.concatenate((top, np.take_along_axis(d, near, axis=1)), axis=1)
        picked = np.argsort(candidates, axis=1)[:, :K]
        top = np.take_along_axis(candidates, picked, axis=1)
        ids = np.take_along_axis(np.concatenate((ids, near + start), axis=1), picked, axis=1)
    return ids, top[:, -1]


def inputs(a):
    n, dim = a.rows, DIM[a.dataset]
    if a.smoke:
        rng = np.random.default_rng(1195)
        vectors = rng.integers(0, 256, (n + 16, dim)) if a.dataset == "sift" else rng.normal(size=(n + 16, dim))
        base, q = vectors[:n].astype("f4"), vectors[n:].astype("f4")
        ids, cutoff = exact(base, q, METRIC[a.dataset])
        return base, q, ids, cutoff if a.dataset == "sift" else None
    if a.dataset == "cohere":
        root = a.root / "wiki-cohere-768"
        base = read(root / "wikipedia_base_prefix1M.bin", "<f4", n, dim)
        q = read(root / "wikipedia_query.bin", "<f4", TUNE + SCORE, dim)
        size = "100K" if n == 100_000 else "1M"
        path = a.root / "own-answers" / f"wikipedia-{size}-cosine"
        check(digest(path) == HASHES[path.name], path)
        count, k = np.fromfile(path, "<u4", 2)
        check((count, k) == (5000, 100), path)
        ids = np.fromfile(path, "<u4", count=len(q) * k, offset=8).reshape(len(q), k)[:, :K]
        return base, q, ids, None
    root = a.root / "bigann-128"
    base = read(root / "base_prefix10M.u8bin", "u1", n, dim)
    q = read(root / "query.public.10K.u8bin", "u1", TUNE + SCORE, dim).astype("f4")
    cache = a.work / f"sift-{n}-truth.npz"
    key = [HASHES["base_prefix10M.u8bin"], HASHES["query.public.10K.u8bin"], str(n), str(len(q)), str(K)]
    if not cache.exists():
        ids, cutoff = exact(base, q, "l2")
        f = tempfile.NamedTemporaryFile(dir=cache.parent, delete=False)
        temporary = Path(f.name)
        try:
            with f:
                np.savez(f, key=key, ids=ids, cutoff=cutoff)
            cache.hardlink_to(temporary)
        finally:
            temporary.unlink()
    with np.load(cache) as ref:
        check(ref["key"].tolist() == key, cache)
        ids, cutoff = ref["ids"], ref["cutoff"]
        check(ids.shape == (len(q), K) and cutoff.shape == (len(q),), cache)
        check(np.all((ids >= 0) & (ids < n)) and np.isfinite(cutoff).all(), cache)
        return base, q, ids, cutoff


def resident(field):
    line = next(line for line in Path("/proc/self/status").read_text().splitlines() if line.startswith(field))
    return int(line.split()[1]) * 1024


def start(smoke):
    if not smoke:
        Path("/proc/self/clear_refs").write_text("5")
        return time.perf_counter_ns(), resource.getrusage(resource.RUSAGE_SELF)


def finish(clock):
    if clock is None:
        return {}
    elapsed = time.perf_counter_ns() - clock[0]
    usage = resource.getrusage(resource.RUSAGE_SELF)
    cpu = usage.ru_utime + usage.ru_stime - clock[1].ru_utime - clock[1].ru_stime
    return dict(
        wall_ns=elapsed,
        cpu_s=cpu,
        peak_rss_bytes=resident("VmHWM:"),
        rss_bytes=resident("VmRSS:"),
        anon_bytes=resident("RssAnon:"),
    )


def size(db, path):
    check(db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0, "checkpoint busy")
    return path.stat().st_size


def search(db, metric, q, limit, where=""):
    sql = f"SELECT id FROM d {where} ORDER BY vector_distance(v, ?, '{metric}') LIMIT {limit}"
    return [row[0] for row in db.execute(sql, (q,)).fetchall()]


def top_ten(hits, limit, n):
    check(len(hits) == len(set(hits)) == limit and min(hits) >= 0 and max(hits) < n, hits)
    return hits[:K]


def score(hits, base, query, ids, cutoff):
    if cutoff is not None:
        # All rows tied at the SIFT boundary count, even if they are absent from the cached ten.
        distances = ((base[hits].astype("f8") - query) ** 2).sum(1)
        return int((distances <= cutoff).sum())
    return len(set(hits).intersection(ids))


def lifecycle(db, path, metric, base, queries, pack, smoke):
    """Compare with the current table, never with the pre-edit answers."""
    n = len(base)
    deleted = (1, 10, 100)
    replacement = queries[0].tobytes()
    checks = {}

    def verify(stage, changed):
        check(db.execute("SELECT count(*) FROM d").fetchone()[0] == n - (len(deleted) if changed else 0), "count")
        present = db.execute("SELECT id FROM d WHERE id IN (1,10,100) ORDER BY id").fetchall()
        check([i for (i,) in present] == ([] if changed else list(deleted)), present)
        expected = replacement if changed else base[0].astype("f4").tobytes()
        check(db.execute(f"SELECT v={pack}(?) FROM d WHERE id=0", (expected,)).fetchone() == (1,), "edit")
        checks[stage] = []
        for q in (replacement, base[1].astype("f4").tobytes(), base[0].astype("f4").tobytes()):
            hits = search(db, metric, q, K)
            check(len(set(hits)) == K and all(0 <= i < n for i in hits), hits)
            check(not changed or not set(hits).intersection(deleted), "deleted hit")
            filtered = {"edit_rank": hits.index(0) + 1 if q == replacement and 0 in hits else None}
            if smoke and changed and q == replacement:
                check(hits[0] == 0, "missing same-ID edit")
            for mod in (10, 100):
                where = f"WHERE id % {mod}=0"
                hits = search(db, metric, q, K, where)
                exact_sql = f"SELECT id, vector_distance(v, ?, '{metric}') FROM d {where}"
                ref = dict(db.execute(exact_sql, (q,)).fetchall())
                check(len(set(hits)) == min(K, len(ref)), hits)
                check(all(i in ref for i in hits), hits)
                nearest = sorted(ref.values())[:K]
                matched = sum(ref[i] <= nearest[-1] for i in hits)
                filtered[mod] = matched / len(nearest)
                if smoke:
                    check(matched == len(nearest), "filtered distances")
            checks[stage].append(filtered)

    def mutate():
        db.execute(f"UPDATE d SET v={pack}(?) WHERE id=0", (replacement,))
        db.execute("DELETE FROM d WHERE id IN (1,10,100)")

    verify("initial", False)
    try:
        with db.transaction():
            mutate()
            verify("transaction", True)
            raise InterruptedError
    except InterruptedError:
        pass
    verify("rollback", False)
    with db.transaction():
        mutate()
    verify("commit", True)
    db.close()
    with closing(humemdb.connect(path, duckdb=False)) as db:
        verify("reopen", True)
        if not smoke:
            # Drop input pages touched by scoring and lifecycle checks before resetting peak RSS.
            base._mmap.madvise(mmap.MADV_DONTNEED)
        clock = start(smoke)
        updates = 3 if smoke else 100
        for i in range(200, 200 + updates):
            db.execute(f"UPDATE d SET v={pack}(?) WHERE id=?", (queries[i % len(queries)].tobytes(), i))
        writes = dict(updates=updates, **finish(clock))
        verify("after_updates", True)
        return writes, checks


def load(db, base, kind, dim):
    pack = "vector16" if kind == "halfvec" else ""
    db.execute(f"CREATE TABLE d(id INTEGER PRIMARY KEY, v {kind}({dim}))")
    for first in range(0, len(base), 2048):
        batch = base[first : first + 2048].astype("f4")
        with db.transaction():
            db.executemany(
                f"INSERT INTO d VALUES (?,{pack}(?))", [(i, v.tobytes()) for i, v in enumerate(batch, first)]
            )


def recall(a, base, queries, truth, cutoff):
    """Recall@10 of one index on the held-out queries at the default search, with rescoring and with none. No times."""
    metric = METRIC[a.dataset]
    n, dim = base.shape
    path = a.work / f"{a.dataset}-{n}-{a.precision}-{a.bits}-recall-r{a.repeat}.db"
    check(not path.exists(), path)
    db = humemdb.connect(path, duckdb=False)
    load(db, base, a.precision, dim)
    db.execute(f"CREATE VECTOR INDEX ix ON d(v) WITH (metric='{metric}', quantization_bits={a.bits})")
    code = db.execute("SELECT max(length(code)) FROM humemdb_vector_ix_code").fetchone()[0]
    db.close()
    split = 8 if a.smoke else TUNE
    found = {}
    for name, oversampling in (("rescored", None), ("codes_only", 0)):
        with closing(humemdb.connect(path, duckdb=False, search_oversampling=oversampling)) as db:
            hits = total = 0
            for i in range(split, len(queries)):
                answer = top_ten(search(db, metric, queries[i].tobytes(), K), K, n)
                hits += score(answer, base, queries[i], truth[i], None if cutoff is None else cutoff[i])
                total += K
            found[name] = hits / total
    return dict(
        dataset=a.dataset,
        rows=n,
        precision=a.precision,
        bits=a.bits,
        code_bytes=code,
        queries=len(queries) - split,
        wheel_version=humemdb.__version__,
        recall_at_10=found,
    )


def run(a, base, queries, truth, cutoff):
    metric = METRIC[a.dataset]
    n, dim = base.shape
    kind = a.precision
    pack = "vector16" if kind == "halfvec" else ""
    bits = a.bits
    path = a.work / f"{a.dataset}-{n}-{kind}-{bits}-r{a.repeat}.db"
    check(not path.exists(), path)
    db = humemdb.connect(path, duckdb=False)
    load(db, base, kind, dim)
    if not a.smoke:
        # Drop the loader's mapped pages from process RSS, not from the system cache.
        base._mmap.madvise(mmap.MADV_DONTNEED)
    plain = size(db, path)
    clock = start(a.smoke)
    db.execute(f"CREATE VECTOR INDEX ix ON d(v) WITH (metric='{metric}', quantization_bits={bits})")
    build = finish(clock)
    build["file_bytes"] = size(db, path)
    build["plain_bytes"] = plain
    stored = db.execute("SELECT coalesce((SELECT v FROM humemdb_vector_ix_meta WHERE k='bits'),8)").fetchone()[0]
    check(stored == bits, stored)
    count, shortest, longest = db.execute(
        "SELECT count(*),min(length(code)),max(length(code)) FROM humemdb_vector_ix_code"
    ).fetchone()
    # a MinMax code (4 and 8 bits) also holds its range and compensation terms, a spherical code (1 and 2) its corrections
    expected = (dim * bits + 7) // 8 + (6 if bits <= 2 else 20 if bits <= 8 else 0)
    # identical vectors share one code (Cohere's first 100,000 rows hold 9 repeats); one more code is the start point
    distinct = db.execute("SELECT count(*) FROM (SELECT DISTINCT v FROM d)").fetchone()[0]
    check(count == distinct + 1, f"{count} codes for {distinct} distinct vectors")
    check(shortest == longest == expected, "wrong code size")
    for table, field in (("code", "code"), ("link", "links")):
        sql = f"SELECT sum(length({field})) FROM humemdb_vector_ix_{table}"
        build[f"{table}_bytes"] = db.execute(sql).fetchone()[0]
    db.close()

    def query(i, limit):
        hits = top_ten(search(db, metric, blobs[i], limit), limit, n)
        return score(hits, base, queries[i], truth[i], None if cutoff is None else cutoff[i])

    blobs = [v.tobytes() for v in queries]
    split = 8 if a.smoke else TUNE
    db = humemdb.connect(path, duckdb=False)
    clock = start(a.smoke)
    first_hits = search(db, metric, blobs[0], K)
    first = finish(clock)
    first["hits"] = score(top_ten(first_hits, K, n), base, queries[0], truth[0], None if cutoff is None else cutoff[0])
    curve = {}
    selected = None
    for limit in LIMITS:
        if limit >= n:
            break
        plan = db.execute(
            f"EXPLAIN QUERY PLAN SELECT id FROM d ORDER BY vector_distance(v, ?, '{metric}') LIMIT {limit}", (blobs[0],)
        ).fetchall()
        check("humemdb_vector_search" in str(plan), plan)
        recall = sum(query(i, limit) for i in range(split)) / (K * split)
        curve[limit] = recall
        if selected is None and recall >= TARGET:
            selected = limit
    results = {}
    for limit in dict.fromkeys((K, selected)):
        if limit is None:
            continue
        if not a.smoke:
            base._mmap.madvise(mmap.MADV_DONTNEED)
        answers = np.empty((len(queries) - split, K), dtype="i8")
        clock = start(a.smoke)
        samples = []
        for i in range(split, len(queries)):
            if not a.smoke:
                began = time.perf_counter_ns()
            answer = search(db, metric, blobs[i], limit)
            if not a.smoke:
                samples.append(time.perf_counter_ns() - began)
            answers[i - split] = top_ten(answer, limit, n)
        result = finish(clock)
        hits = sum(
            score(answer, base, queries[i], truth[i], None if cutoff is None else cutoff[i])
            for i, answer in enumerate(answers, split)
        )
        result["recall"] = hits / answers.size
        if samples:
            result["p50_ns"], result["p99_ns"] = np.percentile(samples, (50, 99)).tolist()
        results[limit] = result
    writes, filtered = lifecycle(db, path, metric, base, queries, pack, a.smoke)
    return dict(
        dataset=a.dataset,
        rows=n,
        metric=metric,
        precision=kind,
        bits=bits,
        repeat=a.repeat,
        smoke=a.smoke,
        build=build,
        first_after_reopen=first,
        requested_effort={limit: max(200, 3 * limit) for limit in curve},
        wheel_version=humemdb.__version__,
        numpy_version=np.__version__,
        tuning=curve,
        selected_limit=selected,
        scores=results,
        meets_target=selected is not None and results[selected]["recall"] >= TARGET,
        writes=writes,
        lifecycle=filtered,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", choices=DIM)
    parser.add_argument("--rows", type=int, choices=(100_000, 1_000_000))
    parser.add_argument("--root", type=Path, default=Path.home() / "datasets/vectors")
    parser.add_argument("--work", type=Path)
    parser.add_argument("--precision", choices=("vector", "halfvec"))
    parser.add_argument("--bits", type=int, choices=WIDTHS)
    parser.add_argument("--repeat", type=int, choices=range(1, 6), default=1)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--recall", action="store_true", help="recall@10 only, with rescoring and with none")
    a = parser.parse_args()
    if a.smoke:
        a.rows = 320
        with tempfile.TemporaryDirectory(dir=a.work) as tmp:
            a.work = Path(tmp)
            for a.dataset in DIM:
                data = inputs(a)
                for a.precision in ("vector", "halfvec"):
                    for a.bits in WIDTHS:
                        print(json.dumps(run(a, *data)), flush=True)
                        print(json.dumps(recall(a, *data)), flush=True)
        return
    if not all((a.dataset, a.rows, a.work, a.precision, a.bits)):
        parser.error("supply --dataset, --rows, --work, --precision, and --bits")
    print(json.dumps((recall if a.recall else run)(a, *inputs(a))), flush=True)


if __name__ == "__main__":
    main()
