"""Compare maintained and rebuilt indexes on the same sliding windows. See README.md."""

import argparse
import json
from contextlib import closing
from pathlib import Path

import humemdb
import numpy as np

from study import DIM, K, METRIC, check, inputs, read


def streams(base, rows):
    """Keep row order and perturbations independent of the width and graph build."""
    rng = np.random.default_rng(1)
    sample = base[rng.permutation(len(base))[: 2 * rows]].astype("f4")
    sample /= np.linalg.norm(sample, axis=1, keepdims=True)
    first, second = np.split(sample, 2)

    # Visit clusters along their first principal direction, preserving order within each.
    centers = first[rng.choice(rows, 50, replace=False)]
    for _ in range(15):
        labels = (first @ centers.T).argmax(axis=1)
        for i in np.unique(labels):
            mean = first[labels == i].mean(axis=0)
            centers[i] = mean / np.linalg.norm(mean)
    axis = np.linalg.svd(centers - centers.mean(axis=0), full_matrices=False)[2][0]
    ranks = np.argsort(np.argsort(centers @ axis))
    yield "sorted", first[np.argsort(ranks[labels], kind="stable")]
    jump = rows * 3 // 8
    # Reverse the new vectors so this is a distribution shift, not just another random sample.
    yield "jump", np.concatenate([first[:jump], -second[jump:]])
    direction = rng.standard_normal(first.shape[1]).astype("f4")
    direction /= np.linalg.norm(direction)
    yield "far", first + np.linspace(0, 25, rows, dtype="f4")[:, None] * direction


def create(db, name, metric, bits):
    db.execute(f"CREATE VECTOR INDEX {name} ON d(v) WITH (metric='{metric}', quantization_bits={bits})")
    stored = db.execute(f"SELECT coalesce((SELECT v FROM humemdb_vector_{name}_meta WHERE k='bits'),8)").fetchone()[0]
    check(stored == bits, stored)


def score(db, metric, vectors, end, window, count):
    # The secondary key forces a full SQL ranking, independent of either index.
    sql = f"SELECT id, vector_distance(v, ?, '{metric}') AS distance FROM d ORDER BY distance, id LIMIT {K}"
    queries = []
    for i in range(count):
        last = end - 1 - i * 20
        query = (0.7 * vectors[last] + 0.3 * vectors[last - 7]).tobytes()
        if i == 0:
            plan = db.execute("EXPLAIN QUERY PLAN " + sql, (query,)).fetchall()
            check("humemdb_vector_search" not in str(plan), plan)
        expected = [row[0] for row in db.execute(sql, (query,)).fetchall()]
        check(len(expected) == K, expected)
        result = {"expected": expected}
        for name in ("kept", "fresh"):
            hits = [
                row[0]
                for row in db.execute(f"SELECT rowid FROM humemdb_vector_search('{name}', ?, {K})", (query,)).fetchall()
            ]
            check(len(set(hits)) == len(hits) == K and all(end - window <= j < end for j in hits), hits)
            result[name] = hits
        queries.append(result)
    return queries


def run(path, dataset, stream, vectors, bits, smoke):
    metric = METRIC[dataset]
    window, count = (400, 8) if smoke else (10_000, 200)
    checkpoints = (400, 800) if smoke else (10_000, 16_000, 20_000, 30_000, 40_000)
    check(not path.exists(), path)
    with closing(humemdb.connect(path, duckdb=False)) as db:
        db.execute(f"CREATE TABLE d(id INTEGER PRIMARY KEY, v vector({DIM[dataset]}))")
        create(db, "kept", metric, bits)
        for end in range(100, len(vectors) + 1, 100):
            with db.transaction():
                for i in range(end - 100, end):
                    db.execute("INSERT INTO d VALUES (?, ?)", (i, vectors[i].tobytes()))
                    if i >= window:
                        db.execute("DELETE FROM d WHERE id=?", (i - window,))
            if end not in checkpoints:
                continue
            live = db.execute("SELECT id FROM d ORDER BY id").fetchall()
            check([row[0] for row in live] == list(range(end - window, end)), "wrong live window")
            create(db, "fresh", metric, bits)
            for name in ("kept", "fresh"):
                size = db.execute(f"SELECT count(*) FROM humemdb_vector_{name}_code").fetchone()[0]
                check(size == window + 1, (name, size))
            queries = score(db, metric, vectors, end, window, count)
            db.execute("DROP INDEX fresh")
            result = dict(
                dataset=dataset, metric=metric, stream=stream, bits=bits, end=end, window=window, queries=queries
            )
            for name in ("kept", "fresh"):
                matches = [len(set(q[name]).intersection(q["expected"])) for q in queries]
                result[name] = dict(recall=sum(matches) / (count * K), below_eight=sum(n < 8 for n in matches))
            print(json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=METRIC, required=True)
    parser.add_argument("--stream", choices=("sorted", "jump", "far"))
    parser.add_argument("--root", type=Path)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true")
    a = parser.parse_args()
    rows = 800 if a.smoke else 40_000
    if a.smoke:
        base = inputs(argparse.Namespace(rows=2 * rows, dataset=a.dataset, smoke=True))[0]
    elif a.root is None:
        parser.error("--root is required unless using --smoke")
    elif a.dataset == "sift":
        base = read(a.root / "bigann-128/base_prefix10M.u8bin", "u1", 2 * rows, DIM[a.dataset])
    else:
        base = read(a.root / "wiki-cohere-768/wikipedia_base_prefix1M.bin", "<f4", 2 * rows, DIM[a.dataset])
    for stream, vectors in streams(base, rows):
        if a.stream and a.stream != stream:
            continue
        for bits in (8, 4):
            path = a.work / f"{a.dataset}-{stream}-{bits}.db"
            run(path, a.dataset, stream, vectors, bits, a.smoke)


if __name__ == "__main__":
    main()
