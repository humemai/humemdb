"""Fixed-k search on the quantization study's inputs and pre-edit index."""

import argparse
import json
import os
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path

import humemdb
import numpy as np
import study


def build(path, a, base):
    study.check(not path.exists(), path)
    pack = "vector16" if a.precision == "halfvec" else ""
    with closing(humemdb.connect(path, duckdb=False)) as db:
        db.execute(f"CREATE TABLE d(id INTEGER PRIMARY KEY, v {a.precision}({base.shape[1]}))")
        for first in range(0, len(base), 2048):
            batch = base[first : first + 2048].astype("f4")
            with db.transaction():
                db.executemany(
                    f"INSERT INTO d VALUES (?,{pack}(?))", [(i, v.tobytes()) for i, v in enumerate(batch, first)]
                )
        metric = study.METRIC[a.dataset]
        db.execute(f"CREATE VECTOR INDEX ix ON d(v) WITH (metric='{metric}', quantization_bits={a.bits})")
        study.size(db, path)


def run(a):
    base, queries, truth, cutoff = study.inputs(a)
    split = 8 if a.smoke else study.TUNE
    path = a.work / f"fixed-{a.dataset}-{a.rows}-{a.precision}-{a.bits}-r{a.repeat}.db"
    build(path, a, base)
    before = study.digest(path) if a.smoke else None

    def search(effort, start, end):
        # Warm the fresh connection on a tuning query, even for the held-out pass.
        payload = queries[0].tobytes() + queries[start:end].tobytes()
        mode = "smoke" if a.smoke else "timed"
        proc = subprocess.run([a.binary, path, str(effort), mode], input=payload, stdout=subprocess.PIPE, check=True)
        lines = proc.stdout.splitlines()
        study.check(len(lines) == end - start, "wrong answer count")
        samples = []
        matches = 0
        for i, line in enumerate(lines, start):
            ns, *ids = line.split()
            hits = study.top_ten(list(map(int, ids)), study.K, len(base))
            matches += study.score(hits, base, queries[i], truth[i], None if cutoff is None else cutoff[i])
            samples.append(dict(query=i, ids=hits, ns=None if a.smoke else int(ns)))
        result = dict(recall=matches / (study.K * len(samples)), samples=samples)
        if not a.smoke:
            result["p50_ns"], result["p99_ns"] = np.percentile([s["ns"] for s in samples], (50, 99)).tolist()
        return result

    efforts = sorted({max(200, 3 * limit) for limit in study.LIMITS if limit < a.rows})
    tuning = {effort: search(effort, 0, split) for effort in efforts}
    selected = next((e for e in efforts if tuning[e]["recall"] >= study.TARGET), None)
    scores = {e: search(e, split, len(queries)) for e in dict.fromkeys((200, selected)) if e is not None}
    if a.smoke:
        with closing(humemdb.connect(path, duckdb=False)) as db:
            for sample in tuning[200]["samples"] + scores[200]["samples"]:
                query = queries[sample["query"]].tobytes()
                expected = study.search(db, study.METRIC[a.dataset], query, study.K)
                study.check(sample["ids"] == expected, "default effort differs from SQL")
        study.check(study.digest(path) == before, "database changed")
    return dict(
        dataset=a.dataset,
        rows=a.rows,
        metric=study.METRIC[a.dataset],
        precision=a.precision,
        bits=a.bits,
        repeat=a.repeat,
        smoke=a.smoke,
        k=study.K,
        tuning=tuning,
        selected_effort=selected,
        scores=scores,
        meets_target=selected is not None and scores[selected]["recall"] >= study.TARGET,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--dataset", choices=study.DIM)
    parser.add_argument("--rows", type=int, choices=(100_000, 1_000_000))
    parser.add_argument("--root", type=Path, default=Path.home() / "datasets/vectors")
    parser.add_argument("--work", type=Path)
    parser.add_argument("--precision", choices=("vector", "halfvec"))
    parser.add_argument("--bits", type=int, choices=study.WIDTHS)
    parser.add_argument("--repeat", type=int, choices=range(1, 6), default=1)
    parser.add_argument("--smoke", action="store_true")
    a = parser.parse_args()
    a.binary = a.binary.resolve()
    if not a.binary.is_file() or not os.access(a.binary, os.X_OK):
        parser.error(f"not an executable file: {a.binary}")
    if a.smoke:
        a.rows = 320
        with tempfile.TemporaryDirectory(dir=a.work) as tmp:
            a.work = Path(tmp)
            for a.dataset in study.DIM:
                for a.precision in ("vector", "halfvec"):
                    for a.bits in study.WIDTHS:
                        print(json.dumps(run(a)), flush=True)
        return
    if not all((a.dataset, a.rows, a.work, a.precision, a.bits)):
        parser.error("supply --dataset, --rows, --work, --precision, and --bits")
    print(json.dumps(run(a)))


if __name__ == "__main__":
    main()
