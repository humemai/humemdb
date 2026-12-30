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

MISS_ORDERS = (
    (5, 10, 15, 20, 30, 40, 201),
    (201, 40, 30, 20, 15, 10, 5),
    (20, 5, 40, 10, 30, 15, 201),
)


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
    misses = a.miss_sweep or a.score_floor is not None
    prefix = "miss" if misses else "fixed"
    path = a.work / f"{prefix}-{a.dataset}-{a.rows}-{a.precision}-{a.bits}-r{a.repeat}.db"
    if a.score_floor is None:
        build(path, a, base)
    before = study.digest(path) if a.smoke or misses else None
    if a.score_floor is not None:
        study.check(before == a.graph_sha256, "graph does not match tuning")

    def search(effort, start, end, floor=None):
        # Warm the fresh connection on a tuning query, even for the held-out pass.
        payload = queries[0].tobytes() + queries[start:end].tobytes()
        mode = "smoke" if a.smoke else "timed"
        command = [a.binary, path, str(effort), mode]
        if floor is not None:
            command.append(str(floor))
        proc = subprocess.run(command, input=payload, stdout=subprocess.PIPE, check=True)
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

    result = dict(
        dataset=a.dataset,
        rows=a.rows,
        metric=study.METRIC[a.dataset],
        precision=a.precision,
        bits=a.bits,
        repeat=a.repeat,
        smoke=a.smoke,
        k=study.K,
    )
    if misses:
        result.update(effort=200, graph_sha256=before)
        if a.miss_sweep:
            order = MISS_ORDERS[(a.repeat - 1) % len(MISS_ORDERS)]
            result["tuning"] = {floor: search(200, 0, split, floor) for floor in order}
        if a.score_floor is not None or a.smoke:
            chosen = 201 if a.smoke else a.score_floor
            passes = [
                dict(miss_floor=floor, **search(200, split, len(queries), floor)) for floor in (20, chosen, chosen, 20)
            ]
            for first, last in ((0, 3), (1, 2)):
                a_ids = [s["ids"] for s in passes[first]["samples"]]
                b_ids = [s["ids"] for s in passes[last]["samples"]]
                study.check(a_ids == b_ids, "repeated pass changed ordered IDs")
            result["scores"] = passes
    else:
        efforts = sorted({max(200, 3 * limit) for limit in study.LIMITS if limit < a.rows})
        tuning = {effort: search(effort, 0, split) for effort in efforts}
        selected = next((e for e in efforts if tuning[e]["recall"] >= study.TARGET), None)
        scores = {e: search(e, split, len(queries)) for e in dict.fromkeys((200, selected)) if e is not None}
        result.update(
            tuning=tuning,
            selected_effort=selected,
            scores=scores,
            meets_target=selected is not None and scores[selected]["recall"] >= study.TARGET,
        )
    if a.smoke:
        default = result["tuning"][20 if misses else 200]
        held_out = result["scores"][0 if misses else 200]
        with closing(humemdb.connect(path, duckdb=False)) as db:
            for sample in default["samples"] + held_out["samples"]:
                query = queries[sample["query"]].tobytes()
                expected = study.search(db, study.METRIC[a.dataset], query, study.K)
                study.check(sample["ids"] == expected, "default effort differs from SQL")
    if before is not None:
        study.check(study.digest(path) == before, "database changed")
    return result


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
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--miss-sweep", action="store_true", help="tune miss floors at effort 200")
    modes.add_argument("--score-floor", type=int, choices=MISS_ORDERS[0], help="score 20 vs this floor in ABBA order")
    parser.add_argument("--graph-sha256", help="graph_sha256 from the matching --miss-sweep")
    a = parser.parse_args()
    if (a.score_floor is None) != (a.graph_sha256 is None):
        parser.error("--score-floor and --graph-sha256 must be supplied together")
    if a.smoke and a.score_floor is not None:
        parser.error("use --miss-sweep --smoke for the synthetic ABBA check")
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
