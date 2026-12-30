"""Embedded Parquet diagnostic for generated inputs only. See ../README.md."""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import resource
import statistics
import struct
import subprocess
import sys
import tempfile
import time

# Parameter to the fixture decoder: 0 = i64, -1 = nullable UTF-8, positive = vector width.
WIDTH = {"scalar": 0, "strings": -1, "vectors": 768}


def digest(file):
    with file.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def update(check, key, val):
    data = val if isinstance(val, bytes) else json.dumps(val, ensure_ascii=False).encode()
    check.update(struct.pack("<QI", key, len(data)) + data)


def generate(root, layout, smoke):
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    width = WIDTH[layout]
    n = 4097 if smoke else (16385 if width > 0 else 131073)
    ids = np.arange(n, dtype=np.int64)
    if width > 0:
        matrix = ((np.arange(n * width, dtype=np.int32) % 4093) - 2046).astype(np.float32).reshape(n, width) / 2048
        values = pa.FixedSizeListArray.from_arrays(pa.array(matrix.reshape(-1)), width)
        expected = (row.tobytes() for row in matrix)
    elif width < 0:
        expected = [None if i % 11 == 0 else ("șir " + str(i % 193) if i % 7 else "") for i in range(n)]
        values = pa.array(expected).dictionary_encode()
    else:
        expected = [(i - 65536) * 65537 for i in range(n)]
        values = pa.array(expected, type=pa.int64())
    check = hashlib.sha256()
    for i, val in enumerate(expected):
        update(check, i, val)
    for name, keys in [("valid", ids), ("duplicate", np.concatenate([ids[:-1] + n, [0]]))]:
        pq.write_table(
            pa.table({"id": keys, "val": values}), root / f"{name}.parquet", row_group_size=8191, compression="snappy"
        )
    return dict(layout=layout, rows=n, sha256=digest(root / "valid.parquet"), reopened=check.hexdigest())


def trial(root, arm, verify):
    import humemdb
    import pyarrow.parquet
    from humemdb.bulk import import_parquet

    if not hasattr(humemdb.Connection, "_fixture_direct"):
        raise RuntimeError("The benchmark binding must be on PYTHONPATH")
    oracle = json.loads((root / "expected.json").read_text())
    width = WIDTH[oracle["layout"]]
    file = root / "valid.parquet"
    assert digest(file) == oracle["sha256"]

    def load(db, source):
        if arm == "A":
            return import_parquet(db, source, table="items", key="id")
        return db._fixture_direct(str(source), width)

    with tempfile.TemporaryDirectory(dir=root) as tmp:
        name = str(Path(tmp) / "rows.db")
        with closing(humemdb.connect(name)) as db:
            start = time.time_ns()
            c0 = time.process_time_ns()
            t0 = time.perf_counter_ns()
            result = load(db, file)
            wall = time.perf_counter_ns() - t0
            cpu = time.process_time_ns() - c0
            end = time.time_ns()
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            assert result.rows == oracle["rows"]
            if verify:
                try:
                    load(db, root / "duplicate.parquet")
                except humemdb.Error as exc:
                    assert "unique" in str(exc).lower(), exc
                else:
                    raise AssertionError("a final duplicate succeeded")
        check = hashlib.sha256()
        with closing(humemdb.connect(name)) as db:
            assert db.read("SELECT count(*) FROM items").fetchone() == (oracle["rows"],)
            for offset in range(0, oracle["rows"], 2048):
                rows = db.read("SELECT id, val FROM items WHERE id >= ? ORDER BY id LIMIT 2048", (offset,)).fetchall()
                for i, (key, val) in enumerate(rows, offset):
                    assert i == key
                    update(check, key, val)
            assert check.hexdigest() == oracle["reopened"]
            assert db.read("PRAGMA integrity_check").fetchone() == ("ok",)
    record = dict(oracle, arm=arm, verified_rollback=verify, pyarrow=pyarrow.__version__)
    if not verify:
        record.update(
            start_ns=start,
            end_ns=end,
            wall_ns=wall,
            cpu_ns=cpu,
            peak_kib=peak,
            affinity=sorted(os.sched_getaffinity(0)),
        )
    print(json.dumps(record))


def extend(ratios):
    return min(ratios) <= 1 <= max(ratios) or max(ratios) / min(ratios) > 1.10


def run(root, layout, smoke):
    # Keep the large input buffers out of the parent that spawns measured children.
    prepare = [sys.executable, "-s", __file__, "--generate", str(root), layout]
    subprocess.run(prepare + (["--smoke"] if smoke else []), check=True)

    def block(order, number):
        elapsed = []
        for pos, arm in enumerate(order):
            cmd = [sys.executable, "-s", __file__, "--trial", str(root), arm]
            if not number:
                cmd.append("--verify")
            row = json.loads(subprocess.check_output(cmd))
            print(json.dumps(dict(row, order=order, block=number, position=pos)), flush=True)
            if number:
                elapsed.append(row["wall_ns"])
        if number:
            return sum(elapsed[1:3]) / (elapsed[0] + elapsed[3])

    block("AB", 0)
    if smoke:
        return
    controls, ratios = [], []
    for n in range(1, 4):
        controls.append(block("AAAA", n))
        ratios.append(block("ABBA", n))
    if extend(ratios):
        for n in (4, 5):
            ratios.append(block("ABBA", n))

    def stats(x):
        return dict(median=statistics.median(x), minimum=min(x), maximum=max(x))

    print(
        json.dumps(dict(layout=layout, blocks=len(ratios), elapsed_B_over_A=stats(ratios), control=stats(controls))),
        flush=True,
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with verification enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--generate", nargs=2, help=argparse.SUPPRESS)
    parser.add_argument("--trial", nargs=2, help=argparse.SUPPRESS)
    parser.add_argument("--verify", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.generate:
        root = Path(args.generate[0])
        oracle = generate(root, args.generate[1], args.smoke)
        (root / "expected.json").write_text(json.dumps(oracle))
    elif args.trial:
        trial(Path(args.trial[0]), args.trial[1], args.verify)
    else:
        for layout in WIDTH:
            with tempfile.TemporaryDirectory() as tmp:
                run(Path(tmp), layout, args.smoke)
