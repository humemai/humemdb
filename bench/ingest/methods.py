"""Compare two Python import methods per input on Linux. See README.md."""

import argparse
import csv
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import closing, nullcontext
from pathlib import Path

import httpx2
import humemdb
import numpy as np
import pyarrow as pa
import pyarrow.csv as pc
import pyarrow.parquet as pq
from humemdb.bulk import import_numpy, import_parquet
from humemdb.testing import server

# The paired driver runs in isolated mode. Import only the sibling benchmark from here.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import direct  # noqa: E402
import ingest  # noqa: E402
import readers  # noqa: E402

sys.path.pop(0)

ROWS = {"matrix": 8192, "csv": 100000, "parquet": 65536}
METHODS = {"matrix": ("executemany", "import_numpy"), "csv": ("open_csv", "import_file"), "parquet": ("65536", "2048")}


def fixture(source, ids):
    if source.name in readers.SCHEMA:
        readers.fixture(source, ids)
    elif source.name == "csv":
        with source.open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(("id", "label", "score"))
            writer.writerows(map(ingest.scalar, ids))
    elif source.name == "parquet":
        with pq.ParquetWriter(source, ingest.matrix(ingest.vector(0), 0).schema) as writer:
            for start in range(0, len(ids), 2048):
                part = ids[start : start + 2048]
                vectors = b"".join(map(ingest.vector, part))
                writer.write_table(ingest.matrix(vectors, 0).set_column(0, "id", pa.array(part, type=pa.int64())))
    else:
        with source.open("wb") as file:
            file.writelines(map(ingest.vector, ids))


def prepare(source, ids, method):
    if source.name in readers.SCHEMA:
        return readers.prepare(source, method)
    # The matrix starts in memory for both arms. Files start unopened.
    if source.name == "matrix":
        matrix = np.fromfile(source, dtype="<f4").reshape(len(ids), ingest.DIM)
        keys = np.asarray(ids, dtype=np.int64)
        if method == "executemany":

            def insert(db):
                pairs = ((int(i), row.tobytes()) for i, row in zip(keys, matrix, strict=True))
                return db.executemany("INSERT INTO t(id,v) VALUES (?,?)", pairs).rowcount

            return insert
        return lambda db: import_numpy(db, matrix, ids=keys, table="t", column="v").rows
    if source.name == "parquet":
        return lambda db: import_parquet(db, source, table="t", batch_size=int(method)).rows
    if method == "import_file":
        return lambda db: db.import_file(source, format="csv", table="t").rows

    def arrow(db):
        schema = {"id": pa.int64(), "label": pa.string(), "score": pa.float64()}
        with pc.open_csv(source, convert_options=pc.ConvertOptions(column_types=schema)) as reader:
            return db.import_arrow(reader, table="t").rows

    return arrow


def count_bodies(db, metrics):
    send = db._http.send

    def counted(request, **kwargs):
        original = request.stream

        class Counted(httpx2.SyncByteStream):
            def __iter__(self):
                for part in original:
                    metrics["request_bytes"] += len(part)
                    yield part

            def close(self):
                original.close()

        request.stream = Counted()
        response = send(request, **kwargs)
        metrics["response_bytes"] += len(response.content)
        return response

    metrics.update(request_bytes=0, response_bytes=0)
    db._http.send = counted
    return send


def trial(source, mode, method, rows, smoke):
    vectors = source.name != "csv"
    schema = readers.SCHEMA.get(
        source.name, "id INTEGER PRIMARY KEY, v BLOB" if vectors else "id INTEGER PRIMARY KEY, label TEXT, score REAL"
    )
    metrics = {}
    with tempfile.TemporaryDirectory(dir=source.parent) as tmp:
        path = Path(tmp) / "fresh.db"
        if method in ("packed", "view", "direct", "arrow_rows"):
            decode = direct.native(source.parent) if method == "direct" else direct.arrow_rows

            def make(path, ids, name):
                return direct.prepare(path, ids, name, decode)
        else:
            make = prepare
        run = make(source, range(rows), method)
        with server(path, *ingest.SERVER_ARGS) if mode == "http" else nullcontext() as running:
            conn = (
                humemdb.connect(running.url, token=running.token, timeout=660)
                if running
                else humemdb.connect(path, durability="relaxed")
            )
            with closing(conn) as db:
                db.execute(f"CREATE TABLE t({schema})")
                pids = {"client": "self"}
                if running:
                    pids["server"] = running._process.pid
                    send = count_bodies(db, metrics)
                if not smoke:
                    before = {name: ingest.cpu(pid) for name, pid in pids.items()}
                    metrics["started_unix_ns"] = time.time_ns()
                    start = time.perf_counter()
                count = run(db)
                if not smoke:
                    elapsed = time.perf_counter() - start
                    metrics.update(
                        seconds=elapsed, rows_s=rows / elapsed, input_mib_s=source.stat().st_size / 2**20 / elapsed
                    )
                    for name, pid in pids.items():
                        metrics[f"{name}_cpu_s"] = ingest.cpu(pid) - before[name]
                        metrics[f"{name}_rss_kib"] = ingest.peak(pid)
                if count != rows:
                    raise ValueError(f"{count} rows imported, expected {rows}")
                if running:
                    db._http.send = send
                    if min(metrics["request_bytes"], metrics["response_bytes"]) <= 0:
                        raise ValueError("unmeasured transfer")
                bad = Path(tmp) / source.name
                fixture(bad, [rows, 0])
                try:
                    make(bad, [rows, 0], method)(db)
                except (humemdb.DataError, humemdb.IntegrityError) as error:
                    if "UNIQUE" not in str(error):
                        raise
                else:
                    raise ValueError("duplicate key accepted")
                if db.execute("SELECT id FROM t WHERE id = ?", (rows,)).fetchall():
                    raise ValueError("failed import left a row behind")
        with closing(humemdb.connect(path)) as reopened:
            if source.name in readers.SCHEMA:
                readers.verify(reopened, rows, source.name)
            else:
                ingest.verify(reopened, rows, vectors)
    return metrics


def emit(**data):
    print(json.dumps(data), flush=True)


def run(root, smoke, bypass, parquet_readers=False, text=False):
    if bypass:
        direct.build(root)
    if text:
        cases = readers.TEXT_CASES
        sizes = dict.fromkeys(readers.TEXT, 100000)
    elif parquet_readers:
        cases = readers.CASES
        sizes = readers.ROWS
    elif bypass:
        cases = direct.CASES
        sizes = {"matrix": 8192, "parquet": 8192}
    else:
        cases = {kind: (kind, methods) for kind, methods in METHODS.items()}
        sizes = ROWS
    for label, (kind, methods) in cases.items():
        rows = 7 if smoke else sizes[kind]
        source = root / kind
        fixture(source, range(rows))
        with source.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
            os.fsync(file.fileno())
        emit(source=label, rows=rows, sha256=digest, size=source.stat().st_size)
        for mode in ingest.MODES:
            ratios = []
            for block in range(1 if smoke else 5):
                times = []
                for i, arm in enumerate("AB" if smoke else "ABBA"):
                    method = methods[arm == "B"]
                    if not smoke and kind != "matrix":
                        with source.open("rb") as file:
                            os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                    args = [sys.executable, "-I", __file__, "--trial", str(source), mode, method, str(rows)]
                    if text:
                        args.append("--text")
                    elif parquet_readers:
                        args.append("--readers")
                    if smoke:
                        args.append("--smoke")
                    result = json.loads(subprocess.check_output(args))
                    emit(
                        source=label,
                        mode=mode,
                        method=method,
                        block=block,
                        position=i,
                        arm=arm,
                        verified=True,
                        **result,
                    )
                    if not smoke:
                        times.append(result["seconds"])
                if not smoke:
                    ratios.append((times[1] + times[2]) / (times[0] + times[3]))
                    if len(ratios) == 3 and (min(ratios) > 1 or max(ratios) < 1) and max(ratios) / min(ratios) <= 1.1:
                        break
            if ratios:
                emit(source=label, mode=mode, ratios=ratios, median_ratio=statistics.median(ratios))
        source.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    tests = parser.add_mutually_exclusive_group()
    tests.add_argument("--text", action="store_true", help="compare native and typed CSV and JSON readers")
    tests.add_argument("--readers", action="store_true", help="compare DuckDB and PyArrow Parquet readers")
    tests.add_argument("--bypass", action="store_true", help="compare vector paths with and without Arrow batches")
    parser.add_argument("--trial", nargs=4, help=argparse.SUPPRESS)
    options = parser.parse_args()
    if options.readers or options.text:
        import duckdb

        pa.set_cpu_count(2)
    if options.trial:
        # Keep a source tree in the working directory out of the server child.
        os.environ.update(PYTHONSAFEPATH="1", PYTHONNOUSERSITE="1", PYTHONPATH="")
        filename, mode, method, size = options.trial
        emit(**trial(Path(filename), mode, method, int(size), options.smoke))
    else:
        emit(
            generated_on=os.uname().nodename,
            smoke=options.smoke,
            versions=[humemdb.__version__, pa.__version__, np.__version__, httpx2.__version__, sys.version],
            duckdb_version=duckdb.__version__ if options.readers or options.text else None,
            arrow_threads=pa.cpu_count(),
            affinity=sorted(os.sched_getaffinity(0)),
            limits=ingest.cgroup_stats(),
            server_args=ingest.SERVER_ARGS,
        )
        with tempfile.TemporaryDirectory() as work:
            if (options.readers or options.text) and any(c in work for c in "*?["):
                raise ValueError("use a temporary directory without glob characters")
            run(Path(work), options.smoke, options.bypass, options.readers, options.text)
