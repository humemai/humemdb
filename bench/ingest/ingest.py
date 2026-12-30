"""Matched single-transaction imports on Linux. See README.md for measurement boundaries."""

import argparse
import csv
import hashlib
import json
import os
import statistics
import struct
import subprocess
import sys
import tempfile
import time
from contextlib import closing, nullcontext
from functools import lru_cache, partial
from pathlib import Path

import httpx2
import humemdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from humemdb.testing import server

FORMATS = ("csv", "jsonl", "arrow", "matrix", "parquet")
MODES = ("embedded", "http")
DIM = 768
SERVER_ARGS = ("--request-limit", "1073741824", "--time-limit", "600", "--durability", "relaxed")


def scalar(i):
    return i, f'row "{i}", café', (i % 1024) / 8


@lru_cache(maxsize=1024)
def tail(offset):
    return struct.pack(f"<{DIM - 1}f", *((offset + j) % 1024 - 512 for j in range(1, DIM)))


def vector(i):
    return struct.pack("<f", i) + tail(i * 3 % 1024)


def matrix(raw, first):
    values = pa.Array.from_buffers(pa.float32(), len(raw) // 4, [None, pa.py_buffer(raw)])
    vectors = pa.FixedSizeListArray.from_arrays(values, DIM)
    return pa.table({"id": range(first, first + len(vectors)), "v": vectors})


def fixtures(root, rows, batch):
    schema = pa.schema([("id", pa.int64()), ("label", pa.string()), ("score", pa.float64())])
    with (
        (root / "csv").open("w", newline="", encoding="utf-8") as csv_file,
        (root / "jsonl").open("w", encoding="utf-8") as lines,
        pa.OSFile(str(root / "arrow"), "wb") as stream,
        pa.ipc.new_stream(stream, schema) as arrow,
        (root / "matrix").open("wb") as raw,
        pq.ParquetWriter(root / "parquet", matrix(vector(0), 0).schema) as parquet,
    ):
        writer = csv.writer(csv_file)
        writer.writerow(schema.names)
        for start in range(0, rows, batch):
            ids = range(start, min(start + batch, rows))
            records = [scalar(i) for i in ids]
            writer.writerows(records)
            for record in records:
                lines.write(json.dumps(dict(zip(schema.names, record))) + "\n")
            arrow.write_batch(pa.record_batch(list(zip(*records)), schema=schema))
            data = b"".join(vector(i) for i in ids)
            raw.write(data)
            parquet.write_table(matrix(data, start))


def load(db, source, batch):
    kind = source.name
    if kind in ("csv", "jsonl"):
        return db.import_file(source, format=kind, table="t")
    if kind == "arrow":
        with pa.ipc.open_stream(source) as reader:
            return db.import_arrow(reader, table="t")
    if kind == "matrix":
        return db.import_arrow(matrix(source.read_bytes(), 0), table="t")
    scanner = ds.dataset(source, format="parquet").scanner(batch_size=batch, use_threads=False)
    return db.import_arrow(scanner.to_reader(), table="t")


def verify(db, rows, vectors):
    if db.execute("SELECT count(*) FROM t").fetchone() != (rows,):
        raise ValueError("row count mismatch")
    for start in range(0, rows, 1024):
        stop = min(start + 1024, rows)
        actual = db.execute("SELECT * FROM t WHERE id >= ? AND id < ? ORDER BY id", (start, stop)).fetchall()
        expected = [(i, vector(i)) if vectors else scalar(i) for i in range(start, stop)]
        if actual != expected:
            raise ValueError(f"value mismatch in rows {start} through {stop - 1}")


def rollback(db, source, rows):
    # The first row is new. The second collides with the first committed ID.
    ids = (rows, 0)
    if source.name in ("csv", "jsonl"):
        bad = source.parent / "duplicate"
        with bad.open("w", encoding="utf-8", newline="") as file:
            if source.name == "csv":
                writer = csv.writer(file)
                writer.writerow(("id", "label", "score"))
                writer.writerows(map(scalar, ids))
            else:
                for i in ids:
                    file.write(json.dumps(dict(zip(("id", "label", "score"), scalar(i)))) + "\n")
        attempt = partial(db.import_file, bad, format=source.name, table="t")
    else:
        if source.name == "arrow":
            data = pa.table({"id": ids, "label": ["new", "old"], "score": [0.0, 0.0]})
        else:
            data = matrix(vector(0) + vector(1), 0).set_column(0, "id", pa.array(ids))
        attempt = partial(db.import_arrow, data, table="t")
    try:
        attempt()
    except humemdb.DataError as error:
        if "UNIQUE" not in str(error):
            raise
    else:
        raise ValueError("duplicate key accepted")
    if db.execute("SELECT id FROM t WHERE id = ?", (rows,)).fetchall():
        raise ValueError("failed import left a row behind")


def cpu(pid):
    if pid == "self":
        return time.process_time()
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def peak(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return int(line.split()[1])
    raise ValueError(f"missing VmHWM for {pid}")


def cgroup_stats():
    stats = {}
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            group = Path("/sys/fs/cgroup") / line[3:].lstrip("/")
            for name in ("cpu.max", "memory.max", "memory.peak", "memory.swap.max"):
                try:
                    stats[name] = (group / name).read_text().strip()
                except OSError:
                    continue
    return stats


def trial(source, mode, rows, batch, smoke):
    vectors = source.name in ("matrix", "parquet")
    schema = "id INTEGER PRIMARY KEY, v BLOB" if vectors else "id INTEGER PRIMARY KEY, label TEXT, score REAL"
    with tempfile.TemporaryDirectory(dir=source.parent) as tmp:
        path = Path(tmp) / "fresh.db"
        with server(path, *SERVER_ARGS) if mode == "http" else nullcontext() as running:
            conn = (
                humemdb.connect(running.url, token=running.token, timeout=660)
                if running
                else humemdb.connect(path, durability="relaxed")
            )
            with closing(conn) as db:
                db.execute(f"CREATE TABLE t({schema})")
                metrics = {}
                if not smoke:
                    pids = {"client": "self"}
                    if running:
                        pids["server"] = running._process.pid
                    before = {name: cpu(pid) for name, pid in pids.items()}
                    started_ns = time.time_ns()
                    start = time.perf_counter()
                result = load(db, source, batch)
                if not smoke:
                    elapsed = time.perf_counter() - start
                    metrics = {
                        "started_unix_ns": started_ns,
                        "seconds": elapsed,
                        "rows_s": rows / elapsed,
                        "input_mib_s": source.stat().st_size / 2**20 / elapsed,
                    }
                    for name, pid in pids.items():
                        metrics[f"{name}_cpu_s"] = cpu(pid) - before[name]
                        metrics[f"{name}_rss_kib"] = peak(pid)
                if (result.rows, result.skipped, result.created) != (rows, 0, False):
                    raise ValueError("unexpected import result")
                rollback(db, source, rows)
        with closing(humemdb.connect(path)) as reopened:
            verify(reopened, rows, vectors)
    return metrics


def summarize(samples):
    if len(samples) != 3 or any(s.keys() != samples[0].keys() for s in samples):
        raise ValueError("expected three complete trials with matching metrics")
    summary = {}
    for key in samples[0]:
        values = [sample[key] for sample in samples]
        summary[key] = {"median": statistics.median(values), "min": min(values), "max": max(values)}
    return summary


def run(root, rows, batch, smoke):
    fixtures(root, rows, batch)
    inputs = {}
    for kind in FORMATS:
        source = root / kind
        with source.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
            os.fsync(file.fileno())
        inputs[kind] = {"sha256": digest, "bytes": source.stat().st_size}
    print(
        json.dumps(
            {
                "smoke": smoke,
                "rows": rows,
                "batch": batch,
                "inputs": inputs,
                "host": os.uname().nodename,
                "cpus": sorted(os.sched_getaffinity(0)),
                "limits": {k: v for k, v in cgroup_stats().items() if k != "memory.peak"},
                "humemdb": humemdb.__version__,
                "python": sys.version,
                "pyarrow": pa.__version__,
                "httpx2": httpx2.__version__,
                "server_args": SERVER_ARGS,
            }
        ),
        flush=True,
    )
    samples = {(kind, mode): [] for kind in FORMATS for mode in MODES}
    for repeat in range(1 if smoke else 3):
        for kind in FORMATS:
            source = root / kind
            for mode in reversed(MODES) if repeat == 1 else MODES:
                if not smoke:
                    with source.open("rb") as file:
                        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                command = [
                    sys.executable,
                    "-I",
                    __file__,
                    "--trial",
                    str(source),
                    mode,
                    "--rows",
                    str(rows),
                    "--batch",
                    str(batch),
                ]
                if smoke:
                    command.append("--smoke")
                metrics = json.loads(subprocess.check_output(command))
                samples[kind, mode].append({k: v for k, v in metrics.items() if k != "started_unix_ns"})
                print(
                    json.dumps({"format": kind, "mode": mode, "repeat": repeat + 1, "verified": True, **metrics}),
                    flush=True,
                )
    if not smoke:
        if (value := cgroup_stats().get("memory.peak")) is not None:
            print(json.dumps({"scope_peak_bytes": int(value)}))
        for (kind, mode), records in samples.items():
            print(json.dumps({"format": kind, "mode": mode, "summary": summarize(records)}))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--batch", type=int, default=2048)
    parser.add_argument("--trial", nargs=2, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.smoke:
        args.rows, args.batch = 7, 3
    if args.rows < 1 or args.batch < 1:
        parser.error("rows and batch must be positive")
    if args.rows > 250_000:
        parser.error("use at most 250000 rows to fit a single vector upload in the 1 GiB request limit")
    if args.trial:
        # testing.server starts a Python child. Keep the same installed wheel as the isolated trial.
        os.environ.update(PYTHONSAFEPATH="1", PYTHONNOUSERSITE="1", PYTHONPATH="")
        source, mode = args.trial
        print(json.dumps(trial(Path(source), mode, args.rows, args.batch, args.smoke)))
    else:
        with tempfile.TemporaryDirectory() as tmp:
            run(Path(tmp), args.rows, args.batch, args.smoke)


if __name__ == "__main__":
    main()
