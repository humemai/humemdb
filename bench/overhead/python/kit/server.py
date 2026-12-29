"""One fresh process per transport and client count for the server speed kit (#1194)."""

import argparse
import concurrent.futures
import json
import os
import resource
import struct
import tempfile
import threading
import time
from contextlib import closing, nullcontext
from pathlib import Path
from unittest.mock import patch

import httpx2
import humemdb
from humemdb.testing import server

SELECT = "SELECT id, v FROM d WHERE id=?"
INSERT = "INSERT INTO d VALUES (?, ?)"
RANGE = "SELECT id, v FROM d WHERE id BETWEEN ? AND ? ORDER BY id"
OPS = ("write16", "point", "independent16", "atomic16", "range16")
PERIOD_NS = 1_000_000
WARM = 20
ROUNDS = 1000
local = threading.local()
send = httpx2.Client.send


def track(client, request, **kwargs):
    response = send(client, request, **kwargs)
    if samples := getattr(local, "samples", None):
        samples[0] += 1
        samples[1] += len(request.content)
        samples[2] += len(response.content)
    return response


def check(got, expected, what):
    if got != expected:
        raise ValueError(f"{what}: unexpected answer")


def insert(db, rows):
    cursor = db.executemany(INSERT, rows)
    return cursor.rowcount, cursor.lastrowid


def rollback(db, rows):
    extra = rows[-1][0] + 1
    try:
        db.executemany(INSERT, [(extra, rows[0][1]), rows[0]])
    except humemdb.IntegrityError:
        check(db.execute(SELECT, (extra,)).fetchall(), [], "rollback")
    else:
        raise ValueError("duplicate key accepted")


def lost_reply(connect):
    """Drop the answer after the server committed. Reconnect and verify without replay."""
    attempts = 0

    def drop(client, request, **kwargs):
        nonlocal attempts
        attempts += 1
        send(client, request, **kwargs)
        raise httpx2.ReadError("injected lost reply", request=request)

    row = (-1, bytes(3072))
    with closing(connect()) as db, patch.object(httpx2.Client, "send", drop):
        try:
            db.execute(INSERT, row)
        except humemdb.OperationalError:
            check(attempts, 1, "write attempts")
        else:
            raise ValueError("lost reply went unnoticed")
    with closing(connect()) as db:
        check(db.execute(SELECT, (-1,)).fetchall(), [row], "committed write")


def run_client(index, connect, barrier, start, smoke):
    rounds, warm = (1, 1) if smoke else (ROUNDS, WARM)
    first = index * 100_000
    vectors = [struct.pack("<768f", *(index + i + j for j in range(768))) for i in range(16)]
    blocks = [[(first + block * 16 + i, v) for i, v in enumerate(vectors)] for block in range(warm + rounds)]
    rows = blocks[0]
    steps = [{"sql": SELECT, "params": [key]} for key, _ in rows]
    results = {}
    with closing(connect()) as db:

        def point(key):
            return db.execute(SELECT, (key,)).fetchall()

        calls = {
            "point": lambda _: [(lambda: point(first), rows[:1])],
            "independent16": lambda _: [(lambda key=key: point(key), [(key, v)]) for key, v in rows],
            "atomic16": lambda _: [(lambda: [c.fetchall() for c in db.batch(steps)], [[row] for row in rows])],
            "range16": lambda _: [(lambda: db.execute(RANGE, (first, first + 15)).fetchall(), rows)],
            "write16": lambda block: [(lambda: insert(db, block), (16, block[-1][0]))],
        }
        for op in OPS:
            samples = [0, 0, 0]
            groups = []
            barrier.wait()
            for block in blocks[:warm]:
                for fn, expected in calls[op](block):
                    check(fn(), expected, op)
            barrier.wait()
            local.samples = samples
            for n, block in enumerate(blocks[warm:]):
                actions = calls[op](block)
                due = 0 if smoke else start[0] + n * PERIOD_NS
                if not smoke and (wait := due - time.monotonic_ns()) > 0:
                    time.sleep(wait / 1e9)
                group = []
                answers = []
                for fn, expected in actions:
                    before = 0 if smoke else time.monotonic_ns()
                    got = fn()
                    after = 0 if smoke else time.monotonic_ns()
                    group.append([before, after])
                    answers.append((got, expected))
                for got, expected in answers:
                    check(got, expected, op)
                groups.append([due, group])
            local.samples = None
            results[op] = {"wire": samples, "groups": groups}
            barrier.wait()
        rollback(db, blocks[-1])
        for block in blocks:
            check(db.execute(RANGE, (block[0][0], block[-1][0])).fetchall(), block, "write readback")
    return results


def peak_kib(pid):
    # VmHWM describes this executable's address space, without the
    # parent's high-water mark that getrusage can carry across exec.
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return int(line.split()[1])
    raise RuntimeError(f"No VmHWM for {pid}")


def usage(kind, peak):
    r = resource.getrusage(kind)
    return {"cpu_s": r.ru_utime + r.ru_stime, "peak_rss_kib": peak}


def run(path, mode, clients, smoke):
    remote = mode == "http"
    started_ns = time.time_ns()
    start = [0]
    barrier = threading.Barrier(
        clients, action=lambda: start.__setitem__(0, 0 if smoke else time.monotonic_ns()), timeout=60
    )
    with (
        patch.dict(os.environ, PYTHONSAFEPATH="1", PYTHONNOUSERSITE="1", PYTHONPATH=""),
        server(path) if remote else nullcontext() as running,
        patch.object(httpx2.Client, "send", track),
    ):

        def connect():
            return humemdb.connect(running.url, token=running.token) if remote else humemdb.connect(path)

        with closing(connect()) as admin:
            admin.execute("CREATE TABLE d(id INTEGER PRIMARY KEY, v vector(768))")

            def work(i):
                try:
                    return run_client(i, connect, barrier, start, smoke)
                except BaseException:
                    barrier.abort()
                    raise

            with concurrent.futures.ThreadPoolExecutor(clients) as pool:
                jobs = [pool.submit(work, i) for i in range(clients)]
            # A failed client breaks the barrier for its peers. Report the
            # original error even when a lower-numbered peer reached it first.
            for job in jobs:
                if (error := job.exception()) is not None and not isinstance(error, threading.BrokenBarrierError):
                    raise error
            results = [job.result() for job in jobs]
            count = clients * 16 * (2 if smoke else WARM + ROUNDS)
            check(admin.execute("SELECT count(*) FROM d").fetchall(), [(count,)], "row count")
            if smoke and remote:
                lost_reply(connect)
        server_peak = peak_kib(running._process.pid) if remote else None

    for data in results:
        for op, row in data.items():
            requests, sent, received = row["wire"]
            if remote:
                if requests < len(row["groups"]) or min(sent, received) <= 0:
                    raise ValueError(f"{op}: missing HTTP body samples")
            else:
                check(row["wire"], [0, 0, 0], op)
    return {
        "mode": mode,
        "clients": clients,
        "smoke": smoke,
        "humemdb": humemdb.__version__,
        "httpx2": httpx2.__version__,
        "started_unix_ns": started_ns,
        "finished_unix_ns": time.time_ns(),
        "client": usage(resource.RUSAGE_SELF, peak_kib("self")),
        "server": usage(resource.RUSAGE_CHILDREN, server_peak) if remote else None,
        "disk_bytes": sum(file.stat().st_size for file in path.parent.iterdir()),
        "results": results,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=["smoke", "full"], required=True)
    parser.add_argument("--mode", choices=["embedded", "http"], required=True)
    parser.add_argument("--clients", type=int, choices=[1, 4], required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir=os.environ.get("AUDIT_DATA")) as tmp:
        result = run(Path(tmp) / "server.db", args.mode, args.clients, args.scale == "smoke")
        print(json.dumps(result))


if __name__ == "__main__":
    main()
