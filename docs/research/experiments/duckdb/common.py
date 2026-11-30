"""Helpers shared by the scripts: timing with peak memory and read I/O, result checksums, the change-log apply."""

import hashlib
import json
import os
import statistics
import threading
import time
from decimal import Decimal

PAGE = os.sysconf("SC_PAGE_SIZE")


def rss_bytes():
    with open("/proc/self/statm") as f:
        return int(f.read().split()[1]) * PAGE


def proc_io():
    out = {}
    with open("/proc/self/io") as f:
        for line in f:
            k, v = line.split(":")
            out[k] = int(v)
    return out


class PeakRss:
    """Samples the resident set every 2 ms in a thread; peak minus the value at start."""

    def __enter__(self):
        self.base = rss_bytes()
        self.peak = self.base
        self.stop = threading.Event()
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()
        return self

    def _run(self):
        while not self.stop.is_set():
            self.peak = max(self.peak, rss_bytes())
            time.sleep(0.002)

    def __exit__(self, *exc):
        self.stop.set()
        self.t.join()
        self.peak = max(self.peak, rss_bytes())

    @property
    def delta_mib(self):
        return (self.peak - self.base) / 2**20


def measure(run):
    """One untimed run, then 5 timed runs (3 if the first took over 2 s, 1 if over 20 s). Median in ms."""
    t = time.perf_counter()
    rows = run()
    first = (time.perf_counter() - t) * 1000
    reps = 5 if first < 2000 else (3 if first < 20000 else 1)
    samples, peaks = [], []
    io0 = proc_io()
    for _ in range(reps):
        with PeakRss() as p:
            t = time.perf_counter()
            run()
            samples.append((time.perf_counter() - t) * 1000)
        peaks.append(p.delta_mib)
    io1 = proc_io()
    return {
        "median_ms": statistics.median(samples), "samples_ms": [round(s, 3) for s in samples], "first_ms": round(first, 3),
        "peak_rss_delta_mib": round(max(peaks), 1),
        "rchar_mib_per_run": round((io1["rchar"] - io0["rchar"]) / reps / 2**20, 2),
        "read_bytes_mib_per_run": round((io1["read_bytes"] - io0["read_bytes"]) / reps / 2**20, 2),
        "checksum": checksum(rows),
    }


def checksum(rows):
    n, total, text = 0, 0.0, []
    for row in rows:
        n += 1
        for v in row:
            if isinstance(v, bool) or v is None:
                text.append(repr(v))
            elif isinstance(v, (int, float, Decimal)):
                total += float(v)
            else:
                text.append(str(v))
    return {"rows": n, "numeric_sum": total, "text_md5": hashlib.md5("\x1f".join(sorted(text)).encode()).hexdigest()}


def same_answer(a, b):
    if a["rows"] != b["rows"] or a["text_md5"] != b["text_md5"]:
        return False
    return abs(a["numeric_sum"] - b["numeric_sum"]) <= 1e-6 * max(1.0, abs(a["numeric_sum"]))


def versions():
    import duckdb
    out = {"duckdb": duckdb.__version__}
    try:
        import apsw
        out["sqlite"] = apsw.sqlite_lib_version()
        out["apsw"] = apsw.apsw_version()
    except ImportError:
        pass
    try:
        import pyarrow
        out["pyarrow"] = pyarrow.__version__
    except ImportError:
        pass
    return out


def dump(path, obj):
    with open(path, "w") as f:
        json.dump(obj, f, indent=1, sort_keys=True)
        f.write("\n")


def file_mib(*paths):
    return round(sum(os.path.getsize(p) for p in paths if os.path.exists(p)) / 2**20, 1)


def duck_config(memory="4GB"):
    """DuckDB's threads and memory limit. HUMEMDB_DUCKDB_THREADS, default the CPUs this process may run on (a two-core
    lane gives 2, a four-core CI runner 4), and HUMEMDB_DUCKDB_MEMORY, default the script's own figure."""
    threads = int(os.environ.get("HUMEMDB_DUCKDB_THREADS") or len(os.sched_getaffinity(0)))
    return {"threads": threads, "memory_limit": os.environ.get("HUMEMDB_DUCKDB_MEMORY") or memory}
