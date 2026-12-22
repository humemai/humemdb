"""Compare the published wheel with a wheel that has the `analytics` feature (DuckDB inside).

    uv run --no-project python scripts/measure-wheel.py BASE.whl ANALYTICS.whl

Each probe is a fresh process with one of the two wheels installed by uv; the two alternate, and
the figures are medians. The numbers come from a shared CI runner: they compare the two wheels
with each other, and are no timing study. The last line is the whole result as JSON.

The `forced` rows set HUMEMDB_SHADOW=1, which makes every read go to the DuckDB copy as well as
to SQLite and fail on a different answer: it shows that DuckDB runs on the platform, and what a
process costs once it has used it. Without the feature the variable does nothing.
"""

import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
import zipfile

ROUNDS = 7
POINT_ROWS = 10_000
POINT_READS = 100_000
NEW_TEXT_READS = 5_000
GROUP_ROWS = 1_000_000
PSUTIL = "psutil==7.2.2"


def files_of(folder):
    return sorted(os.listdir(folder))


def probe():
    """One fresh process: import, open an empty database, then point reads."""
    import psutil

    me = psutil.Process()
    out = {}

    def state(name):
        out[f"rss_{name}"] = me.memory_info().rss
        out[f"threads_{name}"] = me.num_threads()

    state("start")
    t = time.perf_counter()
    import humemdb

    out["import_ms"] = (time.perf_counter() - t) * 1e3
    state("import")
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, "a.db")
        t = time.perf_counter()
        conn = humemdb.connect(path)
        out["open_ms"] = (time.perf_counter() - t) * 1e3
        state("open")
        conn.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)")
        with conn.transaction():
            conn.executemany("INSERT INTO kv VALUES (?, ?)", [(i, f"value {i}") for i in range(POINT_ROWS)])
        sql = "SELECT v FROM kv WHERE id = ?"
        t = time.perf_counter()
        for i in range(POINT_READS):
            conn.execute(sql, (i % POINT_ROWS,)).fetchone()
        out["read_us"] = (time.perf_counter() - t) / POINT_READS * 1e6
        texts = [f"SELECT v FROM kv WHERE id = {i}" for i in range(NEW_TEXT_READS)]
        t = time.perf_counter()
        for text in texts:
            conn.execute(text).fetchone()
        out["new_text_read_us"] = (time.perf_counter() - t) / NEW_TEXT_READS * 1e6
        state("reads")
        out["files"] = files_of(folder)
        conn.close()
    print(json.dumps(out))


def grouped():
    """One fresh process: the same grouped read over a large table, again and again. With DuckDB
    inside, HumemDB may build its copy (`<file>-duckdb`) and answer from it, so this shows that
    DuckDB runs on this platform at all."""
    import psutil

    me = psutil.Process()
    import humemdb

    out = {}
    with tempfile.TemporaryDirectory() as folder:
        conn = humemdb.connect(os.path.join(folder, "g.db"))
        conn.execute("CREATE TABLE m (id INTEGER PRIMARY KEY, k INTEGER, n INTEGER)")
        with conn.transaction():
            conn.executemany("INSERT INTO m VALUES (?, ?, ?)", ((i, i % 1000, i % 97) for i in range(GROUP_ROWS)))
        sql = "SELECT k, count(*), sum(n) FROM m GROUP BY k ORDER BY k"
        times, answers = [], set()
        end = time.monotonic() + 30
        while time.monotonic() < end and len(times) < 60:
            t = time.perf_counter()
            rows = conn.execute(sql).fetchall()
            times.append((time.perf_counter() - t) * 1e3)
            answers.add(repr([tuple(r) for r in rows]))
            time.sleep(0.2)
        out["first_ms"] = times[0]
        out["last10_ms"] = statistics.median(times[-10:])
        out["reads"] = len(times)
        out["distinct_answers"] = len(answers)
        out["rss"] = me.memory_info().rss
        out["threads"] = me.num_threads()
        out["files"] = files_of(folder)
        out["file_bytes"] = {f: os.path.getsize(os.path.join(folder, f)) for f in out["files"]}
        conn.close()
    print(json.dumps(out))


def run(wheel, mode, env=None):
    command = ["uv", "run", "--no-project", "--no-build", "--python", "3.12", "--with", wheel, "--with", PSUTIL]
    command += ["python", os.path.abspath(__file__), mode]
    done = subprocess.run(command, capture_output=True, text=True, timeout=900, env={**os.environ, **(env or {})})
    if done.returncode != 0:
        raise SystemExit(f"{mode} with {wheel} failed ({done.returncode}):\n{done.stdout}\n{done.stderr}")
    return json.loads(done.stdout.splitlines()[-1])


def main(base, analytics):
    wheels = {"without": os.path.abspath(base), "with": os.path.abspath(analytics)}
    result = {}
    for name, wheel in wheels.items():
        with zipfile.ZipFile(wheel) as z:
            infos = z.infolist()
        result[name] = {
            "wheel_bytes": os.path.getsize(wheel),
            "installed_bytes": sum(i.file_size for i in infos),
            "licence_files": [i.filename for i in infos if "licen" in i.filename.lower()],
        }
        run(wheel, "--probe")  # fills uv's cache and writes the .pyc files; not counted
    probes = {name: [] for name in wheels}
    for i in range(ROUNDS):
        order = list(wheels) if i % 2 == 0 else list(wheels)[::-1]
        for name in order:
            probes[name].append(run(wheels[name], "--probe"))
    for name, runs in probes.items():
        for key, value in runs[0].items():
            if key == "files":
                result[name][key] = value
            else:
                values = [r[key] for r in runs]
                result[name][key] = statistics.median(values)
                result[name][f"{key}_range"] = [min(values), max(values)]
        result[name]["grouped"] = run(wheels[name], "--grouped")
        result[name]["forced"] = run(wheels[name], "--grouped", {"HUMEMDB_SHADOW": "1"})
    copies = [f for f in result["with"]["forced"]["files"] if f.endswith("-duckdb")]

    lines = ["| measure | without DuckDB | with DuckDB |", "|---|---:|---:|"]
    for key in [k for k in result["without"] if not k.endswith("_range") and k not in ("grouped", "forced")]:
        lines.append(f"| {key} | {result['without'][key]} | {result['with'][key]} |")
    for part in ("grouped", "forced"):
        for key in result["without"][part]:
            lines.append(f"| {part} {key} | {result['without'][part][key]} | {result['with'][part][key]} |")
    table = "\n".join(lines)
    print(table)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write(table + "\n")
    print("MEASURE-JSON " + json.dumps(result))
    if not copies:
        raise SystemExit("DuckDB never ran: the forced reads left no -duckdb file")


if __name__ == "__main__":
    if sys.argv[1:] == ["--probe"]:
        probe()
    elif sys.argv[1:] == ["--grouped"]:
        grouped()
    else:
        main(*sys.argv[1:])
