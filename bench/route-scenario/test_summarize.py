"""Tests of the verdicts of summarize.py (humemdb#651): which runs decide, and what a wrong or missing one does."""

import json
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).parent / "summarize.py"
ARMS = ("sqlite", "duckdb", "router")
SIZES = (1_000, 1_000_000, 10_000_000)
TRACES = ("tune", "held", "series")
NOT_DECIDED = "NOT DECIDED (a run is missing or incomplete)"


def run(arm, rows, classes, slow=1, wrong=False, digest="d"):
    """One result file: its `done` record and one heavy read of each class; DuckDB takes a fifth of SQLite's time."""
    ns = 1000 if arm == "sqlite" else 200 * slow
    out = [
        {
            "k": "done",
            "digest": digest,
            "rows_done": rows,
            "duckdb_bytes": 0 if arm == "sqlite" else 1,
            "sqlite_bytes": 1,
            "unavailable": 0,
            "heavy_reads": len(classes),
            "peak_rss_kib": 1,
            "wall_s": 1,
        }
    ]
    for cls in classes:
        out.append({"k": "heavy", "cp": 0, "class": cls, "ns": ns, "sync_ns": 0, "sum": "bad" if wrong else "good"})
    return out


def summary(folder, sizes=SIZES, traces=TRACES, slow_1k=1, wrong_at=None, other_trace_at=None, missing_1k=False):
    """The summary of made-up runs. At the size `wrong_at` the `duckdb` arm's answers differ from SQLite's; at the size
    `other_trace_at` it also replayed another trace than the `sqlite` arm.

    Returns the model `table` (verdict, wrong answers, reaches DuckDB today) and the verdict of the series trace.
    """
    for trace in traces:
        for rows in sizes:
            for arm in ARMS:
                small = rows == 1_000
                if small and missing_1k and arm == "router":
                    continue
                reads = ["series_bucket_many", "series_bucket_many_wr"] if trace == "series" else ["table_agg"]
                other = rows == other_trace_at and arm == "duckdb"
                lines = run(
                    arm,
                    rows,
                    reads,
                    slow=slow_1k if small and arm != "sqlite" else 1,
                    wrong=other or (rows == wrong_at and arm == "duckdb"),
                    digest="e" if other else "d",
                )
                key = {"trace": trace, "rows": rows, "arm": arm, "threads": 4}
                text = "".join(json.dumps({**key, **line}) + "\n" for line in lines)
                (folder / f"{trace}-{rows}-{arm}.jsonl").write_text(text)
    out = subprocess.run(
        [sys.executable, "-I", "-B", str(SCRIPT), str(folder)], capture_output=True, text=True, check=True
    ).stdout
    cells = {}
    for line in out.splitlines():
        if line.startswith("|"):
            parts = [part.strip() for part in line.split("|")[1:-1]]
            cells[parts[0]] = parts[1:]
    series = cells.get("write in SQLite, read in DuckDB", [None])[0]
    return tuple(cells["table"][:3]), series


def test_runs_that_agree_and_are_fast_pay(tmp_path):
    assert summary(tmp_path) == (("yes", "0", "yes"), "yes")


def test_a_wrong_answer_at_1k_only_is_no(tmp_path):
    table, series = summary(tmp_path, wrong_at=1_000)
    assert (table[0], series) == ("NO (wrong answers)", "NO (wrong answers)")


def test_a_slow_1k_run_changes_no_verdict(tmp_path):
    assert summary(tmp_path, slow_1k=1000) == (("yes", "0", "yes"), "yes")


def test_a_missing_1k_arm_changes_no_verdict(tmp_path):
    assert summary(tmp_path, missing_1k=True) == (("yes", "0", "yes"), "yes")


def test_a_wrong_answer_is_no_before_the_10m_runs_exist(tmp_path):
    table, series = summary(tmp_path, sizes=(1_000_000,), wrong_at=1_000_000)
    assert (table[0], series) == ("NO (wrong answers)", "NO (wrong answers)")


def test_another_trace_at_1m_is_not_decided_and_no_wrong_answer(tmp_path):
    table, series = summary(tmp_path, other_trace_at=1_000_000)
    assert (table, series) == ((NOT_DECIDED, "0", "NOT DECIDED"), "NOT DECIDED")


def test_another_trace_at_1k_changes_no_verdict(tmp_path):
    assert summary(tmp_path, other_trace_at=1_000) == (("yes", "0", "yes"), "yes")


def test_a_trace_without_files_is_not_decided(tmp_path):
    for traces in (("tune",), ("held",)):
        folder = tmp_path / traces[0]
        folder.mkdir()
        table, _ = summary(folder, traces=traces)
        assert table == (NOT_DECIDED, "0", "NOT DECIDED")


def test_reaching_duckdb_is_not_decided_without_the_10m_runs(tmp_path):
    table, series = summary(tmp_path, sizes=(1_000_000,))
    assert (table, series) == ((NOT_DECIDED, "0", "NOT DECIDED"), "NOT DECIDED")
