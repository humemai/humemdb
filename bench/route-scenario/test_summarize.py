"""Tests of the verdicts of summarize.py (humemdb#651): sizes without a written bar decide nothing about speed."""

import json
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).parent / "summarize.py"
ARMS = ("sqlite", "duckdb", "router")


def run(arm, rows, classes, slow=1, wrong=False):
    """One result file: its `done` record and one heavy read of each class; DuckDB takes a fifth of SQLite's time."""
    ns = 1000 if arm == "sqlite" else 200 * slow
    out = [
        {
            "k": "done",
            "digest": "d",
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


def verdicts(folder, slow_1k=1, wrong_1k=False, missing_1k=False):
    """The verdicts of the model `table` and of the series trace, over runs at 1k, 1M, and 10M."""
    for trace, classes in (("tune", ["table_agg"]), ("held", ["table_agg"]), ("series", ["series_bucket_many"])):
        for rows in (1_000, 1_000_000, 10_000_000):
            for arm in ARMS:
                small = rows == 1_000
                if small and missing_1k and arm == "router":
                    continue
                reads = classes + ["series_bucket_many_wr"] if trace == "series" else classes
                lines = run(
                    arm,
                    rows,
                    reads,
                    slow=slow_1k if small and arm != "sqlite" else 1,
                    wrong=small and wrong_1k and arm == "duckdb",
                )
                key = {"trace": trace, "rows": rows, "arm": arm, "threads": 4}
                text = "".join(json.dumps({**key, **line}) + "\n" for line in lines)
                (folder / f"{trace}-{rows}-{arm}.jsonl").write_text(text)
    out = subprocess.run(
        [sys.executable, "-I", "-B", str(SCRIPT), str(folder)], capture_output=True, text=True, check=True
    ).stdout
    cells = {
        line.split("|")[1].strip(): line.split("|")[2].strip() for line in out.splitlines() if line.startswith("|")
    }
    return cells["table"], cells["write in SQLite, read in DuckDB"]


def test_runs_that_agree_and_are_fast_pay(tmp_path):
    assert verdicts(tmp_path) == ("yes", "yes")


def test_a_wrong_answer_at_1k_only_is_no(tmp_path):
    assert verdicts(tmp_path, wrong_1k=True) == ("NO (wrong answers)", "NO (wrong answers)")


def test_a_slow_1k_run_changes_no_verdict(tmp_path):
    assert verdicts(tmp_path, slow_1k=1000) == ("yes", "yes")


def test_a_missing_1k_arm_changes_no_verdict(tmp_path):
    assert verdicts(tmp_path, missing_1k=True) == ("yes", "yes")
