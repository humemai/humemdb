"""Tests of the answer check (V5) of report.py (humemdb#429)."""

import json
import subprocess
import sys
from pathlib import Path

import report

HERE = Path(__file__).parent


def row(design, arm, query, checksum, nodes=1000, rep="main-1", **extra):
    return {
        "design": design,
        "nodes": nodes,
        "arm": arm,
        "rep": rep,
        "query": query,
        "checksum": checksum,
        "k": 3,
        "vm_steps": 1,
        "p50_ns": 1000,
        "p99_ns": 2000,
        **extra,
    }


def cells(rows):
    from collections import defaultdict

    cell = defaultdict(lambda: defaultdict(list))
    for r in rows:
        key = (r["rep"].split("-")[0], r["nodes"], r["design"], r["arm"], r["query"])
        for f in ("checksum", "p50_ns"):
            cell[key][f].append(r[f])
    return cell


def test_agreeing_answers_are_not_wrong():
    rows = [row(d, a, "hop1", 7) for d in ("a", "b") for a in ("sql", "hdb")]
    assert report.wrong_cells(cells(rows)) == set()


def test_a_mismatch_is_caught():
    rows = [
        row("a", "sql", "path13", 7),
        row("a", "hdb", "path13", 7),
        row("a", "ladybug", "path13", 7),
        row("a", "duckpgq", "path13", 9),
    ]
    assert report.wrong_cells(cells(rows)) == {(1000, "a", "duckpgq", "path13")}


def test_no_majority_marks_every_pair():
    rows = [row("a", "sql", "hop1", 1), row("b", "sql", "hop1", 2)]
    assert report.wrong_cells(cells(rows)) == {(1000, "a", "sql", "hop1"), (1000, "b", "sql", "hop1")}


def test_repetitions_that_disagree_are_wrong():
    rows = [
        row("a", "sql", "hop1", 7, rep="main-1"),
        row("a", "sql", "hop1", 8, rep="main-2"),
        row("b", "sql", "hop1", 7),
        row("c", "sql", "hop1", 7),
    ]
    assert (1000, "a", "sql", "hop1") in report.wrong_cells(cells(rows))


def test_b_sup_shares_are_compared_inside_their_share():
    rows = [
        row("b-sup-0-full", "sql", "hop1", 1),
        row("b-sup-0-partial", "sql", "hop1", 1),
        row("b-sup-90-full", "sql", "hop1", 2),
        row("b-sup-90-partial", "sql", "hop1", 2),
    ]
    assert report.wrong_cells(cells(rows)) == set()


def test_the_report_names_the_wrong_cell_and_does_not_time_it(tmp_path):
    rows = [
        row("a", "sql", "path13", 7),
        row("a", "hdb", "path13", 7),
        row("a", "ladybug", "path13", 7),
        row("a", "duckpgq", "path13", 9),
    ]
    res = tmp_path / "results.jsonl"
    res.write_text("".join(json.dumps(r) + "\n" for r in rows))
    out = subprocess.run(
        [sys.executable, "-I", "-B", str(HERE / "report.py"), str(res)], capture_output=True, text=True, check=True
    ).stdout
    assert "V5 answers: WRONG" in out and "duckpgq" in out
    assert "| path13 | wrong |" in out


def run_report(tmp_path, env_text):
    res = tmp_path / "results.jsonl"
    res.write_text(json.dumps(row("a", "sql", "point", 7)) + "\n")
    env = tmp_path / "env.txt"
    env.write_text(env_text)
    return subprocess.run(
        [sys.executable, "-I", "-B", str(HERE / "report.py"), str(res), "--env", str(env)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def throttle(when, cpu, core):
    return f"throttle {when} cpu{cpu} core {core} package 0 core_ms 0 package_ms 0\n"


def test_v2_needs_a_start_and_end_pair(tmp_path):
    out = run_report(tmp_path, throttle("start", 0, 0) + throttle("start", 1, 0))
    assert "V2 throttle counters: not checked (start read 2 cpus, end read 0, unreadable counters on [])" in out
    assert "did not grow" not in out


def test_v2_compares_every_cpu(tmp_path):
    both = throttle("start", 0, 0) + throttle("start", 1, 0)
    assert "did not grow (2 cpus read)" in run_report(tmp_path, both + throttle("end", 0, 0) + throttle("end", 1, 0))
    grown = run_report(tmp_path, both + throttle("end", 0, 0) + throttle("end", 1, 3))
    assert "grew on ['cpu1']" in grown


def test_v2_unknown_counter_is_not_checked(tmp_path):
    ok = throttle("start", 0, 0) + throttle("end", 0, 0)
    for snap in ("start", "end"):
        bad = throttle(snap, 1, "unknown") + throttle("end" if snap == "start" else "start", 1, 0)
        out = run_report(tmp_path, ok + bad)
        assert "V2 throttle counters: not checked" in out and "cpu1" in out
        assert "did not grow" not in out
