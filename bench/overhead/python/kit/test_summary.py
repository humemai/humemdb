"""Speed kit generation and synthetic audit rows for the paired release report (#1167)."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).with_name("summary.py")
A, B = "a" * 40, "b" * 40


def test_server_pairs(tmp_path):
    run = tmp_path / "audit-r1"
    run.mkdir()
    (run / "env.txt").write_text(f"commits A {A} B {B}\nhost test\nfinished now rc 0 done\n")
    for pos, arm in enumerate("ABBA", 1):
        folder = run / f"server-{pos}-{arm}"
        folder.mkdir()
        call = [10_000, 12_000 if arm == "A" else 14_000]
        data = {
            op: {"wire": [1, 2, 3], "groups": [[0, [call] * (16 if op == "independent16" else 1)]] * 1000}
            for op in ("point", "independent16", "atomic16", "range16", "write16")
        }
        with (folder / "results.jsonl").open("w") as f:
            for mode in ("embedded", "http"):
                for n in (1, 4):
                    row = {
                        "mode": mode,
                        "clients": n,
                        "smoke": False,
                        "client": {"cpu_s": 1, "peak_rss_kib": 2},
                        "server": None,
                        "disk_bytes": 10,
                        "results": [data] * n,
                    }
                    print(json.dumps(row), file=f)
    result = subprocess.run([sys.executable, SCRIPT, run], capture_output=True, text=True, check=True)
    assert "| http | 4 | point | call p99 µs | 4 [4, 4] | 2 [2, 2] | 2.000" in result.stdout
    assert "| http | 4 | atomic16 | delay p50 µs | 10 [10, 10]" in result.stdout
    assert "| embedded | 1 | point | received bytes | 3 [3, 3]" in result.stdout
    folder.rename(run / "missing")
    result = subprocess.run([sys.executable, SCRIPT, run], capture_output=True, text=True)
    assert result.returncode != 0
    assert "Incomplete server passes" in result.stderr


def make_kit(target, *args):
    return subprocess.run(["bash", SCRIPT.with_name("make_kit.sh"), *args, target], capture_output=True, text=True)


@pytest.mark.parametrize("paired", [False, True])
def test_kit_operations(tmp_path, paired):
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=SCRIPT.parent, text=True).strip()
    commits = [commit, commit] if paired else [commit]
    for selection in (
        [],
        ["--only", "writes,vec"],
        ["--only", "http"],
        ["--only", "mcp"],
        ["--only", "dates"],
        ["--only", "point"],
        ["--only", "http,mcp"],
        ["--only", "server"],
    ):
        target = tmp_path / (selection[-1] if selection else "all")
        result = make_kit(target, *selection, *commits)
        assert result.returncode == 0, result.stderr
        subprocess.run(["sha256sum", "-c", "SHA256SUMS"], cwd=target, check=True)
        config = (target / "config.env").read_text().splitlines()
        assert f"K_COMMIT_A={commit if paired else ''}" in config
        assert f"K_COMMIT_B={commit}" in config
        if selection:
            assert f"K_ONLY={selection[-1]}" in config
            assert (target / "server.py").is_file() == (selection[-1] == "server")
        else:
            ops = (target / "audit.py").read_text().split("OPS = {", 1)[1].split("}", 1)[0]
            names = [line.split('"')[1] for line in ops.splitlines() if ": op_" in line]
            assert "http" in names
            names.remove("http")
            names.remove("mcp")
            names.remove("dates")
            names.remove("point")
            assert f"K_ONLY={','.join(names)}" in config


@pytest.mark.parametrize(
    "names", ["", ",vec", "vec,", "vec,,writes", "vec,vec", "vec,writes,vec", "v", "unknown", "writes, vec"]
)
def test_invalid_kit_operations(tmp_path, names):
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=SCRIPT.parent, text=True).strip()
    target = tmp_path / "kit"
    result = make_kit(target, "--only", names, commit)
    assert result.returncode == 2
    assert not target.exists()


def report(*runs):
    return subprocess.run([sys.executable, "-I", SCRIPT, *runs], capture_output=True, text=True)


def row(hdb, base, tail=None, **extra):
    return json.dumps(
        {
            "op": "lookup",
            "size": 1000,
            "group": "reads",
            "hdb": {"median": hdb * 1e-6, "p95": (tail or hdb * 2) * 1e-6},
            "base": {"median": base * 1e-6, "p95": base * 2e-6},
            **extra,
        }
    )


def paired(run, before, after):
    run.mkdir()
    (run / "env.txt").write_text(f"commits A {A} B {B}\nfinished now rc 0 pkg_temp_milli_c 50000\n")
    for pos, arm in enumerate("ABBA", 1):
        folder = run / f"reads-{pos}-{arm}"
        folder.mkdir()
        (folder / "results.jsonl").write_text(before if arm == "A" else after)
    return run


def test_both_slow_down(tmp_path):
    runs = [paired(tmp_path / str(i), row(10, 5), row(20, 10)) for i in range(3)]
    result = report(*runs)
    assert result.returncode == 0, result.stderr
    assert A in result.stdout and B in result.stdout
    assert "| 2.00 | 1.000 | unreadable |" in result.stdout
    assert "| median | 10.0 µs | 20.0 µs | 2.000 | 2.000 | 2.000 | 0.00% | higher |" in result.stdout
    assert "| p95 | 20.0 µs | 40.0 µs | 2.000 | 2.000 | 2.000 | 0.00% | higher |" in result.stdout


@pytest.mark.parametrize("group", ["http", "mcp"])
def test_remote_sqlite_is_context_only(tmp_path, group):
    runs = [paired(tmp_path / str(i), row(10, 1, group=group), row(20, 1, group=group)) for i in range(2)]
    out = report(*runs).stdout
    assert "0 above 3 times" in out
    assert "| 20.00 | context only | 10.00 | 2.000 | context only |" in out
    assert out.count("| higher |") == 2


def test_only_sqlite_changes(tmp_path):
    runs = [paired(tmp_path / str(i), row(10, 5), row(10, 10)) for i in range(2)]
    out = report(*runs).stdout
    assert "| 2.00 | 0.500 | lower |" in out
    assert out.count("| 1.000 | 1.000 | 1.000 | 0.00% | unreadable |") == 2


def test_p95_and_median_are_independent_even_with_bundled_sqlite(tmp_path):
    runs = [
        paired(tmp_path / str(i), row(10, 5, 20, plain="bundled"), row(5, 5, 30, plain="bundled")) for i in range(2)
    ]
    out = report(*runs).stdout
    assert "| own plain side |" in out
    assert "| median | 10.0 µs | 5.0 µs | 0.500 | 0.500 | 0.500 | 0.00% | lower |" in out
    assert "| p95 | 20.0 µs | 30.0 µs | 1.500 | 1.500 | 1.500 | 0.00% | higher |" in out


@pytest.mark.parametrize("after", [[8, 15, 15], [11, 12, 19], [15]])
def test_disagreement_wide_spread_or_only_one_run(tmp_path, after):
    runs = [paired(tmp_path / str(i), row(10, 5), row(b, 5)) for i, b in enumerate(after)]
    out = report(*runs).stdout
    assert out.count("| 0.00% | unreadable |") == 2


def test_pair_inside_each_run_before_taking_median(tmp_path):
    runs = [paired(tmp_path / str(i), row(a, 5), row(b, 5)) for i, (a, b) in enumerate([(10, 40), (20, 60), (30, 99)])]
    assert "| median | 20.0 µs | 60.0 µs | 3.300 | 3.000 | 4.000 | 0.00% | higher |" in report(*runs).stdout


def test_half_spread_uses_each_wheels_own_times(tmp_path):
    runs = [paired(tmp_path / str(i), row(10, 5), row(10, 5)) for i in range(2)]
    for run in runs:
        (run / "reads-3-B" / "results.jsonl").write_text(row(14, 7))
    assert "| median | 10.0 µs | 12.0 µs | 1.200 | 1.200 | 1.200 | 33.33% | unreadable |" in report(*runs).stdout


@pytest.mark.parametrize("missing", ["reads-4-A", "reads-2-B", "reads-3-B", "reads-1-A", "all"])
def test_missing_pass_or_action_is_reported(tmp_path, missing):
    first = paired(tmp_path / "r1", row(10, 5), row(20, 10))
    second = paired(tmp_path / "r2", row(10, 5), row(20, 10))
    for p in second.glob("*/results.jsonl"):
        if missing in (p.parent.name, "all"):
            p.write_text("")
    out = report(first, second).stdout
    assert "0 actions" in out
    assert f"lookup/1000 in {second}" in out
    assert "| lookup |" not in out


def test_duplicate_half_cannot_replace_missing_partner(tmp_path):
    run = paired(tmp_path / "r1", row(10, 5), row(20, 10))
    (run / "reads-4-A" / "results.jsonl").write_text("")
    (run / "reads-1-A" / "results.jsonl").write_text(row(10, 5) + "\n" + row(10, 5))
    assert "lookup/1000" in report(run).stdout


def test_refuse_invalid_or_mismatched_runs(tmp_path):
    first = paired(tmp_path / "r1", row(10, 5), row(20, 10))
    second = paired(tmp_path / "r2", row(10, 5), row(20, 10))
    (second / "env.txt").write_text(f"commits A {B} B {A}\nfinished now rc 0 pkg_temp_milli_c 50000\n")
    assert "Inconsistent commit IDs" in report(first, second).stderr
    (first / "INVALID.txt").touch()
    assert "Invalid run" in report(first).stderr


def test_missing_metadata_and_repeated_directory(tmp_path):
    run = paired(tmp_path / "r1", row(10, 5), row(20, 10))
    assert "Repeated run directory" in report(run, run).stderr
    (run / "env.txt").unlink()
    out = report(run).stdout
    assert "Commit IDs and run status unavailable" in out
    assert "| 0.00% | unreadable |" in out


def test_single_wheel_kit_smoke(tmp_path):
    (tmp_path / "env.txt").write_text(f"label smoke\ncommits A  B {B}\nfinished now\n")
    folder = tmp_path / "reads-1-B"
    folder.mkdir()
    (folder / "results.jsonl").write_text(row(20, 5))
    result = report(tmp_path)
    assert result.returncode == 0, result.stderr
    assert "Setup check only" in result.stdout
    assert "| 4.00 | **yes** |" in result.stdout
    assert "B/A" not in result.stdout


def test_single_wheel_smoke(tmp_path):
    (tmp_path / "results.jsonl").write_text(row(20, 5))
    result = report(tmp_path)
    assert result.returncode == 0, result.stderr
    assert "| 4.00 | **yes** |" in result.stdout
    assert "B/A" not in result.stdout


def test_empty_input_is_not_a_passing_check(tmp_path):
    (tmp_path / "results.jsonl").touch()
    result = report(tmp_path)
    assert result.returncode != 0 and "No complete actions" in result.stderr


@pytest.mark.parametrize("line", ["host other", "dry 1", "label smoke"])
def test_different_host_or_mode(tmp_path, line):
    first, second = [paired(tmp_path / str(i), row(10, 5), row(20, 10)) for i in range(2)]
    with (second / "env.txt").open("a") as f:
        print(line, file=f)
    assert "Inconsistent" in report(first, second).stderr


def test_setup_runs_cannot_vote_on_a_slowdown(tmp_path):
    runs = [paired(tmp_path / str(i), row(10, 5), row(20, 10)) for i in range(2)]
    for run in runs:
        with (run / "env.txt").open("a") as f:
            print("dry 1", file=f)
    result = report(*runs)
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("| setup only |") == 3
    assert "| higher |" not in result.stdout
