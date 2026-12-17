"""`python -m humemdb` runs each statement as its own transaction, so VACUUM works."""

import subprocess
import sys


def run(*args):
    return subprocess.run([sys.executable, "-m", "humemdb", *args], capture_output=True, text=True)


def test_vacuum_runs_from_the_command_line(tmp_path):
    db = str(tmp_path / "m.db")
    assert run(db, "CREATE TABLE t(a)").returncode == 0
    done = run(db, "VACUUM")
    assert done.returncode == 0, done.stderr
