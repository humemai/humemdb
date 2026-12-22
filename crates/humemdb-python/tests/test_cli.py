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


def test_a_sql_parameter_with_an_equals_sign_is_stored_whole(tmp_path):
    db = str(tmp_path / "m.db")
    assert run(db, "CREATE TABLE t(a)").returncode == 0
    assert run(db, "INSERT INTO t VALUES (?)", "-p", "a=b").returncode == 0
    out = run(db, "SELECT a FROM t")
    assert out.stdout.strip() == '{"a": "a=b"}'


def test_nan_is_refused_with_a_message_and_stores_nothing(tmp_path):
    db = str(tmp_path / "m.db")
    assert run(db, "CREATE TABLE t(a)").returncode == 0
    for text in ("NaN", "[NaN]"):
        done = run(db, "INSERT INTO t VALUES (?)", "-p", text)
        assert done.returncode != 0
        assert "cannot be stored" in done.stderr
    assert run(db, "SELECT count(*) AS n FROM t").stdout.strip() == '{"n": 0}'
    quoted = run(db, "INSERT INTO t VALUES (?)", "-p", '"NaN"')
    assert quoted.returncode == 0, quoted.stderr
    assert run(db, "SELECT a FROM t").stdout.strip() == '{"a": "NaN"}'


def test_text_that_starts_like_nan_is_text_and_a_cypher_message_keeps_the_name(tmp_path):
    db = str(tmp_path / "m.db")
    assert run(db, "CREATE TABLE t(a)").returncode == 0
    for text in ("NaNosecond", "Infinity Labs"):
        assert run(db, "INSERT INTO t VALUES (?)", "-p", text).returncode == 0
    assert run(db, "SELECT a FROM t ORDER BY rowid").stdout.splitlines() == [
        '{"a": "NaNosecond"}',
        '{"a": "Infinity Labs"}',
    ]
    done = run(db, "--cypher", "RETURN $x AS x", "-p", "x=NaN")
    assert done.returncode != 0 and "--param 'x=\"NaN\"'" in done.stderr
