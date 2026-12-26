"""``humemdb serve``: the command starts the server, and the signals reach it through Python."""

import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request

import pytest

import humemdb

TOKEN = "test-token"


def command(*args):
    return [sys.executable, "-m", "humemdb", *args]


def start(db):
    server = subprocess.Popen(
        command("serve", str(db), "--listen", "127.0.0.1:0"),
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "HUMEMDB_TOKEN": TOKEN},
    )
    line = server.stderr.readline()
    assert " on http://" in line, line
    return server, line.strip().split(" on ")[1]


def post(url, query):
    request = urllib.request.Request(
        url + "/v1/sql",
        data=json.dumps({"query": query}).encode(),
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    # the server is on this machine: no proxy of the environment
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=120) as response:
        return json.load(response)


def slow(n):
    return (
        "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c "
        f"WHERE x < {n}) SELECT count(*) FROM c"
    )


def rows(db):
    with humemdb.connect(db) as conn:
        return conn.execute("SELECT count(*) FROM t").fetchone()[0]


@pytest.mark.skipif(sys.platform == "win32", reason="sends Unix signals")
@pytest.mark.parametrize("name", ["SIGINT", "SIGTERM"])
def test_a_signal_finishes_the_running_write(tmp_path, name):
    db = tmp_path / "m.db"
    server, url = start(db)
    try:
        post(url, "CREATE TABLE t(a)")
        answer = []
        write = threading.Thread(target=lambda: answer.append(post(url, slow(5_000_000))))
        write.start()
        time.sleep(0.3)
        server.send_signal(getattr(signal, name))
        write.join()
        assert server.wait(60) == 0, server.stderr.read()
        assert answer[0]["changes"] == 1
        assert "Traceback" not in server.stderr.read()
    finally:
        server.kill()
    assert not (tmp_path / "m.db-wal").exists()
    assert rows(db) == 1


@pytest.mark.skipif(sys.platform == "win32", reason="sends Unix signals")
def test_a_second_signal_rolls_the_running_write_back(tmp_path):
    db = tmp_path / "m.db"
    server, url = start(db)
    try:
        post(url, "CREATE TABLE t(a)")

        def write():
            try:
                post(url, slow(2_000_000_000))
            except OSError:
                pass

        thread = threading.Thread(target=write)
        thread.start()
        time.sleep(0.3)
        server.send_signal(signal.SIGINT)
        time.sleep(0.3)
        server.send_signal(signal.SIGINT)
        assert server.wait(60) == 1
        thread.join()
    finally:
        server.kill()
    assert rows(db) == 0


@pytest.mark.parametrize(
    "args",
    [
        ["serve", "SELECT 1"],
        ["--cypher", "serve", "RETURN 1"],
        ["--durability", "strict", "serve", "SELECT 1"],
    ],
)
def test_a_command_for_a_file_named_serve_starts_no_server(tmp_path, args):
    done = subprocess.run(command(*args), cwd=tmp_path, capture_output=True, text=True, timeout=60)
    assert done.returncode == 2
    assert "./serve" in done.stderr
    assert not list(tmp_path.iterdir())


def test_a_file_named_serve_is_written_with_a_folder(tmp_path):
    done = subprocess.run(
        command("./serve", "SELECT 1 AS a"), cwd=tmp_path, capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout == '{"a": 1}\n'


def test_the_package_offers_no_server_inside_a_program():
    assert not any("serve" in name for name in humemdb.__all__)
