import os
import signal
import subprocess
import sys
import threading
import time

import pytest

import humemdb


def test_module_follows_pep_249():
    assert humemdb.apilevel == "2.0"
    assert humemdb.threadsafety == 2
    assert humemdb.paramstyle == "qmark"
    assert humemdb.sqlite_version.startswith("3.")
    for name in ["Warning", "Error"]:
        assert issubclass(getattr(humemdb, name), Exception)
    assert issubclass(humemdb.InterfaceError, humemdb.Error)
    assert issubclass(humemdb.DatabaseError, humemdb.Error)
    for name in [
        "DataError",
        "OperationalError",
        "IntegrityError",
        "InternalError",
        "ProgrammingError",
        "NotSupportedError",
    ]:
        assert issubclass(getattr(humemdb, name), humemdb.DatabaseError)


def test_connections_to_one_file_share_one_database(path):
    a = humemdb.connect(path)
    b = humemdb.connect(str(path))
    a.execute("CREATE TABLE t(x INTEGER)")
    a.execute("INSERT INTO t VALUES (1)")
    assert b.execute("SELECT count(*) FROM t").fetchone() == (1,)
    # one writer: inside a block on a, a write through b on the same thread would wait for
    # itself, so it fails and names the fix
    with a.transaction():
        with pytest.raises(humemdb.ProgrammingError, match="holds the writer"):
            b.execute("INSERT INTO t VALUES (2)")
    a.close()
    b.close()


def test_options_must_match_the_open_database(path):
    a = humemdb.connect(path, readers=2)
    assert humemdb.connect(path).execute("SELECT 1").fetchone() == (1,)
    with pytest.raises(humemdb.ProgrammingError, match="other options"):
        humemdb.connect(path, readers=1)
    a.close()
    # every handle is closed (the one above was dropped), so the file opens again
    humemdb.connect(path, readers=1).close()


def test_a_file_uri_is_refused_and_its_path_opens_one_database(path):
    with pytest.raises(humemdb.OperationalError, match="plain path"):
        humemdb.connect(f"file:{path}", cache_entries=7)
    # nothing was made at the path the URI names
    assert not path.exists()
    first = humemdb.connect(path, cache_entries=7)
    try:
        # the name is refused before the open database of the file is looked up
        with pytest.raises(humemdb.OperationalError, match="plain path"):
            humemdb.connect(f"file:{path}")
    finally:
        first.close()


def test_a_symlink_to_a_file_not_created_yet_shares_one_database(tmp_path):
    real = tmp_path / "real.db"
    link = tmp_path / "link.db"
    (tmp_path / "dir").mkdir()
    dirlink = tmp_path / "dirlink"
    try:
        link.symlink_to(real)
        dirlink.symlink_to(tmp_path / "dir", target_is_directory=True)
    except OSError:
        pytest.skip("no symlinks here")
    first = humemdb.connect(link, cache_entries=7)
    try:
        assert real.exists()
        # one shared database refuses other options; a second database would take them
        for name in [link, real, tmp_path / "dir" / ".." / "link.db"]:
            with pytest.raises(humemdb.ProgrammingError, match="other options"):
                humemdb.connect(name, cache_entries=8).close()
    finally:
        first.close()
    # a symlinked directory, before and after the file is made
    first = humemdb.connect(dirlink / "a.db", cache_entries=7)
    try:
        with pytest.raises(humemdb.ProgrammingError, match="other options"):
            humemdb.connect(tmp_path / "dir" / "a.db", cache_entries=8).close()
    finally:
        first.close()


@pytest.mark.skipif(os.name != "posix", reason="device and inode are read on Unix only")
def test_two_hard_links_to_one_file_share_one_database(tmp_path):
    real = tmp_path / "real.db"
    humemdb.connect(real).close()
    hard = tmp_path / "hard.db"
    os.link(real, hard)
    first = humemdb.connect(real, cache_entries=7)
    try:
        with pytest.raises(humemdb.ProgrammingError, match="other options"):
            humemdb.connect(hard, cache_entries=8).close()
        second = humemdb.connect(hard)
        second.execute("CREATE TABLE t(x)")
        # one database, one WAL: the write is there through either name at once
        assert first.execute("SELECT count(*) FROM t").fetchone() == (0,)
        second.close()
    finally:
        first.close()


def test_memory_databases_are_separate():
    a = humemdb.connect(":memory:")
    b = humemdb.connect(":memory:")
    a.execute("CREATE TABLE t(x)")
    with pytest.raises(humemdb.OperationalError, match="no such table"):
        b.execute("SELECT * FROM t")


def test_a_closed_connection_refuses(mem):
    cur = mem.cursor()
    mem.close()
    mem.close()  # closing twice is fine
    with pytest.raises(humemdb.ProgrammingError, match="closed"):
        mem.execute("SELECT 1")
    with pytest.raises(humemdb.ProgrammingError, match="closed"):
        cur.execute("SELECT 1")
    with pytest.raises(humemdb.ProgrammingError, match="closed"):
        mem.commit()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no os.fork")
def test_a_connection_refuses_use_after_fork(path):
    conn = humemdb.connect(path)
    conn.execute("CREATE TABLE t(x)")
    pid = os.fork()
    if pid == 0:
        code = 1
        try:
            conn.execute("SELECT * FROM t")
        except humemdb.InterfaceError:
            # a new connection in the child works
            child = humemdb.connect(path)
            code = 0 if child.execute("SELECT count(*) FROM t").fetchone() == (0,) else 2
            child.close()
        finally:
            os._exit(code)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    # the parent's connection still works
    conn.execute("INSERT INTO t VALUES (1)")
    assert conn.execute("SELECT count(*) FROM t").fetchone() == (1,)


# Holds an exclusive lock on a file from another process until its stdin closes.
HOLD_EXCLUSIVE = """
import sqlite3, sys
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("CREATE TABLE t(x)")
c.execute("BEGIN EXCLUSIVE")
print("locked", flush=True)
sys.stdin.read()
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no os.fork")
@pytest.mark.filterwarnings("ignore:.*fork:DeprecationWarning")
def test_a_fork_while_a_thread_connects_leaves_the_child_able_to_connect(tmp_path):
    busy = tmp_path / "busy.db"
    holder = subprocess.Popen(
        [sys.executable, "-c", HOLD_EXCLUSIVE, str(busy)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline() == "locked\n"
        outcome = []

        def waits_inside_connect():
            # the open waits for the lock of the other process, holding the registry of the files
            try:
                humemdb.connect(busy).close()
                outcome.append(None)
            except humemdb.Error as e:
                outcome.append(e)

        thread = threading.Thread(target=waits_inside_connect)
        thread.start()
        time.sleep(0.5)
        assert thread.is_alive(), f"connect() did not wait: {outcome}"
        pid = os.fork()
        if pid == 0:
            code = 1
            try:
                child = humemdb.connect(tmp_path / "child.db")
                child.execute("CREATE TABLE t(x)")
                child.close()
                code = 0
            finally:
                os._exit(code)
        deadline = time.monotonic() + 20
        done, status = os.waitpid(pid, os.WNOHANG)
        while done == 0 and time.monotonic() < deadline:
            time.sleep(0.05)
            done, status = os.waitpid(pid, os.WNOHANG)
        if done == 0:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
        assert done == pid, "connect() in the child did not return in 20 s"
        assert os.waitstatus_to_exitcode(status) == 0
        thread.join(30)
        assert not thread.is_alive()
    finally:
        holder.communicate(timeout=30)
    # the parent's registry still works
    humemdb.connect(tmp_path / "after.db").close()


def test_a_new_file_keeps_a_checksum_on_each_page_and_a_flipped_byte_is_an_error(tmp_path):
    path = tmp_path / "c.db"
    conn = humemdb.connect(str(path))
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT)")
    with conn.transaction():
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(i, "x" * 50) for i in range(500)])
    assert conn.checksums is True
    assert humemdb.connect(":memory:").checksums is False
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    conn.close()
    data = bytearray(path.read_bytes())
    assert data[20] == 8, "8 bytes of each page are reserved for the checksum"
    data[4096 * 3 + 200] ^= 0x01
    path.write_bytes(bytes(data))
    broken = humemdb.connect(str(path))
    with pytest.raises(humemdb.DatabaseError, match="Restore a backup"):
        broken.execute("PRAGMA integrity_check").fetchall()
        broken.execute("SELECT count(*), sum(length(s)) FROM t").fetchall()


def test_a_file_keeps_a_page_map_and_without_it_is_refused_until_it_is_built(tmp_path):
    path = tmp_path / "m.db"
    conn = humemdb.connect(str(path))
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT)")
    with conn.transaction():
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(i, "x" * 50) for i in range(500)])
    conn.close()
    pages = path.stat().st_size // 4096
    # 8 bytes for each page, in the file beside it that ends in -pages
    map_path = tmp_path / "m.db-pages"
    assert map_path.stat().st_size == pages * 8
    map_path.unlink()
    with pytest.raises(humemdb.DatabaseError, match="no page map") as raised:
        humemdb.connect(str(path))
    assert "humemdb.build_page_map" in str(raised.value)
    assert humemdb.build_page_map(path) == pages
    again = humemdb.connect(str(path))
    assert again.execute("SELECT count(*) FROM t").fetchone() == (500,)
    again.close()
    # a page put back from an older state is refused, whole and with a good checksum
    old = path.read_bytes()
    conn = humemdb.connect(str(path))
    with conn.transaction():
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(i, "y" * 50) for i in range(500, 1000)])
    conn.close()
    now = bytearray(path.read_bytes())
    page = next(p for p in range(1, pages) if old[p * 4096 : (p + 1) * 4096] != now[p * 4096 : (p + 1) * 4096])
    now[page * 4096 : (page + 1) * 4096] = old[page * 4096 : (page + 1) * 4096]
    path.write_bytes(bytes(now))
    with pytest.raises(humemdb.DatabaseError, match="not the one that the last write left"):
        humemdb.connect(str(path)).execute("PRAGMA integrity_check").fetchall()


def test_a_file_written_by_pythons_sqlite3_is_refused_with_the_recipe_and_the_recipe_repairs_it(tmp_path):
    path = str(tmp_path / "shared.db")
    conn = humemdb.connect(path)
    conn.execute("CREATE TABLE fact(id INTEGER PRIMARY KEY, text TEXT)")
    with conn.transaction():
        conn.executemany("INSERT INTO fact VALUES (?, ?)", [(i, "x" * 60) for i in range(400)])
    conn.close()
    # Python's own sqlite3, in another process (two SQLite libraries must not share one)
    code = (
        "import sqlite3; c = sqlite3.connect(%r); "
        "c.execute(\"UPDATE fact SET text = 'written by sqlite3'\"); c.commit(); c.close()" % path
    )
    subprocess.run([sys.executable, "-c", code], check=True)
    # HumemDB refuses the file, in one line that holds the fix and the exact statements
    conn = humemdb.connect(path)
    with pytest.raises(humemdb.DatabaseError) as raised:
        conn.execute("SELECT count(*) FROM fact WHERE text LIKE 'written%'").fetchall()
        conn.execute("PRAGMA integrity_check").fetchall()
    message = str(raised.value)
    assert "\n" not in message
    assert "Restore a backup" in message
    assert "PRAGMA checksum_verification = OFF; VACUUM; PRAGMA checksum_verification = ON;" in message
    # the recipe, one statement at a time
    conn.execute("PRAGMA checksum_verification = OFF").fetchall()
    conn.execute("VACUUM")
    conn.execute("PRAGMA checksum_verification = ON").fetchall()
    assert conn.execute("SELECT count(*) FROM fact WHERE text = 'written by sqlite3'").fetchone() == (400,)
    assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    conn.close()
    again = humemdb.connect(path)
    assert again.execute("SELECT count(*) FROM fact").fetchone() == (400,)
    assert again.checksums is True


def test_the_version_is_the_one_of_pyproject_and_a_name_the_release_job_takes():
    import pathlib
    import re
    import tomllib

    pyproject = pathlib.Path(__file__).resolve().parent.parent / "pyproject.toml"
    version = tomllib.loads(pyproject.read_text())["project"]["version"]
    assert humemdb.__version__ == version
    # a tag is the version, bare: scripts/check-release-tag.sh holds the same rule
    assert re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(\.dev[0-9]+|\.post[1-9][0-9]*)?", version)



def test_a_file_is_strict_unless_it_is_asked_to_be_relaxed(path):
    # SQLite's numbers: 2 is FULL, 1 is NORMAL
    strict = humemdb.connect(path)
    assert strict.execute("PRAGMA synchronous").fetchone() == (2,)
    with pytest.raises(humemdb.ProgrammingError, match="other options"):
        humemdb.connect(path, durability="relaxed")
    strict.close()
    relaxed = humemdb.connect(path, durability="relaxed")
    assert relaxed.execute("PRAGMA synchronous").fetchone() == (1,)
    relaxed.close()
    with pytest.raises(humemdb.ProgrammingError, match='"strict"'):
        humemdb.connect(path, durability="fast")


def test_the_command_line_runs_sql_and_cypher_and_prints_json_lines(path):
    import json
    import subprocess
    import sys

    def run(*args, stdin=None):
        return subprocess.run(
            [sys.executable, "-m", "humemdb", str(path), *args],
            input=stdin,
            capture_output=True,
            text=True,
        )

    assert run("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)").stdout.strip() == '{"changed": 0}'
    assert run("INSERT INTO note VALUES (?, ?)", "-p", "1", "-p", "hello").stdout.strip() == '{"changed": 1}'
    out = run("SELECT id, body FROM note WHERE id = ?", "-p", "1")
    assert [json.loads(line) for line in out.stdout.splitlines()] == [{"id": 1, "body": "hello"}]
    out = run("--cypher", "MATCH (n:note {id: $id}) RETURN n.body AS body", "-p", "id=1")
    assert [json.loads(line) for line in out.stdout.splitlines()] == [{"body": "hello"}]
    out = run("-", stdin="SELECT count(*) AS n FROM note")
    assert json.loads(out.stdout) == {"n": 1}
    # an error names the fix, goes to standard error, and ends with status 1
    out = run("SELECT * FROM nothing")
    assert out.returncode == 1 and out.stdout == "" and out.stderr.startswith("humemdb: ")
