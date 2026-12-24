"""A connection keeps the file it was opened with (#816), and a few limits of what a call takes."""

import os
import signal
import subprocess
import sys
import textwrap
import threading
import time

import pytest

import humemdb
from test_duckdb_wheel import PYPROJECT, built_with_duckdb

HAS_FORK = hasattr(os, "fork")


def run_script(code, *args, timeout=120):
    """Run `code` in a new interpreter, with a time limit, and return the finished process."""
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code), *map(str, args)],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


# a relative path and the working folder


def test_a_connection_keeps_its_file_when_the_working_folder_changes(tmp_path, monkeypatch):
    first = tmp_path / "first"
    other = tmp_path / "other"
    first.mkdir()
    other.mkdir()
    monkeypatch.chdir(first)
    conn = humemdb.connect("x.db", durability="strict")
    conn.execute("CREATE TABLE n(id INTEGER PRIMARY KEY, a TEXT)")
    conn.execute("INSERT INTO n VALUES (1, 'real')")
    # a file of the same name, with other rows, in the folder that the program changes to
    other_db = humemdb.connect(other / "x.db")
    other_db.execute("CREATE TABLE n(id INTEGER PRIMARY KEY, a TEXT)")
    other_db.execute("INSERT INTO n VALUES (1, 'other')")
    other_db.close()
    monkeypatch.chdir(other)

    assert conn.execute("SELECT a FROM n").fetchall() == [("real",)]
    assert conn.cypher("MATCH (n:n) RETURN n.a AS a").data() == [{"a": "real"}]
    seen = []
    thread = threading.Thread(target=lambda: seen.append(conn.execute("SELECT a FROM n").fetchall()))
    thread.start()
    thread.join()
    assert seen == [[("real",)]]
    conn.execute("INSERT INTO n VALUES (2, 'written')")
    assert conn.enable_checksums() is None
    conn.execute("INSERT INTO n VALUES (3, 'after checksums')")
    assert conn.execute("SELECT count(*) FROM n").fetchone() == (3,)
    # no second database was made under the new folder, and the other file is untouched
    assert sorted(os.listdir(other)) == ["x.db"] or sorted(os.listdir(other)) == ["x.db", "x.db-shm", "x.db-wal"]
    conn.close()
    check = humemdb.connect(other / "x.db")
    assert check.execute("SELECT a FROM n").fetchall() == [("other",)]
    check.close()
    check = humemdb.connect(first / "x.db")
    assert check.execute("SELECT count(*) FROM n").fetchone() == (3,)
    check.close()


# a file that was deleted or replaced while a connection is open


def remove_or_skip(path):
    try:
        os.remove(path)
    except PermissionError:
        pytest.skip("this system does not delete a file that is open")


def test_connect_after_the_file_was_deleted_refuses_and_names_the_fix(tmp_path):
    path = tmp_path / "x.db"
    a = humemdb.connect(path, durability="strict")
    a.execute("CREATE TABLE t(i)")
    a.execute("INSERT INTO t VALUES (1)")
    remove_or_skip(path)
    for suffix in ("-wal", "-shm"):
        if os.path.exists(str(path) + suffix):
            os.remove(str(path) + suffix)
    with pytest.raises(
        humemdb.OperationalError, match="replaced or deleted while a connection to it is open: close every connection"
    ):
        humemdb.connect(path, durability="strict")
    # nothing was created at the path
    assert not path.exists()
    a.close()
    # with every connection closed, the path is a new, empty database
    fresh = humemdb.connect(path)
    assert fresh.execute("SELECT count(*) FROM sqlite_master WHERE name = 't'").fetchone() == (0,)
    fresh.close()


def test_connect_after_the_file_was_replaced_refuses_and_a_restore_after_close_works(tmp_path):
    path = tmp_path / "y.db"
    backup = tmp_path / "bak.db"
    a = humemdb.connect(path)
    a.execute("CREATE TABLE t(a)")
    a.execute("INSERT INTO t VALUES ('old')")
    a.execute(f"VACUUM INTO '{backup.as_posix()}'")
    a.execute("INSERT INTO t VALUES ('new')")
    try:
        os.replace(backup, path)
    except PermissionError:
        a.close()
        pytest.skip("this system does not replace a file that is open")
    for suffix in ("-wal", "-shm"):
        if os.path.exists(str(path) + suffix):
            os.remove(str(path) + suffix)
    with pytest.raises(humemdb.OperationalError, match="replaced or deleted"):
        humemdb.connect(path)
    a.close()
    b = humemdb.connect(path)
    assert b.execute("SELECT a FROM t").fetchall() == [("old",)]
    b.close()


def test_a_second_connection_opens_the_same_file_while_it_is_there(tmp_path):
    path = tmp_path / "same.db"
    a = humemdb.connect(path)
    a.execute("CREATE TABLE t(a)")
    b = humemdb.connect(path)
    b.execute("INSERT INTO t VALUES (1)")
    assert a.execute("SELECT count(*) FROM t").fetchone() == (1,)
    a.close()
    b.close()


# a process that is forked while a file is open


@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
@pytest.mark.filterwarnings("ignore:.*fork:DeprecationWarning")
def test_a_forked_child_refuses_the_file_that_was_open_and_opens_others(tmp_path):
    path = tmp_path / "parent.db"
    parent = humemdb.connect(path, durability="strict")
    parent.execute("CREATE TABLE t(x)")
    parent.execute("INSERT INTO t VALUES (1)")
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(r)
        report = []
        try:
            try:
                humemdb.connect(path, durability="strict")
                report.append("connected")
            except humemdb.InterfaceError as e:
                report.append("refused" if "spawn" in str(e) and "close" in str(e) else "bad text")
            try:
                parent.execute("SELECT 1")
                report.append("used")
            except humemdb.InterfaceError:
                report.append("refused")
            other = humemdb.connect(tmp_path / "child.db")
            other.execute("CREATE TABLE z(a)")
            other.close()
            mem = humemdb.connect(":memory:")
            mem.execute("CREATE TABLE z(a)")
            mem.close()
            report.append("others work")
        except BaseException as e:  # noqa: BLE001
            report.append(repr(e))
        finally:
            os.write(w, ",".join(report).encode())
            os._exit(0)
    os.close(w)
    deadline = time.monotonic() + 60
    done = 0
    while done == 0 and time.monotonic() < deadline:
        done, _ = os.waitpid(pid, os.WNOHANG)
        time.sleep(0.02)
    if done == 0:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    got = os.read(r, 4096).decode()
    os.close(r)
    assert done == pid, "the child did not finish in 60 s"
    assert got == "refused,refused,others work"
    # the parent still works, and its rows are all there
    parent.execute("INSERT INTO t VALUES (2)")
    assert parent.execute("SELECT count(*) FROM t").fetchone() == (2,)
    parent.close()


@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
@pytest.mark.filterwarnings("ignore:.*fork:DeprecationWarning")
def test_a_child_of_a_closed_file_may_open_it(tmp_path):
    path = tmp_path / "closed.db"
    humemdb.connect(path).close()
    pid = os.fork()
    if pid == 0:
        code = 1
        try:
            c = humemdb.connect(path)
            c.execute("CREATE TABLE t(x)")
            c.close()
            code = 0
        finally:
            os._exit(code)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0


FORK_WHILE_THREADS = """
import os, signal, sys, threading, time, warnings
import humemdb
warnings.simplefilter("ignore")
folder = sys.argv[1]
mode = sys.argv[2]
humemdb.connect(os.path.join(folder, "p.db")).execute("CREATE TABLE t(a)")
stop = False

def loop(i):
    d = humemdb.connect(os.path.join(folder, f"q{i}.db"))
    d.execute("CREATE TABLE IF NOT EXISTS t(a)")
    while not stop:
        if mode == "insert":
            d.execute("INSERT INTO t VALUES (1)")
        humemdb.connect(":memory:").execute("SELECT 1")

threads = [threading.Thread(target=loop, args=(i,), daemon=True) for i in range(4)]
for t in threads:
    t.start()
time.sleep(0.3)
hung = 0
for k in range(40):
    pid = os.fork()
    if pid == 0:
        try:
            x = humemdb.connect(os.path.join(folder, f"child{k}.db"))
            x.execute("CREATE TABLE z(a)")
            x.close()
            humemdb.connect(":memory:").execute("SELECT 1")
            os._exit(0)
        except BaseException:
            os._exit(1)
    t0 = time.monotonic()
    while True:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            if status != 0:
                hung += 1000
            break
        if time.monotonic() - t0 > 20:
            hung += 1
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            break
        time.sleep(0.005)
stop = True
print("hung", hung, flush=True)
os._exit(0)
"""


@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
@pytest.mark.parametrize("mode", ["insert", "memory"])
def test_a_child_forked_while_threads_connect_never_hangs(tmp_path, mode):
    done = run_script(FORK_WHILE_THREADS, tmp_path, mode, timeout=600)
    assert done.stdout.strip() == "hung 0", done.stderr


FORK_WHILE_STATEMENTS_END = """
import os, signal, threading, time, warnings
import humemdb
warnings.simplefilter("ignore")
conns = [humemdb.connect(":memory:") for _ in range(2)]
stop = False

def loop(c):
    while not stop:
        c.execute("SELECT 1")

for c in conns:
    threading.Thread(target=loop, args=(c,), daemon=True).start()
time.sleep(0.2)
hung = 0
for k in range(10000):
    pid = os.fork()
    if pid == 0:
        try:
            humemdb.connect(":memory:").execute("SELECT 1")
            os._exit(0)
        except BaseException:
            os._exit(1)
    t0 = time.monotonic()
    while True:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            if status != 0:
                hung += 1000
            break
        if time.monotonic() - t0 > 20:
            hung += 1
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            break
        time.sleep(0.001)
    if hung:
        break
stop = True
print("hung", hung, flush=True)
os._exit(0)
"""


# In a build with DuckDB inside, the end of a statement locked the process-wide list of the copy's threads (#839): many
# forks beside two threads that only end statements met it locked. It no longer does so while no copy thread is listed,
# so this does not notice fork handlers that leave the list alone. A build without DuckDB has no list, so this is
# skipped there; the published wheel runs it once it holds DuckDB.
@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
@pytest.mark.skipif(not built_with_duckdb(), reason="this build has no DuckDB")
def test_a_child_forked_while_statements_end_never_hangs():
    done = run_script(FORK_WHILE_STATEMENTS_END, timeout=600)
    assert done.stdout.strip() == "hung 0", done.stderr


FORK_HANDLERS_OF_ANOTHER_LIBRARY = """
import os, sys, warnings
warnings.simplefilter("ignore")
when, what, folder = sys.argv[1:]
state = {}
ran = []

def hook(name):
    def run():
        if name == when:
            state["do"]()
            # Python only prints what a fork handler raises: a call that raised must not count as run
            ran.append(name)
    return run

# registered before humemdb is imported: the order that made a handler wait for humemdb's own locks (#868)
os.register_at_fork(before=hook("before"), after_in_parent=hook("parent"), after_in_child=hook("child"))
import humemdb

kept = humemdb.connect(os.path.join(folder, "kept.db"))
kept.execute("CREATE TABLE t(a)")
memory = humemdb.connect(":memory:")

def inherited():
    # in the child this handler sees the child: a connection that was open at the fork refuses
    try:
        kept.close() if what == "close" else kept.execute("SELECT count(*) FROM t")
    except humemdb.InterfaceError:
        return
    raise AssertionError("the child used the parent's connection")

state["do"] = {
    "statement": inherited if when == "child" else lambda: kept.execute("SELECT count(*) FROM t").fetchone(),
    "write": inherited if when == "child" else lambda: kept.execute("INSERT INTO t VALUES (1)"),
    "connect": lambda: humemdb.connect(os.path.join(folder, "new.db")).close(),
    "memory": lambda: humemdb.connect(":memory:").execute("SELECT 1"),
    "close": inherited if when == "child" else lambda: (kept.close(), memory.close()),
}[what]
pid = os.fork()
if pid == 0:
    os._exit(0 if when != "child" or ran == ["child"] else 1)
_, status = os.waitpid(pid, 0)
print("ok" if status == 0 and (when == "child" or ran == [when]) else f"{status} {ran}", flush=True)
"""


@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
@pytest.mark.parametrize("what", ["statement", "write", "connect", "memory", "close"])
@pytest.mark.parametrize("when", ["before", "parent", "child"])
def test_an_earlier_fork_handler_may_use_humemdb(tmp_path, when, what):
    done = run_script(FORK_HANDLERS_OF_ANOTHER_LIBRARY, when, what, tmp_path, timeout=60)
    assert done.stdout.strip() == "ok", done.stderr


FORK_DURING_THE_FIRST_USE = """
import os, signal, sys, threading, time, warnings
warnings.simplefilter("ignore")
import humemdb

folder, delay = sys.argv[1], float(sys.argv[2])

def make(name):
    db = humemdb.connect(os.path.join(folder, name))
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER)")
    db.executemany("INSERT INTO t (g) VALUES (?)", [(n % 3,) for n in range(3000)])
    return db

def build(db):
    engine, reason = db._engine_on_copy("SELECT g, count(*) FROM t GROUP BY g")
    assert engine == "duckdb", reason

db = make("parent.db")
# the first use of DuckDB in this process
failed = []

def build_first():
    try:
        build(db)
    except BaseException as e:
        failed.append(repr(e))

first = threading.Thread(target=build_first)
first.start()
time.sleep(delay)
pid = os.fork()
if pid == 0:
    try:
        build(make("child.db"))
        os._exit(0)
    except BaseException as e:
        print(type(e).__name__, e, file=sys.stderr, flush=True)
        os._exit(1)
end = time.monotonic() + 30
done, status = os.waitpid(pid, os.WNOHANG)
while not done and time.monotonic() < end:
    time.sleep(0.01)
    done, status = os.waitpid(pid, os.WNOHANG)
if not done:
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
first.join()
print("ok" if done and not status and not failed else f"hung or failed: {done} {status} {failed}", flush=True)
"""


# DuckDB makes some of what it keeps for the process on first use, and a child forked at that moment waited for
# it for ever (#885). One fork in each of 30 processes, at moments spread over the first use. The moment that
# matters is short and depends on the machine, so without the fix this fails only now and then.
@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
@pytest.mark.skipif(not built_with_duckdb(), reason="this build has no DuckDB")
def test_a_child_forked_during_the_first_use_of_duckdb_may_use_it(tmp_path):
    for i in range(30):
        folder = tmp_path / str(i)
        folder.mkdir()
        done = run_script(FORK_DURING_THE_FIRST_USE, folder, i * 0.004, timeout=120)
        assert done.stdout.strip() == "ok", (i, done.stdout, done.stderr)


FORK_DURING_THE_FIRST_CONNECT = """
import os, signal, sys, threading, time, warnings
warnings.simplefilter("ignore")
import humemdb

folder, delay = sys.argv[1], float(sys.argv[2])
go = threading.Event()

def first():
    go.set()
    humemdb.connect(os.path.join(folder, "parent.db")).close()

thread = threading.Thread(target=first)
thread.start()
go.wait()
end = time.perf_counter() + delay
while time.perf_counter() < end:
    pass
pid = os.fork()
if pid == 0:
    signal.alarm(20)
    humemdb.connect(os.path.join(folder, "child.db")).close()
    os._exit(0)
_, status = os.waitpid(pid, 0)
thread.join()
print("status", status)
"""


# The one-time set up of the library runs when the module is loaded (#866). Before that, the first `connect()` ran it,
# and a child forked in those microseconds waited for it for ever: each process has one such chance, so many are tried.
@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
def test_a_child_forked_during_the_first_connect_may_connect(tmp_path):
    for i in range(200):
        folder = tmp_path / str(i)
        folder.mkdir()
        done = run_script(FORK_DURING_THE_FIRST_CONNECT, folder, (i % 50) * 1e-6)
        assert done.stdout.strip() == "status 0", (i, done.stdout, done.stderr)


FORK_WHILE_THE_COPY_BUILDS = """
import faulthandler, os, signal, sys, threading, time, warnings
# a child that dies on a signal writes the Python stack of each of its threads
faulthandler.enable()
# the one that a wait on the parent's dispatch semaphore ends with on macOS (#912), which `enable` leaves out
faulthandler.register(signal.SIGTRAP, all_threads=True, chain=True)
warnings.simplefilter("ignore")
# every read also runs on the copy and raises when DuckDB's answer differs from SQLite's
os.environ["HUMEMDB_SHADOW"] = "1"
import humemdb

folder = sys.argv[1]
Q = "SELECT g, count(*) FROM t GROUP BY g ORDER BY g"
want = [(0, 1000), (1, 1000), (2, 1000)]

def make(name):
    db = humemdb.connect(os.path.join(folder, name))
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER)")
    db.executemany("INSERT INTO t (g) VALUES (?)", [(n % 3,) for n in range(3000)])
    return db

def read(db):
    engine, reason = db._engine_on_copy(Q)
    assert engine == "duckdb", reason
    assert [tuple(r) for r in db.execute(Q).fetchall()] == want

db = make("parent.db")
read(db)
building, stop = threading.Event(), threading.Event()
failed = []

def rebuild():
    n = 0
    try:
        while not stop.is_set():
            # a schema change: the copy is built again
            db.execute(f"CREATE TABLE d{n} (x)")
            n += 1
            building.set()
            db._engine_on_copy(Q)
            building.clear()
    except BaseException as e:
        failed.append(repr(e))

builder = threading.Thread(target=rebuild)
builder.start()
bad = 0
for i in range(10):
    assert building.wait(30)
    pid = os.fork()
    if pid == 0:
        try:
            read(make(f"child{i}.db"))
            os._exit(0)
        except BaseException as e:
            print(type(e).__name__, e, file=sys.stderr, flush=True)
            os._exit(1)
    end = time.monotonic() + 60
    done, status = os.waitpid(pid, os.WNOHANG)
    while not done and time.monotonic() < end:
        time.sleep(0.01)
        done, status = os.waitpid(pid, os.WNOHANG)
    if not done:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    if not done or status:
        code = os.waitstatus_to_exitcode(status) if done else None
        how = "still ran after 60 s" if code is None else signal.Signals(-code).name if code < 0 else f"exit {code}"
        print(f"child {i}: {how}", file=sys.stderr, flush=True)
        bad += 1
        break
stop.set()
builder.join()
print("bad", bad, failed, flush=True)
"""


# DuckDB has locks of its own, which no fork handler takes. A child that uses DuckDB after a fork beside a
# running build has to get its own answer; a few forks, so this finds only what hangs or fails often.
@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
@pytest.mark.skipif(not built_with_duckdb(), reason="this build has no DuckDB")
def test_a_child_forked_while_the_copy_builds_may_use_duckdb(tmp_path):
    done = run_script(FORK_WHILE_THE_COPY_BUILDS, tmp_path, timeout=300)
    assert done.stdout.strip() == "bad 0 []", done.stderr


STILL_HELD_AT_A_FORK = """
import os, sys, threading, time, warnings
warnings.simplefilter("ignore")
import humemdb

path = sys.argv[1]
db = humemdb.connect(path)
db.execute("CREATE TABLE t(a)")
slow = "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 20000000) SELECT count(*) FROM r"
rows = []
worker = threading.Thread(target=lambda: rows.append(db.execute(slow).fetchone()[0]))
worker.start()
time.sleep(0.3)
db.close()
assert worker.is_alive(), "the statement ended before the fork"
pid = os.fork()
if pid == 0:
    try:
        humemdb.connect(path)
        os._exit(1)
    except humemdb.InterfaceError:
        os._exit(0)
_, status = os.waitpid(pid, 0)
worker.join()
# once the statement is over the file is closed for good, and a child may open it
pid = os.fork()
if pid == 0:
    try:
        humemdb.connect(path).execute("SELECT count(*) FROM t")
        os._exit(0)
    except BaseException:
        os._exit(1)
_, later = os.waitpid(pid, 0)
print(status, later, rows, flush=True)
"""


RENAMED_WHILE_HELD = """
import os, sys, threading, time, warnings
warnings.simplefilter("ignore")
import humemdb

old, new = sys.argv[1], sys.argv[2]
db = humemdb.connect(old)
db.execute("CREATE TABLE t(a)")
slow = "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 20000000) SELECT count(*) FROM r"
rows = []
worker = threading.Thread(target=lambda: rows.append(db.execute(slow).fetchone()[0]))
worker.start()
time.sleep(0.3)
db.close()
for suffix in ("", "-wal", "-shm"):
    os.rename(old + suffix, new + suffix)
# another database under the old name, while the first still has connections to what is now `new`
other = humemdb.connect(old)
assert worker.is_alive(), "the statement ended before the fork"
pid = os.fork()
if pid == 0:
    opened = 0
    for bit, path in ((1, old), (2, new)):
        try:
            humemdb.connect(path)
            opened |= bit
        except humemdb.InterfaceError:
            pass
    os._exit(opened)
_, status = os.waitpid(pid, 0)
worker.join()
print("opened", os.waitstatus_to_exitcode(status), rows, flush=True)
"""


@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
def test_a_renamed_file_stays_counted_when_its_old_name_is_opened_again(tmp_path):
    done = run_script(RENAMED_WHILE_HELD, tmp_path / "a.db", tmp_path / "b.db", timeout=600)
    assert done.stdout.strip() == "opened 0 [20000000]", done.stderr


@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
def test_a_closed_file_that_a_statement_still_holds_counts_as_open_in_a_child(tmp_path):
    done = run_script(STILL_HELD_AT_A_FORK, tmp_path / "a.db", timeout=600)
    assert done.stdout.strip() == "0 0 [20000000]", done.stderr


TWO_THREADS_FORK = """
import os, sys, threading, time, warnings
warnings.simplefilter("ignore")
state = {}

def handler():
    time.sleep(0.01)  # lets go of the interpreter lock, as any blocking call does
    if "conn" in state:
        state["conn"].execute("SELECT 1").fetchone()

os.register_at_fork(before=handler)  # registered before humemdb is imported
import humemdb

state["conn"] = humemdb.connect(":memory:")
statuses = []

def fork():
    pid = os.fork()
    if pid == 0:
        os._exit(0)
    statuses.append(os.waitpid(pid, 0)[1])

for _ in range(20):
    threads = [threading.Thread(target=fork) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
print("ok" if statuses == [0] * 40 else statuses, flush=True)
"""


@pytest.mark.skipif(not HAS_FORK, reason="no os.fork")
def test_two_threads_that_fork_at_once_do_not_hang():
    done = run_script(TWO_THREADS_FORK, timeout=60)
    assert done.stdout.strip() == "ok", done.stderr


# That the handler before a fork takes the library's locks is read from the source: no test can see it from Python
# without a copy thread listed at the moment of the fork. What the locks hold is tested in copy_life.rs.
def test_the_handler_before_a_fork_takes_the_library_locks():
    source = (PYPROJECT.parent / "src" / "lib.rs").read_text(encoding="utf-8")
    body = source.split('extern "C" fn prepare() {\n', 1)[1].split("\n    }\n", 1)[0]
    assert "humemdb::lock_for_fork()" in body


SPAWN = """
import multiprocessing, sys
import humemdb

def work(path, queue):
    c = humemdb.connect(path)
    queue.put(c.execute("SELECT count(*) FROM t").fetchone()[0])
    c.close()

if __name__ == "__main__":
    ctx = multiprocessing.get_context("spawn")
    c = humemdb.connect(sys.argv[1])
    c.execute("CREATE TABLE t(x)")
    c.execute("INSERT INTO t VALUES (1)")
    q = ctx.Queue()
    p = ctx.Process(target=work, args=(sys.argv[1], q))
    p.start()
    n = q.get(timeout=60)
    p.join(60)
    c.close()
    print("spawn", n, p.exitcode)
"""


def test_a_spawned_process_and_a_subprocess_open_the_file_as_before(tmp_path):
    script = tmp_path / "spawn_case.py"
    script.write_text(textwrap.dedent(SPAWN))
    done = subprocess.run(
        [sys.executable, str(script), str(tmp_path / "s.db")], capture_output=True, text=True, timeout=180
    )
    assert done.stdout.strip() == "spawn 1 0", done.stderr
    child = run_script(
        "import sys, humemdb; c = humemdb.connect(sys.argv[1]); print(c.execute('SELECT count(*) FROM t').fetchone()[0])",
        tmp_path / "s.db",
    )
    assert child.stdout.strip() == "1", child.stderr


# the registry of the files is not held while a file opens

HOLD_EXCLUSIVE = """
import sqlite3, sys
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("CREATE TABLE t(x)")
c.execute("BEGIN EXCLUSIVE")
print("locked", flush=True)
sys.stdin.read()
"""


def test_a_slow_open_does_not_delay_the_open_of_another_file(tmp_path):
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
            try:
                humemdb.connect(busy).close()
                outcome.append(None)
            except humemdb.Error as e:
                outcome.append(e)

        thread = threading.Thread(target=waits_inside_connect)
        thread.start()
        time.sleep(0.5)
        assert thread.is_alive(), f"connect() did not wait: {outcome}"
        start = time.monotonic()
        other = humemdb.connect(tmp_path / "other.db")
        other.execute("CREATE TABLE t(x)")
        other.close()
        assert time.monotonic() - start < 2, "an open of another file waited for the slow one"
        thread.join(30)
    finally:
        holder.communicate(timeout=30)


# a parameter nested deeply

NESTED = """
import humemdb

c = humemdb.connect(":memory:")

def nest(n, wrap):
    v = 1
    for _ in range(n):
        v = wrap(v)
    return v

out = []
for name, wrap in (("list", lambda v: [v]), ("tuple", lambda v: (v,)), ("dict", lambda v: {"k": v})):
    c.cypher("RETURN $p AS p", p=nest(100, wrap))
    out.append(name + " 100 ok")
    for depth in (101, 10_000, 200_000):
        for call in (lambda v: c.cypher("RETURN $p AS p", p=v), lambda v: c.execute("SELECT ?", (v,))):
            try:
                call(nest(depth, wrap))
                out.append(name + f" {depth} ok")
            except humemdb.DataError as e:
                assert "nested more than 100 levels" in str(e)
ring = []
ring.append(ring)
for call in (lambda v: c.cypher("RETURN $p AS p", p=v), lambda v: c.execute("SELECT ?", (v,))):
    try:
        call(ring)
    except humemdb.DataError:
        out.append("ring refused")
print(";".join(out))
"""


def test_a_parameter_nested_deeper_than_100_levels_raises_data_error():
    done = run_script(NESTED, timeout=300)
    assert done.returncode == 0, (done.returncode, done.stderr[-2000:])
    assert done.stdout.strip() == ("list 100 ok;tuple 100 ok;dict 100 ok;ring refused;ring refused"), done.stderr[
        -2000:
    ]


# a NUL in the SQL text


def test_sql_text_with_a_nul_character_is_refused_everywhere(tmp_path):
    conn = humemdb.connect(tmp_path / "nul.db")
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
    conn.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(5)])
    texts = [
        "DELETE FROM t\0 WHERE id = 1",
        "SELECT 1\0 WHERE 0",
        "\0DELETE FROM t",
    ]
    cursor = conn.cursor()
    for text in texts:
        with pytest.raises(humemdb.ProgrammingError, match="NUL"):
            conn.execute(text)
        with pytest.raises(humemdb.ProgrammingError, match="NUL"):
            cursor.execute(text)
        with pytest.raises(humemdb.ProgrammingError, match="NUL"):
            conn.executemany(text, [()])
        with pytest.raises(humemdb.ProgrammingError, match="NUL"):
            conn.executescript(text)
        with conn.transaction():
            with pytest.raises(humemdb.ProgrammingError, match="NUL"):
                conn.execute(text)
    with pytest.raises(humemdb.ProgrammingError, match="NUL"):
        conn.executescript("INSERT INTO t VALUES (100)\0; INSERT INTO t VALUES (101);")
    with pytest.raises(humemdb.Error):
        conn.cypher("MATCH (n:t) RETURN count(n) AS n \0 garbage")
    assert conn.execute("SELECT count(*) FROM t").fetchone() == (5,)
    # a NUL inside a value is still a value
    conn.execute("CREATE TABLE s(v TEXT)")
    conn.execute("INSERT INTO s VALUES (?)", ("a\0b",))
    assert conn.execute("SELECT v FROM s").fetchone() == ("a\0b",)
    conn.close()
