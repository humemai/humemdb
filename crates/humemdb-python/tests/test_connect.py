import os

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
