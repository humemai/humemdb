"""Four reader threads, each with its own connection to one file, and the build's GIL state (#468).

The first test runs on every build and checks that parallel readers get right answers. The second
runs on a free-threaded build only (CPython 3.14t, the cp314t wheel): importing humemdb must leave
the GIL off, since the module declares that it is safe without it."""

import sys
import sysconfig
import threading

import pytest

import humemdb

READERS = 4
ROWS = 2000
LOOKUPS = 500


def test_four_reader_threads_each_with_a_connection_read_the_right_rows(path):
    setup = humemdb.connect(path)
    setup.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
    with setup.transaction():
        for i in range(ROWS):
            setup.execute("INSERT INTO t VALUES (?, ?)", (i, i * 3))
    setup.close()
    errors = []
    start = threading.Barrier(READERS)

    def read(k):
        try:
            conn = humemdb.connect(path)
            start.wait(10)
            for j in range(LOOKUPS):
                i = (k * 7919 + j * 31) % ROWS
                assert conn.execute("SELECT v FROM t WHERE id = ?", (i,)).fetchone() == (i * 3,)
            assert conn.execute("SELECT count(*) FROM t").fetchone() == (ROWS,)
        except BaseException as e:  # noqa: BLE001 (a native panic is a PanicException, a BaseException)
            errors.append(e)

    threads = [threading.Thread(target=read, args=(k,)) for k in range(READERS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert not errors and not any(t.is_alive() for t in threads)


@pytest.mark.skipif(
    not sysconfig.get_config_var("Py_GIL_DISABLED"), reason="needs a free-threaded CPython build"
)
def test_importing_the_module_leaves_the_gil_off():
    assert humemdb.__file__
    assert sys._is_gil_enabled() is False
