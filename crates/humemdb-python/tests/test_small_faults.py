"""The smaller faults of #819 in the Python package."""

import os
import stat
import time

import pytest

import humemdb


def test_a_script_with_many_semicolons_in_a_string_runs_in_linear_time(mem):
    text = ";" * 200_000
    started = time.monotonic()
    mem.executescript(f"CREATE TABLE t(a TEXT); INSERT INTO t VALUES ('{text}'); SELECT 1;")
    assert time.monotonic() - started < 5
    assert mem.execute("SELECT length(a) FROM t").fetchone() == (200_000,)


def test_a_pragma_in_a_script_with_a_graph_statement_runs(mem):
    mem.executescript(
        "PRAGMA foreign_keys=OFF; CREATE NODE TABLE P(id INT64, PRIMARY KEY(id)); "
        "CREATE TABLE q(p REFERENCES P(id)); INSERT INTO q VALUES (99);"
    )
    assert mem.execute("SELECT count(*) FROM q").fetchone() == (1,)
    assert mem.execute("PRAGMA foreign_keys").fetchone() == (0,)


def test_lastrowid_is_none_unless_this_cursor_inserted_a_row(path):
    one = humemdb.connect(str(path))
    other = humemdb.connect(str(path))
    one.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE)")
    for k in range(5):
        other.execute("INSERT INTO t(k) VALUES (?)", (k,))
    cursor = one.cursor()
    assert cursor.lastrowid is None
    assert cursor.execute("UPDATE t SET k = k + 10 WHERE id = 1").lastrowid is None
    assert cursor.execute("INSERT OR IGNORE INTO t(k) VALUES (2)").lastrowid is None
    assert cursor.execute("SELECT * FROM t").lastrowid is None
    assert cursor.execute("INSERT INTO t(k) VALUES (100)").lastrowid == 6
    # a later statement that inserts nothing leaves what this cursor inserted
    assert cursor.execute("DELETE FROM t WHERE id = 1").lastrowid == 6
    assert one.cursor().executemany("UPDATE t SET k = k + 1000 WHERE id = ?", [(2,)]).lastrowid is None
    assert one.execute("INSERT INTO t(k) VALUES (200)").lastrowid == 7
    one.close()
    other.close()


def test_numpy_scalars_are_numbers_and_arrays_stay_vectors(mem):
    np = pytest.importorskip("numpy")
    mem.execute("CREATE TABLE n(i INTEGER, f REAL, b INTEGER, v BLOB)")
    mem.execute(
        "INSERT INTO n VALUES (?, ?, ?, ?)",
        (np.int64(5), np.float32(0.5), np.bool_(True), np.array([1, 2], dtype="float32")),
    )
    row = mem.execute("SELECT i, f, b, typeof(i), typeof(f), typeof(v), length(v) FROM n").fetchone()
    assert row == (5, 0.5, 1, "integer", "real", "blob", 8)
    for scalar, want in ((np.uint8(7), 7), (np.int16(-3), -3), (np.float64(1.5), 1.5), (np.float16(0.25), 0.25)):
        assert mem.execute("SELECT ?", (scalar,)).fetchone() == (want,)
    with pytest.raises(humemdb.DataError):
        mem.execute("SELECT ?", (np.uint64(2**63),))
    with pytest.raises(humemdb.ProgrammingError):
        mem.execute("SELECT ?", (np.zeros((2, 2), dtype="float32"),))
    with pytest.raises(humemdb.ProgrammingError, match="complex"):
        mem.execute("SELECT ?", (np.complex128(1 + 2j),))
    assert mem.cypher("RETURN $x AS x", x=np.int64(3)).single()["x"] == 3


def test_an_empty_statement_does_nothing_and_returns_no_rows(mem):
    for text in ("", "  ", "-- nothing\n"):
        cursor = mem.execute(text)
        assert cursor.fetchall() == []
        assert cursor.description is None
        assert cursor.rowcount == -1
    assert mem.cursor().execute("").fetchone() is None
    closed = humemdb.connect(":memory:")
    closed.close()
    with pytest.raises(humemdb.ProgrammingError):
        closed.execute("")


def test_fetchmany_follows_sqlite3_of_python_3_13(mem):
    mem.execute("CREATE TABLE t(a)")
    mem.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(5)])
    cursor = mem.execute("SELECT a FROM t")
    assert cursor.fetchmany(0) == []
    assert cursor.fetchmany(2) == [(0,), (1,)]
    with pytest.raises(ValueError, match="negative"):
        cursor.fetchmany(-1)
    assert len(cursor.fetchmany(10)) == 3


def test_a_cursor_used_inside_its_own_generator_is_a_programming_error(mem):
    mem.execute("CREATE TABLE t(a)")
    cursor = mem.cursor()

    def rows():
        yield (1,)
        cursor.execute("SELECT 1")
        yield (2,)

    with pytest.raises(humemdb.ProgrammingError) as caught:
        cursor.executemany("INSERT INTO t VALUES (?)", rows())
    assert str(caught.value) == (
        "this cursor is reading the parameters of its own execute() or executemany() call, "
        "so it cannot run another statement or fetch from inside them: use a second cursor "
        "(`conn.cursor()`) in the generator"
    )
    # the cursor is free again, and nothing of the failed call was written
    assert cursor.execute("SELECT count(*) FROM t").fetchone() == (0,)

    def params():
        cursor.fetchall()
        yield 1

    with pytest.raises(humemdb.ProgrammingError, match="second cursor"):
        cursor.execute("SELECT ?", params())
    other = mem.cursor()

    def fine():
        other.execute("SELECT 1")
        yield (3,)

    cursor.executemany("INSERT INTO t VALUES (?)", fine())
    assert cursor.execute("SELECT a FROM t").fetchall() == [(3,)]


@pytest.mark.skipif(os.name != "posix" or os.geteuid() == 0, reason="needs a folder that root could still write")
def test_a_database_in_a_folder_that_cannot_be_written(tmp_path):
    folder = tmp_path / "ro"
    folder.mkdir()
    database = folder / "a.db"
    conn = humemdb.connect(str(database))
    conn.execute("CREATE TABLE t(a)")
    conn.close()
    folder.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        with pytest.raises(humemdb.OperationalError, match=r"-wal.*read-only.*writable"):
            humemdb.connect(str(database))
    finally:
        folder.chmod(stat.S_IRWXU)
    # a read-only file in a folder that can be written opens, and reads
    database.chmod(stat.S_IRUSR)
    reader = humemdb.connect(str(database))
    assert reader.execute("SELECT count(*) FROM t").fetchone() == (0,)
    reader.close()
    database.chmod(stat.S_IRUSR | stat.S_IWUSR)


def test_a_text_of_two_statements_runs_nothing_in_a_block_and_outside(mem):
    mem.execute("CREATE TABLE t(a)")
    mem.execute("INSERT INTO t VALUES (1)")
    text = "INSERT INTO t VALUES (2); DELETE FROM t"
    with pytest.raises(humemdb.Error) as outside:
        mem.execute(text)
    with mem.transaction():
        for _ in range(2):
            with pytest.raises(humemdb.Error) as inside:
                mem.execute(text)
            assert str(inside.value) == str(outside.value)
    assert mem.execute("SELECT a FROM t").fetchall() == [(1,)]


def test_lastrowid_of_an_insert_behind_a_with(mem):
    mem.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE)")
    mem.execute("INSERT INTO t(k) VALUES (1), (2)")
    cursor = mem.cursor()
    cursor.execute("WITH x(v) AS (SELECT 10) INSERT INTO t(k) SELECT v FROM x")
    assert cursor.lastrowid == 3
    cursor.execute("WITH x(v) AS (SELECT 1) UPDATE t SET k = k + 100 WHERE k IN (SELECT v FROM x)")
    assert cursor.lastrowid == 3 and cursor.rowcount == 1


def test_a_refused_second_statement_changes_no_setting(tmp_path):
    # SQLite applies some PRAGMAs while it prepares them (#1024)
    conn = humemdb.connect(tmp_path / "second.db")
    conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")
    for sql in ("SELECT 1; PRAGMA foreign_keys = OFF", "SELECT 1; PRAGMA case_sensitive_like = ON"):
        with pytest.raises(humemdb.ProgrammingError, match="one statement at a time"):
            conn.execute(sql)
    assert conn.execute("PRAGMA foreign_keys").fetchone() == (1,)
    assert conn.execute("SELECT 'a' LIKE 'A'").fetchone() == (1,)


def test_a_text_that_starts_with_a_byte_order_mark(mem):
    # a file read as text can start with one (#1031)
    mem.execute("\ufeffCREATE TABLE b(a)")
    mem.execute("\ufeffBEGIN")
    assert mem.in_transaction
    assert mem.execute("\ufeffINSERT INTO b VALUES (1)").rowcount == 1
    mem.execute("\ufeffROLLBACK")
    assert not mem.in_transaction
    assert mem.execute("\ufeff-- nothing").fetchall() == []
