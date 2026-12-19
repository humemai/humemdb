"""`execute("BEGIN")`, `COMMIT`, `ROLLBACK`, `conn.commit()`, and `conn.rollback()` as `sqlite3` code
writes them (#754): a transaction opened by hand is the transaction of `with conn.transaction():`,
ended by the statement or the method instead of the end of the block."""

import gc
import threading
import time

import pytest

import humemdb


@pytest.fixture
def conn(path):
    c = humemdb.connect(str(path))
    c.execute("CREATE TABLE t(a INTEGER PRIMARY KEY)")
    yield c
    c.close()


def count(c):
    return c.execute("SELECT count(*) FROM t").fetchone()[0]


BEGINS = [
    "BEGIN",
    "begin transaction",
    "BEGIN DEFERRED",
    "BEGIN IMMEDIATE TRANSACTION",
    "BEGIN EXCLUSIVE;",
    "  Begin ;  ",
]
COMMITS = ["COMMIT", "END", "commit transaction", "END TRANSACTION;"]


@pytest.mark.parametrize("begin", BEGINS)
@pytest.mark.parametrize("end", [*COMMITS, "method"])
def test_every_begin_and_commit_form_commits(conn, begin, end):
    conn.execute(begin)
    assert conn.in_transaction
    conn.execute("INSERT INTO t VALUES (1)")
    conn.execute("INSERT INTO t VALUES (2)")
    conn.commit() if end == "method" else conn.execute(end)
    assert not conn.in_transaction
    assert count(conn) == 2


@pytest.mark.parametrize("end", ["ROLLBACK", "rollback transaction;", "method"])
def test_every_rollback_form_undoes_the_writes(conn, end):
    conn.execute("BEGIN")
    conn.execute("INSERT INTO t VALUES (1)")
    conn.rollback() if end == "method" else conn.execute(end)
    assert not conn.in_transaction
    assert count(conn) == 0


def test_a_failed_load_does_not_keep_its_first_rows(conn):
    conn.execute("BEGIN")
    try:
        conn.execute("INSERT INTO t VALUES (1)")
        raise ValueError("bad row")
    except ValueError:
        conn.rollback()
    assert count(conn) == 0


def test_a_failed_statement_leaves_the_transaction_and_its_earlier_writes(conn):
    conn.execute("BEGIN")
    conn.execute("INSERT INTO t VALUES (1)")
    with pytest.raises(humemdb.IntegrityError):
        conn.execute("INSERT INTO t VALUES (1)")
    assert conn.in_transaction
    conn.execute("INSERT INTO t VALUES (2)")
    conn.commit()
    assert count(conn) == 2


def test_a_cursor_after_begin_has_no_rows_and_the_connection_goes_on(conn):
    cur = conn.execute("BEGIN")
    assert cur.fetchall() == [] and cur.rowcount == -1
    conn.commit()


def test_commit_with_nothing_open_is_a_noop_and_rollback_says_how_to_open(conn):
    conn.commit()
    conn.execute("INSERT INTO t VALUES (1)")
    with pytest.raises(humemdb.ProgrammingError, match=r"BEGIN.*conn\.transaction"):
        conn.rollback()
    assert count(conn) == 1


def test_begin_inside_a_transaction_or_a_with_block_is_refused(conn):
    conn.execute("BEGIN")
    with pytest.raises(humemdb.ProgrammingError, match="already open"):
        conn.execute("BEGIN")
    with pytest.raises(humemdb.ProgrammingError, match="already open"):
        with conn.transaction():
            pass
    conn.rollback()
    with conn.transaction():
        for text in ["BEGIN", "COMMIT", "ROLLBACK"]:
            with pytest.raises(humemdb.ProgrammingError, match="refused in a transaction block"):
                conn.execute(text)
        for end in (conn.commit, conn.rollback):
            with pytest.raises(humemdb.ProgrammingError, match="inside a transaction block"):
                end()


def test_savepoints_are_as_before(conn):
    with pytest.raises(humemdb.ProgrammingError, match="began a transaction"):
        conn.execute("SAVEPOINT a")
    conn.execute("BEGIN")
    with pytest.raises(humemdb.ProgrammingError, match="refused"):
        conn.execute("SAVEPOINT a")
    with pytest.raises(humemdb.ProgrammingError, match="refused"):
        conn.execute("ROLLBACK TO a")
    conn.rollback()


def test_executemany_cypher_and_executescript_belong_to_the_transaction(conn):
    conn.cypher("CREATE NODE TABLE city(id INT64 PRIMARY KEY, name STRING)")
    conn.execute("BEGIN")
    conn.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(5)])
    conn.executescript("INSERT INTO t VALUES (100); INSERT INTO t VALUES (101);")
    conn.cypher("CREATE (:city {id: 1, name: 'Seoul'})")
    assert count(conn) == 7
    conn.rollback()
    assert count(conn) == 0
    assert [tuple(r) for r in conn.cypher("MATCH (c:city) RETURN count(c)")] == [(0,)]
    conn.execute("BEGIN")
    conn.executemany("INSERT INTO t VALUES (?)", [(1,), (2,)])
    conn.cypher("CREATE (:city {id: 1, name: 'Seoul'})")
    conn.commit()
    assert count(conn) == 2
    assert [tuple(r) for r in conn.cypher("MATCH (c:city) RETURN count(c)")] == [(1,)]


def test_a_script_that_begins_and_commits_works_and_one_that_does_not_end_is_clear(conn):
    conn.executescript("BEGIN; INSERT INTO t VALUES (1); COMMIT;")
    assert count(conn) == 1
    with pytest.raises(humemdb.ProgrammingError, match="with conn.transaction"):
        conn.executescript("BEGIN; INSERT INTO t VALUES (2);")
    assert count(conn) == 1 and not conn.in_transaction
    conn.execute("BEGIN")
    with pytest.raises(humemdb.ProgrammingError, match="refused"):
        conn.executescript("INSERT INTO t VALUES (3); COMMIT;")
    conn.rollback()


def test_no_error_names_a_rust_function(conn):
    messages = []
    for run in (
        lambda: conn.execute("SAVEPOINT a"),
        lambda: conn.executescript("BEGIN;"),
        lambda: conn.rollback(),
    ):
        with pytest.raises(humemdb.Error) as e:
            run()
        messages.append(str(e.value))
    conn.execute("BEGIN")
    with pytest.raises(humemdb.Error) as e:
        conn.execute("SAVEPOINT a")
    messages.append(str(e.value))
    conn.rollback()
    for m in messages:
        assert "::" not in m and "OwnedTransaction" not in m, m


def test_another_handle_reads_the_last_commit_and_writes_after_it(path, conn):
    other = humemdb.connect(str(path))
    conn.execute("BEGIN")
    conn.execute("INSERT INTO t VALUES (1)")
    assert count(other) == 0
    done = []

    def write():
        other.execute("INSERT INTO t VALUES (2)")
        done.append(time.perf_counter())

    th = threading.Thread(target=write)
    th.start()
    time.sleep(0.3)
    assert not done, "the other handle's write waits for the open transaction"
    ended = time.perf_counter()
    conn.commit()
    th.join(10)
    assert done and done[0] >= ended
    assert count(other) == 2
    other.close()


def test_two_threads_on_one_connection_share_the_transaction(conn):
    conn.execute("BEGIN")
    conn.execute("INSERT INTO t VALUES (1)")
    th = threading.Thread(target=lambda: conn.execute("INSERT INTO t VALUES (2)"))
    th.start()
    th.join(10)
    assert count(conn) == 2
    conn.rollback()
    assert count(conn) == 0


def test_close_rolls_back_and_frees_the_writer(path):
    c = humemdb.connect(str(path))
    c.execute("CREATE TABLE t(a INTEGER PRIMARY KEY)")
    c.execute("BEGIN")
    c.execute("INSERT INTO t VALUES (1)")
    c.close()
    with humemdb.connect(str(path)) as again:
        assert count(again) == 0
        again.execute("INSERT INTO t VALUES (2)")


def test_a_dropped_connection_rolls_back_and_frees_the_writer(path):
    c = humemdb.connect(str(path))
    c.execute("CREATE TABLE t(a INTEGER PRIMARY KEY)")
    c.execute("BEGIN")
    c.execute("INSERT INTO t VALUES (1)")
    del c
    gc.collect()
    other = humemdb.connect(str(path))
    other.execute("INSERT INTO t VALUES (2)")
    assert count(other) == 1
    other.close()


def test_a_closed_connection_says_so(path):
    c = humemdb.connect(str(path))
    c.close()
    for run in (lambda: c.execute("BEGIN"), lambda: c.execute("COMMIT"), c.commit, c.rollback):
        with pytest.raises(humemdb.ProgrammingError, match="closed"):
            run()


def test_parameters_for_a_transaction_statement_are_not_ignored(conn):
    with pytest.raises(humemdb.ProgrammingError):
        conn.execute("BEGIN", {"x": 1})
    assert not conn.in_transaction
    conn.execute("BEGIN", ())
    with pytest.raises(humemdb.ProgrammingError):
        conn.execute("COMMIT", {"x": 1})
    assert conn.in_transaction
    conn.rollback()


def test_comments_around_a_transaction_statement_are_blanks(conn):
    conn.execute("/* start */ BEGIN -- by hand")
    assert conn.in_transaction
    conn.execute("INSERT INTO t VALUES (1)")
    conn.execute("COMMIT /* load complete */")
    assert not conn.in_transaction and count(conn) == 1


def test_begin_then_close_then_begin_says_closed(path):
    c = humemdb.connect(str(path))
    c.execute("BEGIN")
    c.close()
    with pytest.raises(humemdb.ProgrammingError, match="closed"):
        c.execute("BEGIN")
