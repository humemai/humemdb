"""Soundness cases from the review of the binding (#19)."""

import threading
import time

import pytest

import humemdb


@pytest.fixture
def db(path):
    conn = humemdb.connect(path)
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
    conn.execute("INSERT INTO t VALUES (1)")
    yield conn
    conn.close()


def ids(conn):
    return [r[0] for r in conn.execute("SELECT id FROM t ORDER BY id")]


def test_a_statement_after_sqlite_rolled_the_block_back_is_not_committed(db):
    with pytest.raises(humemdb.Error):
        with db.transaction():
            db.execute("INSERT INTO t VALUES (2)")
            # the conflict makes SQLite roll back the whole transaction, row 2 with it
            with pytest.raises(humemdb.IntegrityError):
                db.execute("INSERT OR ROLLBACK INTO t VALUES (1)")
            # the block's transaction is gone: this must not run as a transaction of its own
            db.execute("INSERT INTO t VALUES (3)")
    # the block raised, so nothing of it is left: row 3 is not there
    assert ids(db) == [1]


def test_a_block_that_sqlite_rolled_back_does_not_end_as_if_committed(db):
    with pytest.raises(humemdb.Error):
        with db.transaction():
            db.execute("INSERT INTO t VALUES (2)")
            with pytest.raises(humemdb.IntegrityError):
                db.execute("INSERT OR ROLLBACK INTO t VALUES (1)")
    assert ids(db) == [1]


def test_in_transaction_does_not_hold_the_interpreter_while_a_statement_runs(db):
    slow = (
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 8000000) "
        "SELECT count(*) FROM c"
    )
    took = []

    def statement():
        start = time.monotonic()
        db.execute(slow).fetchall()
        took.append(time.monotonic() - start)

    def peek():
        time.sleep(0.2)
        # reads the connection's state while the statement of the block runs
        db.in_transaction

    gaps = []
    with db.transaction():
        a = threading.Thread(target=statement)
        b = threading.Thread(target=peek)
        a.start()
        b.start()
        last = time.monotonic()
        while a.is_alive():
            # this thread needs the interpreter lock after each sleep
            time.sleep(0.01)
            now = time.monotonic()
            gaps.append(now - last)
            last = now
        a.join()
        b.join()
    if took[0] < 1.0:
        pytest.skip(f"the statement took {took[0]:.2f} s, too short to tell")
    assert max(gaps) < took[0] / 2, (
        f"the interpreter stood still for {max(gaps):.2f} s of a {took[0]:.2f} s statement"
    )


def test_a_symlink_to_a_file_not_created_yet_shares_one_database(tmp_path):
    real = tmp_path / "real.db"
    link = tmp_path / "link.db"
    try:
        link.symlink_to(real)
    except OSError:
        pytest.skip("no symlinks here")
    first = humemdb.connect(link, cache_entries=7)
    try:
        assert real.exists()
        # one shared database refuses other options; a second database would take them
        with pytest.raises(humemdb.ProgrammingError, match="other options"):
            humemdb.connect(link, cache_entries=8).close()
    finally:
        first.close()


def test_a_file_uri_and_its_path_share_one_database(path):
    first = humemdb.connect(f"file:{path}", cache_entries=7)
    try:
        # SQLite read the name as a URI and made the file at the path
        assert path.exists()
        # one shared database refuses other options; a second database would take them
        with pytest.raises(humemdb.ProgrammingError, match="other options"):
            humemdb.connect(path, cache_entries=8).close()
    finally:
        first.close()
