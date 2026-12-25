import subprocess
import sys

import pytest

import humemdb


class Undo(Exception):
    pass


def names(conn):
    return [r[0] for r in conn.execute("SELECT name FROM person ORDER BY id")]


@pytest.fixture
def db(path):
    conn = humemdb.connect(path)
    conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    yield conn
    conn.close()


def test_a_block_commits_sql_and_cypher_reads_its_own_writes(db, path):
    other = humemdb.connect(path)
    with db.transaction() as tx:
        assert tx is db and db.in_transaction
        db.execute("INSERT INTO person VALUES (?, ?)", (1, "Ada"))
        # Cypher in the block sees the block's SQL write
        assert db.cypher("MATCH (p:person) RETURN p.name AS name").single()["name"] == "Ada"
        # a reader outside the block sees the last commit
        assert other.execute("SELECT count(*) FROM person").fetchone() == (0,)
    assert not db.in_transaction
    assert names(other) == ["Ada"]


def test_an_exception_in_a_block_rolls_back_and_propagates(db):
    with pytest.raises(Undo):
        with db.transaction():
            db.execute("INSERT INTO person VALUES (1, 'Ada')")
            raise Undo
    assert names(db) == [] and not db.in_transaction
    # a failed statement inside the block rolls back only when its exception leaves the block
    with db.transaction():
        db.execute("INSERT INTO person VALUES (1, 'Ada')")
        with pytest.raises(humemdb.IntegrityError):
            db.execute("INSERT INTO person VALUES (1, 'again')")
    assert names(db) == ["Ada"]


def test_a_statement_after_sqlite_rolled_the_block_back_is_not_committed(db):
    db.execute("INSERT INTO person VALUES (1, 'Ada')")
    with pytest.raises(humemdb.OperationalError, match="rolled back"):
        with db.transaction():
            db.execute("INSERT INTO person VALUES (2, 'Bob')")
            # the conflict makes SQLite roll back the whole transaction, row 2 with it
            with pytest.raises(humemdb.IntegrityError):
                db.execute("INSERT OR ROLLBACK INTO person VALUES (1, 'again')")
            assert not db.in_transaction
            # the block's transaction is gone: this must not run as a transaction of its own
            db.execute("INSERT INTO person VALUES (3, 'Cleo')")
    assert names(db) == ["Ada"] and not db.in_transaction


def test_a_block_that_sqlite_rolled_back_does_not_end_as_if_committed(db):
    db.execute("INSERT INTO person VALUES (1, 'Ada')")
    with pytest.raises(humemdb.OperationalError, match="rolled back"):
        with db.transaction():
            db.execute("INSERT INTO person VALUES (2, 'Bob')")
            with pytest.raises(humemdb.IntegrityError):
                db.execute("INSERT OR ROLLBACK INTO person VALUES (1, 'again')")
    assert names(db) == ["Ada"] and not db.in_transaction
    # an exception of the caller's own leaves the block as it is
    with pytest.raises(Undo):
        with db.transaction():
            with pytest.raises(humemdb.IntegrityError):
                db.execute("INSERT OR ROLLBACK INTO person VALUES (1, 'again')")
            raise Undo
    # the writer is free, and the next block commits
    with db.transaction():
        db.execute("INSERT INTO person VALUES (2, 'Bob')")
    assert names(db) == ["Ada", "Bob"]


@pytest.mark.parametrize(
    "script",
    [
        "ROLLBACK; INSERT INTO person VALUES (3, 'Cleo'); BEGIN",
        "COMMIT; INSERT INTO person VALUES (3, 'Cleo'); BEGIN IMMEDIATE",
        "END; INSERT INTO person VALUES (3, 'Cleo'); SAVEPOINT s",
    ],
)
def test_a_script_in_a_block_cannot_end_it_and_begin_another(db, script):
    refused = None
    with pytest.raises(Undo):
        with db.transaction():
            db.execute("INSERT INTO person VALUES (2, 'Bob')")
            try:
                db.executescript(script)
            except humemdb.ProgrammingError as e:
                refused = str(e)
            raise Undo
    assert names(db) == [], "committed outside the block"
    assert refused is not None and "transaction block" in refused


def test_with_conn_is_a_transaction_block(db):
    with db as conn:
        assert conn is db and db.in_transaction
        db.execute("INSERT INTO person VALUES (1, 'Ada')")
    with pytest.raises(Undo):
        with db:
            db.execute("INSERT INTO person VALUES (2, 'Bob')")
            raise Undo
    assert names(db) == ["Ada"]


def test_commit_and_rollback(db):
    # outside a block every statement has committed: nothing to do
    db.execute("INSERT INTO person VALUES (1, 'Ada')")
    db.commit()
    with pytest.raises(humemdb.ProgrammingError, match="BEGIN"):
        db.rollback()
    assert names(db) == ["Ada"]
    # inside a block the block ends the transaction
    with db.transaction():
        with pytest.raises(humemdb.ProgrammingError, match="block commits"):
            db.commit()
        with pytest.raises(humemdb.ProgrammingError, match="block commits"):
            db.rollback()
        with pytest.raises(humemdb.ProgrammingError, match="do not nest"):
            with db.transaction():
                pass
    # SQL that begins or ends a transaction is refused, and the block goes on (#202)
    with db.transaction():
        db.execute("INSERT INTO person VALUES (2, 'Bob')")
        for sql in ["BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT s", "RELEASE s"]:
            with pytest.raises(humemdb.ProgrammingError, match="refused in a transaction block"):
                db.execute(sql)
            assert db.in_transaction
    assert names(db) == ["Ada", "Bob"]
    with pytest.raises(humemdb.ProgrammingError, match="no transaction block"):
        db.transaction().__exit__(None, None, None)


def test_close_inside_a_block_rolls_back(db, path):
    keep = humemdb.connect(path)
    db.transaction().__enter__()
    db.execute("INSERT INTO person VALUES (1, 'Ada')")
    db.close()
    assert names(keep) == []
    keep.execute("INSERT INTO person VALUES (2, 'Bob')")
    assert names(keep) == ["Bob"]


def test_a_read_only_block_keeps_one_state_while_others_commit(db, path):
    other = humemdb.connect(path)
    another_process = (
        "import humemdb, sys\nhumemdb.connect(sys.argv[1]).execute(\"INSERT INTO person(name) VALUES ('p')\")"
    )
    count = "SELECT count(*) FROM person"
    cypher = "MATCH (p:person) RETURN count(*) AS n"
    with db.transaction(read_only=True) as tx:
        assert tx is db and db.in_transaction
        # committed before the first read: the state is that of the start of the block
        other.execute("INSERT INTO person(name) VALUES ('c')")
        assert db.execute(count).fetchone() == (0,)
        subprocess.run([sys.executable, "-c", another_process, str(path)], check=True)
        assert db.execute(count).fetchone() == (0,)
        assert db.cypher(cypher).single()["n"] == 0
    assert db.execute(count).fetchone() == (2,)


def test_a_read_only_block_refuses_writes_and_the_connection_goes_on(db):
    insert = "INSERT INTO person(name) VALUES ('no')"
    with pytest.raises(Undo):
        with db.transaction(read_only=True):
            for write in (
                lambda: db.execute(insert),
                lambda: db.executemany(insert, [()]),
                lambda: db.executescript(insert),
                lambda: db.cypher("CREATE (:person {name: 'no'})"),
            ):
                with pytest.raises(humemdb.ProgrammingError, match="read-only"):
                    write()
            raise Undo
    assert not db.in_transaction
    with db.transaction():
        db.execute(insert)
    assert names(db) == ["no"]
    with pytest.raises(humemdb.ProgrammingError, match="in a file"):
        with humemdb.connect(":memory:").transaction(read_only=True):
            pass


def test_arrow_of_an_earlier_cursor_in_a_read_only_block(db):
    pa = pytest.importorskip("pyarrow")
    cursor = db.execute("INSERT INTO person(name) VALUES ('a') RETURNING name")
    with db.transaction(read_only=True):
        assert pa.table(cursor).to_pylist() == [{"name": "a"}]
