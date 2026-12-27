"""`read()` and `read_cypher()` can never write, and `restricted=True` reaches no other file (#997)."""

from types import MappingProxyType

import pytest

import humemdb


@pytest.fixture
def conn(tmp_path):
    conn = humemdb.connect(tmp_path / "a.db", restricted=True)
    conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    conn.execute("INSERT INTO person VALUES (1, 'Ada')")
    yield conn
    conn.close()


@pytest.mark.parametrize("sql", ["DELETE FROM person", "BEGIN", "COMMIT", "DROP TABLE person"])
def test_read_refuses_what_writes(conn, sql):
    with pytest.raises(humemdb.ProgrammingError) as raised:
        conn.read(sql)
    assert raised.value.code == "read_only"
    assert conn.read("SELECT name FROM person").fetchall() == [("Ada",)]


def test_read_cypher(conn):
    assert conn.read_cypher("MATCH (p:person) RETURN p.name AS name").data() == [{"name": "Ada"}]
    with pytest.raises(humemdb.ProgrammingError) as raised:
        conn.read_cypher("MATCH (p:person) DETACH DELETE p")
    assert raised.value.code == "read_only"
    assert conn.read("SELECT count(*) FROM person").fetchone() == (1,)
    named = MappingProxyType({"name": "Ada"})
    assert conn.read_cypher("MATCH (p:person) WHERE p.name = $name RETURN p.id AS id", named).data() == [{"id": 1}]


def test_read_in_a_block(conn):
    with conn.transaction(read_only=True):
        assert conn.read("SELECT count(*) FROM person").fetchone() == (1,)
    with conn.transaction(), pytest.raises(humemdb.ProgrammingError):
        conn.read("SELECT 1")


@pytest.mark.parametrize("sql", ["ATTACH 'x.db' AS x", "VACUUM INTO 'x.db'", "CREATE TEMP TABLE t(a)"])
def test_restricted(conn, tmp_path, monkeypatch, sql):
    monkeypatch.chdir(tmp_path)
    for run in (conn.execute, conn.executescript):
        with pytest.raises(humemdb.ProgrammingError) as raised:
            run(sql)
        assert raised.value.code == "forbidden"
    assert not (tmp_path / "x.db").exists()


def test_restricted_is_one_setting_for_a_file(conn, tmp_path):
    with pytest.raises(humemdb.ProgrammingError):
        humemdb.connect(tmp_path / "a.db", restricted=False)
