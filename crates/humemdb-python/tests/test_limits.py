"""A time limit, a row limit, and a size limit for one call (#998)."""

import pytest

import humemdb

FOREVER = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) "


@pytest.fixture
def conn(tmp_path):
    conn = humemdb.connect(tmp_path / "a.db")
    conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    conn.execute("INSERT INTO person VALUES (1, 'Ada'), (2, 'Alan')")
    yield conn
    conn.close()


def test_rows_and_bytes_are_cut_and_say_so(conn):
    with humemdb.limits(max_rows=1):
        cursor = conn.execute("SELECT name FROM person ORDER BY id")
        result = conn.cypher("MATCH (p:person) RETURN p.name")
        endless = conn.execute(FOREVER + "SELECT i FROM n").fetchall()
    assert cursor.truncated and cursor.fetchall() == [("Ada",)]
    assert result.truncated and len(result) == 1
    assert endless == [(1,)]
    with humemdb.limits(max_bytes=3):
        assert conn.execute("SELECT name FROM person ORDER BY id").fetchall() == [("Ada",)]
    cursor = conn.execute("SELECT name FROM person")
    assert not cursor.truncated and len(cursor.fetchall()) == 2


def test_a_time_limit_stops_the_call(conn):
    with pytest.raises(humemdb.OperationalError) as error:
        with humemdb.limits(timeout=0.1):
            conn.execute(FOREVER + "SELECT count(*) FROM n")
    assert error.value.code == "timeout"
    assert error.value.fix
    with pytest.raises(humemdb.OperationalError) as error:
        with humemdb.limits(timeout=0.1), conn.transaction():
            conn.execute("DELETE FROM person")
            conn.execute("INSERT INTO person(name) " + FOREVER + "SELECT 'x' FROM n")
    assert error.value.code == "timeout"
    assert conn.execute("SELECT count(*) FROM person").fetchone() == (2,)


def test_the_arguments_are_checked(tmp_path):
    with pytest.raises(humemdb.ProgrammingError):
        humemdb.limits(timeout=-1)
    conn = humemdb.connect(tmp_path / "b.db", duckdb_memory=500_000_000)
    with pytest.raises(humemdb.ProgrammingError):
        humemdb.connect(tmp_path / "b.db", duckdb_memory=1)
    conn.close()


def test_search_list_size_is_a_setting_of_the_open_file(tmp_path):
    conn = humemdb.connect(tmp_path / "l.db", search_list_size=20)
    humemdb.connect(tmp_path / "l.db").close()
    with pytest.raises(humemdb.ProgrammingError, match="search_list_size=20"):
        humemdb.connect(tmp_path / "l.db", search_list_size=40)
    conn.close()
    humemdb.connect(tmp_path / "l.db", search_list_size=40).close()
    with pytest.raises(humemdb.ProgrammingError, match="search_list_size is 0"):
        humemdb.connect(tmp_path / "zero.db", search_list_size=0)
    with pytest.raises(TypeError, match="search_list_size"):
        humemdb.connect("http://localhost:1", search_list_size=40)


def test_search_oversampling_is_a_setting_of_the_open_file(tmp_path):
    conn = humemdb.connect(tmp_path / "r.db", search_oversampling=0)
    with pytest.raises(humemdb.ProgrammingError, match="search_oversampling=0"):
        humemdb.connect(tmp_path / "r.db", search_oversampling=4)
    conn.close()
    humemdb.connect(tmp_path / "r.db", search_oversampling=4).close()
