"""The analytical copy (#22): `Connection.query_analytical` runs DuckDB SQL over a copy that is
caught up before each call. Needs a wheel built with the cargo feature `analytics`; without it the
call raises NotSupportedError and these tests skip (the CI job `analytics` builds it with)."""

import os
import random

import pytest

import humemdb


def analytics_built(tmp_path) -> bool:
    conn = humemdb.connect(tmp_path / "probe.db")
    try:
        conn.query_analytical("SELECT 1")
        return True
    except humemdb.NotSupportedError:
        return False
    finally:
        conn.close()


@pytest.fixture
def conn(path, tmp_path):
    if not analytics_built(tmp_path):
        if os.environ.get("HUMEMDB_ANALYTICS") == "1":
            pytest.fail("HUMEMDB_ANALYTICS=1 but the wheel was built without the feature")
        pytest.skip("the wheel was built without the cargo feature `analytics`")
    c = humemdb.connect(path)
    c.executescript("CREATE TABLE memories (id INTEGER PRIMARY KEY, agent TEXT, importance REAL);")
    yield c
    c.close()


QUERY = "SELECT agent, count(*), sum(importance) FROM memories GROUP BY agent ORDER BY agent"


def both(conn):
    lite = conn.execute(QUERY).fetchall()
    duck = conn.query_analytical(QUERY).fetchall()
    assert len(lite) == len(duck)
    for a, b in zip(lite, duck):
        assert a[:2] == b[:2]
        assert a[2] == pytest.approx(b[2])
    return duck


def test_the_copy_answers_as_sqlite_after_random_changes(conn):
    rng = random.Random(3)
    for _ in range(25):
        with conn.transaction():
            for _ in range(rng.randint(1, 6)):
                match rng.randint(0, 3):
                    case 0 | 1:
                        conn.execute(
                            "INSERT INTO memories (agent, importance) VALUES (?, ?)",
                            (rng.choice("abc"), rng.random()),
                        )
                    case 2:
                        conn.execute("UPDATE memories SET importance = importance / 2 WHERE id % 3 = 0")
                    case _:
                        conn.execute("DELETE FROM memories WHERE id % 5 = ?", (rng.randint(0, 4),))
        both(conn)


def test_columns_parameters_and_the_cursor(conn):
    conn.execute("INSERT INTO memories (agent, importance) VALUES ('ada', 0.5), ('ada', 1.5)")
    cur = conn.query_analytical(
        "SELECT agent, sum(importance) AS total FROM memories WHERE id > ? GROUP BY agent", (0,)
    )
    assert [d[0] for d in cur.description] == ["agent", "total"]
    assert cur.fetchall() == [("ada", 2.0)]


def test_a_delete_of_the_copy_is_rebuilt(conn, path):
    conn.execute("INSERT INTO memories (agent, importance) VALUES ('ada', 1.0)")
    assert both(conn) == [("ada", 1, 1.0)]
    os.remove(f"{path}-duckdb")
    conn.execute("INSERT INTO memories (agent, importance) VALUES ('bo', 2.0)")
    assert both(conn) == [("ada", 1, 1.0), ("bo", 1, 2.0)]


def test_refusals(conn):
    with pytest.raises(humemdb.ProgrammingError):
        conn.query_analytical("DELETE FROM memories")
    with conn.transaction():
        with pytest.raises(humemdb.ProgrammingError):
            conn.query_analytical("SELECT 1")
    mem = humemdb.connect(":memory:")
    with pytest.raises(humemdb.ProgrammingError):
        mem.query_analytical("SELECT 1")
    mem.close()
