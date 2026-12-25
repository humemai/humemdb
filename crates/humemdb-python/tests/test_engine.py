"""`cursor.engine` and `result.engine` say which engine answered the run that just happened (#1045)."""

import os

import pytest

import humemdb

# shadow mode sends every read to the copy, so what stays on SQLite here would not
pytestmark = pytest.mark.skipif(os.environ.get("HUMEMDB_SHADOW") == "1", reason="shadow mode routes every read")

AGG = "SELECT grp, count(*), max(amount) FROM big WHERE id > ? GROUP BY grp ORDER BY grp"
CYPHER = "MATCH (b:big) WHERE b.id > $start RETURN b.grp AS g, count(*) AS n ORDER BY g"


@pytest.fixture
def db(tmp_path):
    conn = humemdb.connect(tmp_path / "engine.db")
    conn.execute("CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL)")
    conn.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 200000) "
        "INSERT INTO big (grp, amount) SELECT x % 7, x * 0.5 FROM c"
    )
    # builds the copy, so that the reads below do not depend on when a build ends
    engine, reason = conn._engine_on_copy("SELECT count(*) FROM big")
    assert engine == "duckdb", reason
    yield conn
    conn.close()


def test_a_cursor_reports_its_last_statement(db):
    cur = db.cursor()
    assert cur.engine is None
    cur.execute(AGG, (0,))
    assert cur.engine == "duckdb"
    assert len(cur.fetchall()) == 7 and cur.engine == "duckdb"
    cur.execute("SELECT amount FROM big WHERE id = ?", (7,))
    assert cur.engine == "sqlite"
    cur.execute(AGG, (0,))
    assert cur.engine == "duckdb"
    cur.execute("-- nothing to run")
    assert cur.engine is None
    cur.execute("INSERT INTO big (grp, amount) VALUES (1, 1.0)")
    assert cur.engine == "sqlite"
    cur.executemany("UPDATE big SET amount = ? WHERE id = ?", [(1.0, 1)])
    assert cur.engine == "sqlite"
    cur.execute(AGG, (0,))
    assert cur.engine == "duckdb"
    # a failed execute keeps the earlier result and its engine
    with pytest.raises(humemdb.OperationalError):
        cur.execute("SELECT * FROM missing")
    assert cur.engine == "duckdb"
    assert db.execute("BEGIN").engine == "sqlite"
    assert db.execute(AGG, (0,)).engine == "sqlite"
    db.rollback()
    assert db.executemany("DELETE FROM big WHERE id = ?", []).engine == "sqlite"
    assert db.executescript("DELETE FROM big WHERE id = 2;").engine == "sqlite"


def test_a_cypher_result_reports_its_engine(db):
    db.cypher(CYPHER, start=0)
    db._engine_on_copy("SELECT count(*) FROM big")
    result = db.cypher(CYPHER, start=0)
    assert result.engine == "duckdb" and len(result) == 7
    assert db.cypher("MATCH (b:big {id: $id}) RETURN b.amount AS a", id=7).engine == "sqlite"
    assert db.cypher("CREATE (:big {grp: 1})").engine == "sqlite"
    with db.transaction():
        assert db.cypher(CYPHER, start=0).engine == "sqlite"


def test_duckdb_off_and_memory_say_sqlite(tmp_path):
    for database, options in ((":memory:", {}), (tmp_path / "off.db", {"duckdb": False})):
        conn = humemdb.connect(database, **options)
        conn.execute("CREATE TABLE t (g INTEGER)")
        assert conn.execute("SELECT g, count(*) FROM t GROUP BY g").engine == "sqlite"
        assert conn.cypher("MATCH (n:t) RETURN count(*) AS n").engine == "sqlite"
        conn.close()
