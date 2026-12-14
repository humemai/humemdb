import pytest

import humemdb


def test_values_round_trip(mem):
    mem.execute("CREATE TABLE v(i INTEGER, f REAL, s TEXT, b BLOB, n TEXT, t INTEGER)")
    row = (2**62, 1.5, "héllo", b"\x00\x01", None)
    mem.execute("INSERT INTO v VALUES (?, ?, ?, ?, ?, ?)", (*row, True))
    assert mem.execute("SELECT * FROM v").fetchone() == (*row, 1)
    with pytest.raises(humemdb.DataError, match="64"):
        mem.execute("SELECT ?", (2**64,))
    with pytest.raises(humemdb.ProgrammingError, match="not supported"):
        mem.execute("SELECT ?", (object(),))


def test_cursor_follows_pep_249(mem):
    cur = mem.cursor()
    assert cur.connection is not None
    assert cur.description is None and cur.rowcount == -1 and cur.arraysize == 1
    cur.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT)")
    assert cur.execute("INSERT INTO t(name) VALUES (?)", ("a",)) is cur
    assert (cur.rowcount, cur.lastrowid) == (1, 1)
    cur.executemany("INSERT INTO t(name) VALUES (?)", [("b",), ("c",), ("d",)])
    assert (cur.rowcount, cur.lastrowid) == (3, 4)
    cur.execute("UPDATE t SET name = upper(name) WHERE id > ?", [2])
    assert cur.rowcount == 2
    cur.execute("SELECT id, name FROM t ORDER BY id")
    assert [d[0] for d in cur.description] == ["id", "name"]
    assert all(len(d) == 7 for d in cur.description)
    assert cur.rowcount == -1
    assert cur.fetchone() == (1, "a")
    assert cur.fetchmany() == [(2, "b")]
    cur.arraysize = 5
    assert cur.fetchmany() == [(3, "C"), (4, "D")]
    assert cur.fetchone() is None and cur.fetchall() == []
    assert list(mem.execute("SELECT id FROM t WHERE id < 3 ORDER BY id")) == [(1,), (2,)]
    cur.execute("DELETE FROM t WHERE id = 4")
    assert cur.rowcount == 1
    cur.setinputsizes([None])
    cur.setoutputsize(10)
    cur.close()
    with pytest.raises(humemdb.ProgrammingError, match="closed cursor"):
        cur.fetchall()


def test_executemany_is_one_transaction(mem):
    mem.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
    with pytest.raises(humemdb.IntegrityError):
        mem.executemany("INSERT INTO t VALUES (?)", [(1,), (2,), (1,)])
    assert mem.execute("SELECT count(*) FROM t").fetchone() == (0,)


def test_executescript_and_one_statement_per_execute(mem):
    mem.executescript("CREATE TABLE a(x); BEGIN; INSERT INTO a VALUES (1); COMMIT;")
    assert mem.execute("SELECT x FROM a").fetchall() == [(1,)]
    with pytest.raises(humemdb.ProgrammingError, match="one statement"):
        mem.execute("SELECT 1; SELECT 2")


def test_errors_map_to_pep_249(mem):
    mem.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
    mem.execute("INSERT INTO t VALUES (1)")
    with pytest.raises(humemdb.IntegrityError, match="UNIQUE"):
        mem.execute("INSERT INTO t VALUES (1)")
    with pytest.raises(humemdb.OperationalError, match="no such table"):
        mem.execute("SELECT * FROM nope")
    with pytest.raises(humemdb.OperationalError, match="syntax error"):
        mem.execute("SELEC 1")
    with pytest.raises(humemdb.ProgrammingError):
        mem.execute("SELECT ?, ?", (1,))
    with pytest.raises(humemdb.ProgrammingError, match="qmark"):
        mem.execute("SELECT :x", {"x": 1})
    with pytest.raises(humemdb.ProgrammingError, match="Database::transaction|transaction"):
        mem.execute("BEGIN")
    # the failed BEGIN left nothing open
    assert not mem.in_transaction
    mem.execute("INSERT INTO t VALUES (2)")


def test_temp_tables_and_last_insert_rowid_read_the_same_on_a_file(path):
    for name in [":memory:", path]:
        conn = humemdb.connect(name)
        conn.execute("CREATE TEMP TABLE scratch(x INTEGER)")
        conn.execute("INSERT INTO scratch VALUES (7)")
        assert conn.execute("SELECT x FROM scratch").fetchall() == [(7,)]
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        conn.execute("INSERT INTO t VALUES (41)")
        assert conn.execute("SELECT last_insert_rowid()").fetchone() == (41,)
        conn.close()


def test_a_pragma_that_breaks_the_one_writer_is_refused(path):
    conn = humemdb.connect(path)
    with pytest.raises(humemdb.ProgrammingError, match="query_only"):
        conn.execute("PRAGMA query_only = ON")
    conn.execute("PRAGMA foreign_keys = OFF")
    assert conn.execute("SELECT foreign_keys FROM pragma_foreign_keys").fetchone() == (0,)
    conn.close()


@pytest.mark.parametrize("value", [["a", "b"], ("a", "b"), {"k": "v"}])
def test_a_list_or_map_for_a_placeholder_is_refused_with_the_fix(mem, value):
    """#544: a list was bound as JSON text, so `IN (?)` matched nothing and raised nothing."""
    mem.execute("CREATE TABLE t(key TEXT)")
    mem.execute("INSERT INTO t VALUES ('a'), ('b')")
    for sql in ("SELECT key FROM t WHERE key IN (?)", "SELECT ?"):
        with pytest.raises(humemdb.ProgrammingError, match=r"IN \(\?, \?, \?\).*json_each"):
            mem.execute(sql, (value,)).fetchall()
    with pytest.raises(humemdb.ProgrammingError, match="json_each"):
        mem.execute("INSERT INTO t VALUES (?)", (value,))


def test_one_placeholder_per_item_and_json_each_answer_an_in_list(mem):
    import json

    mem.execute("CREATE TABLE t(key TEXT)")
    mem.execute("INSERT INTO t VALUES ('a'), ('b'), ('c')")
    keys = ["a", "b"]
    marks = ", ".join("?" * len(keys))
    sql = f"SELECT key FROM t WHERE key IN ({marks}) ORDER BY key"
    assert mem.execute(sql, keys).fetchall() == [("a",), ("b",)]
    got = mem.execute(
        "SELECT key FROM t WHERE key IN (SELECT value FROM json_each(?)) ORDER BY key", (json.dumps(keys),)
    ).fetchall()
    assert got == [("a",), ("b",)]
