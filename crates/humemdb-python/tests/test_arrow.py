"""Arrow out of a cursor and a Cypher result (`__arrow_c_stream__`). The tests that read the
stream need pyarrow (`uv run --with pyarrow pytest`); without it they are skipped, and only the
first test runs."""

import contextlib
import datetime
import sys

import httpx2
import pytest

import humemdb
from humemdb.testing import server


def test_the_capsule_needs_no_pyarrow(mem):
    cur = mem.execute("SELECT 1 AS one")
    capsule = cur.__arrow_c_stream__()
    assert type(capsule).__name__ == "PyCapsule"
    assert "arrow_array_stream" in repr(capsule)
    assert cur.fetchall() == []  # the stream took the rows
    result = mem.cypher("RETURN 1 AS one")
    assert type(result.__arrow_c_stream__(None)).__name__ == "PyCapsule"
    assert len(result) == 1


@pytest.fixture
def pa():
    return pytest.importorskip("pyarrow")


@pytest.fixture
def typed(mem):
    mem.executescript(
        """
        CREATE TABLE t(i INTEGER, f REAL, s TEXT, b BLOB, n NUMERIC, x);
        INSERT INTO t VALUES (1, 1.5, 'a', x'00ff', 10, 1),
                             (NULL, 2, NULL, NULL, NULL, 'two'),
                             (3, NULL, 'c', x'', 2.5, x'41');
        """
    )
    return mem


def test_sql_columns_are_typed_by_their_stored_values(typed, pa):
    table = pa.table(typed.execute("SELECT i, f, s, b, n, i + f AS sum FROM t"))
    assert table.schema.types == [
        pa.int64(),
        pa.float64(),
        pa.string(),
        pa.binary(),
        pa.float64(),  # NUMERIC holding 10 and 2.5
        pa.float64(),
    ]
    assert table.column_names == ["i", "f", "s", "b", "n", "sum"]
    rows = typed.execute("SELECT i, f, s, b, n, i + f AS sum FROM t").fetchall()
    assert [tuple(r.values()) for r in table.to_pylist()] == rows


def test_a_mixed_column_is_text_or_binary(typed, pa):
    table = pa.table(typed.execute("SELECT x, CASE WHEN i = 1 THEN 1 ELSE 'b' END AS m FROM t"))
    # x holds 1, 'two', and a blob: binary, with text as UTF-8 and numbers in decimal
    assert table.column("x").type == pa.binary()
    assert table.column("x").to_pylist() == [b"1", b"two", b"A"]
    assert table.column("m").type == pa.string()
    assert table.column("m").to_pylist() == ["1", "b", "b"]


def test_an_empty_result_takes_the_declared_types(typed, pa):
    table = pa.table(typed.execute("SELECT i, f, s, b, n, x, 1 AS e FROM t WHERE 0"))
    assert table.num_rows == 0
    assert table.schema.types == [
        pa.int64(),
        pa.float64(),
        pa.string(),
        pa.binary(),
        pa.null(),  # NUMERIC
        pa.null(),  # no declared type
        pa.null(),  # an expression
    ]


def test_a_cursor_streams_the_rows_not_fetched_yet(typed, pa):
    cur = typed.execute("SELECT i FROM t ORDER BY rowid")
    assert cur.fetchone() == (1,)
    assert pa.table(cur).column("i").to_pylist() == [None, 3]
    assert cur.fetchall() == []
    assert pa.table(typed.execute("DELETE FROM t WHERE 0")).num_columns == 0


EVENTS = """
CREATE PROPERTY GRAPH g VERTEX TABLES (
    event LABEL Event PROPERTIES (
        name, size, score, CAST(day AS DATE) AS day,
        CAST(at AS TIMESTAMP WITH TIME ZONE) AS at,
        CAST(local AS TIMESTAMP) AS local
    )
)
"""


@pytest.fixture
def events():
    conn = humemdb.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, size INTEGER, score REAL,
                           day TEXT, at TEXT, local TEXT);
        INSERT INTO event VALUES
            (1, 'launch', 3, 0.5, '2026-01-01', '2026-01-01T09:30:00+00:00', '2026-01-01T09:30:00'),
            (2, 'review', NULL, 2, '2026-02-01', '2026-02-01T09:00:00+00:00', NULL);
        """
    )
    conn.execute(EVENTS)
    # a statement that groups by the temporal columns asks for their indexes first
    for _ in range(3):
        try:
            conn.cypher("MATCH (e:Event) RETURN DISTINCT e.day, e.at, e.local")
        except humemdb.NotSupportedError as e:
            conn.executescript(str(e).split("run: ", 1)[1])
    yield conn
    conn.close()


def test_cypher_columns_are_typed_by_the_compiled_query(events, pa):
    result = events.cypher(
        "MATCH (e:Event) RETURN e.name AS name, e.size AS size, e.score AS score, e.day AS day, "
        "e.at AS at, e.local AS local, collect(e.size) AS sizes ORDER BY name"
    )
    table = pa.table(result)
    assert table.schema.types == [
        pa.string(),
        pa.int64(),
        pa.float64(),
        pa.date32(),
        pa.timestamp("us", tz="UTC"),
        pa.timestamp("us"),
        pa.list_(pa.int64()),
    ]
    # a zoned timestamp read back as UTC without a zone: pyarrow needs tzdata for the zone on
    # Windows, which is not this test's subject
    at = table.column("at").cast(pa.timestamp("us")).to_pylist()
    assert at == [datetime.datetime(2026, 1, 1, 9, 30), datetime.datetime(2026, 2, 1, 9, 0)]
    assert table.drop_columns(["at"]).to_pylist() == [
        {
            "name": "launch",
            "size": 3,
            "score": 0.5,
            "day": datetime.date(2026, 1, 1),
            "local": datetime.datetime(2026, 1, 1, 9, 30),
            "sizes": [3],
        },
        {
            "name": "review",
            "size": None,
            "score": 2.0,
            "day": datetime.date(2026, 2, 1),
            "local": None,
            "sizes": [],
        },
    ]
    # the stream can be read again, and the records still work after it
    assert pa.table(result).equals(table)
    assert [r["name"] for r in result] == ["launch", "review"]


def test_cypher_maps_and_nodes_are_json_text(events, pa):
    import json

    result = events.cypher("MATCH (e:Event) WHERE e.name = 'launch' RETURN e, e {.name} AS m")
    table = pa.table(result)
    assert table.schema.types == [pa.string(), pa.string()]
    node, m = table.to_pylist()[0].values()
    assert json.loads(m) == {"name": "launch"}
    assert json.loads(node)["name"] == "launch"


def test_polars_reads_a_result():
    pl = pytest.importorskip("polars")
    conn = humemdb.connect(":memory:")
    conn.executescript(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'y');"
    )
    frame = pl.DataFrame(conn.execute("SELECT a, b FROM t ORDER BY a"))
    assert frame.to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
    # from_arrow reads a stream as one struct column
    rows = pl.from_arrow(conn.execute("SELECT a, b FROM t ORDER BY a"))
    assert rows.struct.unnest().to_dicts() == frame.to_dicts()
    frame = pl.DataFrame(conn.cypher("MATCH (n:t) RETURN n.a AS a ORDER BY a"))
    assert frame["a"].to_list() == [1, 2]
    conn.close()


def test_a_failed_stream_keeps_the_rows(pa):
    """`pa.table(cursor)` on a closed connection raises, and the cursor still has its rows."""
    conn = humemdb.connect(":memory:")
    conn.execute("CREATE TABLE t(a INTEGER)")
    conn.execute("INSERT INTO t VALUES (1), (2)")
    cur = conn.execute("SELECT a FROM t ORDER BY a")
    conn.close()
    with pytest.raises(humemdb.Error):
        pa.table(cur)
    assert cur.fetchall() == [(1,), (2,)]


def test_a_vector_column_with_no_vectors_is_binary(mem, pa):
    mem.cypher("CREATE NODE TABLE note(id INT64, e BLOB, PRIMARY KEY (id))")
    mem.cypher("CREATE VECTOR INDEX note_e IF NOT EXISTS FOR (n:note) ON n.e")
    query = "MATCH (n:note) RETURN n.e AS e"
    assert pa.table(mem.cypher(query)).schema.field("e").type == pa.binary()  # no rows
    mem.cypher("CREATE (:note {id: 1})")
    table = pa.table(mem.cypher(query))  # a row with a null
    assert table.schema.field("e").type == pa.binary()
    mem.import_arrow(table, table="copy")
    mem.import_arrow(pa.table({"e": pa.array([b"\0\0\x80?"], pa.binary())}), table="copy")
    assert mem.execute("SELECT count(e) FROM copy").fetchone()[0] == 1


def test_read_arrow_requires_pyarrow_only_when_called(mem, monkeypatch):
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    with pytest.raises(humemdb.NotSupportedError, match="read_arrow") as e:
        mem.read_arrow("SELECT 1")
    assert e.value.code == "refused" and "pyarrow" in e.value.fix
    assert mem.read("SELECT 1").fetchone() == (1,)


def test_embedded_read_arrow_refuses_writes_and_partial_results(mem, pa):
    mem.execute("CREATE TABLE t(id INTEGER)")
    with pytest.raises(humemdb.ProgrammingError) as e:
        mem.read_arrow("INSERT INTO t VALUES (1) RETURNING id")
    assert e.value.code == "read_only"
    assert mem.read_arrow("SELECT count(*) FROM t").column(0).to_pylist() == [0]
    for sql, limits in [
        ("SELECT 1 UNION ALL SELECT 2", {"max_rows": 1}),
        ("SELECT zeroblob(1024)", {"max_bytes": 128}),
    ]:
        with humemdb.limits(**limits), pytest.raises(humemdb.DataError) as e:
            mem.read_arrow(sql)
        assert e.value.code == "too_large"


def test_binary_read_matches_embedded(tmp_path):
    pa = pytest.importorskip("pyarrow")
    path = tmp_path / "m.db"
    sql = "SELECT id, a, v, ? AS payload, NULL AS missing FROM t ORDER BY id"
    params = [bytes(range(256)) * 1024]
    with contextlib.closing(humemdb.connect(path)) as local:
        local.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a, v vector(2))")
        local.execute("INSERT INTO t VALUES (1, 'é', x'0000803f00000040'), (2, NULL, NULL)")
        expected = local.read_arrow(sql, params)
        assert expected.equals(pa.table(local.read(sql, params)))
        assert local.read_arrow(" -- nothing").equals(pa.table({}))
    with server(path) as running, contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
        assert conn.read_arrow(sql, params).equals(expected)
        for blank in ("", "  -- nothing\n", "\ufeff /* comment */"):
            assert conn.read_arrow(blank).equals(pa.table({}))
        assert conn.read_arrow("SELECT id FROM t WHERE 0").num_rows == 0
        assert conn.read_arrow("SELECT x'' AS b, NULL AS n").to_pylist() == [{"b": b"", "n": None}]
        assert conn.read("SELECT v FROM t ORDER BY id").fetchall() == [(b"\0\0\x80?\0\0\0@",), (None,)]


def test_binary_read_never_writes_and_refuses_partial_results(tmp_path):
    pytest.importorskip("pyarrow")
    with server(tmp_path / "m.db", "--row-limit", "1", "--answer-limit", "128") as running:
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            conn.execute("CREATE TABLE t(id INTEGER)")
            with pytest.raises(humemdb.ProgrammingError) as e:
                conn.read_arrow("INSERT INTO t VALUES (1) RETURNING id")
            assert e.value.code == "read_only"
            assert "/v1/sql" in e.value.fix and "execute" in e.value.fix
            assert conn.read_arrow("SELECT count(*) FROM t").column(0).to_pylist() == [0]
            for sql in ("SELECT 1 UNION ALL SELECT 2", "SELECT zeroblob(1024)"):
                with pytest.raises(humemdb.DataError) as e:
                    conn.read_arrow(sql)
                assert e.value.code == "too_large"


def test_binary_read_never_retries_a_broken_answer(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    calls = []

    def broken(request):
        calls.append(request)
        return httpx2.Response(200, headers={"content-type": "application/vnd.apache.arrow.stream"}, content=b"bad")

    with server(tmp_path / "m.db") as running:
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            monkeypatch.setattr(conn._http, "send", broken)
            with pytest.raises(humemdb.InterfaceError, match="missing end marker"):
                conn.read_arrow("SELECT 1")
    assert len(calls) == 1


def test_read_arrow_uses_only_the_read_snapshot(path, pa):
    with contextlib.closing(humemdb.connect(path)) as writer, contextlib.closing(humemdb.connect(path)) as reader:
        writer.execute("CREATE TABLE t(id INTEGER)")
        with writer.transaction():
            assert reader.read_arrow("/* report */ SELECT 1 AS n").to_pylist() == [{"n": 1}]
            assert reader.read_arrow("SELECT id FROM t").schema.types == [pa.null()]
