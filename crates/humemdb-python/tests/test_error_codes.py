"""Every exception carries a stable code, and the advice apart (#999)."""

import pytest

import humemdb


@pytest.fixture
def conn():
    conn = humemdb.connect(":memory:")
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n TEXT)")
    conn.execute("INSERT INTO t VALUES (1, 'a')")
    yield conn
    conn.close()


@pytest.mark.parametrize(
    ("sql", "exception", "code"),
    [
        ("SELEC 1", humemdb.OperationalError, "syntax"),
        ("SELECT * FROM missing", humemdb.OperationalError, "invalid"),
        ("INSERT INTO t VALUES (1, 'b')", humemdb.IntegrityError, "constraint"),
        ("PRAGMA query_only = ON", humemdb.ProgrammingError, "misuse"),
    ],
)
def test_code(conn, sql, exception, code):
    with pytest.raises(exception) as raised:
        conn.execute(sql)
    assert raised.value.code == code
    assert raised.value.neo4j_code is None


def test_advice_is_a_field_and_in_the_message(conn):
    with pytest.raises(humemdb.ProgrammingError) as raised:
        conn.execute("PRAGMA query_only = ON")
    assert "leave it off" in raised.value.fix
    assert raised.value.fix in str(raised.value)
    with pytest.raises(humemdb.NotSupportedError) as raised:
        conn.cypher("MATCH (n:t) SET n:other")
    assert raised.value.code == "refused"
    assert raised.value.fix in str(raised.value)


def test_advice_that_the_binding_gives(conn):
    with pytest.raises(humemdb.ProgrammingError) as raised:
        conn.execute("SELECT 1; SELECT 2")
    assert (raised.value.code, raised.value.fix) == ("misuse", "run a script with executescript()")
    assert raised.value.fix in str(raised.value)
    with pytest.raises(humemdb.OperationalError) as raised:
        humemdb.connect("file:x.db")
    assert raised.value.code == "open"
    assert raised.value.fix.startswith("pass the plain path")
    assert raised.value.fix in str(raised.value)


def test_an_error_of_the_binding_has_a_code_too():
    conn = humemdb.connect(":memory:")
    conn.close()
    with pytest.raises(humemdb.ProgrammingError) as raised:
        conn.execute("SELECT 1")
    assert (raised.value.code, raised.value.fix) == ("misuse", None)


@pytest.mark.parametrize(
    "call, fix",
    [
        (lambda c: c.rollback(), "Open a transaction first"),
        (
            lambda c: c.execute("SELECT ?", [pytest.importorskip("numpy").complex64(1j)]),
            "pass its real and imaginary parts",
        ),
        (lambda c: c.execute("SELECT ?", [object()]), "pass None, bool"),
        (lambda c: c.cypher("RETURN 1", "a"), "write name="),
        (lambda c: c.cypher("RETURN abs('x')"), "convert it"),
        (lambda c: c.execute("SELECT vector_distance('[1]', '[1]', 'bad')"), "use 'cosine'"),
        (lambda _: humemdb.limits(timeout=-1), "pass a number of seconds"),
        (lambda _: humemdb.connect(":memory:", durability="x"), 'write "relaxed"'),
    ],
)
def test_advice_of_every_kind_ends_the_message(conn, call, fix):
    with pytest.raises(humemdb.Error) as raised:
        call(conn)
    assert raised.value.fix.startswith(fix)
    assert str(raised.value).endswith(raised.value.fix)


def test_advice_of_a_float32_buffer(conn):
    array = pytest.importorskip("numpy").zeros(2, dtype="float64")
    with pytest.raises(humemdb.ProgrammingError) as raised:
        conn.execute("SELECT ?", [array])
    assert raised.value.fix == (
        'pass `array.astype("float32")`, or bytes for a blob '
        "(int8 and uint8 data: `array.tobytes()` to vector_int8(?) or vector_uint8(?))"
    )
