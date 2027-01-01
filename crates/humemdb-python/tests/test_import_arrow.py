"""`Connection.import_arrow` (#943): the rows of an object with `__arrow_c_stream__` into a table,
documents, graph nodes, or graph relationships, and float32 arrays inside `UNWIND $rows`. The
tests that make Arrow data need pyarrow (`uv run --with pyarrow pytest`); without it they are
skipped."""

import array
import contextlib
import datetime
import decimal
import enum
import struct
import subprocess
import sys
import textwrap

import httpx2
import pytest

import humemdb
from humemdb.testing import server


@pytest.fixture
def pa():
    return pytest.importorskip("pyarrow")


@pytest.fixture
def conn(path, request):
    if getattr(request, "param", "file") == "url":
        with server(path) as running, contextlib.closing(humemdb.connect(running.url, token=running.token)) as c:
            yield c
    else:
        with contextlib.closing(humemdb.connect(str(path))) as c:
            yield c


both = pytest.mark.parametrize("conn", ["file", "url"], indirect=True)


def count(c, table):
    return c.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def tables(c):
    return {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def floats(*xs):
    return struct.pack(f"{len(xs)}f", *xs)


@both
def test_arrow_uses_the_string_value_of_an_enum(conn, pa):
    class Label(str, enum.Enum):
        PERSON = "person"

    assert conn.import_arrow(pa.table({"id": [1]}), node=Label.PERSON, key="id").name == "person"


@both
def test_every_type_and_its_null_is_stored(conn, pa):
    utc = datetime.timezone.utc
    seoul = datetime.timezone(datetime.timedelta(hours=9))
    moment = datetime.datetime(2026, 1, 31, 9, 30, 0, 5)
    cases = {
        # name: (type, value, what SQLite holds, the declared type)
        "i8": (pa.int8(), -8, -8, "INTEGER"),
        "i16": (pa.int16(), -16, -16, "INTEGER"),
        "i32": (pa.int32(), -32, -32, "INTEGER"),
        "i64": (pa.int64(), -(2**63), -(2**63), "INTEGER"),
        "u8": (pa.uint8(), 8, 8, "INTEGER"),
        "u16": (pa.uint16(), 16, 16, "INTEGER"),
        "u32": (pa.uint32(), 2**32 - 1, 2**32 - 1, "INTEGER"),
        "u64": (pa.uint64(), 2**63 - 1, 2**63 - 1, "INTEGER"),
        "f32": (pa.float32(), 0.5, 0.5, "REAL"),
        "f64": (pa.float64(), 0.1, 0.1, "REAL"),
        "flag": (pa.bool_(), True, 1, "BOOLEAN"),
        "s": (pa.string(), "é", "é", "TEXT"),
        "large": (pa.large_string(), "", "", "TEXT"),
        "view": (pa.string_view(), "longer than the twelve bytes of a view", None, "TEXT"),
        "words": (pa.dictionary(pa.int32(), pa.string()), "a", "a", "TEXT"),
        "b": (pa.binary(), b"\x00\xff", b"\x00\xff", "BLOB"),
        "large_b": (pa.large_binary(), b"x", b"x", "BLOB"),
        "view_b": (pa.binary_view(), b"y", b"y", "BLOB"),
        "fixed_b": (pa.binary(2), b"ab", b"ab", "BLOB"),
        "day": (pa.date32(), datetime.date(1969, 12, 31), "1969-12-31", "TEXT"),
        "day64": (pa.date64(), datetime.date(2026, 1, 31), "2026-01-31", "TEXT"),
        "local": (pa.timestamp("us"), moment, "2026-01-31T09:30:00.000005", "TEXT"),
        "local_s": (pa.timestamp("s"), moment.replace(microsecond=0), "2026-01-31T09:30:00", "TEXT"),
        "local_ms": (
            pa.timestamp("ms"),
            moment.replace(microsecond=7000),
            "2026-01-31T09:30:00.007000",
            "TEXT",
        ),
        "local_ns": (pa.timestamp("ns"), moment, "2026-01-31T09:30:00.000005", "TEXT"),
        "utc": (pa.timestamp("us", tz="UTC"), moment.replace(tzinfo=utc), "2026-01-31T09:30:00.000005+00:00", "TEXT"),
        "zoned": (
            pa.timestamp("s", tz="Asia/Seoul"),
            datetime.datetime(2026, 1, 1, 9, tzinfo=seoul),
            "2026-01-01T00:00:00+00:00",
            "TEXT",
        ),
        "v": (pa.list_(pa.float32(), 2), [0.5, -1.0], floats(0.5, -1.0), "BLOB"),
        "nothing": (pa.null(), None, None, "TEXT"),
    }
    data = pa.table({name: pa.array([value, None], type=ty) for name, (ty, value, _, _) in cases.items()})
    done = conn.import_arrow(data, table="t")
    assert (done.rows, done.created, done.skipped) == (2, True, 0)
    assert done.columns == [(name, decl) for name, (_, _, _, decl) in cases.items()]
    full, empty = conn.execute("SELECT * FROM t ORDER BY rowid").fetchall()
    for got, (name, (_, value, stored, _)) in zip(full, cases.items(), strict=True):
        assert got == (value if name == "view" else stored), name
    assert empty == (None,) * len(cases)


@both
def test_dates_and_datetimes_of_a_node_label_are_cypher_dates(conn, pa):
    utc = datetime.timezone.utc
    day = datetime.date(2026, 1, 31)
    at = datetime.datetime(2026, 1, 31, 9, 30, tzinfo=utc)
    local = at.replace(tzinfo=None)
    data = pa.table(
        {
            "id": [1],
            "day": pa.array([day]),
            "at": pa.array([at], pa.timestamp("us", tz="UTC")),
            "local": pa.array([local], pa.timestamp("us")),
            "raw": pa.array([b"\x01"]),
        }
    )
    done = conn.import_arrow(data, node="Event", key="id")
    assert "day" in done.statement and "DATE" in done.statement and "TIMESTAMPTZ" in done.statement
    row = conn.cypher("MATCH (e:Event) RETURN e.day AS day, e.at AS at, e.local AS local, e.raw AS raw").data()
    assert row == [{"day": day, "at": at, "local": local, "raw": b"\x01"}]


@both
def test_a_stream_of_several_batches_and_a_sliced_batch(conn, pa):
    schema = pa.schema([("id", pa.int64()), ("name", pa.string()), ("v", pa.list_(pa.float32(), 2))])

    def batch(start, n):
        ids = range(start, start + n)
        return pa.record_batch(
            [list(ids), [f"n{i}" for i in ids], [[i, i] for i in ids]],
            schema=schema,
        )

    # more rows than one chunk of the import, in batches that do not end where its chunks do
    reader = pa.RecordBatchReader.from_batches(schema, (batch(i * 7000, 7000) for i in range(4)))
    assert conn.import_arrow(reader, table="t", key="id").rows == 28_000
    assert conn.execute("SELECT count(*), sum(id) FROM t").fetchone() == (28_000, sum(range(28_000)))

    sliced = batch(100_000, 20).slice(5, 3)
    reader = pa.RecordBatchReader.from_batches(schema, [sliced, batch(200_000, 0), batch(300_000, 10).slice(9)])
    assert conn.import_arrow(reader, table="t").rows == 4
    got = conn.execute("SELECT id, name, v FROM t WHERE id >= 100000 ORDER BY id").fetchall()
    assert got == [(i, f"n{i}", floats(i, i)) for i in (100_005, 100_006, 100_007, 300_009)]


@both
def test_an_error_in_a_late_batch_rolls_everything_back(conn, pa):
    schema = pa.schema([("id", pa.int64())])
    good = [pa.record_batch([list(range(i, i + 8000))], schema=schema) for i in (0, 8000, 16000)]
    bad = pa.record_batch([[24000, 3]], schema=schema)
    reader = pa.RecordBatchReader.from_batches(schema, [*good, bad])
    with pytest.raises(humemdb.DataError, match="row 24002: .*UNIQUE"):
        conn.import_arrow(reader, table="t", key="id")
    assert "t" not in tables(conn)
    if hasattr(conn, "url"):
        return

    conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY)")
    with conn.transaction():
        conn.execute("INSERT INTO u VALUES (-1)")
        with pytest.raises(humemdb.DataError, match="row 24002"):
            conn.import_arrow(pa.RecordBatchReader.from_batches(schema, [*good, bad]), table="u")
        conn.import_arrow(pa.table({"id": [-2]}), table="u")
    assert conn.execute("SELECT id FROM u ORDER BY id").fetchall() == [(-2,), (-1,)]


@both
def test_a_stream_that_raises_keeps_nothing(conn, pa):
    schema = pa.schema([("id", pa.int64())])

    def batches():
        yield pa.record_batch([list(range(20_000))], schema=schema)
        raise RuntimeError("the source broke")

    with pytest.raises(humemdb.DataError, match="failed after row 20000: .*the source broke"):
        conn.import_arrow(pa.RecordBatchReader.from_batches(schema, batches()), table="t")
    assert "t" not in tables(conn)
    assert not conn.in_transaction


@both
def test_a_ctrl_c_in_the_stream_is_a_keyboard_interrupt(conn, pa):
    schema = pa.schema([("id", pa.int64())])

    def batches():
        yield pa.record_batch([[1]], schema=schema)
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        conn.import_arrow(pa.RecordBatchReader.from_batches(schema, batches()), table="t")
    assert "t" not in tables(conn)


def test_a_stream_cannot_use_the_connection_inside_its_block(conn, pa):
    schema = pa.schema([("id", pa.int64())])

    def batches():
        assert conn.in_transaction
        conn.execute("SELECT 1")
        yield pa.record_batch([[1]], schema=schema)

    with conn.transaction():
        with pytest.raises(humemdb.DataError, match="cannot use the connection inside its transaction block"):
            conn.import_arrow(pa.RecordBatchReader.from_batches(schema, batches()), table="t")
        # nor through the stream of an import into another connection
        other = humemdb.connect(":memory:")

        def inner():
            conn.execute("SELECT 1")
            yield pa.record_batch([[1]], schema=schema)

        def outer():
            with other.transaction():
                other.import_arrow(pa.RecordBatchReader.from_batches(schema, inner()), table="t")
            yield pa.record_batch([[1]], schema=schema)

        with pytest.raises(humemdb.DataError, match="cannot use the connection"):
            conn.import_arrow(pa.RecordBatchReader.from_batches(schema, outer()), table="t")
        other.close()
        assert conn.execute("SELECT 1").fetchone() == (1,)


@pytest.mark.parametrize(
    "make",
    [
        lambda pa: pa.array([decimal.Decimal("1.5")]),
        lambda pa: pa.array([{"a": 1}]),
        lambda pa: pa.array([[1.0, 2.0]]),
        lambda pa: pa.array([[1.0]], pa.list_(pa.float64(), 1)),
        lambda pa: pa.array([datetime.timedelta(1)]),
        lambda pa: pa.array([datetime.time(1)]),
        lambda pa: pa.array([1]).dictionary_encode(),
    ],
    ids=["decimal", "struct", "list", "float64-vector", "duration", "time", "dictionary-of-int"],
)
@both
def test_another_type_is_refused_with_the_column_name(conn, pa, make):
    data = pa.table({"id": [1], "odd": make(pa)})
    with pytest.raises(humemdb.ProgrammingError, match="column odd: import_arrow does not take"):
        conn.import_arrow(data, table="t")
    assert "t" not in tables(conn)


@pytest.mark.parametrize(
    ("make", "message"),
    [
        (lambda pa: pa.array([2**63], pa.uint64()), "outside 64 bits"),
        (lambda pa: pa.array([1], pa.timestamp("ns")), "nanoseconds"),
        (lambda pa: pa.array([[1.0, None]], pa.list_(pa.float32(), 2)), "cannot hold a null"),
        (lambda pa: pa.array([[1.0, float("nan")]], pa.list_(pa.float32(), 2)), "cannot hold NaN"),
        (lambda pa: pa.array([2**30], pa.date32()), "out of range|outside 0 to 9999"),
    ],
)
@both
def test_a_value_that_cannot_be_stored_names_its_row_and_column(conn, pa, make, message):
    with pytest.raises(humemdb.DataError, match=f"row 1: column odd: .*({message})"):
        conn.import_arrow(pa.table({"odd": make(pa)}), table="t")
    assert "t" not in tables(conn)


@both
def test_an_existing_table_keeps_its_types_and_on_conflict(conn, pa):
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n REAL, s TEXT, note TEXT DEFAULT 'kept')")
    assert conn.import_arrow(pa.table({"id": [1], "n": [2], "s": [1.5]}), table="t").created is False
    assert conn.execute("SELECT * FROM t").fetchall() == [(1, 2.0, "1.5", "kept")]
    again = pa.table({"id": [1, 2], "n": [9, 9]})
    with pytest.raises(humemdb.DataError, match="row 1: .*UNIQUE"):
        conn.import_arrow(again, table="t")
    done = conn.import_arrow(again, table="t", on_conflict="ignore")
    assert (done.rows, done.skipped) == (2, 1)
    conn.import_arrow(again, table="t", on_conflict="replace")
    assert conn.execute("SELECT id, n, s FROM t ORDER BY id").fetchall() == [(1, 9.0, "1.5"), (2, 9.0, None)]
    with pytest.raises(humemdb.ProgrammingError, match="no column extra.*leave the column out of the data"):
        conn.import_arrow(pa.table({"id": [3], "extra": [1]}), table="t")
    with pytest.raises(humemdb.DataError, match="column n: bytes and vectors go into a BLOB column"):
        conn.import_arrow(pa.table({"id": [3], "n": [b"x"]}), table="t")
    with pytest.raises(humemdb.DataError, match="column id: a key cannot be empty"):
        conn.import_arrow(pa.table({"id": pa.array([None], pa.int64())}), table="t")
    conn.execute("CREATE TABLE r(id REAL PRIMARY KEY)")
    with pytest.raises(humemdb.DataError, match="column id: a key cannot be empty"):
        conn.import_arrow(pa.table({"id": [float("nan")]}), table="r")


@both
def test_a_document_may_have_more_keys_than_a_table_has_columns(conn, pa):
    wide = pa.table({f"k{i}": [i] for i in range(2001)})
    assert conn.import_arrow(wide, documents="d").rows == 1
    with pytest.raises(humemdb.DataError, match="more than 2000"):
        conn.import_arrow(wide, table="t")


@both
def test_documents_and_a_graph_with_vectors(conn, pa):
    docs = pa.table(
        {
            "user": pa.array(["u1", None]),
            "at": pa.array([datetime.date(2026, 1, 1), None]),
            "v": pa.array([[0.5, 1.0], None], pa.list_(pa.float32(), 2)),
        }
    )
    assert conn.import_arrow(docs, documents="visit").rows == 2
    assert conn.execute("SELECT doc FROM visit ORDER BY id").fetchall() == [
        ('{"at":"2026-01-01","user":"u1","v":[0.5,1.0]}',),
        ('{"at":null,"user":null,"v":null}',),
    ]
    with pytest.raises(humemdb.DataError, match="column b: a document cannot hold bytes"):
        conn.import_arrow(pa.table({"b": [b"x"]}), documents="other")

    people = pa.table(
        {"id": [1, 2], "name": ["Ada", "Grace"], "e": pa.array([[1, 0], [0, 1]], pa.list_(pa.float32(), 2))}
    )
    conn.import_arrow(people, node="person", key="id")
    conn.import_arrow(
        pa.table({"a": [1], "b": [2], "since": [2020]}),
        relationship="knows",
        source="person",
        target="person",
        source_key="a",
        target_key="b",
    )
    assert conn.cypher("MATCH (a:person)-[k:knows]->(b) RETURN a.name, k.since, b.name").data() == [
        {"a.name": "Ada", "k.since": 2020, "b.name": "Grace"}
    ]
    with pytest.raises(humemdb.DataError, match="row 1: the target of knows is person id 9"):
        conn.import_arrow(pa.table({"src": [1], "dst": [9]}), relationship="knows")
    conn.cypher("CREATE VECTOR INDEX person_e IF NOT EXISTS FOR (n:person) ON n.e")
    nearest = conn.cypher(
        "CALL db.index.vector.queryNodes('person_e', 1, $q) YIELD node RETURN node.name AS name",
        q=array.array("f", [0, 1]),
    )
    assert nearest.data() == [{"name": "Grace"}]


@both
def test_the_calls_that_are_wrong(conn, pa):
    data = pa.table({"id": [1]})
    with pytest.raises(humemdb.ProgrammingError, match="exactly one"):
        conn.import_arrow(data)
    with pytest.raises(humemdb.ProgrammingError, match="key="):
        conn.import_arrow(data, documents="d", key="id")
    with pytest.raises(humemdb.ProgrammingError, match="on_conflict"):
        conn.import_arrow(data, table="t", on_conflict="merge")
    with pytest.raises(humemdb.DataError, match="repeated column name `id`"):
        conn.import_arrow(pa.table([[1], [2]], names=["id", "id"]), table="t")


def test_upload_slices_wide_and_large_arrow_batches(pa):
    from humemdb._client import _arrow_batches, _arrow_schema

    booleans = pa.record_batch([pa.nulls(1_000_000, pa.bool_())] * 9, names=[f"f{i}" for i in range(9)])
    binary = pa.record_batch([pa.array([b"t" * 1024] * 34000)], names=["v"])
    for batch in (booleans, binary):
        parts = list(_arrow_batches(pa, batch, _arrow_schema(pa, batch.schema)))
        assert len(parts) > 1
        assert sum(part.num_rows for part in parts) == batch.num_rows
        assert all(part.num_rows * part.num_columns <= 8 << 20 and part.nbytes <= 32 << 20 for part in parts)


@pytest.mark.parametrize("kind", ["string_view", "binary_view"])
def test_a_sliced_view_sends_only_its_own_bytes(pa, kind):
    from humemdb._client import _arrow_batches, _arrow_schema

    value = "t" * 128
    batch = pa.record_batch([pa.array([value] * 100, type=getattr(pa, kind)()).slice(0, 1)], names=["v"])
    (part,) = _arrow_batches(pa, batch, _arrow_schema(pa, batch.schema))
    assert part.nbytes < 200


def test_large_first_rows_do_not_split_the_rest_into_single_rows(pa):
    from humemdb._client import _arrow_batches, _arrow_schema

    data = pa.array([b"a" * (16 << 20), b"b" * (16 << 20)] + [b"x"] * 500)
    batch = pa.record_batch([data], names=["v"])
    parts = list(_arrow_batches(pa, batch, _arrow_schema(pa, batch.schema)))
    assert len(parts) < 10
    assert sum(part.num_rows for part in parts) == batch.num_rows


def test_arrow_batch_limits_include_tensor_storage_and_exclude_dictionary_messages(pa):
    from humemdb._client import _arrow_batches, _arrow_schema

    ty = pa.fixed_shape_tensor(pa.float32(), [2])
    tensor = pa.ExtensionArray.from_storage(ty, pa.nulls(3_500_000, type=ty.storage_type))
    batch = pa.record_batch([tensor], names=["v"])
    parts = list(_arrow_batches(pa, batch, _arrow_schema(pa, batch.schema)))
    assert len(parts) > 1
    assert all(part.num_rows * 3 <= 8 << 20 for part in parts)

    words = pa.DictionaryArray.from_arrays(pa.array([0, 0]), pa.array(["x" * (16 << 20)]))
    batch = pa.record_batch([words, words], names=["a", "b"])
    assert len(list(_arrow_batches(pa, batch, _arrow_schema(pa, batch.schema)))) == 1


@pytest.mark.parametrize("conn", ["url"], indirect=True)
@pytest.mark.parametrize("fail", [False, True])
def test_arrow_upload_sends_batches_before_reading_the_next(conn, pa, monkeypatch, fail):
    first = pa.record_batch({"id": [1], "value": ["x" * 100_000]})
    sent = 0
    send = conn._http.send

    def observe(request, **kwargs):
        if request.url.path == "/v1/import":
            assert request.headers["Transfer-Encoding"] == "chunked"
            stream = request.stream

            class Observed(httpx2.SyncByteStream):
                def __iter__(self):
                    nonlocal sent
                    for chunk in stream:
                        assert len(chunk) <= 65536
                        sent += len(chunk)
                        yield chunk

            request.stream = Observed()
        return send(request, **kwargs)

    def batches():
        yield first
        assert sent >= 100_000
        if fail:
            raise ValueError("producer failed")
        yield pa.record_batch({"id": [2], "value": ["y"]})

    monkeypatch.setattr(conn._http, "send", observe)
    reader = pa.RecordBatchReader.from_batches(first.schema, batches())
    if fail:
        with pytest.raises(humemdb.DataError, match="after row 1: .*producer failed"):
            conn.import_arrow(reader, table="t", key="id")
        assert "t" not in tables(conn)
    else:
        assert conn.import_arrow(reader, table="t", key="id").rows == 2
        assert conn.execute("SELECT id, length(value) FROM t ORDER BY id").fetchall() == [(1, 100_000), (2, 1)]


def test_arrow_upload_over_the_request_limit_keeps_nothing(path, pa):
    batch = pa.record_batch({"id": [1], "value": ["x" * 512]})
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch, batch])
    with server(path, "--request-limit", "1024") as running:
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            # A server rejecting an unfinished chunked request can close the socket before
            # the client receives its 413. Neither outcome may leave partial data.
            with pytest.raises((humemdb.DataError, humemdb.OperationalError)) as error:
                conn.import_arrow(reader, table="t")
            if isinstance(error.value, humemdb.OperationalError):
                assert error.value.code == "io" and "--request-limit" in error.value.fix
            else:
                assert error.value.code == "too_large"
            assert "t" not in tables(conn)
            assert conn.import_arrow(batch, table="t").rows == 1


def test_the_server_imports_nulls_without_unused_schema_metadata(path, pa):
    data = pa.table({"a": pa.nulls(3)}).replace_schema_metadata({"unused": "x" * (1 << 20)})
    with server(path) as running, contextlib.closing(humemdb.connect(running.url, token=running.token)) as c:
        assert c.import_arrow(data, table="t").rows == 3
        assert c.execute("SELECT a FROM t").fetchall() == [(None,)] * 3


def test_a_server_cursor_keeps_its_own_error(path, pa):
    with server(path) as running, contextlib.closing(humemdb.connect(running.url, token=running.token)) as c:
        with pytest.raises(humemdb.NotSupportedError, match="fetchall"):
            c.import_arrow(c.execute("SELECT 1 AS id"), table="t")


def test_the_server_needs_a_complete_uncompressed_arrow_stream(path, pa):
    data = pa.table({"id": [1, 2]})

    def encode(compression):
        sink = pa.BufferOutputStream()
        options = pa.ipc.IpcWriteOptions(compression=compression)
        with pa.ipc.new_stream(sink, data.schema, options=options) as stream:
            stream.write_table(data)
        return sink.getvalue().to_pybytes()

    complete = encode(None)
    with server(path) as running:
        headers = {"Authorization": f"Bearer {running.token}"}
        url = running.url + "/v1/import?format=arrow&table=t&key=id"
        for body in (complete[:-8], complete + b"extra", encode("zstd")):
            answer = httpx2.post(url, headers=headers, content=body)
            assert answer.status_code == 400
            assert answer.json()["error"]["code"] == "data"
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            assert "t" not in tables(conn)
            assert conn.import_arrow(data, table="t", key="id").rows == 2


def test_an_object_without_the_stream_is_refused(conn):
    with pytest.raises(humemdb.ProgrammingError, match="__arrow_c_stream__.*not list"):
        conn.import_arrow([(1,)], table="t")


def test_a_polars_frame(conn):
    pl = pytest.importorskip("polars")
    frame = pl.DataFrame(
        {
            "id": [1, 2],
            "c": pl.Series(["x", "y"], dtype=pl.Categorical),
            "v": pl.Series([[1, 2], [3, 4]], dtype=pl.Array(pl.Float32, 2)),
        }
    )
    assert conn.import_arrow(frame, table="t", key="id").rows == 2
    assert conn.execute("SELECT c, v FROM t ORDER BY id").fetchall() == [("x", floats(1, 2)), ("y", floats(3, 4))]


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads /proc")
def test_peak_memory_does_not_grow_with_the_rows(tmp_path, pa):
    script = textwrap.dedent(
        """
        import sys, humemdb, pyarrow as pa
        def kb(k):
            return int(next(l for l in open('/proc/self/status') if l.startswith(k)).split()[1])
        schema = pa.schema([("id", pa.int64()), ("s", pa.string())])
        def batches(n):
            for start in range(0, n, 10_000):
                ids = range(start, start + 10_000)
                yield pa.record_batch([list(ids), [f"value of row {i} " * 8 for i in ids]], schema=schema)
        c = humemdb.connect(sys.argv[1])
        c.import_arrow(pa.RecordBatchReader.from_batches(schema, batches(10_000)), table="warm", key="id")
        open('/proc/self/clear_refs', 'w').write('5')
        base = kb('VmRSS')
        reader = pa.RecordBatchReader.from_batches(schema, batches(int(sys.argv[2])))
        done = c.import_arrow(reader, table="t", key="id")
        print((kb('VmHWM') - base) / 1024, done.rows)
        """
    )
    peaks = {}
    for n in (200_000, 800_000):
        out = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path / f"db{n}.db"), str(n)],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.split()
        assert int(out[1]) == n
        peaks[n] = float(out[0])
    # the larger one has about 90 MiB more text; the peak itself differs by platform (60 MiB on ARM Linux)
    assert peaks[800_000] < peaks[200_000] + 25 and peaks[800_000] < 120, peaks


# --- float32 arrays inside the rows of UNWIND (no pyarrow needed)


def vector(*xs):
    return array.array("f", xs)


@pytest.mark.parametrize("indexed", [False, True], ids=["no-index", "vector-index"])
def test_a_float32_array_in_a_row_of_unwind_is_a_vector(conn, indexed):
    conn.cypher("CREATE NODE TABLE note(id INT64, body STRING, e BLOB, PRIMARY KEY (id))")
    if indexed:
        conn.cypher("CREATE VECTOR INDEX note_e IF NOT EXISTS FOR (n:note) ON n.e")

    def stored():
        return conn.execute("SELECT id, e FROM note ORDER BY id").fetchall()

    rows = [{"id": 1, "e": vector(1, 0)}, {"id": 2, "e": vector(0, 1)}, {"id": 3, "e": None}]
    conn.cypher("UNWIND $rows AS r CREATE (:note {id: r.id, e: r.e})", rows=rows)
    assert stored() == [(1, floats(1, 0)), (2, floats(0, 1)), (3, None)]
    # MERGE, SET of one property, and SET of a whole row
    conn.cypher(
        "UNWIND $rows AS r MERGE (n:note {id: r.id}) SET n.e = r.e",
        rows=[{"id": 2, "e": vector(2, 2)}, {"id": 4, "e": vector(4, 4)}],
    )
    conn.cypher("UNWIND $rows AS r MATCH (n:note {id: r.id}) SET n.e = r.e", rows=[{"id": 1, "e": vector(3, 3)}])
    conn.cypher("UNWIND $rows AS r MATCH (n:note {id: r.id}) SET n += r", rows=[{"id": 3, "e": vector(5, 5)}])
    want = [(1, floats(3, 3)), (2, floats(2, 2)), (3, floats(5, 5)), (4, floats(4, 4))]
    assert stored() == want
    conn.cypher("MATCH (n:note {id: $p.id}) SET n.e = $p.e", p={"id": 4, "e": vector(6, 6)})
    assert stored()[3] == (4, floats(6, 6))


def test_what_a_key_of_a_map_still_does_not_take(conn):
    conn.cypher("CREATE NODE TABLE note(id INT64, body STRING, e BLOB, PRIMARY KEY (id))")
    create = "UNWIND $rows AS r CREATE (:note {id: r.id, body: r.body, e: r.e})"
    for row, message in [
        ({"id": 1, "e": [1.0, 2.0]}, "not bytes"),
        ({"id": 1, "e": "text"}, "not bytes"),
        ({"id": 1, "body": vector(1)}, "holds bytes"),
    ]:
        with pytest.raises(humemdb.NotSupportedError, match=message):
            conn.cypher(create, rows=[row])
    with pytest.raises(humemdb.ProgrammingError, match="float32"):
        conn.cypher(create, rows=[{"id": 1, "e": array.array("d", [1.0])}])
    assert count(conn, "note") == 0

    conn.cypher("CREATE VECTOR INDEX note_e IF NOT EXISTS FOR (n:note) ON n.e")
    conn.cypher(create, rows=[{"id": 1, "e": vector(1, 2)}])
    # the steps (a RETURN keeps the statement off the direct path) refuse a wrong length or value
    back = create.replace("CREATE (", "CREATE (n") + " RETURN n.id"
    for bad in (vector(1, 2, 3), vector(float("nan"), 1), b"abc"):
        with pytest.raises(humemdb.DatabaseError):  # the index refuses a length that differs from its rows
            conn.cypher(back, rows=[{"id": 2, "e": bad}])
    assert count(conn, "note") == 1


@pytest.mark.parametrize("declared", ["JSON", "DATE", "TIMESTAMP", "NUMERIC"])
def test_bytes_do_not_go_into_a_column_of_another_type(pa, tmp_path, declared):
    with humemdb.connect(tmp_path / "db.sqlite") as c:
        c.execute(f"CREATE TABLE t (v {declared})")
        for data in (pa.array([b"ab"], pa.binary()), pa.array([[1.0, 0.0]], pa.list_(pa.float32(), 2))):
            with pytest.raises(humemdb.DataError, match="go into a BLOB column"):
                c.import_arrow(pa.table({"v": data}), table="t")
        assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 0


# --- what loading stores (#952, #967)


def test_the_key_value_table_loads_from_parquet_and_text_is_bytes(conn, pa, tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    conn.execute(
        "CREATE TABLE kv(ns TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL, expires REAL, "
        "PRIMARY KEY (ns, k)) WITHOUT ROWID"
    )
    pq.write_table(pa.table({"ns": ["app"], "k": ["user:7"], "v": ["Ada"]}), tmp_path / "kv.parquet")
    conn.import_arrow(pq.read_table(tmp_path / "kv.parquet"), table="kv")
    assert conn.execute("SELECT k, v FROM kv").fetchall() == [(b"user:7", b"Ada")]


def test_a_float32_in_a_text_column_and_a_document(conn, pa):
    values = pa.array(array.array("f", [0.1, float("nan"), 1.0]), pa.float32(), from_pandas=False)
    conn.execute("CREATE TABLE t(s TEXT, r REAL)")
    conn.import_arrow(pa.table({"s": values, "r": values}), table="t")
    wide = struct.unpack("f", floats(0.1))[0]
    assert conn.execute("SELECT s, r FROM t").fetchall() == [("0.1", wide), (None, None), ("1.0", 1.0)]
    conn.import_arrow(
        pa.table({"x": values.slice(0, 1), "v": pa.array([[0.1, 0.2]], pa.list_(pa.float32(), 2))}),
        documents="d",
    )
    assert conn.execute("SELECT doc FROM d").fetchone() == ('{"v":[0.1,0.2],"x":0.1}',)


def test_the_vectors_of_a_cypher_result_are_loaded_as_vectors(conn, pa):
    conn.cypher("CREATE NODE TABLE note(id INT64, e BLOB, PRIMARY KEY (id))")
    conn.cypher("CREATE VECTOR INDEX note_e IF NOT EXISTS FOR (n:note) ON n.e")
    conn.cypher("CREATE (:note {id: 1, e: $e})", e=vector(1, 0))
    conn.cypher("CREATE (:note {id: 2})")
    read = "MATCH (n:note) RETURN n.id AS id, n.e AS e ORDER BY id"
    out = pa.table(conn.cypher(read))
    assert out.schema.field("e").type == pa.list_(pa.float32(), 2)
    assert out.column("e").to_pylist() == [[1.0, 0.0], None]
    conn.import_arrow(conn.cypher(read), table="copy")
    assert conn.execute("SELECT e FROM copy ORDER BY id").fetchall() == [(floats(1, 0),), (None,)]


@pytest.mark.parametrize("indexed", [False, True], ids=["no-index", "vector-index"])
def test_vector_of_a_float32_array_in_a_row(conn, indexed):
    conn.cypher("CREATE NODE TABLE note(id INT64, e BLOB, PRIMARY KEY (id))")
    if indexed:
        conn.cypher("CREATE VECTOR INDEX note_e IF NOT EXISTS FOR (n:note) ON n.e")
    conn.cypher(
        "UNWIND $rows AS r CREATE (:note {id: r.id, e: vector(r.v, 2, FLOAT32)})",
        rows=[{"id": 1, "v": vector(1, 0)}],
    )
    conn.cypher(
        "UNWIND $rows AS r MATCH (n:note {id: r.id}) SET n.e = vector(r.v, 2, FLOAT32)",
        rows=[{"id": 1, "v": vector(0, 1)}],
    )
    assert conn.execute("SELECT e FROM note").fetchall() == [(floats(0, 1),)]
    with pytest.raises(humemdb.DatabaseError):
        conn.cypher(
            "UNWIND $rows AS r MATCH (n:note {id: r.id}) SET n.e = vector(r.v, 2, FLOAT32)",
            rows=[{"id": 1, "v": vector(1, 2, 3)}],
        )


@pytest.mark.parametrize("declared", ["BYTEA", "BINARY(16)", "VARBINARY"])
def test_bytes_go_into_a_column_that_a_graph_reads_as_bytes(conn, pa, declared):
    conn.execute(f"CREATE TABLE t (v {declared})")
    conn.import_arrow(pa.table({"v": pa.array([b"ab"], pa.binary())}), table="t")
    assert conn.execute("SELECT v FROM t").fetchall() == [(b"ab",)]


def test_a_merge_on_bytes_of_a_row_says_what_works(conn):
    conn.cypher("CREATE NODE TABLE doc(hash BLOB, PRIMARY KEY (hash))")
    merge = "UNWIND $rows AS r MERGE (n:doc {hash: r.h})"
    for h in ("text", b"ab"):
        with pytest.raises(humemdb.NotSupportedError, match="as a parameter of their own"):
            conn.cypher(merge, rows=[{"h": h}])
    conn.cypher("MERGE (n:doc {hash: $h})", h=b"ab")
    assert count(conn, "doc") == 1


@both
def test_int8_and_uint8_lists_keep_their_type(conn, pa):
    conn.execute("CREATE TABLE d(id INTEGER PRIMARY KEY, i i8vec(2), u u8vec(3))")
    conn.import_arrow(
        pa.table(
            {
                "id": [1],
                "i": pa.array([[-128, 127]], pa.list_(pa.int8(), 2)),
                "u": pa.array([[0, 7, 255]], pa.list_(pa.uint8(), 3)),
            }
        ),
        table="d",
    )
    assert conn.execute("SELECT i, u FROM d").fetchone() == (b"\x80\x7f\x06", b"\x00\x07\xff\x00\x09")
    # the bytes of the numbers, as `array.tobytes()` gives them
    raw = array.array("b", [-128, 127]).tobytes()
    assert conn.execute("SELECT i = vector_int8(?) FROM d", (raw,)).fetchone() == (1,)
    with pytest.raises(humemdb.ProgrammingError, match="vector_int8"):
        conn.execute("SELECT ?", (array.array("b", [1]),))
    with pytest.raises(humemdb.DataError, match="at least one number"):
        conn.import_arrow(pa.table({"v": pa.array([[]], pa.list_(pa.int8(), 0))}), table="empty")
