"""``connect(url)`` and ``connect_async``: one set of cases through every form, each compared with
the embedded connection, and what only a server connection does."""

import asyncio
import concurrent.futures
import contextlib
import contextvars
import datetime
import enum
import http.server
import json
import math
import os
import sqlite3
import subprocess
import sys
import threading
import time
import weakref

import httpx2
import pytest

import humemdb
from humemdb.testing import server

FORMS = ["file", "url", "async-file", "async-url"]
_METHODS = {"execute", "executemany", "cypher", "batch"}


class Blocking:
    """An async connection called as a sync one, so that one case runs through both."""

    def __init__(self, loop, conn):
        self._loop, self._conn = loop, conn

    def __getattr__(self, name):
        method = getattr(self._conn, name)
        if name not in _METHODS:
            return method
        return lambda *args, **kwargs: self._loop.run_until_complete(method(*args, **kwargs))


@contextlib.contextmanager
def connection(form: str, path):
    with server(path) if form.endswith("url") else contextlib.nullcontext() as running:
        database, options = (running.url, {"token": running.token}) if running else (path, {})
        if not form.startswith("async"):
            with contextlib.closing(humemdb.connect(database, **options)) as conn:
                yield conn
            return
        loop = asyncio.new_event_loop()
        try:
            conn = loop.run_until_complete(humemdb.connect_async(database, **options)._open())
            try:
                yield Blocking(loop, conn)
            finally:
                loop.run_until_complete(conn.close())
        finally:
            loop.close()


def cursor(c):
    description = c.description and [d[0] for d in c.description]
    return description, c.fetchall(), c.rowcount, c.lastrowid


def result(r):
    return r.keys(), r.data(), r.counters, r.notices


def outcome(case, conn, folder):
    """What a case answers, or which error it raises."""
    try:
        return case(conn, folder)
    except humemdb.Error as e:
        return "raised", type(e).__name__, e.code, e.neo4j_code


def table(conn):
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a, v vector(2))")


def graph(conn):
    table(conn)
    conn.cypher("CREATE NODE TABLE person(name STRING, seen TIMESTAMPTZ, PRIMARY KEY(name))")
    conn.cypher("CREATE REL TABLE knows(FROM person TO person, since INT64)")


def sql_values(conn, folder):
    values = (2**60, -(2**63), float("inf"), float("-inf"), float("nan"), 1.0, 1, True, None, b"\0x", "é$")
    values += (datetime.date(2026, 1, 2), datetime.datetime(2026, 1, 2, 3, 4, 5))
    out = cursor(conn.execute(f"SELECT {','.join('?' * len(values))}", values))
    return out, [type(v) for v in out[1][0]]


def sql_writes(conn, folder):
    table(conn)
    return [
        cursor(conn.execute("INSERT INTO t(a, v) VALUES (?, ?)", ("x", b"\0\0\x80?\0\0\0@"))),
        cursor(conn.execute("INSERT INTO t(a) VALUES (1), (2) RETURNING id, a")),
        cursor(conn.execute("UPDATE t SET a = 3")),
        cursor(conn.execute("SELECT * FROM t ORDER BY id")),
        cursor(conn.execute("  -- nothing\n")),
    ]


def numpy_parameters(conn, folder):
    np = pytest.importorskip("numpy")
    conn.execute("CREATE TABLE doc(id INTEGER PRIMARY KEY, n, embedding BLOB)")
    conn.cypher(
        "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:doc) ON n.embedding OPTIONS {indexConfig: "
        "{`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}"
    )
    vector = np.array([0.1, 0.2], dtype="float32")
    conn.execute("INSERT INTO doc(n, embedding) VALUES (?, ?)", (np.int64(7), vector))
    conn.cypher("CREATE (:doc {id: 2, n: $n, embedding: $v})", n=np.float32(0.5), v=vector)
    query = "MATCH (d:doc) RETURN d.embedding AS e, d AS d ORDER BY d.id"
    arrays = conn.cypher(query, vectors="numpy")
    return [
        cursor(conn.execute("SELECT * FROM doc ORDER BY id")),
        result(conn.cypher(query)),
        [(type(r["e"]).__name__, str(r["e"].dtype), r["e"].tolist()) for r in arrays],
        result(conn.cypher("RETURN $b AS b, $n AS n", b=np.bool_(True), n=np.int32(3))),
    ]


def cypher_values(conn, folder):
    utc = datetime.timezone.utc
    values = {
        "i": 2**60,
        "f": math.inf,
        "g": 2.0,
        "b": b"ab",
        "l": [1, 2.5, "a", [None]],
        "d": datetime.date(2026, 1, 2),
        "t": datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=utc),
        "n": datetime.datetime(2026, 1, 2, 3, 4, 5),
        "m": {"$a": 1, "b": {"$int": "no"}, "c": []},
    }
    returns = ", ".join(f"${k} AS {k}" for k in values)
    out = conn.cypher(f"RETURN {returns}", values)
    data = out.single().data()
    return data, [type(v) for v in data.values()]


def nodes_and_relationships(conn, folder):
    graph(conn)
    made = conn.cypher(
        "CREATE (a:person {name: 'a', seen: $seen})-[k:knows {since: 1}]->(b:person {name: 'b'}) "
        "RETURN a, k, b.name AS b",
        seen=datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
    )
    read = conn.cypher("MATCH (a:person)-[k:knows]->(b) RETURN a, k, b, a.seen AS seen, [a] AS all")
    record = read.records[0]
    return (
        result(made),
        result(read),
        [list(record.keys()), len(record), record["seen"], record[-2], record.get("nope", 1)],
        next(iter(record["a"])),
        result(conn.cypher("MATCH (p:nobody) RETURN p")),
    )


def cypher_errors(conn, folder):
    graph(conn)
    conn.cypher("CREATE (:person {name: 'a'})")
    return [
        outcome(lambda c, f: result(c.cypher(q)), conn, folder)
        for q in (
            "MATCH (p RETURN p",
            "RETURN $missing",
            "RETURN 1 / 0",
            "CREATE (:person {name: 'a'})",
            "CALL db.labels()",
        )
    ]


def sql_errors(conn, folder):
    table(conn)
    conn.execute("INSERT INTO t(id) VALUES (1)")
    calls = [
        ("selec 1", ()),
        ("SELECT * FROM nope", ()),
        ("SELECT 1; SELECT 2", ()),
        ("SELECT ?", ()),
        ("INSERT INTO t(id) VALUES (1)", ()),
        ("SELECT ?", (2**64,)),
        ("SELECT ?", (object(),)),
        ("SELECT ?", ([1],)),
    ]
    out = [outcome(lambda c, f: cursor(c.execute(q, p)), conn, folder) for q, p in calls]
    out.append(outcome(lambda c, f: result(c.cypher("RETURN $x", x=math.nan)), conn, folder))
    return out


def many(conn, folder):
    table(conn)
    out = [
        cursor(conn.executemany("INSERT INTO t(a) VALUES (?)", [(1,), (2,)])),
        cursor(conn.executemany("INSERT INTO t(a) VALUES (?)", ((i,) for i in range(3)))),
        cursor(conn.executemany("INSERT INTO t(a) VALUES (?)", [])),
        cursor(conn.executemany("SELECT ?", [(1,)])),
    ]
    # all or nothing
    try:
        conn.executemany("INSERT INTO t(id) VALUES (?)", [(100,), (100,)])
    except humemdb.IntegrityError as e:
        out.append(e.code)
    out.append(cursor(conn.execute("SELECT count(*) FROM t")))
    return out


def batches(conn, folder):
    graph(conn)
    done = conn.batch(
        [
            {"sql": "INSERT INTO t(a) VALUES (?) RETURNING id", "params": ["x"]},
            {"sql": "INSERT INTO t(a) VALUES (?)", "params": [{"$step": 0, "column": "id"}]},
            {"cypher": "CREATE (p:person {name: 'a'}) RETURN $d AS born", "params": {"d": datetime.date(2026, 1, 1)}},
            {
                "cypher": "RETURN $d AS d, $l AS l",
                "params": {"d": {"$step": 2, "column": "born"}, "l": [{"$step": 0, "column": "id"}]},
            },
            {"sql": "SELECT * FROM t"},
        ]
    )
    out = [cursor(x) if hasattr(x, "fetchall") else result(x) for x in done]
    insert = {"sql": "INSERT INTO t(a) VALUES ('lost')"}
    for bad in (
        {"sql": "INSERT INTO t(id) VALUES (1)"},
        {"sql": "SELECT ?", "params": [{"$step": 0, "column": "nope"}]},
        {"sql": "SELECT ?", "params": [{"$step": 9, "column": "id"}]},
        {"sql": "SELECT ?", "params": [{"$step": 0}]},
        {"sql": "BEGIN"},
        {"sql": "COMMIT"},
        {"cypher": "RETURN $x"},
    ):
        out.append(outcome(lambda c, f: c.batch([insert, bad]), conn, folder))
    out.append(outcome(lambda c, f: c.batch([insert, {"both": 1}]), conn, folder))
    out.append(conn.batch([]))
    out.append(cursor(conn.execute("SELECT count(*) FROM t")))
    return out


CASES = [
    sql_values,
    sql_writes,
    numpy_parameters,
    cypher_values,
    nodes_and_relationships,
    cypher_errors,
    sql_errors,
    many,
    batches,
]


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("case", CASES, ids=lambda c: c.__name__)
def test_every_form_answers_as_the_embedded_connection(tmp_path, case, form):
    answers = []
    for name, used in (("reference", "file"), ("form", form)):
        folder = tmp_path / name
        folder.mkdir()
        with connection(used, folder / "m.db") as conn:
            answers.append(outcome(case, conn, folder))
    assert answers[1] == answers[0]
    # the case ran: it did not stop at its first statement
    assert answers[0][0] != "raised"


@pytest.fixture
def running(tmp_path):
    with server(tmp_path / "m.db") as running:
        yield running


@pytest.fixture
def remote(running):
    conn = humemdb.connect(running.url, token=running.token)
    yield conn
    conn.close()


def test_the_token_of_the_environment(running, monkeypatch):
    monkeypatch.setenv("HUMEMDB_TOKEN", running.token)
    with contextlib.closing(humemdb.connect(running.url + "/")) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)
    monkeypatch.delenv("HUMEMDB_TOKEN")
    with pytest.raises(humemdb.ProgrammingError, match="HUMEMDB_TOKEN"):
        humemdb.connect(running.url)


def test_a_wrong_token_and_no_server_are_told_at_connect(running):
    with pytest.raises(humemdb.OperationalError) as e:
        humemdb.connect(running.url, token="wrong")
    assert e.value.code == "unauthorized" and "token=" in e.value.fix
    with pytest.raises(humemdb.OperationalError) as e:
        humemdb.connect("http://127.0.0.1:1", token="t")
    assert e.value.code == "open" and "humemdb serve" in e.value.fix


def test_a_timeout_says_that_a_write_may_be_saved(tmp_path):
    # the server ends the statement itself after 3 s, so that it can stop
    with server(tmp_path / "m.db", "--time-limit", "3") as running:
        # the first read may start DuckDB, and `connect` asks within its timeout too
        humemdb.connect(running.url, token=running.token).close()
        with contextlib.closing(humemdb.connect(running.url, token=running.token, timeout=1)) as conn:
            with pytest.raises(humemdb.OperationalError) as e:
                conn.execute("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c")
    assert e.value.code == "timeout" and "may still have been saved" in e.value.fix


def test_a_request_over_the_limit(remote):
    with pytest.raises(humemdb.DataError) as e:
        remote.execute("SELECT ?", ["x" * 11_000_000])
    assert e.value.code == "too_large" and "--request-limit" in e.value.fix


def test_what_a_server_connection_refuses_names_what_to_use(remote):
    for call in (
        lambda: remote.execute("begin immediate"),
        lambda: remote.execute("/* */ COMMIT"),
        lambda: remote.commit(),
        lambda: remote.rollback(),
        lambda: remote.__enter__(),
    ):
        with pytest.raises(humemdb.NotSupportedError, match="batch"):
            call()
    for call in (
        lambda: remote.enable_checksums(),
        lambda: remote.advise("SELECT 1"),
        lambda: remote.executescript("SELECT 1"),
        lambda: remote.explain("RETURN 1"),
    ):
        with pytest.raises(humemdb.NotSupportedError) as e:
            call()
        assert e.value.code == "refused" and e.value.fix
    assert not remote.in_transaction


def test_remote_arrow_needs_pyarrow_only_for_arrow_calls(remote, monkeypatch):
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    with pytest.raises(humemdb.NotSupportedError, match="read_arrow") as e:
        remote.read_arrow("SELECT 1")
    assert e.value.code == "refused" and "pyarrow" in e.value.fix
    assert remote.read("SELECT 1").fetchone() == (1,)
    with pytest.raises(humemdb.NotSupportedError, match="import_arrow") as e:
        remote.import_arrow(remote.execute("SELECT 1 AS id"), table="t")
    assert e.value.code == "refused" and "pyarrow" in e.value.fix
    with pytest.raises(humemdb.ProgrammingError, match="__arrow_c_stream__"):
        remote.import_arrow([], table="t")


def test_import_file_runs_the_same_importer(remote, tmp_path):
    people = tmp_path / "people.CSV"
    people.write_text("id,name,zip\n1,Ada,007\n2,Grace,12\n")
    links = tmp_path / "links"
    links.write_text("a,b\n1,2\n")
    visits = tmp_path / "visits.ndjson"
    visits.write_text('{"name":"Ada","day":1}\n')
    orders = tmp_path / "orders.json"
    orders.write_text('[{"id":1,"price":2.5},{"id":2}]')

    def load(conn):
        results = [
            conn.import_file(people, node="old town", key="id"),
            conn.import_file(
                links,
                format="csv",
                relationship="visits",
                source="old town",
                target="old town",
                source_key="a",
                target_key="b",
            ),
            conn.import_file(visits, documents="visit"),
            conn.import_file(orders, table="orders", key="id"),
        ]
        assert all(isinstance(r, humemdb.ImportResult) for r in results)
        return (
            [(r.name, r.rows, r.created, r.skipped, r.columns, r.statement) for r in results],
            conn.cypher("MATCH (a:`old town`)-[:visits]->(b) RETURN a.zip AS zip, b.name AS name").data(),
            conn.execute("SELECT doc FROM visit").fetchall(),
            conn.execute("SELECT * FROM orders ORDER BY id").fetchall(),
        )

    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        assert load(remote) == load(own)


def test_import_file_keeps_vector_types(remote, tmp_path):
    source = tmp_path / "vectors.jsonl"
    source.write_text('{"id":1,"v":[0.5,-1]}\n')
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            table(conn)
            assert conn.import_file(source, table="t").rows == 1
        assert remote.execute("SELECT id,v FROM t").fetchall() == own.execute("SELECT id,v FROM t").fetchall()


def test_import_conflicts_and_rollback(remote, tmp_path):
    source = tmp_path / "t.csv"
    source.write_text("id,n\n2,8\n1,9\n")
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n REAL, note TEXT DEFAULT 'new')")
            conn.execute("INSERT INTO t VALUES (1, 3, 'kept')")
            with pytest.raises(humemdb.DataError, match="line 3: .*UNIQUE"):
                conn.import_file(source, table="t", key="id")
            assert conn.execute("SELECT * FROM t").fetchall() == [(1, 3.0, "kept")]
            done = conn.import_file(source, table="t", on_conflict="ignore")
            assert (done.rows, done.skipped, done.created, done.statement) == (2, 1, False, None)
            assert conn.execute("SELECT * FROM t ORDER BY id").fetchall() == [(1, 3.0, "kept"), (2, 8.0, "new")]
            done = conn.import_file(source, table="t", on_conflict="replace")
            assert (done.rows, done.skipped) == (2, 0)
            assert conn.execute("SELECT * FROM t ORDER BY id").fetchall() == [(1, 9.0, "kept"), (2, 8.0, "new")]


def test_import_file_errors_and_atomicity(remote, tmp_path):
    source = tmp_path / "t.csv"
    source.write_text("id,n\n1,2\n2,3\n1,4\n")
    with pytest.raises(humemdb.DataError, match="line 4: .*UNIQUE"):
        remote.import_file(source, table="t", key="id")
    assert remote.execute("SELECT name FROM sqlite_schema WHERE name='t'").fetchall() == []
    with pytest.raises(humemdb.ProgrammingError, match="exactly one"):
        remote.import_file(source, table="t", node="n")
    with pytest.raises(humemdb.ProgrammingError, match="on_conflict"):
        remote.import_file(source, table="t", on_conflict="merge")
    with pytest.raises(humemdb.ProgrammingError, match="format="):
        remote.import_file(source, table="t", format="xml")
    with pytest.raises(humemdb.DataError, match="not a regular file"):
        remote.import_file(tmp_path, table="t", format="csv")
    with pytest.raises(humemdb.DataError, match="cannot open"):
        remote.import_file(tmp_path / "missing.csv", table="t")


def test_import_file_rejects_a_nul_path(remote, tmp_path):
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            with pytest.raises(humemdb.DataError, match="cannot open") as e:
                conn.import_file("bad\x00.csv", table="t")
            assert e.value.code == "data"


@pytest.mark.parametrize("restore_time", [False, True])
def test_an_edit_during_upload_keeps_nothing(remote, tmp_path, monkeypatch, restore_time):
    source = tmp_path / "t.csv"
    source.write_bytes(b"id,name\n" + b"1,Ada\n" * 20000)
    before = source.stat()
    send = remote._http.send

    def change_file(request, **kwargs):
        if request.url.path == "/v1/import":
            assert request.headers["Transfer-Encoding"] == "chunked"
            assert "Content-Length" not in request.headers
            stream = request.stream

            class Edited(httpx2.SyncByteStream):
                def __iter__(self):
                    chunks = iter(stream)
                    yield next(chunks)
                    with source.open("r+b") as f:
                        # Change a byte which has already gone to the server.
                        f.seek(len(b"id,name\n"))
                        f.write(b"2")
                    modified = before.st_mtime_ns if restore_time else before.st_mtime_ns - 2_000_000_000
                    os.utime(source, ns=(before.st_atime_ns, modified))
                    yield from chunks

            request.stream = Edited()
        return send(request, **kwargs)

    monkeypatch.setattr(remote._http, "send", change_file)
    with pytest.raises(humemdb.DataError, match="changed while it was imported"):
        remote.import_file(source, table="t")
    assert remote.execute("SELECT name FROM sqlite_schema WHERE name='t'").fetchall() == []


def test_an_upload_over_the_request_limit_keeps_nothing(tmp_path):
    source = tmp_path / "t.csv"
    source.write_text("id,name\n" + "1,Ada\n" * 100)
    with server(tmp_path / "m.db", "--request-limit", "128") as running:
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            with pytest.raises(humemdb.DataError) as e:
                conn.import_file(source, table="t")
            assert e.value.code == "too_large" and "--request-limit" in e.value.fix
            assert conn.execute("SELECT name FROM sqlite_schema WHERE name='t'").fetchall() == []


def test_async_import_file(running, tmp_path):
    source = tmp_path / "t.csv"
    source.write_text("id,name\n1,Ada\n")

    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            done = await conn.import_file(source, table="t", key="id")
            assert done.rows == 1
            assert (await conn.execute("SELECT * FROM t")).fetchall() == [(1, "Ada")]

    asyncio.run(run())


def test_read_never_writes(remote):
    remote.execute("CREATE TABLE only_read(id INTEGER PRIMARY KEY)")
    assert remote.read("SELECT ?", [5]).fetchone() == (5,)
    assert remote.read_cypher("RETURN $a AS a", a=5).data() == [{"a": 5}]
    for call in (
        lambda: remote.read("INSERT INTO only_read VALUES (1)"),
        lambda: remote.read_cypher("CREATE (:only_read {id: 1})"),
    ):
        with pytest.raises(humemdb.ProgrammingError) as e:
            call()
        assert e.value.code == "read_only"
    assert remote.execute("SELECT count(*) FROM only_read").fetchone() == (0,)
    assert "only_read" in remote.property_graph()


def test_the_limits_of_a_real_server(tmp_path):
    with server(tmp_path / "m.db", "--row-limit", "2", "--time-limit", "1") as running:
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            conn.execute("CREATE TABLE t(a)")
            with pytest.raises(humemdb.DataError) as e:
                conn.execute("INSERT INTO t VALUES (1), (2), (3) RETURNING a")
            assert e.value.code == "too_large" and "do not send a write again" in e.value.fix
            assert conn.execute("SELECT count(*) FROM t").fetchone() == (3,)
            with pytest.raises(humemdb.DataError) as e:
                conn.execute("SELECT a FROM t")
            assert e.value.code == "too_large" and "LIMIT" in e.value.fix
            with pytest.raises(humemdb.OperationalError) as e:
                conn.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT count(*) FROM n")
            assert e.value.code == "timeout"


def test_the_read_token_only_reads(tmp_path):
    token_file = tmp_path / "read"
    token_file.write_text("look")
    with server(tmp_path / "m.db", "--read-token-file", str(token_file)) as running:
        conn = humemdb.connect(running.url, token="look")
        with pytest.raises(humemdb.ProgrammingError) as e:
            conn.execute("CREATE TABLE t(a)")
        assert e.value.code == "read_only"
        conn.close()


def test_repeated_requests_keep_the_prefix_and_refresh_the_body_and_cookies(monkeypatch):
    requests = []

    def respond(request):
        requests.append(request)
        return httpx2.Response(
            200,
            headers={"Set-Cookie": f"step={len(requests)}; Path=/"},
            json={"columns": ["1"], "rows": [[1]], "truncated": False},
        )

    client = httpx2.Client
    monkeypatch.setattr(httpx2, "Client", lambda **kw: client(transport=httpx2.MockTransport(respond), **kw))
    with contextlib.closing(humemdb.connect("https://example.org/a%2Fb/db/", token="test", timeout=7)) as conn:
        for query in ("SELECT 1 /* short */", "SELECT 1 /* longer text */"):
            assert conn.execute(query).fetchone() == (1,)
            assert json.loads(requests[-1].content)["query"] == query
    assert len(requests) == 3  # Includes the opening SELECT.
    for i, request in enumerate(requests):
        assert request.url.raw_path == b"/a%2Fb/db/v1/sql"
        assert request.headers["authorization"] == "Bearer test"
        assert request.headers["content-length"] == str(len(request.content))
        assert request.headers.get("cookie") == (f"step={i}" if i else None)
        assert request.extensions["timeout"] == {"connect": 7, "read": 7, "write": 7, "pool": 7}


def test_early_rejection_warns_about_a_partially_consumed_reader(monkeypatch, remote):
    pa = pytest.importorskip("pyarrow")
    data = pa.table({"id": range(6)})

    def reject(request):
        next(iter(request.stream))
        return httpx2.Response(503, json={"error": {"code": "busy", "message": "busy", "fix": "send it again"}})

    reader = data.to_reader(max_chunksize=3)
    with monkeypatch.context() as patch:
        patch.setattr(remote._http, "send", reject)
        with pytest.raises(humemdb.OperationalError) as err:
            remote.import_arrow(reader, table="t")
    assert err.value.code == "busy"
    assert "from the beginning" in err.value.fix
    assert remote.import_arrow(data.to_reader(max_chunksize=3), table="t").rows == 6


def test_pool_timeout_is_local(monkeypatch, remote):
    def busy(request):
        assert request.extensions["timeout"]["pool"] == remote._timeout
        raise httpx2.PoolTimeout("busy")

    monkeypatch.setattr(remote._http, "send", busy)
    with pytest.raises(humemdb.OperationalError, match="nothing was sent") as err:
        remote.execute("CREATE TABLE t(id)")
    assert err.value.code == "timeout"
    assert "saved" not in err.value.fix


def test_a_closed_connection_and_cursor(remote):
    closed = remote.cursor()
    closed.close()
    with pytest.raises(humemdb.ProgrammingError):
        closed.fetchone()
    cur = remote.execute("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3")
    assert cur.fetchone() == (1,) and cur.fetchmany() == [(2,)] and list(cur) == [(3,)]
    remote.close()
    with pytest.raises(humemdb.ProgrammingError):
        remote.execute("SELECT 1")


@contextlib.contextmanager
def answering(answer: dict, first: dict | None = None):
    """Something that answers like a server: `SELECT 1` of connect, then `answer`."""

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            opening = {"columns": ["1"], "rows": [[1]], "truncated": False} if first is None else first
            out = json.dumps(opening if json.loads(body).get("query") == "SELECT 1" else answer).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

        def log_message(self, *args):
            pass

    httpd = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_port}"
    finally:
        httpd.shutdown()
        httpd.server_close()


@pytest.mark.parametrize("written", [False, True])
def test_a_cut_answer_is_never_taken_for_the_whole(written):
    answer = {"columns": ["a"], "rows": [[1]], "truncated": True} | ({"changes": 5} if written else {})
    with answering(answer) as url, contextlib.closing(humemdb.connect(url, token="t")) as conn:
        for call in (lambda: conn.execute("SELECT a FROM t"), lambda: conn.cypher("RETURN 1")):
            with pytest.raises(humemdb.DataError) as e:
                call()
            assert e.value.code == "too_large"
            assert "is saved" in str(e.value) and "do not send a write again" in e.value.fix


def test_tasks_share_one_async_connection(tmp_path):
    async def run(database, **options):
        async with humemdb.connect_async(database, **options) as conn:
            await conn.execute("CREATE TABLE t(a)")

            async def write(i):
                await conn.batch([{"sql": "INSERT INTO t VALUES (?)", "params": [i]}] * 2)
                return (await conn.execute("SELECT count(*) FROM t WHERE a = ?", [i])).fetchone()[0]

            assert await asyncio.gather(*map(write, range(30))) == [2] * 30
            with pytest.raises(humemdb.NotSupportedError, match="batch"):
                await conn.execute("BEGIN")
        with pytest.raises(humemdb.ProgrammingError, match="closed"):
            await conn.execute("SELECT 1")
        closed = await humemdb.connect_async(database, **options)
        await closed.close()
        await closed.close()

    asyncio.run(run(tmp_path / "file.db"))

    async def over_a_server():
        async with server(tmp_path / "server.db") as running:
            await run(running.url, token=running.token)

    asyncio.run(over_a_server())


def test_tasks_wait_for_each_others_transaction(path):
    async def run():
        async with humemdb.connect_async(path) as conn:
            await conn.execute("CREATE TABLE t(a)")

            async def add(n, fail):
                async with conn.transaction():
                    await conn.execute("INSERT INTO t VALUES (?)", [n])
                    await asyncio.sleep(0.01)
                    # a task that the block starts is in the block
                    await asyncio.gather(conn.execute("INSERT INTO t VALUES (?)", [n]))
                    if fail:
                        raise KeyError(n)

            async def outside():
                await asyncio.sleep(0.005)
                return (await conn.execute("SELECT count(*) FROM t")).fetchone()[0]

            done = await asyncio.gather(add(1, False), add(2, True), add(3, False), outside(), return_exceptions=True)
            assert [type(x) for x in done[:3]] == [type(None), KeyError, type(None)]
            # it waited for a whole block
            assert done[3] % 2 == 0
            cursor = await conn.execute("SELECT a FROM t ORDER BY a")
            assert cursor.fetchall() == [(1,), (1,), (3,), (3,)]

            with pytest.raises(humemdb.ProgrammingError):
                async with conn.transaction():
                    async with conn.transaction():
                        pass
            async with conn.transaction(read_only=True):
                with pytest.raises(humemdb.ProgrammingError):
                    await conn.execute("DELETE FROM t")

            async def held():
                async with conn.transaction():
                    await conn.execute("DELETE FROM t")
                    await asyncio.sleep(60)

            task = asyncio.create_task(held())
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert (await conn.execute("SELECT count(*) FROM t")).fetchone() == (4,)

    asyncio.run(run())


def test_read_only_server_transaction(remote):
    remote.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    with remote.transaction(read_only=True) as snapshot:
        assert snapshot is remote and remote.in_transaction
        writer = threading.Thread(target=remote.execute, args=("INSERT INTO person(name) VALUES ('Ada')",))
        writer.start()
        writer.join()
        assert remote.execute("SELECT count(*) FROM person").fetchone() == (0,)
        assert remote.cypher("MATCH (p:person) RETURN count(*) AS n").single()["n"] == 0
        for operation in (
            lambda: remote.execute("DELETE FROM person"),
            lambda: remote.batch([{"sql": "DELETE FROM person"}]),
            lambda: remote.executemany("DELETE FROM person WHERE id=?", [(1,)]),
            lambda: remote.import_file("not-opened.csv", table="person"),
            lambda: remote.close(),
        ):
            with pytest.raises(humemdb.ProgrammingError):
                operation()
        with pytest.raises(humemdb.ProgrammingError):
            with remote.transaction(read_only=True):
                pass
    assert not remote.in_transaction
    assert remote.read("SELECT name FROM person").fetchall() == [("Ada",)]
    with pytest.raises(ValueError):
        with remote.transaction(read_only=True):
            raise ValueError
    assert not remote.in_transaction


def test_async_server_snapshot_is_local_to_the_task(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            await conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            ready = asyncio.Event()

            async def write():
                await ready.wait()
                await conn.execute("INSERT INTO t VALUES (1)")

            independent = asyncio.create_task(write())
            async with conn.transaction(read_only=True):
                with pytest.raises(humemdb.ProgrammingError):
                    await asyncio.create_task(conn.execute("DELETE FROM t"))
                ready.set()
                await independent
                await asyncio.create_task(conn.execute("INSERT INTO t VALUES (2)"), context=contextvars.Context())

                async def another_snapshot():
                    async with conn.transaction(read_only=True):
                        return (await conn.read("SELECT id FROM t")).fetchall()

                assert await asyncio.create_task(another_snapshot()) == [(1,), (2,)]
                assert (await conn.read("SELECT id FROM t")).fetchall() == []
                with pytest.raises(humemdb.ProgrammingError):
                    await conn.execute("DELETE FROM t")
                with pytest.raises(humemdb.ProgrammingError):
                    await asyncio.wait_for(conn.execute("DELETE FROM t"), 5)
                with pytest.raises(humemdb.ProgrammingError):
                    await asyncio.wait_for(asyncio.gather(conn.close()), 5)
            assert (await conn.read("SELECT id FROM t")).fetchall() == [(1,), (2,)]

    asyncio.run(run())


def test_snapshot_tasks_sharing_one_context_keep_their_own_views(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            await conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            first = asyncio.Event()
            second = asyncio.Event()
            finished = asyncio.Event()

            async def earlier():
                async with conn.transaction(read_only=True):
                    assert (await conn.read("SELECT id FROM t")).fetchall() == []
                    first.set()
                    await second.wait()
                    assert (await conn.read("SELECT id FROM t")).fetchall() == []
                    with pytest.raises(humemdb.ProgrammingError):
                        async with conn.transaction(read_only=True):
                            pytest.fail("nested snapshot")
                finished.set()

            async def later():
                async with conn.transaction(read_only=True):
                    second.set()
                    await finished.wait()
                    assert (await conn.read("SELECT id FROM t")).fetchall() == [(1,)]
                    # The older scope ended out of order. Do not retain it behind
                    # the live scope when these tasks keep taking turns.
                    assert conn._snapshot.get().previous is None

            shared = contextvars.Context()
            async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
                tasks.create_task(earlier(), context=shared)
                await first.wait()
                await conn.execute("INSERT INTO t VALUES (1)")
                tasks.create_task(later(), context=shared)

    asyncio.run(run())


def test_close_can_retry_after_cancelling_all_tasks():
    async def run():
        conn = await humemdb.connect_async(":memory:")
        async with conn._lock:
            closing = asyncio.create_task(conn.close())
            await asyncio.sleep(0)
            assert conn._closing is not None
            conn._closing.cancel()
        # Retry before the cancelled task has had a chance to unwind.
        await conn.close()
        with pytest.raises(asyncio.CancelledError):
            await closing
        assert conn._closed

    asyncio.run(run())


def test_close_rejoins_queued_shutdown_after_task_cancellation():
    async def run():
        conn = await humemdb.connect_async(":memory:")
        loop = asyncio.get_running_loop()
        loop.set_default_executor(concurrent.futures.ThreadPoolExecutor(1))
        release = threading.Event()
        busy = loop.run_in_executor(None, release.wait, 5)
        try:
            closing = asyncio.create_task(conn.close())
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert conn._closed
            conn._closing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await closing
            retry = asyncio.create_task(conn.close())
            await asyncio.sleep(0)
            assert not retry.done()
        finally:
            release.set()
            await busy
        await retry
        with pytest.raises(humemdb.ProgrammingError):
            conn._connection.execute("SELECT 1")

    asyncio.run(run())


def test_snapshot_normal_exit_rejects_an_abandoned_block(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            block = conn.transaction(read_only=True)
            await asyncio.create_task(block.__aenter__())
            await asyncio.sleep(0)
            with pytest.raises(humemdb.ProgrammingError, match="task that opened"):
                await block.__aexit__(None, None, None)

    asyncio.run(run())


def test_snapshot_teardown_can_move_between_threads(remote):
    block = remote.transaction(read_only=True)
    block.__enter__()
    assert remote.in_transaction
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        with pytest.raises(humemdb.ProgrammingError, match="close"):
            pool.submit(remote.close).result()
        assert not pool.submit(block.__exit__, None, None, None).result()
    assert not remote.in_transaction
    assert remote.execute("SELECT 1").fetchone() == (1,)


def test_snapshot_context_does_not_grow_per_connection(running):
    async def run():
        before = len(contextvars.copy_context())
        for _ in range(3):
            async with humemdb.connect_async(running.url, token=running.token) as conn:
                async with conn.transaction(read_only=True):
                    assert conn._snapshot in contextvars.copy_context()
                    assert (await conn.read("SELECT 1")).fetchone() == (1,)
                assert conn._snapshot not in contextvars.copy_context()
            assert len(contextvars.copy_context()) == before

    asyncio.run(run())


@pytest.mark.parametrize("fresh_context", [True, False])
def test_snapshot_teardown_can_move_between_tasks(running, fresh_context):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            await conn.execute("CREATE TABLE t(id)")
            await conn.execute("INSERT INTO t VALUES (1)")

            async def rows():
                async with conn.transaction(read_only=True):
                    yield 1

            generator = rows()
            assert await anext(generator) == 1

            async def close_inside_another_snapshot():
                async with conn.transaction(read_only=True):
                    await generator.aclose()
                    with pytest.raises(humemdb.ProgrammingError):
                        await conn.execute("DELETE FROM t")
                    assert (await conn.read("SELECT id FROM t")).fetchall() == [(1,)]

            context = contextvars.Context() if fresh_context else None
            await asyncio.create_task(close_inside_another_snapshot(), context=context)
            assert (await conn.execute("SELECT id FROM t")).fetchall() == [(1,)]
            async with conn.transaction(read_only=True):
                assert (await conn.execute("SELECT 1")).fetchone() == (1,)

    asyncio.run(run())


def test_child_snapshot_teardown_restores_the_inherited_guard(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            await conn.execute("CREATE TABLE t(id)")

            async def rows():
                async with conn.transaction(read_only=True):
                    yield 1

            async def child():
                generator = rows()
                assert await anext(generator) == 1
                await asyncio.create_task(generator.aclose())
                with pytest.raises(humemdb.ProgrammingError):
                    await conn.execute("INSERT INTO t VALUES (1)")
                with pytest.raises(humemdb.ProgrammingError):
                    await asyncio.wait_for(conn.close(), 5)

            async with conn.transaction(read_only=True):
                await asyncio.create_task(child())
            assert (await conn.read("SELECT id FROM t")).fetchall() == []

    asyncio.run(run())


@pytest.mark.parametrize("finalize_first", [False, True])
def test_snapshot_owner_finished_with_a_retained_generator(running, monkeypatch, finalize_first):
    async def run():
        conn = await humemdb.connect_async(running.url, token=running.token)
        end = conn._connection._end
        endings = []

        def record(transaction, commit):
            endings.append(commit)
            end(transaction, commit)

        monkeypatch.setattr(conn._connection, "_end", record)

        async def rows():
            async with conn.transaction(read_only=True):
                yield 1

        generator = rows()
        try:
            owner = asyncio.create_task(anext(generator))
            assert await owner == 1
            finished_owner = weakref.ref(owner)
            del owner
            if finalize_first:
                await generator.aclose()
            await asyncio.wait_for(conn.close(), 2)
            assert endings == [False]
            assert finished_owner() is None
        finally:
            await generator.aclose()
            await conn.close()
        assert endings == [False]

    asyncio.run(run())


def test_failed_snapshot_rollback_preserves_the_original_exception(remote, running, monkeypatch):
    def failed(*args):
        raise humemdb.InterfaceError("snapshot expired")

    monkeypatch.setattr(remote, "_end", failed)
    with pytest.raises(ValueError, match="original") as exc:
        with remote.transaction(read_only=True):
            raise ValueError("original")
    assert "snapshot expired" in exc.value.__notes__[0]
    original = ValueError("refuses notes")
    original.__notes__ = ()
    with pytest.raises(ValueError) as caught, remote.transaction(read_only=True):
        raise original
    assert caught.value is original
    assert not remote.in_transaction

    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            monkeypatch.setattr(conn._connection, "_end", failed)
            with pytest.raises(asyncio.CancelledError) as cancelled:
                async with conn.transaction(read_only=True):
                    raise asyncio.CancelledError
        # A cancelled caller returns before cleanup. Closing waits for its result.
        assert "snapshot expired" in cancelled.value.__notes__[0]

        async with asyncio.timeout(5), humemdb.connect_async(running.url, token=running.token) as conn:
            monkeypatch.setattr(conn._connection, "_end", failed)
            with pytest.raises(ValueError) as caught:
                async with conn.transaction(read_only=True):
                    raise original
            assert caught.value is original

    asyncio.run(run())


def test_async_close_waits_for_the_snapshot_of_another_task(running):
    async def run():
        conn = await humemdb.connect_async(running.url, token=running.token)
        active = asyncio.Event()
        release = asyncio.Event()

        async def hold():
            async with conn.transaction(read_only=True):
                active.set()
                await release.wait()
                assert (await conn.read("SELECT 1")).fetchone() == (1,)
                with pytest.raises(humemdb.ProgrammingError):
                    await conn.close()

        task = asyncio.create_task(hold())
        await active.wait()
        closing = asyncio.create_task(conn.close())
        await asyncio.sleep(0)
        try:
            assert not closing.done()
            with pytest.raises(humemdb.ProgrammingError):
                async with conn.transaction(read_only=True):
                    pass
            closing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await closing
            with pytest.raises(humemdb.ProgrammingError):
                await conn.execute("SELECT 1")
        finally:
            release.set()
            await task
            await conn.close()
        assert conn._connection._closed

    asyncio.run(run())


def test_cancelled_snapshot_begin_is_removed_from_the_worker_queue(running, monkeypatch):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            release = threading.Event()
            started = asyncio.Event()
            loop = asyncio.get_running_loop()
            waiting = threading.Barrier(8, action=lambda: loop.call_soon_threadsafe(started.set), timeout=10)
            attempted = []

            def blocked_read(*args):
                waiting.wait()
                assert release.wait(10)

            monkeypatch.setattr(conn._connection, "read", blocked_read)
            monkeypatch.setattr(conn._connection, "_begin", lambda *args: attempted.append(True))
            readers = [asyncio.create_task(conn.read("SELECT 1")) for _ in range(8)]
            try:
                await asyncio.wait_for(started.wait(), 5)
                opening = asyncio.create_task(conn.transaction(read_only=True).__aenter__())
                await asyncio.sleep(0)
                opening.cancel()
                done, _ = await asyncio.wait([opening], timeout=5)
                assert done and opening.cancelled()
            finally:
                release.set()
                await asyncio.gather(*readers, return_exceptions=True)
        assert not attempted

    asyncio.run(run())


@pytest.mark.parametrize("stage", ["begin", "rollback"])
def test_cancelled_snapshot_cleanup_continues_until_close(running, monkeypatch, stage):
    async def run():
        conn = await humemdb.connect_async(running.url, token=running.token)
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        release = threading.Event()
        send = conn._connection._http.send
        requests = []

        def delayed(request):
            route = request.url.path.rsplit("/", 1)[-1]
            requests.append(route)
            if route == stage:
                loop.call_soon_threadsafe(started.set)
                if stage == "begin":
                    loop.call_soon_threadsafe(timer.reschedule, loop.time())
                assert release.wait(10)
            return send(request)

        monkeypatch.setattr(conn._connection._http, "send", delayed)
        timer = asyncio.timeout(None)

        async def hold():
            async with timer:
                async with conn.transaction(read_only=True):
                    timer.reschedule(loop.time())
                    await asyncio.Event().wait()

        task = asyncio.create_task(hold())
        try:
            await asyncio.wait_for(started.wait(), 5)
            done, _ = await asyncio.wait([task], timeout=5)
            assert done
            with pytest.raises(TimeoutError):
                await task
            closing = asyncio.create_task(conn.close())
            await asyncio.sleep(0)
            assert not closing.done()
        finally:
            release.set()
            await conn.close()
            await asyncio.gather(task, return_exceptions=True)
        assert requests == ["begin", "rollback"]

    asyncio.run(run())


def test_close_after_loop_ends_during_snapshot_rollback(running, monkeypatch):
    release = threading.Event()
    started = threading.Event()
    finished = threading.Event()

    async def work():
        conn = await humemdb.connect_async(running.url, token=running.token)
        end = conn._connection._end

        def delayed(transaction, success):
            started.set()
            assert release.wait(5)
            end(transaction, success)
            finished.set()

        monkeypatch.setattr(conn._connection, "_end", delayed)
        with pytest.raises(asyncio.CancelledError):
            async with conn.transaction(read_only=True):
                raise asyncio.CancelledError
        assert await asyncio.to_thread(started.wait, 3)
        return conn

    try:
        conn = asyncio.run(work())
    finally:
        release.set()
    asyncio.run(conn.close())
    assert finished.is_set()


def test_cancelled_snapshot_begin_rolls_back_off_the_loop(running, monkeypatch):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            begin = conn._connection._begin
            end = conn._connection._end
            loop = asyncio.get_running_loop()
            called = []

            def cancel_after_begin(read_only):
                transaction = begin(read_only)
                loop.call_soon_threadsafe(task.cancel)
                return transaction

            def rollback(transaction, commit):
                called.append((threading.current_thread(), commit))
                end(transaction, commit)

            monkeypatch.setattr(conn._connection, "_begin", cancel_after_begin)
            monkeypatch.setattr(conn._connection, "_end", rollback)

            async def hold():
                async with conn.transaction(read_only=True):
                    await asyncio.sleep(60)

            task = asyncio.create_task(hold())
            with pytest.raises(asyncio.CancelledError):
                await task
        assert len(called) == 1 and called[0][0] != threading.current_thread() and not called[0][1]

    asyncio.run(run())


def test_snapshot_read_timeout_preserves_the_original_error(running):
    with contextlib.closing(humemdb.connect(running.url, token=running.token, timeout=0.25)) as conn:
        with pytest.raises(humemdb.OperationalError) as error:
            with conn.transaction(read_only=True):
                conn.read(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000000000) SELECT sum(i) FROM n"
                )
        assert error.value.code == "timeout"
        assert not getattr(error.value, "__notes__", [])
        assert not conn.in_transaction


def test_cancelled_snapshot_read_releases_its_reader(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            query = (
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000000000) SELECT sum(i) FROM n"
            )
            for _ in range(8):
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(None) as timer:
                        async with conn.transaction(read_only=True):
                            timer.reschedule(asyncio.get_running_loop().time() + 0.1)
                            await conn.read(query)
            async with conn.transaction(read_only=True):
                assert (await conn.read("SELECT 1")).fetchone() == (1,)

    asyncio.run(run())


def test_snapshot_read_can_run_with_all_ordinary_workers_busy(running, monkeypatch):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            loop = asyncio.get_running_loop()
            started = asyncio.Event()
            release = threading.Event()
            waiting = threading.Barrier(8, action=lambda: loop.call_soon_threadsafe(started.set), timeout=10)
            send = conn._connection._http.send

            def blocked(request):
                if request.url.path == "/v1/sql":
                    waiting.wait()
                    assert release.wait(10)
                return send(request)

            monkeypatch.setattr(conn._connection._http, "send", blocked)

            async def ordinary():
                await started_reading.wait()
                await conn.read("SELECT 1")

            started_reading = asyncio.Event()
            tasks = [asyncio.create_task(ordinary()) for _ in range(8)]
            try:
                async with conn.transaction(read_only=True):
                    started_reading.set()
                    await asyncio.wait_for(started.wait(), 5)
                    async with asyncio.timeout(5):
                        assert (await conn.read("SELECT 2")).fetchone() == (2,)
            finally:
                release.set()
                await asyncio.gather(*tasks)

    asyncio.run(run())


@pytest.mark.parametrize("commit", [True, False])
def test_one_stalled_snapshot_end_does_not_block_another(running, monkeypatch, commit):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            loop = asyncio.get_running_loop()
            started = asyncio.Event()
            release = threading.Event()
            end = conn._connection._end
            finished = threading.Event()

            def delayed(transaction, success):
                if success == commit:
                    loop.call_soon_threadsafe(started.set)
                    assert release.wait(10)
                end(transaction, success)
                if success != commit:
                    finished.set()

            monkeypatch.setattr(conn._connection, "_end", delayed)

            async def block(success):
                async with conn.transaction(read_only=True):
                    if not success:
                        raise ValueError("rollback")

            first = asyncio.create_task(block(commit))
            try:
                await asyncio.wait_for(started.wait(), 5)
                async with asyncio.timeout(5):
                    if commit:
                        with pytest.raises(ValueError, match="rollback"):
                            await block(False)
                    else:
                        await block(True)
                assert finished.is_set()
            finally:
                release.set()
                if commit:
                    await first
                else:
                    with pytest.raises(ValueError, match="rollback"):
                        await first

    asyncio.run(run())


def test_snapshot_cleanup_can_run_with_all_read_workers_busy(running, monkeypatch):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            loop = asyncio.get_running_loop()
            started = asyncio.Event()
            release = threading.Event()
            waiting = threading.Barrier(8, action=lambda: loop.call_soon_threadsafe(started.set), timeout=10)
            send = conn._connection._http.send

            def blocked(request):
                if request.url.path.endswith("/transaction/sql"):
                    waiting.wait()
                    assert release.wait(10)
                response = send(request)
                if request.url.path.endswith("/rollback"):
                    release.set()
                return response

            monkeypatch.setattr(conn._connection._http, "send", blocked)

            async def read():
                async with conn.transaction(read_only=True):
                    await conn.read("SELECT 1")

            tasks = [asyncio.create_task(read()) for _ in range(8)]
            try:
                await asyncio.wait_for(started.wait(), 5)
                for task in tasks:
                    task.cancel()
                done, pending = await asyncio.wait(tasks, timeout=5)
                assert not pending and all(task.cancelled() for task in done)
                await asyncio.wait_for(asyncio.to_thread(release.wait, 5), 6)
                assert release.is_set()
            finally:
                release.set()
                await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize("commit", [True, False])
def test_cancel_during_snapshot_end_clears_the_scope_before_the_reply(running, monkeypatch, commit):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            loop = asyncio.get_running_loop()
            entered = asyncio.Event()
            release = threading.Event()
            end = conn._connection._end

            def delayed(transaction, success):
                assert success == commit
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(10)
                end(transaction, success)

            monkeypatch.setattr(conn._connection, "_end", delayed)

            async def block():
                try:
                    async with conn.transaction(read_only=True):
                        if not commit:
                            raise ValueError("original")
                except (ValueError, asyncio.CancelledError):
                    assert not conn._in_transaction()
                    assert (await conn.execute("SELECT 1")).fetchone() == (1,)
                    raise

            task = asyncio.create_task(block())
            try:
                await asyncio.wait_for(entered.wait(), 5)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)
            finally:
                release.set()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_handled_snapshot_timeout_rolls_back_only_on_busy_commit(remote, running, monkeypatch):
    def intercept(connection):
        requests = []
        send = connection._http.send

        def delayed(request):
            route = request.url.path.rsplit("/", 1)[-1]
            requests.append(route)
            if route == "sql":
                raise httpx2.ReadTimeout("statement still running")
            if route == "commit":
                return httpx2.Response(503, json={"error": {"code": "busy", "message": "still running"}})
            return send(request)

        monkeypatch.setattr(connection._http, "send", delayed)
        return requests

    calls = intercept(remote)
    with remote.transaction(read_only=True):
        with pytest.raises(humemdb.OperationalError, match="did not answer"):
            remote.read("SELECT 1")
    assert calls == ["begin", "sql", "commit", "rollback"]

    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            calls = intercept(conn._connection)
            async with conn.transaction(read_only=True):
                with pytest.raises(humemdb.OperationalError, match="did not answer"):
                    await conn.read("SELECT 1")
            assert calls == ["begin", "sql", "commit", "rollback"]

    asyncio.run(run())


def test_snapshot_commit_reports_a_missing_id_after_a_successful_read(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            with pytest.raises(humemdb.InterfaceError) as error:
                async with conn.transaction(read_only=True):
                    assert (await conn.read("SELECT 1")).fetchone() == (1,)
                    # Invalidate the ID without waiting for the server's idle deadline.
                    await asyncio.to_thread(conn._connection._end, conn._snapshot_id(), False)
            assert error.value.code == "not_found"

    asyncio.run(run())


def test_lost_snapshot_end_is_never_replayed(remote, monkeypatch):
    send = remote._http.send
    calls = []

    def lose_reply(request):
        response = send(request)
        if request.url.path.endswith("/commit"):
            calls.append(request.url.path)
            raise httpx2.ReadError("lost reply")
        return response

    monkeypatch.setattr(remote._http, "send", lose_reply)
    with pytest.raises(humemdb.OperationalError):
        with remote.transaction(read_only=True):
            assert remote.execute("SELECT 1").fetchone() == (1,)
    assert calls == ["/v1/transaction/commit"]
    assert not remote.in_transaction


def names(conn):
    return [name for (name,) in conn.execute("SELECT name FROM person ORDER BY name")]


def test_a_server_transaction_writes_as_on_a_file(remote, running):
    remote.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    add = "INSERT INTO person(id, name) VALUES (?, ?)"
    with contextlib.closing(humemdb.connect(running.url, token=running.token)) as other:
        with remote.transaction() as tx:
            assert tx is remote and remote.in_transaction
            remote.execute(add, [1, "Ada"])
            # read, decide, write
            if remote.execute("SELECT count(*) FROM person").fetchone() == (1,):
                remote.cypher("CREATE (:person {name: $name})", name="Bob")
            assert names(remote) == ["Ada", "Bob"]
            assert names(other) == []
            # a failed statement leaves the earlier ones, and a failed executemany none of its own
            with pytest.raises(humemdb.IntegrityError):
                remote.execute(add, [1, "twice"])
            with pytest.raises(humemdb.IntegrityError):
                remote.executemany(add, [(10, "no"), (10, "no")])
            assert remote.executemany(add, [(20, "Cy"), (21, "Dee")]).rowcount == 2
            for call in (
                lambda: remote.batch([{"sql": "DELETE FROM person"}]),
                lambda: remote.read("SELECT 1"),
                lambda: remote.read_cypher("RETURN 1"),
                lambda: remote.import_file("not-opened.csv", table="person"),
                lambda: remote.close(),
            ):
                with pytest.raises(humemdb.ProgrammingError):
                    call()
            with pytest.raises(humemdb.ProgrammingError), remote.transaction():
                pass
        assert not remote.in_transaction
        assert names(other) == ["Ada", "Bob", "Cy", "Dee"]

        with pytest.raises(KeyError), remote.transaction():
            remote.execute("DELETE FROM person")
            raise KeyError
        assert not remote.in_transaction and len(names(other)) == 4


def test_a_read_token_begins_no_write_transaction(tmp_path):
    look = tmp_path / "look"
    look.write_text("look")
    with server(tmp_path / "m.db", "--read-token-file", str(look)) as running:
        conn = humemdb.connect(running.url, token="look")
        with contextlib.closing(conn), pytest.raises(humemdb.ProgrammingError) as e, conn.transaction():
            pass
        assert e.value.code == "read_only" and not conn.in_transaction


def test_an_abandoned_server_transaction_says_it_was_rolled_back(tmp_path):
    path = tmp_path / "m.db"
    with server(path, "--transaction-idle-limit", "1") as running:
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
            with pytest.raises(humemdb.OperationalError) as e, conn.transaction():
                conn.execute("INSERT INTO person(name) VALUES ('Ada')")
                time.sleep(3)
            assert e.value.code == "rolled_back"
            with pytest.raises(humemdb.OperationalError) as e, conn.transaction():
                time.sleep(3)
                # it does not run outside the transaction instead
                conn.execute("INSERT INTO person(name) VALUES ('Bob')")
            assert e.value.code == "rolled_back"
            assert names(conn) == []


@pytest.mark.parametrize("arrived", [True, False])
def test_a_lost_commit_reply_is_answered_by_asking_once_more(remote, monkeypatch, arrived):
    remote.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    send = remote._http.send
    calls = []

    def lose_first_reply(request):
        if not request.url.path.endswith("/commit"):
            return send(request)
        calls.append(request.url.path)
        if len(calls) > 1:
            return send(request)
        if arrived:
            send(request)
        raise httpx2.ReadError("lost reply")

    monkeypatch.setattr(remote._http, "send", lose_first_reply)
    with remote.transaction():
        remote.execute("INSERT INTO person(name) VALUES ('Ada')")
    assert len(calls) == 2 and names(remote) == ["Ada"]


def test_a_commit_that_cannot_be_asked_about_leaves_the_outcome_open(remote, monkeypatch):
    remote.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    send = remote._http.send
    calls = []

    def lose_replies(request):
        if not request.url.path.endswith("/commit"):
            return send(request)
        calls.append(request.url.path)
        send(request)
        raise httpx2.ReadError("lost reply")

    monkeypatch.setattr(remote._http, "send", lose_replies)
    with pytest.raises(humemdb.OperationalError) as e, remote.transaction():
        remote.execute("INSERT INTO person(name) VALUES ('Ada')")
    assert e.value.code == "io" and "may still have been saved" in e.value.fix
    assert len(calls) == 2 and names(remote) == ["Ada"]


def test_a_commit_that_first_found_no_connection_may_still_be_saved(remote, monkeypatch):
    remote.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    send = remote._http.send
    calls = []

    def fail(request):
        if not request.url.path.endswith("/commit"):
            return send(request)
        calls.append(request.url.path)
        if len(calls) == 1:
            raise httpx2.PoolTimeout("busy")
        send(request)
        raise httpx2.ReadError("lost reply")

    monkeypatch.setattr(remote._http, "send", fail)
    with pytest.raises(humemdb.OperationalError) as e, remote.transaction():
        remote.execute("INSERT INTO person(name) VALUES ('Ada')")
    assert "nothing was sent" not in str(e.value) and "may still have been saved" in e.value.fix
    assert names(remote) == ["Ada"]


def test_an_error_that_the_server_answered_to_commit_is_not_asked_about(remote, monkeypatch):
    send = remote._http.send
    calls = []

    def full_disk(request):
        if not request.url.path.endswith("/commit"):
            return send(request)
        calls.append(request.url.path)
        return httpx2.Response(500, json={"error": {"code": "io", "message": "SQLite: disk I/O error"}})

    monkeypatch.setattr(remote._http, "send", full_disk)
    with pytest.raises(humemdb.OperationalError, match="disk I/O error") as e, remote.transaction():
        pass
    assert e.value.code == "io" and len(calls) == 1


def test_waiting_requests_leave_room_for_the_transaction(running):
    with contextlib.closing(humemdb.connect(running.url, token=running.token, timeout=0.5)) as conn:
        conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
        with conn.transaction():
            taken = 0
            while conn._others.acquire(blocking=False):
                taken += 1
            try:
                conn.execute("INSERT INTO person(name) VALUES ('Ada')")
                with concurrent.futures.ThreadPoolExecutor(1) as other:
                    with pytest.raises(humemdb.OperationalError, match="nothing was sent"):
                        other.submit(conn.execute, "SELECT 1").result()
            finally:
                for _ in range(taken):
                    conn._others.release()
        assert names(conn) == ["Ada"]


def test_eight_busy_snapshots_leave_a_worker_for_the_transaction(running, monkeypatch):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            await conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
            release = threading.Event()
            loop = asyncio.get_running_loop()
            started = asyncio.Event()
            waiting = threading.Barrier(8, action=lambda: loop.call_soon_threadsafe(started.set), timeout=10)

            def blocked_read(*args):
                waiting.wait()
                assert release.wait(10)

            monkeypatch.setattr(conn._connection, "read", blocked_read)

            async def snapshot():
                async with conn.transaction(read_only=True):
                    await conn.read("SELECT 1")

            readers = [asyncio.create_task(snapshot()) for _ in range(8)]
            try:
                await asyncio.wait_for(started.wait(), 5)
                async with asyncio.timeout(5), conn.transaction():
                    await conn.execute("INSERT INTO person(name) VALUES ('Ada')")
            finally:
                release.set()
                await asyncio.gather(*readers)

    asyncio.run(run())


def test_async_server_transaction_keeps_other_tasks_out(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            await conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
            # A read that needs DuckDB's copy before there is one waits for the writer, which the transaction below holds
            # while it waits for that read. With `HUMEMDB_SHADOW=1` every read needs the copy, so it is made first.
            await conn.execute("SELECT count(*) FROM person")
            entered, checked = asyncio.Event(), asyncio.Event()

            async def outside():
                await entered.wait()
                seen = (await conn.execute("SELECT count(*) FROM person")).fetchone()[0]
                checked.set()
                await conn.execute("INSERT INTO person(name) VALUES ('later')")
                return seen

            async def child():
                await conn.execute("INSERT INTO person(name) VALUES ('leaked')")

            other = asyncio.create_task(outside())
            async with conn.transaction():
                await conn.execute("INSERT INTO person(name) VALUES ('Ada')")
                await conn.executemany("INSERT INTO person(name) VALUES (?)", [("Bob",)])
                entered.set()
                await checked.wait()
                with pytest.raises(humemdb.ProgrammingError, match="different task"):
                    await asyncio.create_task(child())
            assert await other == 0

            async def held():
                async with conn.transaction():
                    await conn.execute("DELETE FROM person")
                    await asyncio.sleep(60)

            task = asyncio.create_task(held())
            await asyncio.sleep(0.5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await conn.execute("INSERT INTO person(name) VALUES ('Cy')")
            rows = await conn.execute("SELECT name FROM person ORDER BY name")
            assert [name for (name,) in rows] == ["Ada", "Bob", "Cy", "later"]

    asyncio.run(run())


def test_the_helper_stops_the_server_also_after_an_error(tmp_path):
    with pytest.raises(ZeroDivisionError):
        with server(tmp_path / "m.db") as running:
            process = running._process
            1 / 0
    assert process.returncode is not None

    async def run():
        with pytest.raises(ZeroDivisionError):
            async with server(tmp_path / "m.db") as running:
                process = running._process
                1 / 0
        assert process.returncode is not None

    asyncio.run(run())
    assert not (tmp_path / "m.db-server-lock-owner").exists()


def test_the_helper_says_why_the_server_did_not_start(running, tmp_path):
    with pytest.raises(RuntimeError, match="has a server already"):
        server(tmp_path / "m.db").start()


def test_a_file_imports_no_http_library(tmp_path):
    code = (
        "import sys, humemdb\n"
        "c = humemdb.connect(sys.argv[1]); c.execute('SELECT 1'); c.batch([{'sql': 'SELECT 1'}]); c.close()\n"
        "print([m for m in sys.modules if m.startswith(('httpx', 'asyncio', 'humemdb._client'))])"
    )
    done = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "m.db")], capture_output=True, text=True, timeout=60
    )
    assert done.stdout == "[]\n", done.stderr


def test_an_async_file_imports_no_http_library(tmp_path):
    code = (
        "import asyncio, sys, humemdb\n"
        "async def main():\n"
        "    async with humemdb.connect_async(sys.argv[1]) as c:\n"
        "        await c.execute('SELECT 1')\n"
        "asyncio.run(main())\n"
        "print([m for m in sys.modules if m.startswith(('httpx', 'humemdb._client'))])"
    )
    done = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "m.db")], capture_output=True, text=True, timeout=60
    )
    assert done.stdout == "[]\n", done.stderr


def test_a_byte_order_mark_hides_no_begin(tmp_path):
    async def main():
        async with humemdb.connect_async(tmp_path / "m.db") as conn:
            with pytest.raises(humemdb.NotSupportedError):
                await conn.execute("\ufeffBEGIN")

    asyncio.run(main())


def test_cypher_parameters_of_any_name(tmp_path):
    async def main():
        async with humemdb.connect_async(tmp_path / "m.db") as conn:
            result = await conn.cypher("RETURN $method AS a, $function AS b", method="GET", function="f")
            assert result.data() == [{"a": "GET", "b": "f"}]

    asyncio.run(main())


def test_snapshot_cypher_parameters_of_any_name(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            async with conn.transaction(read_only=True):
                for query in (conn.cypher, conn.read_cypher):
                    result = await query("RETURN $method AS a, $transaction AS b", method="GET", transaction="tx")
                    assert result.data() == [{"a": "GET", "b": "tx"}]

    asyncio.run(run())


def test_close_waits_for_the_transaction_of_another_task(tmp_path):
    async def main():
        conn = await humemdb.connect_async(tmp_path / "m.db")
        await conn.execute("CREATE TABLE t(a)")
        inside = asyncio.Event()

        async def write():
            async with conn.transaction():
                inside.set()
                await conn.execute("INSERT INTO t VALUES (1)")
                await asyncio.sleep(0.1)
                await conn.execute("INSERT INTO t VALUES (2)")

        task = asyncio.create_task(write())
        await inside.wait()
        await conn.close()
        await task

    asyncio.run(main())
    conn = humemdb.connect(tmp_path / "m.db")
    assert conn.execute("SELECT count(*) FROM t").fetchone() == (2,)
    conn.close()


def test_a_cancelled_start_leaves_no_server(tmp_path):
    async def main():
        starting = server(tmp_path / "m.db")
        task = asyncio.create_task(starting.__aenter__())
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert starting._process is None

    asyncio.run(main())
    # the file is free
    with server(tmp_path / "m.db"):
        pass


def test_nan_and_complex_parameters(remote, tmp_path):
    np = pytest.importorskip("numpy")
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            for value in ([math.nan], {"a": [math.nan]}, np.float32("nan")):
                with pytest.raises(humemdb.NotSupportedError, match=r"\$x"):
                    conn.cypher("RETURN $x", x=value)
            with pytest.raises(humemdb.ProgrammingError):
                conn.execute("SELECT ?", [np.complex64(1 + 2j)])


@pytest.mark.parametrize("answer", [{}, {"ok": True}, {"error": "x"}])
def test_a_service_that_is_no_humemdb(answer):
    with answering({}, first=answer) as url:
        with pytest.raises(humemdb.InterfaceError, match="not as a HumemDB server"):
            humemdb.connect(url, token="t")


def test_a_long_comment_takes_no_time(remote):
    assert remote.execute("-" * 5000 + "\nSELECT 1").fetchone() == (1,)
    assert remote.execute("/*" + "*" * 5000 + "/ SELECT 1").fetchone() == (1,)


def test_a_vector_goes_from_step_to_step(remote, tmp_path):
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            conn.execute("CREATE TABLE doc(id INTEGER PRIMARY KEY, e BLOB)")
            conn.cypher(
                "CREATE VECTOR INDEX doc_e IF NOT EXISTS FOR (d:doc) ON (d.e) OPTIONS {indexConfig: "
                "{`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}"
            )
            conn.cypher("CREATE (:doc {id: 1, e: [0.1, 0.2]})")
            conn.batch(
                [
                    {"cypher": "MATCH (d:doc) RETURN d.e AS e"},
                    {"sql": "INSERT INTO doc VALUES (2, ?)", "params": [{"$step": 0, "column": "e"}]},
                ]
            )
            assert conn.execute("SELECT count(DISTINCT e), count(*) FROM doc").fetchone() == (1, 2)


def test_a_list_of_numbers_is_no_vector(remote, tmp_path):
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            conn.execute("CREATE TABLE t(a)")
            with pytest.raises(humemdb.Error):
                conn.batch(
                    [
                        {"cypher": "RETURN [1, 2] AS xs"},
                        {"sql": "INSERT INTO t VALUES (?)", "params": [{"$step": 0, "column": "xs"}]},
                    ]
                )
            assert conn.execute("SELECT count(*) FROM t").fetchone() == (0,)


def test_a_parameter_given_twice_is_refused(remote, tmp_path):
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            with pytest.raises(humemdb.ProgrammingError, match="given twice") as e:
                conn.cypher("RETURN $x AS x", {"x": 1}, x=2)
            assert e.value.code == "misuse"


def test_a_deep_map_is_decoded_once(remote):
    deep = 1
    for _ in range(40):
        deep = {"_type": deep}
    assert remote.cypher("RETURN $x AS x", x=deep).records[0]["x"] == deep


def test_executemany_with_a_cut_answer(tmp_path):
    with server(tmp_path / "m.db", "--row-limit", "1") as running:
        with contextlib.closing(humemdb.connect(running.url, token=running.token)) as conn:
            conn.execute("CREATE TABLE t(a)")
            with pytest.raises(humemdb.DataError):
                conn.executemany("INSERT INTO t VALUES (?), (?) RETURNING a", [(1, 2)])


def test_close_while_an_async_connection_opens(tmp_path):
    async def main():
        conn = humemdb.connect_async(tmp_path / "m.db")
        opening = asyncio.ensure_future(conn._open())
        await asyncio.sleep(0)
        await conn.close()
        with pytest.raises(humemdb.ProgrammingError, match="closed while it opened"):
            await opening
        never = humemdb.connect_async(tmp_path / "m.db")
        await never.close()
        with pytest.raises(humemdb.ProgrammingError, match="closed"):
            await never

    asyncio.run(main())
    # the file is free again
    humemdb.connect(tmp_path / "m.db").close()


def test_the_answers_of_an_async_connection_run_nothing(tmp_path):
    async def main():
        conn = await humemdb.connect_async(tmp_path / "m.db")
        rows = await conn.execute("SELECT 1 AS a")
        assert rows.description[0][0] == "a" and list(rows) == [(1,)]
        with pytest.raises(AttributeError, match="await"):
            rows.execute("BEGIN")
        assert not hasattr(iter(rows), "execute")
        first, second = asyncio.create_task(conn.close()), asyncio.create_task(conn.close())
        await asyncio.gather(first, second)
        with pytest.raises(humemdb.ProgrammingError):
            await conn.execute("SELECT 1")

    asyncio.run(main())


def test_options_belong_to_one_kind_of_connect(tmp_path):
    with pytest.raises(TypeError, match="token"):
        humemdb.connect(tmp_path / "m.db", token="t")
    with pytest.raises(TypeError, match="readers"):
        humemdb.connect("http://127.0.0.1:1", token="t", readers=1)


def test_a_file_held_by_another_process_names_serve(path):
    conn = humemdb.connect(path)
    conn.execute("CREATE TABLE t(a)")
    code = (
        "import sqlite3, sys\n"
        "other = sqlite3.connect(sys.argv[1], isolation_level=None)\n"
        "other.execute('BEGIN EXCLUSIVE')\n"
        "print('held', flush=True)\n"
        "sys.stdin.read()"
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", code, str(path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    try:
        assert holder.stdout.readline() == "held\n", sqlite3.sqlite_version
        for call in (
            lambda: conn.execute("INSERT INTO t VALUES (1)"),
            lambda: conn.batch([{"sql": "INSERT INTO t VALUES (1)"}]),
        ):
            with pytest.raises(humemdb.OperationalError) as e:
                call()
            assert e.value.code == "busy" and "humemdb serve" in e.value.fix
    finally:
        holder.communicate("")
        conn.close()


def test_import_uses_the_string_value_of_an_enum(remote, tmp_path):
    class Label(str, enum.Enum):
        PERSON = "person"

    source = tmp_path / "people.csv"
    source.write_bytes(b"id,name\n1,Ada\n")
    with contextlib.closing(humemdb.connect(tmp_path / "own.db")) as own:
        for conn in (own, remote):
            assert conn.import_file(source, node=Label.PERSON, key="id").name == "person"


@pytest.mark.parametrize("reported_size", [0, 1, 100])
def test_upload_with_an_inaccurate_reported_size(tmp_path, reported_size):
    from humemdb._client import _upload

    source = tmp_path / "source.csv"
    source.write_bytes(b"id,name\n1,Ada\n")
    with source.open("rb") as file:
        before = os.fstat(file.fileno())
        # Simulate a filesystem that reports a stable but incorrect size.
        from unittest.mock import patch

        info = os.stat_result((*before[:6], reported_size, *before[7:]))
        with patch("os.fstat", return_value=info), patch("os.stat", return_value=info):
            assert b"".join(_upload(source, file, info)) == b"id,name\n1,Ada\n"
