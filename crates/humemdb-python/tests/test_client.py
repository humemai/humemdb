"""``connect(url)`` and ``connect_async``: one set of cases through every form, each compared with
the embedded connection, and what only a server connection does."""

import asyncio
import contextlib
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
        lambda: remote.transaction(),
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


def test_a_server_has_no_async_transaction(running):
    async def run():
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            with pytest.raises(humemdb.NotSupportedError, match="batch"):
                async with conn.transaction():
                    pass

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
