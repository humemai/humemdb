"""The stdio process passes messages to the server that owns the database."""

import json
import os
import subprocess
import sys

import httpx2

from humemdb._mcp import _forward
from humemdb.testing import server


def forward(tmp_path, port, token, *messages):
    return subprocess.run(
        [sys.executable, "-m", "humemdb", "mcp", "--port", port],
        cwd=tmp_path,
        env={**os.environ, "HUMEMDB_TOKEN": token},
        input=b"".join(
            (message if isinstance(message, bytes) else json.dumps(message, ensure_ascii=False).encode()) + b"\n"
            for message in messages
        ),
        capture_output=True,
        timeout=60,
    )


def test_stdio(tmp_path):
    hello = {
        "jsonrpc": "2.0",
        "id": 0,
        "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}},
    }
    ready = {"jsonrpc": "2.0", "method": "notifications/initialized"}
    tools = {"jsonrpc": "2.0", "id": "list", "method": "tools/list"}
    read = {
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {"name": "read", "arguments": {"sql": "SELECT ?", "params": ["雪\n茶"]}},
    }
    unknown = {"jsonrpc": "2.0", "id": 3, "method": "unknown"}
    read_token = tmp_path / "read.token"
    read_token.write_text("read-only")
    with server(tmp_path / "memory.db", "--read-token-file", str(read_token)) as running:
        port = running.url.rsplit(":", 1)[1]
        done = forward(tmp_path, port, running.token, hello, ready, tools, read, unknown)
        assert done.returncode == 0, done.stderr
        assert done.stderr == b""
        assert done.stdout.endswith(b"\n")
        start, listed, result, failure = map(json.loads, done.stdout.splitlines())
        assert start["id"] == 0 and start["result"]["serverInfo"]["name"] == "humemdb"
        assert listed["id"] == "list"
        assert [tool["name"] for tool in listed["result"]["tools"]] == ["schema", "read", "write"]
        assert result["id"] == 2
        assert json.loads(result["result"]["content"][0]["text"])["rows"] == [["雪\n茶"]]
        assert failure["id"] == 3 and failure["error"]["code"] == -32601

        done = forward(tmp_path, port, "read-only", tools)
        assert done.returncode == 0, done.stderr
        assert [tool["name"] for tool in json.loads(done.stdout)["result"]["tools"]] == ["schema", "read"]

        done = forward(tmp_path, port, "wrong-token", hello)
        assert done.returncode == 1
        assert done.stdout == b""
        assert b"HTTP 401" in done.stderr and b"wrong-token" not in done.stderr
    assert not (tmp_path / "mcp").exists()


def test_missing_token_and_invalid_port(tmp_path):
    for port, token in [("8080", ""), ("65536", "test-token")]:
        done = forward(tmp_path, port, token)
        assert done.returncode == 2
        assert not done.stdout
        assert b"test-token" not in done.stderr


def test_bad_requests_leave_the_next_request_usable(tmp_path):
    with server(tmp_path / "memory.db", "--request-limit", "512") as running:
        port = running.url.rsplit(":", 1)[1]
        call = {"jsonrpc": "2.0", "method": "tools/call"}
        invalid = {**call, "id": 1, "params": {"name": "read", "arguments": {"sql": "SELECT ?", "params": [10**40]}}}
        large = {**call, "id": "large", "params": {"name": "read", "arguments": {"sql": "x" * 512}}}
        ping = {"jsonrpc": "2.0", "method": "ping", "id": 3}
        done = forward(tmp_path, port, running.token, b"{", {"id": 0}, invalid, large, ping)
        assert done.returncode == 0, done.stderr
        assert str(10**40).encode() not in done.stdout
        malformed, wrong, refused, too_large, ok = map(json.loads, done.stdout.splitlines())
        assert malformed["id"] is None and malformed["error"]["code"] == -32700
        assert wrong["id"] == 0 and wrong["error"]["code"] == -32600
        assert refused["id"] == 1 and "HTTP 400" in refused["error"]["message"]
        assert too_large["id"] == "large" and "HTTP 413" in too_large["error"]["message"]
        assert ok == {"jsonrpc": "2.0", "id": 3, "result": {}}


def test_large_integer_argument_keeps_the_request_id(tmp_path):
    digits = b"1" * 5000
    call = (
        b'{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"read",'
        b'"arguments":{"sql":"SELECT ?","params":[' + digits + b"]}}}"
    )
    invalid_id = b'{"jsonrpc":"2.0","id":' + digits + b',"method":"ping"}'
    with server(tmp_path / "memory.db") as running:
        done = forward(tmp_path, running.url.rsplit(":", 1)[1], running.token, call, invalid_id)
        assert done.returncode == 0, done.stderr
        refused, invalid = map(json.loads, done.stdout.splitlines())
        assert refused["id"] == 42 and "HTTP 400" in refused["error"]["message"]
        assert invalid["id"] is None and invalid["error"]["code"] == -32600


def test_invalid_initialize_version_does_not_change_headers():
    def reply(request):
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": version}})

    with httpx2.Client(base_url="http://127.0.0.1", transport=httpx2.MockTransport(reply)) as client:
        for version in (1234, "雪", "bad\nheader"):
            failure = _forward(client, b'{"jsonrpc":"2.0","id":1,"method":"initialize"}')
            assert failure["id"] == 1 and failure["error"]["code"] == -32000
            assert "MCP-Protocol-Version" not in client.headers


def test_per_request_metadata_without_initialize(tmp_path):
    version = "2026-07-28"
    meta = {
        "io.modelcontextprotocol/protocolVersion": version,
        "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    discover = {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": meta}}
    future = {
        **discover,
        "id": "future",
        "params": {"_meta": {**meta, "io.modelcontextprotocol/protocolVersion": "2099-12-31"}},
    }
    unknown = {**discover, "id": 0, "method": "unknown/method"}
    tools = {**discover, "id": 2, "method": "tools/list"}
    call = {
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"_meta": meta, "name": "read", "arguments": {"sql": "SELECT 1"}},
    }
    with server(tmp_path / "memory.db") as running:
        done = forward(tmp_path, running.url.rsplit(":", 1)[1], running.token, future, unknown, discover, tools, call)
        assert done.returncode == 0, done.stderr
        unsupported, missing, info, listed, result = map(json.loads, done.stdout.splitlines())
        assert unsupported["id"] == "future" and unsupported["error"]["code"] == -32022
        assert version in unsupported["error"]["data"]["supported"]
        assert missing["id"] == 0 and missing["error"]["code"] == -32601
        assert version in info["result"]["supportedVersions"]
        assert [tool["name"] for tool in listed["result"]["tools"]] == ["schema", "read", "write"]
        assert json.loads(result["result"]["content"][0]["text"])["rows"] == [[1]]


def test_a_lost_reply_never_retries_the_write():
    calls = []

    def lose_reply(request):
        calls.append(request)
        raise httpx2.ReadError("details that must stay private")

    line = (
        b'{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"write","arguments":{"sql":"DELETE FROM t"}}}'
    )
    with httpx2.Client(base_url="http://127.0.0.1", transport=httpx2.MockTransport(lose_reply)) as client:
        failure = _forward(client, line)
    assert len(calls) == 1
    assert failure["id"] == 9
    assert "may have been saved" in failure["error"]["message"]
    assert "--request-limit" in failure["error"]["message"]
    assert "private" not in failure["error"]["message"]


def test_unreachable_server():
    def unreachable(request):
        raise httpx2.ConnectTimeout("details that must stay private")

    with httpx2.Client(base_url="http://127.0.0.1", transport=httpx2.MockTransport(unreachable)) as client:
        failure = _forward(client, b'{"jsonrpc":"2.0","id":0,"method":"ping"}')
    assert failure["id"] == 0
    message = failure["error"]["message"]
    assert "humemdb serve" in message and "port" in message
    assert "saved" not in message and "private" not in message


def test_non_success_status_needs_a_matching_error():
    def reply(request):
        return httpx2.Response(400, json=next(bodies))

    error = {"code": -32602, "message": "details that must stay private"}
    bodies = iter(
        [
            {"jsonrpc": "2.0", "id": 1, "result": {}},
            {"jsonrpc": "2.0", "id": True, "error": error},
            {"jsonrpc": "2.0", "id": 1, "error": {"message": error["message"]}},
        ]
    )
    with httpx2.Client(base_url="http://127.0.0.1", transport=httpx2.MockTransport(reply)) as client:
        for _ in range(3):
            failure = _forward(client, b'{"jsonrpc":"2.0","id":1,"method":"ping"}')
            assert failure["id"] == 1
            assert "HTTP 400" in failure["error"]["message"] and "private" not in failure["error"]["message"]


def test_unsupported_content_type_is_a_refusal():
    def reply(request):
        return httpx2.Response(415, text="Unsupported Media Type: Content-Type must be application/json")

    with httpx2.Client(base_url="http://127.0.0.1", transport=httpx2.MockTransport(reply)) as client:
        failure = _forward(client, b'{"jsonrpc":"2.0","id":1,"method":"ping"}')
    assert failure["id"] == 1
    assert "HTTP 415" in failure["error"]["message"] and "saved" not in failure["error"]["message"]


def test_a_file_named_mcp(tmp_path):
    done = subprocess.run(
        [sys.executable, "-m", "humemdb", "mcp", "SELECT 1"], cwd=tmp_path, capture_output=True, timeout=60
    )
    assert done.returncode == 2 and b"./mcp" in done.stderr
    assert not list(tmp_path.iterdir())


def test_routing_headers_and_unexpected_replies():
    def reply(request):
        assert request.headers["Mcp-Name"] == value
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {}})

    meta = {"io.modelcontextprotocol/protocolVersion": "2026-07-28"}
    with httpx2.Client(base_url="http://127.0.0.1", transport=httpx2.MockTransport(reply)) as client:
        for method, key, value in [
            ("prompts/get", "name", "welcome"),
            ("resources/read", "uri", "file:///example"),
            ("tasks/get", "taskId", "a"),
        ]:
            call = {"jsonrpc": "2.0", "id": 1, "method": method, "params": {"_meta": meta, key: value}}
            assert _forward(client, json.dumps(call).encode())["result"] == {}
        assert _forward(client, b'{"jsonrpc":"2.0","id":1,"result":{}}') is None
        assert _forward(client, b'{"jsonrpc":"2.0","id":1,"method":"ping "}')["error"]["code"] == -32600


def test_notifications_and_new_handshake(tmp_path):
    with server(tmp_path / "memory.db") as running:
        hello = {"jsonrpc": "2.0", "id": 0, "method": "initialize"}
        info = {"capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}
        versions = ["2025-06-18", "2025-11-25"]
        calls = [{**hello, "id": i, "params": {**info, "protocolVersion": v}} for i, v in enumerate(versions)]
        notice = {"jsonrpc": "2.0", "method": "notifications/initialized", "params": []}
        done = forward(tmp_path, running.url.rsplit(":", 1)[1], running.token, calls[0], notice, calls[1])
        assert done.returncode == 0, done.stderr
        assert [json.loads(line)["result"]["protocolVersion"] for line in done.stdout.splitlines()] == versions


def test_stdio_framing(monkeypatch, capsys):
    ping = b'{"jsonrpc":"2.0","id":1,"method":"ping"}'

    def reply(request):
        assert request.content == ping
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {}})

    with httpx2.Client(base_url="http://127.0.0.1", transport=httpx2.MockTransport(reply)) as client:
        monkeypatch.setattr(sys, "stderr", None)
        assert _forward(client, b'{"jsonrpc":"2.0","method":"notifications/initialized","params":[]}') is None
        assert _forward(client, ping + b"\r\n")["result"] == {}
        assert not capsys.readouterr().out
