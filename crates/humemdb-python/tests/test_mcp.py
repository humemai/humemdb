"""The stdio process passes messages to the server that owns the database."""

import json
import os
import subprocess
import sys

from humemdb.testing import server


def forward(tmp_path, port, token, *messages):
    return subprocess.run(
        [sys.executable, "-m", "humemdb", "mcp", "--port", port],
        cwd=tmp_path,
        env={**os.environ, "HUMEMDB_TOKEN": token},
        input=b"".join(json.dumps(message, ensure_ascii=False).encode() + b"\n" for message in messages),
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
