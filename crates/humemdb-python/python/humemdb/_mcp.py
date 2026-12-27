"""Forward MCP stdio messages to the local, sessionless HumemDB server."""

import argparse
import base64
import errno
import json
import os
import sys

import httpx2

from ._client import DEFAULT_TIMEOUT


def _error(request_id: str | int | None, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}


def _reject_constant(_: str) -> None:
    # json.loads also accepts NaN and Infinity, which are outside JSON.
    raise ValueError


def _parse_int(text: str) -> int | None:
    # Only the envelope is inspected here. Leave larger arguments in the original bytes for the server.
    # A signed 64-bit integer occupies at most 20 characters, including the sign.
    return int(text) if len(text) <= 20 else None


def _version(value: object) -> str:
    if (
        not isinstance(value, str)
        or not value.isascii()
        or not value.isprintable()
        or not value
        or value != value.strip()
    ):
        raise ValueError
    return value


def _headers(client: httpx2.Client, method: str, params: dict) -> dict[str, str]:
    # From 2026-07-28 each request carries its own version and routing information.
    meta = params.get("_meta", {})
    version = meta.get("io.modelcontextprotocol/protocolVersion", client.headers.get("MCP-Protocol-Version"))
    if version is None:
        return {}
    version = _version(version)
    headers = {"MCP-Protocol-Version": version}
    if version >= "2026-07-28":
        headers["Mcp-Method"] = method
        key = {
            "tools/call": "name",
            "prompts/get": "name",
            "resources/read": "uri",
            "resources/subscribe": "uri",
            "resources/unsubscribe": "uri",
            "tasks/get": "taskId",
            "tasks/update": "taskId",
            "tasks/cancel": "taskId",
        }.get(method)
        if key and isinstance(name := params.get(key), str):
            if not name.isascii() or not name.isprintable() or name != name.strip() or name.startswith("=?base64?"):
                name = "=?base64?" + base64.b64encode(name.encode()).decode() + "?="
            headers["Mcp-Name"] = name
    return headers


def _reply(client: httpx2.Client, request: dict, response: httpx2.Response) -> dict:
    if response.headers.get("content-type", "").split(";")[0] != "application/json":
        raise ValueError

    answer = response.json(parse_constant=_reject_constant)
    if (
        not isinstance(answer, dict)
        or answer.get("jsonrpc") != "2.0"
        or type(answer.get("id")) is not type(request["id"])
        or answer["id"] != request["id"]
        or ("result" in answer) == ("error" in answer)
        or (response.status_code != 200 and "error" not in answer)
    ):
        raise ValueError
    if "error" in answer:
        error = answer["error"]
        if (
            not isinstance(error, dict)
            or type(error.get("code")) is not int
            or not isinstance(error.get("message"), str)
        ):
            raise ValueError
    if request.get("method") == "initialize" and "result" in answer:
        client.headers["MCP-Protocol-Version"] = _version(answer["result"]["protocolVersion"])
    return answer


def _failure(request_id: str | int | None, status: int) -> dict:
    if status == 400:
        return _error(request_id, -32602, "HumemDB rejected the request (HTTP 400). Check the parameters.")
    if status == 413:
        return _error(request_id, -32000, "Request exceeds the server's size limit (HTTP 413).")
    if status == 415:
        return _error(request_id, -32600, "HumemDB rejected the request's content type (HTTP 415).")
    return _error(
        request_id, -32000, "No valid reply from HumemDB. A write may have been saved. Check before resending."
    )


def _diagnostic(message: str) -> None:
    # A missing stderr makes print fall back to stdout, which belongs to the protocol.
    if sys.stderr is not None:
        try:
            print(message, file=sys.stderr)
        except (OSError, ValueError):
            pass


def _forward(client: httpx2.Client, line: bytes) -> dict | None:
    try:
        request = json.loads(line.decode("utf-8"), parse_int=_parse_int, parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        return _error(None, -32700, "Parse error")
    if isinstance(request, dict) and "method" not in request and ("result" in request or "error" in request):
        # The sessionless server never requests anything from the client. Never reply to a response.
        return None
    if not isinstance(request, dict) or ("id" in request and type(request["id"]) not in (str, int)):
        return _error(None, -32600, "Invalid request")
    request_id = request.get("id")
    method = request.get("method")
    params = request.get("params", {})
    if (
        request.get("jsonrpc") != "2.0"
        or not isinstance(method, str)
        or not method
        or not method.isascii()
        or not method.isprintable()
        or method != method.strip()
        or not isinstance(params, dict)
        or not isinstance(params.get("_meta", {}), dict)
    ):
        if request_id is None and isinstance(method, str):
            _diagnostic("humemdb mcp: invalid notification")
            return None
        return _error(request_id, -32600, "Invalid request")
    try:
        if method == "initialize":
            client.headers.pop("MCP-Protocol-Version", None)
        headers = _headers(client, method, params)
    except ValueError:
        if request_id is None and isinstance(method, str):
            _diagnostic("humemdb mcp: invalid notification")
            return None
        return _error(request_id, -32600, "Invalid request")
    try:
        response = client.post("/mcp", content=line.rstrip(b"\r\n"), headers=headers)
    except (httpx2.ConnectError, httpx2.ConnectTimeout):
        failure = _error(request_id, -32000, "Cannot reach HumemDB. Start humemdb serve FILE or check the port.")
    except httpx2.RequestError:
        failure = _error(
            request_id,
            -32000,
            "The connection failed. A write may have been saved. Check before resending. "
            "A request over the server's --request-limit can also fail this way.",
        )
    else:
        if response.status_code == 401:
            response.raise_for_status()
        if request_id is None and response.status_code == 202:
            return None
        failure = _failure(request_id, response.status_code)
        if request_id is not None:
            try:
                return _reply(client, request, response)
            except (ValueError, KeyError, TypeError, RecursionError):
                return failure
    if request_id is None:
        _diagnostic(f"humemdb mcp: {failure['error']['message']}")
        return None
    return failure


def _write(answer: dict) -> None:
    # Even a pretty-printed HTTP reply must be one line on stdout.
    line = json.dumps(answer, separators=(",", ":")).encode() + b"\n"
    try:
        sys.stdout.buffer.write(line)
        sys.stdout.buffer.flush()
    except OSError as error:
        # Windows may report EINVAL when the reader closes its end of a pipe.
        if sys.platform == "win32" and error.errno == errno.EINVAL:
            raise BrokenPipeError from error
        raise


def main(argv: list[str]) -> int:
    file_hint = "To run a statement on a file named mcp, write ./mcp."
    parser = argparse.ArgumentParser(
        prog="humemdb mcp",
        description="Pass MCP messages on stdin and stdout to a local HumemDB server. Set HUMEMDB_TOKEN.",
        epilog=file_hint,
    )
    parser.add_argument("--port", type=int, default=8080, help="server port on 127.0.0.1 (default 8080)")
    args, extra = parser.parse_known_args(argv)
    if extra:
        parser.error(f"unexpected arguments. {file_hint}")
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    token = os.environ.get("HUMEMDB_TOKEN", "").strip()
    if not token or not token.isascii() or not token.isprintable() or " " in token:
        parser.error("set HUMEMDB_TOKEN to the server's token (printable ASCII without spaces)")

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    try:
        with httpx2.Client(
            base_url=f"http://127.0.0.1:{args.port}",
            headers=headers,
            # The server sets its own time and write-wait limits, which may exceed the client's.
            timeout=httpx2.Timeout(DEFAULT_TIMEOUT, read=None),
            trust_env=False,
            follow_redirects=False,
        ) as client:
            for line in sys.stdin.buffer:
                answer = _forward(client, line)
                if answer is not None:
                    _write(answer)
    except httpx2.HTTPStatusError as error:
        _diagnostic(f"humemdb mcp: server returned HTTP {error.response.status_code}")
        return 1
    except KeyboardInterrupt:
        return 130
    except BrokenPipeError:
        # Avoid a second flush of the closed pipe at interpreter shutdown.
        with open(os.devnull, "wb") as sink:
            os.dup2(sink.fileno(), sys.stdout.fileno())
        return 1
    return 0
