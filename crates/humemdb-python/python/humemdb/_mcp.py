"""Forward MCP stdio messages to the local, sessionless HumemDB server."""

import argparse
import json
import os
import sys

import httpx2

from ._client import DEFAULT_TIMEOUT


def _forward(client: httpx2.Client, line: bytes) -> bytes | None:
    request = json.loads(line.decode("utf-8"))
    if not isinstance(request, dict) or request.get("jsonrpc") != "2.0" or not isinstance(request.get("method"), str):
        raise ValueError
    if "id" in request and type(request["id"]) not in (str, int):
        raise ValueError
    response = client.post("/mcp", content=line)
    response.raise_for_status()
    if "id" not in request and response.status_code == 202:
        return None
    if response.status_code != 200 or response.headers.get("content-type", "").split(";")[0] != "application/json":
        raise ValueError

    answer = response.json()
    if (
        not isinstance(answer, dict)
        or answer.get("jsonrpc") != "2.0"
        or "id" not in request
        or type(answer.get("id")) is not type(request["id"])
        or answer["id"] != request["id"]
        or ("result" in answer) == ("error" in answer)
    ):
        raise ValueError
    if request.get("method") == "initialize" and "result" in answer:
        client.headers["MCP-Protocol-Version"] = answer["result"]["protocolVersion"]
    # Even a pretty-printed HTTP reply must be one line on stdout.
    return json.dumps(answer, allow_nan=False, separators=(",", ":")).encode() + b"\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="humemdb mcp",
        description="Pass MCP messages on stdin and stdout to a local HumemDB server. Set HUMEMDB_TOKEN.",
    )
    parser.add_argument("--port", type=int, default=8080, help="server port on 127.0.0.1 (default 8080)")
    args = parser.parse_args(argv)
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
            timeout=DEFAULT_TIMEOUT,
            trust_env=False,
            follow_redirects=False,
        ) as client:
            for line in sys.stdin.buffer:
                answer = _forward(client, line)
                if answer is not None:
                    sys.stdout.buffer.write(answer)
                    sys.stdout.buffer.flush()
    except httpx2.HTTPStatusError as error:
        print(f"humemdb mcp: server returned HTTP {error.response.status_code}", file=sys.stderr)
        return 1
    except httpx2.HTTPError:
        print("humemdb mcp: request failed. Check the server before resending a write.", file=sys.stderr)
        return 1
    except (ValueError, KeyError, TypeError, RecursionError):
        print("humemdb mcp: invalid MCP message", file=sys.stderr)
        return 1
    return 0
