# Server

`humemdb serve` lets several programs and agents share one HumemDB file: one process owns the file, and the others ask it over HTTP. Added in 0.9.0. SQL reads can also return [Arrow IPC](#read-sql-as-arrow).

## Start

```console
$ humemdb serve memory.db
humemdb serve: a new token (set HUMEMDB_TOKEN to keep one): 4f1c...
humemdb serve: memory.db on http://127.0.0.1:8080
```

The command comes with the `humemdb` package and runs as a process of its own. One server serves one file, and a second one on the same file stops with an error that names the first. The server keeps a lock file beside the database, `memory.db-server-lock`, and says in `memory.db-server-lock-owner` who holds it. To run a statement on a file that is named `serve`, write `./serve`.

| Option | What it does | Default |
|---|---|---|
| `--listen ADDRESS:PORT` | where to listen | `127.0.0.1:8080` |
| `--allow-host NAME` | a `Host` name to accept besides `localhost`, `127.0.0.1`, and `[::1]`; repeat it for more, or set `HUMEMDB_ALLOW_HOST` (separated by commas) | none |
| `--token-file PATH`, `--read-token-file PATH` | read a token from a file | |
| `--durability relaxed` or `strict` | [what a commit promises](transactions.md#durability) | `relaxed` |
| `--search-list-size N` | the candidates that a vector search takes from its index: fewer reads less and can find fewer of the right rows ([search list](cypher.md#search-list)), 1 to 10,000; added in 0.12.0 | 200, or `3 * k` if that is more |
| `--write-wait SECONDS` | how long a write waits for the writes before it | 5 |
| `--transaction-idle-limit SECONDS`, `--transaction-time-limit SECONDS` | how long [a transaction that writes](#transactions-that-write) may wait for its next request, and stay open | 5, 30 |
| `--time-limit SECONDS`, `--row-limit ROWS`, `--answer-limit BYTES`, `--request-limit BYTES` | [the limits of one request](#limits) | 30, 10,000, 32 MiB, 10 MiB |

Ctrl-C and SIGTERM start no new write, let the running one finish, roll back the transactions that are open, and close the file. A second signal stops the running write, which is rolled back. A container runtime kills a process some seconds after it asks it to stop (Docker after 10), and a write that is cut there is rolled back too: give it more time (`docker stop --timeout`, or `--stop-timeout` at `docker run`) if your writes are longer.

## Container and program file

The server also comes without Python: as a container image and as a program in one file. Both have `humemdb serve` only, not `humemdb FILE STATEMENT`, with the same engine. Added in 0.9.0.

### Container

```console
$ export HUMEMDB_TOKEN=secret
$ docker run -p 127.0.0.1:8080:8080 -e HUMEMDB_TOKEN -v humemdb:/data ghcr.io/humemai/humemdb
```

The image `ghcr.io/humemai/humemdb` is for `linux/amd64` and `linux/arm64`, with a tag for each version and `latest`. The file is `/data/memory.db`, here in the volume `humemdb`. The server runs as the user 65532, not as root, and the image has no shell.

- **Port.** Inside the container the server listens on `0.0.0.0:8080`, so `-p` decides who reaches it. Keep `127.0.0.1:` in front: without it, other machines reach the port, and there is [no TLS](#https-with-a-proxy).
- **Docker before 28.0.0.** There, `127.0.0.1:` is not enough: [hosts within the same L2 segment (for example, hosts connected to the same network switch) can reach ports published to localhost](https://docs.docker.com/engine/network/port-publishing/). Use Docker 28.0.0 or later.
- **Options** follow the file, and the file must then be named: `... ghcr.io/humemai/humemdb /data/memory.db --time-limit 60`.
- **A folder of yours** in place of the volume: make it first, and run as yourself, `-v "$PWD/data:/data" --user "$(id -u):$(id -g)"`.
- **Stop.** `docker stop` sends SIGTERM, and the server closes the file. For long writes, see [Start](#start).

### Program file

Each [release on GitHub](https://github.com/humemai/humemdb/releases) has the program for these platforms, the file `SHA256SUMS`, and in each archive the license texts of what the program contains.

| Platform | File |
|---|---|
| Linux x86-64, glibc 2.28 or later | `humemdb-VERSION-x86_64-unknown-linux-gnu.tar.gz` |
| Linux Arm64, glibc 2.28 or later | `humemdb-VERSION-aarch64-unknown-linux-gnu.tar.gz` |
| Linux x86-64 with musl, such as Alpine | `humemdb-VERSION-x86_64-unknown-linux-musl.tar.gz` |
| macOS on Apple silicon | `humemdb-VERSION-aarch64-apple-darwin.tar.gz` |
| Windows x86-64 | `humemdb-VERSION-x86_64-pc-windows-msvc.zip` |

With the archive and `SHA256SUMS` in one folder (on macOS, `shasum -a 256` in place of `sha256sum`):

```console
$ sha256sum --check --ignore-missing SHA256SUMS
$ tar -xzf humemdb-0.13.0-x86_64-unknown-linux-gnu.tar.gz
$ ./humemdb-0.13.0-x86_64-unknown-linux-gnu/humemdb serve memory.db
```

## Connect

Every route but `/health` needs the header `Authorization: Bearer <token>`. The token comes from `--token-file`, else from `HUMEMDB_TOKEN`, else the server makes a new one and prints it. A second, optional token from `HUMEMDB_READ_TOKEN` or `--read-token-file` can only read. A token is never a command-line argument, which other users of the machine can read.

```console
$ export HUMEMDB_TOKEN=secret HUMEMDB_READ_TOKEN=look
$ humemdb serve memory.db
```

```console
$ curl http://127.0.0.1:8080/v1/sql -H "Authorization: Bearer secret" \
  -d '{"query": "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)"}'
```

## Python

`humemdb.connect` takes the server's URL where it took a file. `execute`, `executemany`, `cypher`, `read`, `read_cypher`, `import_file`, `import_arrow`, and `batch` stay as they are, with the same cursors, records, and exceptions.

```python
import humemdb
from humemdb.testing import server

# for a test or a notebook: a server as a process of its own, stopped when the block ends
with server("shared.db") as running:
    conn = humemdb.connect(running.url, token=running.token)  # or HUMEMDB_TOKEN
    conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
    conn.execute("CREATE TABLE note(person INTEGER REFERENCES person, text TEXT)")
    # several statements as one transaction, on a server and on a file
    conn.batch(
        [
            {"sql": "INSERT INTO person(name) VALUES (?) RETURNING id", "params": ["Ada"]},
            {"sql": "INSERT INTO note VALUES (?, ?)", "params": [{"$step": 0, "column": "id"}, "likes tea"]},
        ]
    )
    print(conn.execute("SELECT name, text FROM person JOIN note ON person = id").fetchall())
    print(conn.cypher("MATCH (p:person) RETURN p.name AS name").data())
    conn.close()
```

```text
[('Ada', 'likes tea')]
[{'name': 'Ada'}]
```

For asyncio, `humemdb.connect_async` takes a URL or a file, and the calls are awaited. The cursor or result that a call returns already has its rows. `async with` closes the connection. Tasks may share one connection. On a file their calls run one after another, and `async with conn.transaction():` makes the calls of the other tasks wait until the block ends.

```python
import asyncio


async def main():
    async with server("shared.db") as running:
        async with humemdb.connect_async(running.url, token=running.token) as conn:
            add = "INSERT INTO person(name) VALUES (?)"
            await asyncio.gather(conn.execute(add, ["Grace"]), conn.execute(add, ["Edsger"]))
            cursor = await conn.execute("SELECT count(*) FROM person")
            print(cursor.fetchone())


asyncio.run(main())
```

```text
(3,)
```

`batch()` on a file is a [transaction block](transactions.md): when threads share a connection, a statement of another thread runs in it, so give each thread its own `connect()`.

What differs on a server:

| On a file | On a server |
|---|---|
| `transaction()` | [the server ends one that waits too long](#transactions-that-write) |
| `transaction(read_only=True)` | [a short read snapshot](#read-only-transactions) |
| `with conn:`, `BEGIN`, `commit()`, `rollback()` | raise. Use `with conn.transaction():`. To close at the end of a block, use `contextlib.closing(conn)` |
| `limits()` | not used: [the limits of the server](#limits) hold |
| `explain()`, `advise()`, `enable_checksums()`, `executescript()` | raise: run them on the file while no server has it |
| `engine` of a cursor or result | None |
| Arrow from a cursor or result | use [`read_arrow()`](#read-sql-as-arrow) for synchronous SQL reads, or `fetchall()` or `data()` for Python values |
| `import_file` | sends the local file to the server for [one import](#import-a-file) |
| `import_arrow` | sends an [Arrow IPC stream](#import-arrow-data) using `pyarrow` on the client |

- **Answers are whole or an error.** When the server cuts an answer at its limit of rows or size, the call raises `DataError` with the code `too_large`. What it wrote is saved: do not send a write again.
- **No statement is sent twice.** The client never retries one by itself. It only asks once more what became of [a transaction](#transactions-that-write) whose commit got no reply. When all 32 connections are busy, a request now waits up to `timeout` (default 60 seconds) for one to become free. If that wait expires, nothing was sent. After a timeout during the request or a lost reply, check whether a write was saved before sending it again.
- A cancelled task stops waiting, but a call that has started runs to its end.

## Routes

| Route | Does |
|---|---|
| `POST /v1/sql` | one SQL statement: `{"query": ..., "params": [...]}` |
| `POST /v1/sql/arrow` | one [read-only SQL statement](#read-sql-as-arrow) with an Arrow IPC answer |
| `POST /v1/cypher` | one Cypher statement: `{"query": ..., "params": {...}}` |
| `POST /v1/batch` | several statements as one transaction |
| `POST /v1/transaction/{begin,sql,cypher,batch,commit,rollback}` | [a transaction over several requests](#transactions-that-write) |
| `POST /v1/import` | [a file](#import-a-file) or [Arrow data](#import-arrow-data) as one transaction |
| `GET /v1/schema` | tables, labels, relationship types, and indexes |
| `POST /mcp` | [tools for agents](#agents-mcp) |
| `GET /health` | `{"ok": true}` when reads work and writes move; no token, no data |

A JSON answer of one statement has `columns`, `rows`, and `truncated`. An SQL `INSERT`, `UPDATE`, or `DELETE` adds `changes` and `last_insert_rowid`, a Cypher write adds `counters`, and Cypher may add `notices`.

```http
POST /v1/cypher
{"query": "MATCH (p:person {name: $name}) RETURN p.name AS name", "params": {"name": "Ada"}}

{"columns":["name"],"rows":[["Ada"]],"truncated":false}
```

In a batch, each statement has `sql` or `cypher`, and `params`. A parameter `{"$step": 0, "column": "id"}` takes the value of that column in the first row of statement 0. If a statement fails, or the step has no row, nothing of the batch is written.

```http
POST /v1/batch
{"statements": [
  {"sql": "INSERT INTO person(name) VALUES (?) RETURNING id", "params": ["Ada"]},
  {"sql": "INSERT INTO note(person, text) VALUES (?, ?)", "params": [{"$step": 0, "column": "id"}, "likes tea"]}
]}

{"results":[{"changes":1,"columns":["id"],"last_insert_rowid":1,"rows":[[1]],"truncated":false},{"changes":1,"columns":[],"last_insert_rowid":1,"rows":[],"truncated":false}]}
```

`BEGIN`, `COMMIT`, and `ROLLBACK` cannot be sent as SQL. Use a batch, or [a transaction over several requests](#transactions-that-write).

## Transactions that write

Use `with conn.transaction():` or `async with conn.transaction():` to read, decide, and then write, with no other writer in between. The block is committed when it ends and rolled back when it raises, as on a file.

```python
with server("shared.db") as running:
    conn = humemdb.connect(running.url, token=running.token)
    conn.execute("CREATE TABLE account(id INTEGER PRIMARY KEY, balance INTEGER)")
    conn.execute("INSERT INTO account VALUES (1, 100)")
    with conn.transaction():
        (balance,) = conn.execute("SELECT balance FROM account WHERE id = 1").fetchone()
        if balance >= 30:
            conn.execute("UPDATE account SET balance = balance - 30 WHERE id = 1")
    print(conn.execute("SELECT balance FROM account").fetchone())
    conn.close()
```

```text
(70,)
```

SQLite has one writer at a time, so while the block is open every other write and every other such transaction waits, for `--write-wait` seconds at most, and then gets `busy`. Reads go on and see the last commit. Keep the block short: do not wait for a person or a model inside it.

The server rolls back a transaction that waits more than 5 seconds for its next request (`--transaction-idle-limit`) or has been open for 30 seconds (`--transaction-time-limit`), so that a client that disappeared does not hold the writer. A statement may run for what is left of the 30 seconds at most. The next statement or commit then raises `OperationalError` with the code `rolled_back`, and nothing of the transaction is saved. With both waits at 5 seconds, a writer that started to wait just after the last request of an abandoned transaction can get `busy` shortly before the server ends it.

Inside the block, use `execute`, `executemany`, and `cypher`. As on a file, `read()`, `read_cypher()`, and `batch()` raise there, a statement that fails leaves the earlier ones in the transaction, and a failed `executemany` saves none of its own rows. Unlike on a file, `import_file`, `import_arrow`, and `read_arrow` raise too: run them outside the block. The rules of [the read-only block](#read-only-transactions) for threads and tasks hold here as well: a thread or task that did not open the block is not in it, and its writes wait.

Over HTTP, post `{"read_only":false}` to `/v1/transaction/begin` with the token that may write. It waits for the writes before it and answers `{"transaction":"ID","idle_timeout_s":5,"timeout_s":30}`. The statement routes are those of [the read-only transaction](#read-only-transactions). `/v1/transaction/batch` takes `{"transaction":"ID","batch":{"statements":[...]}}` and runs all of those statements or none, with `$step` as in `/v1/batch`. End with `commit` or `rollback`.

If the reply to a commit is lost, post the same commit again with the same token. The server remembers how the last 1,024 write transactions ended, for 5 minutes, and runs nothing twice: `{"ended":true}` means that it was committed, `rolled_back` that it was not, and `busy` that the commit is still running. `not_found` means that the server does not know, for example after a restart: check the data before you write again. The Python client asks once more by itself, and raises the first error when it still cannot tell.

## Read-only transactions

Use `with conn.transaction(read_only=True):` or `async with conn.transaction(read_only=True):` to read one state of the database while others write. Inside the block, use `execute`, `read`, `cypher`, or `read_cypher`. Each thread or async task has its own scope. The client ends the snapshot on exit and never retries a request.

Keep the entire block in the thread or task that opened it. Never yield from a generator inside the block or move it to another thread or task. Calls in an independent context run outside the snapshot and can write. If the task ends with a snapshot still open, the client rolls it back.

Await calls directly inside the block. A child task that inherits the block's context must open its own read-only block to use the connection. Calls outside a block in that task raise `ProgrammingError` while the parent's block is open. This also applies to `asyncio.wait_for` with a timeout on Python 3.11, which runs the call in another task. Use `asyncio.timeout` around a direct await. Independent tasks can share the connection, including tasks started before the block or with `asyncio.create_task(..., context=contextvars.Context())`.

Over HTTP, post `{"read_only":true}` to `/v1/transaction/begin`. The answer gives an opaque ID in `transaction`, with `idle_timeout_s` and `timeout_s`. Use the same bearer token throughout. Post the ID and a normal statement to `/v1/transaction/sql` or `/v1/transaction/cypher`, for example `{"transaction":"ID","statement":{"query":"SELECT count(*) FROM person"}}`. The usual result and request limits apply. Post `{"transaction":"ID"}` to `/v1/transaction/commit` or `/v1/transaction/rollback` to release the snapshot. Both return `{"ended":true}`.

The request size and JSON nesting limits apply to the entire body, including the transaction ID and the outer object around the statement. A statement at either limit may fit on `/v1/sql` or `/v1/cypher` and exceed it inside a snapshot.

An async task cancelled during a snapshot stops waiting. If a request has already started, cleanup continues in the background and `await conn.close()` waits for it. A normal exit still reports an expired snapshot, even after successful reads.

A snapshot can delay WAL checkpoints. The server allows eight open snapshots and expires each after 10 seconds idle or 30 seconds total. The server measures both limits. The idle clock restarts when a statement finishes, so network delays and time waiting on the client between requests count toward it. A command in progress uses at most the remaining lifetime as its time limit. A missing, expired, ended, or differently owned ID gives `not_found` (404). A ninth snapshot or a concurrent statement or commit on one ID gives `busy` (503). A rollback during a read revokes the ID immediately and asks the engine to stop the read. The reader returns to the pool when that call finishes. If a reply is lost, the client cannot confirm the outcome. An abandoned snapshot expires on the server.

## Read SQL as Arrow

For a bulk read over HTTP, install `pyarrow` on the client with `uv add pyarrow`. The synchronous server connection's `read_arrow(sql, parameters)` returns a `pyarrow.Table`. For example, export the rows of an existing `document(id, embedding)` table to a local Arrow file.

```console
>>> import humemdb
>>> import pyarrow as pa
>>> from contextlib import closing
>>> with closing(humemdb.connect("http://127.0.0.1:8080")) as conn:
...     rows = conn.read_arrow("SELECT id, embedding FROM document WHERE id >= ? ORDER BY id", [100])
...     with pa.ipc.new_file("documents.arrow", rows.schema) as out:
...         out.write_table(rows)
```

Set `HUMEMDB_TOKEN` to a read or write token. The result uses the stored SQL values to choose each column's type. BLOBs, including vector bytes, travel as Arrow binary data. NULLs stay null. An empty or entirely null column has type `null`. The client holds the whole answer in memory.

`POST /v1/sql/arrow` accepts the same JSON request as `/v1/sql`, including lower limits. It only reads, even with a write token or `"read": false`. Success returns an uncompressed Arrow IPC stream with content type `application/vnd.apache.arrow.stream`. Errors use the usual JSON body. If the result exceeds the row or value size limit, the server returns `too_large` (HTTP 413) before sending any rows. The client never retries a request.

## Import a file

Server imports require version 0.10.0 or later on both ends.

`conn.import_file("people.csv", table="person", key="id")` reads the file on the client and sends its bytes to the server. The server runs the [same importer](data-models.md#load-a-csv-or-json-file) as an embedded connection and returns the same `ImportResult`. The client infers the format from the extension unless you pass `format=`. A duplicate key fails the import by default. Use `on_conflict="ignore"` to skip it or `on_conflict="replace"` to update the columns in the file.

Send the raw file as the body of `POST /v1/import` with a write token. Put the options in the URL query string, percent-encoded as needed. Set `format` to `csv`, `jsonl`, or `json`, and name exactly one target with `table`, `documents`, `node`, or `relationship`. The other options are `key`, `source`, `target`, `source_key`, `target_key`, and `on_conflict`. The server receives no path.

```console
$ curl 'http://127.0.0.1:8080/v1/import?format=csv&table=person&key=id' \
  -H "Authorization: Bearer secret" -H "Content-Type: application/octet-stream" \
  --data-binary @people.csv
```

The answer has `name`, `rows`, `created`, `skipped`, `columns` (pairs of names and types), and `statement` (the statement that created the table, or `null`). The server needs free space and write access in the system temporary directory. It streams the body into a private temporary file and joins the write queue only after the upload is complete. A failed import rolls back the whole transaction.

The [request limit](#limits) applies to the file, including a chunked upload. The upload and import share the time limit. Up to four imports can be in progress, including uploads and those waiting for the writer. The server rejects a fifth with `busy`.

The server can reject an upload before reading the whole body, for example when all upload slots are in use, the token is read-only, or the file exceeds the request limit. A client still sending data may see a connection error before it receives the error response. If the connection breaks, check the database before retrying a write.

## Import Arrow data

For `conn.import_arrow(data, table="person", key="id")` over a URL, install `pyarrow` on the client with `uv add pyarrow`. The client reads any object with `__arrow_c_stream__`, splits large batches by row count and size, and sends each part in HTTP chunks. It buffers the current part and its IPC messages in memory and needs no temporary file. The producer controls the size of its own batches.

Producing batches now takes place during the upload. Once the request starts it occupies one of the four import slots, and production time counts toward the server’s `--time-limit`. For a slow source, prepare the data before calling `import_arrow` or configure a longer server limit. Avoid starting another import from the producer. Nested imports compete for the same slots.

The server stages the upload in a private temporary file and starts the import only after receiving the complete body. If a transfer fails, recreate a one-shot reader from the beginning before any retry. The reader may already have supplied part of the input. If the producer fails, the client leaves the upload unfinished and nothing is imported. A lost response after a complete upload can leave the outcome unknown. Check the database before retrying. The server uses the [same Arrow conversions](data-models.md#load-arrow-data-pyarrow-polars-pandas-parquet), conflict rules, and transaction as the embedded importer.

For HTTP, send `POST /v1/import?format=arrow&table=person&key=id` with a write token and an uncompressed Arrow IPC stream (metadata version 5, with its end marker) in the body. The stream must use the server's byte order. It can replace a dictionary with a new one. Dictionary deltas are refused. The request size and time limits apply as for a file.

Each message can hold up to 1 MiB of metadata and 32 MiB of data. One dictionary must fit in one message. For a larger dictionary, cast the column to strings before sending it. A batch can have up to 8,388,608 values, including the elements of a vector. The schema can have up to 4,096 columns, and the decoded text and bytes of one row can take up to 32 MiB.

## Values

A value that JSON holds exactly is plain JSON. Any other is an object with one key that starts with `$`, the same in both directions.

| Value | JSON |
|---|---|
| null, boolean, text, list, map | itself |
| integer up to 2^53, finite float | a number (`1` is an integer, `1.0` a float) |
| larger integer | `{"$int": "9007199254740993"}` |
| infinity, or a float that must stay one | `{"$float": "Infinity"}`, `{"$float": "1.0"}` |
| bytes | `{"$bytes": "<base64>"}` |
| float32 vector | `{"$vector": [0.1, 0.2]}` |
| date, datetime | `{"$date": "2026-12-25"}`, `{"$datetime": "2026-12-25T11:00:00+00:00"}` |
| node, relationship | a map with `_labels` or `_type` |
| a map of yours with a key that starts with `$` | `{"$map": {...}}` |

JavaScript writes the float `1.0` as `1`, so send `$float` where the difference matters. SQL has no booleans, dates, lists, or vectors of its own: it stores a boolean as 0 or 1, a date as its text, and a vector as bytes, and gives them back so, as the library does. A list or a map is a parameter of Cypher only. Cypher gives a datetime with `Z` back as `+00:00`. A stored map whose only key is `$date` or `$datetime`, with a date as its text, comes back as that date.

## Agents (MCP)

You run [HumemDB](#connect) on your own machine or infrastructure. HumemAI does not host your database. Each [MCP](https://modelcontextprotocol.io/) client connects to the same running server for that file. A client may send query results to its model provider. Start with a read token and use a separate database for data the client must not see.

Save two different random [tokens](#connect) in private files outside your project, one token per file. Reuse the files across restarts.

```console
$ humemdb serve memory.db --token-file ~/write.token --read-token-file ~/read.token
```

In the agent's environment, set `HUMEMDB_TOKEN` to the **contents of the read token file**. Give an agent the write token only if it should be able to change the database. Keep using both file options on the server so it never takes the agent's `HUMEMDB_TOKEN` as its write token.

| What the client supports | How to connect |
|---|---|
| Streamable HTTP | Use `http://127.0.0.1:8080/mcp` with `Authorization: Bearer <token>`. See [Codex](#codex), [Claude Code](#claude-code), and [Cursor](#cursor). |
| Standard input and output (stdio) | Run `humemdb mcp` from the Python package or `uvx humemdb@0.13.0 mcp`. Pass `HUMEMDB_TOKEN` to that process. |

Ask the agent to call `schema`, then use `read` with `SELECT 1`. With a read token, only these two [tools](#tools) appear.

The [MCP Registry manifest](https://github.com/humemai/humemdb/blob/main/server.json) for `ai.humem/humemdb` describes the stdio forwarder. Installing it does not start the database server. A client running in the cloud cannot reach your computer at `127.0.0.1`. Use a local MCP client or a secure connection supported by your provider.

### Claude Desktop

From version 0.10.0, the Python command `humemdb mcp` passes MCP messages from stdin to `POST /mcp` on the running server and writes the replies to stdout. Only `humemdb serve` opens the database. Start it as above, then add this entry to `claude_desktop_config.json` in [Claude Desktop's developer settings](https://modelcontextprotocol.io/docs/develop/connect-local-servers).

```json
{
  "mcpServers": {
    "humemdb": {
      "command": "/absolute/path/to/humemdb",
      "args": ["mcp"],
      "env": {"HUMEMDB_TOKEN": "secret"}
    }
  }
}
```

Use the full path to the Python package's command and replace `secret` with the server token. This puts the token in the settings file. To give Claude read access only, use the server's read token as `HUMEMDB_TOKEN`. Restart Claude Desktop and ask it to list the tables with `schema`.

The forwarder uses `127.0.0.1:8080`. For a server started with `--listen 127.0.0.1:9000`, use `"args": ["mcp", "--port", "9000"]`. It sends one message at a time, waits for the server's reply, and stops at end of input. To run a statement on a file named `mcp`, write `./mcp`.

Cancellation is best effort. The forwarder reads a cancellation message only after the current call finishes. A queued write can still run, and a write may already have been saved when the connection breaks. Check the database before retrying.

### Claude Code

In `.mcp.json` at the project root, let Claude Code read the token from its environment:

```json
{
  "mcpServers": {
    "humemdb": {
      "type": "http",
      "url": "http://127.0.0.1:8080/mcp",
      "headers": {"Authorization": "Bearer ${HUMEMDB_TOKEN}"}
    }
  }
}
```

### Codex

```console
$ codex mcp add humemdb --url http://127.0.0.1:8080/mcp --bearer-token-env-var HUMEMDB_TOKEN
```

This writes the following into `~/.codex/config.toml`. Codex reads the token from the variable when it runs.

```toml
[mcp_servers.humemdb]
url = "http://127.0.0.1:8080/mcp"
bearer_token_env_var = "HUMEMDB_TOKEN"
```

### Cursor

In `~/.cursor/mcp.json`, or `.cursor/mcp.json` in a project. Cursor needs `HUMEMDB_TOKEN` in its environment.

```json
{
  "mcpServers": {
    "humemdb": {
      "url": "http://127.0.0.1:8080/mcp",
      "headers": {"Authorization": "Bearer ${env:HUMEMDB_TOKEN}"}
    }
  }
}
```

### Tools

| Tool | Does |
|---|---|
| `schema` | what `GET /v1/schema` gives |
| `read` | one statement that only reads: `sql` or `cypher`, and `params` |
| `write` | one statement, also one that writes. The read token does not see it |

`params` and the values of an answer are written as [on the other routes](#values). A statement that fails gives a result with `isError` and the [error](#errors) with its `fix`, which the agent can act on.

An agent reads an answer whole, so it is short: at most 1,000 rows and 50,000 characters, cut between rows, with `"truncated": true` and a `note`. A write is never cut: it is saved whole, and only the rows of its answer are left out. A schema that is too long leaves out the entries that do not fit.

Connecting does not create tables or save conversations. The client chooses which statements to run. The write token permits schema changes and deletes as well as inserts. Each successful change commits independently.

## Errors

Every route answers an error in one shape, and the status says what kind it is:

```json
{"error":{"code":"unauthorized","message":"a token is needed","fix":"send the header Authorization: Bearer <token>"}}
```

`fix` is there when HumemDB has advice. The [codes of the library](errors.md) apply, and the server adds these:

| Code | Status | What happened |
|---|---|---|
| `unauthorized` | 401 | no token, or a wrong one |
| `forbidden` | 403 | a `Host` or an `Origin` that the server does not answer to, or a statement that a [restricted database](transactions.md) refuses |
| `read_only` | 403 | the read token was used for something that writes |
| `not_found`, `method` | 404, 405 | no such route, or not with this method |
| `timeout` | 408 | the request ran longer than the time limit: it was stopped, and nothing was written |
| `too_large` | 413 | the request is over the size limit |
| `rolled_back` | 400 | [the transaction](#transactions-that-write) has ended and nothing of it was saved |
| `busy` | 503 | the writes before this one, or an open transaction, did not end in time, more than 64 writes wait, four imports are in progress, or the server is stopping: nothing was written |

Up to 16 reads run on SQLite at the same time, and more wait for one of them to end. Writes run one at a time, first come, first served. A write that the client gave up on may still be saved: check before you send it again.

## Limits

The operator sets the limits when the server starts, and a request may lower them for itself, never raise them.

| Limit | Option | In a request | Default |
|---|---|---|---|
| how long a request runs | `--time-limit SECONDS` | `timeout_s` | 30 seconds |
| rows of one answer | `--row-limit ROWS` | `max_rows` | 10,000 |
| size of the values in an answer | `--answer-limit BYTES` | `max_bytes` | 32 MiB |
| size of the request | `--request-limit BYTES` | | 10 MiB |

A request over the time limit fails with `timeout`. An answer over the row or size limit is cut after the last row that fits and says `"truncated": true`; a write whose answer is cut is still saved. In a batch the time and the size are for all statements together, and the row limit is for each. Waiting for other writes counts for `--write-wait`, not for the time limit.

A request over the size limit fails with `too_large`. The server does not read the rest of it, so the answer says `Connection: close` and the connection ends. A client that is still sending may see the connection end before the answer.

With `"read": true` a request that would write fails with `read_only`, also with the token that may write.

## Safety

- The server listens on the local machine unless `--listen` says otherwise. It has no TLS: for other machines, put a [proxy with TLS](#https-with-a-proxy) in front.
- A statement reaches this one file only, with either token: `ATTACH`, `VACUUM`, extensions, temporary tables, and settings that would change what other callers see are refused.
- It sends no CORS headers and checks `Host` and `Origin`, so that a web page in your browser cannot use a server on your machine.
- Either token can keep the server busy: a statement can use much memory and all of its time limit, one function call over megabytes of text can run past that limit, and the server does not limit how many connections a caller opens or how slowly it sends. Give a token to programs you trust with that, and let the container or the system limit the memory of the server where others share the machine.
- Text stored in the database can mislead an agent that reads it. The read token limits what such an agent can change.

## HTTPS with a proxy

For other machines, a proxy takes HTTPS and passes each request on to the server, which stays on the local machine. With [Caddy](https://caddyserver.com/), this is the whole `Caddyfile`:

```console
$ cat Caddyfile
memory.example.com {
	reverse_proxy 127.0.0.1:8080
}
```

The proxy passes the `Host` name of the request on, so tell the server to accept it:

```console
$ export HUMEMDB_TOKEN=secret
$ humemdb serve memory.db --allow-host memory.example.com
$ caddy run
```

For a container, give the name as `-e HUMEMDB_ALLOW_HOST=memory.example.com` to `docker run`. Clients then use `https://memory.example.com`, such as `humemdb.connect("https://memory.example.com", token=...)`.

Caddy gets the certificate by itself when the name is public and reaches this machine. For a name that only your network knows, add the line `tls internal` inside the braces: Caddy then signs with its own root certificate, which each client has to trust ([how](https://caddyserver.com/docs/automatic-https#local-https)). The Python client reads the system's certificates, or the file that `SSL_CERT_FILE` names.
