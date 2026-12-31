# The HumemDB server: design of the first version

Design note, 2026-12-25, for [#569](https://github.com/humemai/humemdb/issues/569) and the milestone 0.9.0. Nothing here is built. The parts marked *decided* are the owner's; the rest is the proposal that the issues of the milestone build and test.

## What it is for

Several agents, or several programs, share one memory. HumemDB is a library, so today each of them would open the file itself. Projects that do this report `database is locked` ([mem0#7196](https://github.com/mem0ai/mem0/issues/7196)), writes that vanish without an error ([modelcontextprotocol/servers#4797](https://github.com/modelcontextprotocol/servers/issues/4797)), and damaged indexes when many processes write one store ([mempalace#1963](https://github.com/MemPalace/mempalace/issues/1963)).

With the server, one process owns the file and everyone else asks it:

```text
embedded   program + engine                             -> memory.db
server     program or agent -> humemdb serve + engine   -> memory.db
```

## Decided

| Choice | Why |
|---|---|
| Part of HumemDB: same repository, same version number, same engine | one engine to fix and test |
| Written in Rust, started with `humemdb serve`, and always a process of its own, never a thread inside the caller's program | a server inside a script stops with the script, and a web app with several worker processes would start several |
| One Python package, `humemdb`: the library, the client, and the server | the server's code sits in the same extension module and uses the engine that is already there, so there is one install and one version. A second package would carry a second copy of the engine |
| HTTP with JSON and MCP in the first version | programs use HTTP, agents use MCP |
| Later: transactions that stay open across requests, users and rights. Bolt only if people ask. No PostgreSQL protocol | [below](#left-out) |

## Start and connect

```text
humemdb serve memory.db                       # listens on 127.0.0.1:8080 and prints a new token
HUMEMDB_TOKEN=... humemdb serve memory.db     # a token that stays the same
uvx humemdb serve memory.db                   # the same with uv, without installing humemdb first
```

The package already has the command `humemdb FILE STATEMENT`. `serve` as the first word starts the server; `serve` anywhere else as the file name is an error that says so, and a file with that name is written `./serve`. The container image and the file on GitHub Releases hold a Rust program for machines without Python. It has `humemdb serve` only, not `humemdb FILE STATEMENT`, and the same engine, DuckDB included (the `analytics` feature).

```python
conn = humemdb.connect("memory.db")                           # embedded
conn = humemdb.connect("http://localhost:8080", token="...")  # server
```

- **A token is always needed**, also on the local machine. Without `HUMEMDB_TOKEN` the server makes one and prints it. Tokens come from the environment or a file, never from a command-line argument, which other users of the machine can read.
- It listens on 127.0.0.1 unless `--listen ADDRESS:PORT` says otherwise. The container image sets it to `0.0.0.0:8080`, since a published port reaches nothing else. The documented line is `docker run -p 127.0.0.1:8080:8080 ...`, so the port stays on the local machine; anything wider needs a TLS proxy in front. The check of `Host` ignores the port and accepts `localhost`, `127.0.0.1`, `[::1]`, and the names given with `--allow-host`, which can also be set through the environment, so that a container keeps its other settings.
- Ctrl-C and SIGTERM are handled in Rust, because Python's own handler does not run while the server does: no new write starts, the running one finishes, then the file is closed. Docker kills a container 10 s after it asks it to stop, and a write that is cut there is rolled back, so the docs name `--stop-timeout`. A test starts the server through the Python command, sends each signal during a write, and checks the file.
- `HUMEMDB_READ_TOKEN` is a second, optional token that can only read. Read-only then belongs to each client, not to the whole server.
- A second server on the same file stops at once with an error that names the first. When an embedded program fails because the file is busy, the error says that `humemdb serve` shares a file.
- One server serves one file. Whoever needs separate memories that cannot see each other runs one server for each: a column with the agent's name is not a wall when the agent writes its own SQL.

## Requests

| Route | Does |
|---|---|
| `POST /v1/sql` | one SQL statement with parameters |
| `POST /v1/cypher` | one Cypher statement with parameters |
| `POST /v1/batch` | a list of statements, SQL and Cypher mixed, as one transaction: all or nothing |
| `GET /v1/schema` | tables, labels, relationship types, and indexes |
| `GET /health` | whether reads work **and the line of writes moves**; it needs no token, shows no data, and takes no lock itself |
| `POST /mcp` | MCP over streamable HTTP |

```json
POST /v1/cypher
{"query": "MATCH (p:person {name: $name}) RETURN p.name AS name", "params": {"name": "Ada"}}

{"columns": ["name"], "rows": [["Ada"]], "truncated": false}
```

A step of a batch may use a value from an earlier step, since "create a row, then point to it" is the common case:

```json
POST /v1/batch
{"statements": [
  {"sql": "INSERT INTO person(name) VALUES (?) RETURNING id", "params": ["Ada"]},
  {"sql": "INSERT INTO note(person, text) VALUES (?, ?)", "params": [{"$step": 0, "column": "id"}, "likes tea"]}
]}
```

`$step` takes the value of the column in the first row of that step; no row is an error, and the batch rolls back.

## Values

A value that JSON holds exactly is plain JSON. Any other value is an object with one key that starts with `$`, the same in both directions:

| Value | JSON |
|---|---|
| null, boolean, text, list, map | itself |
| integer up to 2^53, finite float | a number |
| larger integer | `{"$int": "9007199254740993"}` |
| infinity, or a float that must stay one | `{"$float": "Infinity"}`, `{"$float": "1.0"}` |
| bytes | `{"$bytes": "<base64>"}` |
| float32 vector | `{"$vector": [0.1, 0.2]}`; a parameter in both languages, and a result of Cypher. SQL gives a vector column back as bytes, as the library does |
| date, datetime | `{"$date": "2026-12-25"}`, `{"$datetime": "2026-12-25T11:00:00Z"}` |
| node, relationship | the map that the Python package gives today, with `_labels` or `_type` |
| a map of the user with a key that starts with `$` | `{"$map": {...}}` |

An integer and a float stay apart: `1` is an integer and `1.0` is a float. JavaScript writes the float `1.0` as `1`, so its clients use `$float` where the difference matters (`$x / 2`). Every type gets a round-trip test through the server.

## Errors and limits

An error has one shape on every route, for a wrong token as for a wrong query: `{"error": {"code": "busy", "message": "...", "fix": "..."}}`. The code is stable; the text may change.

| Limit | Start value | When it is reached |
|---|---|---|
| time of one request | 30 s | the statement is stopped, code `timeout` |
| rows | 10,000 over HTTP, 1,000 over MCP | the first rows, and `"truncated": true` |
| size of a request | 10 MiB | refused, code `too_large` |
| size of an answer | 32 MiB over HTTP, 50,000 characters over MCP | the rows that fit, and `"truncated": true` |
| wait for the writer | 5 s | refused, code `busy`, nothing was written |

A statement that writes is never cut in the middle: it runs to its end and is saved, and only the rows of its answer are cut, with `"truncated": true` and the full counters of what was written.

The operator sets the limits at the start, and a request may only lower them. The start values are proposals, not measurements. Writes wait in one line, first come first served, and a write that the client gave up on may still have been saved: the docs say so, and `/v1/batch` keeps a field `request_id` free for a later safe retry.

## Safety

The engine enforces the rules, not a check of the text or of the route. Others tried the text:

| What happened | Rule here |
|---|---|
| rqlite's read-only route let a caller [open any file on the server](https://github.com/rqlite/rqlite/security/advisories/GHSA-j62w-8865-2h7x) with `ATTACH` | on every connection of the server, also with the full token: no `ATTACH`, no `VACUUM INTO`, no loading of extensions, no `PRAGMA` outside a short list, and no temporary tables, views, or triggers, which would change what every other client sees. DuckDB already reaches no file and no network |
| Chroma's server ran [code from a request before the login](https://github.com/advisories/GHSA-f4j7-r4q5-qw2c) | a request never names code, a model, or a path |
| Milvus let a caller [skip the login with a header](https://github.com/advisories/GHSA-mhjq-8c7m-3f7p) | one token check in front of all routes but `/health`, no exception for "internal" callers |
| a read-only MCP server was left with [`COMMIT; DROP SCHEMA`](https://securitylabs.datadoghq.com/articles/mcp-vulnerability-case-study-SQL-injection-in-the-postgresql-mcp-server/) | one statement in each string, and read requests run on connections that cannot write |

A web page in the user's browser can also reach a server on the local machine. So the server sends no CORS headers and checks `Host` and `Origin`. It listens on the local machine by default. TLS comes from a proxy in front.

Each rule has a test that tries to break it, on every route and with both tokens.

A reader of a memory can still be misled by text that someone else stored in it. The server cannot prevent that; it can limit what the misled agent may do, which is what the read token is for.

## MCP

Three tools: `schema`, `read`, and `write`. A client with the read token does not see `write`. The answers are cut at the limits above and say so. The errors name the form to write, as the library's do. The token goes into the `Authorization` header; MCP's own OAuth flow is optional in the [specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization) and is left out.

The current MCP version keeps no session, so its tools open no transactions. The official Rust kit, [`rmcp`](https://github.com/modelcontextprotocol/rust-sdk) (Apache-2.0), mounts into an `axum` (MIT) program. Its check of `Origin` is off by default and must be switched on.

## Python client

`connect(url)` gives a connection with the same exception classes as the embedded one, and an async form. Moving to a server changes the `connect` line and, where the table says so, the call:

| Embedded method | On a server connection, first version |
|---|---|
| `execute`, `executemany`, `cypher`, `explain` | the same |
| `batch([...])` | the same; new in both forms |
| `import_file`, `import_arrow` | the same: the client reads the file and sends the rows. The server never opens a path that a request names |
| `transaction()`, `execute("BEGIN")`, `commit()`, `rollback()`, `with conn:` | an error that names `batch()` (`transaction()` works [since](#transactions-across-requests)) |
| `property_graph`, `enable_checksums`, `advise`, `executescript` | an error that says to run it embedded, or at the start of the server |

`last_insert_rowid()` and `changes()` as SQL functions belong to one connection, which the clients share. Their values come back with each answer, and in a batch `RETURNING` with `$step` gives the id.

The same engine sits on both sides, so the answers are equal by construction; types, errors, and limits are not. The conformance cases therefore run through both forms and the results are compared.

A small helper starts the program for tests and notebooks and stops it at the end, also after an error and from async code.

## What the engine needs first

Read on `main` at `8a4c3ff1`:

| Today | Needed |
|---|---|
| reads already run on read-only connections, but a public call moves to the writer when the statement writes, so no public call promises that nothing is written | a public read that can never write, for SQL, Cypher, and a list of reads in one state of the data |
| `ATTACH`, `VACUUM INTO`, and most `PRAGMA`s are allowed, which is right for a library | an option that forbids them for all connections of a database |
| the hook that stops a statement is set when the file is opened | a time limit for each call, which also covers the wait for a free reader |
| results are built whole in memory | a row limit and a size limit that stop the work early |
| errors have no common code | a stable code on every error |

Known limits that stay, and that the docs must name: 16 SQLite reads run at once (4 in an embedded database by default), and reads that DuckDB runs go one at a time.

## Transactions across requests

Left out of the first version, because a client that disappears holds the only writer. Added later ([#1098](https://github.com/humemai/humemdb/issues/1098)): reads first, then writes. A write takes the write lock when it begins, so it never fails later for want of it, and holds the line of writes until it ends. The server ends an idle one and an old one by rollback. libSQL's server closes idle ones after a short time, which [surprises users](https://github.com/tursodatabase/libsql/issues/985), so the answer to begin says both times, both can be set, and the next request says `rolled_back`. [The rules](../server.md#transactions-that-write).

## Left out

| What | Why |
|---|---|
| users and roles | two tokens cover "may read" and "may write"; more comes when someone needs it |
| Bolt | the Neo4j drivers would connect, but tools need parts of Cypher that HumemDB refuses, such as `CALL db.labels()` |
| PostgreSQL protocol | the SQL is SQLite's. `id SERIAL PRIMARY KEY` is even accepted and leaves the id null |
| several files in one server, replication, TLS | none is needed to share one memory |
| an MCP mode over stdin and stdout | each client would start its own process on the file. A later version can add one that only forwards to the running server |

## Order of work

1. The engine's part: safe reads, forbidden statements, limits for each call, error codes. Each is useful for the library too.
2. The server with HTTP: token, routes, values, limits.
3. MCP on the same server.
4. The Python client, the async form, and the conformance cases through both.
5. The server in the wheels of `humemdb`, the container image, the program as a file on GitHub Releases, both with the license texts of what they contain, and setup lines to copy for Claude Code and Cursor. The growth of the wheels is measured: it is expected to be a few MiB, since the engine is not doubled.
6. A security review of the whole before the release.

The cost of the network layer is measured on a bench host before the release, against the same calls on the embedded library.
