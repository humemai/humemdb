# Server

`humemdb serve` lets several programs and agents share one HumemDB file: one process owns the file, and the others ask it over HTTP with JSON. It was added after 0.7.0, so it needs a [build from source](install.md) until the next release. The embedded library stays as it is.

## Start

```text
$ humemdb serve memory.db
humemdb serve: a new token (set HUMEMDB_TOKEN to keep one): 4f1c...
humemdb serve: memory.db on http://127.0.0.1:8080
```

The command comes with the `humemdb` package and runs as a process of its own. One server serves one file, and a second one on the same file stops with an error that names the first. The server keeps a lock file beside the database, `memory.db-server-lock`. To run a statement on a file that is named `serve`, write `./serve`.

| Option | What it does | Default |
|---|---|---|
| `--listen ADDRESS:PORT` | where to listen | `127.0.0.1:8080` |
| `--allow-host NAME` | a `Host` name to accept besides `localhost`, `127.0.0.1`, and `[::1]`; repeat it for more, or set `HUMEMDB_ALLOW_HOST` (separated by commas) | none |
| `--token-file PATH`, `--read-token-file PATH` | read a token from a file | |
| `--durability relaxed` or `strict` | [what a commit promises](transactions.md#durability) | `relaxed` |
| `--write-wait SECONDS` | how long a write waits for the writes before it | 5 |

Ctrl-C and SIGTERM start no new write, let the running one finish, and close the file. A second signal stops the running write, which is rolled back. A container runtime kills a process some seconds after it asks it to stop (Docker after 10), and a write that is cut there is rolled back too: give it more time (`docker stop --timeout`, or `--stop-timeout` at `docker run`) if your writes are longer.

## Connect

Every route but `/health` needs the header `Authorization: Bearer <token>`. The token comes from `--token-file`, else from `HUMEMDB_TOKEN`, else the server makes a new one and prints it. A second, optional token from `HUMEMDB_READ_TOKEN` or `--read-token-file` can only read. A token is never a command-line argument, which other users of the machine can read.

```bash
export HUMEMDB_TOKEN=secret HUMEMDB_READ_TOKEN=look
humemdb serve memory.db
```

```bash
curl http://127.0.0.1:8080/v1/sql -H "Authorization: Bearer secret" \
  -d '{"query": "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)"}'
```

## Routes

| Route | Does |
|---|---|
| `POST /v1/sql` | one SQL statement: `{"query": ..., "params": [...]}` |
| `POST /v1/cypher` | one Cypher statement: `{"query": ..., "params": {...}}` |
| `POST /v1/batch` | several statements as one transaction |
| `GET /v1/schema` | tables, labels, relationship types, and indexes |
| `GET /health` | `{"ok": true}` when reads work and writes move; no token, no data |

An answer of one statement has `columns`, `rows`, and `truncated`. An SQL `INSERT`, `UPDATE`, or `DELETE` adds `changes` and `last_insert_rowid`, a Cypher write adds `counters`, and Cypher may add `notices`.

```text
POST /v1/cypher
{"query": "MATCH (p:person {name: $name}) RETURN p.name AS name", "params": {"name": "Ada"}}

{"columns":["name"],"rows":[["Ada"]],"truncated":false}
```

In a batch, each statement has `sql` or `cypher`, and `params`. A parameter `{"$step": 0, "column": "id"}` takes the value of that column in the first row of statement 0. If a statement fails, or the step has no row, nothing of the batch is written.

```text
POST /v1/batch
{"statements": [
  {"sql": "INSERT INTO person(name) VALUES (?) RETURNING id", "params": ["Ada"]},
  {"sql": "INSERT INTO note(person, text) VALUES (?, ?)", "params": [{"$step": 0, "column": "id"}, "likes tea"]}
]}

{"results":[{"changes":1,"columns":["id"],"last_insert_rowid":1,"rows":[[1]],"truncated":false},{"changes":1,"columns":[],"last_insert_rowid":1,"rows":[],"truncated":false}]}
```

`BEGIN`, `COMMIT`, and `ROLLBACK` cannot be sent: a transaction does not stay open across requests. Use a batch.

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

JavaScript writes the float `1.0` as `1`, so send `$float` where the difference matters. SQL has no booleans, dates, lists, or vectors of its own: it stores a boolean as 0 or 1, a date as its text, and a vector as bytes, and gives them back so, as the library does. A list or a map is a parameter of Cypher only. Cypher gives a datetime with `Z` back as `+00:00`.

## Errors

Every route answers an error in one shape, and the status says what kind it is:

```text
{"error":{"code":"unauthorized","message":"a token is needed","fix":"send the header Authorization: Bearer <token>"}}
```

`fix` is there when HumemDB has advice. The [codes of the library](errors.md) apply, and the server adds these:

| Code | Status | What happened |
|---|---|---|
| `unauthorized` | 401 | no token, or a wrong one |
| `forbidden` | 403 | a `Host` or an `Origin` that the server does not answer to, or a statement that a [restricted database](transactions.md) refuses |
| `read_only` | 403 | the read token was used for something that writes |
| `not_found`, `method` | 404, 405 | no such route, or not with this method |
| `too_large` | 413 | the request is over the size limit |
| `busy` | 503 | the writes before this one did not end in time, more than 64 writes wait, or the server is stopping: nothing was written |

Writes run one at a time, first come, first served. A write that the client gave up on may still be saved: check before you send it again.

## Limits

A request is at most 10 MiB (`--request-limit BYTES`).

## Safety

- The server listens on the local machine unless `--listen` says otherwise. It has no TLS: for other machines, put a proxy with TLS in front.
- A statement reaches this one file only, with either token: `ATTACH`, `VACUUM`, extensions, temporary tables, and settings that would change what other callers see are refused.
- It sends no CORS headers and checks `Host` and `Origin`, so that a web page in your browser cannot use a server on your machine.
- Text that someone stored in the memory can mislead an agent that reads it. The server cannot prevent that. The read token limits what such an agent can do.
