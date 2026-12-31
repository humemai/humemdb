"""The connection to a server (``humemdb serve``): ``humemdb.connect`` with a URL.

It asks over HTTP with JSON (docs/server.md) and answers as the embedded connection does: the same
methods, cursors, records, and exceptions. It never sends a request a second time by itself, so a
write is never done twice.
"""

import base64
import contextlib
import datetime
import hashlib
import io
import json
import math
import os
import re
import stat
import threading
import warnings
from collections.abc import Iterator, Mapping
from types import SimpleNamespace
from typing import BinaryIO, NamedTuple
from urllib.parse import urlsplit

import httpx2

from . import _humemdb as embedded
from ._batch import BLANKS, checked, is_transaction_statement, refusal, step_parts, vector_bytes

DEFAULT_TIMEOUT = 60.0
# connections for the requests of a client, and beside them for those of the transactions it holds
# open (eight that read and one that writes): requests that wait at the server for the writer must
# not keep its owner from going on
_REQUESTS_AT_ONCE = 32
_HELD = 9
# the largest integer that every JSON reader holds exactly
_EXACT = 1 << 53
# the most levels of lists and maps in one parameter, as embedded
_MAX_NESTING = 100

_USE_BATCH = "send the statements together with conn.batch([...]), which is one transaction"
_USE_EMBEDDED = "run it embedded, with humemdb.connect(file) while no server has the file"


def _unsupported(what: str, fix: str):
    return refusal(embedded.NotSupportedError, f"{what} does not work on a server connection", "refused", fix)


def no_transaction(what: str):
    return _unsupported(what, f"write `with conn.transaction():`, or {_USE_BATCH}")


# values


def _encode(value, step: bool = False, depth: int = 0, name: str | None = None):
    """A parameter in JSON. `step` lets ``{"$step": ...}`` through, for a batch. `name` is that of a
    Cypher parameter, which takes no NaN."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        return str.__str__(value)
    if isinstance(value, int):
        return _integer(int(value))
    if isinstance(value, float):
        if math.isfinite(value):
            return float(value)
        if math.isnan(value):
            if name is not None:
                raise refusal(
                    embedded.NotSupportedError,
                    f"not supported yet (read.params): ${name} holds NaN, which SQLite stores as null",
                    "refused",
                    f"pass null or a number as ${name}",
                )
            # SQLite stores NaN as null
            return None
        return {"$float": "Infinity" if value > 0 else "-Infinity"}
    if isinstance(value, (bytes, bytearray)):
        return {"$bytes": base64.b64encode(value).decode("ascii")}
    if isinstance(value, (list, tuple, dict)):
        if depth >= _MAX_NESTING:
            raise refusal(
                embedded.DataError,
                f"a parameter is nested more than {_MAX_NESTING} levels deep",
                "data",
                "flatten it, or pass it as JSON text",
            )
        if not isinstance(value, dict):
            return [_encode(v, step, depth + 1, name) for v in value]
        if step and "$step" in value:
            n, column = step_parts(value)
            return {"$step": n, "column": column}
        if not all(isinstance(k, str) for k in value):
            raise refusal(embedded.ProgrammingError, "a map parameter has keys that are strings", "misuse")
        out = {k: _encode(v, step, depth + 1, name) for k, v in value.items()}
        return {"$map": out} if any(k.startswith("$") for k in out) else out
    # datetime first: it is a date too
    if isinstance(value, datetime.datetime):
        return {"$datetime": value.isoformat()}
    if isinstance(value, datetime.date):
        return {"$date": value.isoformat()}
    return _buffer(value, name)


def _integer(n: int):
    if -_EXACT <= n <= _EXACT:
        return n
    if not -(1 << 63) <= n < 1 << 63:
        raise refusal(embedded.DataError, "an integer outside 64 bits: SQLite stores 64-bit integers", "data")
    return {"$int": str(n)}


def _buffer(value, name: str | None):
    """A NumPy scalar, or a vector: a one-dimensional float32 buffer."""
    try:
        view = memoryview(value)
    except (TypeError, ValueError):
        view = None
    if view is None:
        raise refusal(
            embedded.ProgrammingError,
            f"a parameter of type {type(value).__name__} is not supported: pass None, bool, int, float, "
            "str, bytes, a date, a datetime, a list, a dict, or a one-dimensional float32 array",
            "misuse",
        )
    # a complex number has no float that it could be sent as
    if view.ndim == 0 and "Z" not in view.format:
        if view.format == "?":
            return bool(value)
        if hasattr(value, "__index__"):
            return _integer(value.__index__())
        return _encode(float(value), name=name)
    if view.format not in ("f", "@f", "=f") or view.ndim != 1 or not view.c_contiguous:
        raise refusal(
            embedded.ProgrammingError,
            f"a vector parameter is a one-dimensional float32 buffer (format 'f'), this buffer has format "
            f"'{view.format}' and {view.ndim} dimensions",
            "misuse",
            'pass `array.astype("float32")`, or bytes for a blob',
        )
    # the blob of 32-bit floats that the embedded call binds
    return _encode(vector_bytes(view))


def _temporal(kind, text: str):
    try:
        return kind.fromisoformat(text)
    except ValueError:
        return text


def _decode(value):
    if isinstance(value, list):
        return [_decode(v) for v in value]
    if not isinstance(value, dict):
        return value
    if len(value) == 1:
        key, inner = next(iter(value.items()))
        if key == "$int":
            return int(inner)
        if key == "$float":
            return float(inner)
        if key == "$bytes":
            return base64.b64decode(inner)
        if key == "$vector":
            # the shortest text of each float32, which is what the embedded call gives too
            return inner
        if key == "$date":
            return _temporal(datetime.date, inner)
        if key == "$datetime":
            return _temporal(datetime.datetime, inner)
        if key == "$map":
            return {k: _decode(v) for k, v in inner.items()}
    # a node or a relationship names what it is first, as embedded
    first = [k for k in ("_labels", "_type") if k in value]
    return {k: _decode(value[k]) for k in [*first, *(k for k in value if k not in first)]}


def _sql_params(parameters) -> list:
    if parameters is None:
        return []
    if isinstance(parameters, (str, Mapping)):
        raise refusal(
            embedded.ProgrammingError,
            "parameters are a sequence such as a tuple, for the ? placeholders (paramstyle qmark)",
            "misuse",
        )
    return list(parameters)


def _named_params(parameters, kwparameters=None) -> dict:
    if parameters is not None and not isinstance(parameters, Mapping):
        raise refusal(
            embedded.ProgrammingError,
            "parameters are given by name, for the $name placeholders",
            "misuse",
            'write name="Ada", or a dict such as {"name": "Ada"}',
        )
    twice = [k for k in kwparameters or {} if k in (parameters or {})]
    if twice:
        raise refusal(
            embedded.ProgrammingError, f"the parameter ${twice[0]} is given twice", "misuse", "pass each name once"
        )
    out = {**(parameters or {}), **(kwparameters or {})}
    if not all(isinstance(k, str) for k in out):
        raise refusal(embedded.ProgrammingError, "parameter names are strings", "misuse")
    return out


def _cypher_params(params: dict, step: bool = False) -> dict:
    return {name: _encode(value, step, 1, name) for name, value in params.items()}


# errors


def _error(error: Mapping) -> embedded.Error:
    """The package's exception for an error of the server, as the embedded call raises it."""
    code, message, fix = error.get("code", "internal"), error.get("message", ""), error.get("fix")
    plain = re.sub(r"^statement \d+: ", "", message)
    if plain.startswith("SQLite: "):
        cls = {
            "constraint": embedded.IntegrityError,
            "internal": embedded.InternalError,
            "corrupt": embedded.DatabaseError,
            "too_large": embedded.DataError,
            "misuse": embedded.ProgrammingError,
            "parameter": embedded.ProgrammingError,
            "forbidden": embedded.ProgrammingError,
        }.get(code, embedded.OperationalError)
    elif plain.startswith("Cypher: "):
        cls = embedded.ProgrammingError
    else:
        cls = {
            "constraint": embedded.IntegrityError,
            "data": embedded.DataError,
            "too_large": embedded.DataError,
            "refused": embedded.NotSupportedError,
            "syntax": embedded.ProgrammingError,
            "parameter": embedded.ProgrammingError,
            "misuse": embedded.ProgrammingError,
            "read_only": embedded.ProgrammingError,
            "forbidden": embedded.ProgrammingError,
            "invalid": embedded.ProgrammingError,
            "internal": embedded.InternalError,
            "corrupt": embedded.DatabaseError,
            "not_found": embedded.InterfaceError,
            "method": embedded.InterfaceError,
        }.get(code, embedded.OperationalError)
    if code == "unauthorized":
        message = "the server refused the token"
    out = cls(message)
    out.code = code
    if code == "unauthorized":
        fix = "pass the server's token: connect(url, token=...), or set HUMEMDB_TOKEN"
    elif code == "too_large" and message.startswith("a request"):
        fix = "send less in one call, or start the server with a larger --request-limit"
    out.fix = fix
    if plain.startswith("Neo."):
        out.neo4j_code = plain.split(":", 1)[0]
    return out


def _unanswered(error: embedded.Error) -> embedded.Error:
    """An error after which nobody knows whether the server did what was asked. An error that the
    server answered is not one, whatever its code."""
    error.unanswered = True
    return error


def _import_params(
    format,
    *,
    table=None,
    documents=None,
    node=None,
    relationship=None,
    key=None,
    source=None,
    target=None,
    source_key=None,
    target_key=None,
    on_conflict="fail",
):
    options = {
        "table": table,
        "documents": documents,
        "node": node,
        "relationship": relationship,
        "key": key,
        "source": source,
        "target": target,
        "source_key": source_key,
        "target_key": target_key,
        "format": format,
    }
    params = {name: value for name, value in options.items() if value is not None}
    params["on_conflict"] = on_conflict
    if not all(isinstance(value, str) for value in params.values()):
        raise TypeError("import options are strings")
    # A str subclass can have its own __str__, as with a string-valued Enum.
    return {name: str.__str__(value) for name, value in params.items()}


def _arrow_schema(pa, schema):
    """Keep only the storage types and names that the importer uses."""
    fields = []
    for field in schema:
        ty = getattr(field.type, "storage_type", field.type)
        # IPC can include all the backing buffers of sliced view arrays.
        if hasattr(pa, "string_view"):
            if pa.types.is_string_view(ty):
                ty = pa.large_string()
            elif pa.types.is_binary_view(ty):
                ty = pa.large_binary()
            elif pa.types.is_dictionary(ty) and pa.types.is_string_view(ty.value_type):
                ty = pa.dictionary(ty.index_type, pa.large_string(), ordered=ty.ordered)
        fields.append(pa.field(field.name, ty, nullable=field.nullable))
    return pa.schema(fields)


def _arrow_batches(pa, batch, schema):
    # Each dictionary has its own IPC message. Only the indices take space in this batch.
    def size(part):
        return sum(
            column.indices.nbytes if pa.types.is_dictionary(column.type) else column.nbytes for column in part.columns
        )

    # The server counts the list itself and each element. Leave space for IPC alignment.
    width = sum(1 + field.type.list_size if pa.types.is_fixed_size_list(field.type) else 1 for field in schema)
    limit = (8 << 20) // max(1, width)
    # Estimate before casting so a large view is never copied in full for every slice.
    limit = max(1, min(limit, (31 << 20) * batch.num_rows // max(1, size(batch))))
    views = [
        col
        for col in batch.columns
        if hasattr(pa, "string_view") and (pa.types.is_string_view(col.type) or pa.types.is_binary_view(col.type))
    ]
    offset = 0
    while offset < batch.num_rows:
        length = min(limit, batch.num_rows - offset)
        # A view can reference the same bytes in many rows. Count those bytes before copying.
        if views:
            remaining = 31 << 20
            for i in range(offset, offset + length):
                for column in views:
                    scalar = column[i]
                    if scalar.is_valid:
                        remaining -= scalar.as_buffer().size
                if remaining < 0:
                    length = max(1, i - offset)
                    break
        while True:
            part = batch.slice(offset, length)
            if part.schema != schema:
                part = part.cast(schema)
            if size(part) <= 31 << 20 or length == 1:
                break
            length //= 2
        yield part
        offset += length


def _arrow_upload(pa, data) -> Iterator[bytes]:
    """Keep one IPC writer for the stream, but drain its output after each batch."""
    buffer = io.BytesIO()

    def chunks():
        buffer.seek(0)
        while chunk := buffer.read(65536):
            yield chunk
        buffer.seek(0)
        buffer.truncate()

    rows = 0
    try:
        with pa.RecordBatchReader.from_stream(data) as reader:
            schema = _arrow_schema(pa, reader.schema)
            options = pa.ipc.IpcWriteOptions(compression=None, use_legacy_format=False)
            with pa.ipc.new_stream(buffer, schema, options=options) as stream:
                for batch in reader:
                    for part in _arrow_batches(pa, batch, schema):
                        stream.write_batch(part)
                        rows += part.num_rows
                        yield from chunks()
        # Only send the IPC end marker and finish the HTTP body after the producer succeeds.
        yield from chunks()
    except embedded.Error:
        raise
    except Exception as e:
        # The producer's Python exception crosses the Arrow C stream as text.
        if str(e).rstrip().endswith("\nKeyboardInterrupt"):
            raise KeyboardInterrupt from None
        raise refusal(embedded.DataError, f"the Arrow stream failed after row {rows}: {e}", "data") from e


def _upload(path, file: BinaryIO, before: os.stat_result) -> Iterator[bytes]:
    """The last HTTP chunk goes only after checking the open file and the name again."""

    def stamp(info):
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns

    # A regular file can report an inaccurate size, and an edit can preserve its mtime.
    # Check what actually went over the wire against a second read, in bounded chunks.
    sent = hashlib.sha256()
    checked = hashlib.sha256()
    try:
        while chunk := file.read(65536):
            sent.update(chunk)
            yield chunk
        file.seek(0)
        while chunk := file.read(65536):
            checked.update(chunk)
        after = os.fstat(file.fileno())
        named = os.stat(path)
    except (OSError, ValueError) as e:
        raise refusal(embedded.DataError, f"cannot read {path}: {e}", "data") from e
    if sent.digest() != checked.digest() or stamp(before) != stamp(after) or stamp(before) != stamp(named):
        raise refusal(
            embedded.DataError,
            f"{path} changed while it was imported: nothing was imported",
            "data",
            "run it again when the file is complete",
        )


def _whole(answer: dict, in_write: bool) -> None:
    """Refuse an answer that the server cut, so that a part is never taken for the whole."""
    if not answer["truncated"]:
        return
    if in_write:
        wrote = "what the call wrote is in the transaction, which is not committed yet"
        first = "let the block raise to undo it, or go on without running the write again"
    else:
        wrote, first = "what the call wrote is saved", "do not send a write again"
    raise refusal(
        embedded.DataError,
        f"the server cut the answer, which is over its limit of rows or size; {wrote}",
        "too_large",
        f"{first}. Return fewer rows (LIMIT and OFFSET), or start the server with a larger "
        "--row-limit or --answer-limit",
    )


# results


class Counters:
    """What a Cypher write changed, as Neo4j counts it."""

    _NAMES = (
        "nodes_created",
        "nodes_deleted",
        "relationships_created",
        "relationships_deleted",
        "properties_set",
    )

    def __init__(self, counters: Mapping):
        for name in self._NAMES:
            setattr(self, name, counters[name])

    @property
    def contains_updates(self) -> bool:
        return any(getattr(self, name) for name in self._NAMES)

    def __eq__(self, other) -> bool:
        if not all(hasattr(other, name) for name in self._NAMES):
            return NotImplemented
        return all(getattr(self, name) == getattr(other, name) for name in self._NAMES)

    def __repr__(self) -> str:
        return "Counters(" + ", ".join(f"{n}={getattr(self, n)}" for n in self._NAMES) + ")"


class Record:
    """One record of a Cypher result: a tuple of values with a key for each."""

    def __init__(self, keys: list, values: tuple):
        self._keys = keys
        self._values = values

    def __getitem__(self, key):
        if isinstance(key, str):
            if key not in self._keys:
                raise KeyError(key)
            return self._values[self._keys.index(key)]
        return self._values[key]

    def get(self, key, default=None):
        try:
            return self[key]
        except (KeyError, IndexError):
            return default

    def keys(self) -> list:
        return list(self._keys)

    def values(self) -> list:
        return list(self._values)

    def items(self) -> list:
        return list(zip(self._keys, self._values, strict=True))

    def data(self) -> dict:
        return dict(self.items())

    def __len__(self) -> int:
        return len(self._keys)

    def __iter__(self):
        return iter(self._values)

    def __repr__(self) -> str:
        return "<Record" + "".join(f" {k}={v!r}" for k, v in self.items()) + ">"


class Result:
    """The answer to a Cypher statement. `engine` is None: the server does not say. It is always
    whole: a call whose answer the server cuts raises."""

    engine = None
    truncated = False

    def __init__(self, answer: dict, numpy: bool = False):
        self._keys = answer["columns"]
        records = []
        for row in answer["rows"]:
            values = [_decode(v) for v in row]
            if numpy:
                import numpy as np

                values = [
                    np.array(v, dtype="float32") if isinstance(raw, dict) and "$vector" in raw else v
                    for raw, v in zip(row, values, strict=True)
                ]
            records.append(Record(self._keys, tuple(values)))
        self._records = records
        self.notices = answer.get("notices", [])
        counters = answer.get("counters")
        self.counters = None if counters is None else Counters(counters)

    def keys(self) -> list:
        return list(self._keys)

    @property
    def records(self) -> list:
        return list(self._records)

    def data(self) -> list:
        return [r.data() for r in self._records]

    def single(self, strict: bool = False):
        n = len(self._records)
        if strict and n != 1:
            raise refusal(embedded.ProgrammingError, f"expected exactly one record, got {n}", "misuse")
        if n > 1:
            warnings.warn(f"expected one record, got {n}: single() returns the first", UserWarning, stacklevel=2)
        return self._records[0] if n else None

    def __len__(self) -> int:
        return len(self._records)

    def __iter__(self):
        return iter(self.records)

    def __arrow_c_stream__(self, requested_schema=None):
        raise _unsupported("Arrow", "use data() or records")


class Cursor:
    """A PEP 249 cursor of a server connection. `engine` is None: the server does not say. Its rows
    are always all of them: a call whose answer the server cuts raises."""

    engine = None
    truncated = False

    def __init__(self, connection: "RemoteConnection"):
        self.connection = connection
        self.arraysize = 1
        self.description = None
        self.rowcount = -1
        self.lastrowid = None
        self._rows: list = []
        self._next = 0
        self._closed = False

    def _open(self):
        if self._closed:
            raise refusal(embedded.ProgrammingError, "cannot operate on a closed cursor", "misuse")

    def _set(self, answer: dict) -> "Cursor":
        columns = answer.get("columns", [])
        self.description = tuple((c, None, None, None, None, None, None) for c in columns) or None
        self._rows = [tuple(_decode(v) for v in row) for row in answer.get("rows", [])]
        self._next = 0
        self.rowcount = answer.get("changes", -1)
        if "last_insert_rowid" in answer:
            self.lastrowid = _decode(answer["last_insert_rowid"])
        return self

    def execute(self, sql: str, parameters=None) -> "Cursor":
        return self._run(sql, parameters, {})

    def _run(self, sql: str, parameters, more: dict) -> "Cursor":
        self._open()
        self.connection._check_open()
        if BLANKS.fullmatch(sql):
            return self._set({})
        if is_transaction_statement(sql):
            raise no_transaction("BEGIN, COMMIT, ROLLBACK, or SAVEPOINT")
        answer = self.connection._post("v1/sql", {"query": sql, "params": _encode(_sql_params(parameters)), **more})
        _whole(answer, self.connection._writing)
        return self._set(answer)

    def executemany(self, sql: str, seq_of_parameters) -> "Cursor":
        """All runs in one request, and all or none of them, in a transaction block too."""
        self._open()
        self.connection._check_open()
        statements = [{"sql": sql, "params": _encode(_sql_params(p))} for p in seq_of_parameters]
        answers = self.connection._post("v1/batch", {"statements": statements})["results"] if statements else []
        for answer in answers:
            _whole(answer, self.connection._writing)
        changes = [a["changes"] for a in answers if "changes" in a]
        ids = [a["last_insert_rowid"] for a in answers if "last_insert_rowid" in a]
        self._set({})
        self.rowcount = sum(changes) if changes else -1
        if ids:
            self.lastrowid = _decode(ids[-1])
        return self

    def _first(self):
        return self._rows[0] if self._rows else None

    def _take(self, n: int) -> list:
        self._open()
        out = self._rows[self._next : self._next + n]
        self._next += len(out)
        return out

    def fetchone(self):
        rows = self._take(1)
        return rows[0] if rows else None

    def fetchmany(self, size: int | None = None) -> list:
        size = self.arraysize if size is None else size
        if size < 0:
            raise ValueError("fetchmany() size must not be negative")
        return self._take(size)

    def fetchall(self) -> list:
        return self._take(len(self._rows))

    def close(self) -> None:
        self._closed = True
        self._rows = []

    def setinputsizes(self, sizes) -> None:
        pass

    def setoutputsize(self, size, column=None) -> None:
        pass

    def __iter__(self):
        return self

    def __next__(self):
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __arrow_c_stream__(self, requested_schema=None):
        raise _unsupported("Arrow", "use fetchall()")


# the connection


class _Open(NamedTuple):
    """A transaction that the server holds open for this client."""

    id: str
    writes: bool


class RemoteConnection:
    """``humemdb.connect("http://...")``: the methods of ``Connection``, asked of a server."""

    def __init__(self, url: str, token: str | None = None, timeout: float | None = None):
        token = token or os.environ.get("HUMEMDB_TOKEN")
        if not token:
            raise refusal(
                embedded.ProgrammingError,
                "a server needs a token",
                "unauthorized",
                "pass connect(url, token=...), or set HUMEMDB_TOKEN",
            )
        self.url = url.rstrip("/")
        self._timeout = DEFAULT_TIMEOUT if timeout is None else timeout
        local = urlsplit(self.url).hostname in ("localhost", "127.0.0.1", "::1")
        self._http = httpx2.Client(
            base_url=self.url,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            # An Arrow producer can issue another request while holding a connection.
            # Bound the pool wait too, so simultaneous producers cannot deadlock the pool.
            timeout=httpx2.Timeout(self._timeout),
            limits=httpx2.Limits(max_connections=_REQUESTS_AT_ONCE + _HELD),
            # a proxy of the environment is not asked for this machine
            trust_env=not local,
        )
        self._urls: dict[str, httpx2.URL] = {}
        self._others = threading.BoundedSemaphore(_REQUESTS_AT_ONCE)
        self._scope = threading.local()
        # A suspended block can be finalized on this thread during collection.
        self._snapshot_lock = threading.RLock()
        self._open_blocks = 0
        self._closed = False
        try:
            # a wrong URL or token is told now, not at the first statement
            self._post("v1/sql", {"query": "SELECT 1"})
        except BaseException:
            self._http.close()
            raise

    def _check_open(self) -> None:
        if self._closed:
            raise refusal(embedded.ProgrammingError, "cannot operate on a closed connection", "misuse")

    @property
    def in_transaction(self) -> bool:
        current = getattr(self._scope, "current", None)
        return current is not None and current.transaction is not None

    @property
    def _writing(self) -> bool:
        """Whether this thread is in a transaction that writes."""
        return self.in_transaction and self._scope.current.transaction.writes

    def _post(self, route: str, body: dict) -> dict:
        if self.in_transaction:
            current = self._scope.current.transaction
            if route in ("v1/sql", "v1/cypher"):
                route = route.replace("v1/", "v1/transaction/")
                body = {"transaction": current.id, "statement": body}
            elif route == "v1/batch" and current.writes:
                # executemany: `batch()` is refused before it gets here
                route = "v1/transaction/batch"
                body = {"transaction": current.id, "batch": body}
        return self._request("POST", route, body)

    def _outside_snapshot(self) -> None:
        if not self.in_transaction:
            return
        if self._writing:
            raise refusal(
                embedded.ProgrammingError,
                "only execute, executemany, and cypher work in this block",
                "misuse",
                "run this outside the transaction",
            )
        raise refusal(embedded.ProgrammingError, "only SQL and Cypher reads work in this block", "read_only")

    def _request(
        self,
        method: str,
        route: str,
        body: dict | None = None,
        *,
        upload: Iterator[bytes] | None = None,
        params: dict | None = None,
    ) -> dict | bytes:
        self._check_open()
        if not route.startswith("v1/transaction/"):
            self._outside_snapshot()
        content = upload
        headers = {"Content-Type": "application/octet-stream"} if upload is not None else None
        if body is not None:
            content = json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
        saved = "a write may still have been saved: check before you send it again"
        try:
            # Resolve each fixed route once, including any prefix on the server URL.
            # Import options belong to one upload and must never carry over.
            url = self._urls.get(route, route)
            request = self._http.build_request(method, url, content=content, headers=headers, params=params)
            if params is None and route not in self._urls:
                self._urls[route] = request.url
            held = route.startswith("v1/transaction/") and route != "v1/transaction/begin"
            if not held and not self._others.acquire(timeout=min(self._timeout, threading.TIMEOUT_MAX)):
                raise httpx2.PoolTimeout("all connections are busy")
            try:
                response = self._http.send(request)
            finally:
                if not held:
                    self._others.release()
        except (httpx2.ConnectError, httpx2.ConnectTimeout) as e:
            raise refusal(
                embedded.OperationalError,
                f"cannot connect to {self.url}: {e}",
                "open",
                "start the server with `humemdb serve FILE`, and check the URL",
            ) from e
        except httpx2.PoolTimeout as e:
            raise _unanswered(
                refusal(
                    embedded.OperationalError,
                    f"no free connection in {self._timeout} s, nothing was sent",
                    "timeout",
                    "finish other requests before retrying",
                )
            ) from e
        except httpx2.TimeoutException as e:
            raise _unanswered(
                refusal(
                    embedded.OperationalError,
                    f"the server did not answer in {self._timeout} s",
                    "timeout",
                    f"{saved}; connect(url, timeout=...) waits longer",
                )
            ) from e
        except (httpx2.HTTPError, httpx2.InvalidURL) as e:
            raise _unanswered(
                refusal(
                    embedded.OperationalError,
                    f"the request to {self.url} failed: {e}",
                    "io",
                    f"{saved} (a request over the server's --request-limit fails this way too)",
                )
            ) from e
        try:
            if route == "v1/sql/arrow" and response.is_success:
                if (
                    response.status_code != 200
                    or response.headers.get("content-type") != "application/vnd.apache.arrow.stream"
                ):
                    raise ValueError
                return response.content
            answer = response.json()
            if response.is_success:
                if upload is not None:
                    answer["columns"] = [tuple(c) for c in answer["columns"]]
                    return embedded.ImportResult._from_server(**answer)
                if route == "v1/transaction/begin":
                    if not isinstance(answer["transaction"], str) or not answer["transaction"]:
                        raise ValueError
                    return answer
                if route in ("v1/transaction/commit", "v1/transaction/rollback"):
                    if answer["ended"] is not True:
                        raise ValueError
                    return answer
                # another service may answer 200 as well
                for one in answer["results"] if route in ("v1/batch", "v1/transaction/batch") else [answer]:
                    _ = one["tables"] if route == "v1/schema" else (one["columns"], one["rows"], one["truncated"])
                return answer
            error = answer["error"]
            _ = error["code"], error["message"]
        except (ValueError, KeyError, TypeError, OverflowError):
            raise _unanswered(
                refusal(
                    embedded.InterfaceError,
                    f"{self.url} answered {response.status_code} and not as a HumemDB server does",
                    "io",
                    f"check the URL; {saved}",
                )
            ) from None
        raise _error(error)

    def cursor(self) -> Cursor:
        return Cursor(self)

    def execute(self, sql: str, parameters=None) -> Cursor:
        return Cursor(self).execute(sql, parameters)

    def executemany(self, sql: str, seq_of_parameters) -> Cursor:
        return Cursor(self).executemany(sql, seq_of_parameters)

    def read(self, sql: str, parameters=None) -> Cursor:
        """`execute` of a statement that can never write: the server refuses one that would."""
        return Cursor(self)._run(sql, parameters, {"read": True})

    def read_arrow(self, sql: str, parameters=None):
        """Read one SQL statement into a pyarrow.Table, with binary columns kept as bytes."""
        self._check_open()
        if is_transaction_statement(sql):
            raise no_transaction("BEGIN, COMMIT, ROLLBACK, or SAVEPOINT")
        try:
            import pyarrow as pa
        except ImportError:
            raise _unsupported("read_arrow()", "run `uv add pyarrow` for Arrow reads over a server") from None
        if BLANKS.fullmatch(sql):
            return pa.table({})
        data = self._request("POST", "v1/sql/arrow", {"query": sql, "params": _encode(_sql_params(parameters))})
        # Arrow permits EOF at a message boundary. Require the server's explicit end marker
        # so a missing batch cannot be mistaken for an empty answer.
        try:
            if not data.endswith(b"\xff\xff\xff\xff\0\0\0\0"):
                raise ValueError("missing end marker")
            source = pa.BufferReader(data)
            with pa.ipc.open_stream(source) as stream:
                table = stream.read_all()
            if source.tell() != len(data):
                raise ValueError("bytes after the end marker")
            return table
        except (ValueError, OSError, pa.ArrowException) as e:
            raise refusal(embedded.InterfaceError, f"invalid Arrow result from {self.url}: {e}", "io") from e

    def cypher(self, query: str, parameters=None, *, vectors: str = "list", **kwparameters) -> Result:
        return self._cypher(query, parameters, vectors, kwparameters, {})

    def read_cypher(self, query: str, parameters=None, *, vectors: str = "list", **kwparameters) -> Result:
        """`cypher` of a statement that can never write: the server refuses one that would."""
        return self._cypher(query, parameters, vectors, kwparameters, {"read": True})

    def _cypher(self, query: str, parameters, vectors: str, kwparameters: dict, more: dict) -> Result:
        # checked before the statement runs, so that a write is never done and then refused
        if vectors == "numpy":
            try:
                import numpy  # noqa: F401
            except ImportError:
                raise refusal(
                    embedded.ProgrammingError,
                    'vectors="numpy" needs NumPy, which is not installed',
                    "misuse",
                    'run `uv add numpy`, or read the vectors as lists with vectors="list"',
                ) from None
        elif vectors != "list":
            raise refusal(
                embedded.ProgrammingError,
                f'vectors is "list" or "numpy", not {vectors!r}',
                "misuse",
                'write vectors="numpy" for float32 arrays, or leave it out for lists',
            )
        params = _cypher_params(_named_params(parameters, kwparameters))
        answer = self._post("v1/cypher", {"query": query, "params": params, **more})
        _whole(answer, self._writing)
        return Result(answer, vectors == "numpy")

    def batch(self, statements) -> list:
        """The statements as one transaction: a `Cursor` for each SQL one, a `Result` for each
        Cypher one."""
        self._check_open()
        if self.in_transaction:
            raise refusal(embedded.ProgrammingError, "a transaction is already open", "misuse")
        steps = checked(statements)
        sent = []
        for kind, text, params in steps:
            if kind == "sql":
                params = _encode(_sql_params(params), step=True)
            else:
                params = _cypher_params(_named_params(params), step=True)
            sent.append({kind: text, "params": params})
        if not sent:
            return []
        answers = self._post("v1/batch", {"statements": sent})["results"]
        for answer in answers:
            _whole(answer, False)
        return [
            Cursor(self)._set(a) if kind == "sql" else Result(a) for (kind, _, _), a in zip(steps, answers, strict=True)
        ]

    def explain(self, query, parameters=None, **kwparameters):
        raise _unsupported("explain()", _USE_EMBEDDED)

    def import_file(self, path, *, format=None, **kwargs):
        self._check_open()
        self._outside_snapshot()
        path = os.fspath(path)
        if format == "arrow":
            raise refusal(embedded.ProgrammingError, "format= is 'csv', 'jsonl', or 'json', not 'arrow'", "misuse")
        params = _import_params(embedded._import_format(path) if format is None else format, **kwargs)
        try:
            # Opening a named pipe can block even before reading its first byte.
            if not stat.S_ISREG(os.stat(path).st_mode):
                raise refusal(embedded.DataError, f"{path} is not a regular file", "data", "write it to a file first")
            flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
            file = os.fdopen(os.open(path, flags), "rb")
        except (OSError, ValueError) as e:
            raise refusal(embedded.DataError, f"cannot open {path}: {e}", "data") from e
        with file:
            try:
                before = os.fstat(file.fileno())
            except (OSError, ValueError) as e:
                raise refusal(embedded.DataError, f"cannot read {path}: {e}", "data") from e
            if not stat.S_ISREG(before.st_mode):
                raise refusal(embedded.DataError, f"{path} is not a regular file", "data")
            return self._request("POST", "v1/import", upload=_upload(path, file, before), params=params)

    def import_arrow(self, data, **kwargs):
        self._check_open()
        self._outside_snapshot()
        params = _import_params("arrow", **kwargs)
        if not hasattr(data, "__arrow_c_stream__"):
            raise refusal(embedded.ProgrammingError, "import_arrow takes an object with __arrow_c_stream__", "misuse")
        try:
            import pyarrow as pa
        except ImportError:
            raise _unsupported("import_arrow()", "run `uv add pyarrow` for Arrow imports over a server") from None
        with contextlib.closing(_arrow_upload(pa, data)) as upload:
            try:
                return self._request("POST", "v1/import", upload=upload, params=params)
            except embedded.Error as error:
                # A rolled back import does not rewind a one-shot producer.
                note = "Before retrying, recreate any one-shot Arrow reader from the beginning."
                error.add_note(note)
                fix = getattr(error, "fix", None)
                error.fix = f"{fix}. {note}" if fix else note
                raise

    def executescript(self, sql_script):
        raise _unsupported("executescript()", f"{_USE_BATCH}, or {_USE_EMBEDDED}")

    def property_graph(self) -> str:
        return self._request("GET", "v1/schema")["graph"]

    def advise(self, statement, parameters=None, **kwparameters):
        raise _unsupported("advise()", _USE_EMBEDDED)

    def enable_checksums(self):
        raise _unsupported("enable_checksums()", _USE_EMBEDDED)

    def transaction(self, *, read_only: bool = False):
        return self._snapshot(bool(read_only))

    def _begin(self, read_only: bool) -> "_Open":
        if self.in_transaction:
            raise refusal(embedded.ProgrammingError, "a transaction is already open", "misuse")
        answer = self._post("v1/transaction/begin", {"read_only": read_only})
        return _Open(answer["transaction"], not read_only)

    def _end(self, transaction: "_Open", commit: bool) -> None:
        body = {"transaction": transaction.id}
        if commit:
            try:
                self._post("v1/transaction/commit", body)
                return
            except embedded.Error as error:
                if transaction.writes and getattr(error, "unanswered", False):
                    # The reply may be lost. The server remembers what became of a write, so
                    # asking once more runs nothing twice.
                    try:
                        self._post("v1/transaction/commit", body)
                        return
                    except embedded.Error as again:
                        if again.code == "rolled_back":
                            raise
                        # Either try may have arrived, so neither error says what happened.
                        raise refusal(
                            embedded.OperationalError,
                            "no answer to commit tells whether the transaction was saved",
                            error.code,
                            "the writes may still have been saved: check before you send them again",
                        ) from again
                if error.code != "busy":
                    raise
                # A statement whose timeout the caller handled may still be running.
                # The server refused the commit, and rollback can stop the statement.
                if transaction.writes:
                    # Nothing is saved, so the block has to raise.
                    with contextlib.suppress(Exception):
                        self._post("v1/transaction/rollback", body)
                    raise
        self._post("v1/transaction/rollback", body)

    @contextlib.contextmanager
    def _using(self, transaction: "_Open"):
        # A context manager can be entered on one thread and exited on another.
        # Invalidate the original thread's scope even if cleanup moves threads.
        scope = SimpleNamespace(transaction=transaction)
        self._scope.current = scope
        try:
            yield self
        finally:
            scope.transaction = None

    @contextlib.contextmanager
    def _snapshot(self, read_only: bool):
        # close() in any thread must leave the transport open until the end reply.
        with self._snapshot_lock:
            self._check_open()
            self._open_blocks += 1
        try:
            transaction = self._begin(read_only)
            try:
                with self._using(transaction):
                    yield self
            except BaseException as original:
                try:
                    self._end(transaction, False)
                except Exception as error:
                    with contextlib.suppress(Exception):
                        original.add_note(f"Could not confirm the rollback: {error}")
                raise
            else:
                self._end(transaction, True)
        finally:
            with self._snapshot_lock:
                self._open_blocks -= 1

    def _in_snapshot(self, transaction, method, /, *args, **kwargs):
        # An async worker can serve a different task on its next call.
        with self._using(transaction):
            return method(*args, **kwargs)

    def commit(self):
        raise no_transaction("commit()")

    def rollback(self):
        raise no_transaction("rollback()")

    def __enter__(self):
        raise _unsupported(
            "`with conn:`, which is a transaction,",
            f"{_USE_BATCH}; to close at the end of a block, write `with contextlib.closing(conn):`",
        )

    def __exit__(self, exc_type, exc, tb):
        return False

    def close(self) -> None:
        with self._snapshot_lock:
            active = self._open_blocks
            if not active:
                self._closed = True
        if active:
            raise refusal(embedded.ProgrammingError, "close() cannot run inside a transaction block", "misuse")
        self._http.close()
