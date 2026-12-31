"""HumemDB: an embedded database for agent memory, over one SQLite file.

Early release: everything here is unstable and will change.

``humemdb.connect(url, token=...)`` is the same on a server (``humemdb serve``), which several
programs share, and ``humemdb.connect_async`` is the form for asyncio.

``humemdb.connect(path)`` returns a ``Connection`` that follows PEP 249 for SQL in SQLite's
autocommit, runs ``with conn.transaction():`` blocks in one transaction, and answers Cypher with
``conn.cypher(query, params)``. Connections to one file in a process share one database. SQLite runs every
write; a heavy read may run on a DuckDB copy that is kept beside the file, with SQLite's answer.
"""

import os as _os
from importlib.metadata import version as _version
from typing import TYPE_CHECKING, Literal

from ._humemdb import (
    Connection,
    Counters,
    Cursor,
    DatabaseError,
    DataError,
    Error,
    ImportResult,
    IntegrityError,
    InterfaceError,
    InternalError,
    Limits,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Record,
    Result,
    Transaction,
    Warning,
    apilevel,
    fts_text,
    limits,
    paramstyle,
    repair_checksums,
    sqlite_version,
    threadsafety,
)
from ._humemdb import connect as _connect_file

if TYPE_CHECKING:
    from ._async import AsyncConnection

__version__ = _version("humemdb")
"""The version of the installed package, the one in its metadata (PEP 440: `0.3.0`)."""

__all__ = [
    "Connection",
    "Counters",
    "Cursor",
    "DatabaseError",
    "DataError",
    "Error",
    "ImportResult",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "Limits",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Record",
    "Result",
    "Transaction",
    "Warning",
    "__version__",
    "apilevel",
    "connect",
    "connect_async",
    "fts_text",
    "limits",
    "paramstyle",
    "repair_checksums",
    "sqlite_version",
    "threadsafety",
]


def _is_url(database) -> bool:
    return isinstance(database, str) and database.lower().startswith(("http://", "https://"))


def connect(
    database: str | _os.PathLike[str],
    *,
    token: str | None = None,
    timeout: float | None = None,
    readers: int | None = None,
    cache_entries: int | None = None,
    durability: Literal["strict", "relaxed"] | None = None,
    open_graph: bool | None = None,
    duckdb: bool | None = None,
    restricted: bool | None = None,
    duckdb_memory: int | None = None,
    search_oversampling: int | None = None,
) -> Connection:
    """Open a handle on the database of a file, or a new one for ":memory:", or connect to a
    server (``humemdb serve``) by its URL.

    With a URL ("http://localhost:8080"), `token` is the server's (else HUMEMDB_TOKEN) and
    `timeout` the seconds to wait for an answer (60). The connection has the methods, cursors,
    records, and exceptions of the embedded one; docs/server.md says what differs. The other
    keywords are for a file.

    Connecting again to a file open in this process shares its database. `readers` is the most
    read-only connections beside the writer (4), `cache_entries` the most compiled Cypher
    programs kept (256), `durability` what a commit promises for a file after a power cut:
    "relaxed" (the default: WAL with synchronous=NORMAL; a power cut or an operating system crash
    may lose the newest commits, never corrupts the file; a process crash loses none) or "strict"
    (synchronous=FULL; the log is on the device when the commit returns). `open_graph=True` lets
    Cypher writes use labels, relationship types, and properties that nobody declared: they go to two
    tables that HumemDB owns (off by default, and the write is then refused). `duckdb=False` (from
    0.7.0) keeps DuckDB off: every read runs on SQLite, no copy of the file is built, DuckDB is never
    started, and the triggers and change log of an earlier copy are dropped at the open (on by default;
    docs/limits.md, "Keeping DuckDB off"). `search_oversampling` (from 0.12.0) sets how many candidates of
    a vector search are ranked again by their vectors: unset, the search decides when to stop; 0,
    none; N, N for each row asked for (docs/cypher.md, "Rescoring").

    The graph mapping is inferred from the tables; override it per table with the standard SQL/PGQ
    statement `conn.execute("CREATE PROPERTY GRAPH ...")`, and read it back with
    `Connection.property_graph()` (docs, "Tables as a graph"). A "date", "datetime", or
    "localdatetime" column holds one standard text form; a statement that compares it is refused
    until the SQL its message names has run (docs, "Dates and datetimes").
    """
    options = {
        "readers": readers,
        "cache_entries": cache_entries,
        "durability": durability,
        "open_graph": open_graph,
        "duckdb": duckdb,
        "restricted": restricted,
        "duckdb_memory": duckdb_memory,
        "search_oversampling": search_oversampling,
    }
    if _is_url(database):
        given = [name for name, value in options.items() if value is not None]
        if given:
            raise TypeError(f"{', '.join(given)}: set where the server starts, not by a client of its URL")
        # only here: opening a file imports no HTTP library
        from ._client import RemoteConnection

        return RemoteConnection(database, token, timeout)
    if token is not None or timeout is not None:
        raise TypeError("token and timeout are for a server: pass its URL, such as http://localhost:8080")
    return _connect_file(database, **options)


def connect_async(database: str | _os.PathLike[str], **options) -> "AsyncConnection":
    """`connect` for asyncio: ``async with humemdb.connect_async(url) as conn:``, or
    ``conn = await humemdb.connect_async(url)``. The methods that run a statement are awaited, and
    leaving the block closes the connection."""
    from ._async import AsyncConnection

    return AsyncConnection(database, options)
