"""HumemDB: an embedded database for agent memory, over one SQLite file.

Early release: everything here is unstable and will change.

``humemdb.connect(path)`` returns a ``Connection`` that follows PEP 249 for SQL in SQLite's
autocommit, runs ``with conn.transaction():`` blocks in one transaction, and answers Cypher with
``conn.cypher(query, params)``. Connections to one file in a process share one database. SQLite runs every
write; a heavy read may run on a DuckDB copy that is kept beside the file, with SQLite's answer.
"""

from importlib.metadata import version as _version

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
    connect,
    fts_text,
    limits,
    paramstyle,
    repair_checksums,
    sqlite_version,
    threadsafety,
)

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
    "fts_text",
    "limits",
    "paramstyle",
    "repair_checksums",
    "sqlite_version",
    "threadsafety",
]
