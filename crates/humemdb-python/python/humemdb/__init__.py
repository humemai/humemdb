"""HumemDB: an embedded database for agent memory, over one SQLite file.

Pre-release: everything here is unstable and will change.

``humemdb.connect(path)`` returns a ``Connection`` that follows PEP 249 for SQL in SQLite's
autocommit, runs ``with conn.transaction():`` blocks in one transaction, and answers Cypher with
``conn.cypher(query, params)``. Connections to one file in a process share one database.
"""

from ._humemdb import (
    Connection,
    Counters,
    Cursor,
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Record,
    Result,
    Transaction,
    Warning,
    apilevel,
    connect,
    paramstyle,
    sqlite_version,
    threadsafety,
)

__all__ = [
    "Connection",
    "Counters",
    "Cursor",
    "DatabaseError",
    "DataError",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Record",
    "Result",
    "Transaction",
    "Warning",
    "apilevel",
    "connect",
    "paramstyle",
    "sqlite_version",
    "threadsafety",
]
