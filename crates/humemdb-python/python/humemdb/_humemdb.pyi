# Type stubs of the extension module, kept by hand (#19). Early release and unstable.

import datetime
import os
import sys
from collections.abc import Iterable, Iterator, Mapping, Sequence
from types import TracebackType
from typing import Any, Final, Literal, TypeAlias, overload

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
else:
    from typing_extensions import Buffer

# What a SQL parameter may be: one scalar per `?` placeholder, as in every SQL driver. A date or a
# datetime binds as its isoformat() text. A one-dimensional, C-contiguous float32 buffer (a NumPy
# array, array.array("f"), a memoryview of format "f") is a vector; Buffer also admits other
# buffers, which the call refuses with the fix named. A list, a tuple or a dict is refused with the
# fix named (#544): pass one `?` per item for IN, or `json.dumps(value, separators=(",", ":"), sort_keys=True)` text (compact) to store or read JSON.
SqlParam: TypeAlias = None | bool | int | float | str | bytes | bytearray | Buffer | datetime.date | datetime.datetime
# What a Cypher parameter may be: a SqlParam, or a list, a tuple or a dict of values. In Cypher a
# date is a date, a datetime (with a time zone) or a local datetime (naive), and a str is a string,
# which never equals one.
Param: TypeAlias = SqlParam | list[Any] | tuple[Any, ...] | dict[str, Any]
# What a SQL row holds: the five SQLite types.
SqlValue: TypeAlias = None | int | float | str | bytes
# What a Cypher record holds. A node is a dict of its properties with "_labels", a relationship
# one with "_type". A node that is a whole column of the result (`RETURN n`) has "_labels" or
# "_type" first and then its properties that are not null in the order of the mapping; a node
# inside a list or a map has its keys in alphabetical order.
CypherValue: TypeAlias = (
    None | bool | int | float | str | bytes | datetime.date | datetime.datetime | list[Any] | dict[str, Any]
)

apilevel: Final[str]
threadsafety: Final[int]
paramstyle: Final[str]
sqlite_version: Final[str]

class Warning(Exception): ...

class Error(Exception):
    """The base of every error."""

    code: str
    """A short stable code, such as "busy", "constraint", "refused", or "syntax"."""
    fix: str | None
    """What to do about it, where HumemDB says: the form to write instead, or the next step."""
    neo4j_code: str | None
    """Neo4j's code, for an error that Cypher raises as Neo4j does."""

class InterfaceError(Error): ...
class DatabaseError(Error): ...
class DataError(DatabaseError): ...
class OperationalError(DatabaseError): ...
class IntegrityError(DatabaseError): ...
class InternalError(DatabaseError): ...
class ProgrammingError(DatabaseError): ...
class NotSupportedError(DatabaseError): ...

def repair_checksums(database: str | os.PathLike[str]) -> None:
    """Write the page checksums of a closed file again, after another SQLite program wrote it.

    The step that a checksum error ("damaged file: ...") names. The file must pass
    `PRAGMA integrity_check` first, or this refuses it and changes nothing; no connection may use
    it meanwhile. It rewrites every page, so it needs room for a second copy of the file.
    """

def fts_text(text: str) -> str:
    """The full-text query that searches `text` as plain words, the SQL function `fts_text`.

    For a parameter of a Cypher search. A row needs one of the words, and `bm25` ranks a row with
    more of them first. Text with no word finds nothing.
    """

class Limits:
    def __enter__(self) -> Limits: ...
    def __exit__(self, *exc: object) -> None: ...

def limits(
    *, timeout: float | None = None, max_rows: int | None = None, max_bytes: int | None = None
) -> Limits:
    """Limits for the calls made inside `with humemdb.limits(...):`, on this thread (added after
    0.7.0). `timeout` is in seconds, counted from entering the block; it covers the wait for the
    writer and for a free reader and stops SQLite and DuckDB with `OperationalError`, code
    "timeout". A write it stops is rolled back whole. `max_rows` and `max_bytes` cut each result
    and set `truncated` on it; a statement that writes runs to its end."""

def connect(
    database: str | os.PathLike[str],
    *,
    readers: int | None = None,
    cache_entries: int | None = None,
    durability: Literal["strict", "relaxed"] | None = None,
    open_graph: bool | None = None,
    duckdb: bool | None = None,
    restricted: bool | None = None,
    duckdb_memory: int | None = None,
) -> Connection:
    """Open a handle on the database of a file, or a new one for ":memory:".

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
    docs/limits.md, "Keeping DuckDB off").

    The graph mapping is inferred from the tables; override it per table with the standard SQL/PGQ
    statement `conn.execute("CREATE PROPERTY GRAPH ...")`, and read it back with
    `Connection.property_graph()` (docs, "Tables as a graph"). A "date", "datetime", or
    "localdatetime" column holds one standard text form; a statement that compares it is refused
    until the SQL its message names has run (docs, "Dates and datetimes").
    """

class Connection:
    @property
    def in_transaction(self) -> bool: ...
    def cursor(self) -> Cursor: ...
    def execute(self, sql: str, parameters: Sequence[SqlParam] | None = None) -> Cursor: ...
    def read(self, sql: str, parameters: Sequence[SqlParam] | None = None) -> Cursor:
        """One SQL query that can never write: anything else raises ProgrammingError (code
        "read_only") and does not run. Added after 0.7.0."""
    def read_cypher(
        self,
        query: str,
        parameters: Mapping[str, Param] | None = None,
        *,
        vectors: Literal["list", "numpy"] = "list",
        **kwparameters: Param,
    ) -> Result:
        """`cypher()` for a statement that can never write. Added after 0.7.0."""
    def executemany(self, sql: str, seq_of_parameters: Iterable[Sequence[SqlParam]]) -> Cursor:
        """Run the statement once per parameter sequence, all in one transaction."""
    def executescript(self, sql_script: str) -> Cursor:
        """Outside a block, a script of several statements is one transaction: a failure leaves none
        of the statements before it, unless it controls transactions itself (BEGIN, COMMIT,
        SAVEPOINT) or has a VACUUM, PRAGMA, or ATTACH, which end the transaction first. Inside a
        block, a script with a transaction statement raises ProgrammingError."""
    def import_file(
        self,
        path: str | os.PathLike[str],
        *,
        table: str | None = None,
        documents: str | None = None,
        node: str | None = None,
        relationship: str | None = None,
        key: str | None = None,
        source: str | None = None,
        target: str | None = None,
        source_key: str | None = None,
        target_key: str | None = None,
        format: Literal["csv", "jsonl", "json"] | None = None,
        on_conflict: Literal["fail", "ignore", "replace"] = "fail",
    ) -> ImportResult:
        """Import a CSV, JSON Lines, or JSON array file: all rows or none, in chunks, so memory does
        not grow with the file. Name what it holds with exactly one of `table=`, `documents=` (one
        JSON object per row, into the column `doc`), `node=` (a label, with `key=`), or
        `relationship=` (a type, with `source=` and `target=` labels, and `source_key=` and
        `target_key=` for the file columns that hold the two ends, `"src"` and `"dst"` when left out). A missing table or label is made
        from the file: names from the header, and a column is a number only if every value in the
        file is one. An existing one keeps its declared types, and a column it lacks is an error
        that names the fix. `on_conflict` is what a duplicate key does. A bad row raises DataError
        with its line. Inside `with conn.transaction():` it runs under a savepoint."""
    def import_arrow(
        self,
        data: object,
        *,
        table: str | None = None,
        documents: str | None = None,
        node: str | None = None,
        relationship: str | None = None,
        key: str | None = None,
        source: str | None = None,
        target: str | None = None,
        source_key: str | None = None,
        target_key: str | None = None,
        on_conflict: Literal["fail", "ignore", "replace"] = "fail",
    ) -> ImportResult:
        """`import_file` for data in memory: any object with `__arrow_c_stream__` (a pyarrow table
        or RecordBatchReader, a Polars or pandas DataFrame, a DuckDB result). The rows are read in
        Rust, a batch at a time, with the same targets, `on_conflict`, and transaction as
        `import_file`. A new table takes its types from the Arrow schema, and a fixed-size list of
        float32 is a vector. A column of another type raises ProgrammingError with its name."""
    def property_graph(self) -> str:
        """The graph mapping now in force as one `CREATE PROPERTY GRAPH` statement: inferred from
        the tables, with the graph that `CREATE PROPERTY GRAPH` stored on top. Run the text back
        to pin it; `DROP PROPERTY GRAPH name` returns to inference."""
    def commit(self) -> None:
        """Commits the transaction that `execute("BEGIN")` opened. With none open there is nothing
        to do (autocommit); ProgrammingError inside a `with` block."""
    def rollback(self) -> None:
        """Undoes the transaction that `execute("BEGIN")` opened. ProgrammingError with none open,
        and inside a `with` block, where an exception rolls it back."""
    def close(self) -> None: ...
    def transaction(self, *, read_only: bool = False) -> Transaction:
        """`with conn.transaction():` commits when the block ends and rolls back when it raises.

        With `read_only=True`, every SQL and Cypher read in the block sees the database as it was
        when the block began, also while another connection or process commits. It takes no write
        lock, a write in it raises `ProgrammingError`, and its reads run on SQLite. It needs a
        database in a file. While it is open the WAL file cannot be restarted, so keep it short."""
    def __enter__(self) -> Connection:
        """`with conn:` is `with conn.transaction():`."""
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> Literal[False]: ...
    def cypher(
        self,
        query: str,
        parameters: Mapping[str, Param] | None = None,
        *,
        vectors: Literal["list", "numpy"] = "list",
        **kwparameters: Param,
    ) -> Result:
        """`vectors="numpy"` returns a vector property as a float32 `numpy.ndarray` (a null stays
        None); NumPy must be installed (`uv add numpy`). The default is a list of floats."""
    def advise(
        self,
        statement: str,
        parameters: Mapping[str, Param] | None = None,
        **kwparameters: Param,
    ) -> Result:
        """The indexes that would serve a SQL or Cypher statement, as rows with `action`
        (`create index`, or `rewrite` when an index exists and the statement is written another
        way), `statement` (SQL to run as it is), and `why`. The statement is not run and nothing
        is created. No rows: nothing to suggest."""
    def explain(
        self,
        query: str,
        parameters: Mapping[str, Param] | None = None,
        **kwparameters: Param,
    ) -> dict[str, Any]:
        """What a Cypher statement would do, without running it: access, parameters, columns,
        steps (kind, tables, sql, parameters), notices (among them the ON DELETE actions of
        tables outside the graph that a delete may start), and searches (one line per full-text
        index searched, with its tokenizer)."""
    @property
    def checksums(self) -> bool:
        """Whether the file keeps and verifies a checksum on each page (a file that HumemDB
        creates does; a database in memory and an older file do not)."""
    def enable_checksums(self) -> None:
        """Give a file with no page checksums one on every page: VACUUM rewrites the file, so it
        needs room for a second copy; run it with no other statement running."""

class Transaction:
    def __enter__(self) -> Connection: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> Literal[False]: ...

class Cursor:
    arraysize: int
    @property
    def description(
        self,
    ) -> tuple[tuple[str, None, None, None, None, None, None], ...] | None: ...
    @property
    def rowcount(self) -> int: ...
    @property
    def lastrowid(self) -> int | None: ...
    @property
    def truncated(self) -> bool:
        """Whether a limit of `humemdb.limits` cut rows from the end of the last result."""
    @property
    def engine(self) -> Literal["sqlite", "duckdb"] | None:
        """Which engine ran the last statement on this cursor (from 0.7.0). `"duckdb"` only for a read
        that the DuckDB copy answered; a write, and a read that was tried on DuckDB and answered by
        SQLite, say `"sqlite"`, as do `executemany()` and `executescript()`, whatever they were given.
        None before the first statement and after an `execute()` of a text with no statement.
        A failed `execute()` leaves the earlier result and its engine."""
    @property
    def connection(self) -> Connection: ...
    def execute(self, sql: str, parameters: Sequence[SqlParam] | None = None) -> Cursor: ...
    def executemany(self, sql: str, seq_of_parameters: Iterable[Sequence[SqlParam]]) -> Cursor: ...
    def fetchone(self) -> tuple[SqlValue, ...] | None: ...
    def fetchmany(self, size: int | None = None) -> list[tuple[SqlValue, ...]]: ...
    def fetchall(self) -> list[tuple[SqlValue, ...]]: ...
    def close(self) -> None: ...
    def setinputsizes(self, sizes: Any) -> None: ...
    def setoutputsize(self, size: Any, column: Any = None) -> None: ...
    def __iter__(self) -> Cursor: ...
    def __next__(self) -> tuple[SqlValue, ...]: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """The rows not fetched yet as an Arrow C stream (a PyCapsule); the cursor is then exhausted."""

class Record:
    @overload
    def __getitem__(self, key: str) -> CypherValue: ...
    @overload
    def __getitem__(self, key: int) -> CypherValue: ...
    def get(self, key: str | int, default: Any = None) -> Any: ...
    def keys(self) -> list[str]: ...
    def values(self) -> list[CypherValue]: ...
    def items(self) -> list[tuple[str, CypherValue]]: ...
    def data(self) -> dict[str, CypherValue]: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[CypherValue]: ...

class ImportResult:
    """What `Connection.import_file` did."""

    @property
    def rows(self) -> int:
        """Rows the file or the stream held."""
    @property
    def name(self) -> str:
        """The table that holds the rows."""
    @property
    def created(self) -> bool:
        """Whether the import made the table."""
    @property
    def skipped(self) -> int:
        """Rows that `on_conflict="ignore"` skipped."""
    @property
    def columns(self) -> list[tuple[str, str]]:
        """The columns of the file: name and declared SQL type."""
    @property
    def statement(self) -> str | None:
        """The statement that made the table, or None when it existed."""

class Counters:
    """What a Cypher write changed, as Neo4j counts it."""

    @property
    def nodes_created(self) -> int: ...
    @property
    def nodes_deleted(self) -> int: ...
    @property
    def relationships_created(self) -> int: ...
    @property
    def relationships_deleted(self) -> int: ...
    @property
    def properties_set(self) -> int: ...
    @property
    def contains_updates(self) -> bool: ...
    def __eq__(self, other: object) -> bool: ...

class Result:
    @property
    def engine(self) -> Literal["sqlite", "duckdb"]:
        """Which engine answered (from 0.7.0): `"duckdb"` only for a read that the DuckDB copy
        answered, else `"sqlite"`, writes included."""
    @property
    def records(self) -> list[Record]: ...
    @property
    def truncated(self) -> bool:
        """Whether a limit of `humemdb.limits` cut rows from the end of the result."""
    @property
    def notices(self) -> list[str]: ...
    @property
    def counters(self) -> Counters | None:
        """What a write changed; None for a statement that is not a write."""
    def keys(self) -> list[str]: ...
    def data(self) -> list[dict[str, CypherValue]]: ...
    def single(self, strict: bool = False) -> Record | None:
        """The one record, None for none; the first with a warning for more (strict raises)."""
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[Record]: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Every record as an Arrow C stream (a PyCapsule), typed from the compiled query."""
