"""The connection for asyncio: ``humemdb.connect_async``.

The calls are those of ``connect``, run on threads. A file has one thread, so the calls of the tasks
that share a connection run one after another, and while one task is in ``async with
conn.transaction():`` the calls of the others wait for it to end. A server has a few threads, so
reads run side by side, and the server runs the writes one at a time. A task that is cancelled stops
waiting; a call that has started runs to its end, so a write outside a transaction may still be saved.
"""

import asyncio
import contextlib
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from functools import partial

import humemdb

from ._batch import is_transaction_statement, refusal

# the requests of one connection to a server that run at once
_REQUESTS = 8


def _no_statement():
    return refusal(
        humemdb.NotSupportedError,
        "BEGIN, COMMIT, ROLLBACK, and SAVEPOINT do not work on an async connection",
        "refused",
        "send the statements together with await conn.batch([...]), which is one transaction, "
        "or on a file run them in `async with conn.transaction():`",
    )


class Rows:
    """The answer to SQL on an async connection: the cursor of `connect`, for its rows. The cursor's
    own `execute` would run beside the turns of the tasks, so it is not here."""

    _READS = frozenset(
        ("fetchone", "fetchmany", "fetchall", "description", "rowcount", "lastrowid", "engine", "truncated", "close")
    )

    def __init__(self, cursor):
        self._cursor = cursor

    def __getattr__(self, name: str):
        if name in Rows._READS:
            return getattr(self._cursor, name)
        raise AttributeError(f"{name}: an async connection runs statements with await conn.execute(...)")

    def __iter__(self):
        # not the cursor's own iterator, which is the cursor
        return iter(self._cursor.fetchone, None)

    def __arrow_c_stream__(self, requested_schema=None):
        return self._cursor.__arrow_c_stream__(requested_schema)


class AsyncConnection:
    def __init__(self, database, options: dict):
        self._database = database
        self._options = options
        self._connection = None
        self._threads = None
        self._closed = False
        self._closing = None
        # of a file: one transaction or one call at a time. A task, and the tasks it starts, is in
        # the transaction whose mark it holds
        self._lock = asyncio.Lock()
        self._transaction = None
        self._mine = ContextVar("humemdb_transaction", default=None)

    async def _open(self) -> "AsyncConnection":
        if self._closed and self._connection is None:
            raise refusal(humemdb.ProgrammingError, "cannot operate on a closed connection", "misuse")
        if self._threads is not None and self._connection is None:
            raise refusal(humemdb.ProgrammingError, "another task is opening this connection", "misuse")
        if self._threads is None:
            workers = _REQUESTS if humemdb._is_url(self._database) else 1
            self._threads = ThreadPoolExecutor(workers, thread_name_prefix="humemdb")
            opened = self._threads.submit(humemdb.connect, self._database, **self._options)
            try:
                connection = await asyncio.wrap_future(opened)
            except BaseException:
                # also when the task is cancelled while the file opens
                opened.add_done_callback(lambda f: f.cancelled() or f.exception() or f.result().close())
                self._threads.shutdown(wait=False)
                self._closed = True
                raise
            if self._closed:
                # close() came while it opened
                self._threads.submit(connection.close)
                self._threads.shutdown(wait=False)
                raise refusal(humemdb.ProgrammingError, "the connection was closed while it opened", "misuse")
            self._connection = connection
        return self

    def __await__(self):
        return self._open().__await__()

    async def __aenter__(self) -> "AsyncConnection":
        return await self._open()

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        await self.close()
        return False

    def _check_open(self) -> None:
        if self._closed or self._connection is None:
            state = "a closed" if self._closed else "a connection that was never awaited:"
            raise refusal(humemdb.ProgrammingError, f"cannot operate on {state} connection", "misuse")

    def _in_transaction(self) -> bool:
        return self._transaction is not None and self._mine.get() is self._transaction

    def _turn(self):
        """What a call waits for: nothing in the task's own transaction, or on a server."""
        if humemdb._is_url(self._database) or self._in_transaction():
            return contextlib.nullcontext()
        return self._lock

    async def _run(self, function, /, *args, **kwargs):
        self._check_open()
        call = partial(function, *args, **kwargs)
        return await asyncio.get_running_loop().run_in_executor(self._threads, call)

    async def _call(self, method: str, /, *args, **kwargs):
        self._check_open()
        async with self._turn():
            return await self._run(getattr(self._connection, method), *args, **kwargs)

    async def execute(self, sql: str, parameters=None):
        """As `Connection.execute`. The answer has its rows: fetch from it without await."""
        # a transaction of one task would take in the writes of the others
        if isinstance(sql, str) and is_transaction_statement(sql):
            raise _no_statement()
        return Rows(await self._call("execute", sql, parameters))

    async def executemany(self, sql: str, seq_of_parameters):
        return Rows(await self._call("executemany", sql, seq_of_parameters))

    async def cypher(self, query: str, parameters=None, **kwargs):
        return await self._call("cypher", query, parameters, **kwargs)

    async def read(self, sql: str, parameters=None):
        return Rows(await self._call("read", sql, parameters))

    async def read_cypher(self, query: str, parameters=None, **kwargs):
        return await self._call("read_cypher", query, parameters, **kwargs)

    async def explain(self, query: str, parameters=None, **kwargs):
        return await self._call("explain", query, parameters, **kwargs)

    async def batch(self, statements):
        return [Rows(r) if hasattr(r, "fetchone") else r for r in await self._call("batch", statements)]

    async def import_file(self, path, **kwargs):
        return await self._call("import_file", path, **kwargs)

    async def import_arrow(self, data, **kwargs):
        return await self._call("import_arrow", data, **kwargs)

    @contextlib.asynccontextmanager
    async def transaction(self, *, read_only: bool = False):
        """``async with conn.transaction():`` as on a file: committed when the block ends, rolled
        back when it raises. The calls of other tasks wait for its end. A server has none."""
        self._check_open()
        block = self._connection.transaction(read_only=read_only)
        if self._in_transaction():
            # raises as a second block on a file does
            await self._run(block.__enter__)
        async with self._lock:
            entered = self._threads.submit(block.__enter__)
            try:
                await asyncio.wrap_future(entered)
            except BaseException:
                # cancelled while it began: the block that opens all the same is rolled back
                entered.add_done_callback(
                    lambda f: f.cancelled() or f.exception() or block.__exit__(asyncio.CancelledError, None, None)
                )
                raise
            self._transaction = object()
            mine = self._mine.set(self._transaction)
            failed = (None, None, None)
            try:
                yield self
            except BaseException as e:
                failed = (type(e), e, e.__traceback__)
                raise
            finally:
                self._transaction = None
                self._mine.reset(mine)
                # also when the task is cancelled again: the block must end
                await asyncio.shield(self._run(block.__exit__, *failed))

    async def close(self) -> None:
        if self._closing is not None:
            return await asyncio.shield(self._closing)
        if self._closed or self._connection is None:
            self._closed = True
            return
        if self._in_transaction():
            raise refusal(humemdb.ProgrammingError, "close() cannot run inside a transaction block", "misuse")
        # the transaction of another task, and the calls that run, end first
        async with self._turn():
            self._closed = True

        def end():
            self._threads.shutdown()
            self._connection.close()

        # also when this task is cancelled, and a second close() waits for it
        self._closing = asyncio.ensure_future(asyncio.to_thread(end))
        await asyncio.shield(self._closing)
