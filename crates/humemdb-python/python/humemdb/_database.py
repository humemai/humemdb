import json
import os
from contextlib import ExitStack, contextmanager
from threading import Lock

import humemdb


def encode_metadata(value):
    # Serialize first so the encoder rejects circular references before walking the keys.
    encoded = json.dumps(value, allow_nan=False)
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, dict):
            if not all(isinstance(k, str) for k in item):
                raise ValueError("Metadata keys must be strings")
            pending.extend(item.values())
        elif isinstance(item, (list, tuple)):
            pending.extend(item)
    return encoded


class Database:
    """One connection per adapter. Serialize whole transactions, including calls from asyncio workers."""

    _framework = "LangGraph"

    def _open(self, database, schema):
        self._lock = Lock()
        if os.fspath(database).lower().startswith(("http://", "https://")):
            raise ValueError(f"{self._framework} requires an embedded HumemDB database")
        self._file = os.fspath(database) != ":memory:"
        self._db = humemdb.connect(database)
        try:
            self._db.executescript(schema)
        except BaseException:
            self.close()
            raise

    def _execute(self, sql, params=()):
        cursor = self._db.execute(sql, params)
        if cursor.truncated:
            raise humemdb.OperationalError(f"HumemDB limits truncated a {self._framework} operation")
        return cursor

    @contextmanager
    def _snapshot(self):
        # A file can use a separate reader unless the shared writer has temp objects or attachments.
        with ExitStack() as stack:
            if self._file:
                try:
                    stack.enter_context(self._db.transaction(read_only=True))
                except humemdb.ProgrammingError:
                    stack.enter_context(self._db.transaction())
            else:
                stack.enter_context(self._db.transaction())
            yield

    def close(self):
        with self._lock:
            self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
