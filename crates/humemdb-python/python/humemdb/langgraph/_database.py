import os
from threading import Lock

import humemdb


class Database:
    """One connection per adapter. Serialize whole transactions, including calls from asyncio workers."""

    def _open(self, database, schema):
        self._lock = Lock()
        if os.fspath(database).lower().startswith(("http://", "https://")):
            raise ValueError("LangGraph requires an embedded HumemDB database")
        self._file = os.fspath(database) != ":memory:"
        self._db = humemdb.connect(database)
        try:
            self._db.executescript(schema)
        except BaseException:
            self.close()
            raise

    def close(self):
        with self._lock:
            self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
