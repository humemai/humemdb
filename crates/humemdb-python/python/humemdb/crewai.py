"""Embedded CrewAI memory storage. Install the crewai extra to use this module."""

import asyncio
import json
import math
import struct
from array import array
from collections import Counter
from datetime import UTC, datetime

from crewai.memory.storage.backend import EmbeddingDimensionMismatchError
from crewai.memory.types import MemoryRecord, ScopeInfo
from crewai.memory.utils import normalize_scope_path

from humemdb._database import Database, encode_metadata

__all__ = ["HumemDBStorage"]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS crewai_memory (
    id TEXT PRIMARY KEY NOT NULL,
    content TEXT NOT NULL,
    scope TEXT NOT NULL,
    categories TEXT NOT NULL,
    metadata TEXT NOT NULL,
    importance REAL NOT NULL,
    created_at TEXT NOT NULL,
    created_us INTEGER NOT NULL,
    last_accessed TEXT NOT NULL,
    source TEXT,
    private INTEGER NOT NULL,
    embedding BLOB
);
CREATE INDEX IF NOT EXISTS crewai_memory_created ON crewai_memory(created_us DESC, id);
"""

_COLUMNS = "id, content, scope, categories, metadata, importance, created_at, last_accessed, source, private, embedding"


def _timestamp(value):
    # CrewAI defaults to naive UTC. Preserve the original timestamp for round trips.
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _vector(embedding):
    vector = array("f", embedding)
    if not vector or not all(map(math.isfinite, vector)):
        raise ValueError("Expected a nonempty finite float32 embedding")
    return vector


def _record(row):
    # HumemDB stores float32 values in little-endian order on every host.
    blob = row[10]
    embedding = list(struct.unpack(f"<{len(blob) // 4}f", blob)) if blob is not None else None
    return MemoryRecord(
        id=row[0],
        content=row[1],
        scope=row[2],
        categories=json.loads(row[3]),
        metadata=json.loads(row[4]),
        importance=row[5],
        created_at=datetime.fromisoformat(row[6]),
        last_accessed=datetime.fromisoformat(row[7]),
        source=row[8],
        private=bool(row[9]),
        embedding=embedding,
    )


def _filters(scope_prefix, categories=None):
    # Match CrewAI's literal prefix, including paths containing SQL wildcard characters.
    prefix = normalize_scope_path(scope_prefix or "").rstrip("/")
    where = "instr(scope, ?) = 1" if prefix else "1"
    params = [prefix] if prefix else []
    if categories:
        where += " AND EXISTS (SELECT 1 FROM json_each(categories) WHERE value IN (SELECT value FROM json_each(?)))"
        params.append(json.dumps(categories))
    return where, params


def _matches(metadata, filters):
    return all(key in metadata and metadata[key] == value for key, value in filters.items())


def _children(parent, scopes):
    prefix = parent.rstrip("/") + "/"
    return sorted(
        {prefix + path[len(prefix) :].split("/", 1)[0] for path in scopes if path.startswith(prefix) and path != prefix}
    )


class HumemDBStorage(Database):
    """CrewAI StorageBackend in one embedded HumemDB file."""

    _framework = "CrewAI"

    def __init__(self, database):
        self._open(database, _SCHEMA)

    def __deepcopy__(self, memo):
        # CrewAI copies Memory objects when binding agents. Share the connection and transaction lock.
        return self

    def _dimension(self):
        row = self._execute(
            "SELECT length(embedding) / 4 FROM crewai_memory WHERE embedding IS NOT NULL LIMIT 1"
        ).fetchone()
        return row[0] if row else None

    def save(self, records: list[MemoryRecord]) -> None:
        if not records:
            return
        with self._lock, self._db.transaction():
            dimension = self._dimension()
            for record in records:
                vector = _vector(record.embedding) if record.embedding else None
                if vector is not None:
                    if dimension is not None and dimension != len(vector):
                        raise EmbeddingDimensionMismatchError(dimension, len(vector))
                    dimension = len(vector)
                self._execute(
                    f"""INSERT INTO crewai_memory ({_COLUMNS}, created_us)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(id) DO UPDATE SET content=excluded.content, scope=excluded.scope,
                            categories=excluded.categories, metadata=excluded.metadata, importance=excluded.importance,
                            created_at=excluded.created_at, created_us=excluded.created_us,
                            last_accessed=excluded.last_accessed, source=excluded.source,
                            private=excluded.private, embedding=excluded.embedding""",
                    (
                        record.id,
                        record.content,
                        normalize_scope_path(record.scope),
                        json.dumps(record.categories),
                        encode_metadata(record.metadata),
                        record.importance,
                        record.created_at.isoformat(),
                        record.last_accessed.isoformat(),
                        record.source,
                        int(record.private),
                        vector,
                        _timestamp(record.created_at),
                    ),
                )

    def update(self, record):
        self.save([record])

    def touch_records(self, record_ids):
        now = datetime.now(UTC).replace(tzinfo=None).isoformat()
        with self._lock, self._db.transaction():
            self._execute(
                "UPDATE crewai_memory SET last_accessed=? WHERE id IN (SELECT value FROM json_each(?))",
                (now, json.dumps(record_ids)),
            )

    def search(
        self, query_embedding, scope_prefix=None, categories=None, metadata_filter=None, limit=10, min_score=0.0
    ):
        if limit < 0:
            raise ValueError("limit must be nonnegative")
        if not limit:
            return []
        query = _vector(query_embedding)
        if metadata_filter:
            metadata_filter = json.loads(encode_metadata(metadata_filter))
        where, params = _filters(scope_prefix, categories)
        sql = f"""SELECT {_COLUMNS}, vector_distance(embedding, ?, 'l2') AS distance
                  FROM crewai_memory WHERE embedding IS NOT NULL AND {where} ORDER BY distance, id"""
        if not metadata_filter:
            sql += " LIMIT ?"
            params.append(limit)
        with self._lock, self._snapshot():
            dimension = self._dimension()
            if dimension is not None and dimension != len(query):
                raise EmbeddingDimensionMismatchError(dimension, len(query))
            rows = self._execute(sql, [query, *params])
            matches = []
            for row in rows:
                # LanceDB returns squared L2 distance for its default vector search.
                score = 1 / (1 + row[-1] ** 2)
                # Squaring a rounded L2 distance can move a boundary score by a few bits.
                if score < min_score and not math.isclose(score, min_score, rel_tol=1e-15):
                    break
                if metadata_filter and not _matches(json.loads(row[4]), metadata_filter):
                    continue
                matches.append((_record(row), score))
                if len(matches) == limit:
                    break
            return matches

    def delete(self, scope_prefix=None, categories=None, record_ids=None, older_than=None, metadata_filter=None):
        where, params = _filters(scope_prefix, categories)
        if record_ids is not None:
            where += " AND id IN (SELECT value FROM json_each(?))"
            params.append(json.dumps(record_ids))
        if older_than is not None:
            where += " AND created_us < ?"
            params.append(_timestamp(older_than))
        with self._lock, self._db.transaction():
            if metadata_filter:
                metadata_filter = json.loads(encode_metadata(metadata_filter))
                rows = self._execute(f"SELECT id, metadata FROM crewai_memory WHERE {where}", params)
                ids = [key for key, data in rows if _matches(json.loads(data), metadata_filter)]
                where = "id IN (SELECT value FROM json_each(?))"
                params = [json.dumps(ids)]
            return self._execute(f"DELETE FROM crewai_memory WHERE {where}", params).rowcount

    def reset(self, scope_prefix=None):
        # A scoped reset clears a subtree, including the parent, but preserves siblings.
        prefix = normalize_scope_path(scope_prefix or "").rstrip("/")
        if not prefix:
            self.delete()
            return
        with self._lock, self._db.transaction():
            self._execute("DELETE FROM crewai_memory WHERE scope=? OR instr(scope, ?) = 1", (prefix, prefix + "/"))

    def get_record(self, record_id):
        with self._lock:
            row = self._execute(f"SELECT {_COLUMNS} FROM crewai_memory WHERE id=?", (record_id,)).fetchone()
            return _record(row) if row else None

    def list_records(self, scope_prefix=None, limit=200, offset=0):
        if limit < 0 or offset < 0:
            raise ValueError("limit and offset must be nonnegative")
        where, params = _filters(scope_prefix)
        sql = f"SELECT {_COLUMNS} FROM crewai_memory WHERE {where} ORDER BY created_us DESC, id LIMIT ? OFFSET ?"
        with self._lock:
            return [_record(row) for row in self._execute(sql, [*params, limit, offset])]

    def count(self, scope_prefix=None):
        where, params = _filters(scope_prefix)
        with self._lock:
            return self._execute(f"SELECT count(*) FROM crewai_memory WHERE {where}", params).fetchone()[0]

    def list_categories(self, scope_prefix=None):
        where, params = _filters(scope_prefix)
        with self._lock:
            rows = self._execute(f"SELECT categories FROM crewai_memory WHERE {where}", params)
            return dict(Counter(category for (data,) in rows for category in json.loads(data)))

    def list_scopes(self, parent="/"):
        parent = normalize_scope_path(parent)
        prefix = parent.rstrip("/") + "/"
        with self._lock:
            rows = self._execute("SELECT DISTINCT scope FROM crewai_memory WHERE instr(scope, ?) = 1", (prefix,))
            return _children(parent, (path for (path,) in rows))

    def get_scope_info(self, scope):
        scope = normalize_scope_path(scope)
        where, params = _filters(scope)
        with self._lock:
            rows = self._execute(
                f"SELECT scope, categories, created_at FROM crewai_memory WHERE {where} ORDER BY created_us, id", params
            ).fetchall()
        return ScopeInfo(
            path=scope,
            record_count=len(rows),
            categories=sorted({category for _, data, _ in rows for category in json.loads(data)}),
            oldest_record=datetime.fromisoformat(rows[0][2]) if rows else None,
            newest_record=datetime.fromisoformat(rows[-1][2]) if rows else None,
            child_scopes=_children(scope, (path for path, _, _ in rows)),
        )

    async def asave(self, records):
        await asyncio.to_thread(self.save, records)

    async def asearch(
        self, query_embedding, scope_prefix=None, categories=None, metadata_filter=None, limit=10, min_score=0.0
    ):
        return await asyncio.to_thread(
            self.search, query_embedding, scope_prefix, categories, metadata_filter, limit, min_score
        )

    async def adelete(self, scope_prefix=None, categories=None, record_ids=None, older_than=None, metadata_filter=None):
        return await asyncio.to_thread(self.delete, scope_prefix, categories, record_ids, older_than, metadata_filter)
