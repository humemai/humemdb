"""Namespaced JSON memories with plain-word or exact cosine search."""

import asyncio
import json
import math
import operator
import re
import time
from array import array
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation, localcontext

from langgraph.store.base import (
    BaseStore,
    GetOp,
    IndexConfig,
    InvalidNamespaceError,
    Item,
    ListNamespacesOp,
    PutOp,
    SearchItem,
    SearchOp,
    TTLConfig,
    ensure_embeddings,
    get_text_at_path,
    validate_op_namespace,
)

from humemdb import fts_text

from humemdb._database import Database

_SCHEMA = """
CREATE TABLE IF NOT EXISTS langgraph_store (
    id INTEGER PRIMARY KEY,
    namespace TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
    created_at REAL NOT NULL, updated_at REAL NOT NULL, ttl REAL, expires_at REAL,
    UNIQUE (namespace, key)
);
CREATE INDEX IF NOT EXISTS langgraph_expiry ON langgraph_store(expires_at) WHERE expires_at IS NOT NULL;
CREATE VIRTUAL TABLE IF NOT EXISTS langgraph_fts USING fts5(body);
CREATE TABLE IF NOT EXISTS langgraph_vectors (
    id INTEGER PRIMARY KEY, item_id INTEGER NOT NULL REFERENCES langgraph_store(id) ON DELETE CASCADE,
    embedding BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS langgraph_items ON langgraph_vectors(item_id);
"""

_COMPARISONS = {
    "$eq": operator.eq,
    "$ne": operator.ne,
    "$gt": operator.gt,
    "$gte": operator.ge,
    "$lt": operator.lt,
    "$lte": operator.le,
}


def _condition(value, *, literal=False):
    """Match tuples as JSON arrays without coercing comparison operands."""
    if isinstance(value, dict):
        normalized = {}
        for key, operand in value.items():
            is_operator = not literal and key.startswith("$")
            if is_operator and key not in _COMPARISONS:
                raise ValueError(f"Unknown filter operator {key}")
            normalized[key] = _condition(operand, literal=literal or is_operator)
        return normalized
    if isinstance(value, (tuple, list)):
        return [_condition(part, literal=literal) for part in value]
    return value


def _terms(value):
    """Yield decoded strings and exact JSON numbers, including integers wider than SQLite's."""
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            stack.extend(reversed(item.values()))
        elif isinstance(item, list):
            stack.extend(reversed(item))
        elif isinstance(item, str):
            yield item
        elif item is not None:
            yield json.dumps(item)


def _number(value):
    if isinstance(value, (int, Decimal)):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, str) and re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", value):
        return Decimal(value)
    return None


def _compare(key, actual, expected):
    if key not in ("$eq", "$ne") and (isinstance(actual, str) or isinstance(expected, str)):
        # Failed conversions produce NaN locally. Keep dates and names such as "Nan" as text.
        with localcontext() as context:
            context.traps[InvalidOperation] = False
            left, right = _number(actual), _number(expected)
            if left is not None and right is not None and not left.is_nan() and not right.is_nan():
                return _COMPARISONS[key](left, right)
    try:
        return _COMPARISONS[key](actual, expected)
    except TypeError:
        return False


def _matches(value, condition):
    if isinstance(condition, (list, tuple)):
        return (
            isinstance(value, list)
            and len(value) == len(condition)
            and all(_matches(actual, expected) for actual, expected in zip(value, condition))
        )
    if not isinstance(condition, dict):
        return value == condition
    if not condition:
        return isinstance(value, dict)
    for key, expected in condition.items():
        if key.startswith("$"):
            if not _compare(key, value, expected):
                return False
        elif not isinstance(value, dict) or not _matches(value.get(key), expected):
            return False
    return True


def _namespace_matches(ns, condition):
    path = condition.path
    start = 0 if condition.match_type == "prefix" else len(ns) - len(path)
    return len(ns) >= len(path) and all(part == "*" or part == ns[start + i] for i, part in enumerate(path))


def _item(row, *, search=False):
    _, ns, key, value, created, updated, score = row
    fields = dict(
        namespace=tuple(ns.split(".")),
        key=key,
        value=json.loads(value),
        created_at=datetime.fromtimestamp(created, UTC),
        updated_at=datetime.fromtimestamp(updated, UTC),
    )
    return SearchItem(**fields, score=score) if search else Item(**fields)


class HumemDBStore(Database, BaseStore):
    """Use FTS5 for query text by default. Supply an IndexConfig for semantic search."""

    supports_ttl = True

    def __init__(self, database, *, index: IndexConfig | None = None, ttl: TTLConfig | None = None):
        self.ttl_config = ttl
        self.index_config = index
        self.embeddings = ensure_embeddings(index["embed"]) if index else None
        if index and index["dims"] <= 0:
            raise ValueError("dims must be positive")
        self._open(database, _SCHEMA)

    def _texts(self, op):
        validate_op_namespace(op)
        if isinstance(op, (SearchOp, ListNamespacesOp)) and (op.limit < 0 or op.offset < 0):
            raise ValueError("limit and offset must be nonnegative")
        if isinstance(op, PutOp) and op.value is not None:
            if not op.namespace or op.namespace[0] == "langgraph":
                raise InvalidNamespaceError("Expected a nonempty, non-reserved namespace")
            if op.ttl is not None and (not math.isfinite(op.ttl) or op.ttl < 0):
                raise ValueError("TTL must be finite and nonnegative")
        if not self.embeddings:
            return []
        if isinstance(op, PutOp) and op.value is not None and op.index is not False:
            fields = op.index if op.index is not None else self.index_config.get("fields") or ["$"]
            return [text for field in fields for text in get_text_at_path(op.value, field)]
        if isinstance(op, SearchOp) and op.query:
            return [op.query]
        return []

    def _vectors(self, texts, embeddings):
        vectors = []
        for _, embedding in zip(texts, embeddings, strict=True):
            vector = array("f", embedding)
            if len(vector) != self.index_config["dims"] or not all(map(math.isfinite, vector)):
                raise ValueError("Expected a finite embedding of the configured dimensions")
            vectors.append(vector)
        return vectors

    def batch(self, ops):
        # Finish external embedding calls before taking the writer.
        prepared = []
        for op in ops:
            texts = self._texts(op)
            embeddings = []
            if texts:
                if isinstance(op, SearchOp):
                    embeddings = [self.embeddings.embed_query(op.query)]
                else:
                    embeddings = self.embeddings.embed_documents(texts)
            prepared.append((op, self._vectors(texts, embeddings)))
        return self._run(prepared)

    async def abatch(self, ops):
        prepared = []
        for op in ops:
            texts = self._texts(op)
            embeddings = []
            if texts:
                if isinstance(op, SearchOp):
                    embeddings = [await self.embeddings.aembed_query(op.query)]
                else:
                    embeddings = await self.embeddings.aembed_documents(texts)
            prepared.append((op, self._vectors(texts, embeddings)))
        return await asyncio.to_thread(self._run, prepared)

    def _run(self, prepared):
        with self._lock:
            if self._file and not any(isinstance(op, PutOp) for op, _ in prepared):
                with self._snapshot():
                    # Expiry and refresh require a writer. Check in the same snapshot as the reads.
                    if not self._execute(
                        "SELECT 1 FROM langgraph_store WHERE expires_at IS NOT NULL LIMIT 1"
                    ).fetchone():
                        return self._apply(prepared, None)
            with self._db.transaction():
                return self._apply(prepared, time.time())

    def _apply(self, prepared, now):
        if now is not None:
            expired = self._execute("DELETE FROM langgraph_store WHERE expires_at <= ? RETURNING id", (now,)).fetchall()
            if expired:
                self._delete_indexes(expired)
        results = []
        for op, vectors in prepared:
            if isinstance(op, PutOp):
                self._put(op, vectors, now)
                results.append(None)
            elif isinstance(op, ListNamespacesOp):
                names = self._execute("SELECT DISTINCT namespace FROM langgraph_store")
                matches = {
                    ns[: op.max_depth]
                    for (name,) in names
                    for ns in [tuple(name.split("."))]
                    if all(_namespace_matches(ns, c) for c in op.match_conditions or ())
                }
                results.append(sorted(matches)[op.offset : op.offset + op.limit])
            elif isinstance(op, (GetOp, SearchOp)):
                results.append(self._read(op, vectors, now))
            else:
                raise TypeError(f"Unknown store operation {type(op)}")
        return results

    def _delete_indexes(self, rows):
        # Another connection to the same file can disable foreign key cascades.
        self._db.executemany("DELETE FROM langgraph_vectors WHERE item_id=?", rows)
        self._db.executemany("DELETE FROM langgraph_fts WHERE rowid=?", rows)

    def _put(self, op, vectors, now):
        name = ".".join(op.namespace)
        if op.value is None:
            row = self._execute(
                "DELETE FROM langgraph_store WHERE namespace=? AND key=? RETURNING id", (name, op.key)
            ).fetchone()
            if row:
                self._delete_indexes([row])
            return
        value = json.dumps(dict(op.value), ensure_ascii=False, allow_nan=False)
        expires = None if op.ttl is None else now + op.ttl * 60
        (item_id,) = self._execute(
            """INSERT INTO langgraph_store (namespace, key, value, created_at, updated_at, ttl, expires_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(namespace, key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at,
                   ttl=excluded.ttl, expires_at=excluded.expires_at RETURNING id""",
            (name, op.key, value, now, now, op.ttl, expires),
        ).fetchone()
        if op.index is False:
            self._db.execute("DELETE FROM langgraph_fts WHERE rowid=?", (item_id,))
        else:
            body = " ".join(_terms(json.loads(value)))
            self._db.execute("INSERT OR REPLACE INTO langgraph_fts(rowid, body) VALUES (?, ?)", (item_id, body))
        self._db.execute("DELETE FROM langgraph_vectors WHERE item_id=?", (item_id,))
        if vectors:
            self._db.executemany(
                "INSERT INTO langgraph_vectors(item_id, embedding) VALUES (?, ?)", [(item_id, v) for v in vectors]
            )

    def _read(self, op, vectors, now):
        search = isinstance(op, SearchOp)
        params = []
        score, join, where = "NULL", "", "1"
        if not search:
            where = "s.namespace=? AND s.key=?"
            params.extend((".".join(op.namespace), op.key))
        else:
            if vectors:
                score = """(SELECT max(1 - vector_distance(embedding, ?, 'cosine'))
                            FROM langgraph_vectors WHERE item_id=s.id)"""
                params.append(vectors[0])
            elif op.query:
                score = "-langgraph_fts.rank"
                join = "JOIN langgraph_fts ON langgraph_fts.rowid=s.id"
                where = "langgraph_fts MATCH ?"
                params.append(fts_text(op.query))
            if op.namespace_prefix:
                # The range includes exactly the children, even with '%' or '_' in a label.
                prefix = ".".join(op.namespace_prefix)
                where += " AND (s.namespace=? OR (s.namespace>=? AND s.namespace<?))"
                params.extend((prefix, prefix + ".", prefix + "/"))
        sql = f"""SELECT s.id, s.namespace, s.key, s.value, s.created_at, s.updated_at, {score} AS score
                  FROM langgraph_store s {join} WHERE {where} ORDER BY score DESC, s.updated_at DESC, s.id"""
        if search and not op.filter:
            sql += " LIMIT ? OFFSET ?"
            params.extend((op.limit, op.offset))
        rows = self._execute(sql, params)
        results, refresh = [], []
        skip = op.offset if search and op.filter else 0
        if search and op.filter:
            # Top-level keys always name fields. Convert tuples to their stored JSON form.
            fields = {k: _condition(v) for k, v in op.filter.items()}
        for row in rows:
            if search and len(results) >= op.limit:
                break
            item = _item(row, search=search)
            if search and op.filter and not all(_matches(item.value.get(k), v) for k, v in fields.items()):
                continue
            if skip:
                skip -= 1
                continue
            results.append(item)
            if now is not None and op.refresh_ttl:
                refresh.append((now, row[0]))
        if refresh:
            self._db.executemany(
                "UPDATE langgraph_store SET expires_at=? + ttl*60 WHERE id=? AND ttl IS NOT NULL", refresh
            )
        if search:
            return results
        return results[0] if results else None
