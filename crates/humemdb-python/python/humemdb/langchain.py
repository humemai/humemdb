"""LangChain documents and their vectors in one embedded HumemDB file."""

import asyncio
import json
import math
import operator
import sys
from array import array
from uuid import uuid4

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_core.vectorstores import VectorStore

from humemdb import fts_text
from humemdb._database import Database

_SCHEMA = """
CREATE TABLE IF NOT EXISTS langchain_documents (
    id INTEGER PRIMARY KEY,
    document_id TEXT NOT NULL UNIQUE,
    content TEXT NOT NULL,
    metadata TEXT NOT NULL CHECK(json_valid(metadata)),
    embedding BLOB NOT NULL
);
CREATE VIRTUAL TABLE IF NOT EXISTS langchain_fts USING fts5(content);
CREATE TRIGGER IF NOT EXISTS langchain_insert AFTER INSERT ON langchain_documents BEGIN
    INSERT INTO langchain_fts(rowid, content) VALUES (new.id, new.content);
END;
CREATE TRIGGER IF NOT EXISTS langchain_delete AFTER DELETE ON langchain_documents BEGIN
    DELETE FROM langchain_fts WHERE rowid = old.id;
END;
CREATE TRIGGER IF NOT EXISTS langchain_update AFTER UPDATE OF content, id ON langchain_documents BEGIN
    DELETE FROM langchain_fts WHERE rowid = old.id;
    INSERT INTO langchain_fts(rowid, content) VALUES (new.id, new.content);
END;
"""

_COLUMNS = "d.document_id, d.content, d.metadata"


def _vector(values):
    vector = array("f", values)
    if not vector or not all(map(math.isfinite, vector)):
        raise ValueError("Expected a nonempty vector of finite float32 values")
    if sys.byteorder != "little":
        vector.byteswap()
    return vector.tobytes()


def _where(filters):
    """Match literal top-level keys, including dots, without constructing JSON paths."""
    terms, params = [], []
    if filters is None:
        return "", params
    if not isinstance(filters, dict):
        raise ValueError("filter must be a mapping of metadata keys to JSON scalars")
    for key, value in filters.items():
        if not isinstance(key, str) or not isinstance(value, (str, int, float, type(None))):
            raise ValueError("Expected string keys and scalar metadata filters")
        if isinstance(value, int) and not -(2**63) <= value < 2**63:
            raise ValueError("Integer filters must fit in a signed 64-bit integer")
        # json_each distinguishes null from missing and booleans from integers.
        terms.append("""EXISTS (SELECT 1 FROM json_each(d.metadata) AS m
                         WHERE m.key = ? AND m.type = json_type(?) AND m.atom IS ?
                           AND (m.type != 'integer' OR typeof(m.atom) = 'integer'))""")
        params.extend((key, json.dumps(value, allow_nan=False), value))
    return " AND ".join(terms), params


def _metadata(value):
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


def _batches(texts, batch_size):
    size = max(1, len(texts)) if batch_size is None else operator.index(batch_size)
    if size < 1:
        raise ValueError("batch_size must be positive")
    for start in range(0, len(texts), size):
        yield texts[start : start + size]


def _document(row):
    return Document(id=row[0], page_content=row[1], metadata=json.loads(row[2]))


def _relevance(distance):
    return max(0.0, min(1.0, 1.0 - distance / 2))


class HumemDBVectorStore(Database, VectorStore):
    """One collection per file. Use the same embedding model when reopening it."""

    _framework = "LangChain"

    def __init__(self, database, *, embedding: Embeddings):
        self._embedding = embedding
        self._open(database, _SCHEMA)

    @property
    def embeddings(self):
        return self._embedding

    @classmethod
    def from_texts(cls, texts, embedding, metadatas=None, *, ids=None, database=":memory:"):
        store = cls(database, embedding=embedding)
        try:
            store.add_texts(texts, metadatas, ids=ids)
            return store
        except BaseException:
            store.close()
            raise

    @classmethod
    async def afrom_texts(cls, texts, embedding, metadatas=None, *, ids=None, database=":memory:"):
        store = await asyncio.to_thread(cls, database, embedding=embedding)
        try:
            await store.aadd_texts(texts, metadatas, ids=ids)
            return store
        except BaseException:
            await asyncio.to_thread(store.close)
            raise

    def add_texts(self, texts, metadatas=None, *, ids=None, batch_size=None):
        texts = list(texts)
        vectors = []
        for batch in _batches(texts, batch_size):
            embeddings = self.embeddings.embed_documents(batch)
            vectors.extend(vector for _, vector in zip(batch, embeddings, strict=True))
        return self._put(texts, vectors, metadatas, ids)

    async def aadd_texts(self, texts, metadatas=None, *, ids=None, batch_size=None):
        texts = list(texts)
        vectors = []
        for batch in _batches(texts, batch_size):
            embeddings = await self.embeddings.aembed_documents(batch)
            vectors.extend(vector for _, vector in zip(batch, embeddings, strict=True))
        return await asyncio.to_thread(self._put, texts, vectors, metadatas, ids)

    def add_embeddings(self, embeddings, metadatas=None, ids=None):
        """Accept Mem0's precomputed vectors and the original text in metadata['data']."""
        vectors = list(embeddings)
        if metadatas is not None:
            metadatas = list(metadatas)
        texts = [m.get("data", "") for m in metadatas] if metadatas is not None else [""] * len(vectors)
        return self._put(texts, vectors, metadatas, ids)

    def _put(self, texts, vectors, metadatas, ids):
        if ids is None:
            ids = [None] * len(texts)
        if metadatas is None:
            metadatas = [{}] * len(texts)
        rows = []
        for key, text, metadata, vector in zip(ids, texts, metadatas, vectors, strict=True):
            if key is None:
                key = str(uuid4())
            if not isinstance(key, str) or not isinstance(text, str) or not isinstance(metadata, dict):
                raise ValueError("Expected string IDs, text, and metadata dictionaries")
            rows.append((key, text, _metadata(metadata), _vector(vector)))
        if not rows:
            return []
        dims = len(rows[0][3]) // 4
        with self._lock, self._db.transaction():
            self._execute(
                "CREATE VECTOR INDEX IF NOT EXISTS langchain_vectors ON langchain_documents(embedding) "
                f"WITH (metric = 'cosine', dimensions = {dims})"
            )
            for row in rows:
                self._execute(
                    """INSERT INTO langchain_documents(document_id, content, metadata, embedding)
                       VALUES (?, ?, ?, ?) ON CONFLICT(document_id) DO UPDATE SET
                       content = excluded.content, metadata = excluded.metadata, embedding = excluded.embedding""",
                    row,
                )
        return [row[0] for row in rows]

    def get_by_ids(self, ids, /):
        keys = dict.fromkeys(ids)
        docs = []
        with self._lock, self._snapshot():
            for key in keys:
                row = self._execute(
                    f"SELECT {_COLUMNS} FROM langchain_documents d WHERE d.document_id = ?", (key,)
                ).fetchone()
                if row is not None:
                    docs.append(_document(row))
        return docs

    def delete(self, ids=None):
        if ids is not None:
            ids = list(ids)
        with self._lock, self._db.transaction():
            if ids is None:
                self._execute("DELETE FROM langchain_documents")
            else:
                for key in ids:
                    self._execute("DELETE FROM langchain_documents WHERE document_id = ?", (key,))
        return True

    def _nearest(self, embedding, k, where, params):
        if k < 0:
            raise ValueError("k must be nonnegative")
        rows = self._execute(
            f"""SELECT {_COLUMNS}, vector_distance(d.embedding, ?, 'cosine') AS distance
                FROM langchain_documents d {"WHERE " + where if where else ""}
                ORDER BY distance LIMIT ?""",
            (_vector(embedding), *params, operator.index(k)),
        )
        return [(_document(row), row[3]) for row in rows]

    def _select_relevance_score_fn(self):
        return _relevance

    def similarity_search_with_score_by_vector(self, embedding, k=4, *, filter=None):
        """Return documents and cosine distance (lower is better)."""
        with self._lock, self._snapshot():
            return self._nearest(embedding, k, *_where(filter))

    def similarity_search_by_vector_with_relevance_scores(self, embedding, k=4, *, filter=None):
        """Return documents and relevance in [0, 1] for a precomputed vector."""
        hits = self.similarity_search_with_score_by_vector(embedding, k, filter=filter)
        return [(doc, _relevance(distance)) for doc, distance in hits]

    def similarity_search_by_vector(self, embedding, k=4, *, filter=None):
        return [doc for doc, _ in self.similarity_search_with_score_by_vector(embedding, k, filter=filter)]

    def similarity_search_with_score(self, query, k=4, *, filter=None):
        return self.similarity_search_with_score_by_vector(self.embeddings.embed_query(query), k, filter=filter)

    def similarity_search(self, query, k=4, *, filter=None):
        return [doc for doc, _ in self.similarity_search_with_score(query, k, filter=filter)]

    async def asimilarity_search_with_score(self, query, k=4, *, filter=None):
        vector = await self.embeddings.aembed_query(query)
        return await asyncio.to_thread(self.similarity_search_with_score_by_vector, vector, k, filter=filter)

    async def asimilarity_search(self, query, k=4, *, filter=None):
        return [doc for doc, _ in await self.asimilarity_search_with_score(query, k, filter=filter)]

    def hybrid_search(self, query, k=4, *, filter=None):
        """Fuse the top k per ranking by reciprocal rank, preferring vector hits on ties."""
        return self._hybrid(query, self.embeddings.embed_query(query), k, filter)

    def _hybrid(self, query, vector, k, filters):
        where, params = _where(filters)
        with self._lock, self._snapshot():
            nearest = self._nearest(vector, k, where, params)
            rows = self._execute(
                f"""SELECT {_COLUMNS} FROM langchain_fts
                    JOIN langchain_documents d ON d.id = langchain_fts.rowid
                    WHERE langchain_fts MATCH ? {"AND " + where if where else ""}
                    ORDER BY rank LIMIT ?""",
                (fts_text(query), *params, operator.index(k)),
            )
            lexical = [_document(row) for row in rows]
        docs, scores = {}, {}
        for ranking in ([doc for doc, _ in nearest], lexical):
            for rank, doc in enumerate(ranking, start=1):
                docs[doc.id] = doc
                scores[doc.id] = scores.get(doc.id, 0) + 1 / (60 + rank)
        return [docs[key] for key in sorted(scores, key=scores.get, reverse=True)[:k]]

    async def ahybrid_search(self, query, k=4, *, filter=None):
        vector = await self.embeddings.aembed_query(query)
        return await asyncio.to_thread(self._hybrid, query, vector, k, filter)
