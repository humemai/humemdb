# LangChain

Use `HumemDBVectorStore` to keep LangChain documents, metadata, and embeddings beside the tables of your application. It runs in your process and opens a file or `:memory:`. Use one store per file and the same embedding model when you reopen it.

On the development branch for 0.10.0, run `uv run --extra langchain python` from `crates/humemdb-python`. For a release that includes the adapter, use `uv add "humemdb[langchain]"`. Only the adapter imports LangChain.

## Search one user's documents

This example embeds a drink as two numbers so you can run it offline. In an application, pass your LangChain `Embeddings` model.

```python
from langchain_core.embeddings import Embeddings

from humemdb.langchain import HumemDBVectorStore


class Drinks(Embeddings):
    def embed_documents(self, texts):
        return [self.embed_query(text) for text in texts]

    def embed_query(self, text):
        return [1.0, 0.0] if "tea" in text else [0.0, 1.0]


with HumemDBVectorStore("memory.db", embedding=Drinks()) as store:
    store.add_texts(
        ["green tea", "coffee", "black tea"],
        metadatas=[{"user": "ada"}, {"user": "ada"}, {"user": "ben"}],
        ids=["1", "2", "3"],
    )
    retriever = store.as_retriever(search_kwargs={"k": 1, "filter": {"user": "ada"}})
    print(retriever.invoke("tea")[0].page_content)
    print(store.hybrid_search("coffee", filter={"user": "ada"})[0].id)
```

```text
green tea
2
```

- `add_documents` and `add_texts` generate IDs when omitted. Reusing an ID replaces the document, metadata, and vector together. `get_by_ids` skips missing IDs. `delete(ids=["1"])` deletes one document. `delete()` clears the collection.
- `similarity_search_with_score` returns cosine distance, so smaller is closer. `similarity_search_with_relevance_scores` returns one minus half the distance. The first insert sets the dimension of the [vector index](cypher.md#exact-or-approximate). Larger searches can be approximate.
- A filter matches all the named top-level keys before the limit applies. Values must be JSON scalars. A missing key differs from a key holding null. Booleans, integers, and floating-point values are distinct. Integer filters must fit in a signed 64-bit integer.
- `hybrid_search` combines the nearest `k` documents with the first `k` plain-word FTS5 matches. Each ranking contributes `1 / (60 + rank)` starting at rank one. The highest totals win, with the vector ranking first on ties.
- Async callers can await `aadd_documents`, `asimilarity_search`, `ahybrid_search`, `aget_by_ids`, and `adelete`.

## Read the same data directly

`langchain_documents` has an integer primary key `id`, a unique LangChain ID `document_id`, text `content`, JSON text `metadata`, and a float32 blob `embedding`. The table feeds the full-text index `langchain_fts` and the cosine index `langchain_vectors`.

```python
from contextlib import closing

import humemdb

with closing(humemdb.connect("memory.db")) as db:
    print(db.execute("SELECT content FROM langchain_documents WHERE document_id = ?", ("1",)).fetchone()[0])
    row = db.cypher("MATCH (d:langchain_documents {document_id: '2'}) RETURN d.content AS drink").single()
    print(row["drink"])
```

```text
green tea
coffee
```

## Mem0

Mem0's `langchain` provider can take this store as its `client`. With `mem0ai` 2.2.1 and `langchain-community` 0.4.2, insert, search by vector with a filter, get, update, delete, and reset work. Pass both the vector and the payload to update. The provider deletes before inserting, so an update is two transactions. Its `list()` method expects a private Chroma collection and returns no list for this store. Use SQL to list the documents.
