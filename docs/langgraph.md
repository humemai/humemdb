# LangGraph

A checkpointer saves a graph's state for one thread. A store saves memories that other threads can use. Give both the same file name to keep them with your application's tables. The database runs in your process.

The adapters are on the development branch for 0.10.0. In a checkout, run `uv run --extra langgraph python` from `crates/humemdb-python` to try the example. For a release that includes the adapters, use `uv add "humemdb[langgraph]"`. The base package imports no LangGraph code.

## Remember a preference

The first thread saves a preference. A second thread reads it after the program reopens the file. The graph needs no model or network connection.

```python
from contextlib import closing
from typing import TypedDict

import humemdb
from humemdb.langgraph import HumemDBSaver, HumemDBStore
from langgraph.graph import START, StateGraph
from langgraph.runtime import Runtime


class State(TypedDict, total=False):
    user: str
    drink: str
    reply: str


def preference(state: State, runtime: Runtime):
    ns = ("people", state["user"])
    if "drink" in state:
        runtime.store.put(ns, "order", {"drink": state["drink"]})
    order = runtime.store.get(ns, "order")
    return {"reply": order.value["drink"] if order else "no preference"}


builder = StateGraph(State)
builder.add_node(preference)
builder.add_edge(START, "preference")
first = {"configurable": {"thread_id": "morning"}}
second = {"configurable": {"thread_id": "afternoon"}}

with HumemDBSaver("agent.db") as saver, HumemDBStore("agent.db") as store:
    graph = builder.compile(checkpointer=saver, store=store)
    graph.invoke({"user": "ada", "drink": "green tea"}, first)

with HumemDBSaver("agent.db") as saver, HumemDBStore("agent.db") as store:
    graph = builder.compile(checkpointer=saver, store=store)
    print(graph.get_state(first).values["reply"])
    print(graph.invoke({"user": "ada"}, second)["reply"])
    print(store.search(("people",), query="tea")[0].key)
```

```text
green tea
green tea
order
```

The same rows are available through SQL and Cypher.

```python
with closing(humemdb.connect("agent.db")) as db:
    print(db.execute("SELECT namespace, json_extract(value, '$.drink') FROM langgraph_store").fetchone())
    print(db.cypher("MATCH (m:langgraph_store) RETURN m.key AS name").single()["name"])
```

```text
('people.ada', 'green tea')
order
```

Use the same adapters for `await graph.ainvoke(...)`. Each adapter serializes transactions on its own connection. Async calls run database work on a worker thread. Close the adapters after all graph calls finish. Each `:memory:` connection has a separate database.

Finish application writes before calling an adapter that needs the writer. This includes store reads when memories have an expiry time, and reads when the database has temporary tables or attachments. If a [call limit](call-limits.md) cuts an internal result, the adapter raises `OperationalError` to avoid returning incomplete state.

## Search and expiry

Without an embedding model, `query` searches the values in the JSON for [plain words](data-models.md#text-search) with FTS5. For semantic search, pass an embedding function and its dimensions. This example uses two fixed directions to make the ranking easy to check.

```python
def embed(texts):
    return [[1.0, 0.0] if "tea" in text else [0.0, 1.0] for text in texts]


index = {"dims": 2, "embed": embed, "fields": ["drink"]}
with HumemDBStore("menu.db", index=index) as menu:
    menu.put(("menu",), "water", {"drink": "water", "price": 1})
    menu.put(("menu",), "chai", {"drink": "tea with milk", "price": 3}, ttl=60)
    hits = menu.search(("menu",), query="tea", filter={"price": {"$lte": 3}}, limit=1)
    print(hits[0].key, hits[0].score)
```

```text
chai 1.0
```

- A namespace prefix matches whole labels. Filters can match nested fields and use `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, and `$lte`. Filtering precedes pagination.
- Range filters compare numeric strings as numbers. Equality uses the stored JSON type. Top-level keys are field names, including `$ref`. Use `$eq` to compare a whole object containing a key that starts with `$`.
- Values must be JSON objects with valid UTF-8 text. An unpaired surrogate raises `UnicodeEncodeError` and rolls back the batch. Deletion and expiry remove text and vector entries even if the application has disabled foreign keys.
- Vector search scans the matching vectors and takes the highest cosine similarity per memory. Unembedded items follow scored items. Use `index=False` on a put to skip both embedding and full-text indexing. Keep the same model and dimensions when reopening a file. To change the model, write the memories again.
- TTL is in minutes. A read refreshes the lifetime of returned items unless you pass `refresh_ttl=False`. Set defaults with `ttl={"default_ttl": 60, "refresh_on_read": False}` on the store. Each batch removes expired memories and their index rows before reading. There is no background sweep.

## Tables in the file

Read these tables directly and use the adapters for writes. Treat a checkpoint file as trusted input to the LangGraph serializer.

| Table | Contents |
| --- | --- |
| `langgraph_checkpoints` | One snapshot per `thread_id`, `checkpoint_ns`, and `checkpoint_id`, with `parent_id`, JSON `metadata`, and the serializer's `encoding` and `checkpoint` bytes. |
| `langgraph_writes` | Pending writes for that same triple, ordered by `task_path`, `task_id`, and `idx`. Each has a channel, encoding, and value. |
| `langgraph_store` | A dot-separated `namespace`, a `key`, and a JSON `value`. Creation, update, and expiry times are Unix seconds. |
| `langgraph_fts` | FTS5 text with `rowid` equal to the store row's `id`. |
| `langgraph_vectors` | One float32 `embedding` per indexed value. `item_id` refers to the store row's `id`. |

The [integration test](https://github.com/humemai/humemdb/blob/main/crates/humemdb-python/tests/test_langgraph.py) runs the same graph with these adapters and LangGraph's SQLite saver and store, each in its own file. Both ask a question, resume after reopening, return the same state history, and recall the answer in another thread. Never open one file with HumemDB and Python's `sqlite3` in the same process.
