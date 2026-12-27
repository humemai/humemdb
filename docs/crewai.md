# CrewAI

Use `HumemDBStorage` to keep a crew's memories in the same file as your application's tables. It runs in your process and uses the embeddings CrewAI supplies.

The adapter is on the development branch for 0.10.0. In a checkout, run `uv run --python 3.11 --extra crewai python` from `crates/humemdb-python`. For a release that includes the adapter, use `uv add "humemdb[crewai]"` with Python 3.11 through 3.13. The base package imports no CrewAI code.

## Recall an order

This example uses two fixed vectors and shallow recall. It needs no model or network connection. The first process could be an application importing orders. The second could be a crew reading them.

```python
from crewai.memory import Memory
from crewai.memory.types import MemoryRecord
from humemdb.crewai import HumemDBStorage


def embed(texts):
    return [[1.0, 0.0] if "tea" in text else [0.0, 1.0] for text in texts]


with HumemDBStorage("orders.db") as storage:
    storage.save([
        MemoryRecord(content="Ada drinks tea", scope="/people/ada", categories=["drink"], embedding=[1, 0]),
        MemoryRecord(content="Ada likes apples", scope="/people/ada", categories=["food"], embedding=[0, 1]),
    ])

memory = Memory(storage=HumemDBStorage("orders.db"), embedder=embed)
try:
    matches = memory.recall("tea", scope="/people", categories=["drink"], depth="shallow")
    print(matches[0].record.content)
finally:
    memory.close()
```

```text
Ada drinks tea
```

To use this storage in a crew, pass the `Memory` instance as the `memory` argument before closing it. `memory.close()` waits for pending saves and closes the storage.

## Query the same file

```python
from contextlib import closing

import humemdb

with closing(humemdb.connect("orders.db")) as db:
    print(db.execute("SELECT scope, content FROM crewai_memory WHERE categories = ?", ('["drink"]',)).fetchone())
    print(db.cypher("MATCH (m:crewai_memory) WHERE m.content = 'Ada drinks tea' RETURN m.scope AS path").single()["path"])
```

```text
('/people/ada', 'Ada drinks tea')
/people/ada
```

The `crewai_memory` table has one row per record. Use the adapter for writes.

| Columns | Contents |
| --- | --- |
| `id`, `content`, `scope` | CrewAI's record ID, text, and scope path. |
| `categories`, `metadata` | A JSON array of strings and a JSON object. |
| `created_at`, `last_accessed`, `created_us` | ISO timestamps and the creation time in Unix microseconds. A timestamp without an offset means UTC. |
| `importance`, `source`, `private` | The importance score, optional source, and privacy flag. CrewAI applies privacy rules on recall. Direct table reads include private rows. |
| `embedding` | A little-endian float32 vector in a BLOB, or NULL for a record without an embedding. |

## Storage behavior

- `save` writes a batch in one transaction. Saving an existing ID replaces its record. `list_records` returns the newest records first. `reset("/team")` clears `/team` and its descendants, leaving `/teamwork` intact. `reset()` and `reset("/")` clear the table.
- CrewAI normalizes paths on writes and lookups. For example, `team//x/` becomes `/team/x`. In search, listing, counting, and deletion, scope filters match literal prefixes, so `/team` also matches `/teamwork`.
- Categories match any supplied label. Metadata filters compare all supplied keys and values. Use string keys throughout. Tuples become JSON arrays in both records and filters. The filters apply before the result limit.
- Search ranks records with embeddings by exact Euclidean distance. As in LanceDB, the score is `1 / (1 + distance²)`. CrewAI can combine that score with recency and importance. Use one model and dimension per file.
- `asave`, `asearch`, and `adelete` run on worker threads. Each storage instance serializes calls on its connection. Use a file to share records across instances.
- The [integration test](https://github.com/humemai/humemdb/blob/main/crates/humemdb-python/tests/test_crewai.py) runs the same crew with local test doubles against LanceDB and HumemDB and compares the recalled records.
