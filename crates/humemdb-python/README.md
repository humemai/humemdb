# humemdb (Python)

The Python binding of HumemDB, built in Rust with PyO3 and maturin as one abi3 wheel per platform for CPython 3.11 and later. Pre-alpha: nothing is published yet, and the API will change ([#19](https://github.com/humemai/humemdb/issues/19)).

```python
import humemdb

conn = humemdb.connect("memory.db")
conn.execute("CREATE TABLE IF NOT EXISTS person(id INTEGER PRIMARY KEY, name TEXT)")
with conn.transaction():
    conn.execute("INSERT INTO person(name) VALUES (?)", ("Ada",))
for record in conn.cypher("MATCH (p:person) RETURN p.name AS name"):
    print(record["name"])
```

See the top-level README for the API and `examples/quickstart.py` for a runnable example.
