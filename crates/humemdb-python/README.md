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

# a cursor and a Cypher result are Arrow streams; pyarrow and polars are optional
import pyarrow
table = pyarrow.table(conn.execute("SELECT * FROM person"))
```

Once it is published it installs with `uv add humemdb`. CI builds the abi3 wheel for manylinux_2_28 (x86-64 and arm64), musllinux_1_2 (x86-64), macOS (arm64 and x86-64), and Windows (x86-64).

See the top-level README for the API and `examples/quickstart.py` for a runnable example.
