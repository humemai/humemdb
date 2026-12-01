# Quickstart in Python

[Build HumemDB](install.md) first. The blocks on this page run in order, as one program.

## Open a database and create tables

You open a file with `humemdb.connect(path)`, or a database in memory with `":memory:"`. SQL is SQLite's dialect. The tables are ordinary tables.

```python
import humemdb

conn = humemdb.connect("memory.db")
conn.executescript(
    """
    CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        PRIMARY KEY (src, dst)  -- a key of exactly two references: a relationship
    );
    """
)
conn.executemany("INSERT INTO person(name) VALUES (?)", [("Ada",), ("Grace",)])
```

SQL follows [PEP 249](https://peps.python.org/pep-0249/) in SQLite's autocommit: outside a transaction block, each statement commits on its own. Parameters are `?` placeholders.

## Write in a transaction and read with Cypher

A block commits when it ends and rolls back when it raises. Cypher reads the same tables as a graph, and inside the block it sees the block's own writes.

```python
with conn.transaction():
    conn.execute("INSERT INTO knows VALUES (?, ?)", (1, 2))
    pair = conn.cypher(
        "MATCH (a:person)-[:knows]->(b:person) RETURN a.name AS a, b.name AS b"
    ).single()
    print(pair["a"], "knows", pair["b"])
```

```text
Ada knows Grace
```

The table names became the label `person` and the relationship type `knows`. [Tables as a graph](mapping.md) says how.

## Results and parameters

`cypher()` returns a result of records, with the accessors of the Neo4j driver. Pass parameters as keyword arguments or as a dict.

```python
result = conn.cypher("MATCH (p:person) RETURN p.name AS name ORDER BY name")
for record in result:
    print(record["name"], record.data())

one = conn.cypher("MATCH (p:person) WHERE p.id = $id RETURN p", id=2).single()
print(one["p"])
```

```text
Ada {'name': 'Ada'}
Grace {'name': 'Grace'}
{'_labels': ['person'], 'id': 2, 'name': 'Grace'}
```

A node comes back as a dict of its properties with `_labels`.

## SQL again

The same connection answers SQL.

```python
print(conn.execute("SELECT count(*) FROM knows").fetchone())
conn.close()
```

```text
(1,)
```

A cursor and a Cypher result are also Arrow streams (the Arrow PyCapsule interface), so libraries such as pyarrow and Polars can read them. Neither is a dependency of HumemDB.
