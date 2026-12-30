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

!!! note "The file is a SQLite file, with a checksum on each page"
    Other SQLite programs can read the file `memory.db`. A program that writes it makes HumemDB refuse it as damaged, since every page keeps a [checksum](transactions.md#page-checksums); [Writing a HumemDB file with another SQLite program](limits.md#writing-a-humemdb-file-with-another-sqlite-program) says why and gives the three statements that repair it.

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

From 0.7.0, `result.engine` (and `cursor.engine` for SQL) says whether `"sqlite"` or `"duckdb"` answered that run ([how the engine is picked](limits.md#how-humemdb-picks-the-engine)).

## Search, with a filter

A vector index covers a column that holds a vector as a BLOB of 32-bit floats (`vector_from_json` makes one from a JSON array; [16-bit ones](cypher.md#half-size-vectors-float16) take half the space), and `SEARCH` ranks the rows by their distance to a vector. The filter goes inside the search, so the hits are the nearest of the rows that pass it, here the notes of one owner.

```python
conn.executescript(
    """
    CREATE TABLE note(id INTEGER PRIMARY KEY, owner TEXT, text TEXT, embedding BLOB);
    INSERT INTO note VALUES
        (1, 'ada', 'tea', vector_from_json('[1.0, 0.0]')),
        (2, 'ada', 'trains', vector_from_json('[0.9, 0.1]')),
        (3, 'bob', 'tea', vector_from_json('[0.99, 0.01]')),
        (4, 'bob', 'jazz', vector_from_json('[0.0, 1.0]'));
    """
)
conn.cypher(
    """
    CREATE VECTOR INDEX note_embedding IF NOT EXISTS FOR (n:note) ON n.embedding
    OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}
    """
)
near = conn.cypher(
    "MATCH (n:note) "
    "SEARCH n IN (VECTOR INDEX note_embedding FOR $vector WHERE n.owner = $owner LIMIT 2) "
    "SCORE AS score RETURN n.text AS text ORDER BY score DESC",
    vector=[1.0, 0.0],
    owner="bob",
)
print(near.data())
```

```text
[{'text': 'tea'}, {'text': 'jazz'}]
```

A vector can also be passed as an array. Any object with the buffer protocol that is one-dimensional, C-contiguous and of 32-bit floats (format `f`) is copied once into the blob that a vector column holds, in SQL and in Cypher, as a parameter to write or to search with. A NumPy `float32` array is one, and so is `array.array("f")` from the standard library, used here. The buffer need not start on a 4-byte boundary. A NumPy scalar (`np.int64`, `np.float32`, `np.bool_`) is a number, as any other: only an object with dimensions is a vector. A `float64` array or a 2-D one is refused with the fix named, never converted: write `array.astype("float32")` or `np.ascontiguousarray(array)` first. Results read back as lists, or as `float32` NumPy arrays with `conn.cypher(..., vectors="numpy")` ([how](cypher.md#reading-a-vector-a-list-or-a-float32-array)).

```python
import array

conn.execute("INSERT INTO note VALUES (5, 'bob', 'tea again', ?)", (array.array("f", [0.98, 0.02]),))
near = conn.cypher(
    "MATCH (n:note) "
    "SEARCH n IN (VECTOR INDEX note_embedding FOR $vector WHERE n.owner = $owner LIMIT 1) "
    "SCORE AS score RETURN n.text AS text",
    vector=array.array("f", [1.0, 0.0]),
    owner="bob",
)
print(near.data())
```

```text
[{'text': 'tea'}]
```

A vector can also be written as Neo4j's constructor, `embedding: vector($v, 2, FLOAT32)`, with a list or a NumPy float32 array as `$v` ([how](cypher.md#writing-a-vector-vectorvalue-dimension-float32); since 0.3.0).

[Search](cypher.md#keyword-and-vector-search) has the keyword form, the limits of the filter, and the two plans that HumemDB picks between.

## SQL again

The same connection answers SQL.

```python
print(conn.execute("SELECT count(*) FROM knows").fetchone())
conn.close()
```

```text
(1,)
```

## Arrow results

With pyarrow installed, `conn.read_arrow(sql, parameters)` returns a complete `pyarrow.Table` for a read-only SQL query on a file or [over HTTP](server.md#read-sql-as-arrow), raising `DataError` if a limit cuts the result. In both modes `read_arrow` infers types from the returned values alone. Empty and all-null columns have Arrow type `null`.

Use `pyarrow.table(cursor)` or `polars.DataFrame(result)` to read an Arrow stream without creating a Python object for each value. Export consumes the remaining rows of a SQL cursor. You can export a Cypher result again. HumemDB reads the full result to determine column types.

- Cypher uses the planned type when the values fit. Dates become `date32`, datetimes become `timestamp[us, UTC]` with offsets or `timestamp[us]` without them, and vectors become fixed-size lists of `float32`. Maps, nodes, relationships, and vectors of mixed lengths become JSON text. An all-NULL vector column becomes `binary`, and an all-NULL datetime column becomes `null`.
- SQL and other Cypher columns use the stored values. Mixed integers and reals become `float64`. Other mixed SQL values become text, or binary if any value is a blob. For an all-NULL SQL column, the declared affinity determines the Arrow type.

To load a table or frame, use [`conn.import_arrow`](data-models.md#load-arrow-data-pyarrow-polars-pandas-parquet). The embedded importer takes an Arrow stream directly. [Sending one to a server](server.md#import-arrow-data) requires pyarrow on the client.

## From a shell

`humemdb` is also a command, and `python -m humemdb` the same, for a shell that has no Python session of its own, such as an agent's. It runs one statement on a file and prints each row as one JSON object on a line. `--cypher` says the statement is Cypher, `--advise` prints the [indexes that would serve it](data-models.md#which-index-is-missing) instead of running it, `--param` gives a parameter (`NAME=VALUE` for `$NAME` in Cypher, the values in order for the `?` marks of SQL, where `a=b` is the text `a=b`; a value is JSON when it parses and text otherwise, and `NaN`, which SQLite would keep as NULL, is refused: write `'"NaN"'` for the text), `-` reads the statement from standard input, and an error goes to standard error with exit status 1.

```python
import subprocess
import sys

run = subprocess.run(
    [sys.executable, "-m", "humemdb", "memory.db", "SELECT count(*) AS n FROM knows"],
    capture_output=True,
    text=True,
)
print(run.stdout, end="")
```

```text
{"n": 1}
```
