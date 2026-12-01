# Cypher support

HumemDB compiles Cypher to SQL and runs it on SQLite, over the tables of the [mapping](mapping.md). Today that is **reads, search, and schema commands**. It follows openCypher and Neo4j's meaning: where SQLite would answer differently, a statement either follows Cypher or is refused.

The list of every feature, with its id, is the [support matrix](https://github.com/humemai/humemdb/blob/main/docs/research/cypher-support-matrix.csv). The matrix also lists what is planned, so check a feature here first. How the answers are compared with Neo4j's is described in the [conformance tests](https://github.com/humemai/humemdb/blob/main/crates/humemdb-conformance/README.md).

## What works

| Area | What |
|---|---|
| Patterns | `MATCH` and `OPTIONAL MATCH`, directed and undirected relationships, chains, several patterns in one `MATCH`, type alternation `[:A\|B]`, labels `(n:A:B)`, variable length with an upper bound `*m..n` |
| Filters | `WHERE` with comparisons, `AND`, `OR`, `XOR`, `NOT`, `IS NULL`, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`, and pattern predicates |
| Results | `RETURN`, `DISTINCT`, `ORDER BY`, `SKIP`, `LIMIT`, whole nodes and relationships, list and map literals, indexing, map projection |
| Pipelines | `WITH`, `UNWIND`, `CASE`, parameters `$name` |
| Aggregation | `count`, `sum`, `avg`, `min`, `max`, `collect` |
| Functions | `coalesce`, `toInteger`, `toFloat`, `toString`, `size`, `head`, `abs`, `floor`, `round`, `substring`, `toUpper`, `toLower`, `trim`, `replace`, `split`, `id`, `elementId`, `labels`, `type`, `keys`, `properties`, `startNode`, `endNode` |

Some functions take only some forms of their arguments. A form that is not supported is refused with the form to use.

```python
import humemdb

conn = humemdb.connect(":memory:")
conn.executescript(
    """
    CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        PRIMARY KEY (src, dst)
    );
    INSERT INTO person VALUES (1, 'Ada'), (2, 'Grace'), (3, 'Alan');
    INSERT INTO knows VALUES (1, 2), (2, 3);
    """
)

result = conn.cypher(
    """
    MATCH (a:person {name: $name})-[:knows*1..2]->(b:person)
    RETURN b.name AS name ORDER BY name
    """,
    name="Ada",
)
print(result.data())

result = conn.cypher(
    """
    MATCH (p:person)
    OPTIONAL MATCH (p)-[:knows]->(friend:person)
    WITH p, count(friend) AS friends
    RETURN p.name AS name, friends ORDER BY name
    """
)
print(result.data())
```

```text
```

## What is refused

A feature that is not supported fails before anything runs, with `NotSupportedError` in Python and `Error::Refused` in Rust. The message holds the id of the feature in the support matrix and, where there is one, the fix.

```python
try:
    conn.cypher("MATCH (a:person)-[:knows*]->(b:person) RETURN b.name")
except humemdb.NotSupportedError as error:
    print(error)
```

```text
```

Each of these statements is refused, with the id shown:

```python
for query in [
    "CREATE (p:person {name: 'Barbara'})",
    "MERGE (p:person {id: 9})",
    "MATCH (p:person) SET p.name = 'x'",
    "MATCH (p:person) REMOVE p.name",
    "MATCH (p:person) DELETE p",
    "MATCH (p:person) DETACH DELETE p",
    "MATCH p = (a:person)-[:knows]->(b:person) RETURN p",
    "RETURN [x IN [1, 2] | x * 2] AS doubled",
    "RETURN any(x IN [1, 2] WHERE x = 1) AS found",
    "RETURN reduce(s = 0, x IN [1, 2] | s + x) AS total",
    "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->() } RETURN p.name",
    "MATCH (p:person) WHERE p.name =~ 'A.*' RETURN p.name",
    "MATCH (p:person) RETURN p.name AS n UNION MATCH (p:person) RETURN p.name AS n",
    "RETURN date('2026-01-01') AS day",
    "CALL db.labels()",
    "SHOW INDEXES",
]:
    try:
        conn.cypher(query)
    except humemdb.NotSupportedError as error:
        print(str(error).partition(")")[0].partition("(")[2], "|", query)
    else:
        raise AssertionError(f"not refused: {query}")
```

```text
```

Not supported today:

- **Writes**: `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and `DETACH DELETE` of nodes and relationships. Write with SQL, in the [same transaction](transactions.md) if you like.
- Variable length without an upper bound, `shortestPath`, `allShortestPaths`, and named paths
- List and pattern comprehensions, `all`, `any`, `none`, `single`, and `reduce`
- `EXISTS { }` subqueries and regular expressions with `=~`
- `UNION` and `UNION ALL`
- Temporal functions such as `date()`
- Point values
- `CALL` of any procedure other than the two search procedures below
- `SHOW INDEXES` and `SHOW CONSTRAINTS`

A statement that is wrong, and not only unsupported, raises `ProgrammingError`, for example a syntax error or a missing parameter.

```python
try:
    conn.cypher("MATCH (p:person) WHERE p.id = $id RETURN p.name")
except humemdb.ProgrammingError as error:
    print(error)
```

```text
```

## Indexes and constraints

`CREATE INDEX ... IF NOT EXISTS` and a uniqueness constraint on a property of a mapped label compile to SQLite indexes. `DROP INDEX` and `DROP CONSTRAINT` drop what HumemDB created. An index that you created in SQL is yours: drop it in SQL.

```python
conn.cypher("CREATE INDEX person_name IF NOT EXISTS FOR (p:person) ON (p.name)")
conn.execute("CREATE INDEX mine ON person(name)")
try:
    conn.cypher("DROP INDEX mine")
except humemdb.NotSupportedError as error:
    print(error)
conn.cypher("DROP INDEX person_name")
```

```text
```

## Keyword and vector search

A full-text index is an FTS5 table, and a vector index is a `vec1` table. Both cover one node table with a single integer key, and triggers keep them in step with the table. The vectors are JSON text in a column. You search with the procedures named as in Neo4j.

```python
conn.executescript(
    """
    CREATE TABLE doc(id INTEGER PRIMARY KEY, title TEXT, embedding TEXT);
    INSERT INTO doc VALUES
        (1, 'red apple', '[1.0, 0.0, 0.0]'),
        (2, 'green pear', '[0.0, 1.0, 0.0]');
    """
)
conn.cypher("CREATE FULLTEXT INDEX doc_title IF NOT EXISTS FOR (d:doc) ON EACH [d.title]")
conn.cypher(
    """
    CREATE VECTOR INDEX doc_embedding IF NOT EXISTS FOR (d:doc) ON d.embedding
    OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}
    """
)

words = conn.cypher(
    "CALL db.index.fulltext.queryNodes('doc_title', 'apple') "
    "YIELD node, score RETURN node.title AS title"
)
print(words.data())

near = conn.cypher(
    "CALL db.index.vector.queryNodes('doc_embedding', 2, $vector) "
    "YIELD node, score RETURN node.title AS title",
    vector=[0.1, 0.9, 0.0],
)
print(near.data())
```

```text
```

How search differs from Neo4j:

- The full-text query uses FTS5's query syntax, not Lucene's, and `field:value` is not understood.
- The full-text score is FTS5's `bm25()` with the sign flipped, so higher is still better, but the values differ from Neo4j's.
- Vector scores use Neo4j's formulas for `cosine` and `euclidean`.
- The index name is a literal in the statement, and the relationship forms of the procedures are not supported.
- Once a table has a vector index, only a connection with `vec1` can write to it, since the triggers write the `vec1` table. HumemDB has it built in.
