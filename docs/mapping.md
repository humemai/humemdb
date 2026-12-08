# Tables as a graph

Cypher in HumemDB reads your own tables. There are no special vertex or edge tables. A mapping says which tables are nodes and which are relationships, and HumemDB infers one from the keys of your tables.

## The inferred mapping

| In the database | In the graph |
|---|---|
| a table with a primary key or a unique constraint | a node label with the table's name, and one node per row. Every column is a property. |
| a foreign key of such a table | a relationship from the row to the row it references. Its type is the column name without a trailing `_id`, or the referenced table's name for a key of several columns. |
| a table whose key is exactly the columns of its two foreign keys | a relationship with the table's name as its type. The other columns are its properties. |
| a table with no primary key and no unique constraint | not mapped |

For a table that becomes a relationship, the foreign key that holds the first column of the key is the start. If another table references such a table, it stays a node. Names are used as you wrote them, so a table `person` gives the label `person`, not `Person`.

```python
import humemdb

conn = humemdb.connect(":memory:")
conn.executescript(
    """
    CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE person(
        id INTEGER PRIMARY KEY,
        name TEXT,
        city_id INTEGER REFERENCES city(id)  -- a relationship of type city
    );
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        since INTEGER,
        PRIMARY KEY (src, dst)  -- a relationship of type knows, from src to dst
    );
    CREATE TABLE log(line TEXT);  -- no key: not mapped
    INSERT INTO city VALUES (1, 'Amsterdam');
    INSERT INTO person VALUES (1, 'Ada', 1), (2, 'Grace', NULL);
    INSERT INTO knows VALUES (1, 2, 2020);
    """
)

rows = conn.cypher(
    """
    MATCH (c:city)<-[:city]-(a:person)-[k:knows]->(b:person)
    RETURN a.name AS a, c.name AS city, k.since AS since, b.name AS b
    """
)
print(rows.data())
```

```text
[{'a': 'Ada', 'city': 'Amsterdam', 'since': 2020, 'b': 'Grace'}]
```

## A name that the mapping does not have

As in Neo4j, a label, relationship type, or property that does not exist matches nothing. It is not an error. The result lists such names in `notices`.

```python
missing = conn.cypher("MATCH (p:Person) RETURN p.name AS name")
print(missing.data())
for notice in missing.notices:
    print(notice)
```

```text
[]
the label Person is not in the mapping: labels are case-sensitive, did you mean person?
the property name of p is not in the mapping
```

Labels, relationship types, and property names are case-sensitive. When the mapping has a label that differs from the missing one only in case, the notice names it.

## Value types

The type of a property comes from the declared type of its column, by SQLite's affinity rules, not from the values stored in it.

| Declared type contains | Property type |
|---|---|
| `INT` | integer |
| `CHAR`, `CLOB`, or `TEXT` | string |
| `BLOB` | bytes |
| `BOOL` | boolean |
| `REAL`, `FLOA`, or `DOUB` | float |
| nothing is declared | taken as stored |
| anything else, such as `NUMERIC` or `DATE` | float |

The rules apply from the top. Dates and datetimes are never inferred. To compare them, [declare their types](dates.md).

### A column of numbers that holds text

SQLite lets a column declared `INTEGER` or `REAL` hold text (`'abc'` stays text), where Neo4j would hold that value as a string. HumemDB gives the answer that Neo4j gives for such a value:

| Statement over the column | Result |
|---|---|
| `<`, `<=`, `>`, `>=` against a number | null for the text, so `WHERE` leaves the row out |
| `ORDER BY`, `min()`, and `max()` | the text sorts before every number (Cypher's order between types) |
| `sum()` and `avg()` | `TypeError` that names the fix: correct the value |
| `=` and `+` | as SQLite does, which is Neo4j's answer |

```python
conn.executescript(
    """
    CREATE TABLE reading(id INTEGER PRIMARY KEY, level INTEGER);
    INSERT INTO reading VALUES (1, 5), (2, 'abc'), (3, 2);
    """
)
print(conn.cypher("MATCH (r:reading) WHERE r.level > 3 RETURN r.id AS id").data())
print(conn.cypher("MATCH (r:reading) RETURN r.id AS id ORDER BY r.level").data())
try:
    conn.cypher("MATCH (r:reading) RETURN sum(r.level) AS total")
except humemdb.Error as error:
    print(type(error).__name__)
```

```text
[{'id': 1}]
[{'id': 2}, {'id': 3}, {'id': 1}]
DataError
```

The price is the index: an ordering comparison on a column of numbers is wrapped in a test of the stored type, and `ORDER BY` has a sort key that tells text from numbers first, so SQLite no longer uses an index of that column for them (it sorts, or scans). Equality, `IN`, and `+` are not changed. This is not timed yet.

A column that cannot hold text needs none of this, and gets none of it: a column declared `INTEGER`, `INT`, or `REAL` in a `STRICT` table, and the `INTEGER PRIMARY KEY` that is the rowid. HumemDB reads that from the table when it opens the database, and compiles `WHERE`, `ORDER BY`, `min()`, `max()`, `sum()`, and `avg()` over it as plain SQL. A number that `WITH` carries from such columns is also plain.

### A list column

A column declared `list` or `json` holds a list of numbers, strings, or booleans as JSON text, and a Cypher property of it is the list itself. Write or pass the list (`embedding: [0.0, 0.6, 0.8, 0.0]`, or a parameter whose value is that list, in JSON too), not the text of one: the text is a string in Cypher, and a write of it is refused with this fix.

## Collations

Cypher compares strings exactly, as Neo4j does, whatever collation a column declares. A column declared `COLLATE NOCASE`, `RTRIM`, or one of your own is compared with `COLLATE BINARY` in `WHERE`, `IN`, `ORDER BY`, `DISTINCT`, grouping, and `min()` and `max()`. SQL on the same file still follows the column's collation.

| What | How it behaves |
|---|---|
| A relationship over a foreign key | joins by the collation of the referenced column, as the foreign key does, so a row that references `'work'` is related to the `NOCASE` key `'Work'`, and reads that key as `'Work'` |
| An equality or `IN` on a `NOCASE` or `RTRIM` column | still uses an index of the column |
| `<`, `>`, and `ORDER BY` on such a column | do not use an index under that collation; an index on `column COLLATE BINARY` serves them |
| `CREATE INDEX` and `CREATE CONSTRAINT` in Cypher on such a column | index `column COLLATE BINARY`, so `'Alice'` and `'alice'` are two values of a unique property |
| A column of a view, in a declared mapping | is compared exactly, also as the key of a relationship |

## A declared mapping

In Python, you can pass `mapping=` to `connect()` to declare the graph instead of inferring it: node tables under `nodes`, relationships under `relationships`. Each property is a column of the same name, with one of the types `integer`, `float`, `string`, `boolean`, `bytes`, `any`, `json`, `date`, `datetime`, or `localdatetime`.

```python
declared = humemdb.connect(
    ":memory:",
    mapping={
        "nodes": [
            {
                "table": "event",
                "labels": ["Event"],
                "key": ["id"],
                "properties": {"id": "integer", "name": "string"},
            }
        ]
    },
)
declared.execute("CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT)")
declared.execute("INSERT INTO event(name) VALUES ('launch')")
print(declared.cypher("MATCH (e:Event) RETURN e.name AS name").data())
```

```text
[{'name': 'launch'}]
```

### Declared relationships

A relationship comes from one of two sources. Neither needs a foreign key in the database.

| Source | Keys | The relationship |
|---|---|---|
| a table of relationships | `type`, `table`, `key`, `from`, `to`, and optionally `properties` | one for each row of `table`, from the node that `from` finds to the node that `to` finds |
| a foreign key of a node table | `type`, `table`, `to`, and optionally `properties` | from the node of a row of `table` to the node that `to` finds |

`from` and `to` each name a node table in `table` and, in `columns`, the columns of the relationship's `table` that hold the reference. They point to the node's key, or to the node columns listed in `referenced`. `key` lists the columns that tell the rows of a relationship table apart. HumemDB does not check that they are unique, and rows that share a key can give wrong results.

```python
graph = humemdb.connect(
    ":memory:",
    mapping={
        "nodes": [
            {"table": "person", "labels": ["Person"], "key": ["id"], "properties": {"name": "string"}},
            {"table": "town", "labels": ["City"], "key": ["id"], "properties": {"name": "string"}},
        ],
        "relationships": [
            {
                "type": "KNOWS",
                "table": "knows",
                "key": ["src", "dst"],
                "from": {"table": "person", "columns": ["src"]},
                "to": {"table": "person", "columns": ["dst"]},
                "properties": {"since": "integer"},
            },
            {"type": "LIVES_IN", "table": "person", "to": {"table": "town", "columns": ["town_id"]}},
        ],
    },
)
graph.executescript(
    """
    CREATE TABLE town(id TEXT PRIMARY KEY, name TEXT);
    CREATE TABLE person(id TEXT PRIMARY KEY, name TEXT, town_id TEXT);
    CREATE TABLE knows(src TEXT, dst TEXT, since INTEGER);
    INSERT INTO town VALUES ('t1', 'Delft');
    INSERT INTO person VALUES ('p1', 'Ada', NULL), ('p2', 'Grace', 't1');
    INSERT INTO knows VALUES ('p1', 'p2', 2020);
    """
)
found = graph.cypher(
    """
    MATCH (a:Person)-[k:KNOWS]->(b:Person)-[:LIVES_IN]->(c:City)
    RETURN a.name AS a, k.since AS since, b.name AS b, c.name AS city
    """
)
print(found.data())
```

```text
[{'a': 'Ada', 'since': 2020, 'b': 'Grace', 'city': 'Delft'}]
```

A declared relationship is written as an inferred one is ([Cypher support](cypher.md#creating-relationships)): a row of its table, or the column of its foreign key. A table of relationships needs a unique key, which HumemDB does not check for a declared one (see above), so that a new row can be told from another; a write without it is refused and names the `CREATE UNIQUE INDEX` to run. The counters of the result say what changed.

```python
graph.execute('CREATE UNIQUE INDEX knows_key ON knows(src, dst)')
written = graph.cypher(
    "MATCH (a:Person {name: 'Grace'}), (b:Person {name: 'Ada'}) "
    "CREATE (a)-[:KNOWS {since: 2021}]->(b)"
)
print(written.counters.relationships_created)
print(graph.execute("SELECT * FROM knows ORDER BY src").fetchall())
```

```text
1
[('p1', 'p2', 2020), ('p2', 'p1', 2021)]
```

Keep two things in mind:

- The declared mapping replaces the inferred one. A connection with a declared mapping has only the nodes and relationships you list.
- The mapping is not stored in the file. Pass it again each time you open the database.

`connect()` checks that the declaration is complete and that each end names a node table of it. It does not look at the database, so the tables may be created afterwards. A table or column that is still missing makes the statement that reads it fail.

The Rust API takes a mapping in `Options::with_mapping`; its types are in the `humemdb-cypher` crate.
