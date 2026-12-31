# Tables as a graph

Cypher in HumemDB reads your own tables. There are no special vertex or edge tables. A mapping says which tables are nodes and which are relationships. Declare the graph in graph terms and HumemDB makes the tables, or bring tables of your own and HumemDB infers a mapping from their keys.

## Declaring a graph in graph terms

A graph user never writes SQL. Say what the labels, properties, keys, and relationship types are, in the statements of LadybugDB, and HumemDB makes the SQLite tables, their foreign keys, the indexes of a traversal, and the mapping, in one transaction: the caller's, or its own when there is none.

```python
import humemdb

db = humemdb.connect(":memory:")
db.executescript(
    """
    CREATE NODE TABLE person(id INT64, name STRING, born DATE, PRIMARY KEY (id));
    CREATE NODE TABLE city(id INT64, name STRING, PRIMARY KEY (id));
    CREATE REL TABLE lives_in(FROM person TO city, since INT64);
    """
)
db.cypher("CREATE (:person {id: 1, name: 'Ada'}), (:city {id: 1, name: 'Delft'})")
db.cypher(
    "MATCH (p:person {id: 1}), (c:city {id: 1}) CREATE (p)-[:lives_in {since: 2020}]->(c)"
)
rows = db.cypher(
    """
    MATCH (p:person)-[l:lives_in]->(c:city)
    RETURN p.name AS person, c.name AS city, l.since AS since
    """
)
print(rows.data())
```

```text
[{'person': 'Ada', 'city': 'Delft', 'since': 2020}]
```

"Table" is LadybugDB's word for a label or a relationship type: one statement states its properties and types, its key, and for a relationship its two ends. `conn.cypher` and `conn.execute` take the statements, and so does `executescript`, where a script is one transaction.

| Statement | What HumemDB makes |
|---|---|
| `CREATE NODE TABLE person(id INT64, name STRING, PRIMARY KEY (id))` | the table `person`, a node label of the same name, and every column a property. The key may also be written on its column (`id INT64 PRIMARY KEY`, or `id SERIAL PRIMARY KEY` for a number HumemDB counts), or on several columns. A node table needs a key, as in LadybugDB. |
| `CREATE REL TABLE lives_in(FROM person TO city, since INT64)` | the table `lives_in` with the columns `src` and `dst` (`src_<column>` for a composite key), foreign keys to the keys of the two node tables (tables that `CREATE NODE TABLE` declared, or that constraints made: a label of any other table is refused, naming the fix), an edge identity of its own (`humemdb_id`, so parallel edges are allowed as in Cypher), and an index on each end, recorded in `humemdb_objects` with the kind `TRAVERSAL` as [indexes for traversals](#indexes-for-traversals) says. A relationship type has one `FROM ... TO` pair: declare one type for each pair. |
| `ALTER TABLE person ADD age INT64 DEFAULT 40`, `DROP age`, `RENAME age TO years` | the same change of the column and of the mapping. The key and the two ends of a relationship cannot be dropped or renamed, and a type is not changed in place: add a new property, copy the values with `SET`, drop the old one. |
| `DROP TABLE person` | the table, its indexes, and its place in the mapping. A node table that a relationship type ends at is refused, naming the types to drop first. |

All of it is recorded in `humemdb_objects` (kind `GRAPH TABLE`), so a file carries the graph, and `conn.property_graph()` reads it back as `CREATE PROPERTY GRAPH`. Nothing declares a name for you: a write that uses a name that no table declares is [refused](cypher.md#names-nobody-declared). A table of your own that inference maps is not touched.

| Type | SQLite column | Property |
|---|---|---|
| `INT64` (also `INT32`, `INT16`, `INT8`, `INT`), `SERIAL` | `INTEGER` | integer |
| `DOUBLE`, `FLOAT` | `REAL` | float |
| `STRING` | `TEXT` | string |
| `BOOL` | `BOOLEAN` | boolean |
| `BLOB` | `BLOB` | bytes |
| `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | `TEXT` in the [standard form](dates.md) | date, local datetime, datetime |

The other types of LadybugDB (`UUID`, `INTERVAL`, lists, structs, maps, `DECIMAL`, the unsigned integers) are refused, and so is a multiplicity such as `MANY_ONE`, which nothing would enforce. Each refusal names the type to write instead (`STRING` for a UUID, a `STRING` of JSON for a list).

### Constraints of Neo4j

Agents write Neo4j constraints before they write a table, so HumemDB reads them as part of the same schema. A constraint on a label that no table carries creates the node table, or adds the column to the one it made:

| Constraint on an undeclared label | What it makes |
|---|---|
| `REQUIRE n.id IS NODE KEY`, or `REQUIRE (n.a, n.b) IS NODE KEY` | the `PRIMARY KEY` of the table, its columns `NOT NULL` |
| `REQUIRE n.email IS UNIQUE` | a unique index that allows a missing value, as Neo4j does, and a key that HumemDB makes (`humemdb_id`), since a unique property that may be missing cannot identify a node |
| `REQUIRE n.name IS NOT NULL` | the column, `NOT NULL` |
| `REQUIRE n.age IS :: INTEGER` | the column with that type (`INTEGER`, `FLOAT`, `STRING`, `BOOLEAN`, `DATE`, `LOCAL DATETIME`, `ZONED DATETIME`) |

On a label that a table carries already, a key is a unique index whose columns are `NOT NULL` too (a node key holds no NULL; `IS UNIQUE` allows it), a type is checked against the declared one, and a property the table lacks is refused with the `ALTER TABLE` that adds it (a table made by constraints alone takes the column). A type that differs is refused and changes nothing. A later `IS NODE KEY`, or a `CREATE NODE TABLE` for the label, names the key of a table that constraints made: the table is made again without the key HumemDB made, and only when it holds no rows, no relationship table ends at it, and no index or trigger of yours is on it (SQLite would drop it). Otherwise the statement is refused and changes nothing, and the refusal names the way out: declare the table you want under another name, copy the rows with `INSERT ... SELECT`, and drop the old one. `IS NOT NULL` on a column that exists follows the same rule, since SQLite cannot add `NOT NULL` to a column in place.

A constraint cannot name the two ends of a relationship, so a constraint on a relationship type that no table declares is refused with the statement that does:

```python
constrained = humemdb.connect(":memory:")
constrained.cypher("CREATE CONSTRAINT FOR (u:User) REQUIRE u.email IS UNIQUE")
constrained.cypher("CREATE CONSTRAINT FOR (u:User) REQUIRE u.age IS :: INTEGER")
constrained.cypher("CREATE (:User {email: 'ada@example.org', age: 36})")
try:
    constrained.cypher("CREATE CONSTRAINT FOR ()-[r:FOLLOWS]-() REQUIRE r.since IS :: INTEGER")
except Exception as error:
    print(error)
```

```text
not supported yet (schema.graph.table): Refused: `CREATE CONSTRAINT FOR ()-[r:FOLLOWS]-() REQUIRE r.since IS :: INTEGER`. The relationship type FOLLOWS has no declaration, and a constraint cannot name the node tables at its two ends. Declare it with them: `CREATE REL TABLE FOLLOWS(FROM <source label> TO <target label>, since INT64);` I cannot tell from this statement alone: the two node labels and the relationship's other properties. Node labels now: User. Then run the constraint again if you still want it.
```

A write that uses a relationship type that no table declares, between two labels that do, is refused in the same way: the message holds `CREATE REL TABLE <type>(FROM <label> TO <label>)` to run.

Comparing a `DATE` or datetime property needs one step that [dates](dates.md#the-first-comparison-is-refused) names, as for any date column.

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
# pin the mapping and make the traversal indexes, once (see "Indexes for traversals")
conn.executescript(conn.property_graph())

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

## Indexes for traversals

SQLite indexes neither a foreign-key column nor the second column of a composite key. In the tables above, `person WHERE city_id = ?` and `knows WHERE dst = ?` scan their table, while `knows WHERE src = ?` uses the index of the primary key. A traversal that is fast one way and a scan the other is what a graph engine does not do, so HumemDB makes the missing indexes itself, from the mapping alone, and never while a statement reads.

| Plan of | Before | After `CREATE PROPERTY GRAPH` |
|---|---|---|
| a city's people: `person WHERE city_id = ?` | `SCAN person` | `SEARCH person USING INDEX humemdb_traversal_person_city_id (city_id=?)` |
| outgoing `knows`: `knows WHERE src = ?` | `SEARCH knows USING INDEX sqlite_autoindex_knows_1 (src=?)` | the same, the index is used and not repeated |
| incoming `knows`: `SELECT src FROM knows WHERE dst = ?` | `SCAN knows` | `SEARCH knows USING COVERING INDEX humemdb_traversal_knows_dst_src (dst=?)` |

The getting-started path for a graph is two steps: create the tables, then run `CREATE PROPERTY GRAPH` once. The easiest statement is the one `conn.property_graph()` returns (it pins the mapping that inference made), as in the example above.

| What | Rule |
|---|---|
| Which columns | every column that joins a node to a relationship, in both directions. On an edge table each index holds both endpoints, one of them first (`(src, dst)` and `(dst, src)`), so a hop reads the far node from the index, and a pattern that closes a cycle, such as a triangle, finds its edge by one search. On a foreign-key column of a node table, and on an edge table with an end that is a primary or unique key of it, the index holds that end alone, since one end reaches one row. An index of the table that already leads with those columns in that order (the primary key, a unique constraint, an index of yours) is used and not made again; an index of yours on one endpoint alone is left as it is, and the index on both is still made. A traversal index never stands in the way of a uniqueness constraint on the same columns. |
| When | `CREATE PROPERTY GRAPH` makes them, in the transaction of the statement: in `executescript` and in a block they share the transaction of the caller, and when it rolls back neither the graph nor the indexes remain. |
| Where they are recorded | in `humemdb_objects`, with the kind `TRAVERSAL`, as HumemDB's own, under the names `humemdb_traversal_<table>_<columns>`. `DROP PROPERTY GRAPH` and `CREATE OR REPLACE` drop them, and an index of yours is never touched. `SHOW INDEXES` is not built yet; it will list the record. |
| Databases from 0.5 and earlier | keep their one-column indexes on edge tables and work as before; opening a file changes nothing. To get the indexes on both endpoints, run the statement `conn.property_graph()` returns, written as `CREATE OR REPLACE PROPERTY GRAPH` if the database already has a stored graph. |
| Inference alone | makes none. The first Cypher statement over an inferred mapping that has a column with no index at all gets one notice (once for that mapping) that names the columns and gives a `CREATE INDEX` statement in SQL for each missing index (ten at most; the rest follow once those are made). Run them as they are, also over a [server](server.md); they pin nothing. A stored graph gets no such notice. When a node key that a relationship references has no unique index, the same notice holds the `CREATE CONSTRAINT` that makes it unique. |
| Plain SQL tables | get no index. Property indexes (`WHERE p.name = $x`) depend on the workload and cost writes, so they stay yours: `CREATE INDEX` in Cypher or SQL. |

The cost is a write: the indexes are kept on every insert of an edge.

When Cypher refuses a `CREATE` of a relationship that the mapping lacks, the message gives the `CREATE REL TABLE` that declares it, with its indexes, so following it leaves nothing to index.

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

The notice for a relationship type that does not exist names the types that do, the first ten of them, or says that there are none.

Two names are easy to mix up, because [the mapping rule](#the-inferred-mapping) decides by the table: a table with a key of its own is a node, even when it only links two other tables. A relationship type that is the label of a node table matches nothing, and the notice says so and, when the table has two foreign keys of one column each, gives the `CREATE PROPERTY GRAPH` that makes the table a relationship, from the first of the two columns to the second. A label that is the type of a relationship matches nothing either, and the notice says that it is a type.

```python
other = humemdb.connect(":memory:")
other.executescript("""
CREATE TABLE item(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER REFERENCES item(id), dst INTEGER REFERENCES item(id));
""")
print(other.cypher("MATCH (a:item)-[:link]->(b:item) RETURN b.id AS id").notices[0])
```

```text
the relationship type link is not in the mapping: link is the label of the node table link, not a relationship type. A table with a key of its own is a node. To make it a relationship from src to dst, run CREATE PROPERTY GRAPH g VERTEX TABLES (item) EDGE TABLES (link SOURCE KEY (src) REFERENCES item (id) DESTINATION KEY (dst) REFERENCES item (id))
```

## Value types

The type of a property comes from the declared type of its column, by SQLite's affinity rules, not from the values stored in it.

| Declared type contains | Property type |
|---|---|
| `JSON`, as the whole name (from 0.7.0) | JSON: a list or a map |
| `INT` | integer |
| `CHAR`, `CLOB`, or `TEXT` | string |
| `BLOB` | bytes |
| `BOOL` | boolean |
| `REAL`, `FLOA`, or `DOUB` | float |
| nothing is declared | taken as stored |
| anything else, such as `NUMERIC` or `DATE` | float |

The rules apply from the top. Dates and datetimes are never inferred. To compare them, [declare their types](dates.md).

What a write in Cypher does with a column of each declared type (the `JSON` row holds from 0.7.0; up to 0.6.0 such a column is read as a float):

| Declared as | Read as | `['x','y']` | `true` | `'s'` |
|---|---|---|---|---|
| `JSON` | what the JSON text holds, such as a list or a map | stored | refused | refused |
| `JSONB`, `DATE`, `DATETIME`, `TIMESTAMP` | float | refused | refused | refused |
| `BOOLEAN` | boolean | refused | stored | refused |
| `TEXT`, `VARCHAR(20)` | string | refused | refused | stored |
| no type | no declared type | refused | refused | stored |

A refused write to a `JSONB` or date column says what the column is declared. `JSONB` is not read as JSON, because SQLite's `jsonb()` stores a blob: declare the column `JSON`.

### A column declared JSON

From 0.7.0. A column that `CREATE TABLE` declares `JSON` is a [list property](#a-list-column): lists go in, and `UNWIND`, `IN`, `size()`, and an index such as `tags[0]` work on it. Cypher writes lists only, and reads a map that SQL wrote as a map.

```python
tagged = humemdb.connect(":memory:")
tagged.execute("CREATE TABLE memory(id INTEGER PRIMARY KEY, tags JSON)")
tagged.cypher("CREATE (:memory {id: 1, tags: ['a', 'b']})")
print(tagged.cypher("MATCH (m:memory) WHERE 'a' IN m.tags RETURN m.tags AS tags, size(m.tags) AS n").data())
tagged.execute("INSERT INTO memory VALUES (2, '12'), (3, 'not json')")
print(tagged.cypher("MATCH (m:memory) RETURN m.tags AS tags ORDER BY m.id").data())
```

```text
[{'tags': ['a', 'b'], 'n': 2}]
[{'tags': ['a', 'b']}, {'tags': 12}, {'tags': 'not json'}]
```

SQL can put anything into such a column, and SQLite gives it NUMERIC affinity, so this is how a value reads:

| Stored by SQL | Read in Cypher as |
|---|---|
| `'["a"]'`, `'{"k": 1}'`, `'true'`, `'"s"'` | the list, the map, `true`, the string `s` |
| `'12'` or `'1.5'` (SQLite stores them as numbers) | the number |
| `NULL` | null |
| `'null'` | null in `RETURN`, but `IS NULL` and `count()` see the stored text |
| text that is not JSON | that text in `RETURN m.tags` and `RETURN m`. It fails with `malformed JSON` where the value is looked into (`size()`, `IN`, `UNWIND`, an index, or a key) or put into a list or a map (`collect()`, `properties()`, `[m.tags]`) |

A JSON value that is no list, such as a number, a string, or a map, is a list of that one value to `UNWIND`, `IN`, `any`, `all`, `none`, `single`, and comprehensions, and has no item at any index. `size()` of a string is its length in characters, and of any other such value 0. The value is the same however the query reaches it: the column, a map (`properties(m).tags`), an index, `head`, `last`, or `collect`. To find the rows that are not JSON: `SELECT * FROM memory WHERE tags IS NOT NULL AND NOT json_valid(tags)`.

A JSON property equals a list. A stored value that is no list and no map, such as a number or text that is not JSON, is unequal to every list and map (`=` is false, `<>` is true, and null stays null). A comparison with a string still compares the stored JSON text. `ORDER BY`, `<`, `>`, `min()`, and `max()` of the whole value are refused, since SQL would order lists by their JSON text: use `size(m.tags)` or `m.tags[0]`.

`sum()` and `avg()` add the numbers and raise `TypeError` for any other value. Arithmetic (`+`, `-`, `*`, `/`, and `%`) and a number in a `MERGE` pattern are refused. For a column of numbers, declare it `REAL` or `INTEGER`.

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

The same holds where the type of a value is known only when the query runs, such as what `min()` or `max()` picks from a list of numbers and strings, or a column with no declared type: text is not ordered against a number, so `UNWIND [1, 'x'] AS n WITH min(n) AS v RETURN v > 0` gives null. `ORDER BY`, `min()`, and `max()` still order all values.

### A list column

A column declared `list` or `json` holds a list of numbers, strings, or booleans as JSON text (a column under a vector index is not JSON: it is a BLOB of 32-bit or 16-bit floats, which Cypher writes from a list and reads as the list), and a Cypher property of it is the list itself. Write or pass the list (`embedding: [0.0, 0.6, 0.8, 0.0]`, or a parameter whose value is that list, in JSON too), not the text of one: the text is a string in Cypher, and a write of it is refused with this fix.

## Collations

Give each edge column the same declared type as the node key it references. For example, an untyped column can store `'01'` for integer key `1`. HumemDB keeps the node join to apply SQLite's conversion, which can make a long [bounded path](cypher.md#path-length-and-shortestpath) exceed SQLite's join limit.

When an integer edge column references a text key, `1` matches `'1'` but does not match `'01'`. A numeric, BLOB, or untyped reference to a text key can require an edge scan even with an index and all references stored as text. A walk can repeat that scan at each step, and `MERGE` can repeat it for each input row. `CREATE` also checks whether an existing edge would start pointing to the new node.

Cypher compares strings exactly, as Neo4j does, whatever collation a column declares. A column declared `COLLATE NOCASE`, `RTRIM`, or one of your own is compared with `COLLATE BINARY` in `WHERE`, `IN`, `ORDER BY`, `DISTINCT`, grouping, and `min()` and `max()`. SQL on the same file still follows the column's collation.

| What | How it behaves |
|---|---|
| A relationship over a foreign key | joins by the collation of the referenced column, as the foreign key does, so a row that references `'work'` is related to the `NOCASE` key `'Work'`, and reads that key as `'Work'` |
| An equality or `IN` on a `NOCASE` or `RTRIM` column | still uses an index of the column |
| `<`, `>`, and `ORDER BY` on such a column | do not use an index under that collation; an index on `column COLLATE BINARY` serves them |
| `CREATE INDEX` and `CREATE CONSTRAINT` in Cypher on such a column | index `column COLLATE BINARY`, so `'Alice'` and `'alice'` are two values of a unique property |
| A column of a view, in a `CREATE PROPERTY GRAPH` | is compared exactly, also as the key of a relationship |

## Overriding the mapping with `CREATE PROPERTY GRAPH`

When inference gets a table wrong, say so in the standard SQL/PGQ statement `CREATE PROPERTY GRAPH`. HumemDB parses it (SQLite does not know it), checks it against your tables, and stores it in the file, so every connection to the file sees it. The tables the statement names are mapped as it says. Every other table keeps its inferred mapping, and a name that the statement leaves out of a table (a label, a property list) is the table's name and all its columns.

```python
declared = humemdb.connect(":memory:")
declared.executescript(
    """
    CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT);
    INSERT INTO event(name) VALUES ('launch');
    CREATE PROPERTY GRAPH g VERTEX TABLES (event LABEL Event);
    """
)
print(declared.cypher("MATCH (e:Event) RETURN e.name AS name").data())
```

```text
[{'name': 'launch'}]
```

The standard is what [Oracle 23ai](https://docs.oracle.com/en/database/oracle/oracle-database/23/sqlrf/create-property-graph.html) and [Spanner Graph](https://cloud.google.com/spanner/docs/reference/standard-sql/graph-schema-statements) ship, so an agent that knows one of them can write it. The example below parses in DuckPGQ too, over the same tables, and gives the same answer there (`scripts/check-ddl-duckpgq.py` runs it on the pinned DuckDB and DuckPGQ, nightly and when this page or the parser changes, in the slow tier). HumemDB also reads a few forms that DuckPGQ does not; [the table below](#what-duckpgq-does-not-read) lists them.

### The grammar

    CREATE [OR REPLACE] PROPERTY GRAPH [IF NOT EXISTS] name
      VERTEX TABLES ( table [AS alias] [KEY (column, ...)] [LABEL label] [properties]
                      [DYNAMIC LABEL (column)] [DYNAMIC PROPERTIES (column)], ... )
      [EDGE TABLES ( table [AS alias] [KEY (column, ...)]
                     SOURCE [KEY (column, ...) REFERENCES] vertex [(column, ...)]
                     DESTINATION [KEY (column, ...) REFERENCES] vertex [(column, ...)]
                     [LABEL type] [properties], ... )]

    properties = PROPERTIES ARE ALL COLUMNS [EXCEPT (column, ...)]
               | PROPERTIES (column [AS name] | CAST(column AS type) AS name, ...)
               | NO PROPERTIES

    DROP PROPERTY GRAPH [IF EXISTS] name

| Part | Meaning |
|---|---|
| `VERTEX TABLES` entry | one node per row of the table. `LABEL` is the label (the table's name or alias when left out). Several `LABEL` clauses give the node several labels, and a label on several tables matches all of them. |
| `KEY` | the columns that identify a row. Left out, the table's primary key (or its first unique constraint) is used; a table with neither needs `KEY`, which also maps it. |
| `EDGE TABLES` entry | one relationship per row of the table. `LABEL` is the relationship type. The relationship goes from `SOURCE` to `DESTINATION`. |
| `SOURCE` and `DESTINATION` | `KEY (columns)` of the edge table `REFERENCES` a vertex table and its columns (its key when left out). Left out, the one foreign key of the edge table to that vertex table. A vertex table that appears here may also be a vertex table the statement does not list, if inference maps it. |
| an edge table that is also a vertex table | a foreign key of a node table, written with an alias: `person AS lives_in SOURCE KEY (id) REFERENCES person (id) DESTINATION KEY (town_id) REFERENCES town (id)`. |
| `PROPERTIES` | the columns that are properties, each under its own name or `AS name`. `CAST(column AS type) AS name` gives a column a property type that its SQL type cannot say: `DATE`, `TIMESTAMP` (a datetime without an offset), `TIMESTAMP WITH TIME ZONE` (a datetime in UTC), `JSON` (a list or a map), or `INTEGER`, `DOUBLE`, `VARCHAR`, `BOOLEAN`, `BLOB`. |
| `DYNAMIC LABEL (column)`, `DYNAMIC PROPERTIES (column)` | Spanner Graph's form for a schema that is not fixed, [see below](#a-label-and-properties-in-columns). Vertex tables only. |
| `CREATE OR REPLACE`, `DROP` | replace or remove the graph. A database has one graph, since a Cypher statement names none. Dropping it returns to inference. |

`NODE TABLES` and `RELATIONSHIP TABLES` are accepted for `VERTEX TABLES` and `EDGE TABLES`, as the standard has them. A `PROPERTIES` clause may come before or after its `LABEL`: the standard and Oracle write `LABEL x PROPERTIES (...)`, and DuckPGQ writes `PROPERTIES (...) LABEL x`.

`CREATE PROPERTY GRAPH` also makes the [traversal indexes](#indexes-for-traversals) of the mapping it stores.

The statement is checked when it runs. A table or column that does not exist, a vertex table without a key, an edge that ends at a table that is no vertex table, and a number of `KEY` columns that differs from the `REFERENCES` columns are each refused with the fix, and nothing is stored. The statement runs as one transaction with the statements around it in `executescript` and in a block.

### What each case needs

`person.town_id` declares no foreign key, so inference finds no relationship to `town`, and `knows` has a key of its own and no foreign key, so inference maps it as a node. This statement maps both as relationships:

```python
graph = humemdb.connect(":memory:")
graph.executescript(
    """
    CREATE TABLE person(id TEXT PRIMARY KEY, name TEXT, town_id TEXT);
    CREATE TABLE town(id TEXT PRIMARY KEY, name TEXT);
    CREATE TABLE knows(src TEXT, dst TEXT, since INTEGER, PRIMARY KEY (src, dst));
    INSERT INTO town VALUES ('t1', 'Delft');
    INSERT INTO person VALUES ('p1', 'Ada', NULL), ('p2', 'Grace', 't1');
    INSERT INTO knows VALUES ('p1', 'p2', 2020);

    CREATE PROPERTY GRAPH social
      VERTEX TABLES (
        person LABEL Person,
        town LABEL City
      )
      EDGE TABLES (
        knows
          SOURCE KEY (src) REFERENCES person (id)
          DESTINATION KEY (dst) REFERENCES person (id)
          PROPERTIES (since) LABEL KNOWS,
        person AS lives_in
          SOURCE KEY (id) REFERENCES person (id)
          DESTINATION KEY (town_id) REFERENCES town (id)
          NO PROPERTIES LABEL LIVES_IN
      );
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

A declared relationship is written as an inferred one is ([Cypher support](cypher.md#creating-relationships)): a row of its table, or the column of its foreign key. A table of relationships needs a unique key, so that a new row can be told from another. Its primary key is one. For a table without a primary key, `KEY (columns)` names the columns, HumemDB does not check that they are unique, and a write is refused until you run the `CREATE UNIQUE INDEX` that its message names.

```python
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

### A label and properties in columns

Tools such as graphiti and cognee store a graph in one table: a column that says what kind of node a row is, and a JSON column that holds the rest. `DYNAMIC LABEL (column)` and `DYNAMIC PROPERTIES (column)` map that table, with the syntax of [Spanner Graph](https://docs.cloud.google.com/spanner/docs/reference/standard-sql/graph-schema-statements) (the clauses come after the element's `LABEL` and `PROPERTIES`). The label column is text and the properties column is JSON text whose top-level keys are the properties.

    CREATE TABLE thing(id INTEGER PRIMARY KEY, kind TEXT NOT NULL, props TEXT, title TEXT);
    INSERT INTO thing VALUES (1, 'Person', '{"name": "Ada", "age": 36}', 'a'), (2, 'Place', '{"name": "Delft"}', 'b');

    CREATE PROPERTY GRAPH g VERTEX TABLES (
      thing LABEL Thing PROPERTIES (id, title) DYNAMIC LABEL (kind) DYNAMIC PROPERTIES (props));

| Cypher | What it reads |
|---|---|
| `MATCH (p:Person)` | the rows where `kind = 'Person'`. A label the mapping lists (`Thing`) matches every row of the table, and a label no row has matches none. |
| `p.title` | the column, as any listed property |
| `p.age`, `p.name` | `json_extract(props, '$."age"')`: a property that the mapping does not list. It is any value (a number stays a number), and null when the key is missing. A listed property wins over a key of the same name. |
| `labels(p)` | the mapping's labels and the value of `kind` |
| `RETURN p`, `properties(p)`, `keys(p)` | the listed properties only. Name an unlisted one to read it. |

Without `PROPERTIES`, the dynamic columns are not properties of their own (the other columns are). A label is compared exactly, as Cypher does, where Spanner compares labels without regard to case. An edge table with either clause is refused: an edge type is a fixed name, so give each type its own table. Spanner allows one node table with a dynamic label per graph; HumemDB does not limit it, and refuses only a label that is a fixed label of one table and a dynamic label of another in the same pattern.

A Cypher write puts a label and a property that the mapping does not list where a read looks for them. These statements run on the table above:

| Cypher | What it writes |
|---|---|
| `CREATE (:Person {id: 3, name: 'Grace', age: 36})` | a row with `kind = 'Person'`, `title` and `id` in their columns, and `props = '{"name":"Grace","age":36}'`. The pattern writes one label that the mapping does not list; the labels it does list (`:Thing:Person`) are the table's. A property whose value is null is not written. |
| `MATCH (p:Person {id: 3}) SET p.nickname = 'G'` | `props = json_set(coalesce(props, '{}'), '$."nickname"', 'G')` |
| `MATCH (p:Person {id: 3}) REMOVE p.nickname` (or `SET p.nickname = null`) | `props = json_remove(coalesce(props, '{}'), '$."nickname"')` |
| `MATCH (p:Person {id: 3}) SET p += {nickname: 'G', age: 37, title: 'T', name: null}` | the listed keys (`title`) into their columns and the others into `props`, one `json_set` after the other; a `null` removes the key, as in Neo4j. The map is written out in the statement. |
| `MERGE (p:Robot {id: 4}) ON CREATE SET p.nickname = 'R' ON MATCH SET p.seen = 1` | a new row gets `nickname` in `props` besides the pattern's values; the row is found by the pattern only, so an `ON CREATE SET` key never decides which row matches. |
| `MERGE (p:Person {id: 3})` | finds the row by its key and `kind = 'Person'`, as `MATCH` does, and creates it where there is none. A row with the key and another label is an error that says so, since the table cannot hold a second node with the key. |
| `MERGE (p:Person {name: 'Grace'})` | finds the rows by `kind = 'Person'` and `json_extract(props, '$."name"')`, and creates one where there is none. Without a unique key in the pattern, a run that finds more than one row stops with an error that says so, since the rows would be bound one each. |

A number stays a number, a string a string, a boolean a JSON `true` or `false`, and a list a JSON array (which a read returns as its JSON text, as it does for any key of this column). A map, bytes, and a date are refused with the fix. A row whose properties column is not a JSON object (text that is not JSON, or a JSON array) is an error that names the `UPDATE` that repairs it; a null column is the empty object. `SET`, `REMOVE`, and `DELETE` of a node matched by a dynamic label work on the listed properties and on the keys of the column. `SET n += {map}` and `MERGE ... ON CREATE SET` take unlisted keys too (see the table). What is not written: `SET n = {map}` with a key that is not listed, and `SET n += $map` where the parameter's map holds one (the error says to write the map out in the statement, or to use `SET n.name = value`).

### Reading the mapping back

`conn.property_graph()` returns the mapping now in force as one `CREATE PROPERTY GRAPH` statement: what inference made of the tables, with the stored graph on top. It is the statement to read before you write an override, and the one to run to pin what inference proposed. When no graph is stored, its name is `inferred`.

```python
print(graph.property_graph())
```

```text
CREATE PROPERTY GRAPH social
  VERTEX TABLES (
    person LABEL Person,
    town LABEL City
  )
  EDGE TABLES (
    knows SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id) PROPERTIES (since) LABEL KNOWS,
    person AS person_LIVES_IN SOURCE KEY (id) REFERENCES person (id) DESTINATION KEY (town_id) REFERENCES town (id) NO PROPERTIES LABEL LIVES_IN
  );
```

### What DuckPGQ does not read

| HumemDB reads | DuckPGQ |
|---|---|
| `KEY (columns)` on an element table | not in its grammar: it takes the primary key. A table without one cannot be mapped there. |
| `LABEL x PROPERTIES (...)`, the standard's and Oracle's order | `PROPERTIES (...) LABEL x` only. HumemDB reads both. |
| `CAST(column AS type) AS name` in `PROPERTIES` | not in its grammar |
| several `LABEL` clauses on one table | one `LABEL` |
| `REFERENCES vertex` with no columns, and `SOURCE vertex` with no `KEY` | `REFERENCES vertex (columns)` is required |
| `NODE TABLES` and `RELATIONSHIP TABLES` | `VERTEX TABLES` and `EDGE TABLES` only |
| `DYNAMIC LABEL (column)` and `DYNAMIC PROPERTIES (column)` | not in its grammar: it has no label or property that comes from a column's value. A table that uses them cannot be mapped there. |

`conn.property_graph()` writes `KEY` only where the table's own key is not the key, leaves `PROPERTIES` out when it would list every column, and writes `PROPERTIES (...)` before `LABEL`, so its text for tables with primary keys parses in DuckPGQ as it is.

### Dates, lists, and other types

The type of a property is the SQL type of its column, unless `CAST(column AS type) AS name` says another. Dates and datetimes are never inferred, so a date column is declared with `CAST`, and [Dates and datetimes](dates.md) says what the column then holds.

### Not supported yet

| Statement | Why |
|---|---|
| `DYNAMIC LABEL (column)` and `DYNAMIC PROPERTIES (column)` on an edge table | an edge type is a fixed name |
| `SET n = {map}` with an unlisted key, and `SET n += $map` where the parameter's map holds one, on a table with `DYNAMIC PROPERTIES` | the keys of a map that is not written out are not known when the statement is compiled; the error names `SET n += {key: $value}` and `SET n.key = $value` |
| several `LABEL` clauses with different `PROPERTIES` on one table | a row has one set of properties whatever its labels |
| several `LABEL` clauses on an edge table | an edge has one type |
| an expression other than `CAST(column AS type)` in `PROPERTIES`, a `WHERE` filter on an element, `ALTER PROPERTY GRAPH` | a view that computes the value, or `CREATE OR REPLACE`, does the same |
| more than one graph in a database | a Cypher statement names no graph |

Keep two things in mind:

- The stored graph is applied on top of the inferred mapping each time a statement compiles. A table or column that the graph names and that is later dropped makes a Cypher statement fail with the `DROP PROPERTY GRAPH` to run.
- The statement is kept in the table `humemdb_objects`, which HumemDB creates in your database, in a row of its own. A copy of the file carries the graph.
- Names that start with `humemdb_` are HumemDB's, as names that start with `sqlite_` are SQLite's. HumemDB makes tables by such names in your file (`humemdb_objects`, the key tables of its indexes) and in the temp schema of a connection (`temp.humemdb_held`, kept between Cypher writes), and the temp one hides a table of yours with the same name in a statement that does not name its schema. Give your own tables other names.

The Rust API takes the same statements through `Database::execute`, and reads the mapping back with `Database::property_graph`. `Options::with_mapping` takes a `Mapping` value built in code, which the test suites use; the types are in the `humemdb-cypher` crate.
