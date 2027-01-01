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
| `CREATE REL TABLE lives_in(FROM person TO city, since INT64)` | the table `lives_in` with the columns `src` and `dst` (`src_<column>` for a composite key), foreign keys to the keys of the two node tables (tables that `CREATE NODE TABLE` declared, or that constraints made: a label of any other table is refused, naming the fix), an edge identity of its own (`humemdb_id`, so parallel edges are allowed as in Cypher), and an index on each end, recorded in `humemdb_objects` with the kind `TRAVERSAL` as [indexes for traversals](#indexes-for-traversals) says. A type that joins [several pairs of labels](#a-relationship-type-that-joins-several-pairs-of-labels) names them all, and gets one table for each. `MANY_ONE`, `ONE_MANY`, or `ONE_ONE` after the ends and properties [limits how often a node may appear](#only-one-many_one-one_many-one_one). |
| `ALTER TABLE person ADD age INT64 DEFAULT 40`, `DROP age`, `RENAME age TO years` | the same change of the column and of the mapping. The key and the two ends of a relationship cannot be dropped or renamed, and a type is not changed in place: add a new property, copy the values with `SET`, drop the old one. |
| `ALTER TABLE lives_in RENAME TO RESIDES_IN` | another name for a label or a relationship type, with the rows as they are ([renaming](#renaming-a-label-or-a-relationship-type)). |
| `DROP TABLE person` | the table, its indexes, and its place in the mapping. A node table that a relationship type ends at is refused, naming the types to drop first. |

All of it is recorded in `humemdb_objects` (kind `GRAPH TABLE`), so a file carries the graph. Nothing declares a name for you: a write that uses a name that no table declares is [refused](cypher.md#names-nobody-declared). A table of your own that inference maps is not touched.

| Type | SQLite column | Property |
|---|---|---|
| `INT64` (also `INT32`, `INT16`, `INT8`, `INT`), `SERIAL` | `INTEGER` | integer |
| `DOUBLE`, `FLOAT` | `REAL` | float |
| `STRING` | `TEXT` | string |
| `BOOL` | `BOOLEAN` | boolean |
| `BLOB` | `BLOB` | bytes |
| `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | `TEXT` in the [standard form](dates.md) | date, local datetime, datetime |
| `STRING[]`, `INT64[]`, `DOUBLE[]`, `BOOL[]` | `JSON` | a [list](#list-properties) of one type |

The other types of LadybugDB (`UUID`, `INTERVAL`, lists of other types, nested and fixed-size lists, structs, maps, `DECIMAL`, the unsigned integers) are refused. Each refusal names the type to write instead (`STRING` for a UUID, a `STRING` of JSON for a map).

### A property that holds the creation time

From 0.13.0. `DEFAULT current_timestamp()`, as LadybugDB writes it, fills a `TIMESTAMPTZ` or `TIMESTAMP` property of a new node or relationship with the time it is created, when the write leaves the property out. It works in `CREATE NODE TABLE`, `CREATE REL TABLE`, and `ALTER TABLE ... ADD`:

```python
notes = humemdb.connect(":memory:")
notes.cypher("CREATE NODE TABLE note(id SERIAL PRIMARY KEY, body STRING, created TIMESTAMPTZ DEFAULT current_timestamp())")
notes.cypher("CREATE (:note {body: 'from Cypher'})")
notes.execute("INSERT INTO note(body) VALUES ('from SQL')")
for row in notes.cypher("MATCH (n:note) RETURN n.body AS body, n.created AS created"):
    print(row["body"], type(row["created"]).__name__, row["created"].tzinfo)
```

```text
from Cypher datetime UTC
from SQL datetime UTC
```

- The value is stored in the [standard form](dates.md) of the type, in UTC, to the millisecond. A `TIMESTAMP` property gets the UTC time without an offset, as `localdatetime()` gives it. Like any datetime column, it needs the [index of the standard form](dates.md#the-first-comparison-is-refused) before the first comparison.
- It is the column's `DEFAULT` in SQLite, so SQL, [imports](data-models.md#load-a-csv-or-json-file), and other SQLite programs fill it too. A value that the write gives is kept. SQL that writes `NULL` stores `NULL`, and so does an imported `null` or empty CSV field. A Cypher `CREATE` with a null value takes the default, as with any default, and says so in a notice.
- The clock is read by the SQL statement that inserts the row. A Cypher statement may run several, so two of its rows can differ by milliseconds, from each other and from `datetime()`.
- `ALTER TABLE ... ADD` takes it only while the table holds no rows, since SQLite cannot add such a column otherwise. The refusal says what to do instead.
- No other function is taken after `DEFAULT`, and no other property type takes this one.

### List properties

From 0.13.0. `STRING[]`, `INT64[]`, `DOUBLE[]`, and `BOOL[]` (and the other names of the four item types) declare a list, in `CREATE NODE TABLE`, `CREATE REL TABLE`, and `ALTER TABLE ... ADD`. As in Neo4j, a list holds items of one type and no null, and may be empty.

```python
memory = humemdb.connect(":memory:")
memory.cypher("CREATE NODE TABLE memory(id INT64 PRIMARY KEY, tags STRING[])")
memory.cypher("CREATE (:memory {id: 1, tags: ['work', 'urgent']})")
print(memory.cypher("MATCH (m:memory) WHERE 'work' IN m.tags RETURN m.tags AS tags, size(m.tags) AS n").data())
try:
    memory.cypher("MATCH (m:memory) SET m.tags = [1, 2]")
except humemdb.Error as error:
    print(error)
```

```text
[{'tags': ['work', 'urgent'], 'n': 2}]
not supported yet (write.set.property): a value of the property tags is not a list of strings without null
```

The column is declared `JSON` in SQLite, so it reads and behaves as [a column declared JSON](#a-column-declared-json) does, with the same refusals: `+`, `ORDER BY`, and `MERGE` on the whole list. Only writes in Cypher check the item type: SQL and [imports](data-models.md#load-a-csv-or-json-file) can put anything into the column.

Also refused: a list as a key (a primary key, `IS UNIQUE`, or `IS NODE KEY`) or with a `DEFAULT`, `DATE[]`, `BLOB[]`, and other item types, `STRING[][]`, a fixed size such as `DOUBLE[3]` (a [vector](cypher.md#vector-storage-and-index-codes) is a `BLOB` column), `IS :: LIST<STRING>`, and a vector index on a list column.

### A relationship type that joins several pairs of labels

One relationship type can join more than one pair of labels, as in Neo4j. Name every pair in the one statement, as in LadybugDB:

```python
social = humemdb.connect(":memory:")
social.executescript(
    """
    CREATE NODE TABLE Person(id INT64, PRIMARY KEY (id));
    CREATE NODE TABLE Post(id INT64, PRIMARY KEY (id));
    CREATE NODE TABLE Comment(id INT64, PRIMARY KEY (id));
    CREATE REL TABLE LIKES(FROM Person TO Post, FROM Person TO Comment, since INT64);
    """
)
social.cypher("CREATE (:Person {id: 1}), (:Post {id: 10}), (:Comment {id: 20})")
social.cypher("MATCH (p:Person {id: 1}), (m:Post {id: 10}) CREATE (p)-[:LIKES {since: 2020}]->(m)")
social.cypher("MATCH (p:Person {id: 1}), (m:Comment {id: 20}) CREATE (p)-[:LIKES {since: 2021}]->(m)")
rows = social.cypher(
    """
    MATCH (p:Person)-[l:LIKES]->(m)
    RETURN labels(m)[0] AS liked, m.id AS id, l.since AS since
    ORDER BY since
    """
)
print(rows.data())
tables = social.execute(
    "SELECT name FROM sqlite_schema WHERE type = 'table' AND name LIKE 'LIKES%' ORDER BY name"
)
print([name for (name,) in tables.fetchall()])
```

```text
[{'liked': 'Post', 'id': 10, 'since': 2020}, {'liked': 'Comment', 'id': 20, 'since': 2021}]
['LIKES_Person_Comment', 'LIKES_Person_Post']
```

Each pair is an ordinary table named `<type>_<from>_<to>`, with the columns `src` and `dst`, their foreign keys, the properties of the type, and an index on each end. SQL reads and writes these tables; there is no table named `LIKES`.

| What | How it behaves |
|---|---|
| `MATCH` | `[:LIKES]` reads the tables of the pairs that the labels at the ends allow, all of them where an end has no label. This holds for variable-length paths and `shortestPath()` too. |
| `CREATE`, `MERGE` | write to the table of the two labels, so each end needs its label. A pair that was not declared is refused. |
| `SET` on a relationship | the pattern names the labels at both ends, as in `(:Person)-[l:LIKES]->(:Post)`. Without them it is refused. `DELETE` needs no labels. |
| `ALTER TABLE LIKES ADD`, `DROP`, or `RENAME` of a property | changes the table of every pair. `ALTER TABLE` of one pair's table is refused. |
| `DROP TABLE LIKES` | drops the tables of all pairs. `DROP TABLE LIKES_Person_Post` drops that pair only. |
| [`import_file` and `import_arrow`](data-models.md#load-a-csv-or-json-file) | `relationship="LIKES"` with `source="Person", target="Post"` says which pair the rows are of. |
| Refused | adding a pair to a type that is declared (declare the type with every pair it joins), `ALTER TABLE ... RENAME TO` of the type or of a pair's table, a search index on the type, and a type name for which `<type>_<from>_<to>` is taken. |

Renaming a node table keeps the pairs, and the tables of the pairs keep their names.

### Only one: `MANY_ONE`, `ONE_MANY`, `ONE_ONE`

From 0.13.0. As in LadybugDB, a relationship type can say that a node has at most one such relationship. Write the word in the list of `CREATE REL TABLE`:

```python
homes = humemdb.connect(":memory:")
homes.executescript(
    """
    CREATE NODE TABLE person(id INT64 PRIMARY KEY);
    CREATE NODE TABLE city(id INT64 PRIMARY KEY);
    CREATE REL TABLE lives_in(FROM person TO city, MANY_ONE);
    """
)
homes.cypher("CREATE (:person {id: 1}), (:city {id: 1}), (:city {id: 2})")
move = "MATCH (p:person {id: 1}), (c:city {id: 2}) CREATE (p)-[:lives_in]->(c)"
homes.cypher("MATCH (p:person {id: 1}), (c:city {id: 1}) CREATE (p)-[:lives_in]->(c)")
try:
    homes.cypher(move)
except humemdb.Error as error:
    print(error)
homes.cypher("MATCH (:person {id: 1})-[old:lives_in]->() DELETE old")
homes.cypher(move)
print(homes.cypher("MATCH (:person {id: 1})-[:lives_in]->(c) RETURN c.id AS city").data())
```

```text
Neo.ClientError.Schema.ConstraintValidationFailed: 1:54: CREATE -[:lives_in]->: UNIQUE constraint failed: index 'humemdb_lives_in_MANY_ONE_src'
[{'city': 2}]
```

| Word | What is refused |
|---|---|
| `MANY_ONE` | a second relationship of the type from one node |
| `ONE_MANY` | a second relationship of the type to one node |
| `ONE_ONE` | both |
| `MANY_MANY` | nothing: it is the same as no word |

The rule is a unique index in the file, so it holds for Cypher, for SQL, and for any other program that writes the file with SQLite (after such a write, HumemDB needs [the page checksums written again](limits.md#writing-a-humemdb-file-with-another-sqlite-program), as after any other). The error names the index, and the name says the table, the rule, and the end (`src` or `dst`). As for any unique index, SQL's `INSERT OR REPLACE` replaces the relationship that is there, `INSERT OR IGNORE` skips the new one, and so does an import with `on_conflict="ignore"`, which counts it in `skipped`. `DROP CONSTRAINT humemdb_lives_in_MANY_ONE_src` removes the rule. It cannot be added to a type that is declared already.

For a type that joins [several pairs of labels](#a-relationship-type-that-joins-several-pairs-of-labels), each pair is a table of its own, and a unique index covers one table. So the rule is accepted only where no two pairs share the label at the limited end: `MANY_ONE` needs different `FROM` labels, `ONE_MANY` different `TO` labels, and `ONE_ONE` both. Any other combination is refused.

### Renaming a label or a relationship type

`ALTER TABLE <name> RENAME TO <new>` renames a table that `CREATE NODE TABLE`, `CREATE REL TABLE`, or a constraint on an undeclared label made. No row is copied. Continuing the example above:

```python
db.cypher("ALTER TABLE lives_in RENAME TO RESIDES_IN")
db.cypher("ALTER TABLE person RENAME TO Person")
rows = db.cypher("MATCH (p:Person)-[r:RESIDES_IN]->(c:city) RETURN p.name AS person, r.since AS since")
print(rows.data())
```

```text
[{'person': 'Ada', 'since': 2020}]
```

Queries that use the old name have to change. The table keeps its properties, foreign keys, constraints, indexes, and your triggers and views, which SQLite rewrites to the new name. An index or constraint that you named keeps its name (a name that starts with `humemdb_` is HumemDB's, and `CREATE INDEX` and `CREATE CONSTRAINT` refuse it; one that you gave with 0.12.0 or older, in the form HumemDB uses, counts as HumemDB's and changes with the table), and so does a search index, since queries call it by that name. Where HumemDB gave that search index its name, an unnamed `CREATE ... INDEX` for a new table of the old name would give the same one, and is refused: write a name. An index that HumemDB named after the table is made again under the new name, which reads the whole table once. A full-text index on a node table whose key is one integer column is also filled again. The statement is part of the transaction it runs in, so a rollback takes it back.

A change of case only (`person` to `Person`) works. As in SQLite, a temporary table of the same name takes an `ALTER TABLE` or `DROP TABLE` of `conn.execute` that does not say `main.`. A table that a `Mapping` given at open names (Rust) is not renamed. The new name is refused when a table, view, label, or relationship type has it already, or when an index that has to be made again would get a name that is taken, and so is a table that no graph statement declared: rename that one in SQL. Also refused are a new name that starts with `pragma_`, which would hide a SQLite pragma, and a name that a temporary table or view has, which queries would read in place of the renamed table. A relationship that is a foreign-key column of a SQL table takes its name from the column.

`ALTER TABLE ... ADD FROM ... TO ...` and `DROP FROM ... TO ...` are refused: name every pair of a type [when you declare it](#a-relationship-type-that-joins-several-pairs-of-labels).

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
| a foreign key of such a table | a relationship from the row to the row it references. Its type is the column name as you wrote it (a column `city_id` gives `[:city_id]`), or the referenced table's name for a key of several columns. |
| a table whose primary key, or a unique constraint or index, is exactly the columns of its two foreign keys, and that has no other key | a relationship with the table's name as its type. The other columns are its properties. |
| a table with a primary key of its own (such as `id`; an `INTEGER PRIMARY KEY` or `NOT NULL`) whose two foreign keys are together unique and `NOT NULL` | the same. The key tells the relationships apart and is a property, as every other column. |
| a table with no primary key and no unique constraint | not mapped |

A table made with `CREATE TABLE` is mapped by these rules and by nothing else: a label is the table's name, and a link without `REFERENCES` is no relationship. Where you want something else, [declare the tables in graph terms](#declaring-a-graph-in-graph-terms). For a table that becomes a relationship, the foreign key that holds the first column of the key is the start; where the table has a key of its own, the one that holds the first column of the unique pair. If another table references such a table, it stays a node. Names are used as you wrote them, so a table `person` gives the label `person`, not `Person`.

```python
import humemdb

conn = humemdb.connect(":memory:")
conn.executescript(
    """
    CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE person(
        id INTEGER PRIMARY KEY,
        name TEXT,
        city_id INTEGER REFERENCES city(id)  -- a relationship of type city_id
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
    MATCH (c:city)<-[:city_id]-(a:person)-[k:knows]->(b:person)
    RETURN a.name AS a, c.name AS city, k.since AS since, b.name AS b
    """
)
print(rows.data())
```

```text
[{'a': 'Ada', 'city': 'Amsterdam', 'since': 2020, 'b': 'Grace'}]
```

### Join tables of Django and Rails

From 0.13.0. A `ManyToManyField` of Django is a table with an `id`, two `NOT NULL` references, and a unique pair, so it is a relationship:

```python
django = humemdb.connect(":memory:")
django.executescript(
    """
    CREATE TABLE person(id INTEGER PRIMARY KEY);
    CREATE TABLE city(id INTEGER PRIMARY KEY);
    CREATE TABLE person_city(
        id INTEGER PRIMARY KEY,
        person_id INTEGER NOT NULL REFERENCES person(id),
        city_id INTEGER NOT NULL REFERENCES city(id),
        UNIQUE (person_id, city_id)
    );
    INSERT INTO person VALUES (1);
    INSERT INTO city VALUES (10);
    INSERT INTO person_city VALUES (7, 1, 10);
    """
)
print(django.cypher("MATCH (:person)-[r:person_city]->(c:city) RETURN r.id AS id, c.id AS city").data())
```

```text
[{'id': 7, 'city': 10}]
```

A unique index made by `CREATE UNIQUE INDEX` counts as the constraint does, unless it is partial or holds an expression. Creating or dropping such an index changes what the table is from the next statement on. `CREATE` and `MERGE` of the relationship leave an `INTEGER PRIMARY KEY` to SQLite; a key of another type has to be given.

The `create_join_table` of Rails writes no references and no unique index by default, and HumemDB never guesses a reference from a column name. Add both: `create_join_table :assemblies, :parts, column_options: { foreign_key: true } do |t| t.index [:assembly_id, :part_id], unique: true end`.

## Indexes for traversals

SQLite indexes neither a foreign-key column nor the second column of a composite key. In the tables above, `person WHERE city_id = ?` and `knows WHERE dst = ?` scan their table, while `knows WHERE src = ?` uses the index of the primary key. A traversal that is fast one way and a scan the other is what a graph engine does not do, so `CREATE REL TABLE` makes those indexes with the table, and for tables of your own HumemDB names the missing ones in a notice. It never makes an index while a statement reads.

| Plan of | Before | With the index |
|---|---|---|
| a city's people: `person WHERE city_id = ?` | `SCAN person` | `SEARCH person USING INDEX humemdb_traversal_person_city_id (city_id=?)` |
| outgoing `knows`: `knows WHERE src = ?` | `SEARCH knows USING INDEX sqlite_autoindex_knows_1 (src=?)` | the same, the index is used and not repeated |
| incoming `knows`: `SELECT src FROM knows WHERE dst = ?` | `SCAN knows` | `SEARCH knows USING COVERING INDEX humemdb_traversal_knows_dst_src (dst=?)` |

| What | Rule |
|---|---|
| Which columns | every column that joins a node to a relationship, in both directions. On an edge table each index holds both endpoints, one of them first (`(src, dst)` and `(dst, src)`), so a hop reads the far node from the index, and a pattern that closes a cycle, such as a triangle, finds its edge by one search. On a foreign-key column of a node table, and on an edge table with an end that is a primary or unique key of it, the index holds that end alone, since one end reaches one row. An index of the table that already leads with those columns in that order (the primary key, a unique constraint, an index of yours) is used and not made again; an index of yours on one endpoint alone is left as it is, and the index on both is still made. A traversal index never stands in the way of a uniqueness constraint on the same columns. |
| When | `CREATE REL TABLE` makes them, in the transaction of the statement: in `executescript` and in a block they share the transaction of the caller, and when it rolls back neither the table nor the indexes remain. |
| Where they are recorded | in `humemdb_objects`, with the kind `TRAVERSAL`, as HumemDB's own, under the names `humemdb_traversal_<table>_<columns>`. `DROP TABLE` of the table drops them, and an index of yours is never touched. `SHOW INDEXES` is not built yet; it will list the record. |
| Databases from 0.5 and earlier | keep their one-column indexes on edge tables and work as before; opening a file changes nothing. To get the indexes on both endpoints, create them in SQL, as `CREATE INDEX knows_dst_src ON knows(dst, src)`. |
| Inference alone | makes none. The first Cypher statement over an inferred mapping that has a column with no index at all gets one notice (once for that mapping) that names the columns and gives a `CREATE INDEX` statement in SQL for each missing index (ten at most; the rest follow once those are made). Run them as they are, also over a [server](server.md). When a node key that a relationship references has no unique index, the same notice holds the `CREATE CONSTRAINT` that makes it unique. |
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
```

Labels, relationship types, and property names are case-sensitive. When the mapping has a label that differs from the missing one only in case, the notice names it.

The notice for a relationship type that does not exist names the types that do, the first ten of them, or says that there are none.

Two names are easy to mix up, because [the mapping rule](#the-inferred-mapping) decides by the table: a table with a key of its own is a node, even when it links two other tables, unless the two references are together unique and `NOT NULL`. A relationship type that is the label of a node table matches nothing, and the notice says so. A label that is the type of a relationship matches nothing either, and the notice says that it is a type.

```python
other = humemdb.connect(":memory:")
other.executescript("""
CREATE TABLE item(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER REFERENCES item(id), dst INTEGER REFERENCES item(id));
""")
print(other.cypher("MATCH (a:item)-[:link]->(b:item) RETURN b.id AS id").notices[0])
```

```text
the relationship type link is not in the mapping: link is the label of the node table link, not a relationship type. A table with a key of its own is a node: a relationship type is a table that CREATE REL TABLE declares, or one whose two foreign keys are its primary key, or are unique and NOT NULL beside a key of its own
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

## Dates, lists, and other types

The type of a property is the SQL type of its column. Dates and datetimes are never inferred from a table made with `CREATE TABLE`: declare the table with `CREATE NODE TABLE` or `CREATE REL TABLE` and the type `DATE`, `TIMESTAMP`, or `TIMESTAMPTZ`, and [Dates and datetimes](dates.md) says what the column then holds.

## Names that HumemDB keeps for itself

Names that start with `humemdb_` are HumemDB's, as names that start with `sqlite_` are SQLite's. HumemDB makes tables by such names in your file (`humemdb_objects`, the key tables of its indexes) and in the temp schema of a connection (`temp.humemdb_held`, kept between Cypher writes), and the temp one hides a table of yours with the same name in a statement that does not name its schema. Give your own tables other names.

From Rust, `Options::with_mapping` takes a `Mapping` value built in code; the types are in the `humemdb-cypher` crate. It is given when the database is opened and is not stored in the file.

## `CREATE PROPERTY GRAPH` was removed

Up to 0.11.0, HumemDB also read the SQL/PGQ statement `CREATE PROPERTY GRAPH`, which stored a graph in the file over tables made with SQL. It could give a label or a relationship type another name, map a link column without `REFERENCES`, a view, or a table without a key, read a column as a date (`CAST`), and read labels and properties from the values of columns (`DYNAMIC LABEL` and `DYNAMIC PROPERTIES`). 0.11.0 is the last release with it. Its code is at the tag [0.11.0](https://github.com/humemai/humemdb/tree/0.11.0): the parser in `crates/humemdb-cypher/src/graph_ddl.rs`, the storing in `crates/humemdb/src/lib.rs` and `crates/humemdb/src/catalog.rs`, and the tests in `crates/humemdb/tests/property_graph.rs`.

A database file that still holds such a graph does not open, since the tables without it would give other labels and relationships. Open it with 0.11.0 and run `DROP PROPERTY GRAPH` with the name that the error gives.
