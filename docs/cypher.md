# Cypher support

HumemDB compiles Cypher to SQL and runs it on SQLite, over the tables of the [mapping](mapping.md). Today that is **reads, search, schema commands, `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and `DETACH DELETE`**. It follows openCypher and Neo4j's meaning: where SQLite would answer differently, a statement either follows Cypher or is refused.

The list of every feature, with its id, is the [support matrix](https://github.com/humemai/humemdb/blob/main/docs/research/cypher-support-matrix.csv). The matrix also lists what is planned, so check a feature here first. How the answers are compared with Neo4j's is described in the [conformance tests](https://github.com/humemai/humemdb/blob/main/crates/humemdb-conformance/README.md).

## What works

| Area | What |
|---|---|
| Patterns | `MATCH` and `OPTIONAL MATCH`, directed and undirected relationships, chains, several patterns in one `MATCH`, type alternation `[:A\|B]`, labels `(n:A:B)`, [one of several labels](#one-of-several-labels) `(n:A\|B)`, variable length `*m..n`, `*`, and `*m..` ([without an upper bound](#paths-without-an-upper-bound)), a named path read as `length(path)` or `size(relationships(path))`, and `shortestPath()`, with or without an upper bound, also between nodes matched earlier ([how](#path-length-and-shortestpath)), with [conditions on the relationships](#conditions-on-the-relationships-of-a-path) |
| Filters | `WHERE` with comparisons, `AND`, `OR`, `XOR`, `NOT`, `IS NULL`, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`, pattern predicates, [`EXISTS { }` and `COUNT { }`](#exists-and-count), and [`any`, `all`, `none`, and `single`](#lists-comprehensions-and-list-predicates) over a list (`any(c IN cs WHERE c CONTAINS 'x')`, with Neo4j's answer for a null element or an empty list) |
| Results | `RETURN`, `DISTINCT`, `ORDER BY`, `SKIP`, `LIMIT`, whole nodes and relationships, list and map literals, [list comprehensions](#lists-comprehensions-and-list-predicates), indexing, map projection |
| Pipelines | `WITH`, `UNWIND`, `CASE`, parameters `$name`, [`UNION` and `UNION ALL`](#union-and-union-all) of reads |
| Aggregation | `count`, `sum`, `avg`, `min`, `max`, `collect` |
| Weighted paths | the lowest total cost between two matched nodes, `CALL apoc.algo.dijkstra(a, b, 'T>', 'weight') YIELD weight` ([how](#minimum-total-cost)) |
| Graph algorithms | `CALL page_rank('T') YIELD node, rank` and `CALL weakly_connected_components('T') YIELD node, group_id` ([how](#pagerank-and-connected-components)) |
| Search | `CALL db.index.fulltext.queryNodes` and `CALL db.index.vector.queryNodes`, and `MATCH (n:Label) SEARCH n IN (VECTOR INDEX name FOR $vector WHERE filter LIMIT k) SCORE AS s`, whose `k` hits are the nearest of the rows that pass the filter ([how](#a-filter-inside-a-vector-search)) |
| Schema | labels, relationship types, and properties from the mapping, `CALL apoc.meta.data() YIELD ...` ([how](#the-schema-with-apocmetadata)) |
| Values | a column of numbers that holds text gives Neo4j's answer for orderings, `ORDER BY`, `min`, `max`, `sum`, and `avg` ([the table](mapping.md#a-column-of-numbers-that-holds-text)); a list or a datetime passed as text is refused with the form to write instead ([a list column](mapping.md#a-list-column), [dates](dates.md)) |
| Functions | `coalesce`, `toInteger`, `toFloat`, `toString`, `size`, `head`, `abs`, `floor`, `round`, `substring`, `toUpper`, `toLower`, `trim`, `replace`, `split`, `id`, `elementId`, `labels`, `type`, `keys`, `properties`, `startNode`, `endNode`, and [four functions of APOC](#four-functions-of-apoc) |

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
[{'name': 'Alan'}, {'name': 'Grace'}]
[{'name': 'Ada', 'friends': 1}, {'name': 'Alan', 'friends': 0}, {'name': 'Grace', 'friends': 1}]
```

## Starting a later MATCH from an indexed property

After loading data, run `ANALYZE` to give the planner statistics for indexed properties. From 0.11.0, a `MATCH` after `WITH` can use the earlier matches to look up relationships in each table of a multi-table label. A nonunique index can guide this choice when its leading column is tested for equality and SQLite estimates at most 100 rows per value and at most 1% of the table. The estimate is an average. A popular value can match more rows, and HumemDB keeps all of them.

The existing rules for keys and small limits still apply without statistics, when the earlier matches combine several alternatives, or when the query includes a recursive walk. An estimate never establishes uniqueness.

Run `ANALYZE` through the same database handle after a large change or reusing table and index names. Commit before repeating queries. A transaction with unpublished estimates or an older snapshot can bypass the shared program cache. Changes through another handle or manual edits to `sqlite_stat1` in triggers can leave cached estimates stale.

## One of several labels

`(n:A|B)` matches a node that has the label `A` or the label `B`, and reads the tables of both. A property that one table lacks is null on its nodes, and `labels(n)` tells them apart. The two tables may give a property different types: each node keeps the type of its own table, so a `true` does not equal `1`, and a text `'1'` does not equal the number `1`, in comparisons, `DISTINCT`, grouping, and results. `ORDER BY`, `min()`, and `max()` put such values in Neo4j's order between types: lists, then strings, then booleans, then numbers. Where a boolean is taken, as in `WHERE`, a value that is no boolean is a `TypeError`. Such a comparison always runs on SQLite, also where DuckDB is on. Relationship types that disagree behave the same way. It works wherever a `MATCH`, `OPTIONAL MATCH`, `EXISTS { }`, or pattern predicate names a node. Name the labels where the variable is first matched.

```python
import humemdb

db = humemdb.connect(":memory:")
db.cypher("CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY (id))")
db.cypher("CREATE NODE TABLE Post(id INT64, image STRING, PRIMARY KEY (id))")
db.cypher("CREATE NODE TABLE Comment(id INT64, content STRING, PRIMARY KEY (id))")
db.cypher("CREATE REL TABLE HAS_CREATOR(FROM Post TO Person, FROM Comment TO Person)")
db.cypher("CREATE (:Person {id: 1, name: 'Ada'})<-[:HAS_CREATOR]-(:Post {id: 10, image: 'a.png'})")
db.cypher("MATCH (p:Person {id: 1}) CREATE (p)<-[:HAS_CREATOR]-(:Comment {id: 11, content: 'yes'})")

result = db.cypher(
    """
    MATCH (p:Person {id: 1})<-[:HAS_CREATOR]-(m:Post|Comment)
    RETURN labels(m) AS labels, m.id AS id, m.image AS image, m.content AS content
    ORDER BY id
    """
)
print(result.data())
```

```text
[{'labels': ['Post'], 'id': 10, 'image': 'a.png', 'content': None}, {'labels': ['Comment'], 'id': 11, 'image': None, 'content': 'yes'}]
```

A `CREATE` or `MERGE` pattern takes no `|`, since a new node goes into one table, and `SET`, `REMOVE`, and a new relationship need a node that was matched in one table: match it with that label. `DELETE` and `DETACH DELETE` work. `&`, `!`, and `%` are refused (`read.match.multi_label`), and so is `|` beside a label that the node must also carry, as in `(n:A|B:C)`.

## EXISTS and COUNT

`EXISTS { pattern }` is true when the pattern has a match, and `COUNT { pattern }` is the number of its matches. Each takes a `WHERE` of its own, and `MATCH` may be written before the pattern:

```python
result = conn.cypher(
    """
    MATCH (p:person)
    WHERE EXISTS { (p)-[:knows]->(f:person) WHERE f.name <> p.name }
    RETURN p.name AS name, COUNT { MATCH (p)-[:knows]->() } AS friends
    ORDER BY name
    """
)
print(result.data())
```

```text
[{'name': 'Ada', 'friends': 1}, {'name': 'Grace', 'friends': 1}]
```

`EXISTS { }` stands wherever a boolean may, and `COUNT { }` wherever a number may, in `WHERE`, `RETURN`, `WITH`, and `ORDER BY`. A variable of the statement is that node inside the braces, and a name that is new inside them ends with them. A relationship pattern inside may match a relationship that the outer `MATCH` bound (its variable cannot be written again inside), but two relationship patterns inside one pair of braces never match the same relationship. When the outer node is null, `EXISTS` is false and `COUNT` is 0. They compile as a pattern predicate does, so they use the same indexes.

The inside is one pattern with an optional `WHERE`. A `RETURN`, `WITH`, `UNION`, second `MATCH`, or write inside is refused (`read.where.exists_subquery`, `ext.count_subquery`). Two patterns separated by a comma need `MATCH` before them, and a path inside the braces takes no name.

## UNION and UNION ALL

`UNION ALL` puts the rows of two or more reads one after the other, and `UNION` also removes the duplicate rows of the whole result (from 0.7.0):

```python
result = conn.cypher(
    """
    MATCH (p:person {name: $name})-[:knows]->(f:person) RETURN f.name AS name
    UNION
    MATCH (f:person)-[:knows]->(p:person {name: $name}) RETURN f.name AS name
    """,
    name="Grace",
)
print(sorted(row["name"] for row in result.data()))
```

```text
['Ada', 'Alan']
```

Each part is a read of its own, with its own variables, `MATCH`, `WITH`, `ORDER BY`, `SKIP`, and `LIMIT`: an `ORDER BY` after the last part sorts that part, not the whole. The statement is one SQL statement, so every part reads the same state of the database. It always runs on SQLite, also where DuckDB is on. A [filtered vector search](#a-filter-inside-a-vector-search) inside a `UNION` ranks every selected row, however many, so with more than 100,000 rows selected it is exact where the same part run alone is approximate.

| Rule | What happens otherwise |
|---|---|
| Every part returns the same column names. Their order may differ: the result has the order of the first part | `ProgrammingError`, as in Neo4j |
| One statement has `UNION` or `UNION ALL`, not both | `ProgrammingError`, as in Neo4j |
| Every part only reads | refused (`read.union`): send each write as its own statement, in one [transaction block](transactions.md) |
| A column has one kind of value in every part. Integers, floats, strings, lists, and maps mix, bytes mix with numbers and strings, and null goes with each | refused: a boolean, a date, a datetime, a node, a relationship, or a list of dates goes only with its own kind, since SQL would read `true` as 1 and a date as a string |
| `UNION` compares rows as `DISTINCT` does: null equals null, and 1 equals 1.0 (of those two, either may be the one kept). Lists and maps are compared as they are written, so `[1]` and `[1.0]`, or one map with its keys in another order, are two rows | |
| The rows of `UNION` come in no fixed order, also where a part has `ORDER BY`, which still says which rows its `LIMIT` keeps | |
| `UNION` returns no nodes or relationships, also not in a list or a map (nor a value read from one that holds them) | refused: return their keys or properties, or use `UNION ALL` |
| A node or relationship column of `UNION ALL` has the same properties in every part, as from one table | refused: return the properties |

## Read subqueries

Start a read with `CALL ()` to use the rows of another read. Only its returned names are visible outside the braces. Give each expression a name with `AS`. An empty result gives no rows to the next clause.

```python
result = conn.cypher(
    """
    CALL () {
        MATCH (p:person) WHERE p.name STARTS WITH $prefix RETURN p
        UNION
        MATCH (p:person) WHERE p.name ENDS WITH $suffix RETURN p
    }
    RETURN p.name AS name ORDER BY name
    """,
    prefix="A",
    suffix="a",
)
print(result.data())
```

```text
[{'name': 'Ada'}, {'name': 'Alan'}]
```

Inside this call, `UNION` can compare nodes from the same single table by identity. Two nodes with identical properties stay distinct. `UNION ALL` keeps repeated rows. Each part must return the same named columns, with matching scalar types (integer, float, string, boolean, or null) or nodes from the same single table.

### Once for each row

Name variables in the brackets to run the subquery once for each row before it. It can read those variables, and it adds its returned columns to the row.

```python
result = conn.cypher(
    """
    MATCH (p:person)
    CALL (p) {
        MATCH (p)-[:knows]->(f:person)
        RETURN count(f) AS friends, collect(f.name) AS names
    }
    RETURN p.name AS name, friends, names ORDER BY name
    """
)
print(result.data())
```

```text
[{'name': 'Ada', 'friends': 1, 'names': ['Grace']}, {'name': 'Alan', 'friends': 0, 'names': []}, {'name': 'Grace', 'friends': 1, 'names': ['Alan']}]
```

The rows follow Neo4j:

- A subquery that returns no row drops the row before it. An aggregate with no grouping key always returns one row, so Alan stays above with 0.
- `ORDER BY`, `SKIP`, `LIMIT`, `DISTINCT`, and `UNION` apply within each row. `ORDER BY f.name LIMIT 1` gives one friend for each person.
- Rows that are equal run the subquery each, and a null variable matches no pattern.
- A returned name must differ from every variable outside the braces.

`CALL (*)` imports every variable, and the older `CALL { WITH p ... }` imports what its first `WITH` names, in each part of a `UNION`. Without either, the subquery sees none. As in Neo4j, that first `WITH` only names variables, as in `WITH p` or `WITH *`: `DISTINCT`, `WHERE`, `ORDER BY`, `SKIP`, `LIMIT`, and new names go in a second `WITH`.

A lookup before the `CALL`, as in `MATCH (p:person {name: $name})`, keeps the work to the rows it finds, through the same indexes as a `MATCH` there.

The subquery reads with `MATCH`, `OPTIONAL MATCH`, `WITH`, `UNWIND`, `UNION`, and ends in `RETURN`. Refused: `OPTIONAL CALL`, a `CALL` inside a `CALL`, procedures, writes, `IN TRANSACTIONS`, an outer `UNION`, `RETURN *` with imports, importing a named path, and an aggregate next to a value that is no grouping key, as in `RETURN p.age + count(f)`.

SQLite expands the rows before a `CALL` each time they are named, so a long chain of calls that aggregate with no grouping key is refused, from the eighth such call on in the simplest form. Return several counts from one `CALL` instead.

## Four functions of APOC

Agent frameworks call a few small functions of Neo4j's APOC library. Four are built, under APOC's names and with the answers of APOC Core on Neo4j 2026.10. They run on SQLite.

| Function | Gives |
|---|---|
| `apoc.map.removeKeys(map, keys)` | the map without those keys. With `{recursive: true}` as a third argument, also without them in the maps inside it, also in those that are elements of a list, and without the maps and lists that are then empty |
| `apoc.map.clean(map, keys, values)` | the map without those keys, without a null, and without a value that is one of `values`. A string in `values` also removes a value that reads the same: `'1'` removes the integer 1, and not the float 1.0 |
| `apoc.coll.toSet(list)` | the first of each value, in the order of the list. 1 and 1.0 are one value. A null list gives null |
| `apoc.coll.flatten(list)` | the elements of the lists in the list, one level, or all levels with `true` as a second argument. A null list gives `[]` |

A map is a map written out, a parameter, a key of one, a node or relationship, or `properties()` of it. As in APOC, a null map, a null list of keys or values, and a null element of the list of `apoc.coll.flatten()` fail the statement.

```python
result = conn.cypher(
    """
    MATCH (p:person {id: 1})
    RETURN apoc.map.removeKeys(properties(p), ['id']) AS kept,
           apoc.map.clean($map, ['draft'], ['', null]) AS cleaned,
           apoc.coll.toSet(['b', 'a', 'b', 1, 1.0]) AS distinct_values,
           apoc.coll.flatten([[1, 2], [3]]) AS flat
    """,
    {"map": {"title": "x", "body": "", "draft": True, "tags": None}},
)
print(result.data())
```

```text
[{'kept': {'name': 'Ada'}, 'cleaned': {'title': 'x'}, 'distinct_values': ['b', 'a', 1], 'flat': [1, 2, 3]}]
```

After `SET n +=`, `apoc.map.clean()` and `apoc.map.removeKeys()` also take a parameter, a row of `UNWIND $rows AS row`, or one key of either. The keys that are left are written, and the others leave their properties as they are. There, the keys to remove are a list of strings written out, and the values a list written out or a parameter:

```python
conn.cypher(
    "MATCH (p:person {id: 1}) SET p += apoc.map.clean($row, ['source'], [''])",
    {"row": {"name": "", "source": "chat"}},
)
print(conn.cypher("MATCH (p:person {id: 1}) RETURN p.name AS name").data())
```

```text
[{'name': 'Ada'}]
```

Refused: `SET n = apoc.map.clean(...)` and `removeKeys()` there, `{recursive: true}` after `SET`, and a second argument of `apoc.coll.flatten()` or a third of `apoc.map.removeKeys()` that is not written out in the statement. `SET n.p =` takes `apoc.coll.toSet()` of a list written out or of a parameter, and not yet of a column, nor `apoc.coll.flatten()`. Also refused, where the answer here would not be APOC's: a node or relationship in the list of `apoc.coll.toSet()` or among the values of `apoc.map.clean()` (use `collect(DISTINCT n)`, or compare ids), a date or datetime in one list with other values there, and a datetime that `clean()` would compare with a text that starts like a date. Every other `apoc.` name is refused.

## Lists: comprehensions and list predicates

A list comprehension builds a list from a list, in reads and in the values that a write sets. The elements keep their order and their type: `true` stays a boolean and `1.0` a float.

| Written as | Gives |
|---|---|
| `[x IN xs]` | the elements of `xs` |
| `[x IN xs WHERE x > 0]` | the elements for which the predicate is true; a null predicate leaves the element out |
| `[x IN xs \| x * 2]` | a value for each element, null elements included |
| `[x IN xs WHERE x > 0 \| x * 2]` | both |

A null list gives null. The variable hides an outer one of the same name and is not known outside the brackets. Comprehensions nest.

```python
result = conn.cypher(
    """
    MATCH (p:person)
    WITH p ORDER BY p.id
    WITH collect(p) AS people
    RETURN [x IN people WHERE x.name STARTS WITH 'A' | x.name] AS names
    """
)
print(result.data())
```

```text
[{'names': ['Ada', 'Alan']}]
```

`any(x IN xs WHERE p)`, `all(...)`, `none(...)`, and `single(...)` bind their variable the same way. Each needs its `WHERE`: `any(x IN xs)` is refused, and so is `any(xs)`.

A value stored in a JSON column that is no list counts as a list of that one value, with its own type, in `UNWIND`, `IN`, `any`, `all`, `none`, `single`, and comprehensions (`size()` of such a string is its length in characters):

| The stored value | Read as |
|---|---|
| SQL `NULL`, missing, or the JSON text `null` | null |
| a number, a boolean, or a string | a list of that one value: `true` stays a boolean |
| a map in a JSON column | a list of that one map (writing it back, `SET p.meta = [x IN p.meta]`, is refused, as a list of maps is) |

An empty list parameter is no values: `UNWIND $l AS x` then writes nothing, and `[x IN $l | x * 2]` is `[]`.

For lists and maps, `IN` compares values just as `=` does. For example, `n.meta IN [[1, 2]]` matches both `[1,2]` and `[1, 2]` in a JSON column. A text index distinguishes those spellings, so HumemDB may scan the rows for this comparison. Scalar membership such as `n.id IN [1, 2]` can still use an index.

Very long written lists and some expressions with aggregates use a temporary JSON array. Its encoded size must fit SQLite's limit for a single value. For a large fixed list, pass a list parameter instead.

| Refused | Write instead |
|---|---|
| `collect()` or another aggregation inside the brackets, as in `[x IN collect(n) \| x.name]` | `WITH collect(n) AS ns RETURN [x IN ns \| x.name]` |
| a list that mixes booleans, lists, or maps with other values | a list of one kind |
| a column that the mapping gives one value (a string, a number) as the list | a list property in a `JSON` column, a list parameter, `split()`, or `collect()` |
| a pattern comprehension, `[(a)-->(b) \| b.name]` | `OPTIONAL MATCH` the pattern and `collect()` in a `WITH` |

## Nodes from `collect()` and `UNWIND`

A list of nodes that a `WITH` collects and the next clause unwinds gives nodes again when a later clause needs them as nodes: to match from them, set them, or delete them (from 0.7.0):

```python
result = conn.cypher(
    """
    MATCH (:person {name: $name})-[:knows*1..2]->(f:person)
    WITH collect(DISTINCT f) AS friends
    UNWIND friends AS friend
    MATCH (friend)<-[:knows]-(other:person)
    RETURN friend.name AS friend, other.name AS known_by ORDER BY friend
    """,
    name="Ada",
)
print(result.data())
```

```text
[{'friend': 'Alan', 'known_by': 'Grace'}, {'friend': 'Grace', 'known_by': 'Ada'}]
```

It runs as `WITH DISTINCT f AS friend`: no list is built, and the `MATCH` after it starts from those nodes and can use the indexes of the relationships. Without `DISTINCT` a node that was collected twice stays two rows. A null is left out, as `collect()` leaves it out, and an empty list gives no row. Relationships work the same way, and so do grouping keys beside the `collect()` (`WITH tag, collect(f) AS friends`). As after any other `MATCH`, the rows come in no fixed order without an `ORDER BY` after it.

This holds when all of these do. Otherwise, and in a statement that only reads their properties, the elements of the list are [values](#values-of-unknown-type-lists-and-nodes-in-lists): their properties can be read, but they cannot be matched, set, or deleted.

| What it needs | If not |
|---|---|
| The `UNWIND` comes right after the `WITH`, and no write comes before them | unwind right after the `WITH` |
| Nothing later reads the list, and no later `WITH *` or `RETURN *` passes it on | read what you need from the node, or `collect()` it again |
| The `WITH` has no other aggregate (`count(*)` beside it), `ORDER BY`, `SKIP`, `LIMIT`, `WHERE`, or `*` | put them in a `WITH` before or after |

The check for a later read is by name: a label, a string, or a map key with the name of the list counts too, so give the list a name of its own. A node that is only a value can be matched again by its key:

```python
result = conn.cypher(
    """
    MATCH (p:person) WITH collect(p) AS people
    UNWIND people AS x
    MATCH (again:person {id: x.id})-[:knows]->(f:person)
    RETURN size(people) AS n, x.name AS name, f.name AS friend ORDER BY name
    """
)
print(result.data())
```

```text
[{'n': 3, 'name': 'Ada', 'friend': 'Grace'}, {'n': 3, 'name': 'Grace', 'friend': 'Alan'}]
```

## Path length and shortestPath

From 0.11.0, `MATCH p = (a:Person)-[:KNOWS*0..2]->(b) RETURN p` returns the whole path as a map with two entries. `nodes` and `relationships` hold the same ordered lists as `nodes(p)` and `relationships(p)`. This works for fixed paths and bounded reads. A zero-hop path contains the start node and no relationships. A returned node is a map of its properties with `_labels`, and a relationship one with `_type`. In such a map the labels or type replace a property of the same name; read that property in the query, as in `[r IN relationships(p) | r._type]`, which gives the property and never the type. Elements follow the pattern from left to right, even for an arrow pointing left. A repeated node appears at each visit. The path and both lists are null when an `OPTIONAL MATCH` finds no path.

Return the path as its own column, optionally with an alias. To sort, use its length, as in `RETURN p AS route ORDER BY length(route)`. HumemDB refuses whole paths in writes, comparisons, aggregates, grouping, and `RETURN DISTINCT`. Two distinct paths can have the same visible properties.

You can carry the lists through `WITH`. For a variable-length path, supply an upper bound, bind the path in a top-level `MATCH` or `OPTIONAL MATCH`, and read the lists separately from graph writes. For unbounded walks and `shortestPath()`, return the endpoints and length, and filter their relationships [in the `WHERE`](#conditions-on-the-relationships-of-a-path).

For a path with each step written out, test membership directly with a pattern variable, as in `r IN relationships(p)`. For a binary primary key, specify the node label and relationship type so each variable binds to one table. A multi-table binding uses a JSON identity that cannot hold binary keys. For other comparisons, extract a key property first, as in `nodes(p)[0].id = 1`. HumemDB refuses comparisons of whole path lists or their entities, including through `WITH` or `UNWIND`, because different relationships can have identical properties. As with explicit lists, `DISTINCT` compares the returned values.

Use `size(nodes(p))` to count the nodes on any supported path, including a variable-length path or a shortest path. It reads the path length and adds one, without building a list.

Name a path to read how many relationships it has. `length(path)` and `size(relationships(path))` are the same number, and they work in `RETURN`, `WITH`, `WHERE`, `ORDER BY`, and inside aggregates. A variable-length path gives one row for each path, and no relationship is used twice in one path, as in Neo4j. `shortestPath()` finds the shortest path between two nodes, with or without an upper bound, any relationship types, and either direction or both.

```python
for query in (
    """
    MATCH path = (a:person {name: 'Ada'})-[:knows*1..2]->(b:person)
    RETURN b.name AS name, length(path) AS steps ORDER BY name
    """,
    """
    MATCH path = shortestPath((a:person {id: 1})-[:knows*..8]->(b:person {id: 3}))
    RETURN length(path) AS steps
    """,
):
    print(conn.cypher(query).data())
```

```text
[{'name': 'Alan', 'steps': 2}, {'name': 'Grace', 'steps': 1}]
[{'steps': 2}]
```

On `0.3.0` both statements were refused (`read.named_path` and `read.shortest_path`).

**Between nodes matched earlier.** Match the two nodes first, then ask for the path between them. There is one search for each row, so a query over many pairs costs that many searches: from one known node to every other node of a large table, write both nodes inside `shortestPath()` with no earlier clause, which is one search. `path IS NULL` and `IS NOT NULL` say whether there is one.

```python
result = conn.cypher(
    """
    MATCH (a:person {id: 1}), (b:person {id: 3})
    OPTIONAL MATCH path = shortestPath((a)-[:knows*]-(b))
    RETURN CASE WHEN path IS NULL THEN -1 ELSE length(path) END AS steps
    """
)
print(result.data())
```

```text
[{'steps': 2}]
```

- **Which search runs.** `shortestPath()`, and `min(length(path))` over a directed path with a lower bound of 0 or 1 and ends that no earlier clause matched, run as a breadth-first search: a node is expanded once, never once for each path to it, so the work grows with the relationships, also on a graph with many cycles, and it ends when there is no path. With a start and an end that are each named by the whole key, the search stops at the first arrival. Any other use of `length(path)` lists the paths, as a variable-length path always did, and costs what its paths cost. [The numbers](research/cypher-dialects-and-paths.md#length-and-shortestpath-built-2026-12-18).
- **The ends.** Write both nodes inside `shortestPath()`, each with its label and its filter, as in the example. Or give it nodes that an earlier clause matched, as above, or that the same `MATCH` matches, as in `MATCH (a:person {id: 1}), (b:person {id: 3}), path = shortestPath((a)-[:knows*]-(b))`. An `OPTIONAL MATCH` takes two nodes that are both new or both matched earlier, and no other pattern. A start that is also an end raises Neo4j's error (`ExecutionFailed`) unless the bound starts at 0, as in `*0..8`, which gives a path of length 0. No path gives no row, and `OPTIONAL MATCH` gives a null.
- **The bounds.** `shortestPath()` takes a lower bound of 0 or 1, and any upper bound or none. It is not held to the 64 branches of a listed path, since the search does not list paths. It follows relationships that hold the whole key of both node tables under an enforced reference, which `CREATE REL TABLE` and foreign keys give. It never crosses a node that does not exist: a row written while foreign keys were off or deferred can refer to one, so the search looks each node up, as `apoc.algo.dijkstra` does. A pattern, also a variable-length one, trusts the reference and can match through such a row ([#1306](https://github.com/humemai/humemdb/issues/1306)). Each reference column must be declared with the type of the key it references: SQLite compares an integer with a text that looks like it by the column's affinity, which a search does not have, so over a column of another type `min(length(path))` lists the trails and `shortestPath()` is refused with this fix. A [condition on the relationships](#conditions-on-the-relationships-of-a-path) is applied while the path is searched. A test on a variable of an earlier clause, or on both ends when the ends are new, is not applied before the shortest path is chosen, so `shortestPath()` refuses it. With both ends matched earlier, such a test only keeps or drops the pair, and runs.
- Carrying the path itself through `WITH` and `allShortestPaths()` are still refused.

## Conditions on the relationships of a path

A variable-length pattern and `shortestPath()` can be limited to relationships that meet a condition. Write it as Neo4j does: `all(r IN relationships(p) WHERE ...)` or `none(...)` in the `WHERE` of the `MATCH`, or a property map on the relationship. It is applied to each relationship as the path is searched, so `shortestPath()` gives the shortest of the paths that meet it.

```python
facts = humemdb.connect(":memory:")
facts.cypher("CREATE NODE TABLE person(id INT64 PRIMARY KEY)")
facts.cypher("CREATE REL TABLE knows(FROM person TO person, valid_to INT64)")
facts.cypher(
    """
    CREATE (a:person {id: 1}), (b:person {id: 2}), (c:person {id: 3}),
           (a)-[:knows {valid_to: 2020}]->(b), (a)-[:knows]->(c), (c)-[:knows]->(b)
    """
)
for where in ("", "WHERE all(r IN relationships(p) WHERE r.valid_to IS NULL)"):
    result = facts.cypher(
        f"""
        MATCH p = shortestPath((a:person {{id: 1}})-[:knows*]->(b:person {{id: 2}}))
        {where}
        RETURN length(p) AS steps
        """
    )
    print(result.data())
result = facts.cypher(
    "MATCH (a:person {id: 1})-[:knows*1..3 {valid_to: $year}]->(b) RETURN b.id AS id",
    {"year": 2020},
)
print(result.data())
```

```text
[{'steps': 1}]
[{'steps': 2}]
[{'id': 2}]
```

- **Where it goes.** The condition is the whole `WHERE`, or is joined to the rest of it by `AND`. `p` is a path of the same `MATCH`. Several conditions all apply.
- **What it reads.** The relationship, values, and parameters. A map takes values and parameters too.
- **Types that disagree.** Where two relationship types of the pattern give a property that the condition reads different types, as `BOOL` and `INT64`, `all()` and `none()` over a path with an upper bound read its list, and a map, `shortestPath()`, and a path without an upper bound are refused.
- **How it runs.** As a test in each step of the search, which still finds the relationships of a node by their [traversal index](mapping.md#indexes-for-traversals). The condition itself needs no index.
- **Not supported.** A variable on a variable-length relationship (`-[r:knows*]->`): name the path instead. `any()`, `single()`, `NOT all(...)`, a condition under `OR`, and a condition that reads a node or another variable are not applied while a path is searched: `shortestPath()` and a path without an upper bound refuse them, and a path with an upper bound reads them from its list, as before.

## Minimum total cost

The fewest hops and the lowest total cost can be different routes. `CALL apoc.algo.dijkstra(a, b, types, property) YIELD weight` gives the lowest sum of a weight property along any path from `a` to `b`, by Neo4j's name for the procedure in APOC. It is one of the two APOC procedures that HumemDB accepts. It is there from 0.11.0.

```python
roads = humemdb.connect(":memory:")
roads.executescript(
    """
    CREATE TABLE city(id INTEGER PRIMARY KEY);
    CREATE TABLE road(
        src INTEGER REFERENCES city(id),
        dst INTEGER REFERENCES city(id),
        km REAL,
        PRIMARY KEY (src, dst)
    );
    INSERT INTO city VALUES (1), (2), (3);
    INSERT INTO road VALUES (1, 2, 9), (1, 3, 1), (3, 2, 1);
    """
)
result = roads.cypher(
    """
    MATCH (a:city {id: 1}), (b:city {id: 2})
    CALL apoc.algo.dijkstra(a, b, 'road>', 'km') YIELD weight
    RETURN weight
    """
)
print(result.data())
```

```text
[{'weight': 2.0}]
```

- **Arguments.** The start and the end are nodes of an earlier `MATCH`. The types are a string literal: `'road>'` follows a relationship, `'<road'` goes against it, `'road'` does both, and several are joined by `|`, as in `'road>|<ferry'`. The weight is the name of a property that every listed type has, in a column declared as a number or without a type. APOC's default weight and number of paths are refused, and so is `YIELD path`, which is not built yet ([#1179](https://github.com/humemai/humemdb/issues/1179)).
- **Result.** One row with `weight`, a float, or no row when no path leads to the end or a node is null. A start that is the end gives 0.0. There is no hop limit.
- **Weights.** Every relationship of a listed type needs a finite weight of 0 or more. A null, negative, infinite, text, or blob weight anywhere in a listed type fails the statement, also where no path goes, with a `SELECT` that finds the rows. APOC lets a negative weight into the sum, where the answer would not be a minimum.
- **How it runs.** A Dijkstra search on SQLite that reads the relationships out of one node at a time and does not list paths. It sees the writes of the open transaction, and an interrupt or a time limit stops it. It never runs on DuckDB. It is one search for each row, so many pairs cost that many searches.
- **Indexes.** Each step looks up the relationships by the column that refers to the node it leaves, so give that column an index (both columns for `'road'`); the key of `road` above serves `'road>'`. The check of the weights reads each listed table once for each statement, or three index lookups with an index on the weight.

The relationships are those that `shortestPath()` can follow: the whole key of both node tables under a reference the database enforces.

## PageRank and connected components

From 0.14.0. `CALL page_rank(types) YIELD node, rank` scores each node by the relationships that point to it, and `CALL weakly_connected_components(types) YIELD node, group_id` numbers the groups of nodes that relationships connect. The names and the columns are LadybugDB's. Where LadybugDB takes the name of a projected graph, HumemDB takes the relationship types, and reads the tables each time, so there is nothing to project and nothing stored.

```python
notes = humemdb.connect(":memory:")
notes.cypher("CREATE NODE TABLE note(title STRING, PRIMARY KEY (title))")
notes.cypher("CREATE REL TABLE cites(FROM note TO note)")
notes.cypher("UNWIND ['apples', 'bread', 'cider', 'dough', 'eggs'] AS t CREATE (:note {title: t})")
notes.cypher(
    """
    UNWIND [['bread', 'apples'], ['cider', 'apples'], ['dough', 'bread']] AS pair
    MATCH (a:note {title: pair[0]}), (b:note {title: pair[1]})
    CREATE (a)-[:cites]->(b)
    """
)
top = notes.cypher(
    """
    CALL page_rank('cites') YIELD node, rank
    RETURN node.title AS title, rank
    ORDER BY rank DESC, title LIMIT 3
    """
)
print([(row["title"], round(row["rank"], 3)) for row in top.data()])
groups = notes.cypher(
    """
    CALL weakly_connected_components('cites') YIELD node, group_id
    RETURN group_id, collect(node.title) AS titles
    ORDER BY group_id
    """
)
print(groups.data())
```

```text
[('apples', 0.414), ('bread', 0.224), ('cider', 0.121)]
[{'group_id': 0, 'titles': ['apples', 'bread', 'cider', 'dough']}, {'group_id': 1, 'titles': ['eggs']}]
```

- **Arguments.** One string literal with the relationship types, several joined by `|`, as in `'cites|mentions'`. Each relationship counts from its start to its end; `weakly_connected_components` ignores which way it points. A type that does not exist, a direction (`'cites>'`), and any option such as `dampingFactor` are refused.
- **Nodes.** Every node of every label at an end of a listed type, also one with no relationship. A relationship type that joins several pairs of labels brings them all.
- **`rank`.** PageRank with a damping factor of 0.85, until the scores change by less than 1e-10 in total. The scores add up to 1, a node that points nowhere gives its score to every node in equal parts, and each of several relationships between two nodes counts. These are the values of networkx's `pagerank`. Neo4j's and LadybugDB's stop after 20 rounds by default, and Neo4j's scores do not add up to 1, so expect other numbers there.
- **`group_id`.** An integer from 0, numbered in the order of the first node of each group, by label and then key. It can change when nodes or relationships change.
- **With the rest of the statement.** A call on its own needs no `YIELD`: it gives `node` and `rank` or `group_id`. `node` is a node like any other: `WHERE` after `YIELD`, a later `MATCH`, and `SET node.score = rank` work. A `WHERE` filters the rows and not the graph that is scored. After a `MATCH`, every row of it is paired with every node.
- **How it runs.** On SQLite, never on DuckDB, over the open transaction's view. The whole graph is read into memory for each call, and a time limit or an interrupt stops it. A row limit cuts the result and not the work. It has been tried on 1,000,000 nodes and about 10,000,000 relationships (two node labels, integer keys), where the process that loaded and ranked them peaked at about 420 MB.

The relationships are those that `shortestPath()` can follow: the whole key of both node tables under a reference the database enforces. A row that refers to a node that does not exist is left out. A node with NULL in its key, which SQLite allows in a key that is not an `INTEGER PRIMARY KEY`, fails the call, and so does a node table whose key has a vector index.

## Paths without an upper bound

`*`, `*0..`, and `*2..` follow a relationship as far as it goes. No relationship is used twice in one path, so the path ends on a cycle too; a node may repeat. Each distinct path is one row, and `*0..` includes the start node, as in Neo4j.

```python
result = conn.cypher(
    """
    MATCH path = (a:person {name: 'Ada'})-[:knows*0..]->(b:person)
    RETURN b.name AS name, length(path) AS steps ORDER BY steps
    """
)
print(result.data())
```

```text
[{'name': 'Ada', 'steps': 0}, {'name': 'Grace', 'steps': 1}, {'name': 'Alan', 'steps': 2}]
```

- **How it runs.** As one recursive query on SQLite that carries the relationships used so far. It is not held to the 64 branches of a bounded path, and it never runs on DuckDB. An interrupt stops it, as any read.
- **What it costs.** It lists paths, so it costs what they cost. On a tree or a chain that is one path for each node reached. On a graph with many cycles the number of paths grows exponentially, and `DISTINCT`, `count(DISTINCT ...)`, and `min(length(path))` over an undirected path do not make it cheaper: the paths are still walked. Give such a graph an upper bound. `shortestPath()`, and `min(length(path))` over a directed path between new ends, [search instead](#path-length-and-shortestpath) and do not list paths.
- **Beside other patterns.** SQLite may read all the paths again for each row beside them, so the cost can grow with the product of the two. An upper bound, as `*0..30`, avoids it. Where the schema says that a node has at most one relationship to go on by, as a comment has one parent, the paths are listed once instead and searched by the nodes they start and end at, and the cost grows with the paths and the rows. The schema says so with a foreign key column in the node's own table, as `comment.parent`, or with a `UNIQUE` or `PRIMARY KEY` on the column of a relationship table that refers to that node. A `PRIMARY KEY (src, dst)` does not say it. Every path without an upper bound in the statement has to be of this kind. The path has to follow one direction, over key columns that are all integers or all text of the default collation. It also has to be in a `MATCH` with no clause before it (in a `UNION`, of its part), and every path has to be read: not under a `LIMIT` that no aggregation (`count`, `sum`, `collect`) comes before, also when there is an `ORDER BY`, not in an `EXISTS { }` or `COUNT { }`, and not under a `min` or `max` that is the only aggregate and has no grouping. A read whose later tests leave no row can then cost one listing of the paths that it did not cost before.
- **Where it starts.** It starts from the nodes of one end that pass the `WHERE` and property map tests of that end alone, whichever end is narrower, so name an end in the same `MATCH`, as `{name: 'Ada'}` does above. A node that an earlier `WITH` carried narrows it too, where the carried rows are few (reached from a node looked up by its whole key or another unique column, or ending in a `LIMIT` of a number up to 100): the walk starts from the carried nodes only, whichever end of the path they are (an `=` test on the other end still wins), also in an `OPTIONAL MATCH`, and the earlier rows are computed once into a table that `explain` shows as `humemdb_rows1`. When neither end has its own test or a few carried rows, a single directed relationship to a neighbour looked up by a unique key in the same `MATCH` can narrow the starting nodes if they have a single integer or text key. The edge table needs an index starting with the neighbour column, matching key types with binary collation, and at most one edge per pair. This lookup never reverses the walk. For example, a tag with a unique `name` can limit the start of `(c:comment)-[:reply_of*]->(p:post)` through `(c)-[:has_tag]->(:tag {name: 'rare'})`. Otherwise it starts from every node of the label and the other patterns pick the rows afterwards, which is slow on a large table. That is so for more carried rows, for rows that came out of an earlier unbounded path or a search with no such `LIMIT`, for a node reached through several hops of the same `MATCH` or bound outside an `EXISTS { }`, after a search, and when a `MATCH` or `UNWIND` stands between the `ORDER BY` and the walk: an upper bound, as `*0..30`, then starts from the matched rows.
- **Conditions.** `all()` and `none()` over `relationships(path)`, and a property map, [apply to each relationship](#conditions-on-the-relationships-of-a-path). A variable on the relationship is not supported, as for a bounded path.

## Creating nodes

`CREATE` of nodes comes after any reading clauses, may create several nodes, and may end with a `RETURN`, which shows the tables after the writes. Each node is one row of its table, once for every row that the reading part gives. The statement is one transaction, or a part of the open [block](transactions.md): it leaves the graph that Neo4j would, or it fails and changes nothing.

```python
memory = humemdb.connect(":memory:")
memory.execute("CREATE TABLE memory(id INTEGER PRIMARY KEY, body TEXT NOT NULL, kind TEXT DEFAULT 'note')")
result = memory.cypher(
    "UNWIND $bodies AS body CREATE (m:memory {body: body}) RETURN m.id AS id, m.kind AS kind",
    bodies=["Likes tea", "Lives in Delft"],
)
print(result.data())
print(result.notices)
print(result.counters)
```

```text
[{'id': 1, 'kind': 'note'}, {'id': 2, 'kind': 'note'}]
["the column kind of the table memory takes its default 'note', a property that Neo4j would not set"]
Counters(nodes_created=2, nodes_deleted=0, relationships_created=0, relationships_deleted=0, properties_set=2)
```

| Rule | What happens otherwise |
|---|---|
| The labels are exactly the labels of one node table | refused, with the labels to write or the SQL that creates the table |
| Each property is a property of that table's mapping | refused, with the `ALTER TABLE ... ADD COLUMN` to run |
| Each value has the declared type of its property, and the statement fixes that type | refused: for example, write `toFloat($x)` for an integer in a float property |
| A value read under a key of a parameter's map (`row.id` after `UNWIND $rows AS row`, `$map.id`) has the declared type on every row; the check runs before the first write. A missing key is null | refused: a boolean for a string, an integer for a float (pass `2.0`), a date or a datetime, bytes for a property that is neither bytes nor a vector (a bytes property takes bytes and null alone under a key; bytes under a key: from 0.7.0), a key of a key (`row.a.b`), and the value projected first (`WITH row.id AS id`). A map as a value is Neo4j's `TypeError` |
| A property without a declared type takes integers, floats, strings, and bytes | refused, since a boolean or a list would read back as another type |
| A list goes into a property declared as JSON or as a [list](mapping.md#list-properties) (`STRING[]`): one simple type, no null, and of the declared type for a list | refused |
| A date or a datetime goes into a column of its type, in the [stored form](dates.md) (a datetime in UTC) | refused |
| `date()`, `datetime()`, `localdatetime()`, and `timestamp()` with no argument, in a read or a write: the statement reads the clock once, in UTC, so every use gets the same time. `datetime()` goes into a column declared `datetime` in the [stored form](dates.md), `date()` and `localdatetime()` into one of their type, and `timestamp()` (milliseconds since 1970) into an integer column (from 0.7.0: `date()`, `localdatetime()`, and any of the four in a read; also [`datetime({epochMillis: n})` and `datetime({epochSeconds: n})`](dates.md#a-datetime-from-a-number-since-1970)) | refused: another argument than [one string](dates.md#a-date-in-the-statement), [a date or datetime](dates.md#the-date-of-a-datetime), or that map (`read.temporal`, or `TypeError` for a number), and a column of another type, with the fix: declare the column |
| The key is given, or the table generates it (`INTEGER PRIMARY KEY` or a default) | refused |
| A null property is not written, so the column's default applies | the default is a property that Neo4j would not have, and a notice names it |
| A table's `ON CONFLICT` clause does not apply: a write that breaks a constraint fails | `IntegrityError` in Python, `ConstraintValidationFailed` in Rust |
| Every written row holds what was written, and no relationship that the statement does not create | a trigger or a column type that skips, changes, or adds to the row makes the statement fail with a refusal |

#### Bytes in a list or a map parameter

What the next paragraph says holds from 0.7.0. In 0.6.0, a key of a row or a map cannot write bytes, and a statement that matches bytes there is not refused: it finds no rows and says nothing. Pass bytes that you match on as a parameter of their own.

The rows of `UNWIND $rows`, another list or map parameter, or a node passed back may hold bytes or a float32 array, and a statement may write them as the value of a property from a key of a row or a map (`{hash: row.hash}`, `SET n.hash = row.hash`, `SET n += row`), not from a bare element of a list. It may not read or compare them there (a pattern of `MATCH` or `MERGE`, `WHERE`, `RETURN`, `WITH`, `ORDER BY`, a function): a list or a map is carried as JSON, which has no bytes, so the statement is refused (`read.params`). A key that the statement never reads may hold anything. Nor do `count(r)`, `r IS NULL`, `size($rows)`, and `WITH row AS x` read what a row holds; `count(DISTINCT r)`, `collect(r)`, and `RETURN r` do. To match on bytes, pass them as a parameter of their own (`{hash: $h}`), and run the statement once for each value.

A table's own triggers run, and the notices name them: what they do to other rows is not part of the statement. `Result.counters` in Python and `Rows::counters` in Rust count what a write changed as Neo4j does: nodes and relationships created and deleted, and properties set. It is `None` for a statement that is not a write.

A known limit: a `CREATE` costs more for each table that refers to the node's table. It asks each of them whether a row already names the new key, because another program can write such a row with foreign keys off, and the new node would start with a relationship that nobody created. SQLite ran 97 instructions for one `CREATE` with 1 such table, 258 with 10, 1,878 with 100, and 24,443 with 1,000, and 13 for the same SQL `INSERT` at any number. Instead of a table for each agent or topic, use one table with a column for it. An SQL `INSERT` does not make this check ([#950](https://github.com/humemai/humemdb/issues/950)).

Not built yet: reading or changing what the same statement creates, unless a [`WITH` comes between](#going-on-after-a-write).

## Creating relationships

A `CREATE` pattern may hold relationships, each with one type and a direction, between nodes that the reading clauses bind and nodes that the statement creates. The type and the tables of the two nodes pick one relationship of the mapping. A relationship of an edge table is a new row. A relationship over a foreign key fills the column of the row at its start; where that row is a new node, the column goes into the node's insert, so a `NOT NULL` column works.

```python
memory = humemdb.connect(":memory:")
memory.execute("CREATE TABLE user(id TEXT PRIMARY KEY)")
memory.execute("CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT)")
memory.execute(
    "CREATE TABLE memory(id INTEGER PRIMARY KEY, text TEXT, "
    "about_id INTEGER NOT NULL REFERENCES topic(id))"
)
memory.execute(
    "CREATE TABLE remembers(user TEXT REFERENCES user(id), "
    "memory INTEGER REFERENCES memory(id), PRIMARY KEY (user, memory))"
)
memory.execute("INSERT INTO user VALUES ('u1')")
memory.execute("INSERT INTO topic VALUES (1, 'travel')")
result = memory.cypher(
    "MATCH (u:user {id: $user}), (t:topic {name: $topic}) "
    "CREATE (m:memory {text: $text})-[:about_id]->(t) "
    "CREATE (u)-[:remembers]->(m) RETURN m.id AS id",
    user="u1",
    topic="travel",
    text="Flies to Lisbon in May",
)
print(result.data())
print(memory.execute("SELECT * FROM remembers").fetchall())
```

```text
[{'id': 1}]
[('u1', 1)]
```

| Rule | What happens otherwise |
|---|---|
| Each end is a node of one table, and exactly one relationship of the type goes from the table of the start to the table of the end | refused, with the types between the two tables |
| Both ends are there on every row | `DataError` in Python, `ArgumentError` in Rust, as in Neo4j, and nothing is written |
| The properties of a relationship are columns of its edge table, with the value rules of nodes. A foreign key holds none | refused |
| A foreign key holds one relationship for each row at its start: its column is empty before | refused, where Neo4j would add a second relationship |
| An edge table whose key or unique constraint allows one relationship for each pair, or each node, has none there yet | refused, where Neo4j would add a second one |
| A `NOT NULL` foreign key of a new node: the node at its other end is bound, or created in an earlier pattern or the same `CREATE` | refused |
| A column that a relationship over a foreign key fills, and that is also a property of the node, shows as that property | a notice names it |
| Every created relationship is read back as one relationship between its two nodes, and no other row refers to a new node | refused: a trigger or a column that is not unique changed it |


## Fields of a JSON column

Where a text column of a node or relationship holds a JSON object, `n.column.field` reads a field of it, also deeper (`n.column.address.city`), with no statement to declare it. It gives what SQL `column ->> 'field'` gives, with the JSON type kept: a number, a boolean, a string, a list, or a map. A missing key and a null column are null. Text that is not a JSON object is an error that names the column. `n.column` alone is still the text.

```python
db = humemdb.connect(":memory:")
db.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, profile TEXT)")
db.execute("""INSERT INTO person VALUES (1, '{"city":"Delft"}')""")
print(db.cypher("MATCH (p:person) WHERE p.profile.city = 'Delft' RETURN p.profile.city AS city").data())
```

```text
[{'city': 'Delft'}]
```

A `WHERE` comparison with `=`, `<`, `<=`, `>`, or `>=` can use an expression index, which [`advise()`](data-models.md#which-index-is-missing) suggests. Where the variable can be of several tables, after `WITH DISTINCT`, or in an `OPTIONAL MATCH`, the filter uses no such index. Such a search reads only the rows the index finds, so it can pass over a row that holds other text instead of raising. These reads run on SQLite. Cypher does not write a field: use SQL `json_set` or `json_remove`.

## SET and REMOVE

`SET` and `REMOVE` change the properties of nodes, and of relationships that an edge table holds, that the reading clauses bind. Clauses and items run in the order written, row by row, and a value reads the properties as they are at that moment. Each write changes one row and is read back; the statement is one transaction, as for `CREATE`.

```python
memory = humemdb.connect(":memory:")
memory.execute("CREATE TABLE memory(id INTEGER PRIMARY KEY, body TEXT, uses INTEGER)")
memory.execute("INSERT INTO memory VALUES (1, 'Likes tea', 0), (2, 'Lives in Delft', 0)")
result = memory.cypher(
    "UNWIND $rows AS row MATCH (m:memory {id: row.id}) "
    "SET m.uses = m.uses + 1, m += row RETURN m.body AS body, m.uses AS uses",
    rows=[{"id": 1, "body": "Likes green tea"}],
)
print(result.data())
```

```text
[{'body': 'Likes green tea', 'uses': 1}]
```

| Form | What it does |
|---|---|
| `SET n.p = value` | writes the column; null removes the property |
| `SET n += map` | writes the keys the map holds; a null removes its property; other properties stay |
| `SET n = map` | as `+=`, and every other mapped property is removed. The key and relationship columns have to be in the map, unchanged |
| `REMOVE n.p` | sets the column to null; a property the mapping does not have does nothing, with a notice |

A map is written out (`{p: $value}`), a parameter (`$map`), a row of `UNWIND $rows AS row`, or one key of either (`row.properties`).

| Rule | What happens otherwise |
|---|---|
| The value rules of `CREATE` hold: the declared type, and a type that the statement fixes | refused; an integer in a float property names `toFloat()` |
| A key of a map that is no property of the table is null | refused, with the `ALTER TABLE ... ADD COLUMN` to run |
| The key, relationship columns, generated columns, and columns that a foreign key references are not changed | refused: delete the row and create it again |
| The result does not depend on the order of the rows: no row reads a property that another row writes, and two rows write one property of one node only from the same values | refused: keep one row for each node, or split the statement |
| The node is matched on one table with a key of one column; a relationship on one edge table with such a key | refused |
| A table's `ON CONFLICT` clause does not apply, and what was written is read back | a broken constraint fails the statement; a trigger that skips or changes the write is a refusal |
| A target that is null (`OPTIONAL MATCH` without a match) | nothing happens |

`SET n:Label` and `REMOVE n:Label` are refused, since the label is the table.

## Going on after a write

A statement may go on after it writes: end the writes with a `WITH`, then `MATCH`, `UNWIND`, and write again, or only read. A common form makes a node and links it to one that exists:

```python
memory = humemdb.connect(":memory:")
memory.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
memory.execute(
    "CREATE TABLE knows(source INTEGER REFERENCES person(id), "
    "target INTEGER REFERENCES person(id), PRIMARY KEY (source, target))"
)
memory.execute("INSERT INTO person(name) VALUES ('b')")
result = memory.cypher(
    "MERGE (a:person {name: 'a'}) WITH a MATCH (b:person {name: 'b'}) "
    "MERGE (a)-[:knows]->(b) RETURN a.name AS a, b.name AS b"
)
print(result.data())
print(result.counters.nodes_created, result.counters.relationships_created)
```

```text
[{'a': 'a', 'b': 'b'}]
1 1
```

| Rule | |
|---|---|
| A clause after a `WITH` reads everything that was written before it, for every row, as in Neo4j | rows stay as they are: a duplicate stays, a null stays null, and no row means that the later part does nothing |
| The statement is one transaction | an error in a later part leaves nothing of the earlier ones |
| Counters add up over the parts, and `RETURN` follows the rules of a write for what it reads | |
| A `WITH` after a write passes on a node of one table (its key may have several columns), a relationship of one edge table with a key of one column, `row` itself from `UNWIND $rows AS row`, and booleans, numbers, strings, bytes, and lists of them, where the type is known from a column or a literal | refused: a date, a vector, a path, a map that the statement built, and a value of unknown type, such as `row.name` or a JSON key (pass `row` or the node on and read the value later). A parameter passes where the value given for it is a boolean, a number, a string, bytes, or a list of those; a map or a date is refused (name the parameter again later). A node whose table's key nothing keeps unique is refused too; a relationship whose ends or pattern a later part reads |
| A `WITH` after a write only passes rows on, also where nothing is written after it | refused: an aggregate, `DISTINCT`, `ORDER BY`, `SKIP`, `LIMIT`, or `WHERE` there; put them in `RETURN` where no `WITH` is needed |
| `DELETE` in the last part | runs. Refused before a `WITH` that the statement goes on after |

What is refused says to split the statement: send the parts one after the other in a [transaction block](transactions.md).

## DELETE and DETACH DELETE

`DELETE` removes the nodes and relationships that the reading clauses bind, and `DETACH DELETE` also removes every relationship of a node it deletes. A relationship of an edge table is a row, which is deleted. A relationship over a foreign key is a column, which becomes null. The `DELETE` clauses end the writes of a statement.

```python
memory = humemdb.connect(":memory:")
memory.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
memory.execute(
    "CREATE TABLE knows(a INTEGER REFERENCES person(id), "
    "b INTEGER REFERENCES person(id), PRIMARY KEY (a, b))"
)
memory.execute("INSERT INTO person VALUES (1, 'Ada'), (2, 'Alan')")
memory.execute("INSERT INTO knows VALUES (1, 2)")
try:
    memory.cypher("MATCH (p:person {id: 1}) DELETE p")
except humemdb.IntegrityError as error:
    print(error.neo4j_code)
result = memory.cypher("MATCH (p:person {id: 1}) DETACH DELETE p RETURN count(p) AS gone")
print(result.data())
print(memory.execute("SELECT count(*) FROM knows").fetchall())
```

```text
Neo.ClientError.Schema.ConstraintValidationFailed
[{'gone': 1}]
[(0,)]
```

| Rule | What happens otherwise |
|---|---|
| Each target is a variable that a `MATCH` binds to a node or a relationship; null removes nothing | refused |
| A deleted node keeps no relationship, its own foreign key too. The relationships may go in the same clause or a later one | `IntegrityError` in Python, `ConstraintValidationFailed` in Rust. Neo4j checks this at the commit, so in a [block](transactions.md) it lets a later statement delete them; HumemDB checks at the end of each statement, and in a block it refuses |
| What is deleted twice, or by two rows, is deleted and counted once | |
| After a `DELETE` come only more `DELETE` clauses and a `RETURN`, which reads a deleted variable inside `count()` only | refused |
| A foreign key column that is `NOT NULL` is emptied only where the statement deletes its row too | refused |
| A column that a relationship over a foreign key fills, and that is also a property of the node, reads as null afterwards | a notice names it |
| An `ON DELETE` action never changes a table of the graph beyond what the statement names | refused before anything runs, naming the foreign key |
| An `ON DELETE` action on a table outside the graph runs, as do the table's own triggers | notices name them |
| Each statement of the write changes exactly the rows it should, and none of them comes back; no row is left that refers to a deleted node | refused, with the table to check |

## MERGE of a node

`MERGE` of a node finds the one row that holds the values of its pattern, or inserts it. The pattern names exactly a primary key or a unique constraint of the table, so there is never more than one such row. Rows run in turn: a later one finds what an earlier one inserted.

```python
memory = humemdb.connect(":memory:")
memory.execute("CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT, uses INTEGER)")
memory.cypher("CREATE CONSTRAINT topic_name IF NOT EXISTS FOR (t:topic) REQUIRE t.name IS UNIQUE")
upsert = (
    "UNWIND $names AS name MERGE (t:topic {name: name}) "
    "ON CREATE SET t.uses = 1 ON MATCH SET t.uses = t.uses + 1 "
    "RETURN name, t.uses AS uses"
)
print(memory.cypher(upsert, names=["tea", "travel", "tea"]).data())
print(memory.cypher(upsert, names=["tea"]).data())
```

```text
[{'name': 'tea', 'uses': 2}, {'name': 'travel', 'uses': 1}, {'name': 'tea', 'uses': 2}]
[{'name': 'tea', 'uses': 3}]
```

| Rule | What happens otherwise |
|---|---|
| The pattern is one node with the labels of one node table, and its properties are exactly a primary key or a unique constraint of that table (not a partial index, nor one on an expression) | refused, with the `CREATE CONSTRAINT` to run, or the key to merge on |
| The key of the table is one column | refused |
| No property of the pattern is null | `ProgrammingError` in Python, `SemanticError` in Rust, as in Neo4j, and nothing is written |
| A property of the pattern is not JSON, and a stored date or datetime is in the [stored form](dates.md) | refused |
| A value is compared exactly, with its type. Where the constraint takes two values for one that Cypher tells apart (`COLLATE NOCASE` or `RTRIM`, another stored type), the value as stored is found, and another one is refused | refused: Neo4j would create a second node, which the table cannot hold |
| `ON CREATE SET` writes property by property, goes into the insert with the pattern, and reads a property of the new node as Neo4j does: what the pattern or an earlier item gave it, else null | a map, a property of the pattern, or another variable is refused |
| `ON MATCH SET` takes what [`SET`](#set-and-remove) takes, on the node of the `MERGE`, with the same rules. A value that it reads from a row is checked on every row before the first write, also on a row that only creates its node: one wrong value refuses the whole statement, and nothing is written | refused |
| An inserted row has a value for every `NOT NULL` column without a default. A later `SET` cannot give it | refused: give the value in `ON CREATE SET` |
| The rows that merge one node give the same values to `ON MATCH SET`, and, where the node is new, to `ON CREATE SET` | refused, since nothing fixes the order of the rows |
| `ON MATCH SET` that changes a property of the pattern, or reads another node of the same table | refused for more than one row, and for the read always |
| A key that the table generates, and a column default, are properties of the new node, which Neo4j would not have | the key shows as a property, and a notice names a default |
| The inserted row holds what was written and no relationship | refused: a trigger or a column type that skips, changes, or adds to the row |
| `DELETE` in the same statement, and a later `CREATE` or `MERGE` that reads the merged node | refused: send a statement for each, in one transaction block |
| A later `SET`, `CREATE` of a relationship, [`MERGE` of a relationship](#merge-of-a-relationship), and `RETURN` read the merged node | they run after it, with its key |

Two writers cannot both create one node. A write takes the write lock of the file before it reads, so the second writer waits for the first and then finds its row (or fails as busy after 5 seconds, with nothing written). The unique constraint keeps plain SQL writers from adding a second row too.

## MERGE of a relationship

`MERGE` of a relationship finds the relationship of a type between two nodes that are bound before, with the values of its pattern, or makes it as [`CREATE`](#creating-relationships) does. The two ends are written as variables, with no label and no property: a `MATCH` binds them, or a `CREATE` or a `MERGE` of a node before it.

```python
memory = humemdb.connect(":memory:")
memory.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
memory.execute(
    "CREATE TABLE knows(a INTEGER REFERENCES person(id), b INTEGER REFERENCES person(id), "
    "since INTEGER, PRIMARY KEY (a, b))"
)
memory.execute("INSERT INTO person VALUES (1, 'Ada'), (2, 'Alan')")
for _ in range(3):
    memory.cypher(
        "MATCH (a:person {id: 1}), (b:person {id: 2}) "
        "MERGE (a)-[r:knows {since: $since}]->(b)",
        since=2020,
    )
print(memory.execute("SELECT a, b, since FROM knows").fetchall())
```

```text
[(1, 2, 2020)]
```

| Rule | What happens otherwise |
|---|---|
| The pattern is one relationship of one type with a direction, between two variables that are bound to nodes of one table each | refused: `MERGE` the nodes first, and write the direction |
| An edge table has the relationship as a row, and a foreign key as its column in the row at the start. A foreign key that holds a relationship to another node adds none, and a foreign key holds no property, so it takes no `ON CREATE SET` and no `ON MATCH SET` | refused, where Neo4j would add a second relationship |
| The pattern's values are compared as those of a [node](#merge-of-a-node). The row that matches is the relationship between the two nodes of that row; where a table holds more than one, Neo4j binds each of them | refused |
| A null end | `DataError` in Python, `ArgumentError` in Rust, as in Neo4j, and nothing is written |
| A null in the pattern | `ProgrammingError` in Python, `SemanticError` in Rust, and nothing is written |
| `ON CREATE SET` and `ON MATCH SET` work as for a node, on the relationship. An edge table whose key or unique constraint allows one relationship for each pair, or each node, has none there with other values | refused |
| A key that the table generates and a column default show as properties of the new relationship, as for a node | a notice names a default |
| The relationship that was made is one relationship between the two nodes, with what was written | refused: a trigger or a column that is not unique changed it |

Two writers cannot both make one relationship, for the reason that they cannot both create one node.

## The schema, with apoc.meta.data

LlamaIndex reads the schema of a graph with `CALL apoc.meta.data`, by the name APOC gives the procedure. HumemDB answers it from the [mapping](mapping.md) and the column types, so it reads no rows of your tables. It is there from 0.11.0.

```python
library = humemdb.connect(":memory:")
library.executescript(
    """
    CREATE TABLE author(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE book(id INTEGER PRIMARY KEY, title TEXT);
    CREATE TABLE wrote(
        author_id INTEGER REFERENCES author(id),
        book_id INTEGER REFERENCES book(id),
        year INTEGER,
        PRIMARY KEY (author_id, book_id)
    );
    """
)
result = library.cypher(
    """
    CALL apoc.meta.data() YIELD label, other, elementType, type, property
    RETURN elementType, label, property, type, other
    """
)
for row in result.data():
    print(*row.values())
```

```text
node author id INTEGER []
node author name STRING []
node author wrote RELATIONSHIP ['book']
node book id INTEGER []
node book title STRING []
relationship wrote year INTEGER []
```

| row | `label` | `property` | `type` | `elementType` | `other` |
|---|---|---|---|---|---|
| a property of a node | a label of the node | the property | its type | `node` | `[]` |
| a relationship from a label | the label it starts at | the relationship type | `RELATIONSHIP` | `node` | the labels it ends at |
| a property of a relationship | the type | the property | its type | `relationship` | `[]` |

- **Order.** By `elementType`, then `label`, then `property`, each in byte order. Where a label has a property and a relationship type of one name, the property comes first. Two calls give the same rows in the same order.
- **Merged rows.** Tables that share a label, or a relationship type, give one row for each name. Where their columns differ in type, the type is `ANY`, and `other` holds the end labels of all of them.
- **Types.** `INTEGER`, `FLOAT`, `STRING`, `BOOLEAN`, `DATE`, `DATE_TIME` (a datetime in UTC), `LOCAL_DATE_TIME`, `POINT`, `LIST` (a vector, or bytes), and `ANY` (a JSON column, or a column with no type). A type comes from the mapping, so a `DATE` column of a table made with `CREATE TABLE` is a `FLOAT` ([dates, lists, and other types](mapping.md#dates-lists-and-other-types)).
- **Differences from Neo4j.** Neo4j lists what the data holds. Here a property or a relationship type with no rows is listed too.
- **Yield and config.** `YIELD` takes `label`, `other`, `elementType`, `type`, and `property`; APOC's other columns, such as `count`, are refused, so a `YIELD` is needed. The config takes `sample` and `maxRels`, which have nothing to sample here, and any other key is refused. In a map written in the statement, each is a number or a parameter.

It only reads: `read_cypher`, a read-only transaction, and the read token of the [server](server.md) run it.

## Explain

`explain` shows what a statement would do and runs nothing: Python `conn.explain(query, **parameters)` returns a dict, and Rust `Database::explain` an `Explain`. It holds the `access` (`read`, `write`, or `schema`), the parameters, the columns with their types, and the steps in the order they run, each with its `kind`, the `tables` that a write changes, its SQL, and the parameters that SQL binds. A parameter's value is used for its type only, and it never reaches the SQL. The `notices` are the ones that the result would carry and that are known before the statement runs. For a delete they name the `ON DELETE` actions of tables outside the graph that the delete may start, whose work is not part of the statement. The `searches` name each full-text index the statement reads and the tokenizer the catalog records for it, one line each, such as `fulltext index notes_text (tokenizer porter unicode61)`: an index made before `porter unicode61` became the default keeps its old tokenizer, which is why `run` can match `running` on one index and not on another.

```python
shop = humemdb.connect(":memory:")
shop.executescript(
    """
    CREATE TABLE town(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE log(town INTEGER REFERENCES town(id) ON DELETE CASCADE);
    """
)
plan = shop.explain("MATCH (t:town {id: $id}) DETACH DELETE t", id=1)
print(plan["access"], plan["parameters"])
print([t for step in plan["steps"] if step["kind"] == "delete" for t in step["tables"]])
print(plan["notices"])
```

```text
write ['id']
['town']
['the foreign key of the table log (town) has ON DELETE CASCADE, which may run with this write: its work is not part of the statement']
```

A statement that cannot run is refused by `explain` as it is by `cypher`.

## Names nobody declared

A write that uses a label, relationship type, or property that has no table or column is refused. In the plain cases the message gives the statements to run before the refused one:

| The statement writes, with `CREATE`, `MERGE`, or `SET` | The message gives |
|---|---|
| a new label, one per node | `CREATE NODE TABLE`, and the uniqueness constraint that a `MERGE` needs |
| a new relationship type between one pair of labels | `CREATE REL TABLE` |
| a new property of a table that `CREATE NODE TABLE` or `CREATE REL TABLE` made | `ALTER TABLE ... ADD` |

The names are plain words (letters, digits, and `_`, not a word of these statements such as `primary` or `column`) and the values are literals, which give the types. Anything else gets no statement: the message says what is missing, and you declare it yourself ([declare a graph](mapping.md)). That includes a clause such as `WITH` or `UNWIND`, a parameter or an expression as a value, a map in `SET`, `id` given by some nodes of a label and not by others, a second pair of labels for a relationship type, and a table that was made in SQL.

## Values of unknown type, lists, and nodes in lists

From 0.11.0, a node with a binary key has the same `id()` and `elementId()` whether a pattern names its label or matches several tables. A BLOB key such as `x'FF00'` stays distinct from the text `'FF00'`. Treat these IDs as opaque and compare them within the same transaction.

A value that the statement gives no type (a key of a map or of a parameter, an element of a list, the result of a `CASE` or `coalesce()` over values of two types) keeps its own type, as Neo4j has it. A stored `true` is not `1`, the text `'3'` is not the number 3, and a list is not text. The rule is the same for every operator, whether the value is written in the statement, sent as a parameter, read from a map, or taken from a list.

| Written as | Answer |
|---|---|
| `p.id = r.id` where `r.id` is `'3'`, or `true`, and `p.id` is a column of integers | false (`<>` is true), so no row is found, changed, or deleted; `3.0` is the number 3 |
| `p.age > $m.x` where `x` is `'35'` | null: a text is not ordered against a number |
| `CASE p.id WHEN $m.x THEN ...` | the same comparison as `=` |
| `CASE WHEN c THEN 0 ELSE 'keep' END` | a value of either type: `= 'keep'`, `<> 'keep'`, `IN`, and the result use the type of the branch that was taken |
| `x IN list` where `list` is null (a missing key, `split(null, ',')`, `labels(c)` of a null `c`) | null, so `NOT x IN list` keeps no row. An empty list gives false |
| `UNWIND $l AS x` and `size($l)` where `l` is null | no row, and null |

A node or relationship that a list, a `collect()`, or an `UNWIND` of a list holds (other than [right after its `collect()`](#nodes-from-collect-and-unwind)) is the same as the node that a pattern matched when its label (or type) and its key are the same, whatever its other properties are. That holds for `=`, `<>`, `IN`, `any`, `all`, `none`, and `single`, for `list[0]`, `head()`, and `last()`, and for `collect(DISTINCT n)`:

```python
people = humemdb.connect(":memory:")
people.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
people.execute("INSERT INTO person VALUES (1, 'Ada'), (2, 'Grace'), (3, 'Alan'), (4, 'Edsger')")
people.cypher(
    """
    MATCH (p:person) WHERE p.id < 3 WITH collect(p) AS keep
    MATCH (q:person) WHERE NOT q IN keep
    DETACH DELETE q
    """
)
print(people.cypher("MATCH (p:person) RETURN p.name AS name ORDER BY name").data())
```

```text
[{'name': 'Ada'}, {'name': 'Grace'}]
```

That deletes the nodes that are not in `keep`. The key is read from the node's key properties, so a node over several tables, a node whose key column is no property, and a relationship over a foreign key are refused with the fix (compare `id()`, as in `id(q) IN collect(id(p))`), and so is a node compared with a value of unknown type.

## Reads that differ from Neo4j (#821)

A value of unknown type keeps its type in every operator, so these read as Neo4j reads them:

| Written as | Answer |
|---|---|
| `RETURN $m.x` and `WITH`, `collect()`, `head()`, `[0]`, `coalesce()` of it | the value comes back as it went in: `true` is no `1`, `'3'` is no `3`, `1.0` is no `1` |
| `DISTINCT` and `=` over values of two types | `1`, `'1'`, `true` are three values |
| `WHERE x`, `CASE WHEN x`, `AND`, `OR`, `XOR`, `NOT`, and the condition of `all()` or of a list comprehension, where `x` is a value from a map, a list, or a property that tables give different types (from 0.14.0) | a boolean or null; any other value is a `TypeError`, so compare it, as in `WHERE x = 1` |
| `min()`, `max()` over values of several types (from 0.14.0 for such values) | Neo4j's order between types: maps, lists, strings, booleans, numbers. `min()` of `true` and `1` is `true` |
| `[1, 2] = [1.0, 2]`, `{a: 1} = {a: 1.0}` | true; a null element gives null unless another element already differs. An integer beside a real compares exactly: `[9007199254740993] = [9007199254740992.0]` is false |
| `'a' + true`, `'a' + $m.b` where `b` is `true` | `'atrue'`, however the boolean is held; `true + 1` is a `SyntaxError` when the types are known, and a `TypeError` when the value comes from a map or a list |
| `x STARTS WITH 1`, `ENDS WITH`, `CONTAINS` over a non-text value | null |
| `-x`, `x - y`, `x * y`, `x / y`, `x % y`, `x ^ y` where a value from a map or a list is no number | `TypeError`, as in Neo4j; with the types known it is a `SyntaxError` |
| `sum()`, `avg()` over a text | `TypeError` |
| `toInteger(text)`, `toFloat(text)` | what Neo4j reads: `' 42 '`, `'+5'`, `'1e3'`, `'0x1A'`, `'1.'`, `'.5'` are numbers (`toInteger('42.9')` is 42), `'12abc'`, `''`, `'NaN'` for an integer are null; a text outside the integers is a `TypeError` |
| `toInteger(list)`, `toFloat(map)`, `toInteger(node)` | `TypeError` |
| `type(r)` and `labels(n)` of an item of a list, as in `[r IN relationships(p) \| type(r)]` or `labels(collect(n)[0])` (from 0.14.0) | the type or the labels, and null for null. An item of another kind is a `TypeError`, or a `SyntaxError` when the types show it before the query runs |
| `toString()`, `toUpper()`, `toLower()`, `trim()`, `ltrim()`, `rtrim()`, and `+` over a node or a relationship from a list of mixed values (from 0.14.0) | `TypeError`. `+` with a null gives null. `+` also refuses one beside a list that is itself an item of a list, where Neo4j appends to that list |
| `toString(list)`, `size(5)`, `size(node)`, `size(map)`, `head('x')`, `head(node)`, `last(map)`, `abs(list)` | `SyntaxError` |
| `UNWIND $x AS y` where `x` is no list | one row holding `x` |
| `size('a\u0000b')` and a text literal with a NUL | 3, the NUL is a character |

Refused with a message that says how to write it: `coalesce()` or `CASE` with a node or a relationship in a branch (read the property in each branch; `IS NULL` and `count()` of it work, and so does `count(DISTINCT ...)` of nodes from one table), `min()` and `max()` over nodes, a part of a date other than `.year`, `.month`, and `.day` (these three: from 0.7.0), `toFloat()` of a text that reads as `NaN` or an infinity (`'NaN'`, `'Infinity'`, `'1e400'`: SQLite cannot hold them), and a text that Neo4j reads as a number by a rule that is not copied here: underscores (`'1_000'`), digits of another script, and an `0o` octal prefix (strip them in the host).

## What is refused

A feature that is not supported fails before anything runs, with `NotSupportedError` in Python and `Error::Refused` in Rust. The message holds the id of the feature in the support matrix and, where there is one, the fix.

HumemDB counts one branch for each length and each combination of relationship types, directions, and tables. It refuses a `MATCH` with more than 64 branches. A single unfiltered `MATCH` on a long named path can share one recursive SQLite query across lengths when it follows a single directed relationship type with an integer row ID. The branch limit still applies. SQLite also joins at most 64 tables in one `SELECT`. When a branch needs more, HumemDB reports `read.match.too_many_tables`. Without a direction the branches double with each hop, so `-[:knows*1..5]-` runs and `-[:knows*1..6]-` does not.

```python
for hops in (10, 100):
    query = f"MATCH (a:person {{id: 1}})-[:knows*1..{hops}]->(b:person) RETURN b.name"
    try:
        print(hops, "runs:", len(conn.cypher(query)), "rows")
    except humemdb.NotSupportedError as error:
        print(hops, "refused:", str(error).partition(")")[0].partition("(")[2])
```

```text
10 runs: 2 rows
100 refused: read.var_length.too_many_branches
```

Each of these statements is refused, with the id shown:

```python
for query in [
    "MATCH (a:person), (b:person) MERGE (a)-[:knows]-(b)",
    "MATCH (p:person) SET p:Admin",
    "MATCH p = (a:person)-[:knows*]->(b:person) RETURN p",
    "RETURN any(x IN [1, 2]) AS found",
    "RETURN reduce(s = 0, x IN [1, 2] | s + x) AS total",
    "MATCH (p:person) RETURN COUNT { MATCH (p)-[:knows]->(f) RETURN f }",
    "MATCH (p:person) WHERE p.name =~ 'A.*' RETURN p.name",
    "RETURN time() AS now",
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
write.merge.rel | MATCH (a:person), (b:person) MERGE (a)-[:knows]-(b)
write.set.label | MATCH (p:person) SET p:Admin
read.named_path | MATCH p = (a:person)-[:knows*]->(b:person) RETURN p
read.quantifier | RETURN any(x IN [1, 2]) AS found
read.reduce | RETURN reduce(s = 0, x IN [1, 2] | s + x) AS total
ext.count_subquery | MATCH (p:person) RETURN COUNT { MATCH (p)-[:knows]->(f) RETURN f }
read.where.regex | MATCH (p:person) WHERE p.name =~ 'A.*' RETURN p.name
read.temporal | RETURN time() AS now
read.call | CALL db.labels()
schema.show | SHOW INDEXES
```

Not supported today:

- **Writes other than `CREATE` of [nodes](#creating-nodes) and [relationships](#creating-relationships), [`MERGE`](#merge-of-a-node), [`SET` and `REMOVE`](#set-and-remove), and [`DELETE` and `DETACH DELETE`](#delete-and-detach-delete)**: `MERGE` of a longer pattern, or an undirected one. Write with SQL, in the [same transaction](transactions.md) if you like.
- A variable on a variable-length relationship (`-[r:KNOWS*1..3]->`), `allShortestPaths`, and returning a whole path or its lists for an unbounded walk or shortest path
- Pattern comprehensions, and `reduce`
- `all`, `any`, `none`, and `single` with no `WHERE`. With one they work (`any(x IN list WHERE ...)`), over a list such as `[1, 2]`, a parameter, `collect()`, or `split()`
- Subqueries other than [a read with `CALL`](#read-subqueries), `COLLECT { }` subqueries, `EXISTS { }` and `COUNT { }` with more than [a pattern and a `WHERE`](#exists-and-count), and regular expressions with `=~`
- A `UNION` with a part that writes ([what a `UNION` takes](#union-and-union-all))
- Times of day without a date (`time()`, `localtime()`), time zones by name, temporal values built from a map (`date({year: 2026})`; `datetime({epochMillis: n})` and `datetime({epochSeconds: n})` are [built](dates.md#a-datetime-from-a-number-since-1970)), `truncate()`, and a duration as a value of its own, returned or stored. What is built is in [dates and datetimes](dates.md)
- Point values
- `CALL` of any procedure other than the two search procedures below, [`apoc.algo.dijkstra`](#minimum-total-cost), [`apoc.meta.data`](#the-schema-with-apocmetadata), and [`page_rank` and `weakly_connected_components`](#pagerank-and-connected-components), and every other APOC or GDS procedure
- `SHOW INDEXES` and `SHOW CONSTRAINTS`

A statement that is wrong, and not only unsupported, raises `ProgrammingError`, for example a syntax error or a missing parameter. A relationship needs a dash on both sides, as in Neo4j: `(a)>(b)`, `(a)->(b)`, `(a)-(b)` and `(a)-[r]>(b)` are syntax errors that name the place of the missing dash (#679).

```python
try:
    conn.cypher("MATCH (p:person) WHERE p.id = $id RETURN p.name")
except humemdb.ProgrammingError as error:
    print(error)
```

```text
Neo.ClientError.Statement.ParameterMissing: expected parameter $id
```

## Indexes and constraints

`CREATE INDEX ... IF NOT EXISTS` and a uniqueness constraint on a property of a mapped label compile to SQLite indexes. The other constraints of Neo4j on a node label (`IS NODE KEY`, `IS NOT NULL`, `IS :: TYPE`) declare the graph schema: on a label that no table carries they make its node table, see [Declaring a graph in graph terms](mapping.md#declaring-a-graph-in-graph-terms), and a uniqueness constraint takes no `IF NOT EXISTS` there. `DROP INDEX` and `DROP CONSTRAINT` drop what HumemDB created. An ordinary index that you created in SQL is yours: drop it in SQL. SQL's `DROP INDEX` drops a vector or a full-text index too.

The indexes of a traversal are another matter: `CREATE REL TABLE` makes them, and `DROP INDEX` can drop one by its name (`humemdb_traversal_<table>_<columns>`), see [Indexes for traversals](mapping.md#indexes-for-traversals).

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
not supported yet (schema.drop.user): HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL
```

## Keyword and vector search

A full-text index is an FTS5 table, and a vector index is a graph in ordinary SQLite tables, which HumemDB searches in place of reading every row once a table is large ([exact or approximate](#exact-or-approximate)). A full-text index covers one node table and a vector index covers one node table or, with the relationship syntax of [A vector index on relationships](#a-vector-index-on-relationships), one edge table; each needs a key of one column, of any type, and triggers keep it in step with the table. A vector is a BLOB of `dimensions × 4` bytes, packed 32-bit floats (little-endian, finite values), or in an index of [float16 vectors](#half-size-vectors-float16) about half of that. In Cypher it is a list: `SET n.embedding = $list` or `CREATE (:doc {embedding: [0.1, 0.9]})` on a property that a vector index covers stores the blob, and reading the property gives the list back, so a Cypher user never sees the bytes. In SQL, bind a blob or call `vector_from_json('[0.1, 0.9]')`. A write of the wrong length, or of a value that is not finite, is refused with the fix, in Cypher and by the index triggers in SQL. There is no JSON storage form: a text value in a vector column is refused. You search with the procedures named as in Neo4j. The default tokenizer of a full-text index is `porter unicode61`, which stems words; `cjk` uses `trigram` ([#620](https://github.com/humemai/humemdb/issues/620)).

```python
conn.executescript(
    """
    CREATE TABLE doc(id INTEGER PRIMARY KEY, title TEXT, embedding BLOB);
    INSERT INTO doc VALUES
        (1, 'red apple', vector_from_json('[1.0, 0.0, 0.0]')),
        (2, 'green pear', vector_from_json('[0.0, 1.0, 0.0]'));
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
[{'title': 'red apple'}]
[{'title': 'green pear'}, {'title': 'red apple'}]
```

The text of a full-text search is [FTS5's query language](https://www.sqlite.org/fts5.html#full_text_query_syntax). For words from a person or a model, pass `humemdb.fts_text(text)` (from 0.7.0; `humemdb::fts_text` in Rust). It searches for any of the words and cannot be a syntax error ([how](data-models.md#text-search)):

```python
question = "what's a red-apple or a pear?"
words = conn.cypher(
    "CALL db.index.fulltext.queryNodes('doc_title', $words) "
    "YIELD node, score RETURN node.title AS title",
    words=humemdb.fts_text(question),
)
print(words.data())
```

```text
[{'title': 'red apple'}, {'title': 'green pear'}]
```

### Writing a vector: `vector(value, dimension, FLOAT32)`

A vector property is a blob of 32-bit floats, and a write takes a list of numbers, or a float32 buffer from Python (a NumPy array), or `bytes` of `dimensions * 4` bytes, as a parameter of its own or under a key of the rows of `UNWIND $rows` (`SET n.embedding = row.embedding`; a buffer or `bytes` under a key: from 0.7.0). Read a vector or bytes back from the property (`RETURN n.embedding`): inside a list or a map they can only be written ([below](#bytes-in-a-list-or-a-map-parameter)). An index with the Euclidean metric refuses a vector longer than 1e18. `vector()` is Neo4j's constructor (Cypher 25) for the same value, so a statement written for Neo4j 2025.10 runs here:

```python
import struct

vec = humemdb.connect(":memory:")
vec.executescript("CREATE TABLE note(id INTEGER PRIMARY KEY, embedding BLOB);")
vec.cypher(
    "CREATE VECTOR INDEX note_embedding IF NOT EXISTS FOR (n:note) ON n.embedding "
    "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}"
)
create = "CREATE (:note {id: $id, embedding: vector($v, 3, FLOAT32)})"
vec.cypher(create, id=1, v=[0.1, 0.9, 0.0])  # a list of numbers
vec.cypher(create, id=2, v=struct.pack("3f", 0.9, 0.1, 0.0))  # a float32 buffer: bytes, or a NumPy array
vec.cypher(create, id=3, v=None)  # null stays null
print(vec.execute("SELECT id, length(embedding) FROM note ORDER BY id").fetchall())
vec.close()
```

```text
[(1, 12), (2, 12), (3, None)]
```

The dimension is an integer literal and must be the one of the vector index and the length of the value; a value of another length is refused with the number it declares and the length it got. `FLOAT32` is the only coordinate type: `FLOAT`, `INTEGER`, and the others are refused and name `FLOAT32`. The call is for the value of a property in `CREATE`, `MERGE`, and `SET`; `vector_dimension_count(n.embedding)` gives the size of a vector, and a `VECTOR<FLOAT32>(n)` column type is not built (the index declares the dimensions).

### Reading a vector: a list, or a float32 array

A vector property reads as a list of numbers by default. In Python, `vectors="numpy"` on the call hands a result column that is a vector property (`RETURN n.embedding`, or a variable that holds one) over as a NumPy `float32` array, the same numbers that `vector($v, n, FLOAT32)` wrote. A null vector stays `None`, and a vector inside a list or a map stays a list. NumPy is not a dependency of HumemDB: without it the call raises an error that says `uv add numpy`, and it never falls back to another type. The Rust API is unchanged and returns the list; the type of the column is `Type::Vector` in `Rows::types()`.

For example, on the `vec` connection above (before `vec.close()`), `vec.cypher("MATCH (n:note {id: 1}) RETURN n.embedding AS e", vectors="numpy").single()["e"]` gives `array([0.1, 0.9, 0. ], dtype=float32)`.

`vectors` is a keyword-only argument of `cypher()`, so a query parameter of that name goes in the `parameters` dict.

### Vector storage and index codes

From 0.11.0, a SQL column can declare its precision and dimensions before it has an index. `vector(N)` holds float32 values and `halfvec(N)` holds float16 values. Both accept 1 to 4096 dimensions. On a new table, the index inherits the column's shape, even when the table is empty.

```python
sized = humemdb.connect(":memory:")
sized.executescript(
    """
    CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding halfvec(3));
    CREATE INDEX docs_v ON docs USING hnsw (embedding halfvec_cosine_ops)
        WITH (quantization_bits = 4);
    INSERT INTO docs VALUES (1, vector16('[0.1, 0.9, 0.0]'));
    """
)
print(sized.execute("SELECT typeof(embedding), length(embedding) FROM docs").fetchall())
sized.close()
```

```text
[('blob', 7)]
```

The result is `blob` and `7`. HumemDB stores a sized column with SQLite BLOB affinity and a check on the packed values. For SQL writes, bind a packed blob or convert a JSON array with `vector_from_json(x)` for float32 or `vector16(x)` for float16. A plain string fails the check. JSON Lines imports use the declared precision automatically. Existing tables are never converted on open. The plain `BLOB` form below remains available.

From 0.13.0, a column can also hold `int8`, `uint8`, or bit vectors ([below](#int8-uint8-and-bit-vectors)), and from 0.14.0 it can round floats to 8, 4, or 2 bits ([sq8, sq4, and sq2](#sq8-sq4-and-sq2-vectors)).

The index has a separate setting for the codes that a search walks. It defaults to MinMax codes of 8 bits per dimension. The experimental widths 1, 2, and 4 can reduce code size and recall. Codes of 4 bits are MinMax codes too; from 0.14.0 those of 1 and 2 bits are DiskANN's spherical codes ([1 and 2 bits](#1-and-2-bits)). At 32 (from 0.12.0) there are no codes: the graph holds and walks the vectors as float32 numbers, also over a `halfvec` column. At 16 (from 0.13.0) it holds and walks them as float16 numbers, which is half the size ([16 bits](#16-bits)). Final ranking uses the stored vectors. Changing code width requires recreating the index and leaves stored values alone.

The index holds one code for each vector in memory, and a copy of it in the file: `4 * N` bytes for `N` dimensions at 32 bits, `2 * N` at 16, `N + 20` at 8, and from 0.14.0 `N / 4 + 6` at 2 and `N / 8 + 6` at 1 (rounded up). Each vector also holds its links there, at most 132 bytes by default. For 1 million vectors of 768 dimensions that is about 3.2 GB of memory at 32 bits, 1.7 GB at 16, and 0.9 GB at 8.

| Index declaration | Example of the width option |
|---|---|
| SQL `CREATE VECTOR INDEX` or the pgvector spelling above | `WITH (quantization_bits = 4)` |
| Cypher `CREATE VECTOR INDEX` | ``OPTIONS {indexConfig: {`vector.quantization.bits`: 4}}`` |

These width settings are HumemDB extensions. Unsupported quantization options now raise an error, including Neo4j's `vector.quantization.type`.

### int8, uint8, and bit vectors

From 0.13.0. Some data arrives as 8-bit integers or as single bits: SIFT is `uint8`, and some embedding models return `int8` or binary vectors. A column of such a type stores those numbers as they are, in a quarter of the bytes of float32, or a thirty-second for bits. Nothing is rounded or scaled, and a float32 vector is never converted on the way in.

| Column | Numbers | Function | `type` of an index | Bytes of `N` numbers |
|---|---|---|---|---|
| `i8vec(N)` | -128 to 127 | `vector_int8(x)` | `'int8'` | `N`, and 1 or 2 more |
| `u8vec(N)` | 0 to 255 | `vector_uint8(x)` | `'uint8'` | `N`, and 1 or 2 more |
| `bitvec(N)`, `N` a multiple of 8 | 0 and 1 | `vector_bit(x)` | `'bit'` | `N / 8`, and 1 or 2 more |

The column names have no `int` in them, because SQLite gives a column whose type does integer affinity.

Each function takes a JSON array of numbers, or a blob whose bytes are the numbers, as `array.tobytes()` of a NumPy array gives them, and for bits as `numpy.packbits()` does (the first number in the highest bit). It is the reading of sqlite-vec's `vec_int8()` and `vec_bit()`. A blob of float32 given to one of them is read as bytes too, so a column that declares its dimensions refuses it for its length. A number that the type does not hold is refused, not rounded.

A search takes a query vector of any type, float32 too. Bit vectors also have the Hamming distance, the count of places that differ: `vector_distance(a, b, 'hamming')`, pgvector's `<~>`, and its `bit_hamming_ops`. Both sides hold 0 and 1.

```python
import array

import humemdb

small = humemdb.connect(":memory:")
small.executescript(
    """
    CREATE TABLE docs(id INTEGER PRIMARY KEY, code u8vec(4), flags bitvec(8));
    CREATE VECTOR INDEX docs_code ON docs(code) WITH (metric = 'l2');
    CREATE INDEX docs_flags ON docs USING hnsw (flags bit_hamming_ops);
    """
)
code = array.array("B", [0, 7, 200, 255]).tobytes()
small.execute("INSERT INTO docs VALUES (1, vector_uint8(?), vector_bit(X'F0'))", (code,))
small.execute("INSERT INTO docs VALUES (2, vector_uint8('[9, 9, 9, 9]'), vector_bit(X'0F'))")
print(small.execute("SELECT length(code), vector_to_json(code) FROM docs WHERE id = 1").fetchall())
print(
    small.execute(
        "SELECT id, flags <~> vector_bit(X'F1') FROM docs ORDER BY flags <~> vector_bit(X'F1') LIMIT 2"
    ).fetchall()
)
small.close()
```

```text
[(5, '[0,7,200,255]')]
[(1, 1.0), (2, 7.0)]
```

- **Index.** Every code width works over these columns, and no width changes the stored bytes: a 16 or 32-bit code holds the numbers exactly, and fewer bits are codes made from them. The metric is `'cosine'` or `'l2'`, and for bits also `'hamming'`, which is `'l2'` over 0 and 1 and ranks the same. A SQL index of bits without a metric is Hamming. A Cypher index is cosine unless it says `'euclidean'`, which ranks by the Hamming distance.
- **Cypher** writes a list of numbers into a column that has a vector index of the type, and reads it as a list of floats. It has no `vector()` of these types.
- **pgvector** has no 8-bit type; its `bit(N)` is `bitvec(N)` here, since a SQLite table may already declare a `bit` column that holds something else. The operator classes of the integers are `i8vec_cosine_ops`, `i8vec_l2_ops`, `u8vec_cosine_ops`, and `u8vec_l2_ops`.
- **Import.** JSON and CSV arrays are stored in the type of the column. An Arrow fixed-size list of `int8` or `uint8` is stored as that type. Arrow has no list of packed bits here: import bits as JSON arrays of 0 and 1.
- **From float32.** `vector_int8(vector_to_json(x))` converts a float32 vector whose numbers are all whole and in range. For bits, see [`binary_quantize`](#bits-of-a-float-vector).
- **Older versions** cannot write such a column or read such an index.

### Bits of a float vector

From 0.14.0. `binary_quantize(x)` is pgvector's function of the name: each number is rounded to float32, and its bit is 1 where that is above 0, and 0 where it is 0 or below. So 1e-46 gives the bit 0, and 1e39, which is no finite float32, is refused ([the stored bytes](vector-formats.md#binary_quantize)). It takes a JSON array or a vector blob of any type, such as a float32 blob or what `vector16()` returns, and gives the blob that a `bitvec(N)` column and its index hold. `N` has to be a multiple of 8. NaN and the infinities are refused, as pgvector refuses them in a vector. It is a SQL function, and Cypher has none for it.

Bits alone lose much of the ranking, so keep the floats in a second column: take the nearest rows by the bits, then rank those by the floats.

```python
bits = humemdb.connect(":memory:")
bits.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, v vector(8), code bitvec(8))")
bits.execute("CREATE INDEX ON docs USING hnsw (code bit_hamming_ops)")
for i, v in enumerate(["[1,2,3,4,-1,-2,-3,-4]", "[4,3,2,1,-4,-3,-2,-1]", "[-1,-2,-3,-4,1,2,3,4]"], 1):
    bits.execute("INSERT INTO docs VALUES (?1, vector_from_json(?2), binary_quantize(?2))", (i, v))
print(
    bits.execute(
        """
        WITH near AS (SELECT id, v FROM docs ORDER BY code <~> binary_quantize(?1) LIMIT 2)
        SELECT id FROM near ORDER BY vector_distance(v, ?1, 'cosine') LIMIT 1
        """,
        ("[4,3,2,1,-1,-1,-1,-1]",),
    ).fetchall()
)
bits.close()
```

```text
[(2,)]
```

Recall@10 against an exact search of the float32 vectors, over 100,000 vectors and 1,000 queries. Both columns are exact scans by Hamming distance, with equal distances taken in row order; an index can find fewer.

| Data | Dimensions | Metric of the floats | Bits alone | 100 nearest by bits, ranked by the floats |
|---|---|---|---|---|
| OpenAI `text-embedding-3-large` | 1536 | cosine | 0.705 | 0.995 |
| Caselaw | 1536 | cosine | 0.587 | 0.970 |
| Cohere Wikipedia | 768 | cosine | 0.362 | 0.806 |
| SIFT | 128 | L2 | 0.041 | 0.115 |

SIFT has no number below 0, so its bits only say which numbers are 0: do not use `binary_quantize` for such data.

### sq8, sq4, and sq2 vectors

From 0.14.0. A column of these types stores floats in 8, 4, or 2 bits each (scalar quantization), in about a quarter, an eighth, or a sixteenth of the bytes of float32. Each vector has a range of its own, and a number is stored as the nearest of 256, 16, or 4 steps from one end to the other. The range of `sq8vec` runs from the smallest to the largest number of the vector. For `sq4vec` and `sq2vec` it is chosen to lower the squared error of the vector, as in optimized scalar quantization, so a few numbers that stand out can be cut off at its ends. `sq2vec` starts that search from the range that leaves out the smallest and the largest 2% of the numbers of the vector, not from the whole range. The original floats are gone, so no search can rescore with them and recall against them cannot be measured later. float32 stays the default, and nothing is converted unless you say so: the column refuses anything but a vector of its own type.

| Column | Made with | Index `type` | Bytes of a vector of `N` numbers | `N` |
|---|---|---|---|---|
| `sq8vec(N)` | `vector_sq8(x)` | `'sq8'` | `N`, and 9 or 10 more | any |
| `sq4vec(N)` | `vector_sq4(x)` | `'sq4'` | `N / 2`, and 9 or 10 more | even |
| `sq2vec(N)` | `vector_sq2(x)` | `'sq2'` | `N / 4`, and 9 or 10 more | a multiple of 4 |

Each function takes a JSON array or a vector blob, such as the float32 bytes of a NumPy array.

```python
codes = humemdb.connect(":memory:")
codes.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, v sq4vec(4))")
codes.execute("INSERT INTO docs VALUES (1, vector_sq4('[0.0, 0.5, 1.0, 1.5]'))")
print(codes.execute("SELECT length(v), vector_to_json(v) FROM docs").fetchall())
codes.close()
```

```text
[(11, '[0,0.5,1,1.5]')]
```

- **The bytes** are in [stored vector formats](vector-formats.md), with the exact rules for another program that writes or reads them.
- **Stored once.** The stored bytes are the vector. An index build, a rebuild, and a copy of the file leave them as they are, and a vector that is read back and written again is stored as the same bytes. A conversion from one of these types to another rounds again.
- **Search.** The query can be float32, and is not rounded: `ORDER BY vector_distance(v, ?, 'cosine')` compares it with the numbers that the column holds. The index makes its own codes from those numbers, as `quantization_bits` says. The operator classes are `sq8vec_cosine_ops`, `sq8vec_l2_ops`, and the same for `sq4vec` and `sq2vec`.
- **Cypher** writes a list into a column that has a vector index of the type, and rounds it. In `n.v = $list`, `IN`, and `CASE`, the list is rounded the same way, by the column of each row.
- **Import.** JSON and CSV arrays, and Arrow lists of `float32`, are rounded to the type of the column.
- **1 bit** is [`bitvec`](#int8-uint8-and-bit-vectors): `vector_bit` takes 0 and 1, which you choose, and [`binary_quantize`](#bits-of-a-float-vector) makes them from floats.
- **Older versions** cannot write such a column or read such an index.

**Recall over such a column is the ceiling.** An index over it is built from the rounded numbers, and no setting of the index or of a search brings back what the column lost. On some data 2 and 4 bits lose much of the recall (the Cohere columns below): use `sq8vec` or [`halfvec`](#half-size-vectors-float16) there.

Check on your own data while you still have the floats. This compares the 10 nearest rows by the float32 column `v` with the 10 nearest by what `sq4vec` would store of it. It rounds every row for every query, so a few hundred queries are enough:

```python
own = humemdb.connect(":memory:")
own.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, v vector(4))")
for i in range(100):
    own.execute("INSERT INTO docs VALUES (?1, vector_from_json(?2))", (i, f"[{i % 7}, {i % 11}, {i % 13}, 1]"))
queries = ["[1, 2, 3, 1]", "[6, 1, 9, 1]"]
top = "SELECT id FROM docs ORDER BY vector_distance({}, ?1, 'cosine'), id LIMIT 10"
found = 0
for q in queries:
    exact = {row[0] for row in own.execute(top.format("v"), (q,)).fetchall()}
    coded = {row[0] for row in own.execute(top.format("vector_sq4(v)"), (q,)).fetchall()}
    found += len(exact & coded)
print("recall@10:", found / (10 * len(queries)))
own.close()
```

```text
recall@10: 1.0
```

Measured on 100,000 vectors of two real sets, recall@10 of 1,000 queries by cosine, against an exact search of the float32 vectors: OpenAI `text-embedding-3-large` (1536 numbers, from DBpedia) and Cohere Wikipedia (768 numbers). "Exact" compares every row; "index" is a vector index with the default settings. The file sizes are after `VACUUM`.

| Column | OpenAI file | OpenAI with index | OpenAI recall, exact | OpenAI recall, index | Cohere file | Cohere with index | Cohere recall, exact | Cohere recall, index |
|---|---|---|---|---|---|---|---|---|
| `vector` (float32) | 820 MB | 1042 MB | 1.000 | 0.990 | 411 MB | 509 MB | 1.000 | 0.989 |
| `halfvec` (float16) | 411 MB | 633 MB | 1.000 | 0.991 | 205 MB | 304 MB | 1.000 | 0.988 |
| `sq8vec` | 205 MB | 427 MB | 0.997 | 0.988 | 82 MB | 181 MB | 0.973 | 0.965 |
| `sq4vec` | 82 MB | 304 MB | 0.959 | 0.952 | 41 MB | 140 MB | 0.706 | 0.701 |
| `sq2vec` | 41 MB | 263 MB | 0.889 | 0.884 | 22 MB | 120 MB | 0.631 | 0.627 |

**Measure on your own data before you drop the floats.** How much is lost depends on the model. These Cohere vectors have a few numbers about twenty times as large as the usual one: a search of every row finds 0.706 of the right rows with `sq4vec` and 0.631 with `sq2vec`.

### 1 and 2 bits

From 0.14.0. A code of 1 or 2 bits is DiskANN's spherical code, a relative of RaBitQ. It says in which direction a vector lies from the center of the rows, after a rotation that spreads each number over all of them, and how far it lies. The query of a search is kept finer than the rows: 4 bits a number against 1-bit codes, float32 against 2-bit codes. Final ranking uses the stored vectors, as for every width.

- **Training.** The center and the scale of these codes are learned from the rows: when the graph is built, from up to 25,000 rows spread over the table. A graph starts at 256 different vectors; below that a search compares every row. The result is kept in the database file and written in the transaction that writes the codes, so a crash or a rollback leaves the two consistent. The same rows give the same codes.
- **Data that moves.** After writes to a fifth of the rows (at least 64), HumemDB looks at whether the mean of the rows is now farther from the center than the rows are from their own mean. If so, it trains again and builds the graph anew inside that write, which then takes as long as `CREATE VECTOR INDEX` on the table. Dropping and creating the index also trains again.
- **Groups far apart.** One center serves all rows. Rows that lie in groups far from each other get codes that say less about their neighbors, and recall can be low. In a test with made-up rows in two groups far apart, it was lower than with the MinMax codes that 0.13.0 used at these widths. Check recall on your own data, or use 4 or 8 bits.
- **Limits.** A 2-bit index takes vectors of at most 21,845 numbers. A code holds a vector up to 64 times as far from the center as is usual for a row: a query farther out than that is compared with every row.
- **From 0.13.0 and older.** An index of 1 or 2 bits made by an older version is refused, with `index 'my_index' was made in format 6 by an older version: drop the index and create it again`. Indexes of 4, 8, 16, and 32 bits open as before. 0.13.0 and older cannot read an index of 1 or 2 bits made by 0.14.0: drop it before you go back.

### 16 bits

From 0.13.0. A 16-bit code is the vector rounded to IEEE float16, with nothing taken off it and no scaling (a cosine index rounds the vector of length 1). It keeps about 3 digits of each number.

- **Range**, in an l2 index: float16 ends at 65,504. A write of a row with a number that rounds to more (65,520 and above) is refused, and so is `CREATE VECTOR INDEX` over such a row: scale the vectors, or use 8 or 32 bits. A query may hold any number; one beyond 65,504 compares every row, since no code can hold it. A cosine index takes vectors of any length.
- **Small differences**, in an l2 index: vectors that are far from zero and close to each other, can round to the same code: near 1,000, float16 numbers are 0.5 apart. Numbers below about 0.00000003 round to zero. The search can then miss rows. 8 bits takes a common center off first and 32 bits keeps every digit.
- A `halfvec` column can have a 16-bit index: in l2 its codes are the stored numbers.
- 0.12.0 and older cannot read the index, as any index made by 0.13.0.

Recall@10 of each width, on 100,000 rows of float32 vectors and 1,000 queries, at the default search:

| Bits | SIFT | SIFT, codes only | Cohere | Cohere, codes only |
|---|---|---|---|---|
| 32 | 0.999 | 0.999 | 0.989 | 0.989 |
| 16 | 0.999 | 0.999 | 0.988 | 0.988 |
| 8 | 0.999 | 0.985 | 0.988 | 0.980 |
| 4 | 0.998 | 0.791 | 0.988 | 0.892 |
| 2 | 0.989 | 0.692 | 0.984 | 0.829 |
| 1 | 0.873 | 0.429 | 0.967 | 0.677 |

SIFT is BIGANN, 128 numbers, l2; its numbers are whole numbers up to 255, which float16 holds exactly. Cohere is Wikipedia, 768 numbers, cosine. "Codes only" is `search_oversampling=0`: the codes pick the 10 rows, with no rescoring. One build each ([the study](https://github.com/humemai/humemdb/blob/main/bench/vector-index/quantization/README.md#recall-only)).

### Graph settings

From 0.12.0, two more settings shape the graph of a vector index. The index keeps them, later inserts use them, and changing one requires recreating the index.

| SQL and pgvector spelling | Cypher `indexConfig` | Default | Values |
|---|---|---|---|
| `max_degree` | `vector.max_degree` | 32 | 8 to 512: the most links a vector holds. A prune aims for 7/8 of it, 28 of 32 |
| `build_list_size` | `vector.build_list_size` | 64 | 8 to 4096: the candidates that an insert looks at, as `ef_construction` of HNSW |

More links and a longer list can find more of the right rows, and take more time to build. A link takes 4 bytes a vector, and room for `max_degree` of them is held for each.

```python
shaped = humemdb.connect(":memory:")
shaped.executescript(
    """
    CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding vector(3));
    CREATE VECTOR INDEX docs_v ON docs(embedding)
        WITH (quantization_bits = 32, max_degree = 64, build_list_size = 200);
    INSERT INTO docs VALUES (1, vector_from_json('[0.1, 0.9, 0.0]'));
    """
)
print(shaped.execute("SELECT name, v FROM (SELECT k AS name, v FROM humemdb_vector_docs_v_meta) "
                     "WHERE name IN ('bits', 'max_degree', 'build_list_size') ORDER BY name").fetchall())
shaped.cypher(
    "CREATE VECTOR INDEX docs_w IF NOT EXISTS FOR (d:docs) ON d.embedding "
    "OPTIONS {indexConfig: {`vector.max_degree`: 16, `vector.build_list_size`: 100}}"
)
shaped.close()
```

```text
[('bits', 32), ('build_list_size', 200), ('max_degree', 64)]
```

An index of 32 bits, or with another `max_degree` or `build_list_size` than the default, cannot be read by 0.11.0 or older, which also refuses writes to its table: drop it before you go back.

### Search list

From 0.12.0. A vector search walks the graph of the index and keeps a list of the nearest candidates that it has met, by their codes. `search_list_size`, a setting of the handle, is the length of that list: what `ef_search` is to HNSW, and the search list to DiskANN. A shorter list reads less of the index and of the table, and can miss more of the rows that belong in the answer.

| `search_list_size` | Length of the list |
|---|---|
| unset (default) | 200, or `3 * k` if that is more |
| `N` | `N`, or `k` if that is more |

`N` is from 1 to 10,000: a walk takes memory for about 46 rows for each place of the list, up to the rows of the index, before it starts, so `0` and longer lists are refused. Set, it also applies below `3 * k`, so `search_list_size=200` with `k = 100` is a shorter list than the default of 300. Rescoring can lengthen the list and never shortens it: with `search_oversampling=R` the list is at least `R * k` ([rescoring](#rescoring)). From 0.13.0, rows that hold the same vector share one node of the graph; a set `N` still counts rows, so no more than `N` of the rows that the graph finds are read.

- Where a filter leaves no more rows than the list is long (or than `4 * R * k`, if that is more), their vectors are compared and the hits are exact, so a shorter list also lowers that number. Above it, the list is the number of candidates whose vectors can be read: taken by comparing the codes of all the allowed rows while those are few ([`search_scan_up_to`](#a-filter-inside-a-vector-search)), and by walking the graph otherwise. A walk with a filter that selects a small share of the rows is longer than the list, in proportion to it.
- A search that compares every row is not affected: in a small index that has no graph yet, and in a database in memory. Nor is the build of the index.
- It applies to this handle only, changes nothing in the file, and the index is not rebuilt. Two handles of one file can have different lengths in a Rust program. In Python the connections of one process to a file share its settings: a second `connect()` with another value is refused.

```python
import os
import tempfile

folder = tempfile.TemporaryDirectory()
handle = humemdb.connect(os.path.join(folder.name, "notes.db"), search_list_size=40)
handle.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, embedding VECTOR(3))")
handle.execute("CREATE VECTOR INDEX note_v ON note(embedding)")
handle.execute("INSERT INTO note VALUES (1, vector_from_json('[0.1, 0.9, 0.0]'))")
print(handle.execute("SELECT id FROM note ORDER BY embedding <=> '[0, 1, 0]' LIMIT 1").fetchall())
handle.close()
folder.cleanup()
```

```text
[(1,)]
```

In Rust the setting is `Options::default().with_search_list_size(Some(40))`, and the server takes `--search-list-size 40` ([server](server.md#start)).

### Rescoring

From 0.12.0. A vector search takes candidates from the index, ranked by their codes, and ranks them again by the stored vectors. By default it decides itself when to stop reading candidates. `search_oversampling`, a setting of the handle, fixes that:

| `search_oversampling` | Candidates ranked by their vectors |
|---|---|
| unset (default) | until the next ones stop changing the answer |
| `0` | none: the codes pick the `k` rows, and only those are read, for their distances |
| `N` | `N * k`, with no early stop |

It applies to every vector search of the handle and changes nothing in the file, so the index is not rebuilt. To change it, close the connections to the file and connect again:

```python
import os
import tempfile

folder = tempfile.TemporaryDirectory()
path = os.path.join(folder.name, "notes.db")
for factor in (None, 0, 4):
    handle = humemdb.connect(path, search_oversampling=factor)
    handle.execute("CREATE TABLE IF NOT EXISTS note(id INTEGER PRIMARY KEY, embedding VECTOR(3))")
    handle.execute("CREATE VECTOR INDEX IF NOT EXISTS note_v ON note(embedding)")
    handle.execute("INSERT OR IGNORE INTO note VALUES (1, vector_from_json('[0.1, 0.9, 0.0]'))")
    nearest = "SELECT id FROM note ORDER BY embedding <=> '[0, 1, 0]' LIMIT 1"
    print(factor, handle.execute(nearest).fetchall())
    handle.close()
folder.cleanup()
```

```text
None [(1,)]
0 [(1,)]
4 [(1,)]
```

In Rust the setting is `Options::default().with_search_oversampling(Some(4))`.

A search collects as many candidates as its [list](#search-list) is long: by default 200, or `3 * k` if that is more. Where `N * k` is more than that, it collects `N * k`, so a larger `N` costs more work in the index as well as more rows read. Where `N * k` is a quarter of the rows or more, every row is compared instead. A selective filter can leave the index with fewer than `N * k` candidates to give. A search that compares every row is exact whatever the setting: in a small index that has no graph yet, and where a filter leaves very few rows. Rows written in a transaction that is still open, or not yet in the graph, are always compared by their vectors. With `0` the codes choose the rows, and they are returned nearest first by their distances.

### Half-size vectors: float16

From 0.9.0 a vector index can hold 16-bit floats instead of 32-bit ones. A vector then takes `2 × dimensions + 1` bytes instead of `4 × dimensions`: for 768 numbers, 1,537 bytes instead of 3,072. Each number keeps about 3 digits instead of 7. For a plain `BLOB` column, choose `type = 'float16'` in SQL or `` `vector.type`: 'float16' `` in Cypher when creating the index. The default for a plain `BLOB` is `float32`.

```python
half = humemdb.connect(":memory:")
half.executescript(
    """
    CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB);
    CREATE VECTOR INDEX memory_embedding ON memory(embedding)
        WITH (metric = 'cosine', dimensions = 3, type = 'float16');
    INSERT INTO memory VALUES (1, vector16('[0.1, 0.9, 0.0]'));
    """
)
half.cypher("CREATE (:memory {id: 2, embedding: $v})", v=[0.9, 0.1, 0.0])
print(half.execute("SELECT id, length(embedding) FROM memory ORDER BY id").fetchall())
print(half.cypher("MATCH (m:memory {id: 1}) RETURN m.embedding AS e").single()["e"])
print(
    half.execute(
        "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 1",
        ("[0.8, 0.2, 0.0]",),
    ).fetchall()
)
try:
    half.execute("INSERT INTO memory VALUES (3, vector_from_json('[1, 0, 0]'))")
except humemdb.Error as e:
    print(e)
half.close()
```

```text
[(1, 7), (2, 7)]
[0.099975586, 0.89990234, 0.0]
[(2,)]
SQLite: vector index: the vector column has an index of float16 vectors, and this is a float32 one: write it with vector16(?)
```

- In SQL, write a vector with `vector16(x)`, where `x` is a float32 blob, a JSON array, or a float16 blob, which stays as it is. A write of a float32 blob is refused with this fix, and so is a float16 blob in a float32 index: the type of a column never changes by itself.
- In Cypher, write the list or the array as before. `CREATE`, `SET`, `MERGE`, and `UNWIND` store it in the type of the index, and so do [the imports](data-models.md#load-a-csv-or-json-file).
- In `n.embedding = [0.1]`, `IN`, and a simple `CASE`, each comparison rounds the list to the precision of the stored vector. If `n` can match tables of both types, the row determines the precision. When grouping or `DISTINCT` combines equal vectors of both types, the result uses float32 precision. Two plain lists keep their own precision, even when another `WHEN` tests a vector.
- In read queries, a vector property and an unchanged alias such as `WITH n.embedding AS e` carry the column's precision. A `CASE` that returns only lists and vectors gives a list. If a nested `CASE` mixes a vector with a column of another kind, its type can be unknown. A simple `CASE` on that result can use the first vector's precision throughout. Write separate comparisons with `CASE WHEN ... THEN ...` in that case.
- To sort, use a number such as `size(n.embedding)`. This also applies to an indexed property read through a foreign-key relationship. To choose which rows `LIMIT` keeps after `DISTINCT`, put `ORDER BY` on that projection.
- A search takes the same query vectors for both types: a float32 blob, a float16 blob, or a JSON array. `vector_distance`, `vector_to_json`, and a read in Cypher take both types too. An index of either type can miss a row in the same way ([exact or approximate](#exact-or-approximate)).
- The largest number is 65,504. A number that rounds to more is refused, and a very small one becomes 0.
- To change a column that has float32 vectors, drop the index, convert the column with `UPDATE memory SET embedding = vector16(embedding)`, and make the index again with `type = 'float16'`. The digits that this drops do not come back. The file keeps its size until you run `VACUUM`.
- The stored form is the numbers as little-endian 16-bit floats, and then one byte with the value 5, which makes the length odd, so that it is never taken for float32.

### Upgrading from 0.2.0: vectors are stored as float32 blobs

Up to `0.2.0` a vector under a vector index was JSON text; since `0.3.0` it is a blob of `dimensions * 4` bytes, packed 32-bit floats ([#484](https://github.com/humemai/humemdb/pull/484)). This is a breaking change with no compatibility path: text in a vector column is refused, and a database whose vector index was made by `0.2.0` or earlier is refused on a Cypher write to that vector, on `CREATE VECTOR INDEX`, and on a Cypher vector search of that index ([#497](https://github.com/humemai/humemdb/pull/497)), with the fix in the message. To migrate, check the column, drop the index, convert the column once, and make the index again (here for the table `note`, the column `embedding`, and the index `note_embedding` with 3 dimensions):

1. `SELECT id, embedding FROM note WHERE typeof(embedding) = 'text' AND NOT (CASE WHEN json_valid(embedding) THEN json_type(embedding) = 'array' AND json_array_length(embedding) = 3 ELSE 0 END)` (SQL, `execute()`): text that is not a JSON array of 3 values, which the old index skipped. Correct each row or set it to `NULL` before you go on, because the new index refuses text and a blob of the wrong length.
2. `DROP INDEX note_embedding` (SQL or Cypher)
3. `UPDATE note SET embedding = vector_from_json(embedding) WHERE typeof(embedding) = 'text' AND json_valid(embedding) AND json_type(embedding) = 'array'` (SQL, `execute()`)
4. `` CREATE VECTOR INDEX note_embedding IF NOT EXISTS FOR (n:note) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}} `` (Cypher, `cypher()`)

A `STRICT` table whose vector column is declared `TEXT` refuses a blob in step 3, and its text cannot be copied into a `STRICT` `BLOB` column either, so there the conversion rebuilds the table ([SQLite's procedure](https://www.sqlite.org/lang_altertable.html#otheralter)). A rebuild removes every index and trigger on the table, HumemDB's included ([an index belongs to its table](#an-index-belongs-to-its-table)), and the drops, the rebuild, and the making again belong in one transaction: a writer that gets in between could insert a duplicate before the constraint is made again, and a failure part way would leave the table without its indexes and constraints. After step 1, open the transaction first (`BEGIN IMMEDIATE`, which both `with conn.transaction():` and `db.transaction` run, so it holds the writer from its first statement), and make reading what to restore its first step, before any drop, so that no other connection can commit a trigger between the reads and the rebuild, which `DROP TABLE` would remove for good: list HumemDB's indexes on the table with `SELECT DISTINCT name, kind FROM humemdb_objects WHERE tbl = 'note' AND kind <> 'UNIQUENESS'`; list its uniqueness constraints with `SELECT name, entity, columns FROM humemdb_objects WHERE tbl = 'note' AND kind = 'UNIQUENESS'` and keep each one's name, entity, and every property in `columns`; and save your own indexes and triggers with `SELECT sql FROM sqlite_schema WHERE tbl_name = 'note' AND type IN ('index', 'trigger') AND sql IS NOT NULL AND name NOT LIKE 'humemdb%' AND NOT ((type, name) IN (SELECT type, object FROM humemdb_objects))`. The last condition leaves out the SQLite indexes behind HumemDB's named constraints and range indexes (`humemdb_objects.object` holds the name of the SQLite object and `type` its type; SQLite lets an index and a trigger share a name, so a trigger of yours named like a HumemDB index on another table is kept), which `CREATE CONSTRAINT` and `CREATE INDEX` make again; replaying them as SQL would take their names. Then, in the same transaction (`with conn.transaction():` in Python, `db.transaction(|tx| ...)` in Rust), SQL with `execute()` and Cypher with `cypher()` on the same handle, so that an error anywhere rolls back every step (run it on a dedicated connection that no other thread uses during the migration, because a block belongs to the connection and a failure rolls back the writes of any thread that shares it, [threads and several handles](transactions.md#threads-and-several-handles)): `DROP INDEX` for each HumemDB index (Cypher) and `DROP CONSTRAINT` for each constraint (Cypher); `CREATE TABLE note_new (id INTEGER PRIMARY KEY, text TEXT, category TEXT, embedding BLOB) STRICT` with the columns of `note`; `INSERT INTO note_new SELECT id, text, category, CASE WHEN typeof(embedding) = 'text' THEN vector_from_json(embedding) ELSE embedding END FROM note`; `DROP TABLE note`; `ALTER TABLE note_new RENAME TO note`; the saved statements (SQL); then HumemDB's indexes again with their `CREATE ... INDEX` statements, step 4 for the vector index, and each uniqueness constraint with `CREATE CONSTRAINT <name> IF NOT EXISTS FOR (n:<entity>) REQUIRE n.<property> IS UNIQUE` for one property, or `REQUIRE (n.text, n.category) IS UNIQUE` for the two names in `columns` (Cypher). Leave `<name>` out where the recorded name starts with `humemdb_`: HumemDB gave it, and gives it again.

The check and the conversion were run on the code of this release with a column that held a JSON array of 3 values, a JSON array of 2, the text `unknown`, and `NULL`: the check returned the `unknown` row and the array of 2, and the conversion turned only the array of 3 into a blob once those two were set to `NULL`. The `STRICT` rebuild was run the same way on a table that also had a full-text index and a plain SQLite index: after it, the plain index was back, and a row inserted afterwards was found by both the full-text and the vector search. The drop and the index steps were run on a file made by `0.2.0`. The whole recipe, with the drops, the rebuild, and the recreation in one `db.transaction`, was run on a `STRICT` table with a named composite constraint, a named range index, a full-text index, a SQL index of its own, and a vector index (`crates/humemdb/tests/strict_recipe_transaction.rs`): its vector column was already `BLOB`, so the `CASE` passed the blobs through; it committed with the same indexes (the full-text index included, which found a known row afterwards), constraint, and `humemdb_objects` rows as before, and an error after the last step rolled back the table, the indexes, the constraint, and the catalog rows. That test was run in Rust only; the Python block is the same transaction, and was not run for this recipe.

### An index belongs to its table

A full-text or vector index is made of search tables, triggers that keep them in step with its table, and a row in `humemdb_objects`. It lives and dies with the table, and a search never answers from an old state of the table:

- `DROP TABLE` through HumemDB (`execute()`, `executescript()`, inside a transaction too) drops the table's search indexes first, in the same transaction, so a table made again under the name starts with none and a rollback brings both back.
- `ALTER TABLE t RENAME TO u` through HumemDB keeps the indexes working under the new name: SQLite moves the triggers, and the record follows. For a table that a graph statement declared, this also [renames the label or relationship type](mapping.md#renaming-a-label-or-a-relationship-type), from Cypher too.
- SQLite's twelve-step change of a table (new table, copy, `DROP TABLE`, `RENAME`), run through HumemDB, therefore leaves the rebuilt table with no search index: a search by the old index name says there is no such index, and `CREATE ... INDEX` makes it again over the rows now in the table.
- A table that was dropped, rebuilt, or renamed by another program (or an index whose triggers were dropped by hand) leaves an index whose triggers are missing or on another table. Every search of it (Cypher `queryNodes`, `SEARCH`, and SQL `vector_distance`), every Cypher write to its vector column, and `CREATE ... INDEX IF NOT EXISTS` of its name is refused with a message that names the index and the statements that make it again: `DROP INDEX name`, then the `CREATE` of the index. `IF NOT EXISTS` is no success for such an index. SQL writes are not checked (they run no HumemDB code), but the next search is refused, so no search answers from the old rows. HumemDB reads this once per schema version, so a search pays nothing for it, and a transaction, a rollback, or a second connection sees what the file holds.

The twelve steps and the refusals are run in `crates/humemdb/tests/search_index_follows_table.rs`.

### A filter inside a vector search

A search that filters after it ranks loses most of its hits when the filter is selective: `db.index.vector.queryNodes` returns the `k` nearest rows of the whole table, and a `WHERE` after `YIELD` then drops those of other owners. Neo4j's `SEARCH` subclause (Cypher 25) puts the filter inside the search, so the `k` hits are the nearest of the rows that pass it:

```python
conn.executescript(
    """
    CREATE TABLE memory(id INTEGER PRIMARY KEY, owner TEXT, note TEXT, embedding BLOB);
    INSERT INTO memory VALUES
        (1, 'ada', 'likes tea', vector_from_json('[1.0, 0.0]')),
        (2, 'ada', 'likes trains', vector_from_json('[0.9, 0.1]')),
        (3, 'bob', 'likes tea', vector_from_json('[0.99, 0.01]')),
        (4, 'bob', 'likes jazz', vector_from_json('[0.0, 1.0]'));
    """
)
conn.cypher(
    """
    CREATE VECTOR INDEX memory_embedding IF NOT EXISTS FOR (m:memory) ON m.embedding
    OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}
    """
)

inside = conn.cypher(
    "MATCH (m:memory) "
    "SEARCH m IN (VECTOR INDEX memory_embedding FOR $vector WHERE m.owner = $owner LIMIT 2) "
    "SCORE AS score RETURN m.note AS note ORDER BY score DESC",
    vector=[1.0, 0.0],
    owner="bob",
)
print(inside.data())

after = conn.cypher(
    "CALL db.index.vector.queryNodes('memory_embedding', 2, $vector) "
    "YIELD node, score WHERE node.owner = $owner RETURN node.note AS note",
    vector=[1.0, 0.0],
    owner="bob",
)
print(after.data())
```

```text
[{'note': 'likes tea'}, {'note': 'likes jazz'}]
[{'note': 'likes tea'}]
```

The form is `MATCH (n:Label) SEARCH n IN (VECTOR INDEX name FOR $vector [WHERE filter] LIMIT k) [SCORE AS s]`, then a `WHERE` that filters the hits, as in Neo4j, and `n` and `s` are variables of the rest of the statement. The score is the one of `queryNodes`.

- The `MATCH` is one node pattern with one label and no properties, for the table that the index covers. A `SEARCH` after `OPTIONAL MATCH` or a longer pattern, `SKIP` inside it, a name that is not a literal, and the `FULLTEXT INDEX` form are refused with their fix.
- The filter reads the searched node, parameters, and literals. Neo4j takes equality, ranges, and `IN` joined by `AND` on the properties that the index declares with `WITH [...]`; here any condition on a property of the node passes, since SQL selects the rows, and no declaration is needed.
- When fewer than `k` rows pass the filter, you get those rows.
- The filter selects the rows first, and the search ranks only those. Up to 200 rows (the length of the [search list](#search-list)), their vectors are compared, so the hits are exact. Up to 40,000 (in an index of more than a million rows, more: 126,000 of 10 million), the search compares the in-memory codes (8 bits by default) and reads the vectors of the best, which finds nearly every hit. With more, it walks the graph of the index and passes over the rows that the filter does not select, for longer the smaller the share that it selects, which can miss more of them ([exact or approximate](#exact-or-approximate)). The 40,000 is `search_scan_up_to` of the options of the database (`Options::with_search_scan_up_to` in Rust; Python has no setting for it). An equality or a range on a column with an index (`CREATE INDEX`) selects the rows through it, as in `MATCH ... WHERE`; without one, the filter reads the table, which then takes most of the time. As in `MATCH ... WHERE`, a term of the filter that can raise, such as `10 / m.w > 1`, is not evaluated for the rows an index rules out, so whether it raises can depend on the indexes.

How search differs from Neo4j:

- The full-text query uses FTS5's query syntax, not Lucene's, and `field:value` is not a field search of its own: `body:word` filters on the column `body` of the index (the FTS5 column filter), and a name that is not a column of the index fails with `no such column`. To search for plain words, pass [`humemdb.fts_text(text)`](#keyword-and-vector-search).
- The full-text score is FTS5's `bm25()` with the sign flipped, so higher is still better, but the values differ from Neo4j's.
- Vector scores use Neo4j's formulas for `cosine` and `euclidean`.
- The index name is a literal in the statement. `db.index.fulltext.queryRelationships` and a full-text index on a relationship type are not supported.
- Once a table has a vector index, only HumemDB can insert or delete its rows, or change a key or a vector, since the triggers call its functions. Another program can read the table and change its other columns.

### Exact or approximate

After you reopen a file, the first search that uses the graph loads its codes and links into memory. For a large index this can take much longer than the next search. When integer IDs line up with graph slots, HumemDB can look them up directly and save memory. Other IDs work without any changes to the table or index.

A vector search walks a graph that links each vector to near ones (DiskANN, as [Microsoft's `diskann` crates](https://github.com/microsoft/DiskANN) build it), reads a small part of the rows, and can miss a row that belongs in the answer. The distances and scores that it returns are exact, since they are computed from the vectors of the table. The search compares every row instead, and its answer is exact, until the column first holds 256 different vectors, where a filter selects 200 rows or fewer (the length of the [search list](#search-list)), and in a database in memory.

- The graph is made when the column holds 256 vectors that are clearly different, and each transaction after that brings it up to date as it commits. The rows of one transaction go into the graph together, on up to eight threads, so 1,000 rows in one transaction take much less time than 1,000 transactions. A search sees the rows of its own transaction: it compares the rows that are not in the graph yet one by one.
- The commit does that work, so Ctrl-C, a check that stops statements, or a full disk can make the `COMMIT` fail, and then nothing of the transaction is kept.
- Rows that hold the same vector, byte for byte, are one node of the graph, however many they are. A search returns them from the smallest ID on.
- The graph takes space in the file and time on each write. The table keeps the original vectors. The graph stores codes (8 bits per dimension by default) and links. Before the graph is there, the index keeps up to 255 vectors of its own.
- Ordinary writes keep the graph current. If the distribution of vectors changes substantially, [check recall before rebuilding](#when-to-rebuild-a-vector-index). After a change of the embedding model, drop the index, write the new vectors, and create it again. Vectors from different models cannot be compared.
- With `cosine`, a vector of only zeros has no direction and is at distance 1 from every other. The graph puts it last, so a search can leave it out.
- `CREATE VECTOR INDEX` over rows that are there makes the graph on up to eight threads. Ctrl-C, or a check that stops statements, takes effect only when the graph is done.
- A database in memory (`:memory:`) has no graph, so every search of it is exact and reads every row.
- One index covers one column and has one metric, `cosine` or `euclidean` (`l2` in SQL).

### When to rebuild a vector index

The graph chooses a center and scale from a sample of the vectors when it starts. It keeps both as rows change. If a rolling window moves far from that sample, the codes can miss close neighbors before the search ranks candidates by their original vectors. This was especially pronounced with 4-bit codes in [a synthetic test](https://github.com/humemai/humemdb/issues/1252#issuecomment-8227452382).

For representative queries, compare the IDs from the index with an exact scan of the same rows. In SQL, add `+ 0` to the distance expression to force a scan, as in `ORDER BY vector_distance(embedding, ?1, 'l2') + 0 LIMIT 10`. If the fraction of exact neighbors found has fallen below what you need, try a rebuild and repeat the comparison.

In one [transaction](transactions.md), run `DROP INDEX name` and repeat the original `CREATE VECTOR INDEX` statement with the same options. When there are enough distinct vectors, this computes a new center, scale, and codes from the current rows. The table and its IDs stay intact. Repeating `CREATE VECTOR INDEX IF NOT EXISTS` with the same options leaves the existing index in place. The rebuild holds the writer until the transaction ends.

### A vector index on relationships

An agent that stores each fact as an edge between two entities searches the facts by an embedding on the edge. The same index works on an edge table, with Neo4j's syntax: the relationship type that [`CREATE REL TABLE`](mapping.md#declaring-a-graph-in-graph-terms) declares, whose vector is a column of the edge table.

```python
# a graph of its own, in a database of its own (a database holds one graph)
facts = humemdb.connect(":memory:")
facts.executescript(
    """
    CREATE NODE TABLE Entity(id INT64 PRIMARY KEY, name STRING);
    CREATE REL TABLE LIKES(FROM Entity TO Entity, id INT64, owner STRING, embedding BLOB);
    INSERT INTO Entity VALUES (1, 'Ada'), (2, 'Tea'), (3, 'Jazz');
    INSERT INTO LIKES(id, src, dst, owner, embedding) VALUES
        (1, 1, 2, 'ada', vector_from_json('[1.0, 0.0]')),
        (2, 1, 3, 'ada', vector_from_json('[0.0, 1.0]')),
        (3, 2, 3, 'bob', vector_from_json('[0.9, 0.1]'));
    """
)
facts.cypher(
    """
    CREATE VECTOR INDEX fact_embedding IF NOT EXISTS FOR ()-[r:LIKES]-() ON r.embedding
    OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}
    """
)

near = facts.cypher(
    "CALL db.index.vector.queryRelationships('fact_embedding', 2, $vector) "
    "YIELD relationship, score RETURN relationship.id AS id",
    vector=[1.0, 0.0],
)
print(near.data())

inside = facts.cypher(
    "MATCH ()-[r:LIKES]-() "
    "SEARCH r IN (VECTOR INDEX fact_embedding FOR $vector WHERE r.owner = $owner LIMIT 1) "
    "SCORE AS score RETURN r.id AS id",
    vector=[1.0, 0.0],
    owner="bob",
)
print(inside.data())
```

```text
[{'id': 1}, {'id': 3}]
[{'id': 3}]
```

The index is the node index with the edge table in place of the node table: its tables, three triggers on the edge table, and, for a key that is not an integer, the key table of [Text keys](#text-keys). Rows follow every write to the edge table, through Cypher or through SQL, and `DROP INDEX fact_embedding` removes it. `queryRelationships(name, k, vector)` yields `relationship` and `score`, with the scores of `queryNodes`. The `SEARCH` form is `MATCH ()-[r:TYPE]-() SEARCH r IN (VECTOR INDEX name FOR $vector [WHERE filter] LIMIT k) [SCORE AS s]`: Neo4j's grammar takes a relationship variable there, and the filter reads the properties of `r`.

- The relationship type must be the one of an edge table of the mapping, with a key of one column, as every table that `CREATE REL TABLE` declares has. A relationship that is a foreign key of a node table has no table of its own and holds no properties, so the command is refused with that fix, as is a type that no table carries, and an edge table with a composite key, such as one that inference maps from a table keyed by its two foreign keys.
- Only the edges that `MATCH ()-[r:TYPE]-()` binds are hits. The search leaves out a row of the edge table whose `src` or `dst` is `NULL` or has no node before it takes the nearest `k`, so it returns `k` hits when the table holds that many valid edges, and a node deleted later takes its edges out of the results at once. The search first takes the plain nearest `k`, and keeps them when every one has both ends; only when one does not, it ranks the rows that pass, which reads the whole table. Such a row can only exist when a column allows `NULL`, a foreign key is not enforced, or a row already breaks it; with `NOT NULL` on both columns, enforced foreign keys, and no existing violation, the check removes nothing.
- The check looks up each end by the column that `REFERENCES` names in the node table, so that column needs an index, as it has when it is the primary key (the usual mapping) or carries a `UNIQUE` constraint. Without one, each lookup scans the node table: `2 * k` lookups when every nearest hit has both ends, and up to two for each row of the edge table in the fallback of the bullet above. Measured for `queryRelationships(name, 10, vector)` on 10,000 edges and 100,000 nodes, release build, median of 30 calls: 2.31 ms with a unique index on the referenced column, 35.36 ms without one. A `MATCH` through that column scans the node table in the same way. `CREATE INDEX node_table_column ON node_table (column)` removes the cost; `CREATE UNIQUE INDEX` does too, but fails when the values repeat.
- The relationship is yielded alone: `startNode(r)` and `endNode(r)` of it are not supported, and the pattern of the `SEARCH` has bare nodes at both ends. Match the relationship by its key afterwards to reach its ends.

### Similarity of two vectors in a query

`vector.similarity.cosine(a, b)` and `vector.similarity.euclidean(a, b)` are the functions of Neo4j. They give the score that a vector index gives (`(1 + cos) / 2` for cosine, `1 / (1 + d^2)` for euclidean, where `d` is the distance), so a statement can order or filter by the similarity of a column, a parameter, or a list, with or without an index. Each argument is a list of numbers: a list literal, a parameter, or a property that holds a vector (a column under a vector index, or a `JSON` column). The example is the table of [the search above](#keyword-and-vector-search):

```python
ranked = conn.cypher(
    "MATCH (d:doc) RETURN d.title AS title, "
    "round(vector.similarity.cosine(d.embedding, $vector) * 1000) AS score "
    "ORDER BY vector.similarity.cosine(d.embedding, $vector) DESC",
    vector=[0.1, 0.9, 0.0],
)
print(ranked.data())
```

```text
[{'title': 'green pear', 'score': 997.0}, {'title': 'red apple', 'score': 555.0}]
```

| Case | Result |
|---|---|
| Either argument is null | null |
| The two lists have different lengths | `ArgumentError`, as in Neo4j |
| A list is empty or holds a value that is not a number | `ArgumentError` |
| Cosine of a vector whose elements are all zero | `ArgumentError`, where `vector_distance` answers 1 |
| An argument that is not a list (a string, a number) | `SyntaxError`, as in Neo4j |

The numbers are read as 32-bit floats, as Neo4j does, so a result agrees with Neo4j to about 7 digits (about 3 for [float16 vectors](#half-size-vectors-float16)). A filter in the `MATCH` applies before the ranking, so the function ranks exactly the rows that the filter selects (`MATCH (m:memory {user_id: 'u1'}) RETURN m.id ORDER BY vector.similarity.cosine(m.embedding, $q) DESC LIMIT 2` gives the two best of one user's rows). `db.index.vector.queryNodes` ranks first and filters after, which gives fewer rows when the filter is selective. The function reads every row it is asked about, so its time grows with the rows that the filter selects: to find the nearest rows of a large table, use `db.index.vector.queryNodes`, which uses the index. Other `vector.*` functions are refused.

### Text keys

A search index finds a row by an integer. When the key of the node table is an integer, that integer is used. For any other key, such as a text id, the command makes one more table in your file, the key table `humemdb_key_<index name>`, with a `rid INTEGER PRIMARY KEY AUTOINCREMENT` and the node key, unique. The search index holds `rid`, and a search maps it back to the key. The FTS5 table of a text key keeps its own copy of the text. Each index has its own key table. HumemDB makes a key table only when you run `CREATE FULLTEXT INDEX` or `CREATE VECTOR INDEX`, writes it to `humemdb_objects`, and `DROP INDEX` removes it.

```python
conn.executescript(
    """
    CREATE TABLE note(id TEXT PRIMARY KEY, body TEXT);
    INSERT INTO note VALUES ('n1', 'red apple'), ('n2', 'green pear');
    """
)
conn.cypher("CREATE FULLTEXT INDEX note_body IF NOT EXISTS FOR (n:note) ON EACH [n.body]")
conn.execute("INSERT OR REPLACE INTO note VALUES ('n1', 'ripe plum')")
for word in ("apple", "plum"):
    found = conn.cypher(
        "CALL db.index.fulltext.queryNodes('note_body', $word) YIELD node RETURN node.id AS id",
        word=word,
    )
    print(word, found.data())
```

```text
apple []
plum [{'id': 'n1'}]
```

- A row whose key is `NULL` (SQLite allows it in a text key) is not searched.
- The key table compares keys as your table does, so keys that differ only in case are one key when the column is `COLLATE NOCASE`.
- A composite key is refused, since a row has no single value to give the search table.
- A text key costs a little space and time. At 20,000 rows of 30 words and a 384-number vector, a text key against an integer key takes a file 7% larger, 26% more time to insert 1,000 rows, and 0.24 ms against 0.14 ms for a full-text search; a vector search takes the same time (13.9 ms against 13.9 ms). The figures are medians of 3 runs on one laptop, so read the ratios.

### Recursive triggers

HumemDB sets `PRAGMA recursive_triggers = ON` on every connection it opens. SQLite fires the delete triggers of a row that `INSERT OR REPLACE` removes only with this on, and the triggers of a search index need them to take the old row out of the index. Without it, a full-text search returns a row for text that the row no longer holds ([#243](https://github.com/humemai/humemdb/issues/243)).

The setting changes what your own triggers do, on every table of the file:

- A `DELETE` trigger of yours fires for a row that `INSERT OR REPLACE` or `REPLACE` removes. SQLite does not fire it by default.
- A trigger that writes to its own table can fire itself, up to SQLite's limit of 1,000 levels.

If you need the old behaviour, `PRAGMA recursive_triggers = OFF` works on the writer, and then `INSERT OR REPLACE` is not safe on a table with a full-text index.

Another program that writes the file with the setting off, as the `sqlite3` shell does, gets the old results:

- For an integer key, a full-text search can return a row for old text after `INSERT OR REPLACE`. For a text key it stays right.
- A vector search stays right, and such a program cannot replace a row of a table with a vector index at all, since it does not have the functions of its triggers.

## Vector distance in SQL

These functions are built in, so SQL can rank rows by a vector without an index, whatever the type of the table's key.

| Function | Result |
|---|---|
| `vector_from_json(text)` | the vector of a JSON array of numbers, as 32-bit floats in a blob; null gives null |
| `vector16(x)` | the vector as [16-bit floats](#half-size-vectors-float16) in a blob of half the size, from a blob or a JSON array; null gives null (from 0.9.0) |
| `vector_int8(x)`, `vector_uint8(x)`, `vector_bit(x)` | a blob of [`int8`, `uint8`, or bits](#int8-uint8-and-bit-vectors), from a JSON array of numbers that the type holds, or from the bytes of the numbers; null gives null (from 0.13.0) |
| `vector_sq8(x)`, `vector_sq4(x)`, `vector_sq2(x)` | a blob of [8, 4, or 2-bit codes](#sq8-sq4-and-sq2-vectors) of the numbers of a JSON array or a vector blob; null gives null (from 0.14.0) |
| `binary_quantize(x)` | [the bits of a vector](#bits-of-a-float-vector), 1 where a number is above 0, from a JSON array or a vector blob; null gives null (from 0.14.0) |
| `vector_to_json(blob)` | the JSON array of a vector; null gives null |
| `vector_distance(a, b, metric)` | the distance: for `'cosine'` it is `1 - cos`, which is 0 for the same direction, 2 for the opposite one, and 1 when either vector is all zeros; for `'l2'` the Euclidean distance; for `'ip'` the negative inner product; for `'hamming'` the count of places where two bit vectors differ. Null gives null |

Two vectors of different lengths are an error. SQLite sorts null first, so leave out the rows that have no vector. The query reads every row of the table, so its time grows with the table.

```python
import json
import humemdb

notes = humemdb.connect(":memory:")
notes.executescript(
    """
    CREATE TABLE note(id TEXT PRIMARY KEY, body TEXT, embedding BLOB);
    INSERT INTO note VALUES
        ('n1', 'apple pie', vector_from_json('[1, 0, 0]')), ('n2', 'pear tart', vector_from_json('[0, 1, 0]')), ('n3', 'plum jam', NULL);
    """
)
nearest = notes.execute(
    """
    SELECT id, vector_distance(embedding, vector_from_json(?), 'cosine') AS distance
    FROM note
    WHERE embedding IS NOT NULL
    ORDER BY distance
    LIMIT 2
    """,
    (json.dumps([0.1, 0.9, 0.0]),),
).fetchall()
for note_id, distance in nearest:
    print(note_id, round(distance, 4))
print(notes.execute("SELECT vector_to_json(embedding) FROM note WHERE id = 'n1'").fetchone()[0])
print(round(notes.execute("SELECT vector_distance('[1, 0]', '[0, 1]', 'l2')").fetchone()[0], 4))
try:
    notes.execute("SELECT vector_distance('[1, 0]', '[1]', 'cosine')").fetchall()
except humemdb.Error:
    print("error")
```

```text
n2 0.0061
n1 0.8896
[1,0,0]
1.4142
error
```

## Vector search in SQL

`vector_distance(a, b, metric)` is the function to rank by, and `CREATE VECTOR INDEX` is the statement that makes the index it uses, so a SQL user and an agent that writes SQL never need Cypher for a nearest-rows search. Neither name belongs to one backend: the SQL stays the same when the engine under the index changes.

| Statement | What it does |
|---|---|
| `CREATE VECTOR INDEX [IF NOT EXISTS] name ON table(column) [WITH (metric = 'cosine', dimensions = N, type = 'float16')]` | makes the index that `CREATE VECTOR INDEX ... FOR (n:Label) ON n.column` makes in Cypher, so `db.index.vector.queryNodes(name, ...)` searches it too. `metric` is `'cosine'` (the default) or `'l2'`. `type` is `'float32'` (the default) or [`'float16'`](#half-size-vectors-float16). The dimensions are read from the first vector in the column; an empty column needs `dimensions`. Without `IF NOT EXISTS`, a name that is taken is an error. `DROP INDEX name` removes it, in SQL and in Cypher |
| `vector_distance(a, b, metric)` | the exact distance between two vectors: `1 - cos` for `'cosine'`, the Euclidean distance for `'l2'`, the negative inner product for `'ip'` (no index serves it), and the count of places that differ for `'hamming'` between [bit vectors](#int8-uint8-and-bit-vectors). A smaller number is nearer. Each vector is a float32 blob (`dimensions * 4` bytes), a [float16](#half-size-vectors-float16) blob, or a JSON array as text such as `'[0.1, 0.9]'`; null gives null |
| `SELECT ... FROM t ORDER BY vector_distance(column, ?, 'metric') [ASC] LIMIT k` | the `k` nearest rows. Over a column with a vector index of that metric, the statement is answered from the index: it walks the graph and can miss a row ([exact or approximate](#exact-or-approximate)). Otherwise it is an exact scan of the table |

```python
import humemdb

db = humemdb.connect(":memory:")
db.executescript(
    """
    CREATE TABLE memory(id INTEGER PRIMARY KEY, owner TEXT, body TEXT, embedding BLOB);
    INSERT INTO memory VALUES
        (1, 'ada', 'apple pie', vector_from_json('[1, 0, 0]')),
        (2, 'bob', 'pear tart', vector_from_json('[0, 1, 0]')),
        (3, 'ada', 'plum jam', vector_from_json('[0.7, 0.7, 0]'));
    CREATE VECTOR INDEX memory_embedding ON memory(embedding) WITH (metric = 'cosine');
    """
)
query = "[0.1, 0.9, 0.0]"
for row in db.execute(
    """
    SELECT id, round(vector_distance(embedding, ?1, 'cosine'), 4) AS distance
    FROM memory
    ORDER BY vector_distance(embedding, ?1, 'cosine')
    LIMIT 2
    """,
    (query,),
):
    print(row)
print(
    db.execute(
        "SELECT id FROM memory WHERE owner = 'ada' ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1",
        (query,),
    ).fetchall()
)
try:
    db.execute("SELECT vector_distance(embedding, '[1, 0]', 'cosine') FROM memory").fetchall()
except humemdb.Error as e:
    print(e)
```

```text
(2, 0.0061)
(3, 0.2191)
[(3,)]
SQLite: vector_distance: the vectors differ in length (3 and 2 floats): the query vector must have the dimensions of the column
```

### pgvector operators

An agent or a user who writes pgvector's SQL gets the same answers. The three distance operators are read as `vector_distance` with pgvector's definitions, so `ORDER BY embedding <=> ? LIMIT 10` is answered from the index exactly as the `vector_distance` form is, and an operator works in a `SELECT` list and a `WHERE` too.

| Operator | pgvector's meaning | Same as |
|---|---|---|
| `a <=> b` | cosine distance, `1 - cos` | `vector_distance(a, b, 'cosine')`, index-served |
| `a <-> b` | Euclidean (L2) distance | `vector_distance(a, b, 'l2')`, index-served |
| `a <#> b` | the negative inner product (a smaller number is a larger inner product, so an ascending `ORDER BY` ranks by the inner product, largest first) | `vector_distance(a, b, 'ip')`, an exact scan: no index ranks by it |
| `a <~> b` | Hamming distance of two bit vectors | `vector_distance(a, b, 'hamming')`, index-served |

```python
import humemdb

db = humemdb.connect(":memory:")
db.executescript(
    """
    CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB);
    INSERT INTO memory VALUES
        (1, vector_from_json('[1, 0]')),
        (2, vector_from_json('[0, 2]')),
        (3, vector_from_json('[3, 4]'));
    """
)
print(
    db.execute(
        "SELECT id, round(embedding <=> ?1, 4), round(embedding <-> ?1, 4), round(embedding <#> ?1, 4) "
        "FROM memory WHERE embedding <-> ?1 < 4 ORDER BY embedding <#> ?1 LIMIT 2",
        ("[3, 4]",),
    ).fetchall()
)
try:
    db.execute("SELECT id FROM memory ORDER BY embedding <=> ?1::halfvec LIMIT 1", ("[3, 4]",))
except humemdb.ProgrammingError as e:
    print(e)
```

```text
[(3, 0.0, 0.0, -25.0), (2, 0.2, 3.6056, -8.0)]
misuse: `::halfvec` is not supported: drop the cast, or write `::vector`, since a column of another type is searched with the same query vectors; vector16(x), vector_int8(x), vector_uint8(x), vector_bit(x), vector_sq8(x), vector_sq4(x), and vector_sq2(x) make vectors of the other types
```

- Write the query vector as a parameter bound to a float32 blob or to a JSON array text, as a text literal `'[1,2,3]'`, or as `vector_from_json(?)`. A `::vector` or `::vector(3)` cast after an operand is dropped, since a text or blob is a vector as it is; any other cast (`::halfvec`, `::sparsevec`) is refused with the fix named.
- PostgreSQL's `::type` cast of a value that is not a vector (`created::date`, `id::text`) is not read: HumemDB's SQL is SQLite's, which has no such cast. A statement that fails on it is refused with the SQLite form: `date(x)`, `datetime(x)`, `CAST(x AS INTEGER)`, `CAST(x AS REAL)` or `CAST(x AS TEXT)` (#618).
- The operators have no precedence of their own: the statement is rewritten before SQLite reads it, so each operand is one name, parameter, literal, function call, or parenthesised expression. An operand beside `+`, `-`, `*`, `/`, `||`, or beside another distance operator (`a <=> b <=> c`) is refused with the fix: wrap it in parentheses. A distance compares like a number: `WHERE a <=> ? < 0.5`.
- One difference from pgvector: the cosine distance of a zero vector is 1 here (pgvector gives NaN), so a zero vector ranks as far from every query without breaking the sort. A vector of the wrong length is an error in both.
- pgvector's index statement is read as `CREATE VECTOR INDEX` (#617): `CREATE INDEX [IF NOT EXISTS] name ON table USING hnsw (embedding vector_cosine_ops)`, or `USING ivfflat`, or `vector_l2_ops`. SQLite's `CREATE INDEX` has no `USING`, so no SQLite statement changes its answer. The method word is an alias: it chooses no algorithm, and the index is HumemDB's own, a DiskANN graph in tables named `humemdb_vector_<name>_...`, never `hnsw`. The operator class sets the metric: `vector_cosine_ops` is `'cosine'` and `vector_l2_ops` is `'l2'`. Use `halfvec_cosine_ops` and `halfvec_l2_ops` for float16. The [code width](#vector-storage-and-index-codes) and the [graph settings](#graph-settings) are the only supported `WITH` options. A `WITH (m = 16, ef_construction = 64)` or `WITH (lists = 100)` list is refused with the fix (drop the `WITH` clause: HumemDB picks its own parameters), never ignored. `vector_ip_ops` is refused too, since no index ranks by the inner product (`<#>` runs as an exact scan), as is any other operator class or method word.

What the index changes and what it does not:

- With the index the search reads a small part of the rows, and the result is approximate; without it every row is compared, and the result is exact ([exact or approximate](#exact-or-approximate)). The `SELECT` is recognised by its shape and nothing more: one table (an alias is fine) or [a join](#joins-in-a-nearest-rows-search), `ORDER BY vector_distance(...)`, or the name that the list gives to it (`vector_distance(...) AS distance ... ORDER BY distance`), as the only sort key with `ASC` or no direction, and a `LIMIT` that is a number or a parameter. It may be the whole statement, or stand in a `WITH` or a subquery, which is how to do more with the nearest rows. A query vector may be a parameter, a JSON text, or a call such as `vector_from_json(?)`, but not a column. Any other `SELECT` runs as SQLite runs it, which is the exact scan. `EXPLAIN QUERY PLAN` tells the two apart: its plan names `humemdb_vector_search` where the index is asked.
- A search runs on the writer connection (a statement that mentions `vector_distance` is not given to a reader), and its cost is one index search.
- A `WHERE` filter is applied inside the search: the result is the `k` nearest of the rows that pass it, never the `k` nearest of the table with some of them removed. The rows that pass are selected first, through an ordinary index of the filtered column where there is one, and the vector index ranks those, as for [a filtered search in Cypher](#exact-or-approximate). Make such an index (`CREATE INDEX memory_owner ON memory(owner)`) for each column you filter by: without it SQLite reads the whole table, vectors included, to find the rows. Two filters are answered by an exact scan instead: one that uses a name the `SELECT` list gives to an expression, and one that holds a `vector_distance(...)`, such as `WHERE vector_distance(embedding, ?1, 'cosine') < 0.3`.
- A row whose vector is null has no distance. SQLite sorts null first, so the exact scan puts such rows first; the index holds none of them, so the search answered from it leaves them out. Add `WHERE embedding IS NOT NULL` to leave them out in both; the index still answers.
- `DESC`, a second sort key, `OFFSET`, and a `GROUP BY` in the same `SELECT` are exact scans; put the nearest-rows `SELECT` in a `WITH` and do the rest outside it. In a statement that writes, every search is an exact scan. The metric of the statement must be the one of the index: an index of `'cosine'` does not answer `'l2'`.

#### Joins in a nearest-rows search

The vectors often stand in a table of their own, and the filter reads another one. Both forms use the vector index:

```python
import humemdb

with humemdb.connect("records.db") as db:
    db.executescript("""
        CREATE TABLE records(id INTEGER PRIMARY KEY, title TEXT, year INTEGER);
        CREATE INDEX records_year ON records(year);
        CREATE TABLE vectors(id INTEGER PRIMARY KEY, embedding BLOB);
        INSERT INTO records VALUES (1, 'old', 1920), (2, 'middle', 1970), (3, 'late', 1980);
        INSERT INTO vectors VALUES (1, vector_from_json('[1, 0]')),
            (2, vector_from_json('[0, 1]')), (3, vector_from_json('[1, 1]'));
        CREATE VECTOR INDEX vectors_embedding ON vectors(embedding) WITH (metric = 'cosine');
    """)
    join = """
        SELECT v.id, r.title
        FROM vectors v JOIN records r ON r.id = v.id
        WHERE r.year BETWEEN 1950 AND 1987
        ORDER BY vector_distance(v.embedding, ?, 'cosine')
        LIMIT 10"""
    inside = """
        SELECT id
        FROM vectors
        WHERE id IN (SELECT id FROM records WHERE year BETWEEN 1950 AND 1987)
        ORDER BY vector_distance(embedding, ?, 'cosine')
        LIMIT 10"""
    print(db.execute(join, ("[1, 0]",)).fetchall())
    print(db.execute(inside, ("[1, 0]",)).fetchall())
```

```text
[(3, 'late'), (2, 'middle')]
[(3,), (2,)]
```

- The answer is that of the join: its first rows by distance. A vector that is in the join with three rows of the other table is three rows of the answer.
- Make an index on the filtered column of the other table: `CREATE INDEX records_year ON records(year)`. These two forms are the fastest where `id` is the `INTEGER PRIMARY KEY` of the table of vectors: the keys are read from `records` alone.
- It can be any number of tables with `JOIN`, `CROSS JOIN`, commas, and `LEFT JOIN`, with the table of vectors anywhere but on the right of a `LEFT JOIN`. `NATURAL`, `RIGHT`, and `FULL` joins are exact scans, and so is a join that reads a random number or a `LIMIT`, in a subquery, a `WITH`, or a view: its rows are read twice, and could be other ones the second time.

What is refused, with the fix in the error:

| Statement | Error says |
|---|---|
| vectors of different lengths | the query vector must have the dimensions of the column |
| text that is not a JSON array of numbers | pass a JSON array, a float32 blob, or `vector_from_json('[...]')` |
| a metric other than `'cosine'` and `'l2'` | use `'cosine'` or `'l2'` |
| a number, or a blob that is no vector (not a multiple of 4 bytes, and not float16) | bind the query vector as a blob or as `'[...]'` text |
| `CREATE VECTOR INDEX` of an empty column | add `WITH (dimensions = N)` |
| `CREATE VECTOR INDEX` of a name that exists | write `IF NOT EXISTS`, or drop the index first |
