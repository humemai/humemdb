# Cypher semantics over SQL, and how writes translate

Research note, 2026-11-30, for issues #36 and #35. The SQL here is written by hand: there is no translator yet. The tables, relationship kinds, and node keys that these reads and writes act on are those of the [mapping model](cypher-mapping.md) ([#32](https://github.com/humemai/humemdb/issues/32)).

**Decided, 2026-11-30 (the current decision, open to change):** version 0 writes are SQLite only, `MERGE` is for one node covered by a unique constraint, and division by zero and overflow raise an error. Refusals name the fix, and names that the schema does not have may be written into generic tables made on request. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- Deciding type mismatches at compile time is not enough on SQLite, where one column can hold values of several types. In [graph storage designs](graph-storage-designs.md), after one property held `0.9`, `'certain'`, and `'0.95'`, the plain filter `confidence > 0.5` returned facts [1, 2, 3] in all four designs, where Cypher returns [3]. A compiler has to add a type test (`typeof` or `json_type`).
- Version 0 refuses unknown names, `SET n:Label`, and `MERGE` without a unique constraint. [Graph first use](graph-first-use.md) proposes to allow all three inside generic tables that a database asks for, and to keep the refusals elsewhere ([#62](https://github.com/humemai/humemdb/issues/62)).
- The [landscape note](landscape.md) would build writes only after outside users want the Cypher path, while [engine prior work](engine-prior-work.md) counts writes as part of the narrow gap ([#58](https://github.com/humemai/humemdb/issues/58)).
- 2026-12-01: writes over mapped tables moved into the first release ([#226](https://github.com/humemai/humemdb/issues/226)). An [outside survey](cypher-writes-survey.md) adds how Neo4j, SQLite, other engines, and agent frameworks treat writes.
- Raising on division by zero relies on a registered function. For connections without one, engine prior work proposes SQL that fails on purpose.

## How this was checked

`experiments/cypher/diff.py` loads one small graph into Neo4j 2026.10.2 and, as mapped tables, into SQLite 3.54.1, DuckDB 2.0.1, and PostgreSQL 19. It runs 38 read rules and 16 write statements and compares rows, or the whole graph after a write. The toy data has parallel relationships, a self loop, nulls, a non-ASCII name, a name with `%` and `_`, and an isolated node.

| cases | database | proposed SQL agrees with Neo4j | simple translation differs |
|---|---|---|---|
| reads | sqlite | 37 of 38 | 19 of 22 |
| reads | duckdb | 38 of 38 | 19 of 22 |
| reads | postgres | 38 of 38 | 17 of 22 |
| writes | sqlite | 16 of 16 | 1 of 3 |
| writes | duckdb | 16 of 16 | 3 of 3 |
| writes | postgres | 16 of 16 | 2 of 3 |

## Read rules

| Cypher rule | SQL | simple translation differs on | proposed SQL still differs on |
|---|---|---|---|
| a relationship is used once per MATCH pattern | `r2.id <> r1.id` for every pair of relationships that could be the same | sqlite, duckdb, postgres |  |
| uniqueness covers all comma-separated patterns of one MATCH | the same condition across comma patterns | sqlite, duckdb, postgres |  |
| two MATCH clauses may reuse a relationship | no condition between two `MATCH` clauses | sqlite, duckdb, postgres |  |
| nodes may repeat inside a pattern | no condition on nodes | sqlite, duckdb, postgres |  |
| an undirected pattern matches both directions and a self loop once | `UNION ALL` of both directions | none |  |
| self loop in an undirected pattern | the reverse branch adds `a <> b` | sqlite, duckdb, postgres |  |
| parallel relationships give one row each | never `DISTINCT` or `EXISTS` to join a bound relationship | sqlite, duckdb, postgres |  |
| OPTIONAL MATCH binds the whole pattern or nothing | `LEFT JOIN (inner join of the whole optional pattern)` | sqlite, duckdb, postgres |  |
| WHERE of an OPTIONAL MATCH filters the optional part only | the predicate goes into `ON` | sqlite, duckdb, postgres |  |
| count(x) skips unmatched rows, count(*) does not | `count(key)` for `count(r)` |  |  |
| <> never matches null | plain `<>` |  |  |
| IN over a list with null is unknown | plain `IN` |  |  |
| ascending order puts null last | always write `NULLS LAST` | sqlite |  |
| descending order puts null first | always write `NULLS FIRST` | sqlite, duckdb |  |
| collect() drops nulls | `FILTER (WHERE x IS NOT NULL)` | sqlite, duckdb, postgres |  |
| collect() over no rows is an empty list | `coalesce(list, empty)` (DuckDB, PostgreSQL) | duckdb, postgres |  |
| sum() over no rows is 0, avg() is null | `coalesce(sum(x), 0)` | sqlite, duckdb, postgres |  |
| the grouping key is the node, not its printed properties | group by the node key, not the printed columns |  |  |
| count(DISTINCT node) | `count(DISTINCT key)` |  |  |
| integer divided by integer is an integer | `//` on DuckDB, `/` elsewhere | duckdb |  |
| integer division by zero is an error | native error on PostgreSQL, `//` on DuckDB; SQLite needs a registered function that raises |  | sqlite |
| % keeps the sign of the dividend, ^ gives a float | `power()` as a float; cast float literals to double |  |  |
| round() on a negative half | `floor(x + 0.5)` on a double (PostgreSQL rounds a double half to even) | sqlite, duckdb, postgres |  |
| a number never equals a string | decide at compile time: different types compare as false | sqlite, duckdb, postgres |  |
| toInteger() of text that is not a number is null | `TRY_CAST` on DuckDB; a guarded cast elsewhere | sqlite, duckdb, postgres |  |
| STARTS WITH is case sensitive | `substr` comparison or `starts_with`, never `LIKE` | sqlite |  |
| CONTAINS takes % and _ literally | `instr` or `strpos`, never `LIKE` | sqlite, duckdb, postgres |  |
| toUpper() is Unicode | database function; SQLite needs a Unicode function registered (see below) |  |  |
| substring() counts from 0 | add 1 to the start | sqlite, duckdb, postgres |  |
| + joins a string and a number | `\|\|` with an explicit cast |  |  |
| UNWIND keeps null elements | `json_each` / `unnest` |  |  |
| UNWIND null gives no row | the same |  |  |
| IN with one list parameter | one list parameter: `json_each($x)`, `list_contains($x, v)`, `v = ANY($x)` |  |  |
| list indexing starts at 0 and accepts -1 | shift the index; negative indexes per dialect |  |  |
| *1..3 returns one row per path without a repeated relationship | recursive CTE that carries the used relationship keys | sqlite, duckdb, postgres |  |
| *0..1 includes the start node | the start node as its own branch |  |  |
| a pattern predicate is a semi join | `NOT EXISTS` |  |  |
| ORDER BY and LIMIT in WITH apply before the next MATCH | `WITH` is a sub-query |  |  |

Rules that need care beyond the table:

| topic | rule for version 0 |
|---|---|
| `upper`, `lower` | SQLite changes ASCII letters only (`upper('é')` stays `é`), unless it is built with ICU. The test case passes only because the name's non-ASCII letter is already a capital, so `humemdb` registers its own functions on SQLite |
| division by zero | SQLite returns null from `1/0`; register a function that raises, or document the difference. Recommendation: raise |
| integer overflow | SQLite turns an overflowing `+` into a float, DuckDB and PostgreSQL raise. Recommendation: raise, through the same functions |
| mixed types | a comparison between known different types compiles to false (or null for `<`). A property stored with several types is refused unless declared |
| ordering across types, `NaN` | refused: no database orders mixed values as Cypher does, and each treats `NaN = NaN` as true or turns it into null |
| lists of mixed types | refused on DuckDB and PostgreSQL, which reject them |
| regular expressions, temporal values, quantifiers, comprehensions | not in version 0 |

## Writes

Recommendation: version 0 writes on **SQLite only**. One Cypher statement is one transaction. All matches are read before the first write (saved in a temporary table), then the write clauses run in order, one statement per `SET` item.

| Cypher | edge table relationship | foreign key relationship | node |
|---|---|---|---|
| `CREATE` | `INSERT ... SELECT` over the matched rows | `UPDATE` the empty column; refused if it is already set | `INSERT`; the key is given or generated by the table |
| `SET x.p = v`, `SET x += map` | `UPDATE` | refused: it has no properties | `UPDATE`; key and relationship columns refused |
| `REMOVE x.p`, `SET x.p = null` | `UPDATE ... = NULL` | refused | `UPDATE ... = NULL` |
| `DELETE x` | `DELETE` the row | `UPDATE` the column to null | guard (any relationship, including its own foreign keys, aborts), then `DELETE` |
| `DETACH DELETE n` | `DELETE` incident rows | set referencing columns to null; refused if `NOT NULL` | after the relationships, `DELETE` |
| `MERGE` node | | | needs a unique constraint over exactly the pattern's properties: update for `ON MATCH`, else insert |
| `MERGE` relationship | later | later | |
| `SET n:Label`, `REMOVE n:Label` | | | refused: the label is the table |

Tested:

| statement run | rule | proposed SQL | simple translation differs on |
|---|---|---|---|
| `CREATE (:Person {id: 7, name: 'Gus'})` | CREATE of a node is one INSERT | all three agree |  |
| `MATCH (a:Person {id: 5}), (b:Person) WHERE b.id < 3 CREATE (a)-[:KNOWS {id: 100 + b.id, since: 2026}]->(b)` | CREATE of a relationship backed by an edge table is one INSERT per matched pair | all three agree |  |
| `MATCH (p:Person {id: 3}), (c:City {id: 3}) CREATE (p)-[:LIVES_IN]->(c)` | CREATE of a foreign-key relationship is an UPDATE of an empty column | all three agree |  |
| `MATCH (:Person {id: 1})-[r:KNOWS]->(:Person {id: 2}) DELETE r` | DELETE of an edge-table relationship deletes its row | all three agree |  |
| `MATCH (:Person {id: 1})-[r:LIVES_IN]->(:City) DELETE r` | DELETE of a foreign-key relationship sets the column to null | all three agree |  |
| `MATCH (p:Person) WHERE p.age > 28 SET p.age = p.age + 1` | SET of a property is an UPDATE | all three agree |  |
| `MATCH (p:Person {id: 1}) SET p.age = null` | SET to null and REMOVE clear the column | all three agree |  |
| `MATCH (a:Person {id:1}), (b:Person {id:3}) SET a.age = b.age, b.age = a.age` | SET items apply from left to right, a later item sees an earlier one | all three agree | duckdb, postgres |
| `MATCH (p:Person {id: 1}) DETACH DELETE p` | DETACH DELETE removes incident rows first, then the node | all three agree |  |
| `MATCH (p:Person {id: 1}) DELETE p` | DELETE of a node that has relationships is an error | all three agree | duckdb |
| `MATCH (p:Person {id: 6}) DELETE p` | a node whose only relationship is its own foreign key is still connected | all three agree | sqlite, duckdb, postgres |
| `MATCH (c:City {id: 1}) DETACH DELETE c` | DETACH DELETE of a foreign-key target nulls the referencing column | all three agree |  |
| `MERGE (c:City {name: 'Leiden'}) ON CREATE SET c.id = 4 ON MATCH SET c.name = 'x'` | MERGE on a unique key creates when absent | all three agree |  |
| `MERGE (c:City {name: 'Delft'}) ON CREATE SET c.id = 4 ON MATCH SET c.name = 'Delft!'` | MERGE on a unique key matches when present | all three agree |  |
| `UNWIND ['Leiden', 'Leiden', 'Delft'] AS n MERGE (c:City {name: n}) ON CREATE SET c.id = 4` | MERGE for several input rows creates once | all three agree |  |
| `MATCH (a:Person {id: 4}), (b:Person {id: 5}) MERGE (a)-[r:KNOWS {since: 2026}]->(b) ON CREATE SET r.id = 200` | MERGE of a relationship between bound nodes inserts when no match exists | all three agree |  |

Facts behind the choices:

- **SQLite reads its own partial update.** A single `UPDATE` with sub-queries on the same table saw rows it had already changed. It happens to give Neo4j's left-to-right result in the test above, and it must not be relied on. One statement per item is correct on all three.
- **DuckDB cannot run graph writes on tables with foreign keys.** In DuckDB 1.1.3, 1.4.5, and 2.0.1, deleting the relationship rows and then the node in one transaction fails, and updating a plain column of a referenced row fails. It also has no `ON DELETE CASCADE` and no savepoints.
- **A hidden cascade changes the graph.** The user's `ON DELETE` actions still apply. `explain` must list the actions of every table a statement writes, and `DELETE` keeps its guard.
- **Upsert is not `MERGE`.** `ON CONFLICT DO NOTHING ... RETURNING` returns no row for an existing key. One upsert statement that meets a key twice updates twice on SQLite, once on DuckDB, and fails on PostgreSQL. For several input rows, run `MERGE` row by row in input order.
- **SQLite gives out the id of a deleted last row again** unless the table uses `AUTOINCREMENT`, so an element id is only stable while the element exists.
- Constraint errors (`NOT NULL`, `CHECK`, unique, foreign key) are passed through with the Cypher span that caused them.

## Open for decision

1. Writes on SQLite only in version 0 (recommended)?
2. `MERGE`: only for one node covered by a unique constraint (recommended), or also relationships between bound nodes, which is safe on SQLite because it has one writer?
3. Division by zero and overflow on SQLite: raise as Cypher does through registered functions (recommended), or accept SQLite's results?
