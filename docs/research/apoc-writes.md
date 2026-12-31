# The APOC calls that write, and `apoc.meta.data`

Design note, 2026-12-31, for [#1285](https://github.com/humemai/humemdb/issues/1285) (items 1 and 3). Nothing here is built.

## Proposal

| procedure | decision | where | whole corpus statements gained |
|---|---|---|---|
| `apoc.meta.data` | build | declared graphs; refused where a name lives in the data | 6 |
| `apoc.merge.relationship` | build | declared graphs and the open graph | 2 on a declared graph, 1 on the open graph |
| `apoc.merge.node` | build, after `merge.relationship` | a `DYNAMIC LABEL` table and the open graph | 1, and LangChain's node import |
| `apoc.create.addLabels` | build as the same mechanism as `SET n:Label` | a `DYNAMIC LABEL` table only; keep refusing on a fixed label and on the open graph | none by the call; `SET n:Label` gains 1, with `merge.relationship` |

`apoc.meta.data` comes first: it only reads, and it gains the most. With all four steps, 10 of the 15 corpus statements that name these procedures run whole on a declared graph. The other 5 need more than these calls.

Today each of the four is refused with `read.call`:

```text
not supported yet (read.call): only the search procedures db.index.fulltext.queryNodes, db.index.vector.queryNodes and db.index.vector.queryRelationships are built; read the SQLite catalog or run the procedure's work in SQL
```

## What else blocks each statement

Measured on `main` at `a7240357`. The corpus has 15 statements and one fragment that name these procedures. Each was edited by hand to take out the APOC call (`merge` written as `MERGE` with a fixed type and label, `addLabels` left out, `meta.data` read from a table with the five columns), then run on a declared graph and with `open_graph=True`. Each refusal was removed in turn until the rest ran or no near substitute was left. "Declared" means a schema that fits the statement: a relationship table with a key of one column, and `DYNAMIC LABEL` where a node has two labels.

| statement | calls | also refused today | whole once built, declared | whole once built, open graph |
|---|---|---|---|---|
| LangChain `_get_rel_import_query`, base label | `merge.relationship` | nothing | yes | yes |
| LangChain `_get_rel_import_query`, no base label | `merge.node`, `merge.relationship` | nothing on one `DYNAMIC LABEL` table | yes | yes |
| cognee `add_edges` | `merge.relationship` | nothing on a declared graph; on the open graph, `SET rel += edge.properties` | yes, where one relationship table fits the ends ([below](#the-variable-that-yield-binds)) | no: that `SET`, and cognee's nodes, made by its other statements, have two labels |
| LlamaIndex `upsert_relations` | `merge.relationship` | `ON CREATE SET source:Chunk` | yes, with `SET n:Label` | no: two labels |
| cognee `add_node` | `addLabels` | `apoc.coll.toSet` (item 2); a list built from a value of the row, set directly or passed through `WITH` | no | no: two labels |
| cognee `add_nodes` | `addLabels` | the same | no | no: two labels |
| neo4j-graphrag `upsert_node_query` | `addLabels` | `SET n += row.properties` on a node that the statement creates; a `CALL (n, row)` subquery that writes and returns nothing; `db.create.setNodeVectorProperty` with a key from the data; `keys()` of a map inside a row | no | no: two labels |
| neo4j-graphrag `upsert_relationship_query` | `merge.relationship` | the same kind of subquery; `db.create.setRelationshipVectorProperty`; `keys()` | no | no |
| LlamaIndex `upsert_nodes` | `addLabels` | `apoc.map.clean` (item 2); `SET e:__Entity__`; a `CALL (e, row)` subquery that writes; `db.create.setNodeVectorProperty`; `WHERE` on a `WITH` after a write; a `MERGE` key from a map inside a row | no | no: two labels |
| GraphRAG entity import | `addLabels` | the map projection `value {.a, .b}`; `replace()` of a value of the row; `db.create.setNodeVectorProperty`; `apoc.text.upperCamelCase`; [relationships next to a `DYNAMIC LABEL` table](#two-things-found-on-the-way) | no | no: two labels |
| LlamaIndex `Neo4jGraphStore` schema, 3 statements | `meta.data` | nothing | yes | refused (the names are in the data) |
| LlamaIndex property graph store schema, 3 statements | `meta.data` | nothing | yes | refused |

Notes on the other constructs:

- `CALL (n, row) { ... }`: [#1281](https://github.com/humemai/humemdb/pull/1281) runs read subqueries only. A subquery without `RETURN` does not parse, and a subquery after a write is refused.
- `db.create.setNodeVectorProperty` and `db.create.setRelationshipVectorProperty` are not built. `SET n.embedding = row.embedding` works where `embedding` is a key of the row itself.
- Two labels: `CREATE` and `MERGE` of `(:__Entity__:Person)` work on a table with `LABEL __Entity__ DYNAMIC LABEL (kind)`. The open graph refuses them: it keeps one label for each node.
- `ID()`, `elementId()`, `timestamp()`, `RETURN DISTINCT 'done'`, and `SET rel += row.properties` (declared, key of one column) work.
- LangChain's node import is not in the corpus: `CALL apoc.merge.node([row.type], {id: row.id}, row.properties, {}) YIELD node`, then an optional `MERGE (d)-[:MENTIONS]->(node)`. Its form with a base label writes `SET source:$(row.type)`, which `SET n:Label` on a `DYNAMIC LABEL` table covers.
- neo4j-graphrag calls `addLabels` only for a server without `SET n:$(row.labels)`.
- Two corpus records differ from their sources. `upsert_relations` reads `Entity` where the source has an empty map (`{{}}` in an f-string), and `upsert_relationship_query` reads `CALL (n, row)` where the source has `CALL (rel, row)`. The table uses the sources.
- LlamaIndex's property graph store also calls `SHOW CONSTRAINTS`, `apoc.schema.nodes`, and `apoc.meta.subGraph` in its schema refresh. The three `meta.data` statements run, the refresh as a whole does not.

## What the procedures do

The behaviour is APOC's, from its Apache-2.0 source ([`Merge.java`](https://github.com/neo4j/apoc/blob/dev/core/src/main/java/apoc/merge/Merge.java), [`Create.java`](https://github.com/neo4j/apoc/blob/dev/core/src/main/java/apoc/create/Create.java), [`Meta.java`](https://github.com/neo4j/apoc/blob/dev/core/src/main/java/apoc/meta/Meta.java)):

- `apoc.merge.node(labels, identProps, onCreateProps, onMatchProps)` is `MERGE (n:labels {identProps}) ON CREATE SET n += onCreateProps ON MATCH SET n += onMatchProps`. An empty `identProps` and a null or empty label are errors.
- `apoc.merge.relationship(start, type, identProps, onCreateProps, end, onMatchProps)` is the same for a relationship. An empty or null type is an error; `identProps` may be empty.
- `apoc.create.addLabels(nodes, labels)` adds the labels and keeps the ones there.

So the two `merge` calls are `MERGE` with two things that Cypher as built does not have: a name that is a value, and a property map that is a value in `ON CREATE SET`. `ON MATCH SET r += $map` runs today for keys that are columns; `ON CREATE SET r += $map` is refused (`write.merge.rel`: write it property by property). The one mechanism to add, the map in the insert, gives both the procedures and the plain clause.

| | table with a fixed label or type | `DYNAMIC LABEL` table | open graph |
|---|---|---|---|
| `merge.relationship` | the relationship table of that type between the two nodes' tables | relationship types are always tables, so as fixed | a declared type where one fits, else a row of `humemdb_open_edge` with the type in `kind` |
| `merge.node` | runs where `labels` is the labels of one table for every row; a label that differs between tables is refused | the label goes in `kind`; the table's own labels are the table's | the label goes in `kind`; two labels are refused |
| `addLabels` | a label the node has already is nothing; another one is refused | sets `kind` where it is null or equal; a different one, or two new ones, are refused | refused (one label for each node) |

### A name that no table declares

On a declared graph it is refused, with the message `MERGE` gives today, which names the `CREATE REL TABLE` to run and the open graph. The name in the message is quoted. Nothing is written for the other rows either. With `open_graph=True` it is a row of the open tables.

### Rows of several types

The compiler knows the two node tables, so it knows the relationship tables that can apply. The statement carries one write for each, and the runner picks by the exact value of the type on each row, in row order. A value that matches none refuses the statement. With `open_graph=True` the statement carries the same writes for the declared types and one more for the open relationships, which takes every other value and binds it as `kind`. A declared type never goes to the open tables.

`merge.node` with a different label on each row does not get this for separate node tables: the next call would not know the table of `source`. It runs on one table, a `DYNAMIC LABEL` one or the open graph.

### The variable that `YIELD` binds

In the two LangChain statements and in `upsert_relations`, nothing reads `rel` afterwards. cognee runs `SET rel += edge.properties` and returns `rel`, and its relationship names differ between rows. The first version lets later clauses read `node` and `rel` only where one table can hold them (the open graph, a `DYNAMIC LABEL` table, or one relationship table between the ends), and refuses the rest with that reason. Reading a variable that may come from several tables is a separate piece of work.

### Property maps

`identProps` is written out in the corpus, and matches as `MERGE` does. For a node its keys are the key or a unique constraint of the table (`{id: row.source}`). For a relationship they need not be unique: the match is on the two ends and these values, and the map may be empty (LangChain) or hold `source_node_id` and `target_node_id` (cognee). `onCreateProps` and `onMatchProps` are values of the row. The runner writes them key by key: a key that is a column goes into it, another goes into the `DYNAMIC PROPERTIES` column, and a table with neither refuses it, with the `ALTER TABLE` to run. A plain `SET rel += map` after the call keeps today's rule. This lifts, for these calls, the rule that a JSON column takes a key only from a map written in the statement, so each value's type is taken from the value at run time. `onCreateProps` goes into the insert. A non-empty `onMatchProps` needs a relationship table with a key of one column. A relationship held by a foreign key takes empty maps only.

The other rules of [`MERGE`](../cypher.md#merge-of-a-node) stay. One of them will show in real data: rows that merge one new entity with different `onCreateProps` are refused, where Neo4j keeps the first. LLM extraction repeats triples, so this needs a decision when it is built.

### Safety

- One statement is one transaction. A refusal or an error on any row leaves nothing.
- A name from data never becomes part of the SQL text. A declared type or label is matched exactly against the mapping's names, and the SQL holds the mapping's identifiers. An open label, type, or property path is a bound parameter. A key with a quote, a backslash, or a control character is refused, as today.
- A statement with `merge` or `addLabels` compiles to a write program, so `read_cypher` and the server's read token refuse it with no code of its own. `explain` shows it as a write.
- `meta.data` is a read and runs with the read token.

## `apoc.meta.data`

LlamaIndex reads `label, other, elementType, type, property`. On a declared graph all five come from the mapping and the column types, with no scan. Tables that share a label give one row for each label and property, not one for each table. Where their columns differ in type, the type is `ANY`. The rows of relationships are merged the same way, with the end labels of all of them in `other`.

| row | `label` | `property` | `type` | `elementType` | `other` |
|---|---|---|---|---|---|
| a node property | each label of the table | the property | its type | `node` | `[]` |
| a relationship from a label | the start label | the relationship type | `RELATIONSHIP` | `node` | the end labels |
| a relationship property | the type | the property | its type | `relationship` | `[]` |

The part of each of the 6 statements after the call runs today over a table with these columns.

Types are APOC's names: `INTEGER`, `FLOAT`, `STRING`, `BOOLEAN`, `DATE`, `DATE_TIME`, `LOCAL_DATE_TIME`, `LIST` for a vector, and `ANY` for a JSON column or a column with no type. Two answers differ from Neo4j, which reports what the data holds: a property or relationship with no rows is listed, and a column with no type has no precise type.

A `DYNAMIC LABEL` or `DYNAMIC PROPERTIES` column and the open graph keep names in the data. Listing them needs a scan of every row, or a sample as APOC takes. The first version refuses the call there, naming the table and the column, and does not return a schema with names missing. `YIELD` of another column of APOC's (`count`, `index`, `unique`, and so on) is refused. The config map is accepted with `sample` and `maxRels` only, which have nothing to sample here.

## Size

| step | touches | new mechanism | gains |
|---|---|---|---|
| `meta.data` | `resolve.rs` (a second kind of procedure), the renderer, `mapping.rs` (rows from the mapping, bound as values), docs, conformance cases | none in the runner | 6 |
| `merge.relationship` | `resolve.rs`, `write/merging.rs`, `write/linking.rs`, the runner in `crates/humemdb`, `open_graph.rs` | a map value in `ON CREATE SET`, and keys of a JSON column taken from a value; one write per type, picked by row; `MERGE` of an open relationship by properties | LangChain base label, cognee `add_edges` |
| `SET n:Label` and `addLabels` | `resolve.rs`, `write.rs` | an update of the label column that refuses a second label | LlamaIndex `upsert_relations` |
| `merge.node` | `resolve.rs`, `write/merging.rs` | a label that is a value | LangChain without base label and its node import |

The largest is `merge.relationship`. `addLabels` on top of `SET n:Label` is small, and by itself makes no corpus statement run: cognee's two need it, `apoc.coll.toSet`, and typed lists from a row.

The open graph does not serve the statements that need two labels (cognee, LlamaIndex, neo4j-graphrag, GraphRAG). Giving an open node several labels is a change of storage and is not proposed here.

## Two things found on the way

Both are on `main` today and are not about APOC.

- On a `DYNAMIC LABEL` table, a row with no label gives `labels(n)` with a null in it: `MERGE (e:__Entity__ {id: 'a'}) RETURN labels(e)` returns `['__Entity__', null]`. Neo4j's `labels()` never holds a null. `SET n:Label` depends on this being right.
- A graph with a `DYNAMIC LABEL` table and another node table refuses to write a relationship to a node of the other table, although `MATCH (x:B)` names it: `MATCH (x:B {id: 1}), (y:A {id: 1}) CREATE (x)-[:r]->(y)` gives `write.create.rel`, "a relationship is created between nodes of one table each". Without the `DYNAMIC LABEL` clause it runs. Any label could also be a value of `kind`, so the node may come from two tables. GraphRAG's chunks and entities hit this.

```sql
CREATE TABLE a(id INTEGER PRIMARY KEY, kind TEXT);
CREATE TABLE b(id INTEGER PRIMARY KEY);
CREATE TABLE r(k INTEGER PRIMARY KEY, s INTEGER REFERENCES b(id), t INTEGER REFERENCES a(id));
INSERT INTO a VALUES (1, NULL);
INSERT INTO b VALUES (1);
CREATE PROPERTY GRAPH g VERTEX TABLES (a LABEL A PROPERTIES (id) DYNAMIC LABEL (kind), b LABEL B)
  EDGE TABLES (r SOURCE KEY (s) REFERENCES b(id) DESTINATION KEY (t) REFERENCES a(id));
```
