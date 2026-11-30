# Thinking in graphs over rows: new labels, the SQL view, and writes

Research note, 2026-11-30, for issue [#62](https://github.com/humemai/humemdb/issues/62). It touches #8, #15, #32, #33, #35, #38, and #42. **Every recommendation here is open, except the four open questions near the end, which were decided on 2026-11-30 as recommended (the current decision, open to change; see the [state of the research](../README.md#decided-on-2026-11-30)).** Nothing described for HumemDB is built.

## The answer

- It makes sense, if "think in graphs" includes writing data that has no table yet. The current table-first plan does not give that: `CREATE (:Fact)` on a database with no `Fact` table is refused.
- Do not create a table for each new label on write.
- Keep mapped tables as planned, and add an **open graph** that a database must ask for: a few ordinary tables where labels and relationship types are values and properties are JSON. One query can use both. The three mapping features behind it also let people map generic tables they already have.
- A person who only wants a graph database is already served by [LadybugDB](https://github.com/LadybugDB/ladybug) or [GraphQLite](https://github.com/colliery-io/graphqlite), which is mostly one person's work (changed 2026-11-30, credibility check). The reason for HumemDB is graph and tables in one file. If nobody needs that mix, the open graph should not be built.

## How to read the evidence

| mark | meaning |
|---|---|
| code | read in the project's source, issue, or commit |
| docs | read in the project's own documentation or announcement: its claim, not run by me |
| excerpt | seen only in a search result excerpt, the page itself not read |
| inferred | my reasoning from the above |

I ran no third-party system. The only code run for this note is the SQL sketch below and two one-line checks, on SQLite 3.53.1.

## Comparison

### What happens when a graph user writes a new name

| system | starts from | a new label or relationship type | evidence |
|---|---|---|---|
| [Apache AGE](https://age.apache.org/age-manual/master/intro/graphs.html) | graph, in its own PostgreSQL tables | a write creates a table | docs |
| [Oracle SQL property graph](https://docs.oracle.com/en/database/oracle/property-graph/26.1/spgdg/sql-property-graphs.html) | tables | graph DDL (create, revalidate, rename, drop) | docs; that adding means redefining is inferred |
| [DuckPGQ](https://duckpgq.org/documentation/property_graph/) | tables | `CREATE OR REPLACE`; `ALTER` is "to be supported" | docs |
| [Spanner Graph, typed](https://docs.cloud.google.com/spanner/docs/graph/manage-schemaless-data) | tables | schema change | inferred |
| [Spanner Graph, schemaless](https://docs.cloud.google.com/spanner/docs/graph/manage-schemaless-data) | tables made for it | insert a row; no schema change | docs |
| [SAP HANA graph workspace](https://developers.sap.com/tutorials/hana-graph-overview-setup) | tables | a new value in the one vertex or edge table | inferred from the example |
| [SQL Server graph](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-sql-graph) | graph tables beside tables | `CREATE TABLE ... AS NODE` or `AS EDGE` | docs |
| [PuppyGraph](https://docs.puppygraph.com/modeling/building-a-graph/) | tables | edit the graph schema | inferred from docs |
| [Neo4j](https://neo4j.com/docs/cypher-manual/current/schema/graph-types/) | graph, own storage | a write creates it; optional graph types leave other names free | docs |
| [Neo4j Virtual Graph](https://neo4j.com/blog/news/neo4j-virtual-graph-is-now-generally-available/) | warehouse tables | edit the model; no writes at all | docs |
| [GraphQLite](https://colliery-io.github.io/graphqlite/explanation/storage-model/) | graph, in its own SQLite tables | rows | docs |
| [LadybugDB, default](https://github.com/LadybugDB/ladybug-docs/blob/main/src/content/docs/cypher/data-definition/create-graph.md) | graph, typed tables | `CREATE NODE TABLE` or `REL TABLE` first | docs |
| [LadybugDB, open graph](https://github.com/LadybugDB/ladybug-docs/blob/main/src/content/docs/cypher/data-definition/create-graph.md) | graph, generic tables | rows | docs, code |
| [SurrealDB](https://surrealdb.com/docs/reference/query-language/statements/relate.md) | documents and edges | `RELATE` creates a schemaless edge table | docs |
| [Gel](https://github.com/geldata/gel/blob/85191063b4db8b87caf26499de40f8a9d90c8146/docs/reference/using/sql_adapter.rst) | typed objects over PostgreSQL | schema migration; no DDL from SQL | docs |
| [TypeDB](https://typedb.com/docs/core-concepts/typedb/databases/) | typed schema | `define` before any data | excerpt |
| [Dgraph](https://docs.dgraph.io/dql/dql-schema) | graph of predicates | in flexible mode a write adds the predicate | docs |
| [FalkorDB](https://docs.falkordb.com/design), [Memgraph](https://memgraph.com/docs/fundamentals/data-types) | graph, own storage | a write creates it | inferred |

PostgreSQL itself has no property graph today. SQL/PGQ was [reverted on 2026-09-07](https://github.com/postgres/postgres/commit/b1f106c80cbeb18d3a0219994d98a51a6eca8ede). On 2026-11-30 neither `master` nor `REL_19_STABLE` had the reference page for `CREATE PROPERTY GRAPH`, and a commit search found no later commit about property graphs (code). This confirms what the [earlier note](cypherglot-prior-art.md) had from blogs. The commit message lists the reverted commits and links the mailing list thread; the reasons are in that thread, which I did not read.

### Labels, relationship types, identity, and types

| system | several labels on a node | one type between several label pairs | identity | one property, several types |
|---|---|---|---|---|
| AGE | no, [by design](https://github.com/apache/age/issues/234) | yes (inferred) | sequence per label | JSON-like column (inferred: allowed) |
| DuckPGQ | yes, bits of a discriminator column | not checked | table keys (inferred) | column type |
| Spanner schemaless | one label column | yes (inferred) | table key | JSON values (inferred) |
| SQL Server | no, one table per node (inferred) | yes, a `CONNECTION` list; [none means any](https://learn.microsoft.com/en-us/sql/relational-databases/graphs/sql-graph-architecture) | table id plus a number, shown as JSON | column type |
| Neo4j Virtual Graph | [no, exactly one](https://neo4j.com/docs/virtual-graph/aura/schema-specification/) | no, a type has one source and one target | label or type plus key | found at run time |
| GraphQLite | yes, a label table | yes (inferred) | node id | per node one type; ten typed tables |
| LadybugDB typed | [no](https://github.com/LadybugDB/ladybug/issues/593) | yes, [several `FROM ... TO` pairs](https://github.com/LadybugDB/ladybug-docs/blob/main/src/content/docs/cypher/data-definition/create-table.md) | primary key | column type |
| LadybugDB open | yes | yes (inferred) | internal id | [unknown until read](https://github.com/LadybugDB/ladybug/issues/712) |
| Gel | inheritance, not labels | link per source type | UUID | declared type |
| Dgraph | types are only declarations | yes (inferred) | not checked | converted to the first type, or refused |
| FalkorDB, Memgraph | yes (excerpt) | yes (inferred) | internal id (inferred) | per value (inferred) |

### The same data from SQL, and writes from both sides

| system | what SQL sees | writes from SQL | writes from the graph language |
|---|---|---|---|
| AGE | schema per graph, table per label | [advised against](https://age.apache.org/age-manual/master/intro/graphs.html): no DML or DDL there | yes |
| Oracle | the user's tables | on the tables | none on the graph ([earlier note](cypherglot-prior-art.md)) |
| DuckPGQ | the user's tables | on the tables; edges are checked only when the graph is created | none documented |
| Spanner | the user's tables | on the tables; [required](https://docs.cloud.google.com/spanner/docs/graph/insert-update-delete-data) | none found |
| SQL Server | node and edge tables | yes; edge ends cannot be updated | `MATCH` reads; writes are SQL |
| Neo4j Virtual Graph | the source warehouse | at the source | none, read only |
| Gel | table per type; `Type.link` tables; a parent table includes children | `INSERT`, `UPDATE`, `DELETE` since 6.0 | yes (EdgeQL) |
| GraphQLite | entity, attribute, value tables | not described | yes |
| LadybugDB, Neo4j, FalkorDB, Memgraph | no SQL view of their own data (inferred) | no | yes |

## Evidence

### Table first: clean SQL, and the graph user waits for DDL

Every table-first system here reads the user's tables directly, so SQL users lose nothing. The graph user cannot invent a name. [Spanner](https://docs.cloud.google.com/spanner/docs/graph/manage-schemaless-data) is the clearest exception, and it gets there with tables designed for it: a `STRING` column holds the label (`DYNAMIC LABEL`) and a `JSON` column holds the properties (`DYNAMIC PROPERTIES`). New node and edge types need no schema change. The documented costs are that you can "only have one node table if a dynamic label is used" (the same for edges), label values are stored in lower case, a JSON property that needs an index becomes a generated column plus `CREATE OR REPLACE PROPERTY GRAPH`, and typed columns are advised for write-sensitive work (docs). I read the one-table rule as: Spanner does not mix a schemaless table with other node tables in one graph (inferred).

[DuckPGQ](https://duckpgq.org/documentation/property_graph/) keeps the definition in the database file (not when it is defined on an attached database) and checks edges only at creation: "Rows that are inserted or modified afterwards are not checked again" (docs). The [SAP HANA example](https://developers.sap.com/tutorials/hana-graph-overview-setup) names one edge table and one vertex table, so several kinds of node share a table or a view over several (inferred).

[Neo4j Virtual Graph](https://neo4j.com/blog/news/neo4j-virtual-graph-is-now-generally-available/) is the newest table-first product (announced as generally available, post dated 2026-11-16 with availability "as of the 23rd of November"). It is read only, and "You don't get full Cypher": the post lists `OPTIONAL MATCH`, `EXISTS` subqueries, shortest path syntax, and unbounded variable-length patterns as unsupported (docs). Its [schema rules](https://neo4j.com/docs/virtual-graph/aura/schema-specification/) assume that keys and references hold: "The Virtual Graph engine assumes that all constraints hold" (docs). Neo4j's other route from tables is to copy them: its [Data Importer](https://neo4j.com/docs/data-importer/current/mapping/) maps files to nodes with an id and to relationships between ids, and its [modeling guide](https://neo4j.com/docs/getting-started/data-modeling/relational-to-graph-modeling/) replaces foreign keys with relationships (excerpt).

### Graph first over rows: free writing, and a poor SQL side

**AGE** creates tables as you write: "Creating vertices and edges with Cypher will automatically make these tables" ([docs](https://age.apache.org/age-manual/master/intro/graphs.html)). The same page recommends that no DML or DDL be run in the graph's schema. Turning a name into a table has visible costs: two sessions creating the same new label race, and one transaction aborts with a catalog error ([#2465](https://github.com/apache/age/issues/2465), open); adding a generated column to a label table from SQL crashed Cypher writes ([#2450](https://github.com/apache/age/issues/2450), closed) (code).

**GraphQLite** is Cypher inside SQLite over [entity, attribute, value tables](https://colliery-io.github.io/graphqlite/explanation/storage-model/): any new property needs no migration, a node with a few properties costs "7 or more inserts", and "correlated subqueries become the bottleneck" on large results (docs). Other SQLite graph layers look quiet: [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) has one alpha release (2025-11-14), and [simple-graph](https://github.com/dpapathanasiou/simple-graph) was last pushed 2025-02-15.

**LadybugDB**, the successor fork of Kuzu, started typed and added open type graphs for "users migrating from GQL or Neo4j" ([docs](https://github.com/LadybugDB/ladybug-docs/blob/main/src/content/docs/cypher/data-definition/create-graph.md)). Several labels per node work [only there](https://github.com/LadybugDB/ladybug/issues/593). An open graph is stored in `_nodes` and `_edges` tables with a label list and a JSON `data` column, and those internal names have leaked into results ([#712](https://github.com/LadybugDB/ladybug/issues/712), open). A contributor found that the property names are known only at run time and that typed output would need a type policy: widen to JSON, first seen wins, or an error. The maintainer's stated aim in that thread is that an open graph can later move to typed tables without the user noticing. That is a goal, not a feature (code). The documentation also says typed node tables can still be declared inside an open graph, which is the nearest thing I found to mixing the two, over LadybugDB's own storage (docs).

**SurrealDB**'s `RELATE` creates a schemaless edge table, and creates the relation even when the end records do not exist unless the table is `ENFORCED` ([docs](https://surrealdb.com/docs/reference/query-language/statements/relate.md)). A relation table can be limited to [several pairs](https://surrealdb.com/docs/learn/data-models/graph/creating-relations) (excerpt).

**Gel** is the most complete "objects and links seen as SQL tables" I found: types are tables with `id` and `__type__`, single links are `_id` columns, links with several targets or properties are separate tables, and SQL can write them, but cannot change the schema ([docs](https://github.com/geldata/gel/blob/85191063b4db8b87caf26499de40f8a9d90c8146/docs/reference/using/sql_adapter.rst)). Its company [closed](https://www.geldata.com/p/sunset) (post of 2025-12-02); the code stays open. The post counts the new data model and query language among the things that made adoption harder (docs, my summary).

### Agent memory: names from a model are mostly values, not schema

| project | where the model's relation name goes | evidence |
|---|---|---|
| Graphiti | a property; the type is always [`RELATES_TO`](https://github.com/getzep/graphiti/blob/343a7bb1fa950946a3c43ebbdf5bffeb00ff843e/graphiti_core/models/edges/edge_db_queries.py). Entity types do become [labels](https://github.com/getzep/graphiti/blob/343a7bb1fa950946a3c43ebbdf5bffeb00ff843e/graphiti_core/models/nodes/node_db_queries.py) | code |
| Cognee, [default store](https://github.com/topoteretes/cognee/blob/f63e43e4bc7df671ed3ca32a3dc4cdec616fb805/cognee/infrastructure/databases/graph/config.py) (LadybugDB) | a column of [one `EDGE` table between one `Node` table](https://github.com/topoteretes/cognee/blob/f63e43e4bc7df671ed3ca32a3dc4cdec616fb805/cognee/infrastructure/databases/graph/ladybug/adapter.py) | code |
| Cognee on Neo4j | a [real relationship type](https://github.com/topoteretes/cognee/blob/f63e43e4bc7df671ed3ca32a3dc4cdec616fb805/cognee/infrastructure/databases/graph/neo4j_driver/adapter.py) | code |
| LightRAG | one type, `DIRECTED`, on [Neo4j](https://github.com/HKUDS/LightRAG/blob/c1949dcd7837b2c2319202aa81a8d501e933bcfa/lightrag/kg/neo4j_impl.py) and on [AGE](https://github.com/HKUDS/LightRAG/blob/c1949dcd7837b2c2319202aa81a8d501e933bcfa/lightrag/kg/postgres_impl.py) | code |
| Mem0 open source | the external graph store [was removed](https://github.com/mem0ai/mem0/blob/cae3d8cda89437863e047a311688d7f44cceef60/docs/migration/oss-v2-to-v3.mdx); graph memory is a platform feature | docs |

So even where a new type costs nothing (LightRAG on Neo4j), a framework may keep one fixed type, and Cognee uses a generic pair of tables where its store would otherwise need DDL. Names from a model that do become schema can break things: a relation name containing `...` broke generated Cypher in Mem0 ([#3267](https://github.com/mem0ai/mem0/issues/3267), closed). Declared types have their own faults: an open Graphiti issue reports that only the last of several label pairs declared for one edge type is kept ([#1181](https://github.com/getzep/graphiti/issues/1181)).

### Users, in their own words

| quote | where |
|---|---|
| "CREATE (:Label1:Label2) not working" | [AGE #234](https://github.com/apache/age/issues/234) |
| maintainer: "an early design decision to not explicitly allow multiple labels" | [AGE #234](https://github.com/apache/age/issues/234) |
| "We hit this in production" (the label race) | [AGE #2465](https://github.com/apache/age/issues/2465) |
| "We're currently blocked by the segfault on GENERATED ALWAYS columns" | [AGE #2450](https://github.com/apache/age/issues/2450) |
| "'agtype' cannot cast to other Data Type" | [AGE #1225](https://github.com/apache/age/issues/1225) |
| "With graph databases, though, the concept of schema is not as relevant." | [Kuzu #3488](https://github.com/kuzudb/kuzu/issues/3488) |
| maintainer: "we are very explicit that graphs in Kuzu have schema" | [Kuzu #3488](https://github.com/kuzudb/kuzu/issues/3488) |
| "I found it a very elegant way of modelling data" (multiple labels) | [Kuzu #3117](https://github.com/kuzudb/kuzu/issues/3117) |
| "Users coming from Neo4j may assume standard Cypher semantics" | [LadybugDB #593](https://github.com/LadybugDB/ladybug/issues/593) |
| "an ANY graph's schema is runtime-only" | [LadybugDB #712](https://github.com/LadybugDB/ladybug/issues/712) |
| "This causes all other signatures to be silently discarded" | [Graphiti #1181](https://github.com/getzep/graphiti/issues/1181) |

The Kuzu thread is worth keeping in mind for error messages: a query that only asked for the absence of a relationship failed because no relationship table existed yet.

I searched for complaints in users' own words about Oracle, Spanner, SAP HANA, SQL Server, and PuppyGraph graphs and did not find any I could quote. I found no system that lets one Cypher writer use both a user's existing tables and a schemaless area.

### Products that stopped or changed course

| what | what happened | evidence |
|---|---|---|
| RedisGraph | [end of life](https://redis.io/blog/redisgraph-eol/), support ended 2025-01-31; FalkorDB is the fork | excerpt |
| Kuzu | [archived](https://github.com/kuzudb/kuzu), last release 2025-10-10 | code |
| Gel | company [closed](https://www.geldata.com/p/sunset), 2025-12 | docs |
| PostgreSQL SQL/PGQ | [reverted](https://github.com/postgres/postgres/commit/b1f106c80cbeb18d3a0219994d98a51a6eca8ede) before 19 | code |
| Mem0 open source graph store | [removed](https://github.com/mem0ai/mem0/blob/cae3d8cda89437863e047a311688d7f44cceef60/docs/migration/oss-v2-to-v3.mdx) | docs |
| Dgraph | [sold to Istari Digital](https://www.prnewswire.com/news-releases/istari-digital-acquires-dgraph-to-strengthen-data-foundation-for-ai-and-engineering-302593246.html), 2025-10; still releasing | excerpt |

### Activity and licences

GitHub on 2026-11-30. "Open" counts issues and pull requests together.

| project | licence | latest release | last push | open |
|---|---|---|---|---|
| [apache/age](https://github.com/apache/age) | Apache-2.0 | PG15/v1.8.0-rc0, 2026-09-19 | 2026-11-23 | 275 |
| [cwida/duckpgq-extension](https://github.com/cwida/duckpgq-extension) | MIT | none on GitHub | 2026-11-26 | 32 |
| [colliery-io/graphqlite](https://github.com/colliery-io/graphqlite) | MIT | v1.0.0, 2026-11-10 | 2026-11-23 | 0 |
| [LadybugDB/ladybug](https://github.com/LadybugDB/ladybug) | MIT | v0.23.1, 2026-11-29 | 2026-11-29 | 168 |
| [surrealdb/surrealdb](https://github.com/surrealdb/surrealdb) | BSL 1.1 | v4.0.1, 2026-11-09 | 2026-11-17 | 446 |
| [geldata/gel](https://github.com/geldata/gel) | Apache-2.0 | v7.0, 2025-11-05 | 2025-12-24 | 947 |
| [typedb/typedb](https://github.com/typedb/typedb) | MPL-2.0 | 3.15.0, 2026-11-16 | 2026-11-27 | 309 |
| [dgraph-io/dgraph](https://github.com/dgraph-io/dgraph) | Apache-2.0 | v25.5.1, 2026-10-22 | 2026-11-20 | 124 |
| [FalkorDB/FalkorDB](https://github.com/FalkorDB/FalkorDB) | SSPL-1.0 or AGPL-3.0 | v4.22.5, 2026-11-26 | 2026-11-30 | 894 |
| [memgraph/memgraph](https://github.com/memgraph/memgraph) | BSL and enterprise | v3.14.0, 2026-10-21 | 2026-11-28 | 994 |
| [getzep/graphiti](https://github.com/getzep/graphiti) | Apache-2.0 | v0.32.1, 2026-11-24 | 2026-11-27 | 586 |
| [topoteretes/cognee](https://github.com/topoteretes/cognee) | Apache-2.0 | v1.6.11, 2026-11-26 | 2026-11-30 | 1141 |
| [HKUDS/LightRAG](https://github.com/HKUDS/LightRAG) | MIT | v1.5.8, 2026-11-23 | 2026-11-29 | 279 |

Oracle, Spanner, SAP HANA, SQL Server, PuppyGraph, and Neo4j Virtual Graph are commercial products. Neo4j graph types are listed as an Enterprise Edition feature.

### The reverse direction: what the ArcadeDB prototype teaches

The HumemAI fork of ArcadeDB has a prototype that shows documents, vertices, and edges as PostgreSQL tables. Its [list of differences](https://github.com/humemai/arcadedb/blob/1573e66cf599c9789e4c044e8b2b45e796d0a790/docs/postgresql-differences.md) (commit `1573e66`) shows the same problems from the other side.

| what the prototype does (docs) | lesson for HumemDB (inferred) |
|---|---|
| a table is a vertex type; a table that declares both ends is an edge type | one mapping can serve both views |
| the engine does not record which types an edge type connects, so the ends need a declaration | an open edge type between any labels has no natural link table; its view must carry both end ids |
| only declared properties are columns; one that another language wrote is an unknown column (the listed alternative is one more `jsonb` column) | every view needs a `properties` column, so nothing a graph writer adds is invisible |
| the declaration on an edge end is checked by that language only; `sql` and openCypher can write a link that then raises an error when read | put graph integrity in the storage layer, so every writer meets it |
| deleting a vertex always deletes its edges | decide what `DELETE` means once, for both sides |
| a later insert can take a freed record id | never reuse ids |
| schema changes are not transactional; others see a new table before the commit | SQLite can run DDL inside a [transaction](https://sqlite.org/lang_altertable.html) (its schema change recipe does), so this alone does not rule out tables on write |
| renaming or dropping a column rewrites every record | moving a label into its own table will move data; plan it as an explicit operation |

### SQLite facts that bear on the choice

| fact | source | consequence (inferred) |
|---|---|---|
| table names that differ only in case collide | checked for this note | `:Person` and `:person` cannot be two tables; they can be two values |
| a join has at most 64 tables; opening costs time and memory in proportion to the schema | [limits](https://sqlite.org/limits.html) | long patterns need subqueries; names invented by a model should not grow the schema |
| `ADD COLUMN` time does not depend on the row count, but it cannot add `UNIQUE` or a stored generated column | [ALTER TABLE](https://sqlite.org/lang_altertable.html) | a new property as a column is cheap; a new key is not |
| `json_extract` returns 1 and 0 for JSON true and false | [JSON](https://sqlite.org/json1.html) | decoding must read the JSON type |
| `INSTEAD OF` triggers make views writable, but `changes()` does not count them | [triggers](https://sqlite.org/lang_createtrigger.html) | keep generated views read only at first |

## What this changes

| plan or note | what changes if the open graph is wanted | recommendation | issue |
|---|---|---|---|
| [product note](product-note.md): "not a private node and edge store" | HumemDB offers generic tables | allow them only as ordinary tables that the user asks for, readable by any SQLite tool, described by the mapping | #8 |
| product note: first user is an agent developer | frameworks keep fixed generic shapes | serve that shape first: type column, label table, JSON properties | #8 |
| [mapping](cypher-mapping.md): dynamic properties and filtered labels are "later" | they become the core of the open graph | move them into the first mapping work, with a type column and a label table | #32 |
| mapping format | must describe those three sources | keep the project's own format | #33 |
| mapping storage | the open graph is one more mapping entry | store it with the rest | #15 |
| [writes](cypher-semantics-and-writes.md): unknown names and `SET n:Label` are refused | both are allowed in the open graph | keep refusing on a database without it, so a typo stays an error | #35 |
| writes: `MERGE` needs a unique constraint | agent memory merges by name, and labels sit in another table | in the open graph allow `MERGE` without one (SQLite has one writer), and say that SQL writers can still add duplicates | #35 |
| semantics: a property with several types is refused unless declared | the open graph cannot know types | guard each comparison with the JSON type | #35 |
| [values](cypher-values-and-safety.md): an element id names a label or type | an open node has several labels | its id names the open graph and the node id; decide before ids are public whether moving to a table may change them | #42 |
| [conformance](cypher-conformance-and-testing.md): the dynamic label strategy "tests a mapping users do not have" | users would have it | run both strategies; a label table also holds the 18 setups with several labels | #38 |
| product note: when to stop | graph-first alternatives exist | add: stop the open graph if a user can do the same with LadybugDB or GraphQLite beside SQLite | #8 |

Open questions, each with my recommendation:

1. Must someone be able to write graph data that has no table? Recommended: yes, as an option after mapped reads work.
2. May HumemDB create generic tables on request? Recommended: yes, never silently.
3. Must an edge be able to join a mapped row and an open node? Recommended: yes; without it the open graph is a second database in the same file.
4. In the open graph, does `MATCH` on a name never written return nothing, as in Cypher, with a notice? Recommended: yes. On mapped-only databases, refuse with the nearest name and the fix.

## Designs worth considering

| | A: strict mapping (today's plan) | B: a table per new name | C: generic tables only | D: mapped tables and an open graph |
|---|---|---|---|---|
| `CREATE (:Fact)` | refused, with the `CREATE TABLE` to run | runs DDL | adds rows | adds rows if the open graph exists |
| existing tables | yes | yes | no | yes |
| SQL view | native | native, schema grows with data | generic and JSON | native, plus generic and views |
| several labels | no | needs extra tables | yes | open nodes only, at first |
| typed columns and keys | yes | guessed from first values | no | mapped yes, open no |
| closest system | Oracle, DuckPGQ | AGE, SurrealDB | GraphQLite, LadybugDB open | Spanner schemaless, which restricts the mix |
| extra work | small | naming, types, migrations | second storage path | the most |

A is honest and small, and fails the person who thinks in graphs at the first new idea. B looks natural in SQL, but turns text from a user or a model into identifiers (against safety rule 2 of the [safety note](cypher-values-and-safety.md)), cannot keep names that differ only in case, has to guess column types, and has no good answer for several labels. C is GraphQLite again.

### A sketch of D

The Cypher statement:

```cypher
CREATE (:Person:Author {name: 'Ada'})-[:WROTE {year: 1843}]->(:Note {title: 'G'})
```

The generic tables, made by an explicit command (names are placeholders), the rows that statement would add, and the SQL a person could write against them:

```sql
CREATE TABLE graph_node (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  properties TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(properties)));
CREATE TABLE graph_label (
  node_id INTEGER NOT NULL REFERENCES graph_node ON DELETE CASCADE,
  label TEXT NOT NULL,
  PRIMARY KEY (label, node_id)) WITHOUT ROWID;
CREATE INDEX graph_label_node ON graph_label (node_id);
CREATE TABLE graph_edge (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL,
  source_id INTEGER NOT NULL REFERENCES graph_node,
  target_id INTEGER NOT NULL REFERENCES graph_node,
  properties TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(properties)));
CREATE INDEX graph_edge_source ON graph_edge (source_id, type);
CREATE INDEX graph_edge_target ON graph_edge (target_id, type);

INSERT INTO graph_node (properties) VALUES ('{"name":"Ada"}'), ('{"title":"G"}');
INSERT INTO graph_label VALUES (1, 'Person'), (1, 'Author'), (2, 'Note');
INSERT INTO graph_edge (type, source_id, target_id, properties)
  VALUES ('WROTE', 1, 2, '{"year":1843}');

CREATE VIEW author AS
  SELECT n.id, n.properties ->> '$.name' AS name, n.properties
  FROM graph_node n JOIN graph_label l ON l.node_id = n.id
  WHERE l.label = 'Author';

SELECT a.name, e.properties ->> '$.year' AS year
FROM author a JOIN graph_edge e ON e.source_id = a.id AND e.type = 'WROTE';
```

Rules that would go with it:

- A database without these tables behaves as planned today.
- A name declared in the mapping means its table; any other name means the open graph. A name that differs only in case from a mapped one is refused.
- Labels and types are bound values. No write ever runs DDL.
- Endpoint and delete rules need triggers, because SQLite enforces `REFERENCES` only on a connection that turns foreign keys on.
- Views are generated on request, keep the `properties` column, and are read only at first.
- Moving a label or type into its own typed table is a separate command that lists the values that do not fit and changes nothing until they do.

The hard part is an edge between a mapped row and an open node. One way is to store each end as a source and a key, with triggers on the mapped table for delete and key change. Another is one `graph_node` row that stands for each linked mapped row, so edges stay uniform at the price of one join and a row to keep in step. I would not choose before a prototype measures both.

## Recommendation

1. Ship A first, as planned, with error messages that name the table and mapping entry to add.
2. Add the three mapping features that make any generic table a graph: a relationship type column, labels from a second table, and a JSON property column.
3. Then add D as a command that creates those tables and their mapping entry. No new engine path: the same resolver, planner, and writer.
4. Before step 3, prototype and measure: the sketch against mapped tables, GraphQLite, and LadybugDB on the same reads and writes; the type guards against Neo4j; and the mixed edge under writes from plain SQL.

The rule behind it: the graph writer may invent names, and the SQL reader always sees ordinary tables.

## The case that this should not be built

- **Graph-first embedded databases exist and are maintained.** LadybugDB (open graphs, release of 2026-11-29), GraphQLite 1.0.0 (Cypher on SQLite itself), and ArcadeDB embedded give a graph thinker more today than HumemDB will in its first year.
- **The first user may not need it.** The agent memory code above mostly writes a fixed shape that two tables and some SQL can hold. Mem0 removed its external graph store from the open source package.
- **The mix is the expensive part, and the least proven.** Two kinds of property typing, two sets of write rules, edges across both, ids that may change on promotion. The one system I found that documents schemaless labels over relational tables limits such a graph to one node table; LadybugDB documents typed tables inside an open graph, but over its own storage.
- **Layers between rows and a richer model have a hard record.** PostgreSQL pulled SQL/PGQ before release. AGE still lacks multiple labels, asked for in 2022 (it has a [development branch](https://github.com/apache/age/tree/Dev_Multiple_Labels) for them). Gel closed. Neo4j's own virtual graph is read only and leaves out parts of Cypher.
- **Size.** This adds to a project that already has a translator, writes, vectors, and a crash contract to prove.

I would drop D, and keep Cypher as a way to read and write mapped tables, if the answer to question 3 is no, if no early user asks to write graph data without a table, or if the prototype is clearly slower than running GraphQLite or LadybugDB beside SQLite.
