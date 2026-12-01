# Cypher writes over relational tables: an outside survey

Research note, 2026-12-01, for issue [#48](https://github.com/humemai/humemdb/issues/48), made after writes over mapped tables moved into the first release ([#226](https://github.com/humemai/humemdb/issues/226)). It adds to [semantics and writes](cypher-semantics-and-writes.md), which has the hand-written SQL that matched Neo4j. The design that follows from it is posted on #48. Nothing here is built.

## Answer

- Among the sources read here, none maps Cypher writes onto tables that the application designed itself. The projects that write Cypher over SQL tables write to tables they create. Spanner Graph changes data through the input tables.
- Clause visibility and `MERGE` are where other engines fail today: seven open reports below, on four engines, describe lost writes, duplicates, or wrong row counts.
- SQLite can change or drop a write without an error (a table's conflict clause, a trigger, type affinity, a foreign key action, a `NULL` in a primary key). A write path has to override or check each of these.
- In the corpus, the clauses already decided for version 0 (up to `MERGE` of one node) cover 40 of 143 writing framework statements with one writing part. `MERGE` of a relationship between bound nodes, `SET x = map`, and `datetime()` raise this to 79, and the agent-written tasks from 5 to 10 of 10 (upper bounds).

## How this was checked

Documentation pages, source files, and issue trackers read on 2026-12-01, and a count over the [agent Cypher corpus](experiments/agent-cypher/README.md). No engine was run for this note, and nothing was compiled. Claims about other engines are their documentation or their users' reports, not my reproductions.

| source | kind | how far to trust it |
|---|---|---|
| Neo4j Cypher and operations manuals | the reference vendor's documentation, current version | high for intended meaning; several edge cases are not written down, so each is recorded from a running Neo4j before it is built |
| sqlite.org | the engine's own documentation | high |
| [Updating Graph Databases with Cypher](https://doi.org/10.14778/3352063.3352139), PVLDB 12, 2019 | peer reviewed, authors include designers of Cypher; read through [a review of it](https://blog.acolyer.org/2019/09/18/updating-graph-databases-with-cypher/) | high for the problems of 2019, second hand here; today's Neo4j may differ |
| GQL, ISO/IEC 39075:2024 | the standard is sold, and was not read | low: only vendors' summaries of `INSERT`, `DETACH`, and `NODETACH DELETE` were seen, and the design does not rest on them |
| engine bug reports | open issues with reproductions | medium: shapes worth a test case, not confirmed faults |
| young repositories | source and README | low to medium, see the table of projects |

## What Neo4j specifies

| topic | rule | source |
|---|---|---|
| visibility | "A clause can never observe writes made by a later clause, and will observe all writes done by the previous clauses." Neo4j inserts an `Eager` step where lazy execution would break this. | [clause composition](https://neo4j.com/docs/cypher-manual/current/clauses/clause-composition/) |
| reads after writes | Cypher 25 needs no `WITH` between a write and a following read; Cypher 5 does. | same |
| `MERGE` | The whole pattern is matched or the whole pattern is created. It guarantees that the pattern exists, not that it is unique. A `null` property value is an error. | [MERGE](https://neo4j.com/docs/cypher-manual/current/clauses/merge/) |
| `MERGE`, undirected | Tries both directions, and creates left to right. | same |
| Cypher 25 | A property in a `MERGE` pattern may not refer to another entity of the same clause. `SET n = r` with an entity on the right is removed in favor of `properties(r)`. | [changes](https://neo4j.com/docs/cypher-manual/25/deprecations-additions-removals-compatibility/) |
| `SET` | `=` replaces all properties, `+=` merges, a `null` value removes the property, and `SET` on a `null` target does nothing. The page gives no order between items. Left to right was recorded from Neo4j 2026.10.2 ([semantics](cypher-semantics-and-writes.md#writes)). | [SET](https://neo4j.com/docs/cypher-manual/current/clauses/set/) |
| `DELETE` | A node with relationships cannot be deleted without them. The check is at commit, so a transaction may delete the node first and its relationships later. | [concurrent data access](https://neo4j.com/docs/operations-manual/current/database-internals/concurrent-data-access/), [DELETE](https://neo4j.com/docs/cypher-manual/current/clauses/delete/) |
| property values | No maps; lists must be homogeneous and hold no `null`. | [property types](https://neo4j.com/docs/cypher-manual/current/values-and-types/property-structural-constructed/) |
| clock | `datetime()` uses the statement clock. | [temporal functions](https://neo4j.com/docs/cypher-manual/current/functions/temporal/) |

The 2019 paper describes legacy Cypher as breaking atomicity and being nondeterministic: `SET` items run in series, so a swap does not swap; two matches of one target make the last one win; `DELETE` can leave dangling relationships that later clauses see; and `MERGE` reads its own writes, so the result can depend on row order. It proposes atomic `SET` and `DELETE`, and `MERGE ALL` and `MERGE SAME`. HumemDB's reference is what Neo4j answers, so the design follows the recorded behaviour and refuses what depends on an order Neo4j does not promise.

Not found in the pages read, to record from Neo4j before building: the rows `RETURN` shows after several writes to one entity, a deleted entity in `RETURN`, two rows that `SET` one property to different values, `DELETE` of `null`, and what an explicit transaction allows after a failed statement.

## What SQLite does with a write

| behaviour | effect on a Cypher write | what a write path has to do | source |
|---|---|---|---|
| a table or column may declare `ON CONFLICT REPLACE` or `IGNORE` | `CREATE` deletes another row, or does nothing, without an error | write `INSERT OR ABORT` and `UPDATE OR ABORT`: the statement's clause "overrides any algorithm specified" in the table | [conflict clauses](https://sqlite.org/lang_conflict.html) |
| `REPLACE` removes rows without firing delete triggers (unless recursive triggers are on) or counting them | search indexes and change counts miss the deletion | never use it | same |
| `RAISE(IGNORE)` in a trigger abandons the statement with no error | the write silently does not happen | expect exactly one changed row per write | [triggers](https://sqlite.org/lang_createtrigger.html) |
| a `BEFORE` trigger may change or delete the row being written | undefined result | read the written values back | same |
| `RETURNING` reports values from before `AFTER` triggers, in arbitrary order, and nothing that triggers or foreign keys changed | it cannot prove the stored state, nor pair output rows with input rows | one row per statement for writes, and a read for verification | [RETURNING](https://sqlite.org/lang_returning.html) |
| one upsert statement that meets a key twice updates twice, and `DO NOTHING ... RETURNING` returns no row for an existing key | upsert is not `MERGE` | match, then insert, row by row ([measured earlier](cypher-semantics-and-writes.md#writes)) | earlier note |
| type affinity converts or keeps values of another type | the stored value differs from the value written | check the type before writing | [quirks](https://sqlite.org/quirks.html) |
| a primary key column that is not `INTEGER`, in a rowid table that is not `STRICT`, accepts `NULL` | a node without identity | refuse a `NULL` key | same |
| `ON DELETE` and `ON UPDATE` actions change other rows, on a connection that enforces foreign keys | a hidden cascade changes the graph | remove relationships first, and refuse an action that could still change a mapped table | [foreign keys](https://sqlite.org/foreignkeys.html) |
| deferred foreign keys are checked at `COMMIT` or at the release of an outermost savepoint; releasing a nested one succeeds | the error comes at the end of the block | report it from the commit, with the block rolled back | same |
| a deferred transaction that read first may fail to upgrade with `SQLITE_BUSY` | a writing statement fails as busy after it has read | begin a writing statement with `BEGIN IMMEDIATE` | [transactions](https://sqlite.org/lang_transaction.html) |

The runner opens `SAVEPOINT humemdb_program` for each Cypher statement. Outside a block that starts a deferred transaction, so the last row of the table applies to it (read from `crates/humemdb/src/lib.rs`, not run). `vec1` implements the savepoint methods of a virtual table (`vec1SavepointMethod`, `vec1RollbackToMethod` in `vec1.c`), so a statement rollback should reach vector indexes; a test has to show it. The compiled reads write no `COLLATE`, so a column declared `NOCASE` would compare without case where Cypher compares exactly (inferred from the renderer, not run); a `MERGE` must compare with `BINARY`, and the read side needs a test.

## Other systems

GitHub figures were read on 2026-12-01 and measure use and activity, not correctness.

| project | what it writes to | notes | stars, latest push, state |
|---|---|---|---|
| [Neo4j](https://github.com/neo4j/neo4j) | its own graph store | the reference | 17,518, 2026-11-23 |
| [Apache AGE](https://github.com/apache/age) | its own tables inside PostgreSQL | `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`; open write bugs below | 4,962, 2026-11-23 |
| [Kuzu](https://github.com/kuzudb/kuzu) | its own columnar store, schema first | archived; the schema-first rules continue in the forks | 4,021, archived (2025-10-10) |
| [LadybugDB](https://github.com/LadybugDB/ladybug) (Kuzu fork) | own store, schema first | primary key required and non-`NULL` on `CREATE`; no `REMOVE`; [differences](https://github.com/LadybugDB/ladybug-docs/blob/main/src/content/docs/cypher/difference.md) say `+=` is not supported | 1,969, 2026-12-01, active |
| [RyuGraph](https://github.com/predictable-labs/ryugraph), [Vela's fork](https://github.com/Vela-Engineering/kuzu), [Bighorn](https://github.com/Kineviz/bighorn) | Kuzu forks | little recent activity, or archived (Bighorn) | 149, 53, 136 |
| [DuckPGQ](https://duckpgq.org/documentation/property_graph/) | nothing: SQL/PGQ queries over tables; "a property graph does not copy any data" | writes go to the tables in SQL (no graph write is documented) | 517, 2026-12-01 |
| [Spanner Graph](https://docs.cloud.google.com/spanner/docs/graph/insert-update-delete-data) | "mutate data in the corresponding input tables" | closed service | n/a |
| [GraphQLite](https://github.com/colliery-io/graphqlite) | its own entity, attribute, value tables in SQLite, `AUTOINCREMENT` ids, `ON DELETE CASCADE` | full write clauses; `cypher_executor.c` wraps a writing query in a savepoint | 538, 2026-11-23, 5 contributors |
| [ClickGraph](https://github.com/genezhang/clickgraph) | its own ClickHouse tables in embedded mode; mapped source tables stay read-only | `MERGE`, relationship `CREATE`, and `+=` refused with an error | 70, 2026-12-01, 3 contributors |
| [cypher-to-sql](https://github.com/joeferner/cypher-to-sql) | its own `nodes` and `edges` tables with JSON, on SQLite, PostgreSQL, and MySQL | read-only unless asked; reports one statement per `CREATE` row and 2 or 3 per `MERGE` row, and folds a following `SET` into the `INSERT` | 0, 2026-11-16, one person, weeks old |
| [graingraph](https://github.com/graingraph/graingraph) | its own two tables in SQLite | an interpreter, one transaction per statement (from a search result only) | 0, 2026-11-17 |
| [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) | its own backing tables | alpha | 290, 2025-12-12 |
| [FalkorDB](https://github.com/FalkorDB/FalkorDB), [Memgraph](https://github.com/memgraph/memgraph) | own stores | open write bugs below | 10,576 and 4,684, 2026-12-01 |

### Reports that become test cases

Open issues, as their reporters describe them. I reproduced none.

| engine | shape |
|---|---|
| Apache AGE | [a second `SET` of the same entity in one statement is dropped](https://github.com/apache/age/issues/2629) |
| Apache AGE | [writes are discarded when a later clause reads an empty table](https://github.com/apache/age/issues/2494) |
| Apache AGE | [`MERGE` runs `ON CREATE` again for an entity the same query created](https://github.com/apache/age/issues/2620) |
| LadybugDB | [`MERGE` drops `UNWIND` rows that repeat a key](https://github.com/LadybugDB/ladybug/issues/1418) |
| Memgraph | [a read between two writes sees the wrong writes](https://github.com/memgraph/memgraph/issues/5072) |
| FalkorDB | [`MERGE` after `DETACH DELETE` matches the deleted relationship](https://github.com/FalkorDB/FalkorDB/issues/3576), and [plain `DELETE` removes relationships](https://github.com/FalkorDB/FalkorDB/issues/2573) |

## What agents and frameworks write

Counts from [`experiments/cypher-writes/shapes.py`](experiments/cypher-writes/shapes.py) ([output](experiments/cypher-writes/results.txt)) over the corpus: 143 writing statements from framework sources at pinned releases, and 10 that were written by hand for the corpus as a coding agent would write them. No model output was measured, and the frameworks' statements are code, not what a model composes.

| form | framework (of 143) | agent-written (of 10) |
|---|---|---|
| `SET` | 77 | 5 |
| `MERGE` | 60 | 3 |
| `DELETE` (with `DETACH DELETE`) | 43 | 1 |
| `RETURN` | 91 | 9 |
| `datetime()`, `date()`, or `timestamp()` | 40 | 4 |
| `UNWIND` | 38 | 1 |
| `MERGE` of a relationship | 36 | counted under `MERGE` |
| a read or `WITH` after a write | 34 | 0 |
| `CREATE` | 34 | 2 |
| `CALL` a procedure | 24 | 0 |
| `ON CREATE SET` | 19 | 1 |
| `SET x += map` | 17 | 1 |
| `SET x = map` | 9 | 0 |
| `SET x:Label` | 7 | 0 |

Graphiti `v0.32.1` ([corpus](experiments/agent-cypher/corpus/statements.jsonl)) shows the shape that matters most: `MERGE` a node on `uuid` then `SET n = {...}` with every property, and `MERGE (a)-[e:T {uuid: $uuid}]->(b)` between two nodes matched first, often followed by Neo4j's `db.create.setNodeVectorProperty` or a dynamic label, which a mapped table cannot take as sent.

Statements whose every tagged feature would be built, if the steps are added from the top. The classifier is textual and nothing was compiled, so these are upper bounds.

| step | framework, one writing part (of 143) | framework, several writing parts too | agent-written (of 10) |
|---|---|---|---|
| `CREATE`, `SET` of a property, `REMOVE`, `DELETE`, `DETACH DELETE` | 37 | 38 | 5 |
| and `MERGE` of one node | 40 | 42 | 5 |
| and `MERGE` of one relationship between bound nodes | 52 | 56 | 6 |
| and `SET x = map` | 56 | 60 | 6 |
| and `datetime()` and other temporal functions | 79 | 86 | 10 |

## What the survey changes

1. Run a statement clause by clause over rows held from the reading part. Set-based SQL over a changing table is where SQLite and the other engines go wrong.
2. Treat the user's schema as able to alter any write, and prove each write by its change count and a read back, or refuse the table.
3. Test `MERGE` against repeated keys, entities deleted earlier in the statement, and several matches, since four engines have open reports there.
4. Compare the whole graph and the counters with Neo4j after each case, not only the returned rows: most reports above return a plausible result.
