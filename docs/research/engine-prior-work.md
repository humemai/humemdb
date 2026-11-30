# Prior work for the engine: what to reuse and what to learn from

Research note, 2026-11-30, for [#61](https://github.com/humemai/humemdb/issues/61). Nothing was installed or run. This is a reading of source files, documentation, package registries, and issue trackers. It adds to the [Cypher prior art](cypherglot-prior-art.md) and the [first prior art note](prior-art.md), and corrects them where it says so.

Marks: **[source]** I read it in the project's own code, documentation, tracker, or registry entry. **[claim]** the project says it about itself and I did not check it. **[search]** seen only in a search excerpt. **[inferred]** my reading, not tested.

## Answer

- I found no project that does the distinctive part of the plan: Cypher reads **and writes** over an application's own SQLite tables through a declared mapping. [inferred from the sources listed here, which is not proof that none exists]
- Much of the rest is already public. A very young MIT library reads and writes openCypher 9 on SQLite with a path guard, a row budget, and a two-sided shortest path, over its own tables. A Rust translator maps existing tables to ClickHouse and Databricks. LadybugDB released replication from SQLite into its graph store in October 2026.
- The known hard problem is not the SQL for a simple pattern. It is meaning at clause boundaries: scope after `WITH`, `OPTIONAL MATCH`, variable length, and relationship uniqueness. One active translator found silent wrong results there while reporting a full pass on the TCK read scenarios, and has proposed a new middle layer.
- Recommendation: keep `humemdb-cypher` narrow (the user's tables, writes, SQLite first), design an explicit binding stage before writing the planner, copy other projects' tests and SQL techniques, and do not count on SQL/PGQ or a second engine as a shortcut.

## Comparison

What exists, from each project's readme or documentation:

| project | graph lives in | runs on | writes |
|---|---|---|---|
| [cypher-to-sql](https://github.com/joeferner/cypher-to-sql#readme) | its own tables, JSON properties | SQLite, PostgreSQL, MySQL | yes |
| [ClickGraph](https://github.com/genezhang/clickgraph#readme) | existing tables, YAML mapping | ClickHouse, Databricks | embedded mode, its own tables |
| [DAWGS](https://github.com/SpecterOps/DAWGS) (BloodHound) | its own tables | PostgreSQL | yes |
| [Apache AGE](https://github.com/apache/age) | its own tables | PostgreSQL extension | yes |
| [GraphQLite](https://github.com/colliery-io/graphqlite) | its own tables | SQLite extension | yes |
| [DuckPGQ](https://github.com/cwida/duckpgq-extension) (SQL/PGQ, not Cypher) | existing tables | DuckDB extension | no |
| [cypher-sql-go](https://github.com/vmikhailov/cypher-sql-go#readme) | its own two tables, names configurable | SQLite, ClickHouse | no |
| [cyphersql](https://github.com/MahmoudHassanen99/cyphersql#readme) | existing tables, YAML mapping | ClickHouse, Trino, PostgreSQL, MySQL, DuckDB, Databricks | not stated |
| [openCypherTranspiler](https://github.com/microsoft/openCypherTranspiler#readme) (archived) | existing tables | T-SQL | no |
| [Cytosm](https://github.com/cytosm/cytosm#readme) (stopped) | existing tables, mapping file | SQL | not mentioned |
| `humemdb-cypher` (planned) | existing tables, declared mapping | SQLite first | SQLite |

How the active ones handle the hard points. All cells are [source] unless marked.

| project | relationship used once | variable length | shortest path | `OPTIONAL MATCH` |
|---|---|---|---|---|
| [cypher-to-sql](https://github.com/joeferner/cypher-to-sql/blob/main/DESIGN.md) | id list in the recursion, also against other patterns | recursive CTE with depth and row limits that raise | breadth-first from both ends, one statement per depth | grouped left join, conditions in `ON` |
| [DAWGS](https://github.com/SpecterOps/DAWGS/blob/main/docs/query-semantics.md) | id inequality and id-array overlap | recursion with state and byte budgets | server-side search functions | keeps one null row; row identity tested |
| [Apache AGE](https://github.com/apache/age/blob/master/src/backend/utils/adt/age_vle.c) | enforced in a depth-first search in C | C function; unbounded can be factorial | separate functions (not read) | not read |
| [ClickGraph](https://github.com/genezhang/clickgraph/blob/main/KNOWN_ISSUES.md) | fixed after silent bugs | recursive CTE | recursive CTE; [claim] exponential on dense graphs | fixed after silent bugs |
| [GraphQLite](https://github.com/colliery-io/graphqlite/blob/main/src/backend/transform/transform_match.c) | visited-id string in the recursion | recursive CTE | minimum depth of the recursion, plus graph algorithms | [multi-hop fix](https://github.com/colliery-io/graphqlite/pull/171) in October 2026 |
| [DuckPGQ](https://github.com/cwida/duckpgq-extension/blob/main/docs/SQLPGQ_CONFORMANCE.md) | not Cypher's rule: elements repeat by default, `TRAIL` rejected | partial, walk semantics | `ANY SHORTEST` partial, over walks | not implemented |

Null and type semantics, and writes:

| project | nulls and types | writes |
|---|---|---|
| cypher-to-sql | static type per expression; JSON values checked at run time; declared property types for indexes | per row, clause by clause; `MERGE` looks up, then branches |
| DAWGS | a missing property and a stored JSON null both read as null; numeric strings are not numbers | SQL; an exhausted budget aborts the write |
| ClickGraph | [one known bug](https://github.com/genezhang/clickgraph/issues/1316): a list index read as 1-based | embedded only; `MERGE` rejected |
| openCypherTranspiler | tests compared types and values with Neo4j | none |
| DuckPGQ | SQL rules, since `GRAPH_TABLE` is SQL [inferred] | none |

For the vendors' SQL property graphs (Oracle takes no DML on them, Spanner writes through SQL on the tables) see the [Cypher prior art](cypherglot-prior-art.md).

## Evidence

### 1. What the active translators learned

**cypher-to-sql** is the closest to version 0 on SQLite. It is also very new: the repository was created on 2026-11-12, one person wrote all but one commit, and its figures are its own. Treat it as a source of ideas and test cases until someone has run it.

- [claim] It passes 3,886 of 3,897 TCK scenarios on SQLite and 3,896 of 3,897 on PostgreSQL (dated 2026-11-15).
- [source] Variable length is a recursive CTE that carries relationship ids, which gives both termination and uniqueness. A `LIMIT` of one row more than the budget stops the recursion and a window function raises. The [design](https://github.com/joeferner/cypher-to-sql/blob/main/DESIGN.md#variable-length-patterns) says the check must sit in two particular places, or SQLite filters by the end node first and the limit drops paths silently.
- [source] SQLite has no `LATERAL`, so the recursion cannot refer to the outer row. It is seeded by a sub-query of every node the start can be. [claim] One case fell from 10 seconds to 30 to 40 ms.
- [claim] In its [benchmark](https://github.com/joeferner/cypher-to-sql#performance) (100,000 nodes, 450,000 relationships), `*1..3` from a named node takes 72 ms on SQLite and 2.3 ms on PostgreSQL, and `MERGE` of nodes is 12 to 140 times slower than Neo4j and ArcadeDB.
- [source] Writes run one clause for all rows before the next clause starts. Reads and writes of one query share one transaction.
- [source] A library that cannot register functions on the caller's connection raises Cypher errors by making the SQL fail on purpose with a marker. `humemdb-cypher` does no I/O, so it has the same constraint.

**ClickGraph** is Rust, Apache-2.0, maps existing tables, and is very active, but one person wrote almost all of its commits (changed 2026-11-30, credibility check).

- [claim] It reports 402 of 402 TCK read scenarios passing.
- [source] A [differential run](https://github.com/genezhang/clickgraph/issues/1316) of 2026-10-06 against Neo4j 5.26 over its own query corpus scored 353 correct and 94 wrong or failing.
- [source] An [earlier sweep](https://github.com/genezhang/clickgraph/issues/598) found that a fixed length returned walks that reuse a relationship while a range required unique nodes, so `*2..3` returned 19 rows and `*3..3` returned 30. Further closed issues: [undirected under-counting](https://github.com/genezhang/clickgraph/issues/617), [an optional path rendered as an inner join](https://github.com/genezhang/clickgraph/issues/603), and [a zero-hop filter dropping paths](https://github.com/genezhang/clickgraph/issues/610).
- [source] Its [design document](https://github.com/genezhang/clickgraph/blob/main/docs/design/EXPLICIT_SCOPE.md) of 2026-10-06 (marked proposed) says that no object records which variables are in scope and that 48 passes patch the `FROM` and `JOIN` list after it is built. It proposes parse, bind, bound plan, lower: every name resolved once, `OPTIONAL MATCH` as one operator, a variable-length path as an ordinary relation.
- [source] cyphersql [vendors ClickGraph's planner](https://github.com/MahmoudHassanen99/cyphersql#license--attribution) and rewrites its SQL to other dialects with sqlglot, so the planner can be reused as code.

**DAWGS** is a Go translator in production use by BloodHound.

- [source] Open-ended traversals are limited by budgets and not by depth: 100,000 candidate trail states and 64 MiB, raising an error, and a failed write cannot commit. The same [section](https://github.com/SpecterOps/DAWGS/blob/main/docs/query-semantics.md#traversal-bounds-and-endpoint-identity) notes that queries "can now reach entities beyond depth 15".
- [source] Relationships stay unique across comma-separated patterns and consecutive variable-length segments, and separate `MATCH` clauses, `WITH`, and pattern predicates start new scopes. These are the rules of the [semantics note](cypher-semantics-and-writes.md). A [test case](https://github.com/SpecterOps/DAWGS/blob/main/cypher/models/pgsql/test/translation_cases/relationship_uniqueness.sql) shows the id inequality in the SQL.
- [source] List indexing, list slicing, and `CALL` are still rejected.

**Apache AGE** documents the rule in its [path code](https://github.com/apache/age/blob/master/src/backend/utils/adt/age_vle.c): tracking visited nodes instead of visited relationships "is therefore incorrect, not merely faster", and the worst case of an unbounded pattern is factorial in the number of relationships. A [user report](https://github.com/apache/age/issues/195) of 2022 shows `[*..5]` taking minutes.

**Research.** [Graphiti](https://arxiv.org/html/2504.03182) (PLDI 2025) leaves out unbounded paths and `shortestPath`. [source] It reports equivalence violations in 34 benchmarks: 3 from the wild, 4 manual translations, and 27 translations generated by GPT.

### 2. Translators and engines that stopped

| project | state | what the sources say |
|---|---|---|
| openCypherTranspiler | archived | [source] read-only; variable length still listed as future work |
| Cytosm | last commit 2017 | [source] a mapping-discovery module "to be open-sourced soon"; a text search of the [paper](https://event.cwi.nl/grades/2017/04-Steer.pdf) found no mention of variable length, uniqueness, optional matches, shortest paths, or writes |
| [Morpheus](https://github.com/opencypher/morpheus#readme) (Cypher on Spark) | unmaintained | [source] "no longer actively maintained"; the Spark proposal [SPARK-25994](https://issues.apache.org/jira/browse/SPARK-25994) is still open and unresolved |
| [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) | quiet since 2025-12 | [source] alpha Cypher extension for SQLite |
| [Kùzu](https://github.com/kuzudb/kuzu) (embedded graph database) | archived 2025-10 | [source] "Kuzu is working on something new!"; [search] [LadybugDB is a fork](https://news.ycombinator.com/item?id=45753863) |

None of the first three states why it stopped. [inferred] The documented translator among them, openCypherTranspiler, never reached variable length or writes, which is where the cost is.

### 3. GQL and SQL/PGQ on 2026-11-30

| engine | what it speaks | default reuse of a relationship in one match | mark |
|---|---|---|---|
| [Neo4j Cypher 25](https://neo4j.com/docs/cypher-manual/25/patterns/reference/match-modes-and-path-modes/) | Cypher with GQL features | not allowed (`DIFFERENT RELATIONSHIPS`) | source |
| [Microsoft Fabric graph](https://learn.microsoft.com/en-us/fabric/graph/gql-graph-patterns) | GQL | allowed (`REPEATABLE ELEMENTS`) | source |
| [DuckPGQ](https://github.com/cwida/duckpgq-extension/blob/main/docs/SQLPGQ_CONFORMANCE.md) | SQL/PGQ, partial | allowed; `DIFFERENT EDGES` not implemented | source |
| [BigQuery Graph](https://docs.cloud.google.com/bigquery/docs/release-notes) | GQL; generally available since 2026-09-01 | not read | search |
| [AgensGraph 2.18](https://www.postgresql.org/about/news/agensgraph-218-released-graph-database-on-postgresql-18-with-expanded-iso-gql-support-3437/) | first GQL clauses | not read | search |
| PostgreSQL 19.0 | no property graphs | none | source |
| SQLite 3.54.1, DuckDB 2.0.1 without extensions | no `CREATE PROPERTY GRAPH` | none | [measured earlier](cypher-dialects-and-paths.md) |

- [source] PostgreSQL: [commit 2b9e1aff](https://github.com/postgres/postgres/commit/2b9e1aff4d3d933ae8ee377fef22c2af9c7797e8) of 2026-09-07 reverts SQL/PGQ (125 files, 15857 lines deleted). The release team's [proposal](https://www.postgresql.org/message-id/CAAKRu_bEtjWYWhYxSo0o_t3DaZYRQd5PkC0abA0g9Mp4%2BovH0w%40mail.gmail.com) of 2026-09-02 names open design issues, orphaned graph metadata that can make a database impossible to dump or restore, a dependency loop in `pg_dump`, and too little time, and says a revert makes a proper fix in 20 easier. The `REL_19_0` tag and the `master` branch have no `propgraphcmds.c`, so I saw no return of the feature. The earlier note rested on blogs for this.
- [source] The default branch of the [openCypher repository](https://github.com/opencypher/openCypher) has had no commit since 2026-03-20, and that of the [OpenGQL grammar](https://github.com/opengql/grammar) none since 2025-06-17.
- [inferred] A pattern written in GQL does not by default mean what the same shape means in Cypher. A renderer to `GRAPH_TABLE` would have to add uniqueness itself, or ask for a match mode that the target may not have.

### 4. Rust parsers

The [architecture note](cypher-architecture.md) measured seven Cypher parsers. This table adds registry facts and the crates it does not list. [source]

| crate | latest (date) | licence | scope |
|---|---|---|---|
| [`decypher`](https://crates.io/crates/decypher) | 0.4.1 (2026-11-27) | EUPL-1.2 OR MIT OR Apache-2.0 | Cypher, plus some GQL syntax [claim] |
| [`open-cypher`](https://crates.io/crates/open-cypher) | 0.5.0 (2026-10-17) | Apache-2.0 | Cypher |
| [`uni-cypher`](https://crates.io/crates/uni-cypher) | 6.0.0 (2026-11-24) | Apache-2.0 | Cypher, part of a database |
| [`opencypher`](https://crates.io/crates/opencypher) | 0.1.4 (2026-07-13) | MIT OR Apache-2.0 | Cypher, not evaluated |
| [`drasi-query-gql`](https://crates.io/crates/drasi-query-gql) | 0.3.7 (2026-11-11) | Apache-2.0 | GQL, part of Drasi |
| [`surrealdb-gql`](https://crates.io/crates/surrealdb-gql) | 4.0.1 (2026-11-09) | not standard | GQL, part of SurrealDB |
| [`selene-db-gql`](https://crates.io/crates/selene-db-gql) | 2.0.0-alpha.1 (2026-09-13) | MIT OR Apache-2.0 | GQL, alpha, part of a database |
| [`grafeo`](https://crates.io/crates/grafeo) | 0.6.3 (2026-11-15) | Apache-2.0 | database with GQL and Cypher |
| [`frogql`](https://crates.io/crates/frogql) | 0.6.0 (2026-10-25) | MIT | GQL database |

- [claim] decypher's readme now lists GQL syntax such as quantified path patterns and path selectors. [source] One author wrote 174 of 217 commits, so the single-maintainer risk in the architecture note stands.
- `opencypher` was published in July 2026 and was not part of the evaluation. I did not test it, and its repository link did not resolve.
- GQL parsers exist inside database projects (`drasi-query-gql`, `surrealdb-gql`, `selene-db-gql`, `grafeo`, `frogql`), which corrects "we found no GQL parser crate". In the readme files of frogql, Grafeo, selene-db, and decypher I found no pass count against a GQL test suite. I did not look further for such a suite.

### 5. Graph queries inside SQLite and DuckDB

- [source] [SQLite implements joins as nested loops](https://sqlite.org/optoverview.html). That suits expansion from a few start rows through an index. Worst-case optimal joins help cyclic patterns and need engine support ([Umbra, VLDB 2020](https://www.vldb.org/pvldb/vol13/p1891-freitag.pdf); [a tutorial, PVLDB 15](https://www.vldb.org/pvldb/vol15/p3762-mhedhbi.pdf)) [search]. In SQLite they would need a virtual table or another extension. [inferred]
- [claim] DuckDB 2.0 [keeps the hash table of the non-recursive side](https://duckdb.org/2026/08/25/how-duckdb-runs-recursive-ctes-faster) across iterations: a reachability query over 1,000,000 edges fell from 4.051 s on 1.5.5 to 0.095 s on a 2.0 preview. This fits the [paths check](cypher-paths-checked.md), where a recursion on 2.0.1 read the whole relationship table for one start node. [inferred] DuckDB is the better target for large traversals and not for small ones.
- [source] DuckPGQ has a [factorized join](https://github.com/cwida/duckpgq-extension/blob/main/docs/FACTORIZED_JOINS.md) (merged October 2026) that turns `count` and `sum` over many-to-many joins into degree products, for any query on a connection that loaded it. It [does not pass through a left join](https://github.com/cwida/duckpgq-extension/issues/369).
- [inferred, not run] A renderer can write the same rewrite in plain SQL, which also works on SQLite: aggregate each side by the middle node and sum the products. For Cypher it must then remove the matches that reuse a relationship. For two directed hops of one type and no filters, that is the number of self loops.

### 6. Keeping a second store in step with SQLite

| method | what it sees | catch |
|---|---|---|
| triggers into a log (the plan) | row changes by any program | the log grows until consumed |
| triggers into one row per key ([sqlite-chronicle](https://github.com/simonw/sqlite-chronicle)) | latest version and delete flag per key | no history; needs a primary key that does not change |
| views with `INSTEAD OF` triggers ([PowerSync core](https://github.com/powersync-ja/powersync-sqlite-core/blob/main/crates/core/src/views.rs)) | writes through those views | the application writes to views |
| [session extension](https://sqlite.org/sessionintro.html) | one connection | declared primary key only; null keys and virtual tables ignored |
| reading the WAL ([LadybugDB](https://github.com/LadybugDB/extensions/blob/main/sqlite/docs/cdc_design.md)) | page images turned into row changes | deletes can be lost across a restart |
| shipping the WAL ([Litestream](https://litestream.io/how-it-works/)) | pages | not a row feed; takes over checkpoints |
| [Turso change capture](https://docs.turso.tech/tursodb/cdc) [search] | row changes, per connection | Turso only; not together with MVCC |

All rows are [source] except the last.

- sqlite-chronicle also snapshots the old row before an insert, so `INSERT OR REPLACE` is not seen as delete plus insert. Its counter alone would not detect a restored backup; the random token of the [state note](state-and-consistency.md) is still needed. [inferred]
- LadybugDB 0.22 ([2026-10-26](https://blog.ladybugdb.com/post/ladybug-0-22-0-release/)) replicates SQLite tables into its columnar tables and names coding agents that use SQLite as the audience [claim]. Its design page states that a restart "may miss deletes that landed while down", that `WITHOUT ROWID` tables and composite keys are skipped, and that it runs one way. This is a concrete case for the state note's rejection of WAL reading, and for invariant I7 of the [crash plan](crash-testing.md).
- Litestream [starts a long read transaction](https://litestream.io/how-it-works/) "to prevent any other process from checkpointing". [inferred, not run] The [planned WAL limit](concurrency-and-durability.md), a blocking truncating checkpoint, can then be expected to report busy while Litestream holds that transaction.
- CRDT and multi-host replication layers serve uses that are non-goals here, and some are quiet: cr-sqlite has no release since January 2024, and LiteFS none since April 2025 (table below).
- [source] DuckDB's `sqlite` extension still [bundles SQLite 3.38.1](https://github.com/duckdb/duckdb-sqlite/blob/main/src/sqlite/sqlite3.c) on its main branch, past the revision the [analytics note](analytics-path.md) tested, and had a [wrong-row bug](https://github.com/duckdb/duckdb-sqlite/issues/261) in October 2026 for tables with a column named `rowid` (closed). The rejection of attach stands.
- LadybugDB now [links its own SQLite copy](https://blog.ladybugdb.com/post/ladybug-0-22-0-release/) into its extension. Whether that is safe beside an application's SQLite in one process is the question of the analytics note. I did not test it.

### 7. Rust access to SQLite and DuckDB

`libsqlite3-sys` declares `links = "sqlite3"`, and Cargo [allows one such package in a build](https://doc.rust-lang.org/cargo/reference/resolver.html#links). [source]

| crate | `libsqlite3-sys` it accepts |
|---|---|
| rusqlite 0.43.0 | `^0.40.0` |
| rusqlite 0.32.1 | `^0.30.1` (bundles SQLite 3.46.0) |
| sqlx-sqlite 0.8.6 (2025-05-19) | `^0.30.1` |
| sqlx-sqlite 0.9.1 (2026-11-18) | `>=0.30.1, <0.41.0` |
| diesel 2.4.0 | `>=0.17.2, <0.41.0` |

- [inferred from these requirements, not run] An application on sqlx 0.8 cannot add a library that needs `rusqlite` 0.43. sqlx [0.9.1](https://github.com/transact-rs/sqlx/pull/4525) accepts the newer binding. Letting Cargo pick an older `rusqlite` instead would bundle SQLite 3.46.0, below the project's [floor of 3.51.3](concurrency-and-durability.md#version-floor).
- Current releases, sizes, and build times are in the [embedding note](embedding-engines.md). It measured programs; for scale, these are published Python wheels:

| package | Linux x86_64, MB | macOS arm64, MB | Windows x86_64, MB |
|---|---|---|---|
| [duckdb](https://pypi.org/project/duckdb/) 2.0.1 | 24.9 | 18.0 | 16.1 |
| [apsw](https://pypi.org/project/apsw/) 3.54.1.0 | 3.7 | 3.1 | 3.4 |
| [ladybug](https://pypi.org/project/ladybug/) 0.23.1 | 10.4 | 5.9 | 6.0 |
| [graphqlite](https://pypi.org/project/graphqlite/) 1.0.0 | 0.5 | 0.4 | 1.4 |
| [sqlite-vec](https://pypi.org/project/sqlite-vec/) 0.1.9 | 0.2 | 0.2 | 0.3 |

- [source] Amazon [announced on 2026-08-26](https://www.aboutamazon.com/news/company-news/aws-ducklabs) an agreement to acquire DuckLabs, the company behind DuckDB, and says the open source project stays under the independent DuckDB Foundation and the MIT licence. [inferred] The licence does not change; the employer of the core team does.

### 8. What users say

| who | words | where |
|---|---|---|
| a BloodHound user, 2026-03 | "we use some more complex Cypher-Queries, which do not (yet) work with postgres" | [issue comment](https://github.com/SpecterOps/BloodHound/issues/2415#issuecomment-3996109121) |
| an AGE user, 2022 | "It works very slowly. Do you have any idea how to debug this?" | [issue](https://github.com/apache/age/issues/195) |
| a commenter on a SQLite graph extension launch, 2025-10 | "Could I put a unique constraint on property" | [forum](https://news.ycombinator.com/item?id=45756024) |
| a commenter on an embedded GQL database launch, 2025-12 | "unconvinced that an embedded graph database is solving the right problem for most" (the sentence goes on: real-world graph workloads) | [forum](https://news.ycombinator.com/item?id=46167399) |

I searched the trackers of Apache AGE, LadybugDB, GraphQLite, and DuckPGQ for requests to query an application's own tables with Cypher and found none. These were a few keyword searches, so this is weak evidence either way. It is still true that I have no user quote asking for the distinctive part of the plan.

## The case against building it

1. A generic graph in SQLite with Cypher exists today (GraphQLite, cypher-to-sql). Someone who accepts the library's tables needs nothing new.
2. "A graph over my existing tables" has other takers: ClickGraph for warehouses, DuckPGQ for SQL/PGQ, and LadybugDB, whose release notes say that DuckDB users can query their tables with its Cypher [claim].
3. LadybugDB now offers SQLite-to-columnar replication to the same audience as HumemDB.
4. Correctness is a long tail. A translator with hundreds of commits in three months still scored 94 queries of its own corpus as wrong or failing against Neo4j.
5. A small subset may not satisfy: version 0 expresses 7 of 21 LDBC SNB interactive reads ([subset note](cypher-subset.md)), and the BloodHound user above is held back by gaps of this kind.
6. Demand for Cypher over one's own SQLite tables is not shown.

What survives these: writes and reads on the user's own tables, in the user's own transaction, with refusals instead of silent differences and a stated consistency rule. If [#34](https://github.com/humemai/humemdb/issues/34) cannot show that Cypher is clearly easier than SQL on real schemas, the [product note](product-note.md) already says to stop.

## What the plan repeats, where it is hard, what to adopt

| the plan | already solved or tried | hard problem to expect |
|---|---|---|
| path SQL, row budget, two-sided search | cypher-to-sql, DAWGS | budgets that cut results silently |
| clause order of writes, `MERGE` per row | cypher-to-sql | `MERGE` speed |
| TCK harness and Neo4j comparison | cypher-to-sql, ClickGraph | a TCK pass that hides wrong results |
| mapping existing tables | ClickGraph, Cytosm | many table layouts per label and type |
| trigger change tracking | sqlite-chronicle, PowerSync | deletes, replaced rows, reused ids |
| SQLite to columnar copy | LadybugDB | lost deletes, schema changes |
| parser | decypher and others | one maintainer, young crates |

## What this changes

Nothing here is decided. Each point has a recommendation.

1. **Architecture ([#40](https://github.com/humemai/humemdb/issues/40)).** Add an explicit binding stage between parser and plan: each name resolved once against the scope of its clause, scopes carried by plan operators, `OPTIONAL MATCH` as one operator, a variable-length path as an ordinary relation, unions for direction and label inside the element, and no pass that edits SQL after it is assembled. Recommendation: write this into the architecture note before [#46](https://github.com/humemai/humemdb/issues/46).
2. **Parser ([#40](https://github.com/humemai/humemdb/issues/40), [#46](https://github.com/humemai/humemdb/issues/46)).** Recommendation: keep `decypher` behind the `syntax` module, run the existing harness once on `opencypher`, and do not vendor ClickGraph's planner, which is built around another database and has a replacement of its middle layer proposed. Read its design and its bug list instead.
3. **Tests ([#38](https://github.com/humemai/humemdb/issues/38), [#43](https://github.com/humemai/humemdb/issues/43)).** Recommendation: commit Neo4j results as expected files so that pull requests compare without a Neo4j server, refresh them nightly, and mark known differences as expected failures that must be removed when fixed. Add property tests taken from the bugs above: rows of `*m..n` equal the sum of rows of `*k..k`; undirected paths of two hops and more; zero hops with a filter; an optional fixed length; an aggregate over no rows. Never report a TCK count without the differential result.
4. **Paths ([#37](https://github.com/humemai/humemdb/issues/37)).** Recommendation: adopt start-node seeding, keep the row budget of the [paths check](cypher-paths-checked.md) and add a test that a filter on the end node cannot make the budget cut silently, and search many start and end pairs in one level step. Ask for DuckDB 2.0 only where recursion speed matters.
5. **Errors ([#42](https://github.com/humemai/humemdb/issues/42), [#44](https://github.com/humemai/humemdb/issues/44)).** The semantics note raises on division by zero through a registered function. Recommendation: let `humemdb-cypher` also offer the failing-SQL form for connections without registered functions.
6. **Writes ([#35](https://github.com/humemai/humemdb/issues/35), [#48](https://github.com/humemai/humemdb/issues/48)).** Recommendation: keep clause-by-clause execution, expect `MERGE` to be the slow statement, measure it early, and leave a keyed bulk upsert to the `humemdb` API rather than to Cypher.
7. **SQL/PGQ renderer ([#50](https://github.com/humemai/humemdb/issues/50)).** Recommendation: not now, and close the issue unless a user asks. PostgreSQL removed the feature and DuckPGQ's default differs from Cypher.
8. **GQL ([#39](https://github.com/humemai/humemdb/issues/39)).** Recommendation: state the match mode in the subset definition, keep Cypher's, and refuse any later GQL spelling that would silently mean repeatable elements.
9. **Mapping ([#32](https://github.com/humemai/humemdb/issues/32), [#33](https://github.com/humemai/humemdb/issues/33)).** Recommendation: use ClickGraph's [table layouts](https://github.com/genezhang/clickgraph#readme) (foreign key as edge, denormalized, and others) as a checklist for what the declared format must express later.
10. **Consistency ([#12](https://github.com/humemai/humemdb/issues/12), [#18](https://github.com/humemai/humemdb/issues/18)).** Recommendation: keep triggers and the random token. Measure the one-row-per-key table against the log, since it bounds growth. Add fault cases: Litestream running beside the library, `INSERT OR REPLACE` with recursive triggers off, and a reused row id.
11. **Embedding ([#16](https://github.com/humemai/humemdb/issues/16), [#21](https://github.com/humemai/humemdb/issues/21)).** Recommendation: keep the SQLite floor, re-export `rusqlite`, document that sqlx users need 0.9.1 or newer, and add a CI job that resolves both together.
12. **Product ([#8](https://github.com/humemai/humemdb/issues/8)).** Recommendation: before [#21](https://github.com/humemai/humemdb/issues/21), write a short comparison with LadybugDB's SQLite replication and narrow the promise to the user's own tables and the user's own transaction.

## Maintenance and licences

Read from the GitHub API on 2026-11-30. "Commits" counts the default branch since 2026-09-01. "Open" counts open issues without pull requests. `other` means GitHub did not match a standard licence.

| project | last commit | commits | latest GitHub release | open | licence |
|---|---|---|---|---|---|
| [cypher-to-sql](https://github.com/joeferner/cypher-to-sql) | 2026-11-16 | 83 | v1.2.0 (2026-11-16) | 5 | MIT |
| [ClickGraph](https://github.com/genezhang/clickgraph) | 2026-11-30 | 273 | v0.6.8-deltagraph-prev (2026-08-10) | 33 | Apache-2.0 |
| [DAWGS](https://github.com/SpecterOps/DAWGS) | 2026-11-23 | 49 | v1.0.2 (2026-11-17) | 0 | MIT |
| [BloodHound](https://github.com/SpecterOps/BloodHound) | 2026-11-26 | 370 | v9.10.1 (2026-11-19) | 71 | Apache-2.0 |
| [Apache AGE](https://github.com/apache/age) | 2026-11-23 | 23 | PG18/v1.8.0-rc0 (2026-07-09) | 244 | Apache-2.0 |
| [AgensGraph](https://github.com/skaiworldwide-oss/agensgraph) | 2026-10-29 | 47 | v2.18.6.1 (2026-10-28) | 155 | Apache-2.0 |
| [Neo4j (community)](https://github.com/neo4j/neo4j) | 2026-10-20 | 328 | not tracked here | 237 | GPL-3.0 |
| [GraphQLite](https://github.com/colliery-io/graphqlite) | 2026-11-23 | 154 | v1.0.0 (2026-11-10) | 0 | MIT |
| [DuckPGQ](https://github.com/cwida/duckpgq-extension) | 2026-11-23 | 75 | none on GitHub | 32 | MIT |
| [cypher-sql-go](https://github.com/vmikhailov/cypher-sql-go) | 2026-11-24 | 57 | v0.2.0 (2026-10-02) | 0 | MIT |
| [cyphersql](https://github.com/MahmoudHassanen99/cyphersql) | 2026-11-24 | 6 | none on GitHub | 0 | Apache-2.0 |
| [openCypherTranspiler](https://github.com/microsoft/openCypherTranspiler) | 2022-11-28, archived | 0 | none on GitHub | 1 | MIT |
| [Cytosm](https://github.com/cytosm/cytosm) | 2017-10-31 | 0 | none on GitHub | 7 | other |
| [Morpheus](https://github.com/opencypher/morpheus) | 2026-01-14 | 0 | 0.4.2 (2019-06-03) | 25 | Apache-2.0 |
| [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) | 2025-12-12 | 0 | none on GitHub | 3 | MIT |
| [Kùzu](https://github.com/kuzudb/kuzu) | 2025-10-10, archived | 0 | v0.11.3 (2025-10-10) | 307 | MIT |
| [LadybugDB](https://github.com/LadybugDB/ladybug) | 2026-11-29 | 762 | v0.23.1 (2026-11-29) | 155 | MIT |
| [LadybugDB extensions](https://github.com/LadybugDB/extensions) | 2026-11-22 | 95 | none on GitHub | 6 | MIT |
| [openCypher](https://github.com/opencypher/openCypher) | 2026-03-20 | 0 | 2024.3 (2026-03-20) | 41 | Apache-2.0 |
| [OpenGQL grammar](https://github.com/opengql/grammar) | 2025-06-17 | 0 | 1.9.0 (2025-06-17) | 4 | Apache-2.0 |
| [decypher](https://github.com/sunsided/decypher) | 2026-11-27 | 99 | v0.4.1 (2026-11-27) | 0 | Apache-2.0 |
| [open-cypher](https://github.com/a-poor/open-cypher) | 2026-10-17 | 31 | v0.5.0 (2026-10-17) | 0 | Apache-2.0 |
| [Uni](https://github.com/rustic-ai/uni-db) | 2026-11-24 | 533 | v6.0.0 (2026-11-24) | 13 | Apache-2.0 |
| [Drasi](https://github.com/drasi-project/drasi-core) | 2026-11-16 | 52 | drasi-index-garnet-v0.3.8 (2026-11-11) | 168 | Apache-2.0 |
| [SurrealDB](https://github.com/surrealdb/surrealdb) | 2026-11-17 | 876 | v4.0.1 (2026-11-09) | 355 | other |
| [selene-db](https://github.com/jscott3201/selene-db) | 2026-09-13 | 49 | v2.0.0-alpha.1 (2026-09-13) | 1 | Apache-2.0 |
| [Grafeo](https://github.com/GrafeoDB/grafeo) | 2026-11-23 | 1336 | v0.6.3 (2026-11-15) | 103 | Apache-2.0 |
| [frogql](https://github.com/pleiad/frogql) | 2026-11-15 | 93 | v0.6.0 (2026-10-25) | 14 | MIT |
| [DuckDB](https://github.com/duckdb/duckdb) | 2026-11-29 | 12692 | v2.0.1 (2026-11-20) | 735 | MIT |
| [DuckDB sqlite extension](https://github.com/duckdb/duckdb-sqlite) | 2026-11-24 | 121 | none on GitHub | 28 | MIT |
| [duckdb-rs](https://github.com/duckdb/duckdb-rs) | 2026-11-26 | 86 | v1.20001.0 (2026-11-20) | 21 | MIT |
| [rusqlite](https://github.com/rusqlite/rusqlite) | 2026-11-26 | 98 | v0.43.0 (2026-11-15) | 143 | MIT |
| [sqlx](https://github.com/transact-rs/sqlx) | 2026-11-25 | 48 | none on GitHub | 706 | Apache-2.0 |
| [diesel](https://github.com/diesel-rs/diesel) | 2026-11-27 | 526 | v2.4.0 (2026-11-13) | 115 | Apache-2.0 |
| [Turso](https://github.com/tursodatabase/turso) | 2026-11-29 | 5113 | v0.8.4 (2026-11-20) | 1553 | MIT |
| [Litestream](https://github.com/benbjohnson/litestream) | 2026-11-28 | 96 | v0.5.18 (2026-11-03) | 59 | Apache-2.0 |
| [LiteFS](https://github.com/superfly/litefs) | 2026-10-30 | 1 | v0.5.14 (2025-04-22) | 61 | Apache-2.0 |
| [cr-sqlite](https://github.com/vlcn-io/cr-sqlite) | 2026-08-10 | 0 | v0.16.3 (2024-01-17) | 48 | MIT |
| [PowerSync core](https://github.com/powersync-ja/powersync-sqlite-core) | 2026-11-13 | 18 | v0.5.4 (2026-10-16) | 2 | Apache-2.0 |
| [sqlite-chronicle](https://github.com/simonw/sqlite-chronicle) | 2026-06-16 | 0 | 0.6.1 (2026-02-15) | 2 | Apache-2.0 |
| [APSW](https://github.com/rogerbinns/apsw) | 2026-11-23 | 137 | 3.54.1.0 (2026-10-19) | 29 | other |
| [sqlite-vec](https://github.com/asg017/sqlite-vec) | 2026-05-18 | 0 | v0.1.9 (2026-03-31) | 168 | Apache-2.0 |

SQLite is public domain. Microsoft Fabric, BigQuery, Spanner, and Oracle are vendor services and products.

## Not covered

I did not read the ISO texts, the code of Cytosm, the Spanner and Oracle pages again, or any translator's source beyond the files linked here. I did not read the papers on Kùzu, predefined joins, or Free Join, or [Raqlet](https://arxiv.org/pdf/2508.03978), which compiles Cypher to SQL through Datalog and appeared in a search. Nothing was run, so every conflict or failure marked inferred needs a test.
