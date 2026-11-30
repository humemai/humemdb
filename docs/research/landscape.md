# Landscape: does the HumemDB promise stand?

Research note, 2026-11-30, for [#8](https://github.com/humemai/humemdb/issues/8). **Recommendations only. The decisions are open.** This was reading only: no third-party code was installed or run. **(source)** means I read it in the project's code, documentation, releases, or issues. **(claim)** means the project says it about itself. **(inferred)** is my conclusion. "Not found" means I did not find it in what I read, not that it does not exist.

## Answer

The promise does not stand as written. "One embedded store with SQL, Cypher, and vectors for agent memory" is already offered, in whole or in part, by several projects, and "a graph over your own tables" is no longer open ground for reads: LadybugDB's SQLite extension has it in source and tests.

I found nothing that a whole new database would do that users ask for and nobody else does. I found one narrow gap: a Cypher query over the application's own SQLite tables, run on the application's own connection and inside its transaction, next to vector and keyword search that see the same state. That is `humemdb-cypher` plus SQLite and its extensions. It does not need a database around it, and I found no user asking for it. The [engine prior work note](engine-prior-work.md), written the same day, reaches the same gap from the translator side and counts writes as part of it.

My recommendation: make `humemdb-cypher` over plain SQLite the first release, treat the HumemDB database layer as unproven until someone outside the project needs it, add keyword search to the scope, and keep DuckDB out.

## Comparison

"Own tables" means a graph query over tables the application declared, without copying them by hand.

| project | SQL | graph query | vector / keyword | own tables | storage |
|---|---|---|---|---|---|
| SQLite + FTS5 + a vector extension | yes | recursive SQL | vec1 or sqlite-vec / FTS5 | SQL only | SQLite file |
| HumemDB (planned, no code) | yes | Cypher | vec1 / not mentioned | yes | SQLite file |
| [Velr](https://github.com/velr-ai/velr) | claimed | openCypher | yes / BM25 (claim) | not found | SQLite file (claim) |
| [GraphQLite](https://github.com/colliery-io/graphqlite) | yes | Cypher | sqlite-vec / FTS5 (inferred) | no | SQLite file |
| [LadybugDB](https://github.com/LadybugDB/ladybug) | no | Cypher | yes / yes | reads SQLite and PostgreSQL | own file |
| [Turso](https://github.com/tursodatabase/turso) | yes | not found | exact only / experimental | no | SQLite-compatible |
| [ArcadeDB embedded](https://github.com/ArcadeData/arcadedb) | yes | Cypher, more | yes / not checked | no | own |
| [Relate](https://github.com/relatedb/relate) | no | Cypher | yes / yes | no | own file or folder |
| [FalkorDBLite](https://github.com/FalkorDB/falkordblite) | no | Cypher | not checked | no | own, in a Redis subprocess |
| [HelixDB](https://github.com/HelixDB/helix-db) | no | own, Cypher in source builds | yes / BM25 | no | own |
| [Grafeo](https://github.com/GrafeoDB/grafeo) | SQL/PGQ | GQL, Cypher | HNSW / BM25 | not found | own |
| [SurrealDB](https://github.com/surrealdb/surrealdb) | dialects (claim) | own, GQL | yes / yes | no | own |
| [LanceDB](https://github.com/lancedb/lancedb) | claimed | no | yes / yes | no | own |
| DuckDB + [DuckPGQ](https://github.com/cwida/duckpgq-extension) + [vss](https://github.com/duckdb/duckdb-vss) | yes | SQL/PGQ | vss / not checked | DuckDB tables | DuckDB file |

## The closest three, and what a first release would have to do

| competitor | why it is close | what it does not do (not found) |
|---|---|---|
| SQLite + FTS5 + a vector extension | what agent products use today; rows, vectors, and keywords in one transaction | Cypher over your own tables |
| LadybugDB | most downloaded embedded graph database here that is still maintained; Cypher over SQLite tables | query inside the application's own transaction; SQL on its own data |
| Velr | the same shape: embedded, Rust, SQLite file, Cypher, vectors, BM25. One person wrote almost all of its commits, the repository is under a year old, and the engine is a closed binary, so it matches in shape and is weak in staying power (changed 2026-11-30, credibility check) | a graph over your tables; engine source is not published |

[Turso](https://github.com/tursodatabase/turso), embedded ArcadeDB, and Relate come next.

If the project goes ahead, I recommend that the first release is defined by four tests, because together they are the only thing I did not find elsewhere (inferred):

1. A `MATCH` over tables the user declared, on the user's connection, sees the rows that the same transaction just wrote.
2. One query combines a filter, keyword search, vector search, and a graph hop over that state.
3. A deleted or rolled-back row never comes back from any of the four.
4. The user's schema needs no new node or edge tables, and every other SQLite client still reads the user's tables.

Tests 2 to 4 are largely what plain SQLite gives already (`vec1` commits and rolls back with the rows in the [vector note](vector-path.md); the filtered search and the flush before a search need glue). Test 1 is where the project adds something.

## Evidence

### A graph over your own tables

- LadybugDB's SQLite extension has a test that declares a relationship table over a SQLite table, `CREATE REL TABLE sqlite_edges (FROM pushdown.nodes TO pushdown.nodes, weight INT64) WITH (storage = 'pushdown.edges')`, and runs `MATCH` over it ([test file](https://github.com/LadybugDB/extensions/blob/3e6d45bba993dbcb0a2b80921b9fa5f544b44bb6/sqlite/test/test_files/sqlite.test), source).
- The same extension has change capture from the SQLite write-ahead log into Ladybug's own tables, with `sqlite_register_node`, `sqlite_register_edge`, and a background thread. Its [design note](https://github.com/LadybugDB/extensions/blob/3e6d45bba993dbcb0a2b80921b9fa5f544b44bb6/sqlite/docs/cdc_design.md) says "implemented" and lists limits: one direction only, no composite keys, and deletes may be missed across a restart (source). The [0.22 release post](https://blog.ladybugdb.com/post/ladybug-0-22-0-release/) (2026-10-26) announces replication from SQLite into Ladybug, names coding agents that use SQLite as an audience, and says the extension links its own SQLite copy (claim). I did not run it.
- The extension opens the file itself, so it cannot see another connection's uncommitted rows (inferred from SQLite's isolation). Because it carries its own copy of SQLite, the [two-copies hazard](analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits) may apply when the application holds the same file in the same process (inferred, not tested).
- For PostgreSQL, [pg_ladybug](https://docs.ladybugdb.com/integrations/postgres/) registers existing tables as nodes and edges and rewrites a Cypher pattern into one SQL join (claim).
- [cypher-to-sql](https://github.com/joeferner/cypher-to-sql), first published this month, runs Cypher on the caller's database driver, SQLite included, but over its own node and relationship tables ([schema](https://github.com/joeferner/cypher-to-sql/blob/main/docs/schema.md), source).
- Translators that map existing tables exist for warehouses and server databases; I found none that does it for SQLite ([engine prior work note](engine-prior-work.md)).

### Embedded and one-file alternatives

- Velr stores a property graph in a SQLite file and offers openCypher, vector search, and BM25, in public alpha ([README](https://github.com/velr-ai/velr), claim). The drivers are MIT; the engine ships as a binary under its own [redistribution license](https://github.com/velr-ai/velr-rust-driver/blob/main/LICENSE.runtime) (source).
- Cognee can keep its relational, graph, and vector stores on Turso, embedded, with the graph held as tables and vector search as an exact scan ([configuration template](https://github.com/topoteretes/cognee/blob/f63e43e4bc7df671ed3ca32a3dc4cdec616fb805/.env.template), source). Turso itself lists vector indexing as roadmap and full-text search as experimental ([README](https://github.com/tursodatabase/turso#readme)); a request for an openCypher property graph is [open](https://github.com/tursodatabase/turso/issues/5082).
- Graphiti 0.32 [removed its Kuzu driver and added a Relate driver](https://github.com/getzep/graphiti/releases/tag/v0.32.1) (2026-11-24, source). The Relate repository dates from 2026-11-04. Relate keeps the whole graph in memory and expects one user or agent per process ([limitations](https://github.com/relatedb/relate/blob/main/docs/limitations.md), claim).
- LadybugDB allows one read-write process per database, or several read-only ones ([concurrency](https://docs.ladybugdb.com/concurrency/), source). HelixDB's embedded mode allows [one writer per database](https://docs.helix-db.com/database/helix-db/start-here/local-development/embedded-database) across processes.
- FalkorDB's engine is [SSPL or AGPL](https://github.com/FalkorDB/FalkorDB/blob/main/LICENSE), and FalkorDBLite has [no Windows wheels](https://github.com/FalkorDB/falkordblite#requirements). SurrealDB is under the [Business Source License](https://github.com/surrealdb/surrealdb/blob/main/LICENSE).
- DuckDB 2.0 added a [client-server protocol](https://duckdb.org/2026/10/21/announcing-duckdb-200). It does not change the conclusions of the analytics note, which concern a shared SQLite file.

### What memory products store in

| product | where memory lives | source |
|---|---|---|
| Claude Code | Markdown files | [docs](https://code.claude.com/docs/en/memory) |
| Codex | local memory files | [docs](https://learn.chatgpt.com/docs/customization/memories?surface=app) |
| OpenClaw | Markdown files; SQLite index with keyword and vector search | [docs](https://docs.openclaw.ai/concepts/memory) |
| Hermes Agent | two small Markdown files; SQLite FTS5 over sessions | [docs](https://hermes-agent.nousresearch.com/docs/user-guide/features/memory) |
| Letta Code | files in a git repository | [docs](https://docs.letta.com/letta-code/memory) |
| Engram | SQLite with FTS5 | [README](https://github.com/Gentleman-Programming/engram) |
| claude-mem | SQLite plus a Chroma sidecar | [tracker](https://github.com/thedotmack/claude-mem/issues/3610) |
| MemPalace | Chroma; also an exact-search SQLite backend | [source](https://github.com/MemPalace/mempalace/blob/main/mempalace/backends/sqlite_exact.py) |
| Mem0, open source | Qdrant by default, history in SQLite | [vector config](https://github.com/mem0ai/mem0/blob/main/mem0/vector_stores/configs.py), [base config](https://github.com/mem0ai/mem0/blob/main/mem0/configs/base.py) |
| Graphiti | Neo4j, FalkorDB, Neptune, or Relate | [README](https://github.com/getzep/graphiti#readme) |
| Cognee | SQLite, LanceDB, and an embedded graph by default; Turso or PostgreSQL optional | [template](https://github.com/topoteretes/cognee/blob/f63e43e4bc7df671ed3ca32a3dc4cdec616fb805/.env.template), [README](https://github.com/topoteretes/cognee#readme) |
| LangMem | any LangGraph store | [README](https://github.com/langchain-ai/langmem) |
| Hindsight | PostgreSQL with pgvector, embedded for local use | [README](https://github.com/vectorize-io/hindsight) |
| Beads | Dolt; its SQLite backend was removed | [changelog](https://github.com/gastownhall/beads/blob/main/CHANGELOG.md) |

Mem0 3.0 [removed external graph stores from the open-source package](https://github.com/mem0ai/mem0/blob/main/docs/migration/oss-v2-to-v3.mdx) and kept graph memory in its hosted platform (source). The five agent products at the top of the table describe no built-in graph database in the pages I read. Beads shows a need that one local file does not meet: its [README](https://github.com/gastownhall/beads#readme) gives cell-level merge, branches, and sync between machines as what Dolt provides.

### What users report

| in their words | where | would one file with SQL, graph, and vectors solve it? |
|---|---|---|
| "A personal agent running on a laptop shouldn't need Docker or a database server" | [Graphiti #1240](https://github.com/getzep/graphiti/issues/1240) | yes, and embedded backends now exist |
| "Embedded, local-first Graphiti applications currently need a separate graph service" | [Graphiti #2158](https://github.com/getzep/graphiti/issues/2158) | yes; closed with Relate |
| "ChromaDB's local PersistentClient is fundamentally single-process" | [MemPalace #1963](https://github.com/MemPalace/mempalace/issues/1963) | yes; SQLite with an extension already does |
| "a semantic search that is silently degraded" (a vector sidecar) | [claude-mem #3610](https://github.com/thedotmack/claude-mem/issues/3610) | yes; the same |
| "Kuzu worker crash leaves orphaned database lock" | [Cognee #3708](https://github.com/topoteretes/cognee/issues/3708) | likely, for a graph kept in SQLite |
| "The embeddings of deleted items persist in the database indefinitely." | [LangGraph #8757](https://github.com/langchain-ai/langgraph/issues/8757) | not by itself: it is one SQLite file, with foreign keys off |
| "can partially persist changes when a later operation in the same batch raises" | [LangGraph #8590](https://github.com/langchain-ai/langgraph/issues/8590) | not by itself: transaction handling |
| "it cannot express relationships between memories" (flat files) | [Hermes #346](https://github.com/NousResearch/hermes-agent/issues/346) | partly |
| "contradictory memories accumulate over time instead of the newer fact superseding the older" | [Mem0 #4956](https://github.com/mem0ai/mem0/issues/4956) | no: memory logic |
| "LLM inference expenses are pretty high" | [Graphiti #467](https://github.com/getzep/graphiti/issues/467) | no |
| "Database grows unbounded" | [claude-mem #2793](https://github.com/thedotmack/claude-mem/issues/2793) | no: retention |
| "tables have no retention policy" | [OpenClaw #114612](https://github.com/openclaw/openclaw/issues/114612) | no: retention, inside SQLite |
| "MEMORY.md silently truncated when over size limit" | [Claude Code #99403](https://github.com/anthropics/claude-code/issues/99403) | no: what gets loaded into context |

The pain that one file would remove is mostly "stop running a second store or process". SQLite with an extension removes it today (inferred). The rest sits in the memory layer, which the [product note](product-note.md) rightly lists as a non-goal. I searched the trackers of Apache AGE and GraphQLite for "existing tables", and LadybugDB's for "sqlite tables attach", and saw no request for Cypher over SQLite tables. These were narrow searches, so that is weak evidence either way.

### Activity, licenses, and adoption

Generated by [`landscape.py`](experiments/landscape/landscape.py) from [`figures.json`](experiments/landscape/results/figures.json), fetched 2026-11-30. Download counts include automated builds and mirrors, and a package installed as a dependency of a popular tool counts like a chosen one. Open issues exclude pull requests. A `?` means the request failed, and `-` means no package was counted.

<details>
<summary>Databases and extensions</summary>

<!-- table:databases -->
| project | license | last commit; commits since 2026-09-01 | latest release | open issues | downloads: PyPI month / npm month / crates 90 days |
|---|---|---|---|---|---|
| [sqlite-vec](https://github.com/asg017/sqlite-vec) | Apache-2.0 | 2026-05-18; 0 | v0.1.9 (2026-03-31) | 168 | 7.5M / 7.6M / 1.8M |
| [sqlite-vector](https://github.com/sqliteai/sqlite-vector) | Apache-2.0 | 2026-11-01; 13 | 1.2.0 (2026-11-01) | 3 | 14k / 10k / - |
| [GraphQLite](https://github.com/colliery-io/graphqlite) | MIT | 2026-11-23; 154 | v1.0.0 (2026-11-10) | 0 | 7k / - / 2k |
| [Velr](https://github.com/velr-ai/velr) | binary runtime | 2026-11-15; 7 | v0.2.61 (2026-11-15) | 0 | 6k / - / 443 |
| [LadybugDB](https://github.com/LadybugDB/ladybug) | MIT | 2026-11-29; 762 | v0.23.1 (2026-11-29) | 155 | 475k / 282k / 811k |
| [Turso](https://github.com/tursodatabase/turso) | MIT | 2026-11-29; 5113 | v0.8.4 (2026-11-20) | 1553 | 37k / 497k / 1.0M |
| [libSQL](https://github.com/tursodatabase/libsql) | MIT | 2026-11-07; 5 | libsql-server-v0.24.32 (2025-02-14) | 428 | 199k / 24.5M / 844k |
| [ArcadeDB](https://github.com/ArcadeData/arcadedb) | Apache-2.0 | 2026-11-29; 6603 | 26.11.1 (2026-11-04) | 295 | 26k / - / - |
| [Relate](https://github.com/relatedb/relate) | Apache-2.0 | 2026-11-30; 918 | v1.4.0 (2026-11-27) | 9 | 17k / - / - |
| [FalkorDBLite](https://github.com/FalkorDB/falkordblite) | BSD wrapper, SSPL or AGPL engine | 2026-11-29; 36 | v0.13.0 (2026-11-29) | 9 | 182k / 8k / - |
| [HelixDB](https://github.com/HelixDB/helix-db) | Apache-2.0 | 2026-11-26; 1614 | v3.7.0 (2026-11-11) | 5 | - / - / 8k |
| [Grafeo](https://github.com/GrafeoDB/grafeo) | Apache-2.0 | 2026-11-23; 1336 | v0.6.3 (2026-11-15) | 103 | 16k / 2k / 19k |
| [SurrealDB](https://github.com/surrealdb/surrealdb) | BSL 1.1 | 2026-11-17; 876 | v4.0.1 (2026-11-09) | 355 | 156k / 274k / 621k |
| [LanceDB](https://github.com/lancedb/lancedb) | Apache-2.0 | 2026-11-28; 832 | v0.41.0 (2026-10-29) | 487 | 6.1M / 2.2M / 1.6M |
| [Chroma](https://github.com/chroma-core/chroma) | Apache-2.0 | 2026-11-28; 62 | 1.5.9 (2026-05-05) | 386 | 7.9M / 1.2M / - |
| [DuckPGQ](https://github.com/cwida/duckpgq-extension) | MIT | 2026-11-23; 75 | none on GitHub | 32 | - / - / - |
| [duckdb-vss](https://github.com/duckdb/duckdb-vss) | MIT | 2026-11-25; 59 | none on GitHub | 15 | - / - / - |
| [CortexDB](https://github.com/liliang-cn/cortexdb) | MIT | 2026-11-30; 596 | v2.177.0 (2026-11-29) | 2 | - / - / - |
| [Minigraf](https://github.com/project-minigraf/minigraf) | Apache-2.0 | 2026-11-26; 142 | v2.0.12 (2026-11-18) | 20 | - / - / - |
| [mnestic (CozoDB fork)](https://github.com/shuruheel/mnestic) | MPL-2.0 | 2026-11-29; 167 | v0.20.0 (2026-11-22) | 10 | - / - / - |
| [cypher-to-sql](https://github.com/joeferner/cypher-to-sql) | MIT | 2026-11-16; 83 | v1.2.0 (2026-11-16) | 5 | - / - / - |
| [DuckDB](https://github.com/duckdb/duckdb) | MIT | 2026-11-29; 12692 | v2.0.1 (2026-11-20) | 735 | - / - / - |
| [FalkorDB](https://github.com/FalkorDB/FalkorDB) | SSPL or AGPL | 2026-11-26; 352 | v4.22.5 (2026-11-26) | 702 | - / - / - |
| [Apache AGE](https://github.com/apache/age) | Apache-2.0 | 2026-11-23; 23 | PG18/v1.8.0-rc0 (2026-07-09) | 244 | - / - / - |
| [pg_ladybug](https://github.com/LadybugDB/pg_ladybug) | PostgreSQL | 2026-10-01; 4 | v0.21.2 (2026-10-01) | 4 | - / - / - |
| [Dolt](https://github.com/dolthub/dolt) | Apache-2.0 | 2026-11-25; 1262 | v2.7.7 (2026-11-25) | 641 | - / - / - |
<!-- /table:databases -->

</details>

<details>
<summary>Memory frameworks and agent products</summary>

<!-- table:frameworks -->
| project | license | last commit; commits since 2026-09-01 | latest release | open issues | downloads: PyPI month / npm month / crates 90 days |
|---|---|---|---|---|---|
| [Mem0](https://github.com/mem0ai/mem0) | Apache-2.0 | 2026-11-27; 68 | ts-v3.3.1 (2026-09-25) | 550 | 2.3M / 1.0M / - |
| [Graphiti](https://github.com/getzep/graphiti) | Apache-2.0 | 2026-11-27; 164 | mcp-v1.1.5 (2026-11-24) | 278 | 891k / - / - |
| [Cognee](https://github.com/topoteretes/cognee) | Apache-2.0 | 2026-11-28; 3052 | v1.6.11 (2026-11-26) | 757 | 207k / - / - |
| [Letta server](https://github.com/letta-ai/letta) | Apache-2.0 | 2026-10-18; 4 | 0.16.8 (2026-05-14) | 1 | 9k / - / - |
| [Letta Code](https://github.com/letta-ai/letta-code) | Apache-2.0 | 2026-11-29; 966 | v0.34.73 (2026-11-29) | 226 | - / - / - |
| [LangMem](https://github.com/langchain-ai/langmem) | MIT | 2026-11-16; 13 | none on GitHub | 60 | 856k / - / - |
| [LangGraph SQLite stores](https://github.com/langchain-ai/langgraph) | MIT | 2026-11-25; 280 | cli==0.4.44 (2026-11-25) | 379 | 4.3M / - / - |
| [claude-mem](https://github.com/thedotmack/claude-mem) | Apache-2.0 | 2026-11-30; 2606 | v17.1.1 (2026-11-29) | 58 | - / 508k / - |
| [MemPalace](https://github.com/MemPalace/mempalace) | MIT | 2026-11-26; 762 | v3.12.0 (2026-11-12) | 379 | 69k / - / - |
| [Hindsight](https://github.com/vectorize-io/hindsight) | MIT | 2026-11-27; 1628 | v1.3.0 (2026-11-24) | 160 | 52k / - / - |
| [qmd](https://github.com/tobi/qmd) | MIT | 2026-11-20; 130 | v2.9.0 (2026-11-18) | 141 | - / 310k / - |
| [OpenClaw](https://github.com/openclaw/openclaw) | MIT | 2026-11-30; 48627 | v2026.11.12 (2026-11-29) | 5446 | - / - / - |
| [Hermes Agent](https://github.com/NousResearch/hermes-agent) | MIT | 2026-11-29; 51062 | v0.23.5 (2026-11-28) | 20038 | - / - / - |
| [Codex](https://github.com/openai/codex) | Apache-2.0 | 2026-11-30; 4294 | rust-v0.172.0 (2026-11-24) | 28763 | - / - / - |
| [Claude Code](https://github.com/anthropics/claude-code) | all rights reserved | 2026-11-29; 441 | v2.1.332 (2026-11-25) | 15415 | - / - / - |
| [Engram](https://github.com/Gentleman-Programming/engram) | MIT | 2026-11-24; 808 | v3.7.2 (2026-11-14) | 50 | - / - / - |
| [Beads](https://github.com/gastownhall/beads) | MIT | 2026-11-28; 912 | v1.3.4 (2026-11-04) | 1068 | - / - / - |
<!-- /table:frameworks -->

</details>

<details>
<summary>Rust crates that depend on each database (crates.io reverse dependencies)</summary>

<!-- table:dependents -->
| crate | crates that depend on it |
|---|---|
| `surrealdb` | 184 |
| `libsql` | 155 |
| `sqlite-vec` | 152 |
| `turso` | 113 |
| `lancedb` | 107 |
| `lbug` | 19 |
| `cozo` | 8 |
| `grafeo` | 5 |
| `kuzu` | 4 |
| `memvid-core` | 4 |
| `graphqlite` | 3 |
| `helix-db` | 2 |
| `velr` | 1 |
<!-- /table:dependents -->

</details>

### Projects that stopped or went quiet

<!-- table:stopped -->
| project | license | last commit; commits since 2026-09-01 | latest release | open issues | downloads: PyPI month / npm month / crates 90 days |
|---|---|---|---|---|---|
| [Kuzu](https://github.com/kuzudb/kuzu) | MIT | 2025-10-10; 0; archived | v0.11.3 (2025-10-10) | 307 | 484k / 19k / 80k |
| [CozoDB](https://github.com/cozodb/cozo) | MPL-2.0 | 2024-12-04; 0 | v0.7.6 (2023-12-11) | 43 | 7k / 2k / 29k |
| [RyuGraph](https://github.com/predictable-labs/ryugraph) | MIT | 2025-12-06; 0 | v25.9.2 (2025-12-06) | 13 | - / - / - |
| [Bighorn](https://github.com/Kineviz/bighorn) | MIT | 2026-08-07; 0; archived | none on GitHub | 0 | - / - / - |
| [Vela's Kuzu fork](https://github.com/Vela-Engineering/kuzu) | MIT | 2026-06-14; 0 | v0.12.0-vela.2efa20b (2026-06-14) | 0 | - / - / - |
| [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) | MIT | 2025-12-12; 0 | v0.1.0-alpha.0 (2025-11-14) | 3 | - / - / - |
| [GraphLite](https://github.com/GraphLite-AI/GraphLite) | Apache-2.0 | 2026-01-30; 0 | none on GitHub | 19 | - / - / - |
| [CortexaDB](https://github.com/anaslimem/CortexaDB) | Apache-2.0 | 2026-04-21; 0 | v1.0.1 (2026-04-16) | 0 | 285 / - / - |
| [AgentDB (hvrcharon1)](https://github.com/hvrcharon1/agentdb) | public domain | 2026-07-09; 0 | v0.7.0 (2026-07-08) | 0 | - / - / - |
| [SochDB](https://github.com/sochdb/sochdb) | AGPL-3.0 | 2026-09-19; 1 | v2.1.0 (2026-06-28) | 0 | 209 / - / - |
| [Memvid](https://github.com/memvid/memvid) | Apache-2.0 | 2026-07-14; 0 | v2.0.140 (2026-05-27) | 18 | 1k / 35k / 21k |
<!-- /table:stopped -->

- Kuzu was archived with the note "Kuzu is working on something new" ([README](https://github.com/kuzudb/kuzu#readme), source). The press reported from an EU filing that [Apple agreed to acquire the company](https://betakit.com/apple-strikes-deal-to-acquire-canadian-database-software-startup-kuzu/). Its Python package is still downloaded about as often as LadybugDB's, which suggests that users move slowly (inferred).
- CozoDB users ask ["Is cozo still being maintained?"](https://github.com/cozodb/cozo/issues/301); a fork, [mnestic](https://github.com/shuruheel/mnestic), is active.
- For the others in the table I found no stated reason. I did not search each one for it.
- The three agent-memory databases in the product note (CortexaDB, AgentDB, SochDB) have had at most one commit since 2026-09-01.
- `sqlite-vec` has had no commit on its default branch since 2026-05-18, while it is one of the most downloaded packages here. One person wrote almost all of its commits (changed 2026-11-30, credibility check). libSQL has had very few commits since September, while its successor Turso is very active.

## The strongest case against building it

1. **Users already have an answer.** The agent products above keep files or plain SQLite, several with keyword and vector search over them. Much of the pain in the table above is retention, stale facts, cost, and context size, which a database does not fix.
2. **Graph demand is uneven.** Mem0 dropped external graph stores from its open-source package. The frameworks that want graphs (Graphiti, Cognee) integrate through their own backend interfaces and already have embedded choices. A Graphiti backend is a [large contract](https://github.com/getzep/graphiti/issues/2158) (its proposal names eleven operation families).
3. **Each part has a faster owner.** SQLite has `vec1`; LadybugDB has Cypher, vectors, keyword search, and now SQLite tables; Turso is rebuilding the engine; Velr has the same shape; Relate went from a new repository to a Graphiti backend within one month.
4. **Several stop quickly.** sqlite-graph, RyuGraph, GraphLite, CortexaDB, and AgentDB made their last commit within three months of creating the repository. HumemDB has no code yet.
5. **The new part is small.** Test 1 above comes from translating Cypher to SQL. A writer thread, durability classes, derived stores, and four language surfaces add work for which I found no demand.

The strongest point on the other side: data that stays in ordinary SQLite tables survives the end of the query layer. When Kuzu was archived, its users were left with a storage format whose project had stopped. A user of a translator would only lose the translator (inferred).

## What this changes

| decision | recommendation |
|---|---|
| The promise ([#8](https://github.com/humemai/humemdb/issues/8)) | Replace "one file for agent memory" with something testable and not yet offered: "Query the SQLite tables you already have with Cypher, in your own transaction." |
| Database or library ([#8](https://github.com/humemai/humemdb/issues/8), [#21](https://github.com/humemai/humemdb/issues/21)) | Library first: the read path of `humemdb-cypher` on the user's connection. Start the database crate when a user needs what it adds. |
| Stop conditions ([#8](https://github.com/humemai/humemdb/issues/8)) | Add a demand condition: three schemas or users from outside the project want the Cypher path before writes or glue are built. |
| Open graph ([#62](https://github.com/humemai/humemdb/issues/62)) | The [graph first use note](graph-first-use.md) proposes generic tables for new labels. Put them behind the same demand condition. |
| First user ([#8](https://github.com/humemai/humemdb/issues/8)) | Keep the single-machine developer, aimed at one who already has relational data. Do not target framework backends first. |
| Keyword search ([#14](https://github.com/humemai/humemdb/issues/14), [#19](https://github.com/humemai/humemdb/issues/19)) | Put FTS5 in the first scope and test it together with vectors and a filter. |
| Bindings ([#19](https://github.com/humemai/humemdb/issues/19)) | Ask the first users which language they call from before adding Node. The large npm downloads of claude-mem, qmd, and Mem0 count installs of those tools, and registry counts include automated installs, so they do not show that their developers want a Node binding (changed 2026-11-30, credibility check); it said to add Node to the plan if agent developers are the first user. |
| Vectors ([#14](https://github.com/humemai/humemdb/issues/14)) | Keep `vec1` first, as the vector note says. Do not build an index for this release. |
| DuckDB ([#22](https://github.com/humemai/humemdb/issues/22)) | Keep it out of the first release, as the notes already say. |
| Consistency tests ([#12](https://github.com/humemai/humemdb/issues/12), [#18](https://github.com/humemai/humemdb/issues/18)) | Add the two LangGraph cases: deletes with foreign keys off, and a failed batch that half commits. |
| Benchmarks ([#20](https://github.com/humemai/humemdb/issues/20)) | For graph over tables, compare with hand-written SQL, LadybugDB over attached SQLite, and GraphQLite. |

## Corrections to earlier notes

- The activity table gave GraphQLite 55 npm downloads a month. The npm package named `graphqlite` belongs to an unrelated GraphQL project, so I removed the figure. See the [credibility check](credibility.md) (changed 2026-11-30, credibility check).

- The product note said an application's relational tables are not the source for LadybugDB. Its SQLite extension reads them and can replicate them. I corrected that row.
- The product note's argument that an ordinary SQLite file separates HumemDB from the closest feature match still holds against ArcadeDB, but not against Velr or GraphQLite, which also store in a SQLite file, or against Turso, whose files are SQLite-compatible.
- The prior-art note said SQLite.ai's `sqlite-vector` is under the Elastic License 2.0. Its [license file](https://github.com/sqliteai/sqlite-vector/blob/main/LICENSE.md), last changed 2026-09-10, is now Apache-2.0. I added that.

## Not found and not checked

- No competitor was run. Every feature cell is a reading of source or of a claim.
- I did not check whether Velr can map existing tables beyond its README and Rust guide, how ArcadeDB or Grafeo share a database between processes, or the keyword search of ArcadeDB, FalkorDBLite, or DuckDB.
- I did not compare durability controls, so the durability part of the promise is untested here.
- A web search for tools that run Cypher over existing SQLite tables returned projects that create their own tables. I found the LadybugDB path by reading its extension repository, so there may be others I missed.
- Hacker News, Reddit, and Discord threads were not searched. User quotes come from GitHub only.
