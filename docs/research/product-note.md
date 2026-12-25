# Product note: what HumemDB is for

Research note, 2026-11-30, for [#8](https://github.com/humemai/humemdb/issues/8). **This is a recommendation. The decision is open.** Nothing described here is built yet.

**Changed late on 2026-11-30 (the owner, about 00:10 KST on 12-01; the current decision, open to change):** HumemDB is a separate, independent database. It ships and always uses its own bundled SQLite (3.54.1 with FTS5 and `vec1` built in). Users open a file through HumemDB, for example `humemdb.connect("memory.db")`, and run SQL and Cypher on its connection, in the same transactions, with no option to hand in an outside SQLite connection. `humemdb-cypher` is a component of HumemDB, not the product. The promise is now: "HumemDB is an embedded database for agent memory. One file, two languages (SQL and Cypher), and two engines: SQLite runs transactions, DuckDB runs analytics, and HumemDB routes each query to the right one. Keyword and vector search are built in." The first release runs everything on SQLite, with keyword and vector search; DuckDB, routing, the DuckDB renderer for Cypher, and tiervec come after. This replaces the promise in the next paragraph. It is close to the recommended promise below, without durability classes in the promise. A HumemDB file stays a normal SQLite file that other programs may read, and opening it in the same process with a second SQLite, such as Python's `sqlite3`, is a documented don't ([measured](analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits)). The stop rule in the next paragraph was removed on 2026-12-01; see [When the project should stop](#when-the-project-should-stop). See the [state of the research](../README.md#decided-on-2026-11-30).

**Decided earlier on 2026-11-30, replaced in part by the paragraph above:** the promise of the first product, `humemdb-cypher`, is "Query the SQLite tables you already have with Cypher, in your own transaction", and where vectors come in, the text says that the vector table needs `vec1`. `humemdb-cypher` stops if, after its first installable release, Cypher over real schemas is not clearly easier than hand-written SQL, or three schemas or users from outside the project never ask for it. The crash and W2 criteria below, and the `e2` condition of the [benchmark plan](benchmark-plan.md), apply only to the database layer. See the [state of the research](../README.md#decided-on-2026-11-30). The stop rule in this paragraph was replaced on 2026-12-01; see [When the project should stop](#when-the-project-should-stop).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- The [landscape note](landscape.md) finds that the promise does not stand as written. It recommends "Query the SQLite tables you already have with Cypher, in your own transaction", a library first, keyword search in the first scope, and outside users before writes or the database layer ([#58](https://github.com/humemai/humemdb/issues/58)).
- Decision 2 and the ArcadeDB row below use the ordinary SQLite file as the difference from the closest feature match. That still holds against ArcadeDB, but not against Velr or GraphQLite, which also store in a SQLite file (Velr by its own claim), or against Turso, whose files are SQLite-compatible.
- LadybugDB's latest release on that day was 0.23.1, not 0.23.0 ([landscape note](landscape.md)).
- [Graph first use](graph-first-use.md) and [graph storage designs](graph-storage-designs.md) recommend generic tables, only on request, for names that a graph user invents. This was decided on 2026-11-30 (the current decision, open to change), so "not a private node and edge store" and the non-goal on special tables now have that exception ([#62](https://github.com/humemai/humemdb/issues/62)).

## Recommended promise

> HumemDB keeps an agent's memory in one ordinary SQLite file that standard SQLite tools can open, answers SQL, Cypher, and vector questions over it from inside your process, and lets you choose what a commit survives, with published measurements of what each choice costs.

"Tools" means other programs. On Linux and macOS, a second SQLite library on the same file **inside the same process** loses commits ([measured](analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits)).

Three parts of that sentence can be tested, and each is a reason the project exists:

1. **Your tables stay yours.** Rows live in tables you declare. The graph is a mapping over them, not a private node and edge store.
2. **One commit covers everything you wrote.** Rows and the record of what changed are written in one SQLite transaction. Vector and analytical structures are derived from it and can be rebuilt.
3. **The cost is stated.** Durability classes and query speed are measured in a public harness, including where HumemDB is slower.

The analytical engine (DuckDB) is **not** in the recommended first promise. It is an accelerator that must earn its place: the [analytics note](analytics-path.md) shows that the simplest way to connect it is unsafe, and that the safe way is a maintained copy with its own cost.

## Who needs it

| | user | what they have today | what they need |
|---|---|---|---|
| first | a developer of an agent that runs on one machine (desktop, edge device, one service process) | SQLite plus a separate vector library plus hand-written graph joins | one place to write a turn, one way to ask for it back, no server to operate |
| second | an author of a memory framework who wants a storage layer | their own glue over two or three stores | a defined consistency contract and a way to rebuild derived state |
| not a target | a team with a shared, multi-writer, multi-host service | PostgreSQL and extensions | HumemDB would be the wrong tool |

## Non-goals

- No replication or multi-host operation. (Changed on 2026-12-25 by the owner: a small optional server for one file is planned for 0.8.0, see the [server design](server-design.md). The library stays embedded.)
- No concurrent writers inside one file. SQLite runs one write transaction at a time.
- No new storage engine, file format, or query language.
- No memory logic: extraction, summarising, deciding what to forget. That belongs to the layer above.
- No claim to be the fastest graph or vector engine. Where a specialised engine is faster, the numbers will say so.
- No requirement for special tables in the user's schema beyond HumemDB's own bookkeeping.

## Why not PostgreSQL with extensions

PostgreSQL with pgvector, Apache AGE, and pg_duckdb covers SQL, vectors, graph queries, and analytics, with many concurrent writers. For a shared service it is the better answer, and HumemDB should say so on its front page. What it does not give:

- **It is a server.** Someone installs, upgrades, and backs it up, and extensions must match the server version. On 2026-11-30 the newest Apache AGE release I found on GitHub targets PostgreSQL 18 and is marked as a release candidate (`PG18/v1.8.0-rc0`), while PostgreSQL 19 is released.
- **AGE keeps the graph in its own tables.** Its documentation describes one schema per graph with label tables, queried through a `cypher()` function with declared result columns. It does not map the user's existing tables ([Cypher prior art](cypherglot-prior-art.md)).
- **pg_duckdb is opt-in per query shape.** Its settings page says `duckdb.force_execution` is off by default and DuckDB runs automatically only for DuckDB-only features.

## Closest projects

Versions and licences were read from GitHub or the package index on 2026-11-30. "Not checked" means I did not verify the point, not that the feature is missing. Descriptions marked (self-report) are the project's own claims.

| project | release | licence | what it is | difference from the promise above |
|---|---|---|---|---|
| SQLite with vec1 or sqlite-vec | SQLite 3.54.1; sqlite-vec 0.1.9 | public domain; Apache-2.0 | the database plus a vector extension | no Cypher, no stated cross-structure contract; this is the baseline to beat |
| DuckDB with extensions | 2.0.1 | MIT | analytical engine, vector and graph extensions | one process writes its file; built for analytics, not many small commits |
| LadybugDB | 0.23.0 | MIT | embedded property graph database with Cypher | its own storage; its SQLite extension can also read an application's SQLite tables and replicate them (corrected 2026-11-30, [landscape note](landscape.md)) |
| ArcadeDB (embedded) | 26.11.1 | Apache-2.0 | multi-model engine with documents, graph, vectors, SQL, and Cypher, in process through bindings | its own storage and a Java or native-image runtime; the closest feature match, so HumemDB must win on "ordinary SQLite file", not on features |
| SurrealDB | 4.0.1 | not a standard OSI identifier on GitHub | multi-model, embedded or server, own query language | own storage and language |
| LanceDB | 0.41.0 | Apache-2.0 | embedded vector and multimodal tables | no relational writes across structures (not checked beyond its description) |
| GraphQLite | 1.0.0 | MIT | Cypher inside SQLite over its own tables (self-report) | does not map the user's tables |
| Turso | 0.8.4 | MIT | SQLite rewrite in Rust, beta (blog) | a possible engine under HumemDB later |
| CortexaDB, AgentDB, SochDB | 1.0.1; 0.7.0; 2.1.0 | MIT or Apache-2.0; Unlicense; AGPL-3.0 in the repository (its Python package says Apache-2.0) | embedded databases pitched at agent memory (self-report) | each claims "one embedded store for agent memory"; that phrase alone is not a difference |
| PostgreSQL with pg_duckdb | PostgreSQL 19.0; pg_duckdb 1.2.2 (the pair not checked) | MIT for pg_duckdb | a server with an analytical engine inside | see above |

A wider survey the same day ([landscape note](landscape.md)) found more projects that overlap this promise, and recommends narrowing it.

## The promise tried on three workloads

These are paper walk-throughs. Only the timing in W2 is measured, on a small synthetic table.

| workload | what happens | what plain SQLite with an extension already does | where HumemDB would add | risk to the promise |
|---|---|---|---|---|
| W1: write a turn, then recall | one transaction inserts a message, facts, entity links, and an embedding; recall asks for the nearest facts of one user, then one hop to entities | stores it all; vector search with filters depends on the extension | Cypher for the hop; the vector index kept in step with the commit | if vec1 inside SQLite does this transactionally, the index glue adds little ([#14](https://github.com/humemai/humemdb/issues/14) decides) |
| W2: consolidation | a periodic pass aggregates a million memories by agent, kind, and session, then writes scores back | correct, but slower on large aggregates | an analytical engine over a copy that is fresh to the last commit | the copy costs write overhead, memory, and disk; below some size SQLite is enough |
| W3: correct and forget | supersede or delete a fact; it must not come back from any index | `DELETE` removes the row; a separate index can still return it | one rule: no query reads a derived structure that has not applied the delete | the rule must hold after crashes and after a restored backup ([state note](state-and-consistency.md)) |

The measured aggregate over one million memory rows (grouped by agent and kind) is in the [analytics note](analytics-path.md). It is the size of gap HumemDB could close for W2.

**Defined on 2026-12-01 (the owner), after the first timed run:** "W2 pays for the copy" is a break-even rule, not a speed ratio ([W2 row of the Decided table](../README.md#decided-on-2026-11-30)). Per query, the router sends a query to DuckDB only when its expected time saved over SQLite is larger than the catch-up wait it pays under writes, and otherwise keeps it on SQLite. The fixed costs stay within a budget: the copy on disk adds at most 50 percent of the SQLite file's size, and the memory and the wheel size with DuckDB are measured before M5 and reported beside it. The first timed run meets the rule for time and disk and leaves memory and wheel size open ([DuckDB note](duckdb-integration.md#w2-against-the-break-even-rule)).

## When the project should stop

**Superseded on 2026-12-01 (the owner):** there is no rule for stopping the project. The [stop-rule row of the Decided table](../README.md#decided-on-2026-11-30) replaces this section: two engineering checks stay, a release gate on the crash tests of [#18](https://github.com/humemai/humemdb/issues/18), and DuckDB is added (M5) only if W2 pays for the copy (defined on 2026-12-01 as a break-even rule, in [the promise tried on three workloads](#the-promise-tried-on-three-workloads)). The text below is kept for the record.

If, after the first usable slice, none of these is true, I would recommend stopping:

- A Cypher query over ordinary tables is clearly easier than the hand-written SQL, on real schemas ([#34](https://github.com/humemai/humemdb/issues/34)).
- Derived vector and analytical state survives the crash tests of [#18](https://github.com/humemai/humemdb/issues/18) with the contract intact.
- W2 is faster than SQLite alone by a margin that pays for the copy, at a size agents actually reach.

## What has to be decided

1. **First user.** Recommended: the single-machine agent developer. Memory framework authors second.
2. **Is "one ordinary SQLite file that standard SQLite tools can open" the core promise?** Recommended: yes, for tools running as other processes. It is the one thing the closest feature match does not offer, and it rules out private storage.
3. **Is analytics part of the first release?** Recommended: no. Ship SQL, then Cypher, then vectors. Add DuckDB when a measured workload needs it.
