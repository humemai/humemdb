# State of the research

As of 2026-11-30. HumemDB and its Cypher crate, `humemdb-cypher`, have no code yet. A recommendation comes from a note in [`research`](research/) and waits for a yes or no in its issue, unless it is listed under Decided below. [#58](https://github.com/humemai/humemdb/issues/58) lists the places where notes disagree. [#67](https://github.com/humemai/humemdb/issues/67) asks how far the sources behind the newest notes can be trusted, so read their figures with that open.

## Decided on 2026-11-30

These are the current decisions. Nothing is built, so new evidence (the A/B test, the credibility audit in [#67](https://github.com/humemai/humemdb/issues/67), the multi-model research, a prototype) can reverse any of them. A reversal is written down here with its reason and the date. Each row says what the decision rests on.

| Decision | Rests on | Issues |
|---|---|---|
| Version 0 stays as listed in the [first subset](research/cypher-subset.md). Unbounded paths, `shortestPath`, and the `Message` label alias come next. | Version 0 expresses 7 of 21 LDBC SNB interactive reads, and 17 of 21 with those three. | [#39](https://github.com/humemai/humemdb/issues/39) |
| The grammar is standard openCypher, with no extensions of its own. Search is exposed as `CALL` procedures that use Neo4j's names for the same operations. | The subset follows openCypher as the TCK tests it, and Neo4j is the reference for results. The matrix lists search procedures as later, with the search scope, and keeps refusing other `CALL` procedures. | [#39](https://github.com/humemai/humemdb/issues/39) |
| Parser: `decypher`, pinned, with `rust-version` raised to 1.94 and `open-cypher` as fallback. `compile` returns a program of steps. **Provisional** until the credibility audit ([#67](https://github.com/humemai/humemdb/issues/67)) and the A/B test are in. | `decypher` accepted 3294 of 3295 valid TCK queries and 29 of 29 SNB queries with 13 crates, and panicked on an `OR` chain of 5,000 terms, so an input limit comes first. One author wrote 174 of 217 commits ([architecture](research/cypher-architecture.md), [engine prior work](research/engine-prior-work.md)). | [#40](https://github.com/humemai/humemdb/issues/40) |
| The mapping: inference proposes and a format of `humemdb-cypher` overrides it, with no SQL/PGQ front end yet. Junction tables become relationships, with the guessed direction reported. The mapping is stored in one table inside the SQLite file. | PostgreSQL 19.0, SQLite 3.54.1, and DuckDB 2.0.1 all reject `CREATE PROPERTY GRAPH`, and PostgreSQL removed the feature. DuckDB's TPC-H generator creates 8 tables with no keys, and name guessing found 19 of 28 relationships on LDBC without its foreign key file ([mapping](research/cypher-mapping.md)). | [#32](https://github.com/humemai/humemdb/issues/32), [#33](https://github.com/humemai/humemdb/issues/33), [#15](https://github.com/humemai/humemdb/issues/15) |
| Writes in version 0: SQLite only, `MERGE` only for one node covered by a unique constraint, and an error on division by zero and on overflow. | Hand-written write SQL matched Neo4j in 16 of 16 cases per database. DuckDB failed to delete relationship rows and then the node in one transaction when foreign keys exist. SQLite returns null for `1/0` and turns an overflowing `+` into a float ([semantics](research/cypher-semantics-and-writes.md)). | [#35](https://github.com/humemai/humemdb/issues/35) |
| Bounded paths are capped at 6 by default. Unbounded paths come later, with an error at the cap. | At 100,000 persons and 6 hops, trails take 383 ms on SQLite, 51 on DuckDB, and 668 on PostgreSQL ([dialects](research/cypher-dialects-and-paths.md)). | [#37](https://github.com/humemai/humemdb/issues/37) |
| Result values carry an opaque `id()`. `explain` is an API call, not a query prefix. Read-only mode comes per connection first. | Types come from the compiled plan and never from the database. Three Python drivers ran a hidden second statement ([values](research/cypher-values-and-safety.md)). | [#42](https://github.com/humemai/humemdb/issues/42), [#44](https://github.com/humemai/humemdb/issues/44) |
| Conformance has four outcomes per TCK group and no single percentage. Neo4j runs nightly in CI as the reference. | The temporal and quantifier groups alone hold 1608 of 3878 scenarios. A translator reported 402 of 402 TCK read scenarios passing, and its own Neo4j comparison scored 94 queries wrong or failing ([conformance](research/cypher-conformance-and-testing.md), [engine prior work](research/engine-prior-work.md)). | [#38](https://github.com/humemai/humemdb/issues/38), [#43](https://github.com/humemai/humemdb/issues/43) |
| A refusal names the fix: the table, mapping entry, or option that would make the statement work. | An unsupported feature already carries a matrix id, and the open graph note asks for the nearest name and the fix ([subset](research/cypher-subset.md), [graph first use](research/graph-first-use.md)). | [#39](https://github.com/humemai/humemdb/issues/39), [#62](https://github.com/humemai/humemdb/issues/62) |
| A graph write may create a label, type, or property that the schema does not have, in generic tables that HumemDB owns. They exist only when asked for, never silently and never as a table per label, and declared tables stay as they are. In an open graph, `MATCH` on a name never written returns nothing, with a notice. An edge must be able to join a mapped row and an open node, and the open graph is dropped if it cannot. It is built after mapped reads work. | 10 of the 14 writes in the agent workload needed schema that did not exist. Generic tables refused 0 of 7 invented names and hold 12 schema objects at 1,000 relationship types, against 6 of 7 refused and 7,542 objects for typed tables made by the graph. The mixed edge is not built or measured ([graph storage](research/graph-storage-designs.md), [graph first use](research/graph-first-use.md)). | [#62](https://github.com/humemai/humemdb/issues/62), [#32](https://github.com/humemai/humemdb/issues/32), [#35](https://github.com/humemai/humemdb/issues/35) |

Still open, each with its recommendation, are the product questions in [Open decisions](#open-decisions): the library as the whole first product, outside users before the database layer, writes, or the open graph, and keyword search with a Node binding.

## The five newest notes

| Note | Question | Short answer |
|---|---|---|
| [Landscape](research/landscape.md) ([#8](https://github.com/humemai/humemdb/issues/8)) | Does the HumemDB promise stand? | Not as written: others offer it in whole or in part, and LadybugDB's SQLite extension has `MATCH` over SQLite tables in its source and tests. One narrow gap is left, Cypher over the application's own tables on its own connection and in its transaction, and no user asking for it was found. |
| [Prior work for the engine](research/engine-prior-work.md) ([#61](https://github.com/humemai/humemdb/issues/61)) | What exists, and what is hard? | No project found reads and writes an application's own SQLite tables through a declared mapping. Meaning is the hard part: ClickGraph reports 402 of 402 TCK read scenarios passing, yet its own Neo4j comparison scored 94 queries wrong or failing. |
| [Graph first use](research/graph-first-use.md) ([#62](https://github.com/humemai/humemdb/issues/62)) | What happens when a graph user writes a label that has no table? | No new table per label. Mapped tables stay, and a database that asks for them gets generic tables for the rest. |
| [Graph storage designs](research/graph-storage-designs.md) ([#32](https://github.com/humemai/humemdb/issues/32)) | What do a mapping, generic tables, and typed tables do on one SQLite file? | A mapping keeps your tables but needs a person for 13 of 20 agent steps. Generic tables need none but have no types. Typed tables made by the graph refuse 6 of 7 invented names. |
| [Paths checked](research/cypher-paths-checked.md) ([#37](https://github.com/humemai/humemdb/issues/37)) | Is the path SQL right, and where does it blow up? | Used within their conditions, the forms matched a breadth-first search (80,500 comparisons, 0 differences). A depth cap does not bound the work. |

## What the notes agree on

- SQLite stays the source of truth. The user's own tables become a graph through a declared mapping.
- Start narrow, on SQLite. DuckDB is not in the first release, and neither SQL/PGQ nor a second engine is a shortcut.
- A name that a user or a model invents should not become a new table by itself.
- Demand is not shown. Narrow searches found no user asking for Cypher over their own SQLite tables, which is weak evidence either way.
- Translations have to be checked against Neo4j, and paths need a row budget as well as a depth cap.

## Where they disagree

| Topic | One side | Other side | [#58](https://github.com/humemai/humemdb/issues/58) row |
|---|---|---|---|
| Library or database | Landscape: a library over plain SQLite first | Product note and milestones: a database, with its core before Cypher | 9 |
| Whose connection | Landscape and engine prior work: the application's connection and transaction | API, mapping, and architecture notes: HumemDB owns the connection or runs the program | 10 |
| Writes | Landscape: only after outside users want the Cypher path | Engine prior work: writes are part of the gap. The proposed version 0 includes them | 11 |
| Generic tables (decided 2026-11-30: yes) | Both graph notes: yes, on request | Product note: "not a private node and edge store". Mapping note: no special tables. The decision is the exception | 12 |
| When the open graph comes | Graph first use: after mapped reads and a prototype | Landscape: behind the same demand condition as writes | 13 |
| First user | Landscape: a developer who already has relational data | Graph first use: serve first the fixed shape that agent frameworks keep | 14 |

## Open decisions

| Decision | Recommendation | Evidence | Issues |
|---|---|---|---|
| What is built first | A narrow Cypher library over the user's own SQLite tables, on their connection and in their transaction. | The one gap not found elsewhere, and it needs no database around it ([landscape](research/landscape.md), [engine prior work](research/engine-prior-work.md)). | [#8](https://github.com/humemai/humemdb/issues/8), [#21](https://github.com/humemai/humemdb/issues/21), [#61](https://github.com/humemai/humemdb/issues/61) |
| Text in Chinese, Japanese, and Korean | Ask the owner whether these languages are in the first release. If yes, ship FTS5 `trigram` with a `LIKE` fallback and test a tokenizer on real text. If no, document the limit. | Three unrelated projects report in 2026 that FTS5 fails for such text, and each tokenizer that fixes it carries flags ([multi-model demand](research/multi-model-demand.md)). | [#75](https://github.com/humemai/humemdb/issues/75), [#14](https://github.com/humemai/humemdb/issues/14), [#19](https://github.com/humemai/humemdb/issues/19) |
| Keyword search | FTS5 in the first scope, tested with vectors and a filter, and a Node binding if agent developers stay the first user. | Agent products already search SQLite by keyword, some with vectors too, and claude-mem, qmd, and Mem0 have large npm downloads ([landscape](research/landscape.md)). | [#14](https://github.com/humemai/humemdb/issues/14), [#19](https://github.com/humemai/humemdb/issues/19) |
| Outside users first | Build writes, the database glue, and the open graph only after three schemas or users from outside the project want the Cypher path. Start the database crate when a user needs what it adds. | No user found asking for the distinctive part ([landscape](research/landscape.md), [engine prior work](research/engine-prior-work.md)). | [#8](https://github.com/humemai/humemdb/issues/8), [#48](https://github.com/humemai/humemdb/issues/48), [#62](https://github.com/humemai/humemdb/issues/62) |
| Types in compiled comparisons | A type test on stored values (`typeof` or `json_type`). | `confidence > 0.5` returned facts [1, 2, 3] where Cypher returns [3] ([graph storage](research/graph-storage-designs.md)). | [#35](https://github.com/humemai/humemdb/issues/35) |
| Path limits | On top of the decided cap of 6, a budget of 10 million recursion rows that raises an error. The cheap reach form only for a lower bound of 0 or 1. | From a leaf of a hub of degree 1,000, `*1..4` builds 1,000,001 trails. From a lower bound of 2, reach differed in 274 of 1,002 answers ([paths](research/cypher-paths-checked.md)). | [#37](https://github.com/humemai/humemdb/issues/37) |
| Translator design | A binding stage before the planner, and Neo4j results committed as expected files. | Silent wrong results in another translator ([engine prior work](research/engine-prior-work.md)). | [#40](https://github.com/humemai/humemdb/issues/40), [#43](https://github.com/humemai/humemdb/issues/43) |
| SQL/PGQ renderer | Not now. Close the issue unless a user asks. | PostgreSQL reverted SQL/PGQ, and DuckPGQ lets a relationship repeat by default ([engine prior work](research/engine-prior-work.md)). | [#50](https://github.com/humemai/humemdb/issues/50) |
| Vectors and analytics | `vec1` first, no DuckDB in the first release. | Unchanged by the new notes ([vector](research/vector-path.md), [analytics](research/analytics-path.md)). | [#14](https://github.com/humemai/humemdb/issues/14), [#22](https://github.com/humemai/humemdb/issues/22) |
| When to stop | One list: the product note's three criteria plus the cross-model benchmark condition. | The new notes add the demand condition, and stopping the open graph if LadybugDB or GraphQLite beside SQLite can do the same. | [#58](https://github.com/humemai/humemdb/issues/58) |

Smaller choices that the newest notes do not move (mapping format, result values, conformance counting, SQL dialect, consistency contract) are in their issues.

## The other notes

| Note | Question it answers | Issues |
|---|---|---|
| [Prior art](research/prior-art.md) | What exists, and what were the first hypotheses? | |
| [Multi-model demand](research/multi-model-demand.md) | What do users want from a multi-model database, how often are time series and geospatial used, and what does bundled SQLite give for each? | [#75](https://github.com/humemai/humemdb/issues/75) |
| [Product note](research/product-note.md) | What is HumemDB for, who needs it, and what is it not? | [#8](https://github.com/humemai/humemdb/issues/8) |
| [State and consistency](research/state-and-consistency.md) | What is the source of truth, what can fail, and what does a query see? | [#9](https://github.com/humemai/humemdb/issues/9), [#12](https://github.com/humemai/humemdb/issues/12) |
| [Analytics path](research/analytics-path.md) | Should DuckDB attach to the SQLite file or keep a copy? | [#10](https://github.com/humemai/humemdb/issues/10) |
| [Routing and dialect](research/routing-and-dialect.md) | Which engine runs a query, and which SQL do users write? | [#11](https://github.com/humemai/humemdb/issues/11) |
| [Concurrency and durability](research/concurrency-and-durability.md) | How do writers and readers share the file, and what does a commit survive? | [#13](https://github.com/humemai/humemdb/issues/13), [#17](https://github.com/humemai/humemdb/issues/17) |
| [Vector path](research/vector-path.md) | `vec1`, tiervec, or both? | [#14](https://github.com/humemai/humemdb/issues/14) |
| [Embedding the engines](research/embedding-engines.md) | How are the engines built into the library, at what size and licence? | [#16](https://github.com/humemai/humemdb/issues/16) |
| [Crash testing](research/crash-testing.md) | How is behaviour after a crash tested? | [#18](https://github.com/humemai/humemdb/issues/18) |
| [API surface](research/api-surface.md) | What does the public interface look like? | [#19](https://github.com/humemai/humemdb/issues/19) |
| [Benchmark plan](research/benchmark-plan.md) | How is HumemDB measured against other systems? | [#20](https://github.com/humemai/humemdb/issues/20) |
| [Cypher prior art](research/cypherglot-prior-art.md) | What exists for Cypher over tables? | |
| [Mapping](research/cypher-mapping.md) | How do tables become a graph, and where does the mapping live? | [#32](https://github.com/humemai/humemdb/issues/32), [#33](https://github.com/humemai/humemdb/issues/33), [#34](https://github.com/humemai/humemdb/issues/34), [#15](https://github.com/humemai/humemdb/issues/15) |
| [First subset](research/cypher-subset.md) | Which Cypher comes first? | [#39](https://github.com/humemai/humemdb/issues/39) |
| [Agent Cypher corpus](research/experiments/agent-cypher/README.md) | What Cypher do agent frameworks send, and how much of it does version 0 run? | [#39](https://github.com/humemai/humemdb/issues/39) |
| [Semantics and writes](research/cypher-semantics-and-writes.md) | How does Cypher meaning map to SQL, and how do writes translate? | [#36](https://github.com/humemai/humemdb/issues/36), [#35](https://github.com/humemai/humemdb/issues/35) |
| [Dialects and paths](research/cypher-dialects-and-paths.md) | Where do the three databases differ, and what do paths cost? | [#41](https://github.com/humemai/humemdb/issues/41), [#37](https://github.com/humemai/humemdb/issues/37) |
| [Values and safety](research/cypher-values-and-safety.md) | How do results come back, and how is the SQL kept safe? | [#42](https://github.com/humemai/humemdb/issues/42), [#44](https://github.com/humemai/humemdb/issues/44) |
| [Architecture](research/cypher-architecture.md) | How are the parser, plan, renderers, and API laid out? | [#40](https://github.com/humemai/humemdb/issues/40) |
| [Conformance and testing](research/cypher-conformance-and-testing.md) | How is conformance counted, and how are translations tested? | [#38](https://github.com/humemai/humemdb/issues/38), [#43](https://github.com/humemai/humemdb/issues/43) |
