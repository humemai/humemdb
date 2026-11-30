# State of the research

As of 2026-11-30. HumemDB and its Cypher crate, `humemdb-cypher`, have no code yet, and nothing here is decided. Each recommendation comes from a note in [`research`](research/) and waits for a yes or no in its issue. [#58](https://github.com/humemai/humemdb/issues/58) lists the places where notes disagree. [#67](https://github.com/humemai/humemdb/issues/67) asks how far the sources behind the newest notes can be trusted, so read their figures with that open.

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
| Generic tables | Both graph notes: yes, on request | Product note: "not a private node and edge store". Mapping note: no special tables | 12 |
| When the open graph comes | Graph first use: after mapped reads and a prototype | Landscape: behind the same demand condition as writes | 13 |
| First user | Landscape: a developer who already has relational data | Graph first use: serve first the fixed shape that agent frameworks keep | 14 |

## Open decisions

| Decision | Recommendation | Evidence | Issues |
|---|---|---|---|
| What is built first | A narrow Cypher library over the user's own SQLite tables, on their connection and in their transaction. | The one gap not found elsewhere, and it needs no database around it ([landscape](research/landscape.md), [engine prior work](research/engine-prior-work.md)). | [#8](https://github.com/humemai/humemdb/issues/8), [#21](https://github.com/humemai/humemdb/issues/21), [#61](https://github.com/humemai/humemdb/issues/61) |
| Keyword search | FTS5 in the first scope, tested with vectors and a filter. | Agent products already search SQLite by keyword, some with vectors too ([landscape](research/landscape.md)). | [#14](https://github.com/humemai/humemdb/issues/14), [#19](https://github.com/humemai/humemdb/issues/19) |
| Names the schema does not have | Graph writes put them into generic tables, only on request. Never a table per label. Declared tables stay as mapped. | Generic tables refused 0 of 7 invented names and hold 12 schema objects at 1,000 relationship types; typed tables refused 6 of 7 and reach 7,542. Price: no types and no unique name per label. The mix with mapped tables is not built ([graph storage](research/graph-storage-designs.md)). | [#62](https://github.com/humemai/humemdb/issues/62), [#32](https://github.com/humemai/humemdb/issues/32), [#35](https://github.com/humemai/humemdb/issues/35) |
| Outside users first | Build writes, the database glue, and the open graph only after three schemas or users from outside the project want the Cypher path. Start the database crate when a user needs what it adds. | No user found asking for the distinctive part ([landscape](research/landscape.md), [engine prior work](research/engine-prior-work.md)). | [#8](https://github.com/humemai/humemdb/issues/8), [#48](https://github.com/humemai/humemdb/issues/48), [#62](https://github.com/humemai/humemdb/issues/62) |
| Writes, when built | SQLite only, one transaction per statement, with a type test on stored values. | Hand-written write SQL matched Neo4j in 16 of 16 cases per database ([semantics](research/cypher-semantics-and-writes.md)). `confidence > 0.5` returned facts [1, 2, 3] where Cypher returns [3] ([graph storage](research/graph-storage-designs.md)). | [#35](https://github.com/humemai/humemdb/issues/35) |
| Path limits | Default cap 6, plus a budget of 10 million recursion rows that raises an error. The cheap reach form only for a lower bound of 0 or 1. | From a leaf of a hub of degree 1,000, `*1..4` builds 1,000,001 trails. From a lower bound of 2, reach differed in 274 of 1,002 answers ([paths](research/cypher-paths-checked.md)). | [#37](https://github.com/humemai/humemdb/issues/37) |
| Translator design | A binding stage before the planner, keep `decypher`, commit Neo4j results as expected files. | Silent wrong results in another translator ([engine prior work](research/engine-prior-work.md)). | [#40](https://github.com/humemai/humemdb/issues/40), [#43](https://github.com/humemai/humemdb/issues/43) |
| SQL/PGQ renderer | Not now. Close the issue unless a user asks. | PostgreSQL reverted SQL/PGQ, and DuckPGQ lets a relationship repeat by default ([engine prior work](research/engine-prior-work.md)). | [#50](https://github.com/humemai/humemdb/issues/50) |
| Vectors and analytics | `vec1` first, no DuckDB in the first release. | Unchanged by the new notes ([vector](research/vector-path.md), [analytics](research/analytics-path.md)). | [#14](https://github.com/humemai/humemdb/issues/14), [#22](https://github.com/humemai/humemdb/issues/22) |
| When to stop | One list: the product note's three criteria plus the cross-model benchmark condition. | The new notes add the demand condition, and stopping the open graph if LadybugDB or GraphQLite beside SQLite can do the same. | [#58](https://github.com/humemai/humemdb/issues/58) |

Smaller choices that the newest notes do not move (mapping format, result values, conformance counting, SQL dialect, consistency contract) are in their issues.

## The other notes

| Note | Question it answers | Issues |
|---|---|---|
| [Prior art](research/prior-art.md) | What exists, and what were the first hypotheses? | |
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
| [Semantics and writes](research/cypher-semantics-and-writes.md) | How does Cypher meaning map to SQL, and how do writes translate? | [#36](https://github.com/humemai/humemdb/issues/36), [#35](https://github.com/humemai/humemdb/issues/35) |
| [Dialects and paths](research/cypher-dialects-and-paths.md) | Where do the three databases differ, and what do paths cost? | [#41](https://github.com/humemai/humemdb/issues/41), [#37](https://github.com/humemai/humemdb/issues/37) |
| [Values and safety](research/cypher-values-and-safety.md) | How do results come back, and how is the SQL kept safe? | [#42](https://github.com/humemai/humemdb/issues/42), [#44](https://github.com/humemai/humemdb/issues/44) |
| [Architecture](research/cypher-architecture.md) | How are the parser, plan, renderers, and API laid out? | [#40](https://github.com/humemai/humemdb/issues/40) |
| [Conformance and testing](research/cypher-conformance-and-testing.md) | How is conformance counted, and how are translations tested? | [#38](https://github.com/humemai/humemdb/issues/38), [#43](https://github.com/humemai/humemdb/issues/43) |
