# HumemDB

Status: pre-alpha, restarted from scratch on 2026-11-15. Nothing can be installed yet.

The promise of the first product, `humemdb-cypher`: query the SQLite tables you already have with Cypher, in your own transaction. Vector search will need SQLite's `vec1` extension on your connection, so a SQLite tool without it can read the ordinary tables but not the vector table (inferred, not tested).

The idea to test: an embedded database for agent memory in one process, written in Rust around existing engines. SQLite is the source of truth and runs the transactional work, DuckDB runs analytical queries, a vector index (SQLite's `vec1` or tiervec) serves vector search, `humemdb-cypher` gives Cypher over ordinary tables, and Rust glue handles concurrency, failure safety and routing. SQL and Cypher in, one database file out. The research notes below test this idea. Among other things they recommend `vec1` before tiervec, and no DuckDB in the first release. Two of the newest notes recommend starting narrower, with a Cypher library over the application's own SQLite tables, and on 2026-11-30 that became the current decision: the first product is `humemdb-cypher` on the application's connection and in its transaction, and writes, the database layer, and the generic graph tables wait until three schemas or users from outside the project want the Cypher path. Each decision is open to change: see the [state of the research](docs/README.md).

## One repository, three crates

| Path | What it is |
|---|---|
| `crates/humemdb-cypher` | Cypher to SQL over ordinary tables. It does not depend on `humemdb`, so it can be published on its own. |
| `crates/humemdb` | HumemDB: SQLite, DuckDB, vector search and query routing, with Cypher through `humemdb-cypher`. |
| `crates/humemdb-conformance` | The tests of `humemdb-cypher` against Neo4j: SQLite fixtures with Neo4j's recorded answers, the openCypher TCK scenarios of the first subset, and a runner with four outcomes per case ([its README](crates/humemdb-conformance/README.md)). Never published. |
| `docs` | The [state of the research](docs/README.md), and in `research` the notes for both crates, listed below. [`docs/components.md`](docs/components.md) lists every bundled component (the parser, SQLite and its compile options, and the rest of Cargo.lock) with its version, licence, and pin; `scripts/components.py` writes it and CI fails when it drifts. |

CypherGlot had its own repository until 2026-11-28, when it was merged into this one. Its crate here was renamed to `humemdb-cypher` on 2026-11-30 and is the Cypher path of HumemDB. At the merge both were plans with placeholder crates, and nobody used either. One repository gives one tracker, one CI and one place for the contract between the two. It was a hard cut with no backward compatibility.

The dependency goes one way only: `humemdb` may use `humemdb-cypher`, never the reverse. Both crates are `publish = false` for now, and CI checks that `humemdb-cypher` still packages on its own.

## Research notes

Start with the [state of the research](docs/README.md): what the notes agree on, where they disagree, and the open decisions. Each note gives a recommendation and the evidence for it. A recommendation is not a decision: the linked issue says where it stands.

HumemDB:

| Note | Issues | What it covers |
|---|---|---|
| [Prior art](docs/research/prior-art.md) |  | What exists, and the first hypotheses (2026-11-15) |
| [Prior work for the engine](docs/research/engine-prior-work.md) | [#61](https://github.com/humemai/humemdb/issues/61) | What to reuse and learn from: translators, standards, parsers, paths, change tracking, and Rust bindings, for both crates |
| [Product note](docs/research/product-note.md) | [#8](https://github.com/humemai/humemdb/issues/8) | Promise, users, non-goals, and when to stop |
| [Landscape](docs/research/landscape.md) | [#8](https://github.com/humemai/humemdb/issues/8) | Competing projects, what users report, and the case against building it |
| [Multi-model demand](docs/research/multi-model-demand.md) | [#75](https://github.com/humemai/humemdb/issues/75) | What users want from a multi-model database, how often time series and geospatial are used, and what bundled SQLite gives for each |
| [Credibility check](docs/research/credibility.md) | [#67](https://github.com/humemai/humemdb/issues/67) | How far the sources of the five notes of 2026-11-30 can be trusted: flags for every project and paper, and the conclusions that rest on a weak one |
| [State and consistency](docs/research/state-and-consistency.md) | [#9](https://github.com/humemai/humemdb/issues/9), [#12](https://github.com/humemai/humemdb/issues/12) | Source of truth, failure model, and the consistency contract |
| [Analytics path](docs/research/analytics-path.md) | [#10](https://github.com/humemai/humemdb/issues/10) | DuckDB attached to the SQLite file, or a maintained copy |
| [Routing and dialect](docs/research/routing-and-dialect.md) | [#11](https://github.com/humemai/humemdb/issues/11) | Which engine runs a query, and which SQL users write |
| [DuckDB integration](docs/research/duckdb-integration.md) | [#22](https://github.com/humemai/humemdb/issues/22), [#11](https://github.com/humemai/humemdb/issues/11) | How to connect DuckDB and how to route to it, measured on CI (provisional) |
| [Concurrency and durability](docs/research/concurrency-and-durability.md) | [#13](https://github.com/humemai/humemdb/issues/13), [#17](https://github.com/humemai/humemdb/issues/17) | Writer, readers, checkpoints, and durability classes |
| [Vector path](docs/research/vector-path.md) | [#14](https://github.com/humemai/humemdb/issues/14) | `vec1`, tiervec, or both |
| [Embedding the engines](docs/research/embedding-engines.md) | [#16](https://github.com/humemai/humemdb/issues/16) | Builds, linking, size, minimum Rust version, and licences |
| [Crash testing](docs/research/crash-testing.md) | [#18](https://github.com/humemai/humemdb/issues/18) | Invariants, fault layers, and fault points |
| [API surface](docs/research/api-surface.md) | [#19](https://github.com/humemai/humemdb/issues/19) | Draft for Rust, Python, C, and a command line |
| [Benchmark plan](docs/research/benchmark-plan.md) | [#20](https://github.com/humemai/humemdb/issues/20) | HumemDB as an arm in MMDBBench |

`humemdb-cypher`:

| Note | Issues | What it covers |
|---|---|---|
| [Prior art](docs/research/cypherglot-prior-art.md) |  | What exists for Cypher over tables (2026-11-15) |
| [Mapping](docs/research/cypher-mapping.md) | [#32](https://github.com/humemai/humemdb/issues/32), [#33](https://github.com/humemai/humemdb/issues/33), [#34](https://github.com/humemai/humemdb/issues/34), [#15](https://github.com/humemai/humemdb/issues/15) | How tables become a graph, and where the mapping lives |
| [Graph first use](docs/research/graph-first-use.md) | [#62](https://github.com/humemai/humemdb/issues/62) | A new label with no table, the SQL view of graph data, and what other systems do |
| [Graph storage designs](docs/research/graph-storage-designs.md) | [#32](https://github.com/humemai/humemdb/issues/32), [#33](https://github.com/humemai/humemdb/issues/33), [#35](https://github.com/humemai/humemdb/issues/35), [#15](https://github.com/humemai/humemdb/issues/15) | A mapping, generic tables, or typed tables over one SQLite file, tried with hand-written SQL |
| [First subset](docs/research/cypher-subset.md) | [#39](https://github.com/humemai/humemdb/issues/39) | The first Cypher subset, with the [support matrix](docs/research/cypher-support-matrix.csv) |
| [Agent Cypher corpus](docs/research/experiments/agent-cypher/README.md) | [#39](https://github.com/humemai/humemdb/issues/39) | The Cypher that ten agent memory and RAG frameworks send, with Neo4j's answers, classified against version 0 |
| [Semantics and writes](docs/research/cypher-semantics-and-writes.md) | [#36](https://github.com/humemai/humemdb/issues/36), [#35](https://github.com/humemai/humemdb/issues/35) | Cypher meaning in SQL, and how writes translate |
| [Dialects and paths](docs/research/cypher-dialects-and-paths.md) | [#41](https://github.com/humemai/humemdb/issues/41), [#37](https://github.com/humemai/humemdb/issues/37) | SQLite, DuckDB, and PostgreSQL, and the cost of paths |
| [Paths checked](docs/research/cypher-paths-checked.md) | [#37](https://github.com/humemai/humemdb/issues/37) | Path SQL compared with a breadth-first search, and where each form blows up |
| [Values and safety](docs/research/cypher-values-and-safety.md) | [#42](https://github.com/humemai/humemdb/issues/42), [#44](https://github.com/humemai/humemdb/issues/44) | Result values, explain, and safety rules |
| [Architecture](docs/research/cypher-architecture.md) | [#40](https://github.com/humemai/humemdb/issues/40) | Parser, plan, renderers, and public API |
| [Conformance and testing](docs/research/cypher-conformance-and-testing.md) | [#38](https://github.com/humemai/humemdb/issues/38), [#43](https://github.com/humemai/humemdb/issues/43) | The openCypher TCK and translation tests |

## Open questions

Tracked in the issues and milestones, and gathered with a recommendation each in the [state of the research](docs/README.md). The milestones follow the decisions of 2026-11-30: the Cypher read path on SQLite comes first (M1), then the first `humemdb-cypher` release with keyword and vector search procedures and bindings (M2), and the DuckDB and PostgreSQL renderers (M3). Writes and the generic graph tables (M4) and the database layer (M5) wait until three schemas or users from outside the project want the Cypher path. Time series and geospatial are in no milestone: the [multi-model demand note](docs/research/multi-model-demand.md) ([#75](https://github.com/humemai/humemdb/issues/75)) found them secondary for agent memory, so nothing is built for them unless a user asks, and R\*Tree, already compiled into the bundled SQLite, may be documented later. Still open for `humemdb-cypher` (label `crate:humemdb-cypher`): a binding stage before the planner. For the database: how queries are routed and how derived state recovers after a crash. Attaching the SQLite file in DuckDB inside the same process is ruled out by the [analytics note](docs/research/analytics-path.md).

## Earlier Python versions

HumemDB's is kept on the `legacy/main` branch of this repository (tag `legacy-final`). CypherGlot's is kept on the `legacy/main` branch (tag `legacy-final`) of the archived `humemai/cypherglot` repository, which is private.

License: Apache-2.0.
