# Prior art for HumemDB

Research note, 2026-11-15. The goal is to learn from what exists so that we can choose differently on purpose, not to copy it. Each section ends with **Our position**, a hypothesis that an issue in this repository tests. Nothing here is decided.

Confidence: (primary) means we read the project's own documentation. (blog) means a third-party post that needs confirming. (self-report) means a claim by the project about itself. (forum) means a post by a user or maintainer in a project forum.

Update, 2026-11-30: LadybugDB now replicates SQLite into its own store, which the [engine prior work note](engine-prior-work.md) covers. Two points below were also followed up. The position in section 1, DuckDB attached to the SQLite file, does not hold for an embedded library ([analytics note](analytics-path.md)). The `vec1` documentation that section 2 could not read is covered by the [vector note](vector-path.md).

Update, 2026-11-30, later: the [landscape note](landscape.md) covers Mem0, Cognee, Graphiti, LanceDB, and SurrealDB, which section 3 did not. It finds more projects with the same idea, some of them storing the graph in a SQLite file (Velr, GraphQLite), and a graph over your own tables is no longer open ground for reads (LadybugDB's SQLite extension), which weakens the position of section 3.

## 1. Combining SQLite and DuckDB

- **DuckDB's `sqlite` extension** (primary). `ATTACH 'file.db' (TYPE sqlite)` lets DuckDB read **and write** a SQLite file with ordinary SQL. Locking stays SQLite's: many readers, one writer, handled by the SQLite library. The extension is listed as a DuckDB-team extension in the secondary support tier (best effort), and it can read databases written by Turso. The older `sqlite_scan` and `sqlite_attach` functions are deprecated.
- **pg_duckdb** (blogs). Embeds DuckDB in each PostgreSQL backend. Analytical queries run in DuckDB, which reads PostgreSQL heap tables through a bridge, while writes go through PostgreSQL. A setting (`duckdb.force_execution`) steers routing per session or role, and DuckDB execution falls back to PostgreSQL when it cannot handle a query. Sources disagree on whether routing follows query shape or table location, and one says short lookups gain nothing from DuckDB.
- An essay on the unrealised promise of HTAP and the pg_lake and MotherDuck material are worth reading before we promise anything about freshness.

**Our position.** Version 1 of the analytics path can be DuckDB attached to the SQLite file: nothing to replicate, always fresh, one durable source of truth. The costs to measure are scan speed against a native columnar copy, the dependency on a best-effort extension, and snapshot behaviour while SQLite writes. A maintained columnar replica is the fallback if the measurements say so. Routing should be explicit and overridable (a hint plus a fallback), not magic.

## 2. Vector search next to SQLite

- **vec1** (forum, one source is the SQLite forum, which is primary for maintainers' statements). An ANN vector search extension written by Dan Kennedy, the SQLite developer. February 2026: "under development", not ready for real use. July 2026: version 0.7, "not a 1.0 release yet", solid enough to stop calling it preview. Quantization: a RabitQ quantizer needs no training but "doesn't really stack up" against trained product quantization, and a mode with no training at all (slower writes, index always online) is the next focus. A user reports that it entered SQLite's main repository as 0.8 with SQLite 3.54.0 (October 2026), and a blog says it lives under `ext/vec1/` and is built separately, not part of the amalgamation. Another user reports memory-safety bugs and thin testing. We could not read the vec1 documentation page (our fetch failed), so the SQL interface, storage layout, filtering and concurrency behaviour are not known to us yet.
- **sqlite-vec** (blog, release metadata). MIT, still releasing 0.1.x alpha builds in 2026, with DiskANN, IVF and rescoring modules mentioned. A different project, SQLite.ai's `sqlite-vector`, is under the Elastic License 2.0, which we exclude. Update, 2026-11-30: its license file, changed 2026-09-10, is now Apache-2.0 ([landscape note](landscape.md)).
- **tiervec** is ours: a Rust library (the Java implementation was removed on 2026-12-17; its past results are Java-era). ArcadeDB will call the same Rust core through its C interface.

**Our position.** SQLite is gaining native vector search, so the vector path of HumemDB is a real decision: build on vec1 (and add tiering and quantization of our own on top), run tiervec as a separate derived index fed from SQLite rows, or both behind one interface. Which one wins is an experiment on recall, memory and update cost, using the benchmark harness we already have.

## 2b. Rust and SQLite

- **Turso Database** (blogs): a from-scratch Rust rewrite of SQLite that aims for the same file format, SQL dialect and C API. It is described as beta and not yet production-ready, with MVCC concurrent writes still developing. **libSQL**, the older fork, is the production path.

**Our position.** Start on C SQLite through a Rust binding. Keep the storage interface narrow enough that a Rust SQLite could replace it later.

## 3. Embedded databases pitched at agent memory

- **CortexaDB** (self-report). Rust, MIT and Apache-2.0, created February 2026. Log-structured storage (not SQLite), replayed into an in-memory state machine, HNSW vectors, graph edges between memories, hybrid search over vectors, graph and time.
- **AgentDB** (`datacules-agentdb`, self-report). A single SQLite file with SQL, vector search, full-text search, hybrid queries and a memory graph built on recursive CTEs.
- **SochDB** (self-report). Embedded, ACID, HNSW plus BM25 with rank fusion and a graph overlay, under AGPL-3.0.
- Server-based memory layers (Zep, Mem0, Cognee) and LanceDB and SurrealDB were not covered by this search.

**Our position.** The idea of one embedded file for agent memory is not new, and several small projects claim it. What we would add: SQL and Cypher over the user's ordinary tables, an analytical engine, durability classes that match our benchmark, and numbers we measured ourselves. If we cannot show one of those, the project has no reason to exist, which makes the first research issue "what is it for".

## 4. Open questions this note raises

| Question | What the evidence says | Status |
|---|---|---|
| What is HumemDB for, and why not PostgreSQL with extensions? | many small embedded projects, PostgreSQL ecosystem growing | open |
| DuckDB attached to SQLite or a maintained replica? | the `sqlite` extension reads and writes, is best-effort, SQLite locking applies | experiment |
| How is a query routed? | pg_duckdb: setting plus fallback | design |
| vec1, tiervec, or both? | vec1 is young and in flux; tiervec is ours | experiment |
| Which SQLite? | C SQLite now, Turso later maybe | decide narrow interface |
| How do derived indexes recover? | not covered by any source | design |

## 5. What we could not verify

We could not read the vec1 documentation page. We did not verify pg_duckdb's routing rule from its own repository. We did not read the HTAP essay. The competitor facts are self-reports.

## Sources

- SQLite and DuckDB: [DuckDB sqlite extension](https://duckdb.org/docs/current/core_extensions/sqlite), [DuckDB multi-database support](https://duckdb.org/2024/01/26/multi-database-support-in-duckdb.html), [the unrealised promise of HTAP](https://davidsj.substack.com/p/the-unrealised-promise-of-htap), [pg_duckdb overview (blog)](https://datalakehousehub.com/blog/postgres-meets-the-lakehouse).
- Vectors: [vec1 forum thread, version 0.7](https://sqlite.org/forum/info/aee74c239b7c36725ad5b563e0db94812730837792a569fd88b391c5e4824ae6), [vec1 forum thread, announcement](https://sqlite.org/forum/info/ceba048877c35c8e5a27e507d900a8f8727c4e546ad7f4eb74b52cea42a36db7), [vec1 documentation (not read)](https://sqlite.org/vec1/doc/trunk/doc/vec1.md), [vec1 in the SQLite tree (blog)](https://zenn.dev/mattn/articles/6e9996319ac099), [sqlite-vec](https://github.com/asg017/sqlite-vec).
- Rust and SQLite: [Turso Database](https://turso.tech/blog/turso-the-next-evolution-of-sqlite), [Turso and libSQL (overview)](https://blog.openreplay.com/turso-rust-sqlite-evolution/).
- Agent memory databases: [CortexaDB](https://pypi.org/project/cortexadb), [AgentDB](https://docs.rs/crate/datacules-agentdb/latest), [SochDB](https://awesome.ecosyste.ms/projects/github.com%2Fsochdb%2Fsochdb).
