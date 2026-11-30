# Prior art for CypherGlot

Research note, 2026-11-15. The goal is to learn from what exists so that we can choose differently on purpose, not to copy it. Each section ends with **Our position**, a hypothesis that an issue in this repository tests. Nothing here is decided.

Update, 2026-11-30: the name CypherGlot has been dropped, and the crate is now `humemdb-cypher`, with the label `crate:humemdb-cypher`. This note keeps the old name.

This note was written before `crates/cypherglot` moved into the HumemDB repository on 2026-11-28. Its issues moved with it and carry the label `crate:cypherglot`.

Update, 2026-11-30: the [engine prior work note](engine-prior-work.md) adds active translators that this note missed, confirms the PostgreSQL revert of section 1 from the commit itself, and corrects section 4: GQL parsers in Rust now exist inside database projects.

Update, 2026-11-30, later: section 2 misses that LadybugDB's SQLite extension declares a relationship table over a SQLite table and runs `MATCH` over it, in its source and tests ([landscape note](landscape.md)), so a graph over your own tables is no longer open ground for reads. The landscape and engine prior work notes still found no tool that writes through Cypher to an application's own SQLite tables. Section 6 left GraphQLite's version open: its latest release is v1.0.0 (2026-11-10).

Confidence: facts marked (primary) come from the vendor or project documentation we could read. Facts marked (blog) come from third-party posts and need confirming before we rely on them. Facts marked (self-report) are claims by the project itself.

## 1. The standards path is read-only everywhere we looked

SQL/PGQ (ISO/IEC 9075-16:2023) lets SQL query a property graph defined over relational tables. GQL (ISO/IEC 39075:2024) is the standalone graph language. openCypher says it will fold GQL features in step by step.

- **Oracle** (primary). SQL property graphs are available in Oracle AI Database 26ai through `GRAPH_TABLE`. The 26.1 documentation lists INSERT, UPDATE and DELETE as not supported for SQL property graphs, and variable-length pattern goals (`ANY`, `ALL`, `ALL SHORTEST`, `ANY CHEAPEST`) as not supported in `GRAPH_TABLE`.
- **Google Spanner Graph** (primary). `CREATE PROPERTY GRAPH` maps existing tables or views. Defaults: the element key is the table's primary key, the label is the table name, and every column is exposed as a property. Edges name `SOURCE KEY (...) REFERENCES node` and `DESTINATION KEY (...) REFERENCES node`. A table can be both a node and an edge through an alias. One node table and one edge table may carry a dynamic label column, and any element may carry a JSON column of dynamic properties. The graph is metadata over the tables, the schema refuses changes that break its dependencies, and `CREATE OR REPLACE PROPERTY GRAPH` updates it. Writes: "To mutate data in a graph, you must mutate data in the corresponding input tables", through ordinary SQL DML. Quantified paths support `{n}` and `{m,n}` but no `*` or `+`; path search supports `ANY`, `ANY SHORTEST`, `ANY CHEAPEST` and a `TRAIL` mode.
- **DuckPGQ** (primary docs, 2023 paper). A DuckDB community extension that adds SQL/PGQ. It offers `ANY SHORTEST` only, `OPTIONAL MATCH` is documented as not yet supported, and the paper builds a compressed sparse row structure on the fly. Persistence of a property graph definition is not documented on the pages we read.
- **PostgreSQL 19** (blog, plus absence in the official docs). Several blogs say SQL/PGQ was committed in March 2026 and reverted in September 2026 before release, because of catalog and `pg_dump` design concerns and a dependency problem (dropping a column could break a working `GRAPH_TABLE` query). The official 19 RC 2 release notes contain no mention of property graphs, and the 19 documentation page for property graphs returns 404. The blogs estimate PostgreSQL 20 as the earliest return. We should confirm after the general release.

**Our position.** The standards give a good vocabulary for mapping tables to a graph, and nobody on this path lets a user write. Writing through Cypher over ordinary tables is open ground, and also the hardest part, because no reference implementation exists to compare against.

## 2. Translating Cypher to SQL over existing tables, and the research behind it

- **Cytosm** (GRADES 2017). Middleware that runs Cypher on relational back ends without migrating data. A schema called gTop describes the graph topology and its mapping to the backend. The authors report query times competitive with graph databases. Read-only.
- **Graphiti** (PLDI 2025, He, Fang, Dillig, Wang). Cypher to SQL over an "induced relational schema" produced by a schema transformer, with equivalence checking of the translated query against the original. 410 benchmark pairs, about 80 percent of supported queries verified automatically, for a subset of Cypher, and unbounded verification only for the aggregation-free part.
- **Other translators.** Microsoft's openCypherTranspiler (T-SQL, unmaintained), CypherSQL (Java to PostgreSQL), gsql2rsql (Python, openCypher to Databricks recursive SQL, MIT, with a four-phase pipeline of parser, planner, resolver and renderer). The survey "The Query Translation Landscape" (arXiv 1910.03118) covers the field.
- **Ontop and R2RML.** Decades of work on virtual graphs over relational data for RDF and SPARQL: global-as-view mappings, "lenses" (virtual views defined outside the data source), and optimizations such as null-join elimination. Read-only.
- We found no tool that covers SQLite, DuckDB and PostgreSQL together over the user's own tables.

**Our position.** Keep the mapping as data (like gTop), keep the phases separate (parse, resolve against the mapping, plan, render per dialect), and plan translation validation from the start: differential testing against a real graph engine, and for a small core possibly equivalence checking in the spirit of Graphiti.

## 3. Cypher inside SQLite and PostgreSQL: GraphQLite and Apache AGE

- **GraphQLite** (self-report from its documentation, MIT, C with Python and Rust bindings). A SQLite extension. It transpiles Cypher to SQL with a Bison grammar and runs that SQL, over **its own tables**: `nodes(id)`, `edges(id, source_id, target_id, type)`, `node_labels`, `property_keys`, and ten typed property tables (`node_props_int/text/real/bool/json` and the same for edges). It reports 3,880 openCypher TCK scenarios at 98.5 percent. Algorithms run on an in-memory compressed-sparse-row cache. Stated limits: property access becomes correlated subqueries that the optimizer cannot always lift, a node with three properties costs about seven inserts, and concurrency is SQLite's own. An `EXPLAIN` prefix returns the matched pattern and the generated SQL. It does not map existing user tables. The docs disagree on the version (0.4.4 and 1.0.0).
- **Apache AGE** (primary docs). A PostgreSQL extension. Each graph gets its own schema, labels are backed by real tables, results are an `agtype` (JSON-like) value, and Cypher runs through a `cypher(graph, query, params)` function whose result columns must be declared. Clients load the extension and set `search_path` per connection.

**Our position.** Both put the graph in tables they own. We want the opposite: the user's tables stay the source of truth, with no mandatory special tables. GraphQLite shows that a Cypher to SQL transpiler can pass most of the TCK when it owns the schema, which raises a question for us (section 4). Showing the generated SQL on request is a good idea worth taking.

## 4. Conformance, languages and parsers

- The openCypher TCK is a set of Gherkin scenarios. ArcadeDB reports 3,813 of 3,897 (97.8 percent) on TCK v9 (self-report). Neo4j publishes a GQL conformance matrix for Cypher 25.
- Rust parsers for openCypher exist but are young: `open-cypher` (pest, 2022), `decypher` (alpha, hand-written, typed AST), `kyu-parser`, `uni-cypher`, `cypher-rs` (partial). We found no GQL parser crate.

**Our position.** The TCK builds its graph with `CREATE` and arbitrary labels and properties, which a fixed user schema cannot hold. How to measure conformance when the schema is fixed (generate tables per scenario, use the dynamic label and properties columns, or run only the read scenarios over a prepared schema) is a real research question, and it decides what "supported" can mean. Parser choice (reuse a crate or write our own) is open.

## 5. Open questions this note raises

| Question | What the evidence says | Status |
|---|---|---|
| How do tables become a graph? | Spanner: defaults by convention (primary key, table name, all columns) plus explicit clauses, dynamic label and JSON properties, aliasing | open |
| Declare, infer, or both, and in which language? | SQL/PGQ `CREATE PROPERTY GRAPH` is a candidate, not a default | open, decide later |
| How do Cypher writes become SQL? | No reference exists; the standards route writes through table DML | open |
| How do we measure conformance on a fixed schema? | TCK assumes it can create any graph | open |
| Which variable-length semantics? | Others restrict (no `*`, `ANY SHORTEST` only); Cypher's `*` is broader | open |
| Parser: reuse or write? | young Rust crates, no GQL | open |

## 6. What we could not verify

The PostgreSQL 19 revert rests on blogs and on the absence of property graphs in the 19 RC 2 documentation. GraphQLite's recent activity and current version are unclear. We did not read Oracle's creation limitations, Spanner's `GQL` DML claims beyond the quoted lines, or any Apache AGE limitations page. Whether Spanner supports GQL data-modification statements is not stated (silent, not denied).

## Sources

- SQL/PGQ and vendors: [Oracle 26.1 query limitations](https://docs.oracle.com/en/database/oracle/property-graph/26.1/spgdg/supported-feature-and-limitations-when-querying-sql-property-graph.html), [Oracle 26.1 PGQL features for SQL property graphs](https://docs.oracle.com/en/database/oracle/property-graph/26.1/spgdg/supported-pgql-features-and-limitations-sql-property-graphs.html), [Spanner Graph and ISO standards](https://docs.cloud.google.com/spanner/docs/graph/iso-standards), [Spanner Graph schema overview](https://docs.cloud.google.com/spanner/docs/graph/schema-overview), [Spanner Graph insert, update, delete](https://docs.cloud.google.com/spanner/docs/graph/insert-update-delete-data), [DuckPGQ paper (VLDB 2023)](https://www.vldb.org/pvldb/vol16/p4034-wolde.pdf), [DuckPGQ community extension](https://duckdb.org/community_extensions/extensions/duckpgq), [PostgreSQL 19 revert (dsplce)](https://dsplce.co/lab/postgres-19-graph-queries-reverted), [PostgreSQL 19 revert (wise-hustlers)](https://wise-hustlers.com/blog/postgresql-19-sql-pgq-graph-queries-reverted), [PostgreSQL 19 release notes (RC 2)](https://www.postgresql.org/docs/19/release-19.html).
- Translators: [Cytosm paper](https://event.cwi.nl/grades/2017/04-Steer.pdf), [Cytosm](https://github.com/cytosm/cytosm), [Graphiti (arXiv)](https://arxiv.org/abs/2504.03182), [Query Translation Landscape](https://arxiv.org/abs/1910.03118), [gsql2rsql](https://pypi.org/project/gsql2rsql/), [Ontop](https://ontop-vkg.org/guide/).
- Cypher in SQLite and PostgreSQL: [GraphQLite README](https://raw.githubusercontent.com/colliery-io/graphqlite/main/README.md), [GraphQLite storage model](https://colliery-io.github.io/graphqlite/explanation/storage-model/), [Apache AGE overview](https://learn.microsoft.com/en-gb/azure/horizondb/graph/age-overview).
- Conformance and parsers: [openCypher](https://opencypher.org/), [ArcadeDB Cypher compatibility](https://docs.arcadedb.com/arcadedb/reference/cypher/cypher-compatibility), [Neo4j GQL conformance](https://neo4j.com/docs/cypher-manual/25/appendix/gql-conformance/), [decypher](https://docs.rs/crate/decypher/latest), [open-cypher](https://docs.rs/crate/open-cypher/latest), [cypher-rs](https://github.com/erphq/cypher-rs).
