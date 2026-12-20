# Related work

HumemDB is an embedded multi-model database: tables, documents, a graph, vectors, text search, time series, and key-values in one SQLite file, with SQL and Cypher. This page lists the papers, products, and projects closest to each part, and what each one means for us.

How to keep it:

- Each part of HumemDB has a section. A new feature adds its lines, or a new section, in the same pull request.
- One line per work, with its link. Only the closest works go here. A long comparison goes into a [research note](README.md), linked from the section.
- When a section grows past about 25 works, move it to its own page and leave the three closest works and a link here.
- "(abstract)" means that only the abstract or the project's own page was read, so check the source before you rely on a detail.

Links last checked on 2026-12-20.

| Part | Closest work | More in our notes |
|---|---|---|
| [Multi-model, embedded](#multi-model-databases-in-one-process) | LadybugDB, Velr, embedded ArcadeDB | [landscape](research/landscape.md) |
| [Agent memory](#databases-for-agent-memory) | TriviumDB, FluctlightDB, Zep | [landscape](research/landscape.md) |
| [Graph and Cypher](#graph-and-cypher-over-sql-tables) | GraphQLite, Apache AGE, DuckPGQ | [engine prior work](research/engine-prior-work.md) |
| [Vectors](#vector-search) | `vec1`, `sqlite-vec`, DiskANN | [vector path](research/vector-path.md) |
| [Text search](#text-search) | FTS5 | [keyword quality](research/fts-quality.md) |
| [Documents, key-values, time series](#documents-key-values-and-time-series) | PostgreSQL JSONB, TimescaleDB | [storage prior art](research/storage-prior-art.md) |
| [Analytics](#analytics-sqlite-for-writes-duckdb-for-large-reads) | Mandal 2025, Alibaba RDS for MySQL, AQD | [DuckDB integration](research/duckdb-integration.md) |
| [Testing](#testing-a-database) | SQLancer, LazyFS | [crash testing](research/crash-testing.md) |

## Multi-model databases in one process

- [LadybugDB](https://github.com/LadybugDB/ladybug) is an embedded graph database with Cypher, vectors, and text search. Its SQLite extension can run `MATCH` over SQLite tables, but not inside the application's own transaction.
- [Velr](https://github.com/velr-ai/velr) has the same shape as HumemDB: Rust, a SQLite file, Cypher, vectors, and keywords. Its engine is a closed binary.
- [ArcadeDB](https://github.com/ArcadeData/arcadedb) has tables, documents, a graph, vectors, and more in one Java engine, embedded or as a server. [ArcadeDB in Python](https://arxiv.org/abs/2611.07971) (2026) runs it inside the Python process. That paper's author also maintains HumemDB.
- [SurrealDB](https://github.com/surrealdb/surrealdb) is a multi-model database in Rust with its own query language, embedded or as a server.
- [Turso](https://github.com/tursodatabase/turso) rewrites SQLite in Rust and keeps its file format. We found no graph queries in it.

## Databases for agent memory

- [TriviumDB](https://arxiv.org/abs/2612.11517) (2026) is an embedded Rust engine with vectors, a graph, text, and documents in one store, and its own query language (abstract).
- [FluctlightDB](https://arxiv.org/abs/2608.12365) (2026) is an embedded engine with its own memory model, `experience()` and `activate()`, instead of SQL (abstract).
- [Is Agent Memory a Database?](https://arxiv.org/abs/2605.26252) (2026) argues that agent memory is a new kind of workload, with forgetting and revision as operations (abstract).
- [Zep](https://arxiv.org/abs/2501.13956) (2025) stores memory as a graph in which each fact has the times when it was true and when it was recorded. Its open-source part is [Graphiti](https://github.com/getzep/graphiti).

## Graph and Cypher over SQL tables

HumemDB compiles a subset of Cypher to SQL, over tables that the user declared or that it makes.

- [GraphQLite](https://github.com/colliery-io/graphqlite) is a SQLite extension that compiles Cypher to SQL. It works on its own node and edge tables, not on yours.
- [Apache AGE](https://github.com/apache/age) adds Cypher to PostgreSQL, with one table per label.
- [DuckPGQ](https://github.com/cwida/duckpgq-extension) adds SQL/PGQ, the SQL standard's graph queries, to DuckDB over existing tables. For long paths it builds a compact list of neighbors for each query.
- [Cytosm](https://github.com/cytosm/cytosm) (2017, stopped) ran Cypher over existing tables through a mapping file. It only read.
- [Pacaci et al.](https://event.cwi.nl/grades/2017/12-Apaci.pdf) (2017) found that a relational database can answer short graph queries faster than graph databases.
- [GRainDB](https://arxiv.org/abs/2108.10540) (VLDB 2022) makes graph queries in DuckDB faster by storing joins in advance.

## Vector search

- [`vec1`](https://sqlite.org/vec1.html) is the vector index by SQLite's own developers, and the one HumemDB uses today. It is in the same file and the same transaction as the rows.
- [`sqlite-vec`](https://github.com/asg017/sqlite-vec) is an older and widely used SQLite extension.
- [DiskANN](https://github.com/microsoft/DiskANN) keeps a graph index on disk and little in memory. [FreshDiskANN](https://arxiv.org/abs/2105.09613) (2021) adds inserts and deletes while searches run, which agent memory needs (abstract).
- [HNSW](https://arxiv.org/abs/1603.09320) (2016) is the in-memory graph index that many vector databases use (abstract).
- [tiervec](https://github.com/humemai/tiervec) is ours. It is being tested against `vec1` and DiskANN under constant updates.

## Text search

- [FTS5](https://sqlite.org/fts5.html) is SQLite's text search with BM25 ranking, and the one HumemDB uses.
- [BEIR](https://arxiv.org/abs/2104.08663) (2021) is the set of search tests that we measure its quality on.

## Documents, key-values, and time series

- [PostgreSQL JSONB](https://www.postgresql.org/docs/current/datatype-json.html) can index a whole document at once. [SQLite's JSON](https://sqlite.org/json1.html) has an index per field, which is what HumemDB uses.
- [TimescaleDB](https://github.com/timescale/timescaledb) splits a time series into chunks by time range, inside PostgreSQL.
- [QuestDB](https://questdb.com/docs/concept/storage-model/) stores time series in columns. HumemDB keeps the points in one SQLite table, ordered by series and time.

## Analytics: SQLite for writes, DuckDB for large reads

HumemDB keeps the data in SQLite, can keep a copy in DuckDB, and picks the engine for each read ([how it works](research/analytics-copy.md)). The DuckDB part is built but not in the released packages yet. The research name for one system that does both kinds of work is HTAP, hybrid transactional and analytical processing.

- Closest in parts: [Mandal, 2025](https://www.chiradip.com/pdfs/sqlite-duck-htap.pdf) also joins SQLite and DuckDB, with changes read from SQLite's write-ahead log and analytics pushed to special storage hardware. Its router looks at the query type and at how old the copy is. Five pages, mostly pseudo-code, and we found no published code.
- Closest in routing: [Alibaba's RDS for MySQL](https://help.aliyun.com/en/rds/apsaradb-rds-for-mysql/htap-based-automatic-query-routing) sends each query to MySQL or to a DuckDB read-only instance by its estimated cost (abstract). It is a cloud service with a proxy between servers, not a library in one process.
- [MariaDB's DuckDB engine](https://mariadb.org/duckdb-storage-engine-for-mariadb-when-the-sea-lion-learns-to-quack/) runs DuckDB inside the MariaDB server, but the user picks the engine for each table with `ENGINE=DuckDB` (abstract).
- [pg_duckdb](https://github.com/duckdb/pg_duckdb) runs DuckDB inside PostgreSQL on PostgreSQL's own tables. A setting, or a feature that only DuckDB has, sends a query there.
- [pg_mooncake](https://github.com/Mooncake-Labs/pg_mooncake) keeps a column copy of a PostgreSQL table, and the user queries the copy by name.
- [DuckDB's `sqlite` extension](https://github.com/duckdb/duckdb-sqlite) lets DuckDB read and write a SQLite file directly. There is no copy and no choice of engine, and opening the file this way inside our own process is [not safe](research/analytics-path.md).
- [The DuckDB integration note](research/duckdb-integration.md#2-how-others-route-and-keep-the-copy-fresh) compares ten such systems in one table: copy or scan, freshness, routing, and license.

### How to choose the engine for a query

- [AQD](https://www.vldb.org/pvldb/vol19/p1586-wu.pdf) (VLDB 2026, [code](https://github.com/earthwuyang/aqd)) names this the query dispatch problem. It learns the choice between the row and the column engine of PolarDB while queries run. We found nothing in it about the cost of bringing the copy up to date, which is the center of our rule.
- [BRAD](https://www.vldb.org/pvldb/vol16/p3293-yu.pdf) (VLDB 2023) and its [blueprint planning](https://arxiv.org/abs/2407.15363) (VLDB 2024) choose among whole cloud databases, and also plan which ones to run (abstract).
- [Metis](https://doi.org/10.1145/3626750) (2023) and [Shi et al.](https://www.mdpi.com/2076-3417/16/11/5296) (2026) split one query over both formats instead of sending all of it to one engine (abstract). HumemDB does not split a query.
- [ByteHTAP and veDB-HTAP](https://www.vldb.org/pvldb/vol18/p4896-chen.pdf) (VLDB 2025): the older system routes by fixed rules, and the paper says customers need the same query meaning on both engines (first pages read). We need the same, so a read goes to DuckDB only when it gives [SQLite's answer](research/routing-and-dialect.md).

### How fresh the copy is

- [TiDB](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf) (VLDB 2020) keeps a column copy through its replication log. A read waits until the copy has caught up, so it sees the latest writes. HumemDB gives the same promise inside one process.
- [PolarDB-IMCI](https://arxiv.org/abs/2305.08468) (2023) adds a column index to a cloud database, with fresh data and little effect on writes as goals (abstract).
- [Raza et al.](https://arxiv.org/abs/2004.05437) (2020) treat freshness as a scheduling question, answered while the system runs (abstract).
- [duckDBSP](https://github.com/getravi/duckDBSP) is an experiment that keeps query results up to date in DuckDB from changes only, instead of computing them again (abstract).
- [HTAP Databases: A Survey](https://arxiv.org/abs/2404.15670) (2024) is the best place to start reading (abstract).

### When is the copy worth its cost?

Our rule: when one read saves more than the update of the copy costs, the copy is updated and the read runs on DuckDB. Otherwise the read runs on SQLite and its missed saving is added up, and when the sum passes the cost, the copy is updated in the background ([details](research/analytics-copy.md#routing-a-read-to-the-copy)).

- This has the shape of the [ski rental problem](https://en.wikipedia.org/wiki/Ski_rental_problem): rent until the rent paid equals the price, then buy. In the textbook problem that never costs more than twice the best choice. We have not shown that this bound holds for our rule.
- [Bruno and Chaudhuri](https://doi.org/10.1109/ICDE.2007.367928) (ICDE 2007) keep changing the indexes while a database runs, and count the cost of updates and of building them (abstract).
- [DBA bandits](https://arxiv.org/abs/2010.09208) (2020) learn which indexes to build, with a safety guarantee (abstract).

### The two engines we build on

- [SQLite: Past, Present, and Future](https://www.vldb.org/pvldb/vol15/p3535-gaffney.pdf) (VLDB 2022) measures SQLite on transactions, analytics, and large values, and finds what slows its analytics (abstract).
- [DuckDB: an Embeddable Analytical Database](https://ir.cwi.nl/pub/28800/28800.pdf) (SIGMOD 2019) is the original DuckDB paper (abstract).

## Testing a database

- [SQLancer](https://github.com/sqlancer/sqlancer) finds wrong answers in databases with random queries, for example by splitting one query into three that must add up to the same rows ([Rigger and Su, 2020](https://doi.org/10.1145/3428279)). HumemDB runs random statements on both engines and compares the answers.
- [LazyFS](https://github.com/dsrhaslab/lazyfs) is a file system that loses writes on purpose, to test what a power cut does.

## What we did not find

As of 2026-12-20, after web searches and not a full literature review:

- no tool that writes through Cypher to the application's own SQLite tables ([engine prior work](research/engine-prior-work.md)), and
- no embedded database that picks SQLite or DuckDB by itself for each read, counts the cost of updating the copy in that choice, returns the latest writes and SQLite's answer whichever engine runs, and does it for Cypher as well as SQL.

Each part alone exists somewhere above. So do not write that HumemDB is the first multi-model database on SQLite, or the first to combine SQLite and DuckDB.
