# Related work

Papers, products, and projects that are close to HumemDB, and what each one means for us. One line per work, with its link. Add a line here when you find something new; a longer comparison goes into a [research note](README.md), linked from here.

"(abstract)" means that only the abstract or the project's own page was read, so check the source before you rely on a detail. Links last checked on 2026-12-20.

## One database, two engines: SQLite for writes, DuckDB for analytics

HumemDB keeps the data in SQLite, can keep a copy in DuckDB, and picks the engine for each read ([how it works](research/analytics-copy.md)). The DuckDB part is built but not in the released packages yet. The research name for one system that does both kinds of work is HTAP, hybrid transactional and analytical processing.

- Closest in parts: [Mandal, 2025](https://www.chiradip.com/pdfs/sqlite-duck-htap.pdf) also joins SQLite and DuckDB, with changes read from SQLite's write-ahead log and analytics pushed to special storage hardware. Its router looks at the query type and at how old the copy is. Five pages, mostly pseudo-code, and we found no published code.
- Closest in routing: [Alibaba's RDS for MySQL](https://help.aliyun.com/en/rds/apsaradb-rds-for-mysql/htap-based-automatic-query-routing) sends each query to MySQL or to a DuckDB read-only instance by its estimated cost (abstract). It is a cloud service with a proxy between servers, not a library in one process.
- [MariaDB's DuckDB engine](https://mariadb.org/duckdb-storage-engine-for-mariadb-when-the-sea-lion-learns-to-quack/) runs DuckDB inside the MariaDB server, but the user picks the engine for each table with `ENGINE=DuckDB` (abstract).
- [pg_duckdb](https://github.com/duckdb/pg_duckdb) runs DuckDB inside PostgreSQL on PostgreSQL's own tables. A setting, or a feature that only DuckDB has, sends a query there.
- [pg_mooncake](https://github.com/Mooncake-Labs/pg_mooncake) keeps a column copy of a PostgreSQL table, and the user queries the copy by name.
- [DuckDB's `sqlite` extension](https://github.com/duckdb/duckdb-sqlite) lets DuckDB read and write a SQLite file directly. There is no copy and no choice of engine, and opening the file this way inside our own process is [not safe](research/analytics-path.md).
- [The DuckDB integration note](research/duckdb-integration.md#2-how-others-route-and-keep-the-copy-fresh) compares ten such systems in one table: copy or scan, freshness, routing, and license.

## How to choose the engine for a query

- [AQD](https://www.vldb.org/pvldb/vol19/p1586-wu.pdf) (VLDB 2026, [code](https://github.com/earthwuyang/aqd)) names this the query dispatch problem. It learns the choice between the row and the column engine of PolarDB while queries run. We found nothing in it about the cost of bringing the copy up to date, which is the center of our rule.
- [BRAD](https://www.vldb.org/pvldb/vol16/p3293-yu.pdf) (VLDB 2023) and its [blueprint planning](https://arxiv.org/abs/2407.15363) (VLDB 2024) choose among whole cloud databases, and also plan which ones to run (abstract).
- [Metis](https://doi.org/10.1145/3626750) (2023) and [Shi et al.](https://www.mdpi.com/2076-3417/16/11/5296) (2026) split one query over both formats instead of sending all of it to one engine (abstract). HumemDB does not split a query.
- [ByteHTAP and veDB-HTAP](https://www.vldb.org/pvldb/vol18/p4896-chen.pdf) (VLDB 2025): the older system routes by fixed rules, and the paper says customers need the same query meaning on both engines (first pages read). We need the same, so a read goes to DuckDB only when it gives [SQLite's answer](research/routing-and-dialect.md).

## How fresh the copy is

- [TiDB](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf) (VLDB 2020) keeps a column copy through its replication log. A read waits until the copy has caught up, so it sees the latest writes. HumemDB gives the same promise inside one process.
- [PolarDB-IMCI](https://arxiv.org/abs/2305.08468) (2023) adds a column index to a cloud database, with fresh data and little effect on writes as goals (abstract).
- [Raza et al.](https://arxiv.org/abs/2004.05437) (2020) treat freshness as a scheduling question, answered while the system runs (abstract).
- [duckDBSP](https://github.com/getravi/duckDBSP) is an experiment that keeps query results up to date in DuckDB from changes only, instead of computing them again (abstract).
- [HTAP Databases: A Survey](https://arxiv.org/abs/2404.15670) (2024) is the best place to start reading (abstract).

## When is the copy worth its cost?

Our rule: a read that would have gained from a stale copy runs on SQLite, and its missed saving is added up. When the sum passes the cost of the update, the copy is updated ([details](research/analytics-copy.md#routing-a-read-to-the-copy)).

- This has the shape of the [ski rental problem](https://en.wikipedia.org/wiki/Ski_rental_problem): rent until the rent paid equals the price, then buy. In the textbook problem that never costs more than twice the best choice. We have not shown that this bound holds for our rule.
- [Bruno and Chaudhuri](https://doi.org/10.1109/ICDE.2007.367928) (ICDE 2007) keep changing the indexes while a database runs, and count the cost of updates and of building them (abstract).
- [DBA bandits](https://arxiv.org/abs/2010.09208) (2020) learn which indexes to build, with a safety guarantee (abstract).

## The two engines we build on

- [SQLite: Past, Present, and Future](https://www.vldb.org/pvldb/vol15/p3535-gaffney.pdf) (VLDB 2022) measures SQLite on transactions, analytics, and large values, and finds what slows its analytics (abstract).
- [DuckDB: an Embeddable Analytical Database](https://ir.cwi.nl/pub/28800/28800.pdf) (SIGMOD 2019) is the original DuckDB paper (abstract).

## Databases for agent memory

- [TriviumDB](https://arxiv.org/abs/2612.11517) (2026) is an embedded Rust engine with vectors, a graph, text, and documents in one store, and its own query language (abstract).
- [FluctlightDB](https://arxiv.org/abs/2608.12365) (2026) is an embedded engine with its own memory model, `experience()` and `activate()`, instead of SQL (abstract).
- [Is Agent Memory a Database?](https://arxiv.org/abs/2605.26252) (2026) argues that agent memory is a new kind of workload, with forgetting and revision as operations (abstract).
- [ArcadeDB in Python](https://arxiv.org/abs/2611.07971) (2026) runs a multi-model Java database inside the Python process. Its author also maintains HumemDB.
- The [landscape note](research/landscape.md) compares the projects (Velr, GraphQLite, LadybugDB, Turso, SurrealDB, LanceDB, and others).

## Cypher, storage, and vectors

These have their own notes, with all links:

- Cypher over SQL tables, parsers, and keeping a second store in step: [prior work for the engine](research/engine-prior-work.md) and [Cypher prior art](research/cypherglot-prior-art.md).
- How others store graphs, documents, key-values, and time series: [storage prior art](research/storage-prior-art.md).
- Vector search in and next to SQLite: [vector path](research/vector-path.md).

## What we did not find

As of 2026-12-20, after a web search and not a full literature review, we found no embedded database that does all of this together:

- picks SQLite or DuckDB by itself for each read,
- counts the cost of updating the copy in that choice,
- returns the latest writes and SQLite's answer whichever engine runs, and
- does it for Cypher as well as SQL.

Each part alone exists somewhere above, so do not write that HumemDB is the first to combine the two engines.
