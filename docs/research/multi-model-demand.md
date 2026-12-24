# Multi-model demand: what people want, and what bundled SQLite already gives

Research note, 2026-11-30, for [#75](https://github.com/humemai/humemdb/issues/75), which feeds [#8](https://github.com/humemai/humemdb/issues/8), [#14](https://github.com/humemai/humemdb/issues/14), [#19](https://github.com/humemai/humemdb/issues/19), and [#22](https://github.com/humemai/humemdb/issues/22). **Recommendations only. The decisions are open.** This was reading, plus small checks on SQLite itself. I installed and ran no third-party project on this laptop. The one Rust program that builds `rusqlite` ran on GitHub CI. The [landscape](landscape.md), [vector path](vector-path.md), and [product note](product-note.md) are not repeated here.

How to read it. **(source)** means I read it in the project's code or documentation. **(claim)** means the project or vendor says it about itself. **(measured)** means I ran it, on synthetic data, on a busy laptop (SQLite 3.53.1 inside Python 3.15), so the shape is right and the milliseconds are not exact. **(inferred)** is my conclusion. "Not found" means I did not find it, not that it does not exist. Documentation pages were read through a tool that summarises, so a quoted line is a pointer; where a claim matters, a check of mine or the source code backs it.

<details>
<summary>Flags used (same names as the credibility rules of <a href="https://github.com/humemai/humemdb/issues/67">#67</a>)</summary>

| flag | meaning here |
|---|---|
| `own-claim` | a figure that a vendor or project publishes about itself |
| `single-voice` | one person's report, so it shows the need exists and not its size |
| `proxy` | a real number that measures something near the question, not the question |
| `young`, `quiet`, `dormant`, `old-release`, `one-person`, `little-use`, `backlog` | project flags with the thresholds of #67, computed by [`demand.py`](experiments/multi-model/demand.py) |
| `licence-terms` | not a permissive licence, which matters only if a plan depends on the project |
| `preprint` | a paper without a peer-reviewed venue that I found |

</details>

## Answer

- **Time series and geospatial are real but secondary workloads, and nearly absent where HumemDB's first user is.** In general databases they ride along as an extension: PostGIS is in 8% of production PostgreSQL instances (Datadog telemetry, `own-claim`), and DuckDB's `spatial` is 8th among the core extensions by installs, 3.9% of them (`own-claim`). In 11 agent memory projects, 24 of 13,942 issues mention time series and 6 mention geospatial topics, and most of those are proposals for data-source connectors. Agent memory does want time, but as facts that expire or rank by recency ("temporal/recency based ranking", one user asks), which is a memory-layer matter and not a time series store.
- **People do not ask for "multi-model". They ask for pieces:** one file and no server, keyword and vector search together with filters, JSON next to tables, and text search that works for their language. The only piece that several unrelated projects report as broken is full-text search for Chinese, Japanese, and Korean text on SQLite.
- **SQLite already has most of the pieces, and `rusqlite`'s bundled build enables more of them than the default build.** It has JSON and JSONB, FTS5, and R\*Tree; it does not have Geopoly, math functions, or `percentile`, which a build flag adds. Time series has no engine but works with an integer column, a clustered table, and plain SQL; an as-of join is a correlated subquery. Compression and retention are by hand.
- **My recommendation:** put SQL tables, JSON, FTS5, `vec1`, and keyword-plus-vector fusion in the first release, as tested recipes and not new engines. Offer R\*Tree by documentation, since it is already compiled in. Build nothing for time series, Geopoly, or SpatiaLite unless a user asks. The one real decision is how to treat Chinese, Japanese, and Korean text, and it needs the owner's word.

## Comparison

"Bundled" means `rusqlite` 0.43.0 with `bundled`, which carries SQLite 3.54.1 ([build script and source](#21-what-the-bundled-build-enables)). Strength of the evidence: **strong** is a primary source or a check on the real artifact, **medium** is several unrelated voices or a flagged figure that my check supports, **weak** is one voice or inference.

| model | what bundled SQLite gives | what is missing | demand evidence | recommendation |
|---|---|---|---|---|
| JSON | functions and JSONB, no flag | no inverted index; `->>` does not use a `json_extract` index | weak (no counts of use) | first: recipe and a rule |
| key-value | a `WITHOUT ROWID` table with upsert | no expiry, no key listing API | weak (none found) | first: a convention only |
| full-text | FTS5 with BM25, phrase, prefix, `trigram` | CJK words, stemming beyond English | medium: three unrelated projects in 2026 | first, with a CJK decision |
| keyword plus vector | two scans fused in SQL | one index for both | medium: builders show it, a preprint compares fusion | first: recipe and test |
| vectors | `vec1` (see the [vector note](vector-path.md)) | approximate search without training | strong (settled elsewhere) | first, unchanged |
| geospatial | R\*Tree, boxes in 32-bit floats | Geopoly, math functions, SpatiaLite | medium for SQLite platforms, weak for agent memory | later: documentation; Geopoly and SpatiaLite never unless asked |
| time series | date functions, window functions, clustered tables | as-of join syntax, `time_bucket`, retention, compression | weak: 24 of 13,942 issues | never unless asked; document recipes |
| analytics | window functions, aggregation | columnar speed and size | strong (peer reviewed, 2022) | later, as the [analytics note](analytics-path.md) says |

## 1. Demand

### 1.1 Measured use

Everything in this section is a `proxy`: no one measures "uses time series inside a multi-model database". Each source says what it counts.

| source | what it measures | figure | flag |
|---|---|---|---|
| [Stack Overflow survey 2026](https://survey.stackoverflow.co/2026/technology/) | databases used in the past year, all respondents | PostgreSQL 57.9%, SQLite 42.1%, MySQL 35.1%, Redis 28.3%, MongoDB 19.0%, Elasticsearch 14.8%. The ten rows I could read include no time series, spatial, or vector database | survey, self-reported; the page says its lists are cut off |
| [Datadog, State of Postgres](https://www.datadoghq.com/state-of-postgres/) (2026-05) | extensions on production PostgreSQL instances of its customers | pg_cron 17%, PostGIS 8%, about half run any non-bundled extension; pgvector grew 24% from 2025-12 to 2026-05; TimescaleDB and pg_trgm are not in what I read | `own-claim`, monitoring customers only |
| [Tiger Data, top extensions](https://www.tigerdata.com/blog/top-9-postgresql-extensions-used-by-tiger-data-customers-2026) (2026-01) | extensions by instances on its customers' databases | TimescaleDB first, pgvector sixth, PostGIS ninth, no counts | `own-claim`, and the customers chose a time series product |
| [Redgate, State of the Database Landscape 2025](https://www.red-gate.com/solutions/state-of-database-landscape/2025/) | organisations running more than one database platform | 74% run two or more, from over 2,500 respondents (secondary summary; I did not find the report text) | vendor survey, `proxy` for polyglot use, not for multi-model |
| [DB-Engines category pages](https://db-engines.com/en/ranking/time+series+dbms) (2026-11) | popularity score of products (mentions, jobs, searches) | time series: InfluxDB 20.45, Prometheus 10.38, TimescaleDB 6.31; spatial: PostGIS 24.58 against PostgreSQL 689.69 | `proxy`; I could not open the pages (certificate error), so these come from search excerpts and are not verified |

**Docker Hub pulls** are cumulative since each image was registered and include automated builds. Read them as a ratio, not as users.

<!-- table:docker -->
| image | pulls, millions | share of the PostgreSQL image | registered |
|---|---|---|---|
| PostgreSQL (`library/postgres`) | 12,815.8 | 100.0% | 2014-06-05 |
| PostGIS image (`postgis/postgis`) | 356.6 | 2.8% | 2020-02-18 |
| TimescaleDB image (`timescale/timescaledb`) | 146.3 | 1.1% | 2017-04-03 |
| TimescaleDB HA image (`timescale/timescaledb-ha`) | 44.3 | 0.35% | 2021-01-05 |
| pgvector image (`pgvector/pgvector`) | 381.9 | 3.0% | 2024-01-29 |
| InfluxDB (`library/influxdb`) | 1,123.0 | 8.8% | 2016-05-12 |
| QuestDB (`questdb/questdb`) | 3.2 | 0.03% | 2019-11-18 |
| Qdrant (`qdrant/qdrant`) | 61.5 | 0.48% | 2022-02-03 |
| MongoDB (`library/mongo`) | 4,949.9 | 38.6% | 2014-06-06 |
| Redis (`library/redis`) | 11,803.7 | 92.1% | 2014-06-05 |
| Neo4j (`library/neo4j`) | 334.6 | 2.6% | 2015-10-20 |
| ArangoDB (`library/arangodb`) | 42.5 | 0.33% | 2015-07-14 |
| SurrealDB (`surrealdb/surrealdb`) | 4.2 | 0.03% | 2022-01-06 |
| OpenSearch (`opensearchproject/opensearch`) | 233.9 | 1.8% | 2021-05-12 |
| Meilisearch (`getmeili/meilisearch`) | 69.8 | 0.54% | 2019-11-22 |
| Typesense (`typesense/typesense`) | 35.3 | 0.28% | 2017-07-14 |
<!-- /table:docker -->

**DuckDB extension installs** for ISO week 47 of 2026 are published by DuckDB as JSON ([core](https://extensions.duckdb.org/download-stats-weekly/2026/47.json), [community](https://community-extensions.duckdb.org/download-stats-weekly/2026/47.json)). They are a Cloudflare estimate of install events; the page does not say whether CI is excluded ([method](https://duckdb.org/community_extensions/download_metrics)). `own-claim`.

<!-- table:duckdbext -->
| extension | installs in ISO week 47 of 2026 | share of that tier | rank in tier |
|---|---|---|---|
| core `httpfs` (remote files) | 22,298,094 | 34.5% | 1 |
| core `icu` (time zones and collation) | 4,385,089 | 6.8% | 4 |
| core `json` (JSON) | 1,400,682 | 2.2% | 12 |
| core `spatial` (geospatial) | 2,554,580 | 3.9% | 8 |
| core `sqlite_scanner` (read SQLite files) | 896,600 | 1.4% | 15 |
| core `fts` (full-text search) | 359,322 | 0.56% | 16 |
| core `vss` (vector search) | 144,926 | 0.22% | 20 |
| community `h3` (H3 hexagonal grid) | 109,744 | 6.0% | 4 |
| community `geography` (spherical geography) | 3,253 | 0.18% | 40 |
| community `tantivy` (BM25 search with Tantivy) | 720 | 0.04% | 301 |
| community `duckpgq` (property graph queries) | 29,024 | 1.6% | 14 |
<!-- /table:duckdbext -->

**SQLite's own distribution** shows how rare the spatial add-on is next to SQLite itself. Counts are by [Homebrew](https://formulae.brew.sh/api/formula/libspatialite.json), [conda-forge](https://api.anaconda.org/package/conda-forge/libspatialite), and [Debian popcon](https://popcon.debian.org/all-popcon-results.txt.gz). Libraries come in as dependencies, so "regularly used" is the cleaner column.

<!-- table:distribution -->
| source | SQLite itself | SpatiaLite | other |
|---|---|---|---|
| Homebrew installs, 365 days | `sqlite` 3,756,522 | `libspatialite` 48,359 (1.29% of `sqlite`) | `spatialite-tools` 7,445 |
| Homebrew installs, 365 days, other | `duckdb` 63,621 | `pgvector` 41,481 | `postgis` 20,011 |
| conda-forge downloads, all time | `libsqlite` 250,721,295 | `libspatialite` 17,502,196 (7.0% of `libsqlite`) | `geos` 22,919,577 |
| Debian popcon, regularly used, of 300,060 reporting systems | `libsqlite3-0` 259,901 (86.6%) | `libsqlite3-mod-spatialite` 492 (0.16%) | `spatialite-bin` 23 |
| Debian popcon, installed (any state) | `libsqlite3-0` 299,511 | `libsqlite3-mod-spatialite` 2,085 (0.69%) | `sqlite3` command line 40,342 |
<!-- /table:distribution -->

**GitHub code search** counts files, not projects, and includes vendored copies, tests, and documentation. It is the only way I found to see which SQLite features people write. It is a `proxy` and the legacy search API is approximate.

<!-- table:codesearch -->
| term | all files | Python | TypeScript | Rust | Go | Swift |
|---|---|---|---|---|---|---|
| FTS5 (`USING fts5`) | 144,896 | 34,304 | 14,848 | 9,264 | 6,624 | 1,904 |
| R*Tree (`USING rtree`) | 20,320 | 1,168 | 178 | 373 | 244 | 116 |
| Geopoly (`USING geopoly`) | 899 | 16 | 6 | 15 | 21 | 0 |
| sqlite-vec (`USING vec0`) | 14,272 | 4,712 | 2,772 | 1,094 | 469 | 74 |
| loading SpatiaLite (`mod_spatialite`) | 16,128 | 13,728 | 35 | 80 | 30 | 9 |
<!-- /table:codesearch -->

Full-text search is written about seven times as often as R\*Tree, and R\*Tree about twenty-three times as often as Geopoly. `sqlite-vec` has about two thirds as many files as R\*Tree (inferred from the table).

### 1.2 What users say

I searched the issues of two groups of repositories, and Hacker News through [its public search](https://hn.algolia.com/api). A count of issues that mention a word is not a count of requests: I read the top few results of each query, and most were about something else. The counts show where a topic never appears. The 11 memory projects are Mem0, Graphiti, Cognee, Letta, LangMem, Hindsight, MemPalace, claude-mem, Engram, qmd, and Memvid. OpenClaw and Hermes Agent are left out because they are products with 66,568 and 42,586 issues that would swamp the rest.

<!-- table:issuecounts -->
| issues that mention | 14 database repositories, 42,045 issues (per 1,000) | 11 memory projects, 13,942 issues (per 1,000) |
|---|---|---|
| time series | 459 (10.9) | 24 (1.7) |
| temporal | 520 (12.4) | 406 (29.1) |
| as-of | 205 (4.9) | - |
| geospatial | 109 (2.6) | 6 (0.4) |
| spatial index | 124 (2.9) | - |
| full-text | 417 (9.9) | 242 (17.4) |
| hybrid search | 182 (4.3) | 176 (12.6) |
| FTS5 | - | 226 (16.2) |
| BM25 | - | 352 (25.2) |
| CJK or Chinese | 85 (2.0) | 215 (15.4) |
| time decay or recency | - | 171 (12.3) |
<!-- /table:issuecounts -->

What the readable issues say, each from a different person and `single-voice` unless noted:

| topic | in their words | where |
|---|---|---|
| Chinese, Japanese, Korean search | "full-text search doesn't work well for Chinese (and likely Japanese/Korean)" | [qmd #207](https://github.com/tobi/qmd/issues/207), 2026-02 |
| | "FTS5 unicode61 tokenizer silently drops CJK characters" | [Hermes Agent #14829](https://github.com/NousResearch/hermes-agent/issues/14829), 2026-04 |
| | "BM25 textScore always 0 for Chinese/CJK queries in hybrid search" | [OpenClaw #110500](https://github.com/openclaw/openclaw/issues/110500), 2026-07 |
| | "Support Chinese Language in FTS" (a vector database, not SQLite) | [LanceDB #2168](https://github.com/lancedb/lancedb/issues/2168), 2025-03 |
| geospatial on SQLite | "Add support for GeoSpatial queries in Cloudflare D1" (35 reactions) | [workers-sdk #9324](https://github.com/cloudflare/workers-sdk/issues/9324), 2025-05 |
| | "sqlite CREATE VIRTUAL TABLE and R*Tree extension" (151 reactions, an ORM) | [Drizzle #2046](https://github.com/drizzle-team/drizzle-orm/issues/2046), 2024-03 |
| | "a often requested feature to have support for storing, indexing, and querying geospatial data" (a collaborator on the repository) | [Turso #2066](https://github.com/tursodatabase/turso/issues/2066), 2025-07 |
| time | "if there are any plans for temporal/recency based ranking" | [qmd #101](https://github.com/tobi/qmd/issues/101), 2026-02 |
| | "Proposal: Temporal Querying" (13 reactions) | [SurrealDB #4860](https://github.com/surrealdb/surrealdb/issues/4860), 2024-09 |
| what a builder wants | "I wanted the SQLite of RAG -- import a library, open a file, query." | [Hacker News, 2026-02](https://news.ycombinator.com/item?id=47048732) |
| | "backed by SQLite with WAL, FTS5, optional sqlite-vec hybrid search" | [Hacker News, 2026-04](https://news.ycombinator.com/item?id=47862416) |
| | "Lattice's goals are simplicity, single file, super easy to start using." | [Hacker News, 2026-08](https://news.ycombinator.com/item?id=49452336) |
| what a layer is called | "calling Surreal a database is extremely misleading" (35 reactions, about an engine on top of others) | [SurrealDB #103](https://github.com/surrealdb/surrealdb/issues/103), 2022-09 |
| geospatial in SQLite files | "essentially the Geopackage format, which can be considered the modern equivalent of a shapefile" | [Hacker News, 2025-07](https://news.ycombinator.com/item?id=44457839) |
| text search in SQLite | "users have reported success with Chinese and Russian" (a poster who says he uses it in the Fossil project) | [Hacker News, 2024-08](https://news.ycombinator.com/item?id=41200750) |

Every quotation is checked against its page by [`demand.py quotes`](experiments/multi-model/demand.py). Three things stand out. The Chinese, Japanese, and Korean reports come from three unrelated projects in 2026 (qmd, Hermes Agent, OpenClaw), so that need is more than one voice. The geospatial requests on SQLite come from platforms that wrap SQLite for others (D1, Drizzle, Turso), not from memory projects. And the "time" requests are about ranking and expiry of facts, plus one database user who wants to query the past.

### 1.3 What people normally want from a multi-model database

I did not find a survey that asks this, so this is a reading of the sources above and of the [landscape note](landscape.md) (inferred):

1. **One place, no second server.** The builders' own words ask for a library and a file. Redgate's figure says most organisations already run several platforms, and its [secondary reading](https://heise.de/-10279796) lists skills, complexity, and monitoring as the cost.
2. **Keyword and vector search together, with filters.** The builders of memory tools name FTS5 and `sqlite-vec` in the same sentence, and the CJK reports above are about the keyword half of "hybrid search".
3. **JSON beside tables.** The top results of my JSON queries were about other things, so I found no request, no complaint, and no figure of use (not found).
4. **Extensions for the rare model, not a new database.** The Postgres figures show geospatial and time series as add-ons that a minority of instances enable.
5. **A name that says what it is.** One SurrealDB issue with 35 reactions objects to calling an engine on top of other engines a database. It bears on the library-or-database question of [#8](https://github.com/humemai/humemdb/issues/8) (inferred).

### 1.4 Where there is no data

- No source measures use of time series or geospatial features inside multi-model databases (SurrealDB, ArangoDB, ArcadeDB). Docker pulls for SurrealDB and ArangoDB are in the table, and say nothing about which model people use.
- SQLite has no telemetry. Code search is the only view of its features, and it counts files.
- The Stack Overflow page that I could read cuts its database list at ten rows, so I cannot say whether any time series, spatial, or vector database is in the full data.
- I searched Hacker News and GitHub. Reddit, Discord, and Chinese or Korean developer forums were not searched, so the CJK need may be larger than shown here, and I found no Korean-language report at all.
- The DB-Engines figures are unverified (see the table).

## 2. Capability

### 2.1 What the bundled build enables

`rusqlite` 0.43.0 (2026-11-15) bundles SQLite 3.54.1 through `libsqlite3-sys` 0.40.0. Its [`build.rs`](https://github.com/rusqlite/rusqlite/blob/master/libsqlite3-sys/build.rs) passes `-DSQLITE_ENABLE_FTS3`, `-DSQLITE_ENABLE_FTS3_PARENTHESIS`, `-DSQLITE_ENABLE_FTS5`, `-DSQLITE_ENABLE_JSON1`, `-DSQLITE_ENABLE_LOAD_EXTENSION=1`, `-DSQLITE_ENABLE_RTREE`, `-DSQLITE_ENABLE_STAT4`, `-DSQLITE_ENABLE_DBSTAT_VTAB`, `-DSQLITE_ENABLE_COLUMN_METADATA`, `-DSQLITE_SOUNDEX`, and `-DSQLITE_DEFAULT_FOREIGN_KEYS=1`, so foreign keys are on by default, unlike stock SQLite (source, read on 2026-11-30 at the `master` revision whose `libsqlite3-sys` is 0.40.0). It does not pass `SQLITE_ENABLE_GEOPOLY`, `SQLITE_ENABLE_MATH_FUNCTIONS`, `SQLITE_ENABLE_PERCENTILE`, or `SQLITE_ENABLE_CARRAY`. In the bundled `sqlite3.c` each of those four is wrapped in `#ifdef`, so without the flag the code is not compiled (source). The same build script reads `LIBSQLITE3_FLAGS` from the environment of the build, so whoever builds the final binary can add flags; a library crate cannot do it for them (inferred from how Cargo passes environment variables).

I ran the probe in [`rusqlite-probe`](experiments/multi-model/rusqlite-probe/) on a GitHub runner ([run 46339381968](https://github.com/humemai/humemdb/actions/runs/46339381968), 2026-11-30), once as is and once with `LIBSQLITE3_FLAGS="-DSQLITE_ENABLE_MATH_FUNCTIONS -DSQLITE_ENABLE_GEOPOLY -DSQLITE_ENABLE_PERCENTILE"` ([output](experiments/multi-model/results/)). "As built" below is that run. The timing experiments in this note ran in the SQLite that ships with Python 3.15, which is built with Geopoly, math functions, and `percentile` on but with STAT4 off, so it is not the bundled build; where a result depends on a flag, the text says so.

<!-- table:buildmatrix -->
| feature | default amalgamation (sqlite.org) | `rusqlite` 0.43.0 `bundled`, as built on CI | same, with `LIBSQLITE3_FLAGS` set |
|---|---|---|---|
| FTS5 | no, needs `SQLITE_ENABLE_FTS5` | yes | yes |
| FTS5 `trigram` tokenizer | with FTS5 | yes | yes |
| `fts5vocab` | with FTS5 | yes | yes |
| R*Tree | no, needs `SQLITE_ENABLE_RTREE` | yes | yes |
| Geopoly | no, needs `SQLITE_ENABLE_GEOPOLY` | no | yes |
| JSON functions | yes (since 3.38.0) | yes | yes |
| JSONB | yes (since 3.45.0) | yes | yes |
| `->` and `->>` | yes | yes | yes |
| math functions (`sin`, `asin`, `radians`) | no, needs `SQLITE_ENABLE_MATH_FUNCTIONS` | no | yes |
| `percentile` | no, needs `SQLITE_ENABLE_PERCENTILE` (3.51.0) | no | yes |
| `median` | no, needs `SQLITE_ENABLE_PERCENTILE` (3.51.0) | no | yes |
| `generate_series` | not listed on the compile page | no | no |
| `timediff` | yes (3.43.0) | yes | yes |
| window functions | yes | yes | yes |
| `dbstat` | no, needs `SQLITE_ENABLE_DBSTAT_VTAB` | yes | yes |
| STAT4 statistics | no, needs `SQLITE_ENABLE_STAT4` | yes | yes |
<!-- /table:buildmatrix -->

The SQLite [compile page](https://sqlite.org/compile.html) lists each flag (source). Two changes matter here. `percentile` and `carray` moved into the amalgamation in 3.51.0 (2025-11-04), disabled by default ([release log](https://sqlite.org/changes.html)). JSON has been on by default since 3.38.0 and JSONB exists since 3.45.0 (2024-01-15).

### 2.2 JSON and key-value

JSON functions and JSONB are built in. A table of 500,000 small documents (measured):

<!-- table:jsonkv -->
- no index, json_extract: 135.99 ms; ->> operator: 135.19 ms
- expression index on json_extract: json_extract query 0.01 ms; plan: `SEARCH d USING COVERING INDEX d_user (<expr>=?)`
- same index, ->> query 134.46 ms; plan: `SCAN d`
- scan for one key: text JSON 141.99 ms; JSONB 41.97 ms
- bytes of table d: 48578560
- bytes of table b: 36089856
- 1,000,000 upserts in one transaction: 1,046,640 per second
- 200,000 point reads: 374,191 per second
- 20,000 upserts, one commit each (WAL, synchronous=NORMAL): 32,720 per second
<!-- /table:jsonkv -->

Three facts follow. An index only helps a query written with the same expression: an index on `json_extract(doc,'$.user')` served that form and not `doc->>'$.user'`, which scanned the table. There is no index over array members, so a tag lookup is a scan with `json_each`. JSONB scans a key about three times faster and is smaller. Key-value is a `WITHOUT ROWID` table, and speed is not the concern; SQLite has no expiry, so a time-to-live is a `DELETE` on an indexed column.

### 2.3 Full-text search

FTS5 ([documentation](https://sqlite.org/fts5.html), source) ranks with BM25 (`rank` column, and `ORDER BY rank` is documented as faster than calling `bm25()`), and supports phrases, `NEAR`, prefix queries, and column filters. Its tokenizers are `unicode61` (the default), `ascii`, `porter` (English stemming on top of another tokenizer), and `trigram`. `trigram` supports `LIKE` and `GLOB` and, by the documentation, matches no rows for a query of fewer than three characters. FTS5 allows custom tokenizers through an API.

**Chinese, Japanese, and Korean.** I ran the same twelve short documents through each tokenizer (measured; SQLite 3.53.1). The column "documents with the text" counts documents that contain the query as a substring, so a tokenizer that returns fewer rows misses text that is there.

<!-- table:ftscjk -->
| query | what it tests | documents with the text | unicode61 | porter | trigram |
|---|---|---|---|---|---|
| `北京` | 2-character Chinese word inside a sentence | 2 | 0 | 0 | 0 |
| `北京*` | same, as a prefix query | 2 | 1 | 1 | 0 |
| `数据库` | 3-character Chinese word | 1 | 0 | 0 | 1 |
| `서울` | 2-syllable Korean noun with particles attached in the text | 2 | 0 | 0 | 0 |
| `서울*` | same, as a prefix query | 2 | 2 | 2 | 0 |
| `데이터베이스` | 6-syllable Korean noun | 1 | 0 | 0 | 1 |
| `데이터` | 3-syllable prefix of a longer word | 1 | 0 | 0 | 1 |
| `東京` | 2-character Japanese word | 1 | 0 | 0 | 0 |
| `run` | English stem | - | 0 | 1 | 1 |
| `data` | English word, twice in one document | - | 1 | 1 | 1 |
| `"memory systems"` | English phrase | - | 1 | 1 | 1 |

- `'%北京%'` on the trigram table: 2 rows, plan `SCAN t VIRTUAL TABLE INDEX 0:L0`
- `'%서울%'` on the trigram table: 2 rows, plan `SCAN t VIRTUAL TABLE INDEX 0:L0`
<!-- /table:ftscjk -->

What this shows. In my check `unicode61` does not drop Chinese or Japanese text, as one issue title says, but it keeps an unbroken run of characters as one token, so a word inside a sentence is not found. Korean text is split at spaces, so each word keeps its particles ("서울에서", "서울은"), and a prefix query `서울*` is needed to find the noun. `trigram` finds any substring of three or more characters and nothing shorter, and many Korean and Chinese words are two characters or syllables long (my knowledge of the languages, not measured). `LIKE` on the trigram table works for two characters, by a scan of the table.

**Speed and size at scale** (measured; synthetic text: 100,000-word vocabulary with a Zipf distribution, 40 words per document, one process, cache warm). The cost of `ORDER BY rank` follows the number of matching documents, because every match is scored:

<!-- table:ftsscale -->
| query (top 10 by `rank`) | matching documents at 1,000,000 | ms at 100,000 documents | ms at 1,000,000 documents |
|---|---|---|---|
| rare term (rank 90000) | 34 | 0.03 | 0.05 |
| rank-5000 term | 654 | 0.06 | 0.79 |
| rank-100 term | 32,291 | 1.1 | 15.39 |
| rank-1 term (in most documents) | 968,496 | 44.01 | 507.09 |
| AND of ranks 50 and 60 | 3,423 | 0.58 | 7.17 |
| phrase of ranks 3 and 4 | 21,838 | 7.03 | 80.19 |
| prefix w12* | 663,070 | 40.81 | 455.23 |

- load to 100,000 docs: 1.5 s; db 38.4 MB (WAL included after checkpoint below)
- file after checkpoint: 38.4 MB
- trigram index of the same 100,000 docs: 1.3 s, 70.7 MB (unicode61: see above)
- load to 1,000,000 docs: 15.7 s; db 359.2 MB (WAL included after checkpoint below)
- file after checkpoint: 359.2 MB
- optimize at 1,000,000 docs: 1.0 s
- file after optimize: 364.2 MB
<!-- /table:ftsscale -->

A term that is in 97% of documents costs half a second at a million documents, a phrase of two common words costs about a sixth of that, and rare terms cost microseconds. Going from 100,000 to 1,000,000 documents multiplies the time for the commonest term by more than eleven, so the cost is linear in the number of matches (inferred). A real corpus has fewer such terms, because stop words are usually removed, but a prefix query that matches many terms is as slow as a common term.

**Other ways to search text.** None of these is a SQLite extension that I found for Tantivy; the closest are below.

- **Tokenizers for FTS5**: [simple](https://github.com/wangfenjin/simple) (for Chinese, by a [Hacker News comment](https://news.ycombinator.com/item?id=35724718); the licence text offers MIT or GPL-3.0-or-later), [lindera-sqlite](https://github.com/lindera/lindera-sqlite) (Chinese, Japanese, and Korean dictionaries, by its documentation), [Signal's FTS5 extension](https://github.com/signalapp/Signal-FTS5-Extension) (AGPL-3.0), and a PyPI package, [sqlite-cjk-fts](https://pypi.org/project/sqlite-cjk-fts/), that makes bigrams. Maintenance and licence of each is in the [projects table](#projects-named). All are small and carry flags, so a plan that depends on one rests on a weak source.
- **Tantivy** is a Rust search library ([repository](https://github.com/quickwit-oss/tantivy)), not a SQLite extension. I found no SQLite extension for it. [Turso](https://turso.tech/blog/beyond-fts5) (2026-01-27) builds its own full-text index on Tantivy because it finds FTS5 "full of caveats and shortcomings", marks it experimental, and publishes no benchmark (`own-claim`). A Tantivy index beside the SQLite file would be a second store, which the [product note](product-note.md) argues against.
- **ParadeDB** `pg_search` is a Tantivy-based index for PostgreSQL (its own description, not checked; the repository is AGPL-3.0), so it is no answer for an embedded file.
- **ICU**: the compile page lists `SQLITE_ENABLE_ICU` as an optional extension. I did not find an ICU tokenizer in the FTS5 pages I read, and I did not check further.

### 2.4 Keyword and vector ranking together

SQLite does not rank by both in one index. The usual way is to take the top rows of each, and fuse the ranks in SQL. A reciprocal rank fusion (`1/(60 + rank)` for each list, summed) ran on this build as one statement with two common table expressions and a full outer join (measured, shape only; the vector arm was a stand-in function, so the run says nothing about speed). The cost is the sum of the two searches, and the filter must be applied inside both. The [vector note](vector-path.md) measured that part for `vec1`.

Which fusion to use is not settled. A preprint, [Bruch, Gai, and Ingber (2022, revised 2023)](https://arxiv.org/abs/2210.11934), reports that a tuned weighted sum beats reciprocal rank fusion and needs few examples to tune; I found no venue for it myself (the page lists an ACM DOI) and no reproduction, so `preprint`, and I would not build on its numbers. It is enough to keep the fusion step replaceable.

### 2.5 Vectors

Settled in the [vector note](vector-path.md): `vec1` first, exact search below about a thousand filtered rows (100,000 since 2026-12-24, see the update at the top of that note), and a measurement of drift still missing. `sqlite-vec` is in the landscape table.

### 2.6 Geospatial

**R\*Tree** ([documentation](https://sqlite.org/rtree.html), source) is a virtual table of one to five dimensions with three shadow tables. Boxes are stored as 32-bit floats, rounded outward, so a box can grow a little and never shrinks. Auxiliary columns exist since 3.24.0. A table cannot be modified while a query scans it (the page calls this a limit of the extension). It treats longitude and latitude as plain numbers: no spherical distance.

**Geopoly** ([documentation](https://sqlite.org/geopoly.html), source) stores simple polygons with 32-bit coordinates in a planar system, and reads a subset of GeoJSON. It sits on the R\*Tree code and needs `SQLITE_ENABLE_GEOPOLY`, which the bundled build does not pass.

**SpatiaLite** is a separate library that adds a spatial SQL layer. Its [site](https://www.gaia-gis.it/fossil/libspatialite/index) says it is "licensed under the MPL tri-license terms": MPL 1.1, GPL-2.0-or-later, or LGPL-2.1-or-later, at the user's choice (source). The latest release I found is 5.1.0 of 2023-08-04. It loads at run time (`mod_spatialite`), and it is commonly built against GEOS, which is LGPL-2.1-or-later ([Homebrew formula](https://formulae.brew.sh/api/formula/geos.json)). I did not read its dependency list or the other dependencies' licences.

**GeoPackage**, the OGC format for geospatial files, is a SQLite file with spatial tables, by the Hacker News comment above. I did not check the standard itself.

Checks on one million points in 200 clusters (measured; this SQLite has math functions, which the bundled build lacks). In this run the R\*Tree answered box queries 2.6 to 4.5 times faster than a B-tree on `(lat, lon)` (inferred from the rows below), an empty box cost the same either way, and the R\*Tree took 9.5 seconds to load against 3.3 and was larger:

<!-- table:geo -->
- load 1,000,000 points: table+index 3.3 s, rtree 9.5 s; file 108.7 MB
- bytes by object: `{'pts': 26144768, 'pts_lat_lon': 28766208, 'rt_node': 40960000, 'rt_parent': 364544, 'rt_rowid': 12435456}`
- plans: `SCAN rt VIRTUAL TABLE INDEX 2:D2B3D0B1 || SEARCH pts USING COVERING INDEX pts_lat_lon (lat>? AND lat<?)`
- box of +-0.05 degrees around 100 city centres, rtree: 16 microseconds per query, 45 points per box on average
- box of +-0.05 degrees around 100 city centres, b-tree on (lat, lon): 63 microseconds per query, 45 points per box on average
- box of +-0.5 degrees around 100 city centres, rtree: 224 microseconds per query, 2,893 points per box on average
- box of +-0.5 degrees around 100 city centres, b-tree on (lat, lon): 583 microseconds per query, 2,893 points per box on average
- box of +-2.0 degrees around 100 city centres, rtree: 401 microseconds per query, 5,829 points per box on average
- box of +-2.0 degrees around 100 city centres, b-tree on (lat, lon): 1,807 microseconds per query, 5,829 points per box on average
- empty boxes near the south pole, rtree: 3 microseconds per query
- empty boxes near the south pole, b-tree on (lat, lon): 2 microseconds per query
- 10 km radius via bounding box and haversine in SQL: 101 matches, 0.12 ms (needs SQLite math functions)
- rtree stores 4.895168123456 as (4.895167350769043, 4.895168304443359) and 52.370216123456 as (52.370208740234375, 52.370216369628906)
- geopoly: 100,000 squares, overlap query matches 241, 0.2 ms
- geopoly plan: `SCAN gp VIRTUAL TABLE INDEX 2:rtree`
<!-- /table:geo -->

### 2.7 Time series

SQLite has seven date and time functions (`date`, `time`, `datetime`, `julianday`, `unixepoch`, `strftime`, `timediff`), reads ISO 8601 text, Julian days, and Unix times, works in UTC unless told otherwise, and has no timestamp type ([documentation](https://sqlite.org/lang_datefunc.html), source). `timediff` came in 3.43.0, the `subsec` modifier gives milliseconds, and an `end of` modifier arrived in 3.54.0 (2026-10-09, [release log](https://sqlite.org/changes.html)). Window functions with `RANGE` frames work.

One million points, 100 series, one point per 10 seconds (measured; synthetic random walk):

<!-- table:ts -->
| operation | result |
|---|---|
| rowid table plus index on (series, ts) | 40.2 bytes per point, 40.2 MB, load 0.5 s |
| `WITHOUT ROWID`, primary key (series, ts) | 22.8 bytes per point, 22.8 MB, load 0.4 s |
| hourly chunks, delta-coded 32-bit integers, then zlib | 1.30 bytes per point, 1.3 MB (application code, 0.01 resolution) |
| 5-minute buckets of one series over 6 hours | 0.32 ms (73 buckets) |
| 5-minute buckets of all 1,000,000 points | 212.82 ms |
| 1-minute buckets, `strftime` against integer division | 502.05 ms against 259.86 ms |
| latest point of each of 100 series (`group by` with `max`) | 46.22 ms, plan `SCAN m` |
| as-of join, 100,000 events against 1,000,000 points (correlated subquery) | 111.15 ms, plan `SCAN e \| CORRELATED SCALAR SUBQUERY 1 \| SEARCH m USING PRIMARY KEY (series=? AND ts<?)` |
| moving average over 300 s (window function, 1,000,000 rows) | 788.18 ms |
| `median` per series (needs the percentile flag) | 63.55 ms |
| retention: `DELETE` the oldest 30% of rows | 0.04 s; file 24.3 MB before and 24.3 MB after (1596 free pages) |
| `VACUUM` afterwards | 0.1 s; file 15.5 MB |
| retention: `DROP TABLE` of a 300,000-row table | 0.002 s |
<!-- /table:ts -->

- **Storage.** A clustered table (`WITHOUT ROWID` with the key `(series, ts)`) is a little over half the size of a heap table with an index. Cutting the same points into hourly blobs and compressing them in application code cut the size by a factor of seventeen more, on data that is easy to compress; SQLite itself has no compression. [sqlite-zstd](https://github.com/phiresky/sqlite-zstd) is the extension I found (LGPL-3.0, no commit since 2025-06-30, so `dormant`, `one-person`, and `licence-terms`).
- **As-of join.** SQLite has no syntax for it. A correlated subquery with `ORDER BY ts DESC LIMIT 1` uses the primary key for each event, and ran 100,000 events in about a tenth of a second (inferred: about a microsecond per event). DuckDB has [`ASOF JOIN`](https://duckdb.org/docs/2.0/guides/sql_features/asof_join) (source), and its documentation calls the same thing "cumbersome and slow to implement in standard SQL".
- **Bucketing.** Integer division is a good bucket and `strftime` costs about twice as much. DuckDB has [`time_bucket`](https://duckdb.org/docs/2.0/sql/functions/timestamp.html) with origin and offset (source). `generate_series` is missing from the bundled build, with and without the flags (probe), so a series of timestamps needs a recursive query or an extension.
- **Retention.** `DELETE` of old rows is fast, and the file does not shrink until `VACUUM`. Dropping a table per period frees the pages at once. There is no automatic retention in SQLite; DuckDB has none either, by a [vendor glossary](https://motherduck.com/glossary/time-series-database/) (`own-claim`, not verified in DuckDB's documentation).
- **Extensions.** I found one SQLite project for time series, [tslite](https://github.com/semrekkers/tslite), marked work in progress. Search results for an as-of, bucketing, and retention extension for SQLite returned nothing else.
- **DuckDB's part.** It adds `ASOF JOIN`, `time_bucket`, columnar compression, and speed. [The analytics note](analytics-path.md) shows that attaching the SQLite file inside the same process is unsafe and a maintained copy has a cost, so these arrive only with the analytics path.

### 2.8 Analytics

The peer-reviewed measurement is [Gaffney and others, "SQLite: Past, Present, and Future"](https://www.vldb.org/pvldb/vol15/p3535-gaffney.pdf), PVLDB 15(12), 2022. Its authors include SQLite's creator, D. Richard Hipp. It runs the Star Schema Benchmark and reports that Bloom filters make SQLite 2.7 times faster overall on its cloud server and 4.2 times faster on a Raspberry Pi (10 times on one query flight there), and DuckDB is still ahead: in its latency figure (read from rounded log-scale labels, so approximate) DuckDB is about three to ten times faster than the optimised SQLite. SQLite's file is larger (520 MB against 270 MB for TATP, and 2.8 GB against 1.8 GB for SSB at scale factor 5), and its library is 0.9 to 1.5 MB against 32 to 37 MB, with a compile of 15 to 30 seconds against 5 to 10 minutes. `solid` by the venue, but it is from 2022 and has no independent reproduction that I found; the 3.53.0 release log lists later planner work (join order for star schemas, set operations), so today's gap may be smaller. The [analytics note](analytics-path.md) holds the measured aggregate over a million rows.

## 3. Recommendation

**First release.** Recipes and tests, no new engines.

| part | recommendation | evidence and strength | rests on a flagged source |
|---|---|---|---|
| SQL tables and transactions | the base; nothing to add | SQLite 42.1% of respondents; strong | no |
| JSON | document `json_extract` with an expression index; test that the `->>` form does not use it | docs and my check; strong for capability, weak for demand | no |
| key-value | a `WITHOUT ROWID` table convention, no API | measured throughput; weak for demand | no |
| full-text | FTS5 with `unicode61` and a documented limit for CJK; an optional second table with `trigram`, plus a `LIKE` fallback for one and two characters | three unrelated 2026 reports and my check; medium | no |
| keyword plus vector | one SQL recipe with a replaceable fusion step, tested together with a filter and a rollback | builders' posts and the landscape tests; medium | the fusion paper is a `preprint`, not relied on |
| vectors | `vec1` | the vector note; strong | no |

**Later, and only when a user shows the need.**

| part | recommendation | evidence and strength | rests on a flagged source |
|---|---|---|---|
| a CJK tokenizer | decide after a Chinese, Japanese, or Korean user exists; compare `simple`, `lindera-sqlite`, and bigrams on their text | three projects report the problem, but all candidates carry flags | yes: every candidate is `one-person` or has `licence-terms` |
| R\*Tree | document it (already compiled in), and test one proximity query | issues on SQLite platforms (D1, Drizzle, Turso); medium for them, weak for agent memory | no |
| time helpers | views or functions for buckets and as-of, if a user keeps writing them | measured recipes; weak for demand | no |
| DuckDB for analytics | as the analytics note says, with `ASOF JOIN` and `time_bucket` as a side effect | peer reviewed, 2022; strong | no |

**Never, unless someone asks.**

| part | why | evidence and strength |
|---|---|---|
| Geopoly | not in the bundled build, planar only, 899 files of code search against 20,320 for R\*Tree | weak demand |
| SpatiaLite | a runtime library with GEOS, last release 2023, 0.16% of Debian systems use the module regularly | weak demand; copyleft options only |
| a time series engine or compression layer | no demand found in this audience, and the one SQLite extension I found is `dormant` | weak |
| a key-value API with expiry | nothing found | weak |
| a Tantivy index beside the file | a second store; the one Tantivy-based SQLite-compatible engine calls its own index experimental | `own-claim` |

## The strongest case against building any of this

1. **SQLite already has it.** Every row above is SQLite's own feature or a recipe over it. A HumemDB wrapper for JSON, key-value, FTS5, or R\*Tree would duplicate what the file already offers, and would be one more thing to keep right when SQLite changes (3.54.0 changed date modifiers; 3.51.0 moved two features into the amalgamation).
2. **The demand for the rare models is not here.** Geospatial and time series appear for platforms that host other people's data (D1, Drizzle, Turso, Postgres), not in agent memory trackers: 6 and 24 of 13,942 issues, mostly proposals for connectors.
3. **The one measured gap has no strong owner.** Chinese, Japanese, and Korean search fails in three unrelated projects, and every tokenizer that fixes it is small, one person's, or copyleft. Depending on one makes HumemDB share its risk; building one makes HumemDB a text search project.
4. **"Multi-model" may be the wrong frame.** The quotes ask for "a library, a file", not for models. If the first user is the single-machine agent developer, a first release that does fewer models well is the stronger offer.

The point on the other side is a risk of omission: a user who needs a model that a library does not mention will leave, and some pieces (CJK text, proximity search) are cheap to document and test now.

## What this changes

| decision | recommendation |
|---|---|
| Scope of the first release ([#8](https://github.com/humemai/humemdb/issues/8), [#19](https://github.com/humemai/humemdb/issues/19)) | SQL, JSON, FTS5, `vec1`, and a fusion recipe. Say on the front page that time series and geospatial are what SQLite gives, not something HumemDB adds. |
| Chinese, Japanese, and Korean text ([#14](https://github.com/humemai/humemdb/issues/14), [#19](https://github.com/humemai/humemdb/issues/19)) | Ask the owner whether these languages are in the first release. If yes, ship `trigram` plus the `LIKE` fallback and test a tokenizer on real text. If no, document the limit with the table above. |
| Build flags ([#16](https://github.com/humemai/humemdb/issues/16)) | The [embedding note](embedding-engines.md) says compile options are under the project's control. Add that the bundled build lacks Geopoly, math functions, and `percentile`, and that `LIBSQLITE3_FLAGS` is read at the final build. Foreign keys are on by default in this build, so the foreign-keys-off case of the two LangGraph issues in the landscape note does not arise unless the application turns them off (inferred). Decide whether any of the three flags is worth setting. |
| Keyword and vector tests ([#14](https://github.com/humemai/humemdb/issues/14)) | Add the fusion statement to the test that combines a filter, keyword search, and vectors from the landscape note. Check that a rollback removes the row from both searches. |
| Analytics ([#22](https://github.com/humemai/humemdb/issues/22)) | Unchanged: not in the first release. Note that `ASOF JOIN` and `time_bucket` come only with DuckDB. |
| Memory-layer time | Recency ranking and expired facts are the memory layer's job, as the product note says. A fusion step can take a recency term; nothing in the database is needed. |

## Projects named

Maintenance and licence for the projects named above that are not in the [landscape tables](landscape.md). Generated by [`demand.py`](experiments/multi-model/demand.py), fetched 2026-11-30, with the same caveats as there. Licences marked "LICENSE text" were read from the licence file because GitHub does not classify them; "tags only" means the project publishes tags and no GitHub release, so the `old-release` flag does not apply.

<!-- table:projects -->
| project | licence | last commit; commits since 2026-09-01 | latest release | open issues | people with 5+ commits | downloads | flags |
|---|---|---|---|---|---|---|---|
| [Tantivy](https://github.com/quickwit-oss/tantivy) | MIT | 2026-11-26; 182 | 0.26.1 (2026-05-10) | 360 | 38 (49% top) | crates 5,932,526/90 days, 366 dependents | none |
| [tantivy-py](https://github.com/quickwit-oss/tantivy-py) | MIT | 2026-11-25; 43 | 0.27.0 (2026-10-21) | 7 | 10 (26% top) | PyPI 2,022,619/month | none |
| [lindera-sqlite](https://github.com/lindera/lindera-sqlite) | MIT | 2026-11-29; 25 | v7.0.0 (2026-11-23) | 1 | 1 (98% top) | crates 61/90 days, 0 dependents | one-person, little-use |
| [simple (FTS5 tokenizer)](https://github.com/wangfenjin/simple) | MIT or GPL-3.0-or-later (LICENSE text) | 2026-05-17; 0 | v0.7.1 (2026-02-23) | 21 | 2 (83% top) | - | quiet, one-person |
| [Signal FTS5 extension](https://github.com/signalapp/Signal-FTS5-Extension) | AGPL-3.0 | 2026-08-17; 0 | none | 3 | 1 (93% top) | - | old-release, one-person, licence-terms |
| [ParadeDB](https://github.com/paradedb/paradedb) | AGPL-3.0 | 2026-11-28; 665 | v0.27.1 (2026-11-24) | 221 | 30 (28% top) | - | licence-terms |
| [TimescaleDB](https://github.com/timescale/timescaledb) | Apache-2.0 and Timescale License (LICENSE text) | 2026-11-29; 376 | 2.32.1 (2026-11-19) | 413 | 51 (30% top) | - | licence-terms |
| [PostGIS](https://github.com/postgis/postgis) | GPL-2.0 | 2026-11-29; 762 | tags only | - | 47 (32% top) | - | licence-terms |
| [pgvector](https://github.com/pgvector/pgvector) | PostgreSQL License (LICENSE text) | 2026-11-29; 141 | tags only | 12 | 3 (98% top) | - | one-person |
| [DuckDB spatial](https://github.com/duckdb/duckdb-spatial) | MIT | 2026-11-25; 85 | tags only | 125 | 10 (83% top) | - | one-person |
| [GDAL](https://github.com/OSGeo/gdal) | MIT-style, several licences inside (LICENSE.TXT) | 2026-11-29; 326 | v3.13.3 (2026-08-18) | 602 | 99 (62% top) | - | none |
| [h3](https://github.com/uber/h3) | Apache-2.0 | 2026-11-25; 52 | v4.6.0 (2026-11-18) | 98 | 11 (47% top) | PyPI 13,866,409/month | none |
| [InfluxDB](https://github.com/influxdata/influxdb) | Apache-2.0 | 2026-10-22; 2 | v3.12.3 (2026-11-23) | 2,073 | 98 (6% top) | PyPI 3,056,634/month | none |
| [QuestDB](https://github.com/questdb/questdb) | Apache-2.0 | 2026-11-29; 184 | 10.2.0 (2026-11-10) | 1,376 | 40 (50% top) | PyPI 136,707/month | none |
| [sqlite-zstd](https://github.com/phiresky/sqlite-zstd) | LGPL-3.0 | 2025-06-30; 0 | v0.3.5 (2025-05-10) | 25 | 2 (78% top) | - | dormant, old-release, one-person, licence-terms |
| [sqlean](https://github.com/nalgeon/sqlean) | MIT | 2026-11-29; 59 | 0.29.1 (2026-11-29) | 0 | 2 (91% top) | PyPI 550,128/month | one-person |
| [ArangoDB](https://github.com/arangodb/arangodb) | BSL 1.1 (LICENSE text) | 2026-11-29; 1,615 | tags only | 753 | 74 (34% top) | PyPI 2,455,006/month | licence-terms |
| [OrientDB](https://github.com/orientechnologies/orientdb) | Apache-2.0 | 2026-11-25; 212 | 3.2.58 (2026-11-09) | 400 | 57 (26% top) | - | none |
| [rusqlite](https://github.com/rusqlite/rusqlite) | MIT | 2026-11-26; 98 | v0.43.0 (2026-11-15) | 143 | 20 (67% top) | crates 70,854,016/90 days, 6,486 dependents | none |
| [SpatiaLite](https://www.gaia-gis.it/fossil/libspatialite/index) | MPL 1.1, GPL-2.0-or-later, or LGPL-2.1-or-later (your choice) | not measured (Fossil) | 5.1.0 (2023-08-04) | - | not measured | Homebrew installs below | old-release (1,214 days) |
<!-- /table:projects -->

## Not found and not checked

- No use figure for time series or geospatial inside a multi-model database, and no survey of what users want from one.
- No SQLite extension that wraps Tantivy, no ICU tokenizer for FTS5 in the pages I read, and no time series extension for SQLite beyond a work-in-progress project.
- I did not run any competitor, SpatiaLite, a CJK tokenizer, or Tantivy. Their behaviour is a reading of source or of claims.
- Timings are one run each on a busy laptop with synthetic data. The FTS5 numbers say nothing about real text, ranking quality, or the effect of stop words. The geospatial numbers use clustered random points.
- I read `build.rs` and `sqlite3.c` at the `master` revision of `rusqlite`. The probe on `0.43.0` reported the same SQLite version (3.54.1) and the same flags, but I did not diff the two revisions.
- Reddit, Discord, and forums in Chinese or Korean were not searched. The GitHub issue searches cover 27 repositories that I chose.
- The DB-Engines figures are unverified.

## Reproduce

```text
uv run --no-project python docs/research/experiments/multi-model/demand.py fetch      # figures.json
uv run --no-project python docs/research/experiments/multi-model/demand.py issues     # issues.json
uv run --no-project python docs/research/experiments/multi-model/demand.py issues2    # issues2.json
uv run --no-project python docs/research/experiments/multi-model/demand.py hn         # hn.json
uv run --no-project python docs/research/experiments/multi-model/demand.py quotes     # every quotation
uv run --no-project python -I docs/research/experiments/multi-model/capability.py WORKDIR   # capability.txt
cargo run --release --manifest-path docs/research/experiments/multi-model/rusqlite-probe/Cargo.toml
uv run --no-project python docs/research/experiments/multi-model/render.py render     # fills the tables
uv run --no-project python docs/research/experiments/multi-model/render.py check      # numbers not in results
```

`demand.py fetch` needs `gh` and takes several minutes because GitHub limits code search. The results are in [`results/`](experiments/multi-model/results/). `capability.txt` is the first full run of `capability.py`; its geospatial part printed milliseconds, too coarse for R\*Tree, so `geo.txt` is a rerun of that section (`capability.py WORKDIR geo`) with microseconds. The two `rusqlite-probe-*.txt` files are the program output from the CI log.
