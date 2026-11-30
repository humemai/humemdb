# How far the sources of the 2026-11-30 research can be trusted

Research note, 2026-11-30, for [#67](https://github.com/humemai/humemdb/issues/67). **Recommendations only.** Some recommendations in the notes were decided on 2026-11-30, after the notes were written (see the [state of the research](../README.md#decided-on-2026-11-30)). This check does not change those decisions. It lists what would confirm the conclusions they rest on. It covers the five notes written on 2026-11-30: [landscape](landscape.md), [engine prior work](engine-prior-work.md), [graph first use](graph-first-use.md), [graph storage designs](graph-storage-designs.md), and [paths checked](cypher-paths-checked.md). I collected public facts by script from GitHub, the package registries, and paper indexes, and ran no third-party code. The requests carried no name and no email address. The [flag rules](#flag-rules) were written and committed (`8061dc8` on the pull request branch) before I collected any figure. The tables between markers are written by [`render.py`](experiments/credibility/render.py) from [`results/`](experiments/credibility/results/) and [`judgements.json`](experiments/credibility/judgements.json); change those and not the tables.

<!-- table:fetched -->
Fetched 2026-11-30 02:41 UTC.
<!-- /table:fetched -->

## Answer

<!-- table:counts -->
| sources | weak or unusable | caution | no flag or solid | total |
|---|---|---|---|---|
| projects | 16 | 40 | 38 | 94 |
| papers | 0 | 5 | 0 | 5 |
<!-- /table:counts -->

- **Much of what the notes lean on is young or small.** Many of the projects behind the Cypher and SQLite-graph recommendations have one main author, are under a year old, or both. That does not make a recommendation wrong. It means that several rest on a competitor or a technique whose staying power is unknown, and the table of conclusions below says which and what would confirm each.
- **The notes are strongest where they measured.** The paths and storage notes run on SQLite, DuckDB, and PostgreSQL releases and on this repository's own scripts, so no flagged outside source carries them. All five papers the notes cite are peer reviewed. Most have no public code that I could find, and none was reproduced by anyone else that I could find.
- **The user quotations are real but single voices.** Every quotation was found in the thread or page it cites. Each shows that one person had a need, not how common the need is, which is the gap the notes already name for Cypher over a user's own SQLite tables.
- **The weakest sources**, and the conclusions that rest on them, are in the table below. The conclusions that carry the most weight rest on projects graded `caution`, mostly one-person or under a year old: cypher-to-sql, ClickGraph, decypher, GraphQLite, and LadybugDB's SQLite extension.
- **I changed the notes in seven places**, each marked "(changed 2026-11-30, credibility check)". They are listed under [Corrections](#corrections-made-to-the-notes).

<!-- table:weakest -->
| weak source | kind | flags | conclusions that rest on it |
|---|---|---|---|
| [velr](https://github.com/velr-ai/velr) | project | `one-person`, `young`, `closed-source` | H1, H4 |
| [sqlite-vec](https://github.com/asg017/sqlite-vec) | project | `one-person`, `quiet`, `backlog` | H9 |
| [openCypherTranspiler](https://github.com/microsoft/openCypherTranspiler) | project | `archived`, `dormant`, `one-person`, `old-release` | E14 |
| [cytosm](https://github.com/cytosm/cytosm) | project | `dormant`, `old-release` | E14 |
<!-- /table:weakest -->

## Flag rules

These rules were written on 2026-11-30 and committed before any figure about any source was collected. The same rules apply to the matching check in `humemai/tiervec`. All ages are counted from 2026-11-30.

### Projects

| Flag | Raised when | Kind |
| --- | --- | --- |
| `archived` | the host marks the repository archived or read-only | hard |
| `dormant` | the last commit on the default branch is more than 365 days old | hard |
| `no-licence` | neither the host nor the registry names a licence, and no licence file is found | hard |
| `quiet` | the last commit is 181 to 365 days old | soft |
| `young` | the repository or its first registry release is less than 365 days old | soft |
| `old-release` | the last release is more than 365 days old, or there is no release at all | soft |
| `one-person` | fewer than 3 people have 5 or more commits, or the top person has 80% or more of the commits by people | soft |
| `little-use` | every readable registry count is under 1,000 downloads a month (crates.io: under 3,000 in 90 days) and no registry shows 10 or more dependent packages | soft |
| `backlog` | 50 or more issues are open, and more are open than closed | soft |
| `closed-source` | there is no public source to read | soft |
| `licence-terms` | the licence is not a permissive open source one (copyleft, source-available, custom) | note, matters only when a plan would depend on the project |

The grade is `weak` with any hard flag or three or more soft flags, `caution` with one or two soft flags, and `no flag` otherwise.

Stars are recorded and never raise or clear a flag. A value that cannot be read is `not measured`, which is neither a flag nor a pass. Download counts include CI and mirrors, so a high count clears nothing else. Bots and AI assistant accounts are not counted as people. Contributor counts are the host's contributor list, which counts only commits linked to an account.

### Papers

| Flag | Raised when |
| --- | --- |
| `retracted` | OpenAlex or the venue marks the paper retracted |
| `preprint` | no peer-reviewed venue is found in DBLP, OpenAlex, Semantic Scholar, the arXiv record, or the venue's own page |
| `light-review` | the venue is a workshop, demonstration, poster, or short paper track |
| `no-code` | no public code link is found in the paper's record or page, or by one search for the title |
| `few-citations` | published before 2025, with fewer than 5 citations for each full year since publication |
| `too-new` | published in 2025 or 2026, so a citation count says little |
| `not-reproduced` | the search finds no independent reproduction or re-measurement |

An independent reproduction is a work with no author in common that re-implements or re-measures the method and reports its own figures. A citation that repeats the original figure does not count.

| Grade | Rule |
| --- | --- |
| `unusable` | retracted |
| `weak` | preprint and not reproduced |
| `caution` | preprint that was reproduced, or reviewed and not reproduced with any of `light-review`, `no-code`, `few-citations`, `too-new` |
| `solid` | reviewed, and either reproduced or carrying none of those four flags |

`not-reproduced` is recorded on every paper. It does not lower the grade of a reviewed, cited paper with code, but every figure taken from such a paper is still the authors' own figure.

### Other web sources

| Source | Flag | What it can support |
| --- | --- | --- |
| official documentation or specification | none | what the thing does, not how well it does it |
| a figure in a vendor's or project's own README, blog, or documentation | `own-claim` | that the figure was claimed |
| a third-party blog, personal page, or forum answer | `single-voice` | that one person met or said a thing, not how common it is |
| issues or threads quoted as user demand | `single-voice` unless several unrelated people say it | that the need exists, not its size |

### When a flag touches a conclusion

A conclusion rests on a source when taking the source away would change or remove the conclusion. Four kinds of use are told apart.

| Use | What the plan takes from the source | Listed when the source is |
| --- | --- | --- |
| `depend` | code that would be linked, shipped, or run | anything but `no flag` or `solid` |
| `figure` | a number | `weak` or `unusable`, or the number is an `own-claim` |
| `design` | an idea that the project will test itself | `weak` or `unusable` |
| `absence` | "nothing does this" | always, because it rests on the search and not on one source |

A research note is corrected only where a flag changes what a reader should conclude, or where the collected data contradicts the note. Every such change is marked "(changed 2026-11-30, credibility check)".

## Results

### Projects

Every project that the five notes link to a repository, plus one package named without a repository. Projects the notes call stopped (Kuzu, CozoDB, and others) get a weak grade by the rules, as they should.

<!-- table:weak-projects -->
| project | flags |
|---|---|
| [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) | `one-person`, `quiet`, `old-release` |
| [CortexaDB](https://github.com/anaslimem/CortexaDB) | `one-person`, `quiet`, `young`, `little-use` |
| [sqlite-vec](https://github.com/asg017/sqlite-vec) | `one-person`, `quiet`, `backlog` |
| [cozo](https://github.com/cozodb/cozo) | `dormant`, `one-person`, `old-release` |
| [cytosm](https://github.com/cytosm/cytosm) | `dormant`, `old-release` |
| [simple-graph](https://github.com/dpapathanasiou/simple-graph) | `dormant`, `one-person`, `old-release`, `little-use` |
| [GraphLite](https://github.com/GraphLite-AI/GraphLite) | `one-person`, `quiet`, `old-release`, `little-use` |
| [selene-db](https://github.com/jscott3201/selene-db) | `one-person`, `young`, `little-use` |
| [bighorn](https://github.com/Kineviz/bighorn) | `archived`, `old-release` |
| [kuzu](https://github.com/kuzudb/kuzu) | `archived`, `dormant`, `old-release` |
| [openCypherTranspiler](https://github.com/microsoft/openCypherTranspiler) | `archived`, `dormant`, `one-person`, `old-release` |
| [OpenGQL grammar](https://github.com/opengql/grammar) | `dormant`, `one-person`, `old-release` |
| [minigraf](https://github.com/project-minigraf/minigraf) | `one-person`, `young`, `little-use` |
| [sochdb](https://github.com/sochdb/sochdb) | `one-person`, `young`, `little-use` |
| [velr](https://github.com/velr-ai/velr) | `one-person`, `young`, `closed-source` |
| [Velr Rust driver](https://github.com/velr-ai/velr-rust-driver) | `one-person`, `young`, `old-release` |
<!-- /table:weak-projects -->

How often each flag was raised:

<!-- table:flag-counts -->
| sources | flag | count |
|---|---|---|
| projects | `archived` | 3 |
| projects | `dormant` | 6 |
| projects | `no-licence` | 0 |
| projects | `quiet` | 8 |
| projects | `young` | 27 |
| projects | `old-release` | 18 |
| projects | `one-person` | 31 |
| projects | `little-use` | 9 |
| projects | `backlog` | 4 |
| projects | `closed-source` | 2 |
| papers | `retracted` | 0 |
| papers | `preprint` | 0 |
| papers | `light-review` | 2 |
| papers | `no-code` | 4 |
| papers | `few-citations` | 2 |
| papers | `too-new` | 2 |
| papers | `not-reproduced` | 5 |
<!-- /table:flag-counts -->

<details>
<summary>Every project, with grade and flags</summary>

<!-- table:projects-all -->
| project | grade | flags |
|---|---|---|
| [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) | weak | `one-person`, `quiet`, `old-release` |
| [CortexaDB](https://github.com/anaslimem/CortexaDB) | weak | `one-person`, `quiet`, `young`, `little-use` |
| [sqlite-vec](https://github.com/asg017/sqlite-vec) | weak | `one-person`, `quiet`, `backlog` |
| [cozo](https://github.com/cozodb/cozo) | weak | `dormant`, `one-person`, `old-release` |
| [cytosm](https://github.com/cytosm/cytosm) | weak | `dormant`, `old-release` |
| [simple-graph](https://github.com/dpapathanasiou/simple-graph) | weak | `dormant`, `one-person`, `old-release`, `little-use` |
| [GraphLite](https://github.com/GraphLite-AI/GraphLite) | weak | `one-person`, `quiet`, `old-release`, `little-use` |
| [selene-db](https://github.com/jscott3201/selene-db) | weak | `one-person`, `young`, `little-use` |
| [bighorn](https://github.com/Kineviz/bighorn) | weak | `archived`, `old-release` |
| [kuzu](https://github.com/kuzudb/kuzu) | weak | `archived`, `dormant`, `old-release` |
| [openCypherTranspiler](https://github.com/microsoft/openCypherTranspiler) | weak | `archived`, `dormant`, `one-person`, `old-release` |
| [OpenGQL grammar](https://github.com/opengql/grammar) | weak | `dormant`, `one-person`, `old-release` |
| [minigraf](https://github.com/project-minigraf/minigraf) | weak | `one-person`, `young`, `little-use` |
| [sochdb](https://github.com/sochdb/sochdb) | weak | `one-person`, `young`, `little-use` |
| [velr](https://github.com/velr-ai/velr) | weak | `one-person`, `young`, `closed-source` |
| [Velr Rust driver](https://github.com/velr-ai/velr-rust-driver) | weak | `one-person`, `young`, `old-release` |
| [open-cypher](https://github.com/a-poor/open-cypher) | caution | `one-person` |
| [claude-code](https://github.com/anthropics/claude-code) | caution | `closed-source` |
| [graphqlite](https://github.com/colliery-io/graphqlite) | caution | `one-person`, `young` |
| [`opencypher` (package)](https://crates.io/crates/opencypher) | caution | `young` |
| [duckpgq-extension](https://github.com/cwida/duckpgq-extension) | caution | `one-person` |
| [Drasi](https://github.com/drasi-project/drasi-core) | caution | `young` |
| [DuckDB sqlite extension](https://github.com/duckdb/duckdb-sqlite) | caution | `old-release` |
| [duckdb-vss](https://github.com/duckdb/duckdb-vss) | caution | `old-release` |
| [gel](https://github.com/geldata/gel) | caution | `quiet` |
| [clickgraph](https://github.com/genezhang/clickgraph) | caution | `one-person` |
| [engram](https://github.com/Gentleman-Programming/engram) | caution | `young` |
| [grafeo](https://github.com/GrafeoDB/grafeo) | caution | `one-person`, `young` |
| [agentdb](https://github.com/hvrcharon1/agentdb) | caution | `one-person`, `young` |
| [cypher-to-sql](https://github.com/joeferner/cypher-to-sql) | caution | `one-person`, `young` |
| [LadybugDB extensions](https://github.com/LadybugDB/extensions) | caution | `young`, `old-release` |
| [LadybugDB docs](https://github.com/LadybugDB/ladybug-docs) | caution | `old-release` |
| [pg_ladybug](https://github.com/LadybugDB/pg_ladybug) | caution | `one-person`, `young` |
| [langmem](https://github.com/langchain-ai/langmem) | caution | `backlog`, `old-release` |
| [cortexdb](https://github.com/liliang-cn/cortexdb) | caution | `one-person` |
| [cyphersql](https://github.com/MahmoudHassanen99/cyphersql) | caution | `one-person`, `young` |
| [mempalace](https://github.com/MemPalace/mempalace) | caution | `young` |
| [codex](https://github.com/openai/codex) | caution | `backlog` |
| [openclaw](https://github.com/openclaw/openclaw) | caution | `young` |
| [morpheus](https://github.com/opencypher/morpheus) | caution | `quiet`, `old-release` |
| [openCypher](https://github.com/opencypher/openCypher) | caution | `one-person`, `quiet` |
| [frogql](https://github.com/pleiad/frogql) | caution | `young`, `little-use` |
| [ryugraph](https://github.com/predictable-labs/ryugraph) | caution | `quiet` |
| [relate](https://github.com/relatedb/relate) | caution | `young` |
| [apsw](https://github.com/rogerbinns/apsw) | caution | `one-person` |
| [Uni](https://github.com/rustic-ai/uni-db) | caution | `one-person`, `young` |
| [mnestic](https://github.com/shuruheel/mnestic) | caution | `young`, `little-use` |
| [sqlite-chronicle](https://github.com/simonw/sqlite-chronicle) | caution | `one-person`, `little-use` |
| [decypher](https://github.com/sunsided/decypher) | caution | `one-person`, `young` |
| [litefs](https://github.com/superfly/litefs) | caution | `one-person`, `old-release` |
| [qmd](https://github.com/tobi/qmd) | caution | `young` |
| [libsql](https://github.com/tursodatabase/libsql) | caution | `backlog` |
| [hindsight](https://github.com/vectorize-io/hindsight) | caution | `young` |
| [Vela's Kuzu fork](https://github.com/Vela-Engineering/kuzu) | caution | `young` |
| [cr-sqlite](https://github.com/vlcn-io/cr-sqlite) | caution | `one-person`, `old-release` |
| [cypher-sql-go](https://github.com/vmikhailov/cypher-sql-go) | caution | `one-person`, `young` |
| [age](https://github.com/apache/age) | no flag | - |
| [arcadedb](https://github.com/ArcadeData/arcadedb) | no flag | - |
| [litestream](https://github.com/benbjohnson/litestream) | no flag | - |
| [chroma](https://github.com/chroma-core/chroma) | no flag | - |
| [dgraph](https://github.com/dgraph-io/dgraph) | no flag | - |
| [diesel](https://github.com/diesel-rs/diesel) | no flag | - |
| [dolt](https://github.com/dolthub/dolt) | no flag | - |
| [duckdb](https://github.com/duckdb/duckdb) | no flag | - |
| [duckdb-rs](https://github.com/duckdb/duckdb-rs) | no flag | - |
| [FalkorDB](https://github.com/FalkorDB/FalkorDB) | no flag | - |
| [falkordblite](https://github.com/FalkorDB/falkordblite) | no flag | - |
| [beads](https://github.com/gastownhall/beads) | no flag | - |
| [graphiti](https://github.com/getzep/graphiti) | no flag | - |
| [helix-db](https://github.com/HelixDB/helix-db) | no flag | - |
| [LightRAG](https://github.com/HKUDS/LightRAG) | no flag | - |
| [ladybug](https://github.com/LadybugDB/ladybug) | no flag | - |
| [lancedb](https://github.com/lancedb/lancedb) | no flag | - |
| [langgraph](https://github.com/langchain-ai/langgraph) | no flag | - |
| [letta](https://github.com/letta-ai/letta) | no flag | - |
| [letta-code](https://github.com/letta-ai/letta-code) | no flag | - |
| [mem0](https://github.com/mem0ai/mem0) | no flag | - |
| [memgraph](https://github.com/memgraph/memgraph) | no flag | - |
| [memvid](https://github.com/memvid/memvid) | no flag | - |
| [Neo4j community](https://github.com/neo4j/neo4j) | no flag | - |
| [hermes-agent](https://github.com/NousResearch/hermes-agent) | no flag | - |
| [postgres](https://github.com/postgres/postgres) | no flag | - |
| [PowerSync core](https://github.com/powersync-ja/powersync-sqlite-core) | no flag | - |
| [rusqlite](https://github.com/rusqlite/rusqlite) | no flag | - |
| [agensgraph](https://github.com/skaiworldwide-oss/agensgraph) | no flag | - |
| [BloodHound](https://github.com/SpecterOps/BloodHound) | no flag | - |
| [DAWGS](https://github.com/SpecterOps/DAWGS) | no flag | - |
| [sqlite-vector](https://github.com/sqliteai/sqlite-vector) | no flag | - |
| [surrealdb](https://github.com/surrealdb/surrealdb) | no flag | - |
| [claude-mem](https://github.com/thedotmack/claude-mem) | no flag | - |
| [cognee](https://github.com/topoteretes/cognee) | no flag | - |
| [sqlx](https://github.com/transact-rs/sqlx) | no flag | - |
| [turso](https://github.com/tursodatabase/turso) | no flag | - |
| [typedb](https://github.com/typedb/typedb) | no flag | - |
<!-- /table:projects-all -->

</details>

<details>
<summary>The facts behind the flags, for every project</summary>

The columns follow the rules: last commit on the default branch, last release (a GitHub release, a version tag, or a registry upload, whichever is newest), people with 5 or more commits, the top person's share of commits by people, open and closed issues, licence, downloads, and dependent packages. Stars are shown and used nowhere.

<!-- table:project-facts -->
| project | grade | created | last commit | last release | people with 5+ commits / top share | issues open / closed | licence | downloads: PyPI month / npm month / crates 90 days | dependents: npm / crates | stars |
|---|---|---|---|---|---|---|---|---|---|---|
| [sqlite-graph](https://github.com/agentflare-ai/sqlite-graph) | weak | 2025-10-08 | 2025-12-12 | 2025-11-14 | 1 / 88% | 3 / 2 | MIT | - / - / - | - / - | 290 |
| [CortexaDB](https://github.com/anaslimem/CortexaDB) | weak | 2026-02-21 | 2026-04-21 | 2026-04-16 | 1 / 99% | 0 / 1 | Apache-2.0 | 296 / - / - | - / - | 59 |
| [sqlite-vec](https://github.com/asg017/sqlite-vec) | weak | 2024-04-20 | 2026-05-18 | 2026-05-18 | 2 / 95% | 168 / 63 | Apache-2.0 | 7.4M / 7.6M / 1.8M | 1.1k / 152 | 8.3k |
| [cozo](https://github.com/cozodb/cozo) | weak | 2022-10-14 | 2024-12-04 | 2023-12-11 | 2 / 99% | 43 / 114 | MPL-2.0 | - / 2.3k / 29k | 5 / 8 | 4.2k |
| [cytosm](https://github.com/cytosm/cytosm) | weak | 2016-12-12 | 2017-10-31 | none | 3 / 42% | 7 / 2 | Apache-2.0 | - / - / - | - / - | 110 |
| [simple-graph](https://github.com/dpapathanasiou/simple-graph) | weak | 2020-12-19 | 2025-02-15 | 2023-04-16 | 1 / 99% | 1 / 13 | MIT | 338 / - / - | - / - | 1.5k |
| [GraphLite](https://github.com/GraphLite-AI/GraphLite) | weak | 2025-11-15 | 2026-01-30 | 2025-11-21 | 2 / 43% | 19 / 8 | Apache-2.0 | - / - / 85 | - / 2 | 235 |
| [selene-db](https://github.com/jscott3201/selene-db) | weak | 2026-05-07 | 2026-09-13 | 2026-09-13 | 1 / 100% | 1 / 30 | Apache-2.0 | - / - / 294 | - / 1 | 4 |
| [bighorn](https://github.com/Kineviz/bighorn) | weak | 2025-10-10 | 2026-08-07 | none | 32 / 24% | 0 / 0 | MIT | - / - / - | - / - | 136 |
| [kuzu](https://github.com/kuzudb/kuzu) | weak | 2020-09-26 | 2025-10-10 | 2025-10-10 | 32 / 24% | 307 / 1687 | MIT | 483k / 19k / 80k | - / 4 | 4.0k |
| [openCypherTranspiler](https://github.com/microsoft/openCypherTranspiler) | weak | 2019-07-22 | 2022-11-28 | none | 1 / 60% | 1 / 1 | MIT | - / - / - | - / - | 95 |
| [OpenGQL grammar](https://github.com/opengql/grammar) | weak | 2023-11-20 | 2025-06-17 | 2025-06-17 | 2 / 87% | 4 / 14 | Apache-2.0 | - / - / - | - / - | 51 |
| [minigraf](https://github.com/project-minigraf/minigraf) | weak | 2023-07-02 | 2026-11-26 | 2026-11-18 | 1 / 100% | 20 / 334 | Apache-2.0 | - / - / 2.2k | - / 0 | 230 |
| [sochdb](https://github.com/sochdb/sochdb) | weak | 2026-01-01 | 2026-09-19 | 2026-06-30 | 3 / 81% | 0 / 2 | AGPL-3.0 | 206 / - / - | - / - | 49 |
| [velr](https://github.com/velr-ai/velr) | weak | 2026-03-16 | 2026-11-15 | 2026-11-26 | 1 / 100% | 0 / 14 | non-standard | 5.8k / - / 443 | - / 1 | 24 |
| [Velr Rust driver](https://github.com/velr-ai/velr-rust-driver) | weak | 2026-01-29 | 2026-11-26 | none | 0 / 100% | 0 / 0 | MIT | - / - / - | - / - | 2 |
| [open-cypher](https://github.com/a-poor/open-cypher) | caution | 2022-07-23 | 2026-10-17 | 2026-10-17 | 1 / 100% | 0 / 18 | Apache-2.0 | - / - / 6.2k | - / 3 | 15 |
| [claude-code](https://github.com/anthropics/claude-code) | caution | 2025-02-22 | 2026-11-29 | 2026-11-25 | 21 / 26% | 15416 / 94207 | SEE LICENSE IN README.md | - / 69.5M / - | 283 / - | 158k |
| [graphqlite](https://github.com/colliery-io/graphqlite) | caution | 2025-07-19 | 2026-11-23 | 2026-11-10 | 2 / 95% | 0 / 68 | MIT | 7.2k / - / 2.3k | - / 3 | 538 |
| [`opencypher` (package)](https://crates.io/crates/opencypher) | caution | 2026-07-11 | ? | 2026-07-13 | ? / ? | ? / ? | MIT OR Apache-2.0 | - / - / 3.9k | - / 0 | ? |
| [duckpgq-extension](https://github.com/cwida/duckpgq-extension) | caution | 2023-04-05 | 2026-11-23 | 2026-11-19 | 7 / 80% | 32 / 164 | MIT | - / - / - | - / - | 517 |
| [Drasi](https://github.com/drasi-project/drasi-core) | caution | 2024-05-27 | 2026-11-16 | 2026-11-11 | 5 / 46% | 168 / 288 | Apache-2.0 | - / - / 9.8k | - / 1 | 122 |
| [DuckDB sqlite extension](https://github.com/duckdb/duckdb-sqlite) | caution | 2021-10-12 | 2026-11-24 | none | 13 / 35% | 28 / 65 | MIT | - / - / - | - / - | 299 |
| [duckdb-vss](https://github.com/duckdb/duckdb-vss) | caution | 2024-01-12 | 2026-11-25 | none | 8 / 61% | 15 / 15 | MIT | - / - / - | - / - | 272 |
| [gel](https://github.com/geldata/gel) | caution | 2017-06-29 | 2025-12-24 | 2026-09-13 | 24 / 27% | 870 / 1833 | Apache-2.0 | 14k / 12.4M / - | 8 / - | 14k |
| [clickgraph](https://github.com/genezhang/clickgraph) | caution | 2025-10-10 | 2026-11-30 | 2026-08-10 | 3 / 97% | 33 / 503 | Apache-2.0 | - / - / - | - / - | 70 |
| [engram](https://github.com/Gentleman-Programming/engram) | caution | 2026-02-16 | 2026-11-24 | 2026-11-14 | 8 / 53% | 50 / 1233 | MIT | - / - / - | - / - | 8.4k |
| [grafeo](https://github.com/GrafeoDB/grafeo) | caution | 2026-01-26 | 2026-11-23 | 2026-11-15 | 4 / 96% | 103 / 226 | Apache-2.0 | 16k / 2.2k / 19k | 1 / 5 | 867 |
| [agentdb](https://github.com/hvrcharon1/agentdb) | caution | 2026-05-20 | 2026-07-09 | 2026-07-08 | 1 / 100% | 0 / 14 | custom (AgentDB Licensing) | - / - / - | - / - | 2 |
| [cypher-to-sql](https://github.com/joeferner/cypher-to-sql) | caution | 2026-11-12 | 2026-11-16 | 2026-11-16 | 1 / 100% | 5 / 71 | MIT | - / 1.1k / - | 0 / - | 0 |
| [LadybugDB extensions](https://github.com/LadybugDB/extensions) | caution | 2026-03-08 | 2026-11-22 | none | 17 / 29% | 6 / 20 | MIT | - / - / - | - / - | 7 |
| [LadybugDB docs](https://github.com/LadybugDB/ladybug-docs) | caution | 2025-10-17 | 2026-11-25 | none | 14 / 34% | 3 / 7 | CC-BY-SA-4.0 | - / - / - | - / - | 3 |
| [pg_ladybug](https://github.com/LadybugDB/pg_ladybug) | caution | 2026-07-25 | 2026-10-01 | 2026-10-01 | 1 / 100% | 4 / 2 | PostgreSQL | - / - / - | - / - | 8 |
| [langmem](https://github.com/langchain-ai/langmem) | caution | 2025-01-21 | 2026-11-16 | 2025-10-27 | 4 / 49% | 60 / 34 | MIT | 845k / - / - | - / - | 1.8k |
| [cortexdb](https://github.com/liliang-cn/cortexdb) | caution | 2025-08-07 | 2026-11-30 | 2026-11-30 | 3 / 88% | 2 / 78 | MIT | - / - / - | - / - | 536 |
| [cyphersql](https://github.com/MahmoudHassanen99/cyphersql) | caution | 2026-11-24 | 2026-11-24 | 2026-11-24 | 1 / 100% | 0 / 0 | Apache-2.0 | - / - / - | - / - | 1 |
| [mempalace](https://github.com/MemPalace/mempalace) | caution | 2026-04-05 | 2026-11-26 | 2026-11-12 | 34 / 61% | 379 / 609 | MIT | 70k / - / - | - / - | 61k |
| [codex](https://github.com/openai/codex) | caution | 2025-04-13 | 2026-11-30 | 2026-11-27 | 194 / 15% | 28765 / 14272 | Apache-2.0 | - / 113.6M / - | 308 / - | 137k |
| [openclaw](https://github.com/openclaw/openclaw) | caution | 2025-11-24 | 2026-11-30 | 2026-11-29 | 377 / 58% | 5449 / 61115 | MIT | - / 12.7M / - | 133 / - | 395k |
| [morpheus](https://github.com/opencypher/morpheus) | caution | 2016-08-02 | 2026-01-14 | 2019-06-03 | 12 / 24% | 25 / 303 | Apache-2.0 | - / - / - | - / - | 351 |
| [openCypher](https://github.com/opencypher/openCypher) | caution | 2015-02-06 | 2026-03-20 | 2026-03-20 | 1 / 100% | 41 / 125 | Apache-2.0 | - / - / - | - / - | 1.0k |
| [frogql](https://github.com/pleiad/frogql) | caution | 2026-04-01 | 2026-11-15 | 2026-10-25 | 4 / 74% | 14 / 11 | MIT | - / - / 266 | - / 0 | 16 |
| [ryugraph](https://github.com/predictable-labs/ryugraph) | caution | 2025-10-13 | 2025-12-06 | 2025-12-06 | 34 / 24% | 13 / 5 | MIT | - / - / - | - / - | 149 |
| [relate](https://github.com/relatedb/relate) | caution | 2026-11-04 | 2026-11-30 | 2026-11-27 | 4 / 80% | 9 / 28 | Apache-2.0 | 18k / - / - | - / - | 515 |
| [apsw](https://github.com/rogerbinns/apsw) | caution | 2013-12-29 | 2026-11-23 | 2026-10-19 | 1 / 100% | 29 / 502 | custom (APSW licence) | 2.6M / - / - | - / - | 958 |
| [Uni](https://github.com/rustic-ai/uni-db) | caution | 2026-01-19 | 2026-11-24 | 2026-11-24 | 1 / 100% | 13 / 205 | Apache-2.0 | 1.4k / - / 1.5k | - / 6 | 61 |
| [mnestic](https://github.com/shuruheel/mnestic) | caution | 2026-05-30 | 2026-11-29 | 2026-11-22 | 3 / 79% | 10 / 6 | MPL-2.0 | - / - / 1.4k | - / 0 | 63 |
| [sqlite-chronicle](https://github.com/simonw/sqlite-chronicle) | caution | 2023-09-11 | 2026-06-16 | 2026-02-15 | 1 / 100% | 2 / 17 | Apache-2.0 | 140 / - / - | - / - | 57 |
| [decypher](https://github.com/sunsided/decypher) | caution | 2026-05-04 | 2026-11-27 | 2026-11-27 | 2 / 90% | 0 / 75 | Apache-2.0 | - / - / 5.8k | - / 2 | 2 |
| [litefs](https://github.com/superfly/litefs) | caution | 2022-04-21 | 2026-10-30 | 2025-04-22 | 2 / 91% | 61 / 103 | Apache-2.0 | - / - / - | - / - | 4.9k |
| [qmd](https://github.com/tobi/qmd) | caution | 2025-12-08 | 2026-11-20 | 2026-11-18 | 7 / 71% | 141 / 335 | MIT | - / 310k / - | 31 / - | 32k |
| [libsql](https://github.com/tursodatabase/libsql) | caution | 2022-09-29 | 2026-11-07 | 2026-10-13 | 29 / 33% | 428 / 231 | MIT | - / 24.5M / 844k | 809 / 155 | 17k |
| [hindsight](https://github.com/vectorize-io/hindsight) | caution | 2025-10-30 | 2026-11-27 | 2026-11-27 | 24 / 60% | 160 / 2044 | MIT | 52k / - / - | - / - | 64k |
| [Vela's Kuzu fork](https://github.com/Vela-Engineering/kuzu) | caution | 2026-02-13 | 2026-06-14 | 2026-06-14 | 33 / 24% | 0 / 0 | MIT | - / - / - | - / - | 53 |
| [cr-sqlite](https://github.com/vlcn-io/cr-sqlite) | caution | 2022-07-24 | 2026-08-10 | 2024-01-17 | 4 / 97% | 48 / 96 | MIT | - / - / - | - / - | 3.8k |
| [cypher-sql-go](https://github.com/vmikhailov/cypher-sql-go) | caution | 2026-09-30 | 2026-11-24 | 2026-11-24 | 1 / 100% | 0 / 0 | MIT | - / - / - | - / - | 2 |
| [age](https://github.com/apache/age) | no flag | 2020-07-01 | 2026-11-23 | 2026-09-19 | 21 / 33% | 244 / 706 | Apache-2.0 | - / - / - | - / - | 5.0k |
| [arcadedb](https://github.com/ArcadeData/arcadedb) | no flag | 2021-08-16 | 2026-11-29 | 2026-11-04 | 15 / 74% | 300 / 6328 | Apache-2.0 | - / - / - | - / - | 1.3k |
| [litestream](https://github.com/benbjohnson/litestream) | no flag | 2020-10-06 | 2026-11-28 | 2026-11-03 | 5 / 45% | 59 / 636 | Apache-2.0 | - / - / - | - / - | 15k |
| [chroma](https://github.com/chroma-core/chroma) | no flag | 2022-10-05 | 2026-11-28 | 2026-10-22 | 34 / 15% | 386 / 1352 | Apache-2.0 | 7.8M / 1.2M / - | 212 / - | 30k |
| [dgraph](https://github.com/dgraph-io/dgraph) | no flag | 2015-08-25 | 2026-11-20 | 2026-10-22 | 64 / 19% | 64 / 2597 | Apache-2.0 | - / - / - | - / - | 22k |
| [diesel](https://github.com/diesel-rs/diesel) | no flag | 2015-08-29 | 2026-11-27 | 2026-11-13 | 140 / 37% | 115 / 1622 | Apache-2.0 | - / - / 13.6M | - / 695 | 14k |
| [dolt](https://github.com/dolthub/dolt) | no flag | 2019-07-24 | 2026-11-25 | 2026-11-25 | 55 / 18% | 641 / 2875 | Apache-2.0 | - / - / - | - / - | 25k |
| [duckdb](https://github.com/duckdb/duckdb) | no flag | 2018-06-26 | 2026-11-29 | 2026-11-24 | 304 / 32% | 735 / 7613 | MIT | 89.9M / 16.0M / - | 348 / - | 44k |
| [duckdb-rs](https://github.com/duckdb/duckdb-rs) | no flag | 2021-06-07 | 2026-11-26 | 2026-11-20 | 9 / 62% | 21 / 264 | MIT | - / - / 3.0M | - / 297 | 994 |
| [FalkorDB](https://github.com/FalkorDB/FalkorDB) | no flag | 2023-07-20 | 2026-11-26 | 2026-11-26 | 20 / 26% | 702 / 1488 | SSPL-1.0 OR AGPL-3.0 | 1.2M / - / - | - / - | 11k |
| [falkordblite](https://github.com/FalkorDB/falkordblite) | no flag | 2025-10-12 | 2026-11-29 | 2026-11-29 | 5 / 51% | 9 / 26 | custom (FalkorDBLite licence) | 183k / 8.4k / - | 4 / - | 63 |
| [beads](https://github.com/gastownhall/beads) | no flag | 2025-10-12 | 2026-11-28 | 2026-11-20 | 79 / 54% | 1068 / 1962 | MIT | - / 49k / - | 1 / - | 29k |
| [graphiti](https://github.com/getzep/graphiti) | no flag | 2024-08-08 | 2026-11-27 | 2026-11-24 | 9 / 41% | 278 / 407 | Apache-2.0 | 889k / - / - | - / - | 33k |
| [helix-db](https://github.com/HelixDB/helix-db) | no flag | 2024-11-23 | 2026-11-26 | 2026-11-11 | 17 / 77% | 5 / 449 | Apache-2.0 | - / - / 8.2k | - / 2 | 6.3k |
| [LightRAG](https://github.com/HKUDS/LightRAG) | no flag | 2024-10-02 | 2026-11-29 | 2026-11-23 | 91 / 71% | 209 / 1541 | MIT | 167k / - / - | - / - | 41k |
| [ladybug](https://github.com/LadybugDB/ladybug) | no flag | 2025-10-07 | 2026-11-29 | 2026-11-29 | 51 / 18% | 155 / 502 | MIT | 479k / 282k / 811k | 30 / 19 | 2.0k |
| [lancedb](https://github.com/lancedb/lancedb) | no flag | 2023-02-28 | 2026-11-28 | 2026-11-27 | 47 / 12% | 487 / 1154 | Apache-2.0 | 6.0M / 2.2M / 1.6M | 464 / 107 | 12k |
| [langgraph](https://github.com/langchain-ai/langgraph) | no flag | 2023-08-09 | 2026-11-25 | 2026-11-25 | 53 / 16% | 378 / 1442 | MIT | 59.2M / - / - | - / - | 46k |
| [letta](https://github.com/letta-ai/letta) | no flag | 2023-10-11 | 2026-10-18 | 2026-10-12 | 34 / 27% | 1 / 1303 | Apache-2.0 | 8.5k / - / - | - / - | 26k |
| [letta-code](https://github.com/letta-ai/letta-code) | no flag | 2025-10-25 | 2026-11-30 | 2026-11-29 | 18 / 42% | 226 / 509 | Apache-2.0 | - / 277k / - | 3 / - | 3.9k |
| [mem0](https://github.com/mem0ai/mem0) | no flag | 2023-06-20 | 2026-11-27 | 2026-09-25 | 47 / 17% | 551 / 1894 | Apache-2.0 | 2.2M / 1.0M / - | 69 / - | 70k |
| [memgraph](https://github.com/memgraph/memgraph) | no flag | 2020-09-21 | 2026-11-23 | 2026-10-21 | 37 / 12% | 765 / 869 | BSL-1.1 and Memgraph Enterprise License | - / - / - | - / - | 4.7k |
| [memvid](https://github.com/memvid/memvid) | no flag | 2025-05-27 | 2026-07-14 | 2026-05-27 | 8 / 26% | 18 / 86 | Apache-2.0 | 1.5k / 35k / 21k | 16 / 4 | 17k |
| [Neo4j community](https://github.com/neo4j/neo4j) | no flag | 2012-11-12 | 2026-10-20 | 2026-11-23 | 178 / 13% | 237 / 3864 | GPL-3.0 | 14.9M / - / - | - / - | 18k |
| [hermes-agent](https://github.com/NousResearch/hermes-agent) | no flag | 2025-07-22 | 2026-11-29 | 2026-11-29 | 397 / 47% | 20035 / 22553 | MIT | - / - / - | - / - | 267k |
| [postgres](https://github.com/postgres/postgres) | no flag | 2010-09-21 | 2026-11-29 | 2026-11-16 | 40 / 27% | 0 / 0 | PostgreSQL | - / - / - | - / - | 23k |
| [PowerSync core](https://github.com/powersync-ja/powersync-sqlite-core) | no flag | 2023-08-29 | 2026-11-13 | 2026-10-16 | 3 / 63% | 2 / 37 | Apache-2.0 | - / - / - | - / - | 48 |
| [rusqlite](https://github.com/rusqlite/rusqlite) | no flag | 2014-11-04 | 2026-11-26 | 2026-11-15 | 20 / 66% | 143 / 499 | MIT | - / - / 70.9M | - / 6.5k | 4.6k |
| [agensgraph](https://github.com/skaiworldwide-oss/agensgraph) | no flag | 2016-04-29 | 2026-10-29 | 2026-10-28 | 50 / 28% | 155 / 200 | Apache-2.0 | - / - / - | - / - | 1.5k |
| [BloodHound](https://github.com/SpecterOps/BloodHound) | no flag | 2023-08-03 | 2026-11-26 | 2026-11-19 | 62 / 7% | 71 / 223 | Apache-2.0 | - / - / - | - / - | 3.6k |
| [DAWGS](https://github.com/SpecterOps/DAWGS) | no flag | 2025-06-12 | 2026-11-23 | 2026-11-17 | 12 / 45% | 0 / 1 | MIT | - / - / - | - / - | 24 |
| [sqlite-vector](https://github.com/sqliteai/sqlite-vector) | no flag | 2025-04-07 | 2026-11-01 | 2026-11-01 | 4 / 47% | 3 / 32 | Apache-2.0 | 14k / 10k / - | 5 / - | 1.2k |
| [surrealdb](https://github.com/surrealdb/surrealdb) | no flag | 2021-12-09 | 2026-11-17 | 2026-11-09 | 27 / 46% | 355 / 2416 | BSL-1.1 | 155k / 274k / 621k | 93 / 184 | 33k |
| [claude-mem](https://github.com/thedotmack/claude-mem) | no flag | 2025-08-31 | 2026-11-30 | 2026-11-30 | 49 / 59% | 58 / 2515 | Apache-2.0 | - / 508k / - | 3 / - | 121k |
| [cognee](https://github.com/topoteretes/cognee) | no flag | 2023-08-16 | 2026-11-28 | 2026-11-28 | 67 / 28% | 757 / 1030 | Apache-2.0 | 210k / - / - | - / - | 34k |
| [sqlx](https://github.com/transact-rs/sqlx) | no flag | 2019-12-28 | 2026-11-25 | 2026-11-18 | 55 / 37% | 706 / 1514 | Apache-2.0 | - / - / 63.2M | - / 4.5k | 18k |
| [turso](https://github.com/tursodatabase/turso) | no flag | 2023-08-26 | 2026-11-29 | 2026-11-20 | 134 / 23% | 1553 / 2797 | MIT | 37k / 497k / 1.0M | 48 / 113 | 25k |
| [typedb](https://github.com/typedb/typedb) | no flag | 2016-07-11 | 2026-11-23 | 2026-11-27 | 26 / 16% | 290 / 2317 | MPL-2.0 | 43k / - / - | - / - | 4.5k |
<!-- /table:project-facts -->

</details>

<details>
<summary>Registry packages that were left out or missing</summary>

A package counts for a project only if its registry entry links back to the repository, or the repository's README has an install line for it. Packages with a status of 404 are not published.

<!-- table:packages -->
| package | project | treatment |
|---|---|---|
| crates:clickgraph | genezhang/clickgraph | not on the registry (status 404) |
| crates:cypher-to-sql | joeferner/cypher-to-sql | not on the registry (status 404) |
| crates:sqlx | transact-rs/sqlx | counted: the project's README names it in an install line |
| npm:chromadb | chroma-core/chroma | counted: the project's README names it in an install line |
| npm:graphqlite | colliery-io/graphqlite | left out: its registry entry does not link back and the README has no install line for it |
| pypi:clickgraph | genezhang/clickgraph | not on the registry (status 404) |
| pypi:hindsight-api | vectorize-io/hindsight | counted: the project's README names it in an install line |
| pypi:langmem | langchain-ai/langmem | counted: the project's README names it in an install line |
| pypi:libsql | tursodatabase/libsql | left out: its registry entry does not link back and the README has no install line for it |
| pypi:mem0ai | mem0ai/mem0 | counted: the project's README names it in an install line |
| pypi:pycozo | cozodb/cozo | left out: its registry entry does not link back and the README has no install line for it |
| pypi:sqlite-vec | asg017/sqlite-vec | counted: the project's README names it in an install line |
<!-- /table:packages -->

</details>

### Papers

<!-- table:papers -->
| paper | grade | venue | flags besides `not-reproduced` |
|---|---|---|---|
| [Graphiti (PLDI 2025, a query verifier, not Zep's Graphiti)](https://arxiv.org/abs/2504.03182) | caution | Proceedings of the ACM on Programming Languages | `no-code`, `too-new` |
| [Raqlet](https://arxiv.org/abs/2508.03978) | caution | CIDR 2026 | `no-code`, `too-new` |
| [Cytosm](https://event.cwi.nl/grades/2017/04-Steer.pdf) | caution | GRADES 2017 (workshop) | `light-review`, `few-citations` |
| [Worst-case optimal joins in Umbra](https://www.vldb.org/pvldb/vol13/p1891-freitag.pdf) | caution | PVLDB 2020 | `no-code` |
| [Querying graph-structured relations (tutorial)](https://www.vldb.org/pvldb/vol15/p3762-mhedhbi.pdf) | caution | PVLDB 2022 (tutorial) | `light-review`, `no-code`, `few-citations` |
<!-- /table:papers -->

<details>
<summary>The facts behind the paper flags</summary>

<!-- table:paper-facts -->
| paper | year | citations: Semantic Scholar / OpenAlex | venue evidence | code | reproduced or re-measured by |
|---|---|---|---|---|---|
| [Graphiti (PLDI 2025, a query verifier, not Zep's Graphiti)](https://arxiv.org/abs/2504.03182) | 2025 | 8 / 9 | record: 44 pages, 23 figures, 5 tables, PLDI 2025; OpenAlex: Proceedings of the ACM on Programming La; Semantic Scholar: Proc. ACM Program. Lang. | not found | not found |
| [Raqlet](https://arxiv.org/abs/2508.03978) | 2025 | 1 / ? | Semantic Scholar: Conference on Innovative Data Systems Re | not found | not found |
| [Cytosm](https://event.cwi.nl/grades/2017/04-Steer.pdf) | 2017 | 21 / 23 | Semantic Scholar: GRADES@SIGMOD/PODS | [code](https://github.com/cytosm/cytosm) | not found |
| [Worst-case optimal joins in Umbra](https://www.vldb.org/pvldb/vol13/p1891-freitag.pdf) | 2020 | 90 / 116 | OpenAlex: Proceedings of the VLDB Endowment; Semantic Scholar: Proceedings of the VLDB Endowment | not found | not found |
| [Querying graph-structured relations (tutorial)](https://www.vldb.org/pvldb/vol15/p3762-mhedhbi.pdf) | 2022 | 14 / 13 | OpenAlex: Proceedings of the VLDB Endowment; Semantic Scholar: Proceedings of the VLDB Endowment | not found | not found |
<!-- /table:paper-facts -->

</details>

### User quotations

<!-- table:quote-counts -->
32 of 32 quotations in the notes that cite a thread or forum post were found there, in 30 threads.
<!-- /table:quote-counts -->

A quotation that sits in a document or a README rather than the thread is marked "linked page". People in thread counts everyone who posted, bots excluded. These are single voices (see the rules): they show that a need exists, not its size.

<details>
<summary>Every quotation, the thread, and its state</summary>

<!-- table:quotes -->
| note and line | quotation | thread | text found | state, people in thread |
|---|---|---|---|---|
| landscape.md:98 | "A personal agent running on a laptop shouldn't need Docker or a database server" | [getzep/graphiti#1240](https://github.com/getzep/graphiti/issues/1240) | yes, opening post or title | open, 4 people |
| landscape.md:99 | "Embedded, local-first Graphiti applications currently need a separate graph service" | [getzep/graphiti#2158](https://github.com/getzep/graphiti/issues/2158) | yes, opening post or title | closed, 4 people |
| landscape.md:100 | "ChromaDB's local PersistentClient is fundamentally single-process" | [MemPalace/mempalace#1963](https://github.com/MemPalace/mempalace/issues/1963) | yes, opening post or title | open, 9 people |
| landscape.md:101 | "a semantic search that is silently degraded" | [thedotmack/claude-mem#3610](https://github.com/thedotmack/claude-mem/issues/3610) | yes, opening post or title | open, 6 people |
| landscape.md:102 | "Kuzu worker crash leaves orphaned database lock" | [topoteretes/cognee#3708](https://github.com/topoteretes/cognee/issues/3708) | yes, opening post or title | closed, 1 people |
| landscape.md:103 | "The embeddings of deleted items persist in the database indefinitely." | [langchain-ai/langgraph#8757](https://github.com/langchain-ai/langgraph/issues/8757) | yes, opening post or title | open, 7 people |
| landscape.md:104 | "can partially persist changes when a later operation in the same batch raises" | [langchain-ai/langgraph#8590](https://github.com/langchain-ai/langgraph/issues/8590) | yes, opening post or title | open, 7 people |
| landscape.md:105 | "it cannot express relationships between memories" | [NousResearch/hermes-agent#346](https://github.com/NousResearch/hermes-agent/issues/346) | yes, opening post or title | closed, 5 people |
| landscape.md:106 | "contradictory memories accumulate over time instead of the newer fact superseding the olde" | [mem0ai/mem0#4956](https://github.com/mem0ai/mem0/issues/4956) | yes, opening post or title | open, 11 people |
| landscape.md:107 | "LLM inference expenses are pretty high" | [getzep/graphiti#467](https://github.com/getzep/graphiti/issues/467) | yes, opening post or title | closed, 3 people |
| landscape.md:108 | "Database grows unbounded" | [thedotmack/claude-mem#2793](https://github.com/thedotmack/claude-mem/issues/2793) | yes, opening post or title | closed, 5 people |
| landscape.md:109 | "tables have no retention policy" | [openclaw/openclaw#114612](https://github.com/openclaw/openclaw/issues/114612) | yes, opening post or title | closed, 14 people |
| landscape.md:110 | "MEMORY.md silently truncated when over size limit" | [anthropics/claude-code#99403](https://github.com/anthropics/claude-code/issues/99403) | yes, opening post or title | open, 5 people |
| landscape.md:223 | "Is cozo still being maintained?" | [cozodb/cozo#301](https://github.com/cozodb/cozo/issues/301) | yes, opening post or title | open, 12 people |
| engine-prior-work.md:82 | "is therefore incorrect, not merely faster" | [linked page](https://github.com/apache/age/blob/master/src/backend/utils/adt/age_vle.c) | yes, linked page, not the thread | - |
| engine-prior-work.md:94 | "Kuzu is working on something new!" | [linked page](https://github.com/kuzudb/kuzu) | yes, linked page, not the thread | - |
| engine-prior-work.md:191 | "we use some more complex Cypher-Queries, which do not (yet) work with postgres" | [SpecterOps/BloodHound#2415](https://github.com/SpecterOps/BloodHound/issues/2415) | yes, comment | open, 3 people |
| engine-prior-work.md:192 | "It works very slowly. Do you have any idea how to debug this?" | [apache/age#195](https://github.com/apache/age/issues/195) | yes, opening post or title | closed, 5 people |
| engine-prior-work.md:193 | "Could I put a unique constraint on property" | [forum 45756024](https://news.ycombinator.com/item?id=45756024) | yes, forum post | - |
| engine-prior-work.md:194 | "unconvinced that an embedded graph database is solving the right problem for most" | [forum 46167399](https://news.ycombinator.com/item?id=46167399) | yes, forum post | - |
| graph-first-use.md:92 | "Creating vertices and edges with Cypher will automatically make these tables" | [linked page](https://age.apache.org/age-manual/master/intro/graphs.html) | yes, linked page, not the thread | - |
| graph-first-use.md:96 | "users migrating from GQL or Neo4j" | [linked page](https://github.com/LadybugDB/ladybug-docs/blob/main/src/content/docs/cypher/data-definition/create-graph.md) | yes, linked page, not the thread | - |
| graph-first-use.md:118 | "CREATE (:Label1:Label2) not working" | [apache/age#234](https://github.com/apache/age/issues/234) | yes, opening post or title | open, 2 people |
| graph-first-use.md:119 | "an early design decision to not explicitly allow multiple labels" | [apache/age#234](https://github.com/apache/age/issues/234) | yes, comment | open, 2 people |
| graph-first-use.md:120 | "We hit this in production" | [apache/age#2465](https://github.com/apache/age/issues/2465) | yes, opening post or title | open, 1 people |
| graph-first-use.md:121 | "We're currently blocked by the segfault on GENERATED ALWAYS columns" | [apache/age#2450](https://github.com/apache/age/issues/2450) | yes, comment | closed, 4 people |
| graph-first-use.md:123 | "With graph databases, though, the concept of schema is not as relevant." | [kuzudb/kuzu#3488](https://github.com/kuzudb/kuzu/issues/3488) | yes, comment | closed, 4 people |
| graph-first-use.md:124 | "we are very explicit that graphs in Kuzu have schema" | [kuzudb/kuzu#3488](https://github.com/kuzudb/kuzu/issues/3488) | yes, comment | closed, 4 people |
| graph-first-use.md:125 | "I found it a very elegant way of modelling data" | [kuzudb/kuzu#3117](https://github.com/kuzudb/kuzu/issues/3117) | yes, comment | open, 6 people |
| graph-first-use.md:126 | "Users coming from Neo4j may assume standard Cypher semantics" | [LadybugDB/ladybug#593](https://github.com/LadybugDB/ladybug/issues/593) | yes, opening post or title | closed, 2 people |
| graph-first-use.md:127 | "an ANY graph's schema is runtime-only" | [LadybugDB/ladybug#712](https://github.com/LadybugDB/ladybug/issues/712) | yes, comment | open, 2 people |
| graph-first-use.md:128 | "This causes all other signatures to be silently discarded" | [getzep/graphiti#1181](https://github.com/getzep/graphiti/issues/1181) | yes, opening post or title | open, 3 people |
<!-- /table:quotes -->

</details>

### Other web pages

<!-- table:web -->
| class | pages | answered 200 | sites |
|---|---|---|---|
| official documentation, tracker, or mailing list | 42 | 42 | age.apache.org, code.claude.com, colliery-io.github.io, developers.sap.com, doc.rust-lang.org, docs.cloud.google.com, docs.dgraph.io, docs.falkordb.com, docs.helix-db.com, docs.ladybugdb.com, docs.letta.com, docs.openclaw.ai, docs.oracle.com, docs.puppygraph.com, docs.turso.tech, duckpgq.org, hermes-agent.nousresearch.com, issues.apache.org, learn.chatgpt.com, learn.microsoft.com, litestream.io, memgraph.com, neo4j.com, sqlite.org, surrealdb.com, typedb.com, www.postgresql.org |
| own-claim: vendor or project blog, announcement, or press release | 9 | 9 | blog.ladybugdb.com, duckdb.org, neo4j.com, redis.io, www.aboutamazon.com, www.geldata.com, www.postgresql.org, www.prnewswire.com |
| package registry | 14 | 14 | crates.io, pypi.org |
| paper (judged in the paper table) | 3 | 3 | event.cwi.nl, www.vldb.org |
| single-voice: press or forum | 4 | 4 | betakit.com, news.ycombinator.com |
<!-- /table:web -->

<!-- table:web-failed -->
Every page answered.
<!-- /table:web-failed -->

Products with no public source (Oracle, Spanner Graph, SAP HANA, SQL Server graph tables, PuppyGraph, Neo4j Virtual Graph, Microsoft Fabric, BigQuery) were not graded. Their documentation says what the product does. Any figure about how well it works is the vendor's own claim.

### Limits

- Contributor counts are GitHub's list of commits linked to an account. Commits made with an unlinked email are missing, so a project can look more concentrated than it is. Bots and AI assistant accounts are left out.
- Downloads include CI runs, mirrors, and installs as a dependency of a popular tool. PyPI counts come from pypistats.org, a third-party service and not PyPI. Only crates.io and npm show dependent packages. A high count clears nothing.
- A project with several repositories or packages is judged by the one repository the note links.
- GitHub activity covers the default branch. A project that works on another branch can look quiet.
- For papers, the venue comes from the arXiv record, OpenAlex, and Semantic Scholar. DBLP answered with an anti-bot page and I did not use it or work around it. Citation counts differ between the two indexes; the larger one is used. Industrial-track papers count as reviewed.
- Independent reproduction: I searched the papers that cite each paper for titles with words such as reproduce, revisit, and benchmark, and read search results for papers that carry a recommendation. I did not read the candidates (a few survey and benchmark papers cite some of the five), so I count no reproduction. The candidate lists are in [`papers.json`](experiments/credibility/results/papers.json).
- Everything was fetched once, at the time stated at the top. Counts change daily.

## Conclusions that rest on a flagged source

Each row is a conclusion or recommendation in the five notes whose source is flagged, or is a claim the project makes about itself. The letters are mine (H landscape, E engine prior work, G graph first use, S storage designs, P paths checked). "Use" is one of the four kinds in the rules. Nothing here is decided.

<!-- table:conclusions -->
| # | conclusion or recommendation (where, use) | rests on | what would confirm it |
|---|---|---|---|
| H1 | Nothing found does Cypher over the application's own SQLite tables, on its connection and inside its transaction, with writes (landscape and engine notes, answers, absence) | [LadybugDB extensions](https://github.com/LadybugDB/extensions): caution (young, old-release)<br>[velr](https://github.com/velr-ai/velr): weak (one-person, young, closed-source)<br>[graphqlite](https://github.com/colliery-io/graphqlite): caution (one-person, young)<br>[cypher-to-sql](https://github.com/joeferner/cypher-to-sql): caution (one-person, young) | Run LadybugDB's SQLite extension and Velr on a database with an open write transaction; search again before the first release |
| H2 | Make `humemdb-cypher` over plain SQLite the first release and change the promise to that gap (landscape, answer and #8 row, absence) | [user quotations](https://github.com/humemai/humemdb/blob/main/docs/research/credibility.md#user-quotations): single-voice: they show that a need exists, not its size | The note's own condition: three schemas or users from outside the project who want the Cypher path |
| H3 | LadybugDB is the most downloaded maintained embedded graph database found, so it is a close competitor (landscape, closest three, figure) | [ladybug](https://github.com/LadybugDB/ladybug): no flag (none)<br>[registry download counts](https://github.com/humemai/humemdb/blob/main/docs/research/credibility.md#limits): include CI, mirrors, and dependency installs | A count that separates direct installs from dependency installs, such as dependent projects that import it |
| H4 | Velr has the same shape: embedded, Rust, SQLite file, openCypher, vectors, and BM25 (landscape, alternatives, figure) | [velr](https://github.com/velr-ai/velr): weak (one-person, young, closed-source) | Install the published package and run the four tests; its engine cannot be read |
| H5 | Relate went from a new repository to a Graphiti backend within a month, so each part has a faster owner (landscape, case against, design) | [relate](https://github.com/relatedb/relate): caution (young)<br>[graphiti](https://github.com/getzep/graphiti): no flag (none) | Look again after three months: releases, people, and whether the Graphiti driver stays |
| H6 | Add Node to the plan if agent developers come first, since claude-mem, qmd, and Mem0 have large npm downloads (landscape, bindings row, figure) | [claude-mem](https://github.com/thedotmack/claude-mem): no flag (none)<br>[qmd](https://github.com/tobi/qmd): caution (young)<br>[mem0](https://github.com/mem0ai/mem0): no flag (none)<br>[registry download counts](https://github.com/humemai/humemdb/blob/main/docs/research/credibility.md#limits): include CI, mirrors, and dependency installs | Ask the first users which language they call from |
| H7 | Keep `vec1` first and do not build an index for the first release (landscape, vectors row; vector note, depend) | [SQLite vec1](https://sqlite.org/vec1.html): caution (version 0.8, developed outside GitHub, activity and use not measured) | A released 1.0 or a stated stability promise, and the filtered search and flush tests on the version shipped |
| H8 | Compare with hand-written SQL, LadybugDB over attached SQLite, and GraphQLite (landscape, benchmarks row, depend) | [ladybug](https://github.com/LadybugDB/ladybug): no flag (none)<br>[graphqlite](https://github.com/colliery-io/graphqlite): caution (one-person, young) | Pin the versions and read results with each project's flags beside them |
| H9 | The pain one file removes is mostly the second store or process, and SQLite with an extension removes it today (landscape, user reports, figure) | [user quotations](https://github.com/humemai/humemdb/blob/main/docs/research/credibility.md#user-quotations): single-voice: they show that a need exists, not its size<br>[sqlite-vec](https://github.com/asg017/sqlite-vec): weak (one-person, quiet, backlog) | Several unrelated people saying it; a run of the cited cases on plain SQLite |
| E1 | Add an explicit binding stage between parser and plan (engine note, change 1, design) | [clickgraph](https://github.com/genezhang/clickgraph): caution (one-person) | The property tests of change 3 on a small planner prototype; the design is ClickGraph's proposal, not its shipped code |
| E2 | Keep `decypher` behind the `syntax` module (engine note, change 2, depend) | [decypher](https://github.com/sunsided/decypher): caution (one-person, young) | The repository's own harness on each upgrade, and a second maintainer or a plan to fork |
| E3 | Compare with Neo4j and never report a TCK count alone, because one translator passes its read scenarios and still gets 94 corpus queries wrong (engine note, change 3 and case against, figure) | [clickgraph](https://github.com/genezhang/clickgraph): caution (one-person) | Rerun its differential corpus against a pinned Neo4j |
| E4 | Adopt start-node seeding for variable length (engine note, change 4, design) | [cypher-to-sql](https://github.com/joeferner/cypher-to-sql): caution (one-person, young)<br>[this repository's own runs](https://github.com/humemai/humemdb/tree/main/docs/research/experiments): own measurement, one machine, not reproduced by others | Measure seeding in `experiments/paths` against the unseeded form |
| E5 | Ask for DuckDB 2.0 only where recursion speed matters (engine note, change 4, figure) | [DuckDB blog on recursive CTEs](https://duckdb.org/2026/08/25/how-duckdb-runs-recursive-ctes-faster): own-claim<br>[this repository's own runs](https://github.com/humemai/humemdb/tree/main/docs/research/experiments): own measurement, one machine, not reproduced by others | The paths check extended to larger graphs on DuckDB 1.5 and 2.0 |
| E6 | Expect `MERGE` to be the slow statement (12 to 140 times slower than two graph databases in one project's benchmark) (engine note, change 6, figure) | [cypher-to-sql](https://github.com/joeferner/cypher-to-sql): caution (one-person, young) | Measure `MERGE` on SQLite here |
| E7 | No SQL/PGQ renderer now: PostgreSQL removed the feature and DuckPGQ's default differs from Cypher (engine note, change 7, design) | [PostgreSQL revert commit](https://github.com/postgres/postgres/commit/b1f106c80cbeb18d3a0219994d98a51a6eca8ede): no flag: primary source<br>[duckpgq-extension](https://github.com/cwida/duckpgq-extension): caution (one-person) | A user who asks, or PostgreSQL bringing the feature back |
| E8 | Use ClickGraph's table layouts as a checklist for the mapping format (engine note, change 9, design) | [clickgraph](https://github.com/genezhang/clickgraph): caution (one-person) | The layouts found in the first users' schemas |
| E9 | Keep triggers and a random token, and measure a one-row-per-key table (engine note, change 10, design) | [sqlite-chronicle](https://github.com/simonw/sqlite-chronicle): caution (one-person, little-use)<br>[LadybugDB extensions](https://github.com/LadybugDB/extensions): caution (young, old-release)<br>[litestream](https://github.com/benbjohnson/litestream): no flag (none) | The fault cases the note lists, run here |
| E10 | Re-export `rusqlite`, and tell sqlx users to use 0.9.1 or newer (engine note, change 11, depend) | [rusqlite](https://github.com/rusqlite/rusqlite): no flag (none)<br>[sqlx](https://github.com/transact-rs/sqlx): no flag (none) | The proposed CI job that resolves both |
| E11 | No user was found who asks for Cypher over their own SQLite tables (engine note, users, absence) | [user quotations](https://github.com/humemai/humemdb/blob/main/docs/research/credibility.md#user-quotations): single-voice: they show that a need exists, not its size | A search of forums and chat servers, and a direct question to prospective users |
| G1 | A person who only wants a graph database is already served by LadybugDB or GraphQLite, and the open graph should stop if they do the same beside SQLite (graph-first note, answer and recommendation, depend) | [ladybug](https://github.com/LadybugDB/ladybug): no flag (none)<br>[graphqlite](https://github.com/colliery-io/graphqlite): caution (one-person, young) | Run the note's workload on both, beside a plain SQLite file |
| G2 | Do not turn a new label into a new table on write (graph-first note, designs, design) | [age](https://github.com/apache/age): no flag (none)<br>[user quotations](https://github.com/humemai/humemdb/blob/main/docs/research/credibility.md#user-quotations): single-voice: they show that a need exists, not its size<br>[this repository's own runs](https://github.com/humemai/humemdb/tree/main/docs/research/experiments): own measurement, one machine, not reproduced by others | Already tried in the storage designs note on SQLite |
| G3 | Add generic tables as a second source; a framework often keeps one fixed relationship type (graph-first note, recommendation, design) | [graphiti](https://github.com/getzep/graphiti): no flag (none)<br>[cognee](https://github.com/topoteretes/cognee): no flag (none)<br>[LightRAG](https://github.com/HKUDS/LightRAG): no flag (none)<br>[Spanner Graph](https://docs.cloud.google.com/spanner/docs/graph/manage-schemaless-data): closed-source; official documentation | The prototype the note asks for, with a user who writes graph data without a table |
| G4 | No system found lets one Cypher writer use both a user's tables and a schemaless area (graph-first note, users, absence) | the search itself | A second search that includes vendor release notes of the last quarter |
| S1 | Keep mapped tables for declared names and add generic tables for invented ones (storage designs note, recommendation, figure) | [this repository's own runs](https://github.com/humemai/humemdb/tree/main/docs/research/experiments): own measurement, one machine, not reproduced by others<br>[apsw](https://github.com/rogerbinns/apsw): caution (one-person) | Build the combination, which the note says was not built or measured |
| P1 | A depth cap does not bound the work, so add a row budget (paths note, version 0, figure) | [this repository's own runs](https://github.com/humemai/humemdb/tree/main/docs/research/experiments): own measurement, one machine, not reproduced by others | Larger graphs and a second machine; row counts already repeat exactly |
| E12 | Translations between Cypher and SQL go wrong often enough to need a checker: 34 benchmark cases with violations in the PLDI 2025 verifier paper (engine note, research and case against, figure) | [Graphiti (PLDI 2025, a query verifier, not Zep's Graphiti)](https://arxiv.org/abs/2504.03182): caution (no-code, too-new) | Run the note's own differential checks; the paper has no artifact that I could find |
| E13 | Worst-case optimal joins help cyclic patterns and would need a virtual table in SQLite (engine note, section 5, design) | [Worst-case optimal joins in Umbra](https://www.vldb.org/pvldb/vol13/p1891-freitag.pdf): caution (no-code)<br>[Querying graph-structured relations (tutorial)](https://www.vldb.org/pvldb/vol15/p3762-mhedhbi.pdf): caution (light-review, no-code, few-citations) | A prototype; the note marks it inferred |
| E14 | The stopped translators (openCypherTranspiler, Cytosm, Morpheus) never reached variable length or writes, which is where the cost is (engine note, section 2, absence) | [Cytosm](https://event.cwi.nl/grades/2017/04-Steer.pdf): caution (light-review, few-citations)<br>[openCypherTranspiler](https://github.com/microsoft/openCypherTranspiler): weak (archived, dormant, one-person, old-release)<br>[morpheus](https://github.com/opencypher/morpheus): caution (quiet, old-release)<br>[cytosm](https://github.com/cytosm/cytosm): weak (dormant, old-release) | Read the code of Cytosm, which the note says it did not |
<!-- /table:conclusions -->

## Corrections made to the notes

Each is marked "(changed 2026-11-30, credibility check)" at the place it was made.

| note | what changed | why |
|---|---|---|
| landscape | The GraphQLite npm count (55) is removed from the activity table | The npm package named `graphqlite` belongs to an unrelated GraphQL project; GraphQLite is not on npm that I could find, and its README has no npm install line |
| landscape | The closest-three row for Velr now says that one person wrote almost all of its commits, the repository is under a year old, and the engine is a closed binary | The row listed Velr as a close match in shape without its staying power |
| landscape | The `sqlite-vec` sentence now says that one person wrote almost all of its commits | A quiet project with one author is a different risk from a quiet team project |
| landscape | The Node binding recommendation now says to ask the first users, and gives the reason | Downloads of claude-mem, qmd, and Mem0 count installs of those tools, include automated installs, and do not show that their developers want a Node binding |
| landscape | A line in "Corrections to earlier notes" records the npm count removal | So that the earlier figure can be traced |
| engine prior work | ClickGraph is "very active" and now also "one person wrote almost all of its commits" | The recommendation to read its design and bug list stands, because a design and a list of bugs do not depend on a team. The reader should not take activity for depth |
| graph first use | GraphQLite is named as mostly one person's work | The note says a person who wants a graph database is already served by it |

I checked the notes' other figures only where a flag could change a conclusion. The maintenance tables in the notes were not compared cell by cell with the results; I spot-checked the project ages and the "stopped within three months" list, and they agree.

## Not found and not checked

- No independent reproduction of any of the five papers that I could confirm, and no public code for most of them.
- No source graded `weak` carries a number in the paths or storage notes.
- I did not check whether any competitor's claim holds. Nothing third-party was run, so every "does X" cell in the landscape table is still a reading of source or documentation.
- Licence terms were read from the licence file only where GitHub could not name one. I did not read terms beyond that.
- I did not check who wrote the issue reports (a person or an AI agent) or whether the reporters are unrelated to each other.
- SQLite itself and `vec1` live on sqlite.org and were not graded. The tiervec check read the `vec1` page (updated 2026-10-01), and its note names version 0.8.

## Run it

```bash
cd docs/research/experiments/credibility
uv run --no-project python collect.py all        # needs gh; takes about 15 minutes
uv run --no-project python render.py             # applies the rules and rewrites the tables above
uv run --no-project python render.py --check     # fails if the note differs from the results
```

`collect.py` reads the links in the five notes, so a source cannot be left out by hand. It is safe to stop and run again: it resumes from `results/`. Pass `--refresh` to start over.
