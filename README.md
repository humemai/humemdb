# HumemDB

Status: pre-alpha, restarted from scratch on 2026-11-15. There is no code yet.

The idea to test: an embedded database for agent memory in one process, written in Rust around existing engines. SQLite is the source of truth and runs the transactional work, DuckDB runs analytical queries, tiervec holds the vectors, CypherGlot gives Cypher over ordinary tables, and Rust glue handles concurrency, failure safety and routing. SQL and Cypher in, one database file out.

## One repository, two crates

| Path | What it is |
|---|---|
| `crates/cypherglot` | CypherGlot: Cypher to SQL over ordinary tables. It does not depend on `humemdb`, so it can be published on its own. |
| `crates/humemdb` | HumemDB: SQLite, DuckDB, tiervec and query routing, with Cypher through CypherGlot. |
| `docs/research/prior-art.md` | Prior art for HumemDB. |
| `docs/research/cypherglot-prior-art.md` | Prior art for CypherGlot. |

CypherGlot had its own repository until 2026-11-28, when it was merged into this one. It is the Cypher path of HumemDB, both were plans with placeholder crates, and nobody used either. One repository gives one tracker, one CI and one place for the contract between the two. It was a hard cut with no backward compatibility.

The dependency goes one way only: `humemdb` may use `cypherglot`, never the reverse. Both crates are `publish = false` for now, and CI checks that `cypherglot` still packages on its own.

## Open questions

Tracked in the issues and milestones. For the database: whether the derived engines read the SQLite file directly or keep a maintained copy, how queries are routed, how the vector index recovers after a crash, and what the first usable slice is. For CypherGlot (label `crate:cypherglot`): how tables map to a graph, how writes are translated, which part of Cypher comes first, and how results are typed.

## Earlier Python versions

HumemDB's is kept on the `legacy/main` branch of this repository (tag `legacy-final`). CypherGlot's is kept on the `legacy/main` branch (tag `legacy-final`) of the archived `humemai/cypherglot` repository, which is private.

License: Apache-2.0.
