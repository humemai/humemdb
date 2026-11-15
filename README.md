# HumemDB

Status: pre-alpha, private, restarted from scratch on 2026-11-15. There is no code yet.

The idea to test: an embedded database for agent memory in one process, written in Rust around existing engines. SQLite is the source of truth and runs the transactional work, DuckDB runs analytical queries, tiervec holds the vectors, CypherGlot gives Cypher over ordinary tables, and Rust glue handles concurrency, failure safety and routing. SQL and Cypher in, one database file out.

Open questions, tracked in the issues and milestones: whether the derived engines read the SQLite file directly or keep a maintained copy, how queries are routed, how the vector index recovers after a crash, and what the first usable slice is.

The earlier Python version is kept on the `legacy/main` branch (tag `legacy-final`).

License: Apache-2.0.
