# humemdb-cypher

Status: pre-alpha, restarted from scratch on 2026-11-15. The first code is the `syntax` module: limits, then the parser (`decypher`, behind a trait so it can be replaced), lowered into the crate's own tree of the version 0 reads. A construct outside it is refused with its row of the support matrix, and a test checks that every such id is in the matrix. The crate was called CypherGlot until 2026-11-30.

`humemdb-cypher` is meant to be a Rust library that compiles Cypher, reads and writes, to SQL for SQLite, DuckDB and PostgreSQL over ordinary tables. Existing tables and rows can then be queried and changed as a property graph, without special vertex, edge or property tables.

What is not decided, on purpose: how tables map to a graph (inferred from keys, declared, or both, and in which language), how writes are translated, which part of Cypher comes first, and how results are typed. These are research questions, tracked in the issues with the label `crate:humemdb-cypher`.

The crate lives in the HumemDB repository and does not depend on `humemdb`, so it can be published on its own. The research notes are in `docs/research` at the repository root; start with `docs/README.md` there.

The earlier Python CypherGlot is kept on the `legacy/main` branch (tag `legacy-final`) of the archived `humemai/cypherglot` repository, which is private. Nothing of it carries over unless the research reuses it on purpose.

License: Apache-2.0.
