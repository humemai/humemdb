# humemdb-cypher

Status: pre-alpha, restarted from scratch on 2026-11-15. `compile(query, &mapping, Dialect::Sqlite, &options)` turns a version 0 read, or a write over mapped tables, into a program of SQLite steps, through four stages: `syntax` (limits, then the parser `decypher` behind a trait, lowered into the crate's own tree), `resolve` (names bound against the mapping, scope per clause, types from the mapping), `plan` (scan, expand, join, filter, project, aggregate, sort, limit, union), and `render` (SQL with one quoting function). A construct outside version 0 is refused with its row of the support matrix and a fix. `compile_with_types(query, &mapping, dialect, &options, &types)` compiles for the types of the parameter values, so a parameter follows the rules of a literal of its type (a string never equals an integer); the `Database` API does that and keeps one program per statement and set of types. A date, datetime, or local datetime parameter has the type `Date`, `DateTime`, or `LocalDateTime` and binds as `temporal::parameter_text` writes it. A mapped column of these types holds one standard text form (`temporal`): a statement that compares, orders, or groups by it starts with check steps that refuse it, naming the SQL to run, unless the column's partial index of other forms exists and is empty. On the conformance cases of `crates/humemdb-conformance` it gives no wrong answer; the counts are in that crate's README. The crate was called CypherGlot until 2026-11-30.

`humemdb-cypher` is meant to be a Rust library that compiles Cypher, reads and writes, to SQL for SQLite and DuckDB over ordinary tables. Existing tables and rows can then be queried and changed as a property graph, without special vertex, edge or property tables.

The decisions on the mapping, the writes, the first subset, and the result types are on the state page, `docs/README.md` at the repository root. The DuckDB renderer is built, and `humemdb` uses it for reads that it sends to its DuckDB copy. A PostgreSQL renderer is not planned ([#49](https://github.com/humemai/humemdb/issues/49)).

When a variable spans several node tables, the compiler preserves the type of each key component. A binary key stays distinct from a text key with the same hex spelling. See [Cypher identity](../../docs/cypher.md#values-of-unknown-type-lists-and-nodes-in-lists) and the [path tests](../humemdb/tests/named_path.rs).

The crate lives in the HumemDB repository and does not depend on `humemdb`, so it can be published on its own. The research notes are in `docs/research` at the repository root; start with `docs/README.md` there.

The earlier Python CypherGlot is kept on the `legacy/main` branch (tag `legacy-final`) of the archived `humemai/cypherglot` repository, which is private. Nothing of it carries over unless the research reuses it on purpose.

License: Apache-2.0.

## Point query compilation

The [point read audit](../../bench/overhead/python/README.md#cypher-point-reads) includes a standalone compiler example. It uses a fixed mapping, so the samples exclude database access.
