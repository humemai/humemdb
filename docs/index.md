# HumemDB

HumemDB is an embedded database for agent memory. It runs inside your process, keeps its data in one SQLite file, and answers SQL and Cypher over the same tables, in the same transactions.

## Status

HumemDB is an early release. `0.3.0` is on PyPI and installs with `uv add humemdb`; the first release of this database was `0.2.0`. The install of `0.2.0` was run in a clean project on all six wheel targets with no compiler, and [a workflow](https://github.com/humemai/humemdb/blob/main/.github/workflows/install-from-index.yml) repeats it every week on the version that `uv add humemdb` resolves to. The Rust crates are not on crates.io: [build them from source](install.md).

!!! warning "The `humemdb` package on PyPI is something else, for now"
    The versions of `humemdb` on PyPI (0.0.0 and 0.1.0.dev0 to 0.1.0.dev4) are an earlier, pure Python HumemDB from the same project, not the database these pages describe, and all of them are yanked, so `uv add humemdb` never resolves to them. The first release of this database was `0.2.0` ([#285](https://github.com/humemai/humemdb/issues/285)); `uv add humemdb` takes the latest, `0.3.0`. The version selector of this site lists the documentation of the old versions too.

## What this release does and does not do

The release is `0.3.0`, on PyPI: the API will change. It is a Python package (CPython 3.11 and later, wheels for Linux, macOS, and Windows built and tested in CI) that opens one SQLite file and runs SQL and Cypher on it in the same transactions, with keyword search and vector search built in. Since `0.2.0` it also declares a graph in graph terms (`CREATE NODE TABLE` and `CREATE REL TABLE`, [constraints](cypher.md)), makes the traversal indexes from that schema, indexes vectors on relationships, and takes Neo4j's `VECTOR` values. One change breaks files made by `0.2.0`: a vector under a vector index is now a blob of 32-bit floats and no longer JSON text, and a database whose vector index was made by `0.2.0` is refused on a Cypher write to the vector until the index is made again (SQL writes are not checked, so migrate before writing the vector with SQL too); [the four steps](cypher.md#upgrading-from-020-vectors-are-stored-as-float32-blobs) convert the column and the index. The Cypher is a subset of Neo4j's: reads over your tables as a graph, `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, a filter inside a vector search, and index commands; anything else is refused with the fix, and no case is known where it answers differently from Neo4j without saying so (the conformance suite compares hundreds of cases with Neo4j's recorded answers; of the 1689 openCypher TCK scenarios in scope, 815 pass, 569 are refused with the fix, none fail, and 305 cannot be held in tables; counted on the code of `458090f`). Every page of a file that HumemDB creates carries a checksum, so a flipped bit is an error and never a wrong answer; a page that is whole but put back from an older state is not detected ([#415](https://github.com/humemai/humemdb/issues/415), [the limit](transactions.md#a-page-from-an-older-state)). The crash tests (process kills, a model of power cuts, failing and torn I/O, damaged files, a second process) found no lost acknowledged commit with `durability="strict"`; with the default relaxed durability a power cut may lose the newest acknowledged commits, never part of one, as [the durability section](transactions.md#durability) says (in a run of 60 cuts, 43 lost some, at most 13). Real power loss on real hardware is not tested. On agent memory tasks, on `main` at `458090f` (2026-12-14) with prose allowed around the JSON, `claude-haiku-5-5`, given only these pages and the schema, wrote statements that were right on the first try for 100, 100, and 99 of 100 on the first set and 96, 96, and 96 of 98 on a second set written by a model that had seen neither the code nor the first set; `claude-sonnet-5-5` at high effort, the model that decides the bar, got 100, 100, and 100 of 100 on the first set and 98, 98, and 98 of 98 on the held-out set. An earlier run on `34595a3` (2026-12-03), with `claude-haiku-5-5` asked for Cypher only, got 95 of 98 on the held-out set (three runs: 96, 91, 95); it was not repeated for this release. It does not do what is marked "not built" below: no DuckDB, no query routing, no tiervec, no PostgreSQL. Cypher that is refused includes variable-length paths without an upper bound, `shortestPath`, `UNION`, list and pattern comprehensions, `reduce`, regular expressions, `CALL` of anything but the search procedures, and `SET` of a label. It has one writer at a time, and another program that writes the file breaks its checksums ([the recipe](limits.md#writing-a-humemdb-file-with-another-sqlite-program)). Two speed findings are open. In the overhead study ([#432](https://github.com/humemai/humemdb/issues/432), [#96](https://github.com/humemai/humemdb/issues/96)) the compiled SQL is slower than hand-written SQL by a geometric mean of 1.132 over the 16 large TPC-H and LDBC pairs (95% interval 1.125 to 1.144; eighth run, 2026-12-12, `59ba5bca87`), over the limit of 1.10; the sixth run had 1.254 on `a8ddfed7e9` and the fourth 1.067 on `a27bb7a0fd`, and the cause of the remaining difference is not found yet. The timed study of the Python binding against `sqlite3` ([#161](https://github.com/humemai/humemdb/issues/161), round r20 on `34595a3`, not repeated for this release) found a SQL key lookup at 1.015 times `sqlite3`'s and a Cypher key lookup at 1.536 times `sqlite3`'s SQL lookup, the fixed cost of a call at 0.972 of `sqlite3`'s and reading rows as tuples at 0.668, and two targets not met: the Arrow table (0.596 of the tuple time against a target of 0.5, which is missed only because the tuples got faster) and node values (3.480 times a tuple row at the last valid reading, round r19, against a target of 2.5).

## What works today

| What | State |
|---|---|
| SQL in SQLite's dialect, through a Python interface that follows PEP 249 and a Rust API | works |
| [Cypher reads](cypher.md) over your own tables, through a [mapping](mapping.md) | works |
| Cypher `CREATE` of [nodes](cypher.md#creating-nodes) and [relationships](cypher.md#creating-relationships), [`MERGE` of a node](cypher.md#merge-of-a-node) and [of a relationship](cypher.md#merge-of-a-relationship), [`SET`, `REMOVE`](cypher.md#set-and-remove), [`DELETE`, and `DETACH DELETE`](cypher.md#delete-and-detach-delete); other Cypher writes are refused | works |
| Cypher commands that create and drop indexes and uniqueness constraints | works |
| Keyword search (FTS5) and vector search (`vec1`), through procedures named as in Neo4j, and Neo4j's `SEARCH ... WHERE ... LIMIT k` for [a vector search with a filter inside it](cypher.md#a-filter-inside-a-vector-search) | works |
| [Transactions](transactions.md) that SQL and Cypher share | works |
| DuckDB for analytics, query routing, and tiervec | not built |

## One file

HumemDB ships its own SQLite, with FTS5 and `vec1` built in, so search never loads an extension. A HumemDB file is a normal SQLite file: you can open an existing SQLite database with HumemDB and query its tables, and other programs can still read the file. Read [the cautions](transactions.md#other-sqlite-programs) before you share a file with another program.

## Where to go next

- [Build from source](install.md)
- [Quickstart in Python](quickstart-python.md) and [quickstart in Rust](quickstart-rust.md)
- [Tables as a graph](mapping.md)
- [Limits](limits.md)

The source, the issues, and the research notes behind the design are in [humemai/humemdb](https://github.com/humemai/humemdb). HumemDB is licensed under Apache-2.0.
