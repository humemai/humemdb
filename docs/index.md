# HumemDB

HumemDB is an embedded database for agent memory. It runs inside your process, keeps its data in one SQLite file, and answers SQL and Cypher over the same tables, in the same transactions.

## Status

HumemDB is an early release. `0.2.0`, the first release of this database, is on PyPI and installs with `uv add humemdb`; the install was run in a clean project on all six wheel targets with no compiler, and [a workflow](https://github.com/humemai/humemdb/blob/main/.github/workflows/install-from-index.yml) repeats it every week. The Rust crates are not on crates.io: [build them from source](install.md).

!!! warning "The `humemdb` package on PyPI is something else, for now"
    The versions of `humemdb` on PyPI (0.0.0 and 0.1.0.dev0 to 0.1.0.dev4) are an earlier, pure Python HumemDB from the same project, not the database these pages describe, and all of them are yanked, so `uv add humemdb` never resolves to them. The first release of this database is `0.2.0` ([#285](https://github.com/humemai/humemdb/issues/285)); `uv add humemdb` takes it. The version selector of this site lists the documentation of the old versions too.

## What the first release does and does not do

The first release, `0.2.0`, is on PyPI: the API will change. It is a Python package (CPython 3.11 and later, wheels for Linux, macOS, and Windows built and tested in CI) that opens one SQLite file and runs SQL and Cypher on it in the same transactions, with keyword search and vector search built in. The Cypher is a subset of Neo4j's: reads over your tables as a graph, `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, a filter inside a vector search, and index commands; anything else is refused with the fix, and no case is known where it answers differently from Neo4j without saying so (the conformance suite compares hundreds of cases with Neo4j's recorded answers; of the 1689 openCypher TCK scenarios in scope, 815 pass, 569 are refused with the fix, none fail, and 305 cannot be held in tables). Every page of a file that HumemDB creates carries a checksum, so a flipped bit is an error and never a wrong answer; the crash tests (process kills, a model of power cuts, failing and torn I/O, damaged files, a second process) found no lost acknowledged commit, and real power loss on real hardware is not tested. On agent memory tasks, `claude-haiku-5-5`, given only these pages and the schema, wrote statements that were right on the first try for 99 of 100 tasks, and for 96 of 98 on a second set written by a model that had seen neither the code nor the first set; asked for Cypher only, it got 95 of 98 (three runs: 96, 91, 95); `claude-sonnet-5-5` at high effort, the model that decides the bar, got 100, 100, and 100 of 100 on the first set and 98, 97, and 98 of 98 on the held-out set, on `main` at `34595a3` and with prose allowed around the JSON (an earlier run under a strict reply rule scored 55 of 98, since 43 replies had a paragraph before the JSON). It does not do what is marked "not built" below: no DuckDB, no query routing, no tiervec, no PostgreSQL. Cypher that is refused includes variable-length paths without an upper bound, `shortestPath`, `UNION`, list and pattern comprehensions, `reduce`, regular expressions, `CALL` of anything but the search procedures, and `SET` of a label. It has one writer at a time, and another program that writes the file breaks its checksums ([the recipe](limits.md#writing-a-humemdb-file-with-another-sqlite-program)). In a timed study of the Python binding against `sqlite3` ([#161](https://github.com/humemai/humemdb/issues/161), round r20 on `34595a3`), a SQL key lookup costs 1.015 times `sqlite3`'s and a Cypher key lookup 1.536 times `sqlite3`'s SQL lookup, the fixed cost of a call is 0.972 of `sqlite3`'s and reading rows as tuples 0.668, and two targets are not met yet: the Arrow table (0.596 of the tuple time against a target of 0.5, which is missed only because the tuples got faster) and node values (3.480 times a tuple row at the last valid reading, round r19, against a target of 2.5).

## What works today

| What | State |
|---|---|
| SQL in SQLite's dialect, through a Python interface that follows PEP 249 and a Rust API | works |
| [Cypher reads](cypher.md) over your own tables, through a [mapping](mapping.md) | works |
| Cypher `CREATE` of [nodes](cypher.md#creating-nodes) and [relationships](cypher.md#creating-relationships), [`MERGE` of a node](cypher.md#merge-of-a-node) and [of a relationship](cypher.md#merge-of-a-relationship), [`SET`, `REMOVE`](cypher.md#set-and-remove), [`DELETE`, and `DETACH DELETE`](cypher.md#delete-and-detach-delete); other Cypher writes are refused | works |
| Cypher commands that create and drop indexes and uniqueness constraints | works |
| Keyword search (FTS5) and vector search (`vec1`), through procedures named as in Neo4j, and Neo4j's `SEARCH ... WHERE ... LIMIT k` for [a vector search with a filter inside it](cypher.md#a-filter-inside-a-vector-search) | works |
| [Transactions](transactions.md) that SQL and Cypher share | works |
| DuckDB for analytics: the maintained copy is built as groundwork and has no user call; not built yet: routing ([#22](https://github.com/humemai/humemdb/issues/22)) and the translation that keeps SQLite's meaning ([#49](https://github.com/humemai/humemdb/issues/49)). tiervec | not built |

## One file

HumemDB ships its own SQLite, with FTS5 and `vec1` built in, so search never loads an extension. A HumemDB file is a normal SQLite file: you can open an existing SQLite database with HumemDB and query its tables, and other programs can still read the file. Read [the cautions](transactions.md#other-sqlite-programs) before you share a file with another program.

## Where to go next

- [Build from source](install.md)
- [Quickstart in Python](quickstart-python.md) and [quickstart in Rust](quickstart-rust.md)
- [Tables as a graph](mapping.md)
- [Limits](limits.md)

The source, the issues, and the research notes behind the design are in [humemai/humemdb](https://github.com/humemai/humemdb). HumemDB is licensed under Apache-2.0.
