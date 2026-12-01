# HumemDB

HumemDB is an embedded database for agent memory. It runs inside your process, keeps its data in one SQLite file, and answers SQL and Cypher over the same tables, in the same transactions.

## Status

HumemDB is pre-alpha and not released. The only way to get it today is to [build it from source](install.md).

!!! warning "The `humemdb` package on PyPI is something else"
    The versions of `humemdb` on PyPI (0.1.0.dev4 and older) are the earlier Python HumemDB, not the database these pages describe. The version selector of this site lists the documentation of those versions too.

## What works today

| What | State |
|---|---|
| SQL in SQLite's dialect, through a Python interface that follows PEP 249 and a Rust API | works |
| [Cypher reads](cypher.md) over your own tables, through a [mapping](mapping.md) | works |
| Cypher `CREATE` of [nodes](cypher.md#creating-nodes) and [relationships](cypher.md#creating-relationships), [`SET`, `REMOVE`](cypher.md#set-and-remove), [`DELETE`, and `DETACH DELETE`](cypher.md#delete-and-detach-delete); other Cypher writes are refused | works |
| Cypher commands that create and drop indexes and uniqueness constraints | works |
| Keyword search (FTS5) and vector search (`vec1`), through procedures named as in Neo4j | works |
| [Transactions](transactions.md) that SQL and Cypher share | works |
| Cypher writes (`CREATE`, `SET`, `DELETE`, `MERGE`) | not built yet, planned for the first release; write with SQL |
| DuckDB for analytics, query routing, and tiervec | not built |

## One file

HumemDB ships its own SQLite, with FTS5 and `vec1` built in, so search never loads an extension. A HumemDB file is a normal SQLite file: you can open an existing SQLite database with HumemDB and query its tables, and other programs can still read the file. Read [the cautions](transactions.md#other-sqlite-programs) before you share a file with another program.

## Where to go next

- [Build from source](install.md)
- [Quickstart in Python](quickstart-python.md) and [quickstart in Rust](quickstart-rust.md)
- [Tables as a graph](mapping.md)
- [Limits](limits.md)

The source, the issues, and the research notes behind the design are in [humemai/humemdb](https://github.com/humemai/humemdb). HumemDB is licensed under Apache-2.0.
