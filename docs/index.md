# HumemDB

HumemDB is an embedded database for agent memory. It runs inside your process, keeps its data in one SQLite file, and answers SQL and Cypher over the same tables, in the same transactions.

## Status

HumemDB is pre-alpha and not released. The only way to get it today is to [build it from source](install.md).

!!! warning "The `humemdb` package on PyPI is something else, for now"
    The versions of `humemdb` on PyPI (0.0.0 and 0.1.0.dev0 to 0.1.0.dev4) are an earlier, pure Python HumemDB from the same project, not the database these pages describe, and all of them are yanked: `uv add humemdb` finds no version today. The first release of this database is planned as `0.2.0.dev0` and installs with `uv add --prerelease allow humemdb` ([#285](https://github.com/humemai/humemdb/issues/285)). The version selector of this site lists the documentation of the old versions too.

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
