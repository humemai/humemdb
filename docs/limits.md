# Limits

## Status

- HumemDB is pre-alpha and not released. The Python and Rust APIs are unstable and will change.
- There is no package on PyPI or crates.io for it. [Build it from source](install.md).
- DuckDB, query routing, and tiervec are not built. Everything runs on SQLite.

## Cypher

- Reads, search, schema commands, `CREATE` of [nodes](cypher.md#creating-nodes) and [relationships](cypher.md#creating-relationships), [`MERGE` of a node](cypher.md#merge-of-a-node) and [of a relationship](cypher.md#merge-of-a-relationship), [`SET`, `REMOVE`](cypher.md#set-and-remove), [`DELETE`, and `DETACH DELETE`](cypher.md#delete-and-detach-delete). [Every other write is refused](cypher.md#what-is-refused): write with SQL.
- A variable-length pattern needs an upper bound.
- A statement is at most 65,536 bytes.
- A `MATCH` is expanded into one branch for each way it can match: each length of a variable-length path and each combination of relationship types, directions, and tables. More than 64 branches are refused, so [a large upper bound](cypher.md#what-is-refused) is refused too. A path that needs more than SQLite's 64 joined tables is refused as well; 31 hops always fit.
- Point values are not supported.

## Mapping

- A table without a primary key or a unique constraint is not mapped.
- A declared mapping replaces the inferred one. It is not checked against the database, and neither is the uniqueness of a [declared relationship key](mapping.md#declared-relationships).
- The mapping is not stored in the file.
- A search index covers one node table with a key of one column. A table with a text key gets a [key table](cypher.md#keyword-and-vector-search) beside the index. A composite key is refused, and so is a node label on several tables.

## Values

- Integers are 64-bit, as SQLite stores them.
- SQLite does not check what a column holds. For a column of numbers that holds text, `<` and the other orderings give null, `ORDER BY`, `min()`, and `max()` sort the text first, and `sum()` and `avg()` raise, as Neo4j does ([the table](mapping.md#a-column-of-numbers-that-holds-text)); other mismatches of a stored value and its declared type are not checked.
- A `NaN` parameter, and a list or dict parameter that holds `NaN` or an infinity, are refused, since they would arrive as null.
- A result that is `NaN`, such as `0.0 / 0.0`, `Infinity - Infinity`, or the sum of both infinities, is refused, since SQLite stores `NaN` as null. So is an `avg()` that is not finite, and a division by a literal zero that Neo4j answers with an infinity or `NaN`. Test the operands first, as in `CASE WHEN d = 0 THEN null ELSE x / d END`. An infinite result stays one, in a list or a map too.
- Dates and datetimes follow [one stored form](dates.md), with at most microseconds.

## Files and processes

- A file is opened in WAL mode.
- A file that HumemDB creates keeps an 8-byte checksum on each page and verifies every page it reads, so a flipped bit is an error and not an answer. A program that writes the file without the checksums breaks them, and HumemDB then refuses the file as damaged ([page checksums](transactions.md#page-checksums)). A file made before the checksums keeps none until `enable_checksums()` is run on it.
- Open one file in one process through one library: [a second SQLite library in the same process can lose commits](transactions.md#other-sqlite-programs).
- A block that holds the writer makes other writes wait, and fail after 5 seconds.

## Platforms

CI builds the Python wheel for Linux (manylinux_2_28 on x86-64 and arm64, and musllinux_1_2 on x86-64), macOS (arm64 and x86-64), and Windows x86-64. Those wheels are build results, not releases. The Python binding needs CPython 3.11 or later, and the Rust crates need Rust 1.94 or later.
