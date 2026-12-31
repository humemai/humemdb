# HumemDB

HumemDB is an embedded database for agent memory. Query the same data with SQL and Cypher, search by keyword or vector, and keep it all in one SQLite file. The built-in [MCP server](docs/server.md#agents-mcp) lets agents query a database you run yourself.

[Documentation](https://docs.humem.ai/humemdb/) · [PyPI](https://pypi.org/project/humemdb/) · [Release notes](CHANGELOG.md)

## Python

Install with `uv add humemdb` on Python 3.11 or later. This example writes two people and a relationship with SQL, then follows that relationship with Cypher.

```python
import humemdb

db = humemdb.connect(":memory:")
db.executescript("""
    CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        PRIMARY KEY (src, dst)
    );
    INSERT INTO person VALUES (1, 'Ada'), (2, 'Grace');
    INSERT INTO knows VALUES (1, 2);
""")

pair = db.cypher(
    "MATCH (a:person)-[:knows]->(b:person) RETURN a.name AS a, b.name AS b"
).single()
print(pair["a"], "knows", pair["b"])
```

```text
Ada knows Grace
```

HumemDB reads the foreign keys in `knows` as [graph relationships](docs/mapping.md). For persistent storage, use `humemdb.connect("memory.db")` and run the table setup and inserts only once.

## Server and MCP

Use `humemdb serve memory.db` to share a file across processes over [HTTP](docs/server.md) or MCP. Connect [Codex](docs/server.md#codex), [Claude Code](docs/server.md#claude-code), or [Cursor](docs/server.md#cursor) over Streamable HTTP or through the stdio forwarder.

Start with a [read-only token](docs/server.md#agents-mcp). Your MCP client may send query results to its model provider.

For bulk SQL reads over HTTP, use [`read_arrow`](docs/server.md#read-sql-as-arrow) to receive typed columns and raw BLOBs in a PyArrow table.

[Parquet imports](docs/data-models.md#parquet-and-numpy) default to 2,048 rows per batch for embedded connections and 65,536 over HTTP. Set `batch_size` to change this.

## Explore HumemDB

- [Python](docs/quickstart-python.md), [Rust](docs/quickstart-rust.md), and the [command line](docs/quickstart-python.md#from-a-shell) for SQL or Cypher with JSON Lines output
- [Parquet and NumPy](docs/data-models.md#parquet-and-numpy), [CSV and JSON imports](docs/data-models.md#load-a-csv-or-json-file), [keyword and vector search](docs/cypher.md#keyword-and-vector-search), [vector search in SQL](docs/cypher.md#vector-search-in-sql), [first search after reopening](docs/cypher.md#exact-or-approximate), and [when to rebuild](docs/cypher.md#when-to-rebuild-a-vector-index)
- [LangGraph checkpoints and memory](docs/langgraph.md), [LangChain vector store](docs/langchain.md), and [CrewAI memory](docs/crewai.md)

SQL follows SQLite with a few [pgvector operators](docs/cypher.md#pgvector-operators). HumemDB supports a [subset of Cypher](docs/cypher.md), including [path queries](docs/cypher.md#path-length-and-shortestpath) and [dates](docs/dates.md). SQLite handles all writes. HumemDB can route analytical reads to an [internal DuckDB copy](docs/limits.md#how-humemdb-picks-the-engine).

**File safety.** Opening the same file with HumemDB and another SQLite library such as Python’s `sqlite3` in one process can lose committed writes. Write through HumemDB to preserve [page checksums](docs/transactions.md#page-checksums). Other SQLite programs can [read the file in a separate process](docs/transactions.md#other-sqlite-programs).

HumemDB is in early development. Check the [release notes](CHANGELOG.md) before upgrading. The [published guides](https://docs.humem.ai/humemdb/) cover released versions. The guides in this repository follow `main`.

## Development

[Build and test](CONTRIBUTING.md) · [Rust crates](crates/) · [Benchmarks](bench/) · [Bulk imports and Parquet readers](bench/ingest/) · [Design decisions](docs/README.md) · [Milestones](https://github.com/humemai/humemdb/milestones)

[Apache-2.0 license](LICENSE) · [Citation](CITATION.cff)
