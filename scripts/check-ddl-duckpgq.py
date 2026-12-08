"""Run the CREATE PROPERTY GRAPH example of docs/mapping.md on DuckDB with DuckPGQ (#444).

The example claims to parse in DuckPGQ over the same tables and to give the same answer. This
runs its tables and its statement there, then the same path as a SQL/PGQ query, and compares
the row with the one that the page prints for Cypher. DuckDB and DuckPGQ are pinned in the
`uv run` line, so a new release is a deliberate step:

    uv run --no-project --with duckdb==2.0.1 python scripts/check-ddl-duckpgq.py

It installs the DuckPGQ community extension for that DuckDB version, so it needs the network the
first time. Exit status 0 means the statement and the text that `property_graph()` reads back for it parsed, the answers agree, and DuckPGQ still refuses the `DYNAMIC` clauses that the page says it lacks. The workflow `.github/workflows/ddl-duckpgq.yml` runs it (slow tier).
"""

import pathlib
import re
import sys

import duckdb

PAGE = pathlib.Path(__file__).resolve().parent.parent / "docs" / "mapping.md"
START = "CREATE PROPERTY GRAPH social"


def example_sql(page: str) -> str:
    """The triple-quoted SQL script of the python block that holds the example."""
    for block in re.findall(r"```python\n(.*?)```", page, re.S):
        if START in block:
            return re.search(r'"""\n(.*?)"""', block, re.S).group(1)
    sys.exit(f"{PAGE}: no python block with `{START}`")


def expected_row(page: str) -> dict:
    """The row that the page prints for the Cypher query that follows the example."""
    after = page[page.index(START) :]
    printed = re.search(r"```text\n(\[\{.*?\}\])\n```", after, re.S).group(1)
    return eval(printed, {})[0]  # a literal that the page prints, run by the docs snippets


def main() -> int:
    page = PAGE.read_text()
    script = example_sql(page)
    con = duckdb.connect()
    con.execute("INSTALL duckpgq FROM community")
    con.execute("LOAD duckpgq")
    con.execute("SET active_grammar_extensions = ['duckpgq']")
    statements = [s.strip() for s in re.split(r";\s*\n", script) if s.strip()]
    for sql in statements:
        con.execute(sql)
    got = con.execute(
        """
        FROM GRAPH_TABLE (social
            MATCH (a:Person)-[k:KNOWS]->(b:Person)-[l:LIVES_IN]->(c:City)
            COLUMNS (a.name AS a, k.since AS since, b.name AS b, c.name AS city))
        """
    ).fetchall()
    # the text that `conn.property_graph()` prints, after the example, parses there as it is
    back = re.search(r"```text\n(CREATE PROPERTY GRAPH social\n.*?;)\n```", page, re.S).group(1)
    con.execute("DROP PROPERTY GRAPH social")
    con.execute(back)
    again = con.execute(
        """
        FROM GRAPH_TABLE (social
            MATCH (a:Person)-[k:KNOWS]->(b:Person)-[l:LIVES_IN]->(c:City)
            COLUMNS (a.name AS a, k.since AS since, b.name AS b, c.name AS city))
        """
    ).fetchall()
    if again != got:
        print(f"the read-back gives {again}, not {got}", file=sys.stderr)
        return 1
    # the page says that DuckPGQ has no DYNAMIC LABEL and DYNAMIC PROPERTIES (they are Spanner's)
    con.execute("CREATE TABLE thing(id INTEGER PRIMARY KEY, kind VARCHAR, props VARCHAR)")
    for clause in ("DYNAMIC LABEL (kind)", "DYNAMIC PROPERTIES (props)"):
        try:
            con.execute(f"CREATE PROPERTY GRAPH open_graph VERTEX TABLES (thing {clause})")
        except duckdb.Error:
            continue
        print(f"DuckPGQ now reads {clause}: update the table in docs/mapping.md", file=sys.stderr)
        return 1
    want = expected_row(page)
    want = [(want["a"], want["since"], want["b"], want["city"])]
    print(f"duckdb {duckdb.__version__}: {len(statements)} statements ran, rows {got}")
    if got != want:
        print(f"expected {want}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
