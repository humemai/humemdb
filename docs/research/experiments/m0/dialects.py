"""The same SQL text on the same SQLite file: SQLite against DuckDB with the file attached read-only.

Prints a Markdown table. Used for the routing question: can a read be moved to DuckDB without changing its answer?

Run: uv run --no-project --with apsw==3.54.1.0 --with duckdb==2.0.1 python dialects.py WORKDIR
"""

import os
import sys

import apsw
import duckdb

SETUP = [
    "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, name TEXT, tag TEXT COLLATE NOCASE)",
    "INSERT INTO t VALUES (1, 5, 'Alice', 'Work'), (2, NULL, 'bob', 'work'), (3, 7, 'carol', 'home')",
    "CREATE VIEW v AS SELECT id, name FROM t WHERE n IS NOT NULL",
    "CREATE VIRTUAL TABLE docs USING fts5(body)",
    "INSERT INTO docs VALUES ('agent memory')",
    "CREATE TABLE loose(x INTEGER)",
    "INSERT INTO loose VALUES (1), ('two')",
]

QUERIES = [
    ("integer division", "SELECT 5 / 2"),
    ("division by zero", "SELECT 1 / 0"),
    ("decimal literals", "SELECT 0.1 + 0.2 = 0.3"),
    ("LIKE and case", "SELECT count(*) FROM t WHERE name LIKE 'a%'"),
    ("declared NOCASE collation", "SELECT count(*) FROM t WHERE tag = 'work'"),
    ("NULL ordering", "SELECT n FROM t ORDER BY n"),
    ("two-argument max", "SELECT max(1, 2)"),
    ("double-quoted unknown name", 'SELECT "nosuch" FROM t LIMIT 1'),
    ("text plus number", "SELECT '3' + 4"),
    ("date formatting", "SELECT strftime('%Y', '2026-11-30')"),
    ("integer overflow", "SELECT 9223372036854775807 + 1"),
    ("bare column with aggregate", "SELECT name, max(n) FROM t"),
    ("rowid", "SELECT rowid FROM t ORDER BY rowid LIMIT 1"),
    ("view", "SELECT count(*) FROM v"),
    ("FTS5 table", "SELECT body FROM docs WHERE docs MATCH 'memory'"),
    ("text stored in an INTEGER column", "SELECT count(*) FROM loose WHERE x IS NOT NULL"),
    ("sum of that column", "SELECT sum(x) FROM loose"),
]


def show(run):
    try:
        rows = run()
    except Exception as e:  # the error class is the result
        return "error: " + type(e).__name__.replace("Error", "").strip() + " error"
    return "`" + "; ".join(", ".join("NULL" if v is None else str(v) for v in r) for r in rows) + "`"


def main(work):
    os.makedirs(work, exist_ok=True)
    db = os.path.join(work, "dialects.db")
    if os.path.exists(db):
        os.remove(db)
    s = apsw.Connection(db)
    for stmt in SETUP:
        s.execute(stmt)
    d = duckdb.connect()
    d.execute("INSTALL sqlite; LOAD sqlite")
    d.execute(f"ATTACH '{db}' AS f (TYPE sqlite, READ_ONLY)")
    d.execute("USE f")
    print(f"SQLite {apsw.sqlite_lib_version()}, DuckDB {duckdb.__version__}")
    print("| case | query | SQLite | DuckDB on the attached file | same |")
    print("|---|---|---|---|---|")
    differ = 0
    for name, sql in QUERIES:
        a = show(lambda: s.execute(sql).fetchall())
        b = show(lambda: d.execute(sql).fetchall())
        differ += a != b
        print(f"| {name} | `{sql}` | {a} | {b} | {'yes' if a == b else 'no'} |")
    print(f"{differ} of {len(QUERIES)} answers differ")


if __name__ == "__main__":
    main(sys.argv[1])
