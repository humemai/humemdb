"""The wheel carries the licence texts, and it has DuckDB inside: it must run a read on it (#839)."""

import importlib.metadata
import pathlib

import humemdb

PYPROJECT = pathlib.Path(__file__).resolve().parent.parent / "pyproject.toml"


def test_the_package_holds_the_third_party_licences():
    folder = PYPROJECT.parent / "third-party-licenses" / "duckdb"
    texts = sorted(folder.glob("*.txt")) + [
        folder / "README.md",
        folder.parent / "rust-crates.txt",
        folder.parent / "rust-std.txt",
    ]
    assert len(texts) > 2
    package = importlib.metadata.distribution("humemdb")
    for text in texts:
        held = package.read_text(f"licenses/{text.relative_to(PYPROJECT.parent).as_posix()}")
        assert held == text.read_text(encoding="utf-8"), text.name


READS = [
    "SELECT g, count(*) FROM t GROUP BY g ORDER BY g",
    "SELECT g, sum(n), avg(x), min(x), max(x) FROM t GROUP BY g ORDER BY g",
    "SELECT s, count(*) FROM t GROUP BY s ORDER BY s",
    "SELECT count(DISTINCT s), max(s), min(s) FROM t",
    "SELECT id, x FROM t WHERE x > 0.1 ORDER BY x DESC, id LIMIT 20",
    "SELECT k.name, count(*), sum(t.n) FROM t JOIN k ON k.id = t.g GROUP BY k.name ORDER BY k.name",
]


def test_duckdb_runs_a_read(tmp_path):
    """The release build and the scheduled one run this once more with `HUMEMDB_SHADOW=1`: `execute` then asks both engines and
    raises when their answers differ."""
    texts = ["apple", "Apple", "", "\u00e9t\u00e9", "\uae40\uce58", "\U0001f600", None]
    rows = [(n % 3, n * 7 - 900, None if n % 11 == 0 else (n - 150) / 7, texts[n % 7]) for n in range(300)]
    db, plain = humemdb.connect(tmp_path / "duck.db"), humemdb.connect(":memory:")
    try:
        for c in (db, plain):  # a database in memory has no copy: SQLite answers
            c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, n INTEGER, x REAL, s TEXT)")
            c.execute("CREATE TABLE k (id INTEGER PRIMARY KEY, name TEXT)")
            c.executemany("INSERT INTO t (g, n, x, s) VALUES (?, ?, ?, ?)", rows)
            c.executemany("INSERT INTO k VALUES (?, ?)", [(0, "zero"), (1, "one"), (2, "two")])
        for sql in READS:
            engine, reason = db._engine_on_copy(sql)
            assert engine == "duckdb", (sql, reason)
            assert db.execute(sql).fetchall() == plain.execute(sql).fetchall(), sql
    finally:
        db.close()
        plain.close()
