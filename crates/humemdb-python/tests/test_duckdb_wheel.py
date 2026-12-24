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


def test_duckdb_runs_a_read(tmp_path):
    db = humemdb.connect(tmp_path / "duck.db")
    try:
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER)")
        db.executemany("INSERT INTO t (g) VALUES (?)", [(n % 3,) for n in range(300)])
        engine, reason = db._engine_on_copy("SELECT g, count(*) FROM t GROUP BY g ORDER BY g")
        assert engine == "duckdb", reason
    finally:
        db.close()
