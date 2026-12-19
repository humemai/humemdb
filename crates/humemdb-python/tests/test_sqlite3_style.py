"""Code written for Python's sqlite3 runs unchanged on humemdb for basic use.

Each database is its own file: two SQLite libraries must never open the same file in one
process (docs/research/analytics-path.md).
"""

import contextlib
import sqlite3

import humemdb


def notes_tool(connect, path):
    """A small tool written against sqlite3, as agent tools are."""
    with contextlib.closing(connect(path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE IF NOT EXISTS notes(id INTEGER PRIMARY KEY, body TEXT, score REAL)")
        cur.execute("INSERT INTO notes(body, score) VALUES (?, ?)", ("hello", 0.5))
        first_id = cur.lastrowid
        conn.commit()
        cur.executemany("INSERT INTO notes(body, score) VALUES (?, ?)", [("a", 1.0), ("b", None)])
        inserted = cur.rowcount
        conn.commit()
        with conn:
            conn.execute("UPDATE notes SET score = 2.0 WHERE body = ?", ("a",))
        rows = conn.execute("SELECT id, body, score FROM notes ORDER BY id").fetchall()
        columns = [d[0] for d in conn.execute("SELECT body AS text FROM notes").description]
        one = conn.execute("SELECT count(*) FROM notes").fetchone()[0]
        conn.execute("BEGIN")
        try:
            conn.execute("INSERT INTO notes(id, body) VALUES (?, ?)", (first_id, "dup"))
        except Exception as e:  # noqa: BLE001 (sqlite3 and humemdb each raise their own class)
            error = type(e).__name__
        conn.rollback()
        return first_id, inserted, rows, columns, one, error


def test_a_sqlite3_tool_runs_unchanged(tmp_path):
    expected = notes_tool(sqlite3.connect, str(tmp_path / "sqlite3.db"))
    got = notes_tool(humemdb.connect, str(tmp_path / "humemdb.db"))
    assert got == expected
    assert got[0] == 1 and got[1] == 2 and got[5] == "IntegrityError"
