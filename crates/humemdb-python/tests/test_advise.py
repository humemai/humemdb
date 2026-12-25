"""`advise` (#901): the Python method and the command line. The engine's cases are in
crates/humemdb/tests/advise.rs."""

import json

import humemdb
from humemdb.__main__ import main

QUERY = "SELECT id FROM event WHERE json_extract(doc, '$.user') = ?"
CREATE = "CREATE INDEX IF NOT EXISTS event_user ON event (json_extract(doc, '$.user'))"


def test_the_statement_it_returns_runs_and_then_there_is_nothing_to_say():
    conn = humemdb.connect(":memory:")
    conn.execute("CREATE TABLE event(id INTEGER PRIMARY KEY, doc TEXT)")
    rows = conn.advise(QUERY).data()
    assert [(r["action"], r["statement"]) for r in rows] == [("create index", CREATE)]
    conn.execute(rows[0]["statement"])
    assert conn.advise(QUERY).data() == []
    with conn.transaction():
        assert conn.advise(QUERY).data() == []


def test_command_line(tmp_path, capsys):
    path = str(tmp_path / "memory.db")
    assert main([path, "CREATE TABLE event(id INTEGER PRIMARY KEY, doc TEXT)"]) == 0
    capsys.readouterr()
    assert main([path, "--advise", QUERY]) == 0
    assert json.loads(capsys.readouterr().out)["statement"] == CREATE
