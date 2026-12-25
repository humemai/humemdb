"""Plain text as a full-text query (#1007)."""

import pytest

import humemdb

CALL = "CALL db.index.fulltext.queryNodes('doc_body', $w) YIELD node RETURN node.id AS id"


def test_sql_and_cypher_search_plain_text(tmp_path):
    conn = humemdb.connect(tmp_path / "fts.db")
    conn.cypher("CREATE NODE TABLE doc(id INTEGER PRIMARY KEY, body TEXT)")
    conn.cypher("CREATE FULLTEXT INDEX doc_body IF NOT EXISTS FOR (d:doc) ON EACH [d.body]")
    conn.cypher("CREATE (:doc {id: 1, body: 'what is up to date in the memory'})")
    text = "what's up-to-date?"
    with pytest.raises(humemdb.Error, match=r"humemdb\.fts_text\(text\)"):
        conn.cypher(CALL, w=text)
    assert conn.cypher(CALL, w=humemdb.fts_text(text)).data() == [{"id": 1}]
    assert conn.cypher(CALL, w=humemdb.fts_text("")).data() == []
    sql = "SELECT rowid FROM humemdb_fts_doc_body WHERE humemdb_fts_doc_body MATCH fts_text(?)"
    assert [tuple(row) for row in conn.execute(sql, (text,))] == [(1,)]
    assert conn.execute("SELECT fts_text(?)", (text,)).fetchone()[0] == humemdb.fts_text(text)
    assert conn.execute("SELECT fts_text(NULL)").fetchone()[0] is None
