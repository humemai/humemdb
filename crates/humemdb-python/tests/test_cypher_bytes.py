"""Bytes in a list or a map parameter are refused, never matched to nothing (#954)."""

import humemdb
import pytest

H = b"\x01\x02"


@pytest.fixture
def db(tmp_path):
    with humemdb.connect(tmp_path / "db.sqlite") as c:
        c.execute("CREATE TABLE doc (id INTEGER PRIMARY KEY, hash BLOB)")
        c.execute("INSERT INTO doc VALUES (1, ?)", (H,))
        yield c


@pytest.mark.parametrize(
    "query",
    ["MATCH (n:doc {hash: $h}) RETURN n.id", "MATCH (n:doc) WHERE n.hash = $h RETURN n.id"],
)
def test_bytes_of_their_own_match(db, query):
    assert [tuple(r) for r in db.cypher(query, {"h": H})] == [(1,)]


@pytest.mark.parametrize(
    "query",
    [
        "UNWIND $rows AS r MATCH (n:doc {hash: r.hash}) RETURN n.id",
        "UNWIND $rows AS r MATCH (n:doc) WHERE n.hash = r.hash RETURN n.id",
        "UNWIND $hs AS h MATCH (n:doc {hash: h}) RETURN n.id",
        "MATCH (n:doc) WHERE n.hash IN $hs RETURN n.id",
        "UNWIND $rows AS r MERGE (n:doc {hash: r.hash}) RETURN n.id",
        "UNWIND $hs AS h MERGE (n:doc {hash: h}) RETURN n.id",
        "UNWIND $rows AS r RETURN r.hash",
        "UNWIND $hs AS h RETURN h",
    ],
)
def test_bytes_in_a_list_or_a_map_are_refused(db, query):
    params = {"rows": [{"hash": H}]} if "$rows" in query else {"hs": [H]}
    with pytest.raises(humemdb.Error, match="pass the bytes as a parameter of their own"):
        db.cypher(query, params)
    assert db.execute("SELECT count(*) FROM doc").fetchone()[0] == 1


def test_a_node_passed_back_with_bytes_is_refused(db):
    node = list(db.cypher("MATCH (n:doc) RETURN n"))[0][0]
    with pytest.raises(humemdb.Error, match="pass the bytes as a parameter of their own"):
        db.cypher("UNWIND $ns AS r MATCH (m:doc {hash: r.hash}) RETURN m.id", {"ns": [node]})


def test_a_vector_goes_in_the_rows_as_a_list(db):
    db.execute("CREATE TABLE note (id INTEGER PRIMARY KEY, embedding BLOB)")
    db.cypher(
        "CREATE VECTOR INDEX note_v IF NOT EXISTS FOR (n:note) ON n.embedding OPTIONS {indexConfig: {`vector.dimensions`: 2}}"
    )
    db.cypher(
        "UNWIND $rows AS r CREATE (:note {id: r.id, embedding: r.v})",
        {"rows": [{"id": 1, "v": [1.0, 0.0]}]},
    )
    assert db.execute("SELECT length(embedding) FROM note").fetchone()[0] == 8
