"""Bytes and float32 arrays inside a list or a map parameter are written, never read (#954).

JSON carries the list or the map to SQLite and has no bytes, so a statement that compared or
returned them would take a list of numbers for them and say nothing.
"""

import humemdb
import pytest

np = pytest.importorskip("numpy")

H = b"\x01\x02\x03\x04"
ARRAY = np.array([1.0, 0.0], dtype=np.float32)
VALUES = [H, ARRAY]


def stored(v):
    return v if isinstance(v, bytes) else v.tobytes()


@pytest.fixture
def db(tmp_path):
    with humemdb.connect(tmp_path / "db.sqlite") as c:
        c.execute("CREATE TABLE doc (id INTEGER PRIMARY KEY, hash BLOB UNIQUE, name TEXT)")
        c.execute("INSERT INTO doc (id, hash) VALUES (1, ?)", (H,))
        yield c


def table(db):
    return [tuple(r) for r in db.execute("SELECT * FROM doc ORDER BY id")]


ROW = "UNWIND $rows AS r "
READS = [
    ROW + "MATCH (n:doc {hash: r.v}) RETURN n.id",
    ROW + "MERGE (n:doc {hash: r.v}) RETURN n.id",
    ROW + "MATCH (n:doc) WHERE n.hash = r.v RETURN n.id",
    ROW + "RETURN r.v",
    ROW + "RETURN r['v']",
    ROW + "RETURN r",
    ROW + "WITH r.v AS v RETURN v",
    ROW + "WITH r RETURN r",
    ROW + "WITH r AS x RETURN x.v",
    ROW + "WITH r AS x MATCH (n:doc {hash: x.v}) RETURN n.id",
    ROW + "WITH DISTINCT r RETURN r.id",
    ROW + "RETURN DISTINCT r",
    ROW + "RETURN count(DISTINCT r)",
    ROW + "RETURN collect(r)",
    ROW + "RETURN r = r",
    ROW + "UNWIND r.v AS b RETURN count(*)",
    ROW + "RETURN any(x IN r.v WHERE true)",
    "UNWIND $m.v AS b RETURN count(*)",
    "UNWIND $hs[0] AS b RETURN count(*)",
    ROW + "RETURN r.id ORDER BY r.v",
    ROW + "RETURN size(r.v)",
    ROW + "RETURN r.v = r.id",
    ROW + "MATCH (f:doc {hash: r.v}) SET f += r",
    "UNWIND $hs AS h MATCH (n:doc {hash: h}) RETURN n.id",
    "UNWIND $hs AS h CREATE (:doc {id: 5, hash: h})",
    "CREATE (:doc {id: 5, hash: $hs[0]})",
    "MATCH (n:doc) WHERE n.hash IN $hs RETURN n.id",
    "MATCH (n:doc {hash: $m.v}) RETURN n.id",
    "MATCH (n:doc {hash: $m['v']}) RETURN n.id",
]


@pytest.mark.parametrize("value", VALUES, ids=["bytes", "float32"])
@pytest.mark.parametrize("query", READS)
def test_a_read_of_bytes_in_a_list_or_a_map_is_refused(db, query, value):
    params = {"rows": [{"id": 1, "v": value}], "hs": [value], "m": {"v": value}}
    before = table(db)
    with pytest.raises(humemdb.NotSupportedError, match="read.params.*the statement reads"):
        db.cypher(query, params)
    assert table(db) == before


def test_a_key_that_is_never_read_may_hold_anything(db):
    rows = [{"id": 1, "v": H, "w": ARRAY}]
    assert [tuple(r) for r in db.cypher(ROW + "MATCH (n:doc {id: r.id}) RETURN n.id", rows=rows)] == [(1,)]
    # without bytes, a whole row is read as before
    assert len(list(db.cypher(ROW + "RETURN r", rows=[{"id": 1}]))) == 1


def test_bytes_of_their_own_are_read(db):
    assert [tuple(r) for r in db.cypher("MATCH (n:doc {hash: $h}) RETURN n.id", h=H)] == [(1,)]


W = b"\x09\x08\x07\x06"
WRITES = [
    ROW + "CREATE (:doc {id: r.id, hash: r.v})",
    ROW + "MERGE (n:doc {id: r.id}) ON CREATE SET n.hash = r.v",
    ROW + "MERGE (n:doc {id: r.id}) SET n.hash = r.v",
    ROW + "MATCH (n:doc {id: r.id}) SET n.hash = r.v",
    "MATCH (n:doc {id: $m.id}) SET n.hash = $m.v",
]


@pytest.mark.parametrize("value", [W, ARRAY], ids=["bytes", "float32"])
@pytest.mark.parametrize("query", WRITES)
def test_a_written_value_is_stored_as_it_is(db, query, value):
    if "MATCH" in query:
        db.execute("INSERT INTO doc (id) VALUES (2)")
    row = {"id": 2, "v": value}
    db.cypher(query, {"rows": [row], "m": row})
    found = db.execute("SELECT typeof(hash), hash FROM doc WHERE id = 2").fetchone()
    assert tuple(found) == ("blob", stored(value))


@pytest.mark.parametrize("value", [W, ARRAY], ids=["bytes", "float32"])
def test_a_whole_row_is_written(db, value):
    rows = [{"id": 2, "hash": value}]
    db.cypher(ROW + "MERGE (n:doc {id: r.id}) SET n += r", rows=rows)
    found = db.execute("SELECT typeof(hash), hash FROM doc WHERE id = 2").fetchone()
    assert tuple(found) == ("blob", stored(value))


def test_a_written_vector_is_found_by_search(db):
    db.execute("CREATE TABLE note (id INTEGER PRIMARY KEY, embedding BLOB)")
    db.cypher(
        "CREATE VECTOR INDEX note_v IF NOT EXISTS FOR (n:note) ON n.embedding "
        "OPTIONS {indexConfig: {`vector.dimensions`: 2}}"
    )
    db.cypher(ROW + "CREATE (:note {id: r.id, embedding: r.v})", rows=[{"id": 7, "v": ARRAY}])
    found = db.cypher(
        "CALL db.index.vector.queryNodes('note_v', 1, $q) YIELD node, score RETURN node.id",
        q=ARRAY,
    )
    assert [tuple(r) for r in found] == [(7,)]


COUNTS = [
    ROW + "RETURN count(r)",
    ROW + "RETURN r.id, r IS NULL, r IS NOT NULL",
    ROW + "MATCH (n:doc {id: r.id}) WHERE r IS NOT NULL RETURN n.id",
    "RETURN size($rows)",
    ROW + "RETURN size([r, r])",
    ROW + "WITH r RETURN r.id",
    ROW + "WITH r AS x RETURN x.id",
    ROW + "WITH r AS x WITH x WHERE x.id = 1 MATCH (n:doc {id: x.id}) RETURN count(x)",
    "UNWIND $hs AS h RETURN count(h)",
    "RETURN size($hs)",
]


@pytest.mark.parametrize("value", VALUES, ids=["bytes", "float32"])
@pytest.mark.parametrize("query", COUNTS)
def test_what_reads_no_bytes_answers_as_without_them(db, query, value):
    def answer(rows, hs):
        return [tuple(r) for r in db.cypher(query, {"rows": rows, "hs": hs})]

    assert answer([{"id": 1, "v": value}], [value]) == answer([{"id": 1}], ["a"])


@pytest.mark.parametrize("value", [W, ARRAY], ids=["bytes", "float32"])
@pytest.mark.parametrize(
    "query",
    [
        ROW + "WITH r CREATE (:doc {id: r.id, hash: r.v})",
        ROW + "WITH r AS x CREATE (:doc {id: x.id, hash: x.v})",
        ROW + "WITH r AS x MERGE (n:doc {id: x.id}) SET n.hash = x.v",
    ],
)
def test_bytes_written_after_with_arrive_as_they_are(db, query, value):
    db.cypher(query, rows=[{"id": 2, "v": value}])
    found = db.execute("SELECT typeof(hash), hash FROM doc WHERE id = 2").fetchone()
    assert tuple(found) == ("blob", stored(value))
