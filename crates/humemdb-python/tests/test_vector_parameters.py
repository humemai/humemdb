"""A float32 buffer as a vector parameter (humemdb#487): copied once into the blob of 32-bit
floats, through Cypher and SQL, and any other buffer refused with the fix named.

`array.array("f")` and `memoryview` stand for any buffer and need no NumPy; the NumPy cases skip
where it is not installed.
"""

import array

import pytest

import humemdb

VECTOR = (
    "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:doc) ON n.embedding OPTIONS {indexConfig: "
    "{`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}"
)
NEAREST = "CALL db.index.vector.queryNodes('ve', 1, $v) YIELD node, score RETURN node.id AS id"
CREATE = "CREATE (n:doc {id: $id, embedding: $v})"


def floats(*values):
    return array.array("f", values)


@pytest.fixture
def docs(mem):
    mem.execute("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB)")
    mem.cypher(VECTOR)
    return mem


@pytest.fixture
def np():
    return pytest.importorskip("numpy")


def stored(conn, key=1):
    return conn.execute("SELECT embedding FROM doc WHERE id = ?", (key,)).fetchone()[0]


def test_sql_insert_stores_the_float32_bytes(docs):
    vector = floats(1.0, 0.5, -2.0)
    docs.execute("INSERT INTO doc VALUES (1, ?)", (vector,))
    assert stored(docs) == vector.tobytes()


def test_cypher_create_and_set_of_a_vector_property(docs):
    docs.cypher(CREATE, id=1, v=floats(1.0, 0.0, 0.0))
    assert stored(docs) == floats(1.0, 0.0, 0.0).tobytes()
    docs.cypher("MATCH (n:doc {id: 1}) SET n.embedding = $v", v=floats(0.0, 1.0, 0.0))
    assert stored(docs) == floats(0.0, 1.0, 0.0).tobytes()


def test_the_array_stores_what_the_list_stores(docs):
    docs.cypher(CREATE, id=1, v=[1.0, 0.5, -2.0])
    docs.cypher(CREATE, id=2, v=floats(1.0, 0.5, -2.0))
    assert stored(docs, 1) == stored(docs, 2)


@pytest.mark.parametrize("call", ["procedure", "search"])
def test_a_search_query_vector(docs, call):
    docs.cypher(CREATE, id=1, v=floats(1, 0, 0))
    docs.cypher(CREATE, id=2, v=floats(0, 1, 0))
    query = (
        NEAREST
        if call == "procedure"
        else "MATCH (n:doc) SEARCH n IN (VECTOR INDEX ve FOR $v LIMIT 1) SCORE AS s RETURN n.id AS id"
    )
    assert [r["id"] for r in docs.cypher(query, v=floats(0.1, 0.9, 0))] == [2]
    assert [r["id"] for r in docs.cypher(query, v=[0.1, 0.9, 0])] == [2]


SEARCHES = {
    "unfiltered": "MATCH (n:doc) SEARCH n IN (VECTOR INDEX ve FOR $v LIMIT 2) SCORE AS s RETURN n.id AS id",
    "filtered": "MATCH (n:doc) SEARCH n IN (VECTOR INDEX ve FOR $v WHERE n.id > 0 LIMIT 2) SCORE AS s RETURN n.id AS id",
}


@pytest.mark.parametrize("search", SEARCHES)
@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_a_non_finite_query_buffer_is_refused_like_the_list(docs, search, bad):
    docs.cypher(CREATE, id=1, v=floats(1, 0, 0))
    with pytest.raises(humemdb.Error):
        docs.cypher(SEARCHES[search], v=[bad, 0.0, 1.0])
    with pytest.raises(humemdb.Error, match="finite 32-bit floats"):
        docs.cypher(SEARCHES[search], v=floats(bad, 0, 1))


@pytest.mark.parametrize("search", SEARCHES)
@pytest.mark.parametrize("length", [2, 4])
def test_a_query_buffer_of_the_wrong_length_is_refused_like_the_list(docs, search, length):
    docs.cypher(CREATE, id=1, v=floats(1, 0, 0))
    with pytest.raises(humemdb.Error):
        docs.cypher(SEARCHES[search], v=[0.5] * length)
    with pytest.raises(humemdb.Error):
        docs.cypher(SEARCHES[search], v=floats(*[0.5] * length))


def test_a_cypher_vector_of_the_wrong_length_is_refused(docs):
    with pytest.raises(humemdb.Error, match="12 bytes"):
        docs.cypher(CREATE, id=1, v=floats(1, 0))


def test_float64_is_refused_with_the_fix(docs):
    with pytest.raises(humemdb.ProgrammingError, match=r"astype\(\"float32\"\)") as e:
        docs.execute("INSERT INTO doc VALUES (1, ?)", (array.array("d", [1, 2, 3]),))
    assert "format 'd'" in str(e.value)
    with pytest.raises(humemdb.ProgrammingError, match="float32"):
        docs.cypher(CREATE, id=1, v=array.array("q", [1, 2, 3]))


def test_two_dimensions_are_refused_with_the_fix(docs):
    matrix = memoryview(floats(1, 2, 3, 4, 5, 6)).cast("B").cast("f", shape=[2, 3])
    with pytest.raises(humemdb.ProgrammingError, match="one-dimensional.*2 dimensions"):
        docs.execute("INSERT INTO doc VALUES (1, ?)", (matrix,))


def test_a_strided_buffer_is_refused_with_the_fix(docs):
    strided = memoryview(floats(1, 2, 3, 4, 5, 6))[::2]
    with pytest.raises(humemdb.ProgrammingError, match="ascontiguousarray"):
        docs.execute("INSERT INTO doc VALUES (1, ?)", (strided,))


def test_byte_inputs_keep_their_meaning_as_a_blob(docs):
    raw = floats(1, 2, 3).tobytes()
    for n, item in enumerate([raw, bytearray(raw)], start=1):
        docs.execute("INSERT INTO doc VALUES (?, ?)", (n, item))
        assert stored(docs, n) == raw
    # a memoryview of bytes is not a vector: refused, with the other choice named
    with pytest.raises(humemdb.ProgrammingError, match="format 'B'"):
        docs.execute("INSERT INTO doc VALUES (3, ?)", (memoryview(raw),))


def test_numpy_float32_array_in_sql_and_cypher(docs, np):
    vector = np.array([1.0, 0.5, -2.0], dtype="float32")
    docs.execute("INSERT INTO doc VALUES (1, ?)", (vector,))
    docs.cypher(CREATE, id=2, v=vector)
    assert stored(docs, 1) == stored(docs, 2) == vector.tobytes()
    near = docs.cypher(NEAREST, v=vector)
    assert [r["id"] for r in near] in ([1], [2])


def test_numpy_refuses_float64_2d_and_strided(docs, np):
    with pytest.raises(humemdb.ProgrammingError, match=r"astype\(\"float32\"\)"):
        docs.execute("INSERT INTO doc VALUES (1, ?)", (np.zeros(3),))
    with pytest.raises(humemdb.ProgrammingError, match="one-dimensional"):
        docs.execute("INSERT INTO doc VALUES (1, ?)", (np.zeros((2, 3), dtype="float32"),))
    with pytest.raises(humemdb.ProgrammingError, match="ascontiguousarray"):
        docs.execute("INSERT INTO doc VALUES (1, ?)", (np.zeros((3, 2), dtype="float32")[:, 0],))


def test_a_row_of_a_matrix_is_contiguous(docs, np):
    matrix = np.arange(6, dtype="float32").reshape(2, 3)
    docs.execute("INSERT INTO doc VALUES (1, ?)", (matrix[1],))
    assert stored(docs) == matrix[1].tobytes()


def unaligned(*values):
    """A float32 buffer whose address is not a multiple of 4: one byte into a bytearray."""
    raw = bytearray(1) + bytearray(floats(*values).tobytes())
    view = memoryview(raw)[1:].cast("f")
    assert len(view) == len(values)
    return view


def test_an_unaligned_buffer_binds_like_an_aligned_one(docs):
    # the same bytes at an address that is not 4-byte aligned (#505): SQL and Cypher, write
    docs.execute("INSERT INTO doc VALUES (1, ?)", (floats(1.0, 0.5, -2.0),))
    docs.execute("INSERT INTO doc VALUES (2, ?)", (unaligned(1.0, 0.5, -2.0),))
    docs.cypher(CREATE, id=3, v=unaligned(1.0, 0.5, -2.0))
    docs.cypher("MATCH (n:doc {id: 3}) SET n.embedding = $v", v=unaligned(1.0, 0.5, -2.0))
    assert stored(docs, 1) == stored(docs, 2) == stored(docs, 3)


def test_a_native_float32_written_as_at_f_binds_the_same_bytes(docs):
    # `@f` is the format code `f` with the native prefix written out; the typed buffer took it before #505
    view = memoryview(floats(1.0, 0.5, -2.0)).cast("B").cast("@f")
    assert view.format == "@f"
    docs.execute("INSERT INTO doc VALUES (1, ?)", (view,))
    assert stored(docs, 1) == floats(1.0, 0.5, -2.0).tobytes()


@pytest.mark.parametrize("call", ["procedure", "search"])
def test_an_unaligned_query_buffer_finds_the_same_row(docs, call):
    docs.cypher(CREATE, id=1, v=floats(1, 0, 0))
    docs.cypher(CREATE, id=2, v=floats(0, 1, 0))
    query = (
        NEAREST
        if call == "procedure"
        else "MATCH (n:doc) SEARCH n IN (VECTOR INDEX ve FOR $v LIMIT 1) SCORE AS s RETURN n.id AS id"
    )
    aligned = [r["id"] for r in docs.cypher(query, v=floats(0.1, 0.9, 0))]
    assert aligned == [2]
    assert [r["id"] for r in docs.cypher(query, v=unaligned(0.1, 0.9, 0))] == aligned


def test_the_errors_of_a_buffer_name_what_is_wrong(docs):
    strided = memoryview(floats(1, 2, 3, 4, 5, 6))[::2]
    with pytest.raises(humemdb.ProgrammingError, match="strided.*ascontiguousarray"):
        docs.execute("INSERT INTO doc VALUES (1, ?)", (strided,))
    with pytest.raises(humemdb.ProgrammingError, match="format 'd'.*astype"):
        docs.execute("INSERT INTO doc VALUES (1, ?)", (array.array("d", [1, 2, 3]),))
