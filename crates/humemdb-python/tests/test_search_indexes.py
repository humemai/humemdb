"""Search indexes after every write, for an integer key and a text key (humemdb#238, #243).

The full matrix runs in Rust (crates/humemdb/tests/search_indexes.rs); these are the cases of the
issues, through the installed package.
"""

import pytest

import humemdb

FULLTEXT = "CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]"
VECTOR = (
    "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:doc) ON n.embedding OPTIONS {indexConfig: "
    "{`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}"
)
KEYS = {"integer": ("INTEGER PRIMARY KEY", 1, 2), "text": ("TEXT PRIMARY KEY", "a", "b")}


def words(conn, word):
    found = conn.cypher("CALL db.index.fulltext.queryNodes('ft', $w) YIELD node RETURN node.id AS id", w=word)
    return [r["id"] for r in found]


def nearest(conn, vector, k=1):
    found = conn.cypher(
        "CALL db.index.vector.queryNodes('ve', $k, $v) YIELD node, score RETURN node.id AS id, score",
        k=k,
        v=vector,
    )
    return [(r["id"], round(r["score"], 3)) for r in found]


@pytest.fixture(params=sorted(KEYS))
def docs(request, mem):
    key_type, first, second = KEYS[request.param]
    mem.execute(f"CREATE TABLE doc(id {key_type}, slug TEXT UNIQUE, body TEXT, embedding BLOB)")
    mem.cypher(FULLTEXT)
    mem.cypher(VECTOR)
    mem.execute("INSERT INTO doc VALUES (?, 's1', 'apple', vector_from_json('[1, 0]'))", (first,))
    return mem, first, second


def test_insert_or_replace_of_a_key_forgets_the_old_text_and_vector(docs):
    conn, first, _ = docs
    conn.execute("INSERT OR REPLACE INTO doc VALUES (?, 's1', 'banana', vector_from_json('[0, 1]'))", (first,))
    assert words(conn, "apple") == []
    assert words(conn, "banana") == [first]
    assert nearest(conn, [0.0, 1.0]) == [(first, 1.0)]
    assert nearest(conn, [1.0, 0.0], k=5) == [(first, 0.5)]


def test_insert_or_replace_through_a_second_unique_column_returns_the_rows_that_remain(docs):
    conn, first, second = docs
    conn.execute("INSERT INTO doc VALUES (?, 's2', 'cherry', vector_from_json('[0, 1]'))", (second,))
    # the new row takes the slug of the first, so the first is removed
    conn.execute("INSERT OR REPLACE INTO doc VALUES (?, 's1', 'date', vector_from_json('[1, 1]'))", (second,))
    assert conn.execute("SELECT count(*) FROM doc").fetchone()[0] == 1
    assert words(conn, "apple") == [] and words(conn, "cherry") == []
    assert words(conn, "date") == [second]
    assert nearest(conn, [1.0, 0.0], k=5) == [(second, 0.854)]


def test_update_and_delete_follow_the_table(docs):
    conn, first, _ = docs
    conn.execute("UPDATE doc SET body = 'pear' WHERE id = ?", (first,))
    assert words(conn, "apple") == [] and words(conn, "pear") == [first]
    conn.execute("DELETE FROM doc WHERE id = ?", (first,))
    assert words(conn, "pear") == [] and nearest(conn, [1.0, 0.0], k=5) == []


def test_recursive_triggers_are_on_and_a_text_key_has_a_key_table(docs):
    conn, first, _ = docs
    assert conn.execute("PRAGMA recursive_triggers").fetchone()[0] == 1
    tables = conn.execute(
        "SELECT count(*) FROM sqlite_schema WHERE type = 'table' AND name LIKE 'humemdb\\_key\\_%' ESCAPE '\\'"
    ).fetchone()[0]
    # one key table for each of the two indexes, and none for an integer key
    assert tables == (2 if isinstance(first, str) else 0)
    conn.cypher("DROP INDEX ft")
    conn.cypher("DROP INDEX ve")
    assert (
        conn.execute("SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb\\_%' ESCAPE '\\'").fetchone()[0] == 1
    )


def test_a_composite_key_is_refused_with_the_reason(mem):
    mem.execute("CREATE TABLE doc(a TEXT, b TEXT, body TEXT, PRIMARY KEY (a, b))")
    with pytest.raises(humemdb.NotSupportedError, match="composite key"):
        mem.cypher(FULLTEXT)
