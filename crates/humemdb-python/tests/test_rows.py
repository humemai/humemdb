"""What a cursor returns when the engine keeps a result as one buffer of cells and one string of
text (#331): every type, empty strings, NULLs, blobs, and many rows whose texts must not run into
each other. `fetchmany` and `fetchone` read the same rows from where the last call stopped."""

import humemdb


def test_every_type_round_trips(mem):
    mem.execute("CREATE TABLE m (id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT, x BLOB)")
    mem.execute(
        "INSERT INTO m VALUES (1, 7, 1.5, 'hello', x'00ff01'), (2, NULL, NULL, NULL, NULL), "
        "(3, -9223372036854775808, 0.0, '', x''), (4, 9223372036854775807, 1e300, 'wörld ✓', x'61')"
    )
    rows = mem.execute("SELECT id, a, b, s, x FROM m ORDER BY id").fetchall()
    assert rows == [
        (1, 7, 1.5, "hello", b"\x00\xff\x01"),
        (2, None, None, None, None),
        (3, -(2**63), 0.0, "", b""),
        (4, 2**63 - 1, 1e300, "wörld ✓", b"a"),
    ]


def test_texts_of_many_rows_do_not_run_into_each_other(mem):
    mem.execute("CREATE TABLE m (id INTEGER PRIMARY KEY, s TEXT)")
    mem.executemany("INSERT INTO m VALUES (?, ?)", [(i, "a" * (i % 37) + str(i)) for i in range(2000)])
    cur = mem.execute("SELECT s, id FROM m ORDER BY id")
    first = cur.fetchone()
    assert first == ("0", 0)
    middle = cur.fetchmany(5)
    assert [r[1] for r in middle] == [1, 2, 3, 4, 5]
    rest = cur.fetchall()
    assert len(rest) == 1994
    for s, i in middle + rest:
        assert s == "a" * (i % 37) + str(i)
    assert cur.fetchone() is None


def test_text_that_is_not_utf8_reads_with_replacement_characters(mem):
    assert mem.execute("SELECT CAST(x'61ff62' AS TEXT)").fetchone() == ("a�b",)


def test_a_result_without_rows_has_its_columns(mem):
    mem.execute("CREATE TABLE m (id INTEGER PRIMARY KEY, s TEXT)")
    cur = mem.execute("SELECT id, s FROM m")
    assert cur.fetchall() == []
    assert [d[0] for d in cur.description] == ["id", "s"]


def test_cypher_values_keep_their_kinds(mem):
    r = mem.cypher("RETURN 1 AS i, 2.5 AS f, 'x' AS s, true AS b, null AS n, [1, 'a'] AS l, {k: 'v'} AS m")
    assert r.single().data() == {"i": 1, "f": 2.5, "s": "x", "b": True, "n": None, "l": [1, "a"], "m": {"k": "v"}}


def test_fetchall_does_not_run_the_garbage_collector_and_leaves_it_as_it_was(mem):
    """The collector is off while many tuples are built, and back as the caller had it (#347).

    On Python 3.11 30,000 tuples made it walk them 85 times (one run for every 700 containers).
    """
    import gc

    mem.execute("CREATE TABLE big(id INTEGER PRIMARY KEY, a INTEGER, s TEXT)")
    mem.executemany("INSERT INTO big VALUES (?, ?, ?)", ((i, i % 90, f"t{i}") for i in range(30000)))

    def collections():
        return sum(s["collections"] for s in gc.get_stats())

    try:
        for state in (True, False):
            gc.enable() if state else gc.disable()
            cursor = mem.execute("SELECT id, a, s FROM big")
            gc.collect()
            before = collections()
            rows = cursor.fetchall()
            assert len(rows) == 30000 and rows[7] == (7, 7, "t7") and gc.isenabled() is state
            assert collections() - before <= 1, "the collector ran while the tuples were built"
            # a few rows are not worth the guard, and read the same
            assert mem.execute("SELECT id FROM big").fetchmany(3) == [(0,), (1,), (2,)]
            assert gc.isenabled() is state
    finally:
        gc.enable()
