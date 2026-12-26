"""`Connection.import_file` (#751): a CSV, JSON Lines, or JSON array file into a table, documents,
graph nodes, or graph relationships, all rows or none, in chunks."""

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

import humemdb


@pytest.fixture
def conn(path):
    c = humemdb.connect(str(path))
    yield c
    c.close()


def count(c, table):
    return c.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_a_table_is_made_from_the_file_and_the_result_says_what_it_made(conn, tmp_path):
    f = tmp_path / "orders.csv"
    f.write_text("id,customer,zip,total\n1,Ada,007,19.5\n2,Grace,12,5\n3,Linus,3,\n")
    done = conn.import_file(f, table="orders", key="id")  # a Path, and a str below
    assert (done.rows, done.name, done.created, done.skipped) == (3, "orders", True, 0)
    assert done.columns == [("id", "INTEGER"), ("customer", "TEXT"), ("zip", "TEXT"), ("total", "REAL")]
    assert done.statement.startswith('CREATE TABLE "orders"')
    assert conn.execute("SELECT zip, total FROM orders ORDER BY id").fetchall() == [
        ("007", 19.5),
        ("12", 5.0),
        ("3", None),
    ]
    again = conn.import_file(str(f), table="orders", on_conflict="ignore")
    assert (again.rows, again.skipped, again.created, again.statement) == (3, 3, False, None)


def test_a_bad_row_raises_data_error_with_its_line_and_keeps_nothing(conn, tmp_path):
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)")
    f = tmp_path / "t.csv"
    f.write_text('id,n\n1,5\n2,"6"\n3,abc\n')
    with pytest.raises(humemdb.DataError, match="line 4.*column n.*abc"):
        conn.import_file(f, table="t")
    assert count(conn, "t") == 0


def test_inside_a_block_a_failed_import_undoes_only_itself(conn, tmp_path):
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
    good, bad = tmp_path / "good.csv", tmp_path / "bad.csv"
    good.write_text("id\n1\n2\n")
    bad.write_text("id\n3\n1\n")
    with conn.transaction():
        conn.import_file(good, table="t")
        with pytest.raises(humemdb.DataError, match="line 3"):
            conn.import_file(bad, table="t")
        conn.execute("INSERT INTO t VALUES (10)")
    assert conn.execute("SELECT id FROM t ORDER BY id").fetchall() == [(1,), (2,), (10,)]
    with pytest.raises(RuntimeError):
        with conn.transaction():
            conn.import_file(tmp_path / "good.csv", table="other")
            raise RuntimeError("roll back the block")
    assert conn.execute("SELECT count(*) FROM sqlite_master WHERE name = 'other'").fetchone() == (0,)


def test_graph_documents_and_the_calls_that_are_wrong(conn, tmp_path):
    (tmp_path / "p.csv").write_text("id,name\n1,Ada\n2,Grace\n")
    (tmp_path / "k.csv").write_text("a,b\n1,2\n")
    (tmp_path / "e.jsonl").write_text('{"user": "u1"}\n{"user": "u2"}\n')
    conn.import_file(tmp_path / "p.csv", node="Person", key="id")
    conn.import_file(
        tmp_path / "k.csv", relationship="KNOWS", source="Person", target="Person", source_key="a", target_key="b"
    )
    assert conn.cypher("MATCH (a:Person)-[:KNOWS]->(b) RETURN a.name AS a, b.name AS b").data() == [
        {"a": "Ada", "b": "Grace"}
    ]
    assert conn.import_file(tmp_path / "e.jsonl", documents="event").rows == 2
    with pytest.raises(humemdb.ProgrammingError, match="exactly one"):
        conn.import_file(tmp_path / "p.csv")
    with pytest.raises(humemdb.ProgrammingError, match="key="):
        conn.import_file(tmp_path / "p.csv", documents="x", key="id")
    with pytest.raises(humemdb.ProgrammingError, match="on_conflict"):
        conn.import_file(tmp_path / "p.csv", table="x", on_conflict="merge")
    with pytest.raises(humemdb.ProgrammingError, match="columns are a, b.*source_key='a', target_key='b'"):
        conn.import_file(tmp_path / "k.csv", relationship="KNOWS", source="Person", target="Person")
    with pytest.raises(humemdb.DataError, match="not a regular file"):
        conn.import_file(tmp_path, table="x", format="csv")  # a folder; a pipe or a device is the same
    with pytest.raises(humemdb.DataError, match="cannot open"):
        conn.import_file(tmp_path / "missing.csv", table="x")


def test_load_csv_stays_refused_and_names_the_function(conn):
    with pytest.raises(humemdb.NotSupportedError, match="import_file"):
        conn.cypher("LOAD CSV FROM 'x.csv' AS row RETURN row")


def test_a_json_array_of_numbers_goes_into_a_vector_column(conn, tmp_path):
    conn.execute("CREATE TABLE m(id INTEGER PRIMARY KEY, embedding BLOB)")
    f = tmp_path / "m.json"
    f.write_text('[{"id": 1, "embedding": [1, 0, 0]}, {"id": 2, "embedding": [0, 1, 0]}]')
    assert conn.import_file(f, table="m").rows == 2
    nearest = conn.execute(
        "SELECT id FROM m ORDER BY vector_distance(embedding, vector_from_json('[0, 1, 0]'), 'cosine') LIMIT 1"
    ).fetchone()
    assert nearest == (2,)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads /proc")
def test_peak_memory_does_not_grow_with_the_file(tmp_path):
    """The file is much larger than the memory that the import may take."""
    script = textwrap.dedent(
        """
        import sys, humemdb
        def kb(k):
            return int(next(l for l in open('/proc/self/status') if l.startswith(k)).split()[1])
        path, source = sys.argv[1], sys.argv[2]
        c = humemdb.connect(path)
        open('/proc/self/clear_refs', 'w').write('5')
        base = kb('VmRSS')
        done = c.import_file(source, table="t", key="id")
        print((kb('VmHWM') - base) / 1024, done.rows)
        """
    )
    sizes = {}
    for n in (200_000, 800_000):
        f = tmp_path / f"big{n}.csv"
        with f.open("w") as out:
            out.write("id," + ",".join(f"c{i}" for i in range(11)) + "\n")
            for i in range(n):
                out.write(f"{i}," + ",".join(f"value {j} of row {i}" for j in range(11)) + "\n")
        sizes[n] = f.stat().st_size / 2**20
        out = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path / f"db{n}.db"), str(f)],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.split()
        sizes[n] = (sizes[n], float(out[0]), int(out[1]))
    (_, small_peak, _), (large_mib, large_peak, rows) = sizes[200_000], sizes[800_000]
    assert rows == 800_000 and large_mib > 150
    # four times the file, and the peak stays the engine's own: far below the size of the file
    assert large_peak < 60 and large_peak < small_peak + 25, (sizes, Path(tmp_path).name)
    assert large_peak < large_mib / 3


def test_json_columns_follow_the_file_and_a_negative_huge_integer_stays_text(conn, tmp_path):
    f = tmp_path / "o.jsonl"
    f.write_text('{"zeta": 1, "alpha": -9223372036854775809, "id": 1}\n')
    done = conn.import_file(f, table="o", key="id")
    assert done.columns == [("zeta", "INTEGER"), ("alpha", "TEXT"), ("id", "INTEGER")]
    assert conn.execute("SELECT alpha FROM o").fetchone() == ("-9223372036854775809",)


def test_a_node_label_with_a_space_is_imported(conn, tmp_path):
    f = tmp_path / "t.csv"
    f.write_text("id,name\n1,Ada\n")
    assert conn.import_file(f, node="old town", key="id").name == "old town"
    assert conn.cypher("MATCH (n:`old town`) RETURN n.name AS name").data() == [{"name": "Ada"}]
