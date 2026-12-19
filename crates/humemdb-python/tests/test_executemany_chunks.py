"""`executemany` inserts in chunks inside one transaction (#750): memory does not grow with the
number of rows, and the call stays all or nothing. The calls here are larger than one chunk
(10,000 rows), except where a test says it is small."""

import subprocess
import sys
import textwrap
import time

import pytest

import humemdb

N = 25_000  # more than two chunks
INSERT = "INSERT INTO t VALUES (?, ?)"


@pytest.fixture
def conn(path):
    c = humemdb.connect(str(path))
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    yield c
    c.close()


def count(c):
    return c.execute("SELECT count(*) FROM t").fetchone()[0]


def rows(n, start=0):
    for i in range(start, start + n):
        yield (i, f"row {i}")


def test_a_generator_and_a_list_insert_every_row_and_count_them_all(conn):
    cur = conn.executemany(INSERT, rows(N))
    assert (cur.rowcount, cur.lastrowid, count(conn)) == (N, N - 1, N)
    cur = conn.executemany(INSERT, list(rows(N, N)))
    assert (cur.rowcount, cur.lastrowid, count(conn)) == (N, 2 * N - 1, 2 * N)


def test_exactly_one_chunk_and_zero_rows_behave_as_before(conn):
    assert conn.executemany(INSERT, rows(10_000)).rowcount == 10_000
    cur = conn.executemany(INSERT, [])
    assert cur.rowcount == -1 and count(conn) == 10_000
    with conn.transaction():
        assert conn.executemany(INSERT, iter(())).rowcount == -1


def test_an_error_in_a_late_row_leaves_nothing_and_has_the_error_of_a_small_call(conn):
    conn.execute(INSERT, (N - 5, "taken"))
    with pytest.raises(humemdb.IntegrityError) as big:
        conn.executemany(INSERT, rows(N))
    assert count(conn) == 1
    with pytest.raises(humemdb.IntegrityError) as small:
        conn.executemany(INSERT, [(0, "a"), (N - 5, "b")])
    assert type(big.value) is type(small.value) and str(big.value) == str(small.value)
    assert count(conn) == 1


def test_an_exception_of_the_generator_after_chunks_leaves_nothing(conn):
    def broken():
        yield from rows(N)
        raise ValueError("generator failed")

    with pytest.raises(ValueError, match="generator failed"):
        conn.executemany(INSERT, broken())
    assert count(conn) == 0
    assert conn.executemany(INSERT, rows(N)).rowcount == N  # the writer was given back


def test_a_bad_parameter_after_chunks_leaves_nothing(conn):
    bad = [(i, "x") for i in range(N)] + [(N, object())]
    with pytest.raises(Exception):  # the same as a small call: see below
        conn.executemany(INSERT, bad)
    assert count(conn) == 0
    with pytest.raises(Exception):
        conn.executemany(INSERT, [(N, object())])


@pytest.mark.parametrize("big", [True, False])
def test_in_a_block_only_the_call_is_undone(conn, big):
    def broken():
        yield from rows(N if big else 3, start=100)
        raise ValueError("generator failed")

    with conn.transaction():
        conn.execute(INSERT, (1, "earlier"))
        with pytest.raises(ValueError):
            conn.executemany(INSERT, broken())
        assert count(conn) == 1
        with pytest.raises(humemdb.IntegrityError):
            conn.executemany(INSERT, [(200, "a"), (1, "dup")] if not big else list(rows(N, start=200)) + [(1, "dup")])
        assert count(conn) == 1
        assert conn.executemany(INSERT, rows(N if big else 3, start=500)).rowcount == (N if big else 3)
    assert count(conn) == 1 + (N if big else 3)
    assert conn.execute("SELECT v FROM t WHERE id = 1").fetchone() == ("earlier",)


def test_a_generator_may_read_on_the_same_connection(conn):
    conn.execute(INSERT, (-1, "seed"))
    seen = []

    def reading():
        for i, row in enumerate(rows(N)):
            if i % 10_000 == 5_000:
                seen.append(conn.execute("SELECT count(*) FROM t").fetchone()[0])
            yield row

    conn.executemany(INSERT, reading())
    # outside a block a read sees the last commit: none of this call's rows yet
    assert seen == [1, 1] and count(conn) == N + 1


def test_in_a_block_a_generator_reads_and_writes_in_the_block(conn):
    seen = []

    def using():
        for i, row in enumerate(rows(N)):
            if i == 15_000:
                seen.append(conn.execute("SELECT count(*) FROM t").fetchone()[0])
                conn.execute(INSERT, (-1, "from the generator"))
            yield row

    with conn.transaction():
        conn.executemany(INSERT, using())
    assert seen == [10_000] and count(conn) == N + 1


def test_a_write_from_a_generator_outside_a_block_fails_and_does_not_hang(conn):
    def writing():
        for i, row in enumerate(rows(N)):
            if i == 15_000:
                conn.execute(INSERT, (-1, "from the generator"))
            yield row

    started = time.perf_counter()
    with pytest.raises(humemdb.ProgrammingError, match="holds the writer"):
        conn.executemany(INSERT, writing())
    assert time.perf_counter() - started < 30
    assert count(conn) == 0


def test_ctrl_c_in_the_generator_leaves_nothing(conn):
    def interrupted():
        yield from rows(N)
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        conn.executemany(INSERT, interrupted())
    assert count(conn) == 0
    assert conn.execute("SELECT 41 + 1").fetchone() == (42,)


def test_closing_the_connection_in_the_generator_ends_the_call_with_nothing_kept(path):
    c = humemdb.connect(str(path))
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")

    def closing():
        for i, row in enumerate(rows(N)):
            if i == 15_000:
                c.close()
            yield row

    with pytest.raises(humemdb.ProgrammingError, match="closed"):
        c.executemany(INSERT, closing())
    with humemdb.connect(str(path)) as again:
        assert count(again) == 0


def test_large_values_make_small_chunks(conn):
    blob = "x" * 1_000_000
    cur = conn.executemany(INSERT, ((i, blob) for i in range(40)))
    assert (cur.rowcount, count(conn)) == (40, 40)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads /proc")
@pytest.mark.parametrize("given", ["generator", "list"])
def test_peak_memory_does_not_grow_with_the_rows(tmp_path, given):
    script = textwrap.dedent(
        """
        import sys, humemdb
        def kb(k):
            return int(next(l for l in open('/proc/self/status') if l.startswith(k)).split()[1])
        n, given = int(sys.argv[2]), sys.argv[3]
        c = humemdb.connect(sys.argv[1])
        c.execute("create table t(id integer primary key, " + ", ".join(f"c{i} text" for i in range(11)) + ")")
        def rows():
            for i in range(n):
                yield (i, *(f"value {j} of row {i}" for j in range(11)))
        data = rows() if given == "generator" else list(rows())
        open('/proc/self/clear_refs', 'w').write('5')
        base = kb('VmRSS')
        c.executemany("insert into t values (" + ",".join("?" * 12) + ")", data)
        print((kb('VmHWM') - base) / 1024)
        """
    )

    def peak(n):
        out = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path / f"{given}{n}.db"), str(n), given],
            capture_output=True,
            text=True,
            check=True,
        )
        return float(out.stdout)

    small, large = peak(100_000), peak(400_000)
    # four times the rows: a list holds the rows in Python, so only the engine's share is bounded
    assert large < 60, (small, large)
    if given == "generator":
        assert large < small + 25, (small, large)


def test_a_second_large_call_in_the_same_block_is_refused_and_the_first_goes_on(conn):
    def nesting():
        for i, row in enumerate(rows(N)):
            if i == 15_000:
                with pytest.raises(humemdb.ProgrammingError, match="already running"):
                    conn.executemany(INSERT, rows(N, start=N))
            yield row

    with conn.transaction():
        assert conn.executemany(INSERT, nesting()).rowcount == N
    assert count(conn) == N
