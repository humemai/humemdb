"""Bulk transfers use the same Rust importer locally and through HTTP."""

from contextlib import closing

import pytest

import humemdb
from humemdb.bulk import export_parquet, import_numpy, import_parquet
from humemdb.testing import server

pa = pytest.importorskip("pyarrow")
np = pytest.importorskip("numpy")


@pytest.fixture(params=["embedded", "http"])
def db(request, path):
    if request.param == "http":
        with server(path) as running, closing(humemdb.connect(running.url, token=running.token)) as handle:
            yield handle
    else:
        with closing(humemdb.connect(path)) as handle:
            yield handle


def test_matrix_and_parquet(db, tmp_path):
    matrix = np.arange(18, dtype=np.float32).reshape(6, 3)
    ids = np.arange(12, dtype=np.int64)[::2]
    result = import_numpy(db, matrix, ids=ids, table="items", key="item", column="vec")
    assert result.rows == 6
    expected = [(int(i), v.tobytes()) for i, v in zip(ids, matrix)]
    assert db.read("SELECT item, vec FROM items ORDER BY item").fetchall() == expected
    dest = tmp_path / "items.parquet"
    vectors = pa.FixedSizeListArray.from_arrays(pa.array(matrix.ravel()), 3)
    assert export_parquet(pa.table({"item": ids, "vec": vectors}), dest) == 6
    assert import_parquet(db, dest, table="other", key="item", batch_size=2).rows == 6
    assert db.read("SELECT item, vec FROM other ORDER BY item").fetchall() == expected


def test_parquet_batches(db, tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    dest = tmp_path / "items.parquet"
    export_parquet(pa.table({"id": np.arange(2049)}), dest)
    sizes = []
    iter_batches = pq.ParquetFile.iter_batches

    def record_batches(parquet, **kwargs):
        for batch in iter_batches(parquet, **kwargs):
            sizes.append(batch.num_rows)
            yield batch

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", record_batches)
    assert import_parquet(db, dest, table="items", key="id").rows == 2049
    assert sizes == ([2048, 1] if isinstance(db, humemdb.Connection) else [2049])

    sizes.clear()
    assert import_parquet(db, dest, table="other", key="id", batch_size=1024).rows == 2049
    assert sizes == [1024, 1024, 1]
    with pytest.raises(ValueError, match="batch_size"):
        import_parquet(db, dest, table="invalid", batch_size=None)


def test_duplicate_rollback(db, tmp_path):
    db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, embedding BLOB)")
    ids = np.array([4, 5, 4])
    matrix = np.ones((3, 5), dtype=np.float32)
    dest = tmp_path / "duplicate.parquet"
    export_parquet(pa.table({"id": ids}), dest)
    with pytest.raises(humemdb.Error):
        import_parquet(db, dest, batch_size=1, table="items", key="id")
    with pytest.raises(humemdb.Error):
        import_numpy(db, matrix, ids=ids, table="items")
    assert db.read("SELECT count(*) FROM items").fetchone() == (0,)
    result = import_numpy(db, matrix, ids=ids, table="items", on_conflict="ignore")
    assert (result.rows, result.skipped) == (3, 1)
    assert db.read("SELECT count(*) FROM items").fetchone() == (2,)


def test_matrix_validation(mem):
    matrix = np.zeros((2, 3), dtype=np.float32)
    ids = np.array([1, 2])
    for invalid in (matrix.T, matrix[0], matrix.astype("float64"), matrix[:, :0], np.ma.array(matrix)):
        with pytest.raises(ValueError, match="matrix"):
            import_numpy(mem, invalid, ids=ids, table="t")
    for invalid in (ids[:1], ids[:, None], ids.astype("float64"), np.ma.array(ids)):
        with pytest.raises(ValueError, match="ids"):
            import_numpy(mem, matrix, ids=invalid, table="t")
    with pytest.raises(ValueError, match="distinct"):
        import_numpy(mem, matrix, ids=ids, table="t", column="ID")


def test_export_cursor_preserves_existing_file(mem, tmp_path):
    dest = tmp_path / "out.parquet"
    assert export_parquet(mem.read("SELECT 1 AS id, NULL AS value"), dest) == 1
    cursor = mem.read("SELECT 2 AS id")
    with pytest.raises(FileExistsError):
        export_parquet(cursor, dest)
    assert cursor.fetchone() == (2,)
    import_parquet(mem, dest, table="t")
    assert mem.read("SELECT * FROM t").fetchall() == [(1, None)]


def test_failed_producer_leaves_no_output(tmp_path):
    batch = pa.record_batch({"id": [1]})

    def batches():
        yield batch
        raise ValueError("broken producer")

    reader = pa.RecordBatchReader.from_batches(batch.schema, batches())
    with pytest.raises(Exception, match="broken producer"):
        export_parquet(reader, tmp_path / "out.parquet")
    assert not list(tmp_path.iterdir())


def test_no_truncated_export(mem, tmp_path):
    with humemdb.limits(max_rows=1):
        cursor = mem.read("SELECT 1 AS n UNION ALL SELECT 2")
    with pytest.raises(ValueError, match="truncated"):
        export_parquet(cursor, tmp_path / "out.parquet")
    assert not list(tmp_path.iterdir())


def test_async_connection_refused_before_open(tmp_path):
    conn = humemdb.connect_async(":memory:")
    with pytest.raises(TypeError, match="synchronous"):
        import_parquet(conn, tmp_path / "unused", table="t")
    with pytest.raises(TypeError, match="synchronous"):
        import_numpy(conn, np.ones((1, 2), dtype="f4"), ids=np.array([1]), table="t")


def test_unaligned_arrays(mem):
    ids = np.frombuffer(b"x" + np.array([3, 5], dtype="i8").tobytes(), offset=1, dtype="i8")
    matrix = np.frombuffer(b"x" + np.arange(6, dtype="f4").tobytes(), offset=1, dtype="f4").reshape(2, 3)
    import_numpy(mem, matrix, ids=ids, table="t", key="i", column="v")
    assert mem.read("SELECT i, v FROM t ORDER BY i").fetchall() == [(3, matrix[0].tobytes()), (5, matrix[1].tobytes())]


def test_mismatched_batch_is_not_reinterpreted_as_integers(tmp_path):
    schema = pa.schema([("x", pa.int64())])
    reader = pa.RecordBatchReader.from_batches(schema, [pa.record_batch({"x": [1.5]})])
    with pytest.raises(ValueError):
        export_parquet(reader, tmp_path / "out.parquet")
    assert not list(tmp_path.iterdir())


def test_interrupt_keeps_no_file(tmp_path):
    batch = pa.record_batch({"x": [1]})

    def batches():
        yield batch
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        export_parquet(pa.RecordBatchReader.from_batches(batch.schema, batches()), tmp_path / "out.parquet")
    assert not list(tmp_path.iterdir())


def test_arrow_capsule_interrupt_keeps_no_file(tmp_path):
    batch = pa.record_batch({"x": [1]})

    def batches():
        yield batch
        raise KeyboardInterrupt

    class Source:
        def __arrow_c_stream__(self, requested_schema=None):
            reader = pa.RecordBatchReader.from_batches(batch.schema, batches())
            return reader.__arrow_c_stream__(requested_schema)

    with pytest.raises(KeyboardInterrupt):
        export_parquet(Source(), tmp_path / "out.parquet")
    assert not list(tmp_path.iterdir())


def test_nullable_vector_round_trip(tmp_path):
    data = pa.table({"v": pa.array([[1.5, 2.0], None, [1.0, 2.0]], type=pa.list_(pa.float32(), 2))})
    dest = tmp_path / "nullable.parquet"
    export_parquet(data, dest)
    import pyarrow.parquet as pq

    assert pq.read_table(dest).equals(data)


def test_parquet_rejects_invalid_text_before_import(mem, tmp_path):
    import pyarrow.parquet as pq

    dest = tmp_path / "text.parquet"
    text = pa.array([b"good", b"\xff"], type=pa.binary()).view(pa.string())
    pq.write_table(pa.table({"label": text}), dest)
    with pytest.raises(humemdb.Error, match="UTF8|UTF-8"):
        import_parquet(mem, dest, table="t", batch_size=1)
    assert mem.read("SELECT name FROM sqlite_schema WHERE name='t'").fetchall() == []
