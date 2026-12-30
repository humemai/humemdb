"""Paired Parquet reads on Linux. Only this benchmark needs the Python duckdb package."""

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from humemdb.bulk import import_parquet

import ingest

BATCH = 2048
ROWS = {"numeric": 32769, "strings": 32769, "embeddings": 8193}
SCHEMA = {
    "numeric": "id INTEGER PRIMARY KEY, score REAL",
    "strings": "id INTEGER PRIMARY KEY, label TEXT, score REAL",
    "embeddings": "id INTEGER PRIMARY KEY, v BLOB",
}
PAIRS = {
    "sql": ("duck_rows", "pyarrow_rows"),
    "bulk": ("duck_bulk", "pyarrow_bulk"),
    "bridge": ("duck_rows", "duck_bulk"),
}
CASES = {f"{kind}_{pair}": (kind, arms) for kind in ROWS for pair, arms in PAIRS.items()}


def values(kind, ids):
    keys = np.asarray(ids, dtype=np.int64)
    if kind == "embeddings":
        # Reproducible, not constant or repeated vector tails.
        rng = np.random.default_rng(int(keys[0]))
        return keys, rng.standard_normal((len(keys), ingest.DIM), dtype=np.float32)
    scores = [None if i % 11 == 0 else (i % 1024) / 8 for i in ids]
    if kind == "numeric":
        return keys, scores
    labels = [None if i % 7 == 0 else f'row "{i}", café ' + ("x" * (i * 73 % 256)) for i in ids]
    return keys, labels, scores


def fixture(source, ids):
    kind = source.name
    columns = values(kind, ids)
    data = {"id": columns[0]}
    if kind == "embeddings":
        data["v"] = pa.FixedSizeListArray.from_arrays(pa.array(columns[1].ravel()), ingest.DIM)
    else:
        if kind == "strings":
            data["label"] = pa.array(columns[1], type=pa.string())
        data["score"] = pa.array(columns[-1], type=pa.float64())
    pq.write_table(pa.table(data), source, row_group_size=4096, compression="zstd")


def verify(db, rows, kind):
    if db.execute("SELECT COUNT(*) FROM t").fetchone() != (rows,):
        raise ValueError("row count mismatch")
    columns = values(kind, range(rows))
    for start in range(0, rows, 1024):
        stop = min(rows, start + 1024)
        actual = db.execute("SELECT * FROM t WHERE id >= ? AND id < ? ORDER BY id", (start, stop)).fetchall()
        if kind == "embeddings":
            expected = [(i, columns[1][i].tobytes()) for i in range(start, stop)]
        else:
            expected = list(zip(*(col[start:stop] for col in columns), strict=True))
        if actual != expected:
            raise ValueError(f"{kind} value mismatch at rows {start} through {stop - 1}")


def arrow_rows(source):
    with pq.ParquetFile(source) as file:
        for batch in file.iter_batches(batch_size=BATCH):
            batch.validate(full=True)
            yield from zip(*(col.to_pylist() for col in batch.columns), strict=True)


def duck_rows(conn, source, projection):
    result = conn.execute(f"SELECT {projection} FROM read_parquet(?, hive_partitioning=false)", [str(source)])
    while part := result.fetchmany(BATCH):
        yield from part


def vectors(rows):
    for key, vector in rows:
        a = np.asarray(vector, dtype=np.float32)
        if a.shape != (ingest.DIM,) or not np.isfinite(a).all():
            raise ValueError("bad vector")
        yield key, a.tobytes()


def prepare(source, method):
    import duckdb

    kind = source.name
    projection = f"id, v::FLOAT[{ingest.DIM}] AS v" if kind == "embeddings" else "*"
    sql = "INSERT INTO t VALUES (?,?,?)" if kind == "strings" else "INSERT INTO t VALUES (?,?)"

    def write(db, rows):
        return db.executemany(sql, vectors(rows) if kind == "embeddings" else rows).rowcount

    def insert(db):
        if method == "pyarrow_bulk":
            return import_parquet(db, source, table="t", batch_size=BATCH).rows
        if method == "pyarrow_rows":
            return write(db, arrow_rows(source))
        with duckdb.connect(config={"threads": 2}) as conn:
            if method == "duck_rows":
                return write(db, duck_rows(conn, source, projection))
            if method != "duck_bulk":
                raise ValueError(method)
            table = conn.read_parquet(str(source), hive_partitioning=False).project(projection)
            with table.to_arrow_reader(BATCH) as reader:
                return db.import_arrow(reader, table="t").rows

    return insert
