"""Paired Parquet and text reads on Linux. Only these benchmarks need the Python duckdb package."""

import csv
import json

import numpy as np
import pyarrow as pa
import pyarrow.csv as pc
import pyarrow.json as pj
import pyarrow.parquet as pq
from humemdb.bulk import import_parquet

import ingest

BATCH = 2048
ROWS = {"numeric": 32769, "strings": 32769, "embeddings": 8193}
TEXT = {"typed_csv": "csv", "typed_lines": "jsonl", "typed_array": "json"}
TEXT_CASES = {
    f"{fmt}_{method}": (kind, ("file", method))
    for kind, fmt in TEXT.items()
    for method in (("duck",) if fmt == "json" else ("duck", "arrow"))
}


def text_fixture(source, ids):
    fmt = TEXT[source.name]
    with source.open("w", newline="", encoding="utf-8") as file:
        names = ("id", "label", "score")
        if fmt == "csv":
            writer = csv.writer(file)
            writer.writerow(names)
            writer.writerows(map(ingest.scalar, ids))
            return
        objects = (dict(zip(names, ingest.scalar(i), strict=True)) for i in ids)
        if fmt == "json":
            file.write("[")
        for index, obj in enumerate(objects):
            if index:
                file.write("," if fmt == "json" else "\n")
            json.dump(obj, file, ensure_ascii=False, separators=(",", ":"))
        file.write("]\n" if fmt == "json" else "\n")


def text_import(db, source, method):
    import duckdb

    fmt = TEXT[source.name]
    if method == "file":
        return db.import_file(source, format=fmt, table="t").rows
    if method == "arrow":
        schema = pa.schema([("id", pa.int64()), ("label", pa.string()), ("score", pa.float64())])
        if fmt == "csv":
            reader = pc.read_csv(source, convert_options=pc.ConvertOptions(column_types=schema))
        elif fmt == "jsonl":
            reader = pj.read_json(
                source, parse_options=pj.ParseOptions(explicit_schema=schema, unexpected_field_behavior="error")
            )
        else:
            raise ValueError(fmt)
        return db.import_arrow(reader, table="t").rows
    if method != "duck":
        raise ValueError(method)
    types = {"id": "BIGINT", "label": "VARCHAR", "score": "DOUBLE"}
    with duckdb.connect(config={"threads": 2}) as conn:
        if fmt == "csv":
            relation = conn.read_csv(
                str(source), columns=types, hive_partitioning=False, header=True, delimiter=",", auto_detect=False
            )
        else:
            relation = conn.read_json(
                str(source),
                columns=types,
                hive_partitioning=False,
                format="newline_delimited" if fmt == "jsonl" else "array",
            )
        with relation.to_arrow_reader(BATCH) as reader:
            return db.import_arrow(reader, table="t").rows


SCHEMA = {
    **dict.fromkeys(TEXT, "id INTEGER PRIMARY KEY, label TEXT, score REAL"),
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
    if source.name in TEXT:
        return text_fixture(source, ids)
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
    if kind in TEXT:
        return ingest.verify(db, rows, False)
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
    if source.name in TEXT:
        return lambda db: text_import(db, source, method)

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
