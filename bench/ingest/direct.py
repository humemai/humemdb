"""Specialized controls for methods.py, Linux x86-64, fixed non-null benchmark input only."""

import ctypes
import os
import subprocess
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

WIDTH = 768
CASES = {
    "numpy": ("matrix", ("packed", "import_numpy")),
    "views": ("matrix", ("view", "import_numpy")),
    "parquet": ("parquet", ("direct", "8192")),
    "decoder": ("parquet", ("direct", "arrow_rows")),
}


def build(root):
    # Link the same implementation of the file format used by PyArrow.
    lib = Path(pa.get_library_dirs()[0])
    subprocess.run(
        [
            "g++",
            "-std=c++20",
            "-O3",
            "-shared",
            "-fPIC",
            "-I",
            pa.get_include(),
            str(Path(__file__).with_name("direct.cc")),
            str(lib / "libparquet.so.2700"),
            str(lib / "libarrow.so.2700"),
            "-o",
            str(root / "direct.so"),
        ],
        check=True,
    )


def native(root):
    decode = ctypes.CDLL(str(root / "direct.so")).read_vectors
    decode.argtypes = [
        ctypes.c_char_p,
        ctypes.c_int64,
        np.ctypeslib.ndpointer(np.int64, ndim=1, flags=("C_CONTIGUOUS", "WRITEABLE")),
        np.ctypeslib.ndpointer(np.float32, ndim=2, flags=("C_CONTIGUOUS", "WRITEABLE")),
    ]
    decode.restype = ctypes.c_int

    def read(source, rows):
        keys = np.empty(rows, dtype=np.int64)
        matrix = np.empty((rows, WIDTH), dtype=np.float32)
        result = decode(os.fsencode(source), rows, keys, matrix)
        if result:
            raise ValueError(f"unexpected Parquet fixture ({result})")
        return keys, matrix

    return read


def arrow_rows(source, rows):
    with pq.ParquetFile(source) as file:
        (batch,) = file.iter_batches(batch_size=rows, use_threads=False)
        batch.validate(full=True)
        vectors = batch.column(1)
        if vectors.null_count or vectors.type.list_size != WIDTH or batch.num_rows != rows:
            raise ValueError("unexpected Arrow fixture")
        return batch.column(0).to_numpy(), vectors.flatten().to_numpy().reshape(rows, WIDTH)


def prepare(source, ids, method, decode):
    if method in ("packed", "view"):
        values = np.asarray(ids, dtype=np.int64), np.fromfile(source, dtype="<f4").reshape(len(ids), WIDTH)

    def insert(db):
        keys, matrix = values if method in ("packed", "view") else decode(source, len(ids))
        if not np.isfinite(matrix).all():
            raise ValueError("non-finite vector")
        pairs = ((int(i), row if method == "view" else row.tobytes()) for i, row in zip(keys, matrix, strict=True))
        return db.executemany("INSERT INTO t(id,v) VALUES (?,?)", pairs).rowcount

    return insert
