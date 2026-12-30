"""Optional bulk transfers for embedded and HTTP connections. Paths are local to the caller."""

import inspect
import os
import tempfile
from pathlib import Path

from . import Connection

_DEFAULT_BATCH_SIZE = object()


def _check_connection(conn):
    if inspect.iscoroutinefunction(conn.import_arrow):
        raise TypeError("use a synchronous connection from humemdb.connect for bulk imports")


def _validated_batches(parquet, batch_size):
    for batch in parquet.iter_batches(batch_size=batch_size):
        # The Arrow C stream expects valid buffers, including UTF-8 for string columns.
        batch.validate(full=True)
        yield batch


def import_parquet(conn, path, *, batch_size=_DEFAULT_BATCH_SIZE, **target):
    """Read a local Parquet file in batches of 2,048 rows embedded or 65,536 over HTTP by default.

    The target and transaction follow conn.import_arrow.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    _check_connection(conn)
    if batch_size is _DEFAULT_BATCH_SIZE:
        # Keep HTTP uploads within their existing budget for repeated dictionaries and batch metadata.
        batch_size = 2048 if isinstance(conn, Connection) else 65536
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be a positive number of rows")
    with Path(path).open("rb") as source, pq.ParquetFile(source) as parquet:
        batches = _validated_batches(parquet, batch_size)
        with pa.RecordBatchReader.from_batches(parquet.schema_arrow, batches) as reader:
            return conn.import_arrow(reader, **target)


def import_numpy(conn, matrix, *, ids, table, key="id", column="embedding", on_conflict="fail"):
    """Load a contiguous float32 matrix and a matching integer ID array as one table import.

    Each row is one vector. Leave both arrays unchanged until the import returns.
    """
    _check_connection(conn)
    import numpy as np
    import pyarrow as pa

    if (
        not isinstance(matrix, np.ndarray)
        or np.ma.isMaskedArray(matrix)
        or matrix.dtype != np.float32
        or matrix.ndim != 2
        or not matrix.flags.c_contiguous
        or not 0 < matrix.shape[1] <= 2**31 - 1
    ):
        raise ValueError("matrix must be a C-contiguous two-dimensional float32 array with a positive vector width")
    if (
        not isinstance(ids, np.ndarray)
        or np.ma.isMaskedArray(ids)
        or ids.ndim != 1
        or ids.dtype.kind not in "iu"
        or not ids.dtype.isnative
        or len(ids) != len(matrix)
    ):
        raise ValueError("ids must be a one-dimensional native integer array with one ID per vector")
    if (
        not isinstance(key, str)
        or not isinstance(column, str)
        or not key
        or not column
        or key.encode().lower() == column.encode().lower()
    ):
        raise ValueError("key and column must be distinct, nonempty column names")
    flat = np.asarray(matrix).reshape(-1)
    vectors = pa.FixedSizeListArray.from_arrays(pa.array(flat), matrix.shape[1])
    data = pa.table([pa.array(ids), vectors], names=[key, column])
    return conn.import_arrow(data, table=table, key=key, on_conflict=on_conflict)


def export_parquet(data, path):
    """Write an Arrow stream, table or embedded cursor to a new local file. Return the row count.

    A HumemDB query already holds its result in memory. For larger exports pass a RecordBatchReader
    that produces bounded batches with the same schema. Reading a cursor consumes its remaining rows.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    if getattr(data, "truncated", False) is True:
        raise ValueError("cannot export a truncated result, adjust the query or limits")
    destination = Path(path).absolute()
    if os.path.lexists(destination):
        raise FileExistsError(destination)
    # Publish only a complete file. Linking also refuses a destination created during the export.
    with tempfile.TemporaryDirectory(dir=destination.parent) as directory:
        staged = Path(directory) / "output.parquet"
        # Keep each batch's true schema visible to the writer. Re-exporting a reader over the
        # C stream would reinterpret every batch using only the stream's initial schema.
        stream = data if isinstance(data, pa.RecordBatchReader) else pa.RecordBatchReader.from_stream(data)
        with stream as reader, staged.open("xb") as file, pq.ParquetWriter(file, reader.schema) as writer:
            rows = 0
            try:
                for batch in reader:
                    writer.write_batch(batch)
                    rows += batch.num_rows
            except pa.ArrowInvalid as error:
                # The Arrow C stream can only carry a producer's Python exception as text.
                if str(error).rstrip().rpartition("\n")[2].partition(":")[0] == "KeyboardInterrupt":
                    raise KeyboardInterrupt from None
                raise
        os.link(staged, destination)
    return rows
