"""Run with uv run --with pyarrow --with numpy python examples/bulk.py from the Python crate."""

from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np

import humemdb
from humemdb.bulk import export_parquet, import_numpy, import_parquet


def main():
    with TemporaryDirectory() as work:
        path = Path(work) / "vectors.parquet"
        db = humemdb.connect(":memory:")
        try:
            vectors = np.array([[1, 0], [0, 1]], dtype=np.float32)
            import_numpy(db, vectors, ids=np.array([7, 9]), table="items")
            rows = export_parquet(db.read("SELECT id, embedding FROM items ORDER BY id"), path)
            loaded = import_parquet(db, path, table="restored", key="id")
            assert rows == loaded.rows == 2
            assert db.read("SELECT embedding FROM restored WHERE id = 9").fetchone()[0] == vectors[1].tobytes()
            print(f"Restored {rows} vectors")
        finally:
            db.close()


if __name__ == "__main__":
    main()
