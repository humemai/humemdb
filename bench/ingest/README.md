# Matched bulk imports

Run from the repository root on Linux with Python 3.11 or later. Set `TMPDIR` to a writable local SSD directory with room for the fixtures, the database, and the HTTP upload copies. Keep the client and server in one fresh cgroup with the same CPU and memory limits for both modes. The commands below use cached packages. Omit `--offline` to populate the cache.

```sh
uv run --offline --no-project --with humemdb==0.10.0 --with pyarrow==27.0.0 --with httpx2==2.18.4 python -I bench/ingest/ingest.py --smoke
uv run --offline --no-project --python 3.14 --with numpy==2.6.0 --with humemdb==0.10.0 --with pyarrow==27.0.0 --with httpx2==2.18.4 python -m unittest discover -s bench/ingest
```

The unit tests include the NumPy fixtures below and use Python 3.14. The smoke check imports seven rows in batches of three, verifies each case once, and emits no timings. For a full run, use this command inside the benchmark job. The kit caps the row count at 250,000 to keep each vector upload within the 1 GiB request limit.

```sh
uv run --offline --no-project --with humemdb==0.10.0 --with pyarrow==27.0.0 --with httpx2==2.18.4 python -I bench/ingest/ingest.py --rows 100000 --batch 2048 > ingest.jsonl
```

The script generates five files once and records their SHA-256 hashes and lengths. Within each format both modes read the same bytes in the same order. CSV, JSON Lines, and Arrow IPC encode the same integer IDs, quoted Unicode strings, and exact binary fractions. The raw little-endian matrix and Parquet hold the same 768-component float32 vectors. The matrix takes IDs from row positions. Both vector paths use fixed-size lists and a BLOB destination, as required by the 0.10.0 importer. The benchmark measures storage without a vector index.

CSV and JSON Lines use `import_file`. The other paths pass an IPC reader, a table built from the matrix, or a single-threaded `pyarrow.dataset` Parquet scanner to `import_arrow`. The batch size sets fixture batch and Parquet row group sizes and the scanner batch size. The matrix is read whole.

Each trial uses a fresh process, empty database, and precreated table with a primary key. HTTP starts a separate loopback server. Both use relaxed durability. The script requests eviction of the input file with `POSIX_FADV_DONTNEED` before each timed trial. This is advisory. Record actual cache residency separately if claiming cold storage.

Timing starts before opening the input and stops when the single atomic import returns after commit. This includes decoding, Arrow conversion, HTTP staging and transfer, and server work. Setup, shutdown, and checks are outside the timer. A second import with a new ID followed by a duplicate must fail and leave the new ID absent. The script then reopens the database locally and checks the row count and every value, including exact vector bytes. Any failure stops the run before summaries.

The JSON Lines output includes each timed import’s start (Unix nanoseconds), duration (seconds), host, affinity, available cgroup limits, versions, server options, and input hashes. Record the job's hardware and parent limits alongside it. Each format has three trials per mode, alternating which mode runs first. Summaries give the median and range of individual measurements. Input MiB/s uses the source file length, excluding HTTP framing and any expanded Arrow stream. Client CPU includes all embedded work. HTTP server CPU uses the child process's user and system ticks. RSS is each process's high-water mark through import, including startup. The optional scope peak is the cgroup's cumulative memory peak for the whole run, including generation, verification, and file cache.

## Comparing methods

Use [methods.py](methods.py) with a Linux build containing [the bulk helpers](../../crates/humemdb-python/python/humemdb/bulk.py). The published 0.10.0 wheel predates these helpers. Set `WHEEL` to the absolute path of the wheel under test and record its SHA-256 and source revision.

```sh
uv run --offline --no-project --python 3.14 --with "$WHEEL" --with pyarrow==27.0.0 --with numpy==2.6.0 --with httpx2==2.18.4 python -I bench/ingest/methods.py --smoke
```

Omit `--smoke` for timing. Save stdout as JSON Lines. Use local SSD scratch and set `OPENBLAS_NUM_THREADS=1` and `OMP_NUM_THREADS=1`. Record host telemetry and the joint CPU and memory limits for the client and any server. Keep ordinary shared runs together and report overlap.

| Input | A | B |
| --- | --- | --- |
| 8,192 in-memory NumPy vectors | `executemany` with packed bytes per row | `import_numpy` |
| 100,000 CSV rows | PyArrow `open_csv` with explicit types, then `import_arrow` | `import_file` |
| 65,536 Parquet vectors | `import_parquet` with 65,536 rows per batch | Same with 2,048 |

Both vector cases use 768 float32 components. The generated data repeats values and compresses unusually well. Matrix timing begins with the IDs and matrix in memory. File timing includes opening and decoding after requesting eviction. Each method includes conversion and one commit in a fresh database. Each trial checks a duplicate rollback with the same method and verifies every value after reopen. HTTP counts application body bytes in both directions, excluding headers and framing. RSS includes process startup. Client and server peaks can occur at different times.

For each input and mode separately, divide the sum of the two B times by the sum of the two A times within each ABBA block. Start with three blocks. Add two if the direction is inconsistent, any ratio equals one, or the largest ratio exceeds 1.10 times the smallest. Report the median and range across all blocks. A failed trial stops the run. The seven-row smoke runs each method once without timings.

## Without intermediate Arrow batches

Add `--bypass` to the [paired command](#comparing-methods) for four vector comparisons. Run on Linux x86-64 with a C++20 `g++`, the pinned PyArrow wheel, and an executable temporary directory. The driver compiles [a small reader](direct.cc) there before timing. It accepts only the generated fixture and ships with no HumemDB package.

| Case | A, no Arrow batches | B |
| --- | --- | --- |
| `numpy` | Each NumPy row as packed bytes to `executemany` | `import_numpy` |
| `views` | Each NumPy row as a float32 buffer to `executemany` | `import_numpy` |
| `parquet` | Direct Parquet columns to NumPy, then packed SQL rows | `import_parquet` |
| `decoder` | Same direct reader and packed SQL rows | PyArrow batch to NumPy, then the same packed SQL rows |

Each input contains 8,192 IDs with 768 finite float32 values each. Parquet uses four row groups and a single output batch. All SQL paths check finiteness in NumPy. Both bulk helpers check it in Rust. Both readers use the Parquet library from PyArrow. The direct reader uses its low-level column API and Arrow file I/O, skipping the intermediate Arrow arrays. Every process imports the same dependencies.

The `decoder` case holds the write API fixed and includes both reading and inserting. Reader validation and allocation still differ. The other cases compare whole APIs. In particular, HTTP `executemany` sends JSON with base64 blobs and a SQL statement per row in one request. The bulk helpers send binary Arrow IPC. These measurements do not isolate serialization cost or predict the speed of a dedicated server endpoint for Parquet files.

## Comparing Parquet decoders with one Rust writer

[Experiment #1250](https://github.com/humemai/humemdb/issues/1250) compares `import_parquet` (A) with a fixture-only C++ column reader feeding Rust `RowSource` (B). Both use the same embedded Python binding and database writer. The experiment adds a private method only to a disposable source copy. Use generated inputs only. The reader assumes their schema and rejects many valid Parquet files.

On Linux x86-64, use the repository Rust toolchain, g++ with C++20, and a fresh directory on SSD. Run from the repository root in Bash. The installed package supplies Python metadata. The local build supplies the code for both arms.

```bash
set -euo pipefail
work=$(mktemp -d)
kit=bench/ingest/same_writer
envcmd=(uv run --no-project --python 3.14 --with humemdb==0.10.0 --with pyarrow==27.0.0 --with numpy==2.6.0 --with httpx2==2.18.4)
git archive --format=tar.gz HEAD > "$work/source.tar.gz"
"${envcmd[@]}" bash "$kit/build.sh" "$work/source.tar.gz" "$work/tree"
export PYTHONPATH="$work/tree/crates/humemdb-python/python"
LD_LIBRARY_PATH=$("${envcmd[@]}" python -I -c 'import pyarrow; print(pyarrow.get_library_dirs()[0])')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
export LD_LIBRARY_PATH
"${envcmd[@]}" python -s "$kit/compare.py" --smoke
```

The smoke checks integers, nullable dictionary strings, and float32 vectors. Both paths must reject a duplicate in the final row and preserve the original rows after reopen. Remove `--smoke` for the [paired protocol](#comparing-methods). Keep `verified_rollback` records separate from timing. Each fresh process hashes the input to warm it, measures file open through commit, then verifies every row and database integrity. RSS includes process startup. A B/A elapsed ratio below one favors B. Check the same-method controls before interpreting a difference.

## Comparing general Parquet readers

Use the same [paired protocol](#comparing-methods) with the Python DuckDB package installed only for this client benchmark. Set `WHEEL` as above. Drop `--smoke` for timing.

```sh
uv run --offline --no-project --python 3.14 --with "$WHEEL" --with duckdb==2.0.1 --with pyarrow==27.0.0 --with numpy==2.6.0 --with httpx2==2.18.4 python -I bench/ingest/methods.py --readers --smoke
```

| Pair | A | B | Held fixed |
| --- | --- | --- | --- |
| `sql` | DuckDB `fetchmany` | PyArrow batches to Python lists | SQL statement, vector packing, and one `executemany` |
| `bulk` | DuckDB `to_arrow_reader` | HumemDB `import_parquet` using PyArrow | HumemDB Arrow importer |
| `bridge` | DuckDB rows to SQL | DuckDB Arrow stream to bulk import | Parquet engine and input file |

Each full comparison loads a Zstandard-compressed file with 4,096-row groups in batches of up to 2,048 rows. Numeric and text files contain 32,769 integer IDs with nullable scores. Text adds a nullable Unicode string. The vector file contains 8,193 IDs and 768-dimensional float32 vectors. Both DuckDB paths cast lists to fixed-size arrays. Verification checks values after reopening, including exact vector bytes.

DuckDB reads only the input file. It never opens the destination database. Each trial imports the same dependencies before timing. Both readers have two CPU threads available. Timings include opening and closing a DuckDB connection when used. SQL builds Python rows, including a list of floats for each vector. HTTP uses JSON for SQL and Arrow IPC for bulk uploads. Interpret each result as a comparison of complete paths, including conversion, validation, and commit.

## Comparing CSV and JSON readers

Use `--text` in place of `--readers` in the [Parquet command](#comparing-general-parquet-readers). The same paired protocol measures 100,000 rows with integer IDs, quoted Unicode strings, and binary fractions. CSV, JSON Lines, and JSON arrays encode the same rows.

A uses `import_file` with the original bytes. B supplies the known schema and uses `import_arrow` with one of these readers.

- `duck` reads each format with DuckDB and exports Arrow batches of up to 2,048 rows.
- `arrow` reads CSV and JSON Lines into a PyArrow table using `read_csv` or `read_json`. The table stays in memory during the import.

Both client readers have two CPU threads available. On HTTP, A uploads the original file for server parsing and B sends Arrow IPC. This measures the cost of the whole import including schema inference where used. Check the [file import rules](../../docs/data-models.md) before substituting a typed reader on other inputs. Large integers, missing fields, nested values, or ambiguous strings may change the result.
