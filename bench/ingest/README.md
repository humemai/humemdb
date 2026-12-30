# Matched bulk imports

Run from the repository root on Linux with Python 3.11 or later. Set `TMPDIR` to a writable local SSD directory with room for the fixtures, the database, and the HTTP upload copies. Keep the client and server in one fresh cgroup with the same CPU and memory limits for both modes. The commands below use cached packages. Omit `--offline` to populate the cache.

```sh
uv run --offline --no-project --with humemdb==0.10.0 --with pyarrow==27.0.0 --with httpx2==2.18.4 python -I bench/ingest/ingest.py --smoke
uv run --offline --no-project --with humemdb==0.10.0 --with pyarrow==27.0.0 --with httpx2==2.18.4 python -m unittest discover -s bench/ingest
```

The smoke check imports seven rows in batches of three, verifies each case once, and emits no timings. For a full run, use this command inside the benchmark job. The kit caps the row count at 250,000 to keep each vector upload within the 1 GiB request limit.

```sh
uv run --offline --no-project --with humemdb==0.10.0 --with pyarrow==27.0.0 --with httpx2==2.18.4 python -I bench/ingest/ingest.py --rows 100000 --batch 2048 > ingest.jsonl
```

The script generates five files once and records their SHA-256 hashes and lengths. Within each format both modes read the same bytes in the same order. CSV, JSON Lines, and Arrow IPC encode the same integer IDs, quoted Unicode strings, and exact binary fractions. The raw little-endian matrix and Parquet hold the same 768-component float32 vectors. The matrix takes IDs from row positions. Both vector paths use fixed-size lists and a BLOB destination, as required by the 0.10.0 importer. The benchmark measures storage without a vector index.

CSV and JSON Lines use `import_file`. The other paths pass an IPC reader, a table built from the matrix, or a single-threaded `pyarrow.dataset` Parquet scanner to `import_arrow`. The batch size sets fixture batch and Parquet row group sizes and the scanner batch size. The matrix is read whole.

Each trial uses a fresh process, empty database, and precreated table with a primary key. HTTP starts a separate loopback server. Both use relaxed durability. The script requests eviction of the input file with `POSIX_FADV_DONTNEED` before each timed trial. This is advisory. Record actual cache residency separately if claiming cold storage.

Timing starts before opening the input and stops when the single atomic import returns after commit. This includes decoding, Arrow conversion, HTTP staging and transfer, and server work. Setup, shutdown, and checks are outside the timer. A second import with a new ID followed by a duplicate must fail and leave the new ID absent. The script then reopens the database locally and checks the row count and every value, including exact vector bytes. Any failure stops the run before summaries.

The JSON Lines output includes each timed import’s start (Unix nanoseconds), duration (seconds), host, affinity, available cgroup limits, versions, server options, and input hashes. Record the job's hardware and parent limits alongside it. Each format has three trials per mode, alternating which mode runs first. Summaries give the median and range of individual measurements. Input MiB/s uses the source file length, excluding HTTP framing and any expanded Arrow stream. Client CPU includes all embedded work. HTTP server CPU uses the child process's user and system ticks. RSS is each process's high-water mark through import, including startup. The optional scope peak is the cgroup's cumulative memory peak for the whole run, including generation, verification, and file cache.
