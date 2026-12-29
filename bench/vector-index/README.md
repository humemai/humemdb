# vector-index

For code widths at matched recall, see the [quantization study](quantization/README.md).

Measures `humemdb-vector` on a file of real vectors: the memory the graph takes per row, recall@10 at several search efforts against the exact answer, the time of an insert of one row in its own transaction, and the bytes it adds to the write-ahead log, with and without the index.

The data is a `.bin` file of the big-ann benchmarks: the number of rows and of dimensions as two little-endian `u32`, then `f32` values. The index uses the cosine distance.

```sh
cargo run --release -p humemdb-vector-index-bench -- BASE.bin QUERIES.bin 100000 DIRECTORY
```

With `--build` it measures an index over rows that are there: the time and the peak memory of the build on a number of threads, and the recall that follows. With `rows` in place of the number it gives the time and the recall of the same rows inserted one by one into an index.

```sh
cargo run --release -p humemdb-vector-index-bench -- --build BASE.bin QUERIES.bin 100000 DIRECTORY 8
```

It writes its database into `DIRECTORY`, which needs about three times the size of the vectors it reads.

## The kit: beside HumemDB 0.7.0

`kit/` measures the vector index of a commit (arm B) against that of HumemDB 0.7.0, vec1 flat (arm A, the published wheel), through the Python package: the same tables, the same statements, the same questions. Each answer is checked against an exact search. A search without a filter walks the graph in B and compares every row in A. Arm G is B built to walk the graph for every filter too; only its searches are measured, and beside B they show from how many selected rows the graph is faster than comparing them.

| cell | what it measures |
| --- | --- |
| `build` | `CREATE VECTOR INDEX` over the rows that are there: time, peak memory, file bytes beside the table without index |
| `first_search`, `search` | the first search of a new connection, then searches with no filter and with filters that keep 10% and 1% of the rows: time, recall@10, memory |
| `write_single`, `write_batch`, `write_end` | insert, update, and delete, one and 1,000 in a transaction, with the index and without one, on disk |
| `churn` | searches alone, then while another process writes |

768 numbers is `wiki-cohere-768`; 384 is clustered vectors with a fixed seed. DuckDB is off.

`bash kit/make_kit.sh COMMIT FOLDER` writes the kit folder; a Worker runs one label of it at a time with `OUT=<label> bash ./run_ab.sh`. The labels are at the top of `kit/run_ab.sh`. Give a timed label 2 cores.

## Fixed-k effort sweep ([#1202](https://github.com/humemai/humemdb/issues/1202))

Use the [code width study](quantization/README.md) inputs, wheel, and run order. From
the repository root, build the Rust example and put the study module on the Python
import path. For a checkout before #1201, use the directory containing its
`study.py` from `c680a4d7` instead.

```sh
export PYTHONPATH="$PWD/bench/vector-index/quantization"
cargo build --locked --release -p humemdb-vector-index-bench --example fixed_k
uv run --offline --no-project --python 3.13 --with numpy==2.6.0 --with "$WHEEL" \
  python bench/vector-index/fixed-k/sweep.py target/release/examples/fixed_k --smoke
```

The untimed smoke checks all 16 combinations on 320 synthetic rows. It compares
the ordered IDs at effort 200 with SQL `LIMIT 10` and checks the database hash
after searching. For a measurement, use an existing local SSD directory for
`WORK` and a fresh process for each arm.

```sh
uv run --offline --no-project --python 3.13 --with numpy==2.6.0 --with "$WHEEL" \
  python bench/vector-index/fixed-k/sweep.py target/release/examples/fixed_k \
  --root "$DATA" --work "$WORK" --dataset sift --rows 100000 --precision vector --bits 8 --repeat 1
```

The driver builds a fresh copy of the study's original table and index `ix` once
per arm. The study's lifecycle checks edit its own file, so keep those files
separate. All passes share the same checkpointed file. The Rust search connection
opens read-only. The graph's internal reader opens read-write with `query_only`
for SQLite WAL cleanup. Keep the directory writable and exclude concurrent writers.

Every pass warms a fresh connection with query 0. Tune on rows 0 through 499 at
efforts 200, 300, 600, 1200, and 2400. Score effort 200 and the smallest tested
effort reaching 0.97 recall@10 on rows 500 through 1499. A null selection means
no effort qualified on tuning. Retain held-out misses without retuning. Smoke
uses eight queries per split and skips limits at or above the row count.

Each JSON line reports tuning and held-out results keyed by requested effort.
Every sample includes its zero-based query number, ten ordered IDs, and elapsed
nanoseconds (`null` for smoke). Timing covers binding, executing the prepared
`humemdb_vector_search` with k=10, and collecting IDs. Process startup, warm-up,
validation, and scoring are outside the timer. The graph caps the search list
at the row count and adds its start point. Use the study's exact answers and
tie rules. Compare costs only within the same measurement path.
