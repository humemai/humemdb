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
