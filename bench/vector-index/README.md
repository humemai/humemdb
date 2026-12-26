# vector-index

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
