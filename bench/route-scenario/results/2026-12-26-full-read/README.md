# Reading a whole table on both engines (#985)

A `SELECT` with no filter, grouping, sort, or join, on SQLite and on the DuckDB copy, with every row handed to the caller. Reading every column takes 1.4 to 2.4 times as long on DuckDB, in every case. Reading one column is slower or equal on the table of 10 columns, and 3 to 4 times faster on the table with the long text, which DuckDB leaves out and SQLite has to step over.

| Table | Columns read | Rows | SQLite, Rust | DuckDB, Rust | ratio | SQLite, Python | DuckDB, Python | ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3 integers | every | 100,000 | 14.5 | 30.1 | 2.08 | 27.8 | 39.0 | 1.40 |
| 3 integers | every | 1,000,000 | 158.9 | 293.1 | 1.84 | 303.1 | 441.7 | 1.46 |
| 10 columns | every | 100,000 | 57.6 | 115.6 | 2.01 | 105.2 | 169.1 | 1.61 |
| 10 columns | every | 1,000,000 | 669.4 | 1,270.0 | 1.90 | 1,215.4 | 1,802.2 | 1.48 |
| 10 columns | one | 100,000 | 7.4 | 12.1 | 1.63 | 11.9 | 16.8 | 1.41 |
| 10 columns | one | 1,000,000 | 106.6 | 109.0 | 1.02 | 186.1 | 185.3 | 1.00 |
| id and a text of 1,000 characters | every | 100,000 | 103.3 | 213.5 | 2.07 | 163.5 | 319.7 | 1.96 |
| id and a text of 1,000 characters | every | 1,000,000 | 1,062.1 | 2,534.5 | 2.39 | 1,710.6 | 3,267.2 | 1.91 |
| id and a text of 1,000 characters | one | 100,000 | 46.0 | 12.0 | 0.26 | 52.5 | 17.0 | 0.32 |
| id and a text of 1,000 characters | one | 1,000,000 | 467.9 | 111.6 | 0.24 | 550.4 | 185.9 | 0.34 |

Times in ms: the median of three rounds, each the median of up to 9 reads. A ratio above 1 means that DuckDB is slower. Both engines gave the same rows in every cell (a checksum per read).

`main` at `db06478e` with this kit added, Intel Core i9-12900HK (turbo off), DuckDB on 2 threads, other jobs on the machine. The Rust program names the engine (`query_on`). The Python package cannot, so its DuckDB side holds the reads that `cursor.engine` says the copy answered. Since this result the router keeps a read of every column on SQLite, so the Python side of those rows cannot be measured again with this kit.

The lines are in `r1.jsonl` to `r3.jsonl`, one for each table, read, size, and engine; `../../full-read` holds the kit.
