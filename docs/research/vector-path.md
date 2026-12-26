# Vector path: vec1, tiervec, or both

Update 2026-12-26: this note is history. The index for large collections that keep changing is planned for 0.8.0; its rules and steps are in [#479](https://github.com/humemai/humemdb/issues/479).

Update 2026-12-09: the Rust write path is being ported (humemai/tiervec#418); open decision 2 is closed; see humemai/tiervec#499, #500, #502.

Update 2026-12-24: the "about a thousand rows" of recommendation 3 is replaced by 100,000 as the default of `search_scan_up_to`, after the two timed runs of `bench/filtered-vector-timing` ([#160](https://github.com/humemai/humemdb/issues/160)).

Research note for [#14](https://github.com/humemai/humemdb/issues/14), 2026-11-30. One dataset, one size, one laptop, one run per arm.

## Recommendation

Keep one contract for vector search and fill it with one backend at a time: `vec1` first, tiervec later only if it gains a Rust write path and wins a measurement.

1. Build [`vec1`](https://sqlite.org/vec1.html) into HumemDB from the pinned SQLite release (`ext/vec1/vec1.c`). Its data lives in the same file and the same transaction as the rows, so there is no second store to recover.
2. Flush before a search inside a write transaction. In the 3.54.1 release, a search in flat or IVF mode does not see the rows that the same transaction inserted. `SAVEPOINT s; RELEASE s` fixes it, and trunk has fixed it. HumemDB needs a test for this.
3. Let HumemDB choose the plan for a filtered search. If the filter leaves about a thousand rows or fewer, select them with an ordinary index and scan them exactly. Otherwise use the vector index.
4. Train nothing for small tables. An exact search of 10,000 vectors took under 10 ms.
5. Leave out sqlite-vec. Its stable release searches exactly only, and `vec1` flat was faster here.

## What a backend must do

This is the interface the decision implies: create (dimension, metric, filter columns), upsert, delete, and search (query, k, filter, search breadth), all under the contract below.

| Requirement | `vec1` 0.8 | sqlite-vec 0.1.9 | tiervec today |
|---|---|---|---|
| Builds into a Rust binary | yes, one C file, not part of the amalgamation | yes, C | yes, Rust (the Java implementation of that date was removed 2026-12-17; at the time of this table the Rust pilot covered the read path only, [#71](https://github.com/humemai/tiervec/issues/71)) |
| Commits and rolls back with the rows | yes (tested) | yes (tested) | no, its state is separate and the host replays writes |
| A search sees the transaction's own inserts | release: only without an index; trunk: yes | yes (tested) | depends on when the host applies writes |
| Filter inside the search | metadata columns with comparisons and `IS NULL` | metadata columns | the host passes the allowed ids |
| Approximate search without training | no, the IVF index needs a trained model | no approximate search in the stable release | yes, graph segments |
| Index types | flat, IVF with product, optimised product, or binary quantisation | flat (DiskANN and others in 0.1.10 alphas) | exact tail plus HNSW segments |
| Vector element types | 32-bit floats, L2 and cosine | float, int8, bit | 32-bit floats, with SQ8 codes as an option |

From the `vec1` documentation: queries use one thread, and a graph index, other element types, partition keys, and dot product are listed as possible future work. Training and index builds can use several threads.

## Setup

- Data: the first 100,000 rows of [`Qdrant/dbpedia-entities-openai3-text-embedding-3-large-1536-1M`](https://huggingface.co/datasets/Qdrant/dbpedia-entities-openai3-text-embedding-3-large-1536-1M) (MIT), cut to 768 dimensions and normalised. 99,000 indexed, 1,000 held out as queries, of which the first 200 are searched (50 for the plain scans). Recall@10 against an exact cosine search.
- Machine: a laptop (Intel Core Ultra X9 388H) with other work running, `nice 19`, no core pinning. Latencies show direction and rough size only. Recall, file sizes, and write volumes depend much less on the machine.
- SQLite 3.54.1 (`apsw` 3.54.1.0), WAL, `synchronous=NORMAL`. `vec1` compiled with `-O3 -mavx2 -mfma`. `sqlite-vec` 0.1.9.
- `vec1` IVF: 315 buckets, 64-byte optimised product quantisation codes, trained on every third row. Each search takes 100 candidates and reranks them with `vec1_cos_distance`.
- tiervec: commit `0448f66`, its own harness on the same files, Temurin 25, 3 GB heap, 4 processors, default configuration (8 segments after the load). Its filters allow random ids at the same shares, not the same rows as the SQLite arms.
- The filter column is random and independent of the vectors.

## Results

### Build, size, and memory

<!-- table:build -->
| Engine | Seconds to build | File, MB | Peak process memory, MiB |
|---|---|---|---|
| plain table, `vec1_cos_distance` in SQL | load 0.7 | 407 | 50 |
| sqlite-vec 0.1.9 | load 4.0 | 309 | 42 |
| `vec1` flat | load 0.7, build 0.9 | 407 | 42 |
| `vec1` IVF + OPQ | load 0.7, train 21.1, build 0.9 | 418 | 49 |
| tiervec (index only) | add and settle 24.6 | 318 (checkpoint) | 1470 (whole harness; the index holds 325 MB) |
<!-- /table -->

The raw vectors are 304 MB. `vec1` keeps the float vector and, with an index, the codes as well, so a user table that also stores the embedding holds it twice. The SQLite processes stay small because the database pages sit in the operating system's file cache, which this figure does not count. tiervec keeps its index in the process, and the rows would still be stored in SQLite beside it.

### Search without a filter

<!-- table:search -->
| Engine | Setting | Recall@10 | Median ms |
|---|---|---|---|
| plain table, `vec1_cos_distance` in SQL | exact | 1.000 | 62.1 |
| sqlite-vec 0.1.9 | exact | 1.000 | 80.9 |
| `vec1` flat | exact | 1.000 | 35.9 |
| `vec1` IVF + OPQ | `nprobe` 4, rerank 100 | 0.772 | 0.34 |
| `vec1` IVF + OPQ | `nprobe` 8, rerank 100 | 0.843 | 0.41 |
| `vec1` IVF + OPQ | `nprobe` 16, rerank 100 | 0.897 | 0.56 |
| `vec1` IVF + OPQ | `nprobe` 32, rerank 100 | 0.946 | 0.87 |
| `vec1` IVF + OPQ | `nprobe` 64, rerank 100 | 0.977 | 1.42 |
| tiervec | `ef` 20 | 0.946 | 1.16 |
| tiervec | `ef` 50 | 0.989 | 2.16 |
| tiervec | `ef` 100 | 0.995 | 3.57 |
| tiervec | `ef` 200 | 0.999 | 5.81 |
<!-- /table -->

At this size `vec1` IVF and tiervec are in the same range, and these runs cannot rank them. tiervec reached higher recall than any `vec1` setting I tried; I did not try `nprobe` above 64 or other code sizes.

### Search with a filter

Each cell is recall@10 / median milliseconds. A row count is shown when a plan returned fewer than 10 rows.

<!-- table:filtered -->
| Plan | 50% of rows pass | 10% of rows pass | 1% of rows pass | 0.1% of rows pass |
|---|---|---|---|---|
| exact scan of the rows an ordinary index selects | 1.000 / 54.12 | 1.000 / 10.35 | 1.000 / 0.80 | 1.000 / 0.04 |
| sqlite-vec, metadata column | 1.000 / 59.28 | 1.000 / 41.02 | 1.000 / 36.53 | 1.000 / 34.56 |
| `vec1` flat, metadata column | 1.000 / 32.37 | 1.000 / 29.53 | 1.000 / 29.47 | 1.000 / 30.13 |
| `vec1` IVF, metadata column, `nprobe` 16 | 0.893 / 0.56 | 0.854 / 0.57 | 0.675 / 0.48 | 0.342 / 0.38 (6.1 rows) |
| `vec1` IVF, metadata column, `nprobe` 64 | 0.974 / 1.48 | 0.965 / 1.48 | 0.910 / 1.52 | 0.719 / 1.29 |
| `vec1` IVF, filter in a join after the search | 0.881 / 0.62 | 0.638 / 0.53 (8.9 rows) | 0.103 / 0.50 (1.0 rows) | 0.009 / 0.52 (0.1 rows) |
| `vec1` IVF, streaming query with a join | 0.893 / 0.87 | 0.854 / 1.95 | 0.996 / 35.21 | 1.000 / 456.03 |
| tiervec, graph walk, `ef` 100 | 0.999 / 5.79 | 1.000 / 13.78 | 1.000 / 12.75 | 1.000 / 12.29 |
| tiervec, exact scan of the allowed ids | 1.000 / 10.50 | 1.000 / 2.80 | 1.000 / 0.56 | 1.000 / 0.35 |
<!-- /table -->

- Filtering in a join after the search loses almost everything when the filter is selective.
- A metadata column keeps the filter inside `vec1`, but with a fixed `nprobe` recall falls as the filter gets narrower.
- A streaming query reaches full recall and becomes slow, slower than scanning at 0.1%.
- Selecting the rows with an ordinary index and scanning them is exact, and among the SQLite arms it is the cheapest exact plan at 1% (990 rows) and 0.1% (99 rows).
- The tiervec numbers do not include the SQL query that would produce the allowed ids.
- The recall of the rows "exact scan of the rows an ordinary index selects" and "`vec1` IVF, filter in a join after the search", and of the `SEARCH ... WHERE` plan, is rebuilt on generated 768-dimension vectors by `crates/humemdb/tests/filtered_vector_recall.rs`, which `filtered-vector-recall.yml` runs by hand and when the test changes ([#160](https://github.com/humemai/humemdb/issues/160)). Only recall is read there; the times above stay a measurement of the timed lane. The timing of the two plans of `SEARCH ... WHERE` on the flat index is a kit with its rules written first: `bench/filtered-vector-timing` (`filtered_vector_timing.rs`, `summarize.py`, `filtered-vector-timing.yml` for the smallest scale), the timed run is a job of the Tower queue.

### Writes

Write-ahead log volume per commit and median time, 500 commits per cell.

<!-- table:writes -->
| One row per commit | plain table | sqlite-vec | `vec1` flat | `vec1` IVF + OPQ |
|---|---|---|---|---|
| insert | 12.3 KiB, 0.009 ms | 33.1 KiB, 0.226 ms | 36.2 KiB, 0.114 ms | 29.1 KiB, 0.170 ms |
| update | 4.0 KiB, 0.006 ms | 7.0 KiB, 0.213 ms | 40.5 KiB, 0.171 ms | 49.0 KiB, 0.273 ms |
| delete | 20.1 KiB, 0.014 ms | 23.0 KiB, 0.215 ms | 8.0 KiB, 0.016 ms | 24.6 KiB, 0.083 ms |
<!-- /table -->

All of it is cheap at this durability class. For inserts and updates every vector layout writes more log than a plain row, between about 1.7 and 12 times as much. Deletes are mixed. Strict durability, where each commit waits for the disk, was not measured.

### Small tables

Median milliseconds of an exact search.

<!-- table:small -->
| Vectors | plain table | sqlite-vec | `vec1` flat |
|---|---|---|---|
| 1,000 | 0.5 | 0.8 | 0.4 |
| 10,000 | 6.3 | 8.3 | 4.7 |
<!-- /table -->

### Transactions and crashes

Does a search inside an open transaction find the row that this transaction just inserted (2,000 vectors, every bucket searched)?

<!-- table:ryw -->
| `vec1` mode | SQLite 3.54.1 release | trunk, 2026-11-30 |
|---|---|---|
| no index (default) | yes | yes |
| flat | **no** | yes |
| IVF + PQ | **no** | yes |
<!-- /table -->

In all three modes the row can be read by `rowid` at once, deletes are seen at once, and the search is right after `COMMIT`. Both files report version 0.8, so HumemDB cannot tell them apart by `vec1_info()`. The trunk file was fetched on 2026-11-30 (SHA-256 starts `2fdaf637bf066397`).

Rollback and rollback to a savepoint removed the row in `vec1` and sqlite-vec, and another connection saw it only after the commit. In 20 trials a process inserting one row per commit into a `vec1` IVF table was killed; after each, `PRAGMA integrity_check` passed, the `vec1` row table and a ledger table written in the same transaction agreed, and no acknowledged commit was missing (17,078 rows in total). This covers a process kill, not a power cut.

## Not measured

- Recall after the data drifts away from the training sample, and what retraining costs. This is the main risk for agent memory, which grows one small write at a time.
- More than 99,000 vectors, concurrent readers and writers, a cold cache, and strict durability.
- Builds on ARM, macOS, and Windows.
- Other `vec1` parameters.
- The safety of `vec1` against damaged files. The file is young: trunk differs from the 3.54.1 release by 370 removed and 440 added lines.
- tiervec's update cost behind a host that replays writes.

## When tiervec would earn a place

All three: a Rust build with the write path; a better result than `vec1` on an agent-memory workload (steady small writes, deletes, filtered search, no retraining); and the replay and consistency machinery of [#9](https://github.com/humemai/humemdb/issues/9) and [#12](https://github.com/humemai/humemdb/issues/12) in HumemDB.

## Open decisions

1. `vec1` as the first and only backend of the first release, with tiervec as a later option? Recommended: yes.
2. Should HumemDB be a reason to port tiervec's write path to Rust? Recommended: not now. Decide after the read-path pilot, and after a drift measurement shows whether `vec1`'s training is a real problem.

## Reproduce

The scripts and raw results are in [`vector-path/`](vector-path/). Run from a work directory that holds `vec1.so`.

```text
uv run --no-project --with numpy python e1_prep.py <1536-dimension .f32 shard> data
gcc -O3 -DNDEBUG -mavx2 -mfma -fPIC -shared -I<sqlite amalgamation> vec1.c -o vec1.so -lm -lpthread
uv run --no-project --with apsw==3.54.1.0 --with sqlite-vec==0.1.9 --with numpy python e1_run.py truth
    then: e1_run.py build|query|writes <plain|sqlitevec|vec1flat|vec1ivf>, small, semantics <sqlitevec|vec1>, crash
uv run --no-project --with apsw==3.54.1.0 python ryw.py ./vec1.so
uv run --no-project python tables.py --check
```

The "ordinary index" row is the plain table plus `CREATE INDEX items_bucket ON items(bucket)` and the same exact-scan query. `tiervec-result.txt` is the output of `ai.humem.tiervec.Bench` with `--data data --queries 200 --reps 1 --ef-sweep 20,50,200 --shares 0.5,0.1,0.01,0.001 --scan-below 0,1 --conc-seconds 0 --load add --build-threads 4`.

## Sources

`vec1` [overview](https://sqlite.org/vec1.html), [manual](https://sqlite.org/vec1doc.html), [reference](https://sqlite.org/vec1ref.html), and [published tests](https://sqlite.org/vec1bench.html) (the documentation that the prior art note could not fetch); `ext/vec1/vec1.c` in the [SQLite 3.54.1 source](https://sqlite.org/download.html); [sqlite-vec releases](https://github.com/asg017/sqlite-vec/releases); [tiervec](https://github.com/humemai/tiervec).
