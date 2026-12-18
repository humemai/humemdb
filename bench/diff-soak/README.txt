Kit humemdb-diff-soak (humemai/humemdb#651), commit @COMMIT@ (file COMMIT).

What it runs: the seeded differential fuzz of crates/humemdb/tests/differential.rs for hours. Each statement runs on SQLite and through the DuckDB copy (`query_on`), and the answers must be the same cell by cell. A batch is one seed: a database of the table `e` (INTEGER, REAL with the extremes, TEXT, DATE, NULLs), 2,000 statements, small writes in between so that the copy catches up. The seed of every batch is printed (`BATCH seed=N`).

At the first mismatch of a batch: the batch stops, the rows of `e` are shrunk (chunks that halve down to single rows) to the fewest that still make the statement differ on a fresh copy, and the statement, both answers and the rows as INSERT statements are appended to findings.txt. The run goes on with the next seed. A mismatch that does not reproduce on a fresh copy is written with all its rows and says so. "Distinct" is counted by the statement with its numbers masked.

Known kind, excluded by a named rule (`known_kind` in differential.rs): 678, `sum`, `avg` or `total` of the REAL column `r` (humemai/humemdb#678: SQLite adds with compensation, DuckDB plainly). The soak lets those aggregates run over `r` and counts them in `known_678`, not as findings. #680 is fixed in the router at this commit, so nothing is excluded for it. No REAL column is dropped.

Claims, in order: smoke (build, then 2 minutes on one shard; untimed), g1 and g2 (about 2 hours each after the build; different seeds: g1 from 1,000,000, g2 from 2,000,000; shard k starts 100,000 seeds above shard k-1). Shards = HUMEM_HOST_CPU, at most 6, one process each. The build runs once into work/target (two compile jobs) and the claims after the smoke reuse it.
Sizes: cpu 6 (smoke 1), memory 6 GB including the build (the DuckDB build with `-j 2` is the peak, about 4 to 5 GB; a shard is about 0.3 GB), disk about 15 GB for work/target. Untimed: no heat rule, no core pinning.
Output of a claim (OUT): run.log (every BATCH, MISMATCH and the FINAL line), findings.txt, FINAL (one line: shards, cases, batches, mismatches, distinct_mismatches, known_678, seconds), shard<k>.log.
