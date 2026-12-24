# Agent-memory scenario, run 1 (#651)

Results of commit `83cb37df` (with the `analytics` feature, which the published wheel does not have). Each cell is one run, on one machine (Intel Core i9-12900HK, 64 GB) that another job shared on its efficiency cores, with DuckDB on 4 threads, so every time is a single measurement. All 18 runs passed the kit's heat check; what ran beside each run is not listed here.

No arm gave a wrong answer: each arm ran the same 2,960 heavy reads, and every checksum of the `duckdb` and `router` arms equals the one of SQLite. Table, rowid time series, document, and graph reads pay on DuckDB by the rule. `WITHOUT ROWID` time series do not, because the copy cannot hold such a table. The router reaches graph and rowid time series reads in `tune` and `held` (at most 0.05 of the possible gain is left, the mark is 0.10). For table reads it takes most of the gain and misses the mark on three of four cells: it leaves 0.23 (`tune`, 1M), 0.16 (`held`, 1M), 0.18 (`tune`, 10M), and 0.09 (`held`, 10M). Document reads pay on DuckDB, but the router takes none of that gain: all of them ran on SQLite, so a router gap below 1 in that row is a difference between runs.

Heavy read time divided by SQLite's, `tune` / `held`, one run each. Below 1 is faster than SQLite.

| Model | DuckDB, 1M | DuckDB, 10M | Router, 1M | Router, 10M | Pays on DuckDB | Router reaches it |
|---|---:|---:|---:|---:|---|---|
| table | 0.08 / 0.10 | 0.01 / 0.01 | 0.29 / 0.24 | 0.19 / 0.10 | yes | no |
| time series, rowid table | 0.14 / 0.18 | 0.01 / 0.02 | 0.16 / 0.16 | 0.04 / 0.02 | yes | yes |
| time series, `WITHOUT ROWID` | 0.93 / 1.23 | 1.02 / 1.01 | 0.84 / 1.07 | 0.98 / 1.02 | no | no |
| document | 0.54 / 0.66 | 0.18 / 0.18 | 0.71 / 0.96 | 0.97 / 0.99 | yes | no |
| graph | 0.10 / 0.14 | 0.02 / 0.02 | 0.13 / 0.13 | 0.06 / 0.04 | yes | yes |

In the `WITHOUT ROWID` row, the DuckDB columns are not DuckDB speeds: those reads run on SQLite in that arm, after the catch-up and the refused attempt.

Differences between arms are not all routing. Every document read of the router arm ran on SQLite, yet its total in `tune` at 1M is 0.71 of the `sqlite` arm's (a separate build, without DuckDB), and in the `series` trace at 10M `series_bucket_many_wr`, on SQLite in all three arms, took 132.42, 109.59, and 126.97 s. So marks that are close to their limits are weak, such as the router gap of 0.09 against 0.10 and lookup p99 ratios near 1.1.

Writing a time series in SQLite and reading it in DuckDB pays by the rule of the `series` trace (DuckDB on the rowid table over SQLite on `WITHOUT ROWID`: 0.04 at 1M, 0.00 at 10M). The copy also passes the fourth condition: on `held` at 10M the models that pay save 1,235 s of heavy reads (1,176 s without documents, whose reads the router cannot send to the copy). The write overhead is far smaller: the median write of the `duckdb` arm was 30 µs higher (81 against 51 µs), about 30 s over 996,000 writes (burst writes add about 5 s), although its total write time was 105.8 s lower in this single run. The router gap in seconds, in the order `tune` 1M, `held` 1M, `tune` 10M, `held` 10M, is 4.1, 4.2, 42.9, 41.1 for tables and 0.8, 2.5, 29.1, 58.6 for documents.

## Where the router loses

In `tune` at 10M, the router sent 81 of 120 table reads to DuckDB. 28 of them had about 250,000 changed rows waiting and took 0.66 to 1.20 s (median 0.79 s); the 53 with none waiting took a median of 0.013 s. The two groups are not the same queries: the 28 are 25 `table_agg` and 3 `table_join`. For `table_agg` alone, the query itself on an up-to-date copy took a median of 0.012 s at the same checkpoints in the `duckdb` arm (its catch-up time taken out). Those 28 reads are 24.0 of the router's 45.2 s of table reads, and the 39 reads that stayed on SQLite are 20.4 s.

The code shows that a read goes to DuckDB when the time it saves is more than the predicted wait to catch up (`worth::decide`), and that the pending changes are then applied inside that read, before its query runs (`sync` in `analytical_gated_at`). That the extra time is the catch-up is my inference: the router arm does not time the catch-up on its own.

The `duckdb` arm looks better than a lazy copy can: every lookup there first tries DuckDB and catches the copy up (those on tables outside the copy are then answered by SQLite), so in `tune` at 10M its table reads found a median of 0 and at most 644 changed rows waiting. Its lookups take about 27 ms at p50, so it is a yardstick and not a policy to use.

Document reads stay on SQLite on purpose: they call `json_extract`, which is not on the list of functions that keep SQLite's meaning on the copy (settled in #857). At 10M that costs 35.64 to 71.79 s against 6.54 to 13.23 s on DuckDB, over one whole trace.

In the `series` trace the router gave the copy up 3 times at 10M and answered every heavy read on SQLite. It therefore misses the gain there: `series_bucket_many` on the rowid table took 30.62 s on the router against 0.49 s on DuckDB at 10M, and 35 of those 40 reads were answered by SQLite because the build of the copy was held back. My reading is that 160 heavy reads among 1.8 million write transactions are too few to repay a copy. Lookup p99 stayed at 1.08 and 0.99 times SQLite's, and the median write at 97 and 101 µs against 90 and 94 µs.

One lookup mark is missed: in `held` at 1M the router's worst lookup p99 is 1.41 times SQLite's (165 against 117 µs, the mark is 1.1). The mark looks at the slowest kind of lookup. Kind by kind, the short lookups lose more in ratio and little in time: the largest is 2.6 times (`lookup_doc`, `held` at 1M, 69 against 26 µs).

The study's README expects the `series` trace to keep its copy (#783). In this run the router gave it up.

## Costs

| Trace, rows | Write p50, SQLite / router (µs) | Worst lookup class p99, router over SQLite | Peak memory, SQLite / router (MiB) | Copy file, router (MiB) | SQLite file, SQLite / router (MiB) |
|---|---:|---:|---:|---:|---:|
| `tune`, 1M | 68 / 61 | 0.83 | 74 / 172 | 19 | 76 / 77 |
| `tune`, 10M | 50 / 65 | 1.04 | 176 / 487 | 108 | 714 / 719 |
| `held`, 1M | 47 / 61 | 1.41 | 71 / 153 | 20 | 82 / 82 |
| `held`, 10M | 51 / 68 | 1.06 | 154 / 487 | 118 | 724 / 726 |
| `series`, 1M | 90 / 97 | 1.08 | 70 / 198 | 0 | 137 / 193 |
| `series`, 10M | 94 / 101 | 0.99 | 146 / 298 | 0 | 1294 / 1350 |

Burst writes (one transaction of hundreds to thousands of rows) are not in the table. Their total at 10M, router against SQLite, was 62.7 against 59.3 s in `tune`, 55.3 against 52.3 s in `held`, and 166.6 against 191.0 s in `series`.

For the whole `held` trace, the router took 68 s against 133 s for SQLite alone at 1M, and 710 s against 1935 s at 10M.

## Slowest single write of 1 to 8 rows

One value per run, so one outlier sets it.

| Trace, rows | SQLite alone (ms) | Router (ms) | Always DuckDB (ms) |
|---|---:|---:|---:|
| `tune`, 1M | 74 | 62 | 57 |
| `tune`, 10M | 89 | 153 | 110 |
| `held`, 1M | 73 | 130 | 132 |
| `held`, 10M | 100 | 116 | 158 |
| `series`, 1M | 77 | 61 | 296 |
| `series`, 10M | 107 | 106 | 127 |

## Not run

Not run: the 1 and 2 thread cells, and runs 2 and 3. The rule asks for runs 2 and 3 where a ratio is within 10% of its limit, which holds for `WITHOUT ROWID` time series in `tune` at 1M (0.93, limit 1.0). Its other cells are above their limits, so I expect the "no" to stand. The repeats of the `series` trace for reads and writes during a build (#748), and the `series400` trace (#783), were not run either.

## Files

`r1/*.jsonl` are the 18 result files, one per trace, size, and arm. [summary-r1.md](summary-r1.md) is the output of `uv run --no-project python -I -B bench/route-scenario/summarize.py bench/route-scenario/results/2026-12-24/r1 --threads 4`. The reading rule is in [the study's README](../../README.md).
