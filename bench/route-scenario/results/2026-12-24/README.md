# Agent-memory scenario, run 1 (#651)

Results of commit `83cb37df` (with the `analytics` feature, which the published wheel does not have). Each cell is one run, on one machine (Intel Core i9-12900HK, 64 GB) that another job shared on its efficiency cores, with DuckDB on 4 threads, so every time is a single measurement.

No arm gave a wrong answer: each arm ran the same 2,960 heavy reads, and every checksum of the `duckdb` and `router` arms equals the one of SQLite. Table, rowid time series, document, and graph reads pay on DuckDB by the rule. `WITHOUT ROWID` time series do not, because the copy cannot hold such a table. The router reaches graph and rowid time series reads in `tune` and `held` (at most 0.05 of the possible gain is left, the mark is 0.10). For table reads it takes most of the gain and misses the mark on three of four cells: it leaves 0.23 (`tune`, 1M), 0.16 (`held`, 1M), 0.18 (`tune`, 10M), and 0.09 (`held`, 10M).

Heavy read time divided by SQLite's, `tune` / `held`, one run each. Below 1 is faster than SQLite.

| Model | DuckDB, 1M | DuckDB, 10M | Router, 1M | Router, 10M | Pays on DuckDB | Router reaches it |
|---|---:|---:|---:|---:|---|---|
| table | 0.08 / 0.10 | 0.01 / 0.01 | 0.29 / 0.24 | 0.19 / 0.10 | yes | no |
| time series, rowid table | 0.14 / 0.18 | 0.01 / 0.02 | 0.16 / 0.16 | 0.04 / 0.02 | yes | yes |
| time series, `WITHOUT ROWID` | 0.93 / 1.23 | 1.02 / 1.01 | 0.84 / 1.07 | 0.98 / 1.02 | no | no |
| document | 0.54 / 0.66 | 0.18 / 0.18 | 0.71 / 0.96 | 0.97 / 0.99 | yes | no |
| graph | 0.10 / 0.14 | 0.02 / 0.02 | 0.13 / 0.13 | 0.06 / 0.04 | yes | yes |

## Where the router loses

In `tune` at 10M, the router sent 81 of 120 table reads to DuckDB. 28 of them had about 250,000 changed rows waiting and took 0.66 to 1.20 s (median 0.79 s); the 53 with none waiting took a median of 0.013 s. Those 28 reads are 24.0 of the router's 45.2 s of table reads, and the 39 reads that stayed on SQLite are 20.4 s.

The code shows that a read goes to DuckDB when the time it saves is more than the predicted wait to catch up (`worth::decide`), and that the pending changes are then applied inside that read, before its query runs (`sync` in `analytical_gated_at`). That the extra time is the catch-up is my inference: the router arm does not time the catch-up on its own.

The `duckdb` arm looks better than a lazy copy can: every lookup there also runs on DuckDB and catches the copy up, so in `tune` at 10M its table reads found a median of 0 and at most 644 changed rows waiting. Its lookups take about 27 ms at p50, so it is a yardstick and not a policy to use.

Document reads stay on SQLite on purpose: they call `json_extract`, which is not on the list of functions that keep SQLite's meaning on the copy (settled in #857). At 10M that costs 35.64 to 71.79 s against 6.54 to 13.23 s on DuckDB, over one whole trace.

In the `series` trace the router gave the copy up 3 times at 10M and answered every heavy read on SQLite. It therefore misses the gain there: `series_bucket_many` on the rowid table took 30.62 s on the router against 0.49 s on DuckDB at 10M, and 35 of those 40 reads were answered by SQLite because the build of the copy was held back. My reading is that 160 heavy reads among 1.8 million write transactions are too few to repay a copy. Lookup p99 stayed at 1.08 and 0.99 times SQLite's, and the median write at 97 and 101 µs against 90 and 94 µs.

One lookup mark is missed: in `held` at 1M the router's worst lookup p99 is 1.41 times SQLite's (165 against 117 µs, the mark is 1.1).

## Costs

| Trace, rows | Write p50, SQLite / router (µs) | Lookup p99, router over SQLite | Peak memory, SQLite / router (MiB) | Copy file, router (MiB) |
|---|---:|---:|---:|---:|
| `tune`, 1M | 68 / 61 | 0.83 | 74 / 172 | 19 |
| `tune`, 10M | 50 / 65 | 1.04 | 176 / 487 | 108 |
| `held`, 1M | 47 / 61 | 1.41 | 71 / 153 | 20 |
| `held`, 10M | 51 / 68 | 1.06 | 154 / 487 | 118 |
| `series`, 1M | 90 / 97 | 1.08 | 70 / 198 | 0 |
| `series`, 10M | 94 / 101 | 0.99 | 146 / 298 | 0 |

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

Not run: the 1 and 2 thread cells, and runs 2 and 3. The rule asks for runs 2 and 3 where a ratio is within 10% of its limit, which holds for `WITHOUT ROWID` time series in `tune` at 1M (0.93, limit 1.0). Its other cells are above their limits, so I expect the "no" to stand.

## Files

`r1/*.jsonl` are the 18 result files, one per trace, size, and arm. [summary-r1.md](summary-r1.md) is the output of `uv run --no-project python -I -B bench/route-scenario/summarize.py bench/route-scenario/results/2026-12-24/r1 --threads 4`. The reading rule is in [the study's README](../../README.md).
