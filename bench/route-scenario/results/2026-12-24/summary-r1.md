## Validity

| trace | rows | arms present | same trace (digest) | same rows | heavy reads | wrong answers (arm vs sqlite) | not in the copy |
|---|---|---|---|---|---|---|---|
| held | 1,000,000 | sqlite, duckdb, router | yes | yes | 880 | 0  | 160 |
| held | 10,000,000 | sqlite, duckdb, router | yes | yes | 880 | 0  | 160 |
| series | 1,000,000 | sqlite, duckdb, router | yes | yes | 160 | 0  | 80 |
| series | 10,000,000 | sqlite, duckdb, router | yes | yes | 160 | 0  | 80 |
| tune | 1,000,000 | sqlite, duckdb, router | yes | yes | 440 | 0  | 80 |
| tune | 10,000,000 | sqlite, duckdb, router | yes | yes | 440 | 0  | 80 |

## Heavy reads by model (seconds over the whole trace)

Oracle: the faster of the `sqlite` and `duckdb` arm for each read, after the fact. A read the copy cannot hold counts as SQLite's time in the `duckdb` arm.

| trace | rows | model | sqlite | duckdb | router | oracle | duckdb/sqlite | oracle/sqlite | router/sqlite | router gap (share of the oracle's gain not taken) |
|---|---|---|---|---|---|---|---|---|---|---|
| held | 1,000,000 | table | 28.43 | 2.81 | 6.85 | 2.68 | 0.10 | 0.09 | 0.24 | 0.16 |
| held | 1,000,000 | time series (rowid table) | 5.03 | 0.92 | 0.80 | 0.89 | 0.18 | 0.18 | 0.16 | -0.02 |
| held | 1,000,000 | time series (WITHOUT ROWID) | 2.23 | 2.75 | 2.40 | 2.23 | 1.23 | 1.00 | 1.07 | 40.47 |
| held | 1,000,000 | document | 6.69 | 4.44 | 6.43 | 3.91 | 0.66 | 0.58 | 0.96 | 0.90 |
| held | 1,000,000 | graph | 34.24 | 4.73 | 4.46 | 4.00 | 0.14 | 0.12 | 0.13 | 0.02 |
| held | 10,000,000 | table | 463.01 | 3.72 | 44.86 | 3.72 | 0.01 | 0.01 | 0.10 | 0.09 |
| held | 10,000,000 | time series (rowid table) | 83.27 | 1.30 | 1.92 | 1.30 | 0.02 | 0.02 | 0.02 | 0.01 |
| held | 10,000,000 | time series (WITHOUT ROWID) | 26.31 | 26.57 | 26.73 | 26.02 | 1.01 | 0.99 | 1.02 | 2.43 |
| held | 10,000,000 | document | 72.25 | 13.23 | 71.79 | 13.19 | 0.18 | 0.18 | 0.99 | 0.99 |
| held | 10,000,000 | graph | 649.17 | 14.74 | 23.31 | 13.81 | 0.02 | 0.02 | 0.04 | 0.01 |
| tune | 1,000,000 | table | 19.65 | 1.55 | 5.62 | 1.49 | 0.08 | 0.08 | 0.29 | 0.23 |
| tune | 1,000,000 | time series (rowid table) | 3.19 | 0.43 | 0.52 | 0.42 | 0.14 | 0.13 | 0.16 | 0.04 |
| tune | 1,000,000 | time series (WITHOUT ROWID) | 1.46 | 1.35 | 1.22 | 1.29 | 0.93 | 0.89 | 0.84 | -0.45 |
| tune | 1,000,000 | document | 4.31 | 2.34 | 3.05 | 2.23 | 0.54 | 0.52 | 0.71 | 0.39 |
| tune | 1,000,000 | graph | 23.59 | 2.30 | 3.09 | 2.10 | 0.10 | 0.09 | 0.13 | 0.05 |
| tune | 10,000,000 | table | 239.57 | 2.27 | 45.17 | 2.27 | 0.01 | 0.01 | 0.19 | 0.18 |
| tune | 10,000,000 | time series (rowid table) | 47.18 | 0.66 | 1.87 | 0.66 | 0.01 | 0.01 | 0.04 | 0.03 |
| tune | 10,000,000 | time series (WITHOUT ROWID) | 13.49 | 13.81 | 13.18 | 13.24 | 1.02 | 0.98 | 0.98 | -0.24 |
| tune | 10,000,000 | document | 36.72 | 6.54 | 35.64 | 6.51 | 0.18 | 0.18 | 0.97 | 0.96 |
| tune | 10,000,000 | graph | 338.66 | 7.41 | 21.35 | 6.99 | 0.02 | 0.02 | 0.06 | 0.04 |

## Lookups and writes

| trace | rows | arm | lookup p50 (us) | lookup p99 (us) | lookups run on DuckDB | write p50 (us) | write p99 (us) | write time total (s) |
|---|---|---|---|---|---|---|---|---|
| held | 1,000,000 | sqlite | 31.2 | 116.8 | 0 | 46.7 | 23180.9 | 56.2 |
| held | 1,000,000 | duckdb | 25504.3 | 49892.5 | 3575 | 75.9 | 21430.8 | 46.8 |
| held | 1,000,000 | router | 34.4 | 164.6 | 0 | 60.9 | 22183.1 | 45.9 |
| held | 10,000,000 | sqlite | 42.8 | 322.7 | 0 | 51.2 | 24217.4 | 634.1 |
| held | 10,000,000 | duckdb | 25273.5 | 49598.9 | 34757 | 81.5 | 24008.1 | 528.3 |
| held | 10,000,000 | router | 47.0 | 342.1 | 0 | 67.9 | 23517.6 | 521.8 |
| series | 1,000,000 | sqlite | 97.6 | 272.6 | 0 | 90.0 | 27434.6 | 148.8 |
| series | 1,000,000 | duckdb | 20602.1 | 45833.3 | 4617 | 132.6 | 25577.1 | 139.9 |
| series | 1,000,000 | router | 98.4 | 294.6 | 0 | 97.0 | 25196.2 | 119.5 |
| series | 10,000,000 | sqlite | 92.7 | 279.8 | 0 | 93.7 | 33434.7 | 1737.7 |
| series | 10,000,000 | duckdb | 19905.3 | 41559.2 | 45517 | 140.2 | 25711.6 | 1461.5 |
| series | 10,000,000 | router | 96.0 | 277.8 | 0 | 100.8 | 25979.3 | 1315.9 |
| tune | 1,000,000 | sqlite | 49.2 | 172.2 | 0 | 67.8 | 17827.3 | 67.8 |
| tune | 1,000,000 | duckdb | 26582.4 | 48772.0 | 5363 | 73.4 | 10946.4 | 65.7 |
| tune | 1,000,000 | router | 35.7 | 143.3 | 0 | 60.9 | 10472.9 | 65.7 |
| tune | 10,000,000 | sqlite | 42.2 | 316.1 | 0 | 50.0 | 22141.5 | 762.5 |
| tune | 10,000,000 | duckdb | 26830.9 | 47477.2 | 53810 | 83.3 | 23881.8 | 751.3 |
| tune | 10,000,000 | router | 44.1 | 329.4 | 0 | 65.3 | 23598.8 | 735.2 |

The lookup p99 column is the worst class p99 of the arm (the class table is in the result files, `k: lookup`).


## Writes by the state of the copy (humemdb#783)

Steady writes (one transaction of 1 to 8 rows), by the state when the write began: `none` (no copy yet, and every write of the `sqlite` arm), `present` (triggers and log on), `given_up` (they were there and were dropped), `running` (a build or a catch-up of the copy runs in the background, whatever the copy is, humemdb#748). `vs sqlite` is the state's median over the `sqlite` arm's median of all steady writes of the same trace and size; the issue asks for at most 1.10 or 1 us more once the copy is given up. Bursts are in the result files (`k: write_state`, `burst: true`).

| trace | rows | arm | state | writes | p50 (us) | p99 (us) | p50 vs sqlite | extra p50 (us) |
|---|---|---|---|---|---|---|---|---|
| held | 1,000,000 | sqlite | none | 99,900 | 46.65 | 22974.25 | 1.00 | 0.00 |
| held | 1,000,000 | duckdb | present | 99,900 | 75.86 | 10174.38 | 1.63 | 29.21 |
| held | 1,000,000 | router | present | 99,900 | 60.89 | 10256.84 | 1.31 | 14.25 |
| held | 10,000,000 | sqlite | none | 995,004 | 51.16 | 23410.80 | 1.00 | 0.00 |
| held | 10,000,000 | duckdb | present | 995,004 | 81.41 | 23584.31 | 1.59 | 30.25 |
| held | 10,000,000 | router | present | 995,004 | 67.86 | 23118.22 | 1.33 | 16.70 |
| series | 1,000,000 | sqlite | none | 181,506 | 89.88 | 26884.25 | 1.00 | 0.00 |
| series | 1,000,000 | duckdb | present | 181,506 | 132.36 | 25324.08 | 1.47 | 42.48 |
| series | 1,000,000 | router | given_up | 139,708 | 94.43 | 25004.85 | 1.05 | 4.55 |
| series | 1,000,000 | router | present | 29,010 | 101.12 | 25054.44 | 1.13 | 11.24 |
| series | 1,000,000 | router | running | 12,788 | 115.06 | 343.78 | 1.28 | 25.19 |
| series | 10,000,000 | sqlite | none | 1,817,518 | 93.48 | 28189.10 | 1.00 | 0.00 |
| series | 10,000,000 | duckdb | present | 1,817,518 | 139.96 | 25478.07 | 1.50 | 46.48 |
| series | 10,000,000 | router | given_up | 1,544,509 | 98.65 | 25802.85 | 1.06 | 5.16 |
| series | 10,000,000 | router | present | 206,462 | 109.78 | 25338.41 | 1.17 | 16.30 |
| series | 10,000,000 | router | running | 66,547 | 125.94 | 327.83 | 1.35 | 32.46 |
| tune | 1,000,000 | sqlite | none | 153,536 | 67.63 | 10698.87 | 1.00 | 0.00 |
| tune | 1,000,000 | duckdb | present | 153,536 | 73.27 | 10085.42 | 1.08 | 5.64 |
| tune | 1,000,000 | router | present | 153,536 | 60.80 | 10068.95 | 0.90 | -6.83 |
| tune | 10,000,000 | sqlite | none | 1,535,727 | 49.84 | 21555.22 | 1.00 | 0.00 |
| tune | 10,000,000 | duckdb | present | 1,535,727 | 83.11 | 13462.32 | 1.67 | 33.27 |
| tune | 10,000,000 | router | present | 1,535,727 | 65.12 | 21267.07 | 1.31 | 15.28 |

## Small reads and writes while the copy is built or catches up (humemdb#748)

Small reads (the lookups) and steady write transactions by the state when the operation began: `none` (the `sqlite` arm, SQLite alone), `present` (copy there, nothing running), `given_up` (copy dropped, nothing running), `running` (a build or a catch-up of the copy runs in the background). Count is the sum over the runs, p50 and p99 are the median over the runs, slowest is the largest of any run.

| trace | rows | arm | operation | class | state | runs | count | p50 (us) | p99 (us) | slowest (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| held | 1,000,000 | sqlite | small read | all | none | 1 | 5,000 | 14.82 | 103.63 | 0.157 |
| held | 1,000,000 | duckdb | small read | all | present | 1 | 5,000 | 25461.49 | 46938.28 | 177.708 |
| held | 1,000,000 | router | small read | all | present | 1 | 5,000 | 16.64 | 119.25 | 0.212 |
| held | 1,000,000 | sqlite | small read | lookup_doc | none | 1 | 520 | 9.73 | 26.41 | 0.050 |
| held | 1,000,000 | duckdb | small read | lookup_doc | present | 1 | 520 | 24854.64 | 41785.49 | 59.060 |
| held | 1,000,000 | router | small read | lookup_doc | present | 1 | 520 | 10.99 | 68.54 | 0.148 |
| held | 1,000,000 | sqlite | small read | lookup_id | none | 1 | 1,032 | 10.80 | 38.25 | 0.074 |
| held | 1,000,000 | duckdb | small read | lookup_id | present | 1 | 1,032 | 25482.08 | 49892.49 | 119.258 |
| held | 1,000,000 | router | small read | lookup_id | present | 1 | 1,032 | 13.76 | 72.03 | 0.175 |
| held | 1,000,000 | sqlite | small read | lookup_knows | none | 1 | 508 | 10.42 | 32.30 | 0.037 |
| held | 1,000,000 | duckdb | small read | lookup_knows | present | 1 | 508 | 25113.79 | 42737.31 | 89.991 |
| held | 1,000,000 | router | small read | lookup_knows | present | 1 | 508 | 11.93 | 70.82 | 0.167 |
| held | 1,000,000 | sqlite | small read | lookup_kv | none | 1 | 705 | 12.15 | 53.89 | 0.059 |
| held | 1,000,000 | duckdb | small read | lookup_kv | present | 1 | 705 | 23999.66 | 47519.87 | 66.764 |
| held | 1,000,000 | router | small read | lookup_kv | present | 1 | 705 | 14.82 | 66.31 | 0.174 |
| held | 1,000,000 | sqlite | small read | lookup_recent | none | 1 | 1,515 | 73.89 | 116.80 | 0.157 |
| held | 1,000,000 | duckdb | small read | lookup_recent | present | 1 | 1,515 | 27338.86 | 47722.52 | 177.708 |
| held | 1,000,000 | router | small read | lookup_recent | present | 1 | 1,515 | 79.01 | 164.63 | 0.212 |
| held | 1,000,000 | sqlite | small read | lookup_series | none | 1 | 720 | 19.20 | 51.57 | 0.069 |
| held | 1,000,000 | duckdb | small read | lookup_series | present | 1 | 720 | 23893.88 | 41208.53 | 104.933 |
| held | 1,000,000 | router | small read | lookup_series | present | 1 | 720 | 22.00 | 71.10 | 0.124 |
| held | 1,000,000 | sqlite | write transaction | all | none | 1 | 99,900 | 46.65 | 22974.25 | 72.616 |
| held | 1,000,000 | duckdb | write transaction | all | present | 1 | 99,900 | 75.86 | 10174.38 | 131.559 |
| held | 1,000,000 | router | write transaction | all | present | 1 | 99,900 | 60.89 | 10256.84 | 130.336 |
| held | 10,000,000 | sqlite | small read | all | none | 1 | 49,800 | 19.06 | 247.55 | 0.651 |
| held | 10,000,000 | duckdb | small read | all | present | 1 | 49,800 | 25313.12 | 47393.32 | 452.810 |
| held | 10,000,000 | router | small read | all | present | 1 | 49,800 | 20.99 | 260.45 | 0.468 |
| held | 10,000,000 | sqlite | small read | lookup_doc | none | 1 | 5,096 | 13.11 | 44.99 | 0.065 |
| held | 10,000,000 | duckdb | small read | lookup_doc | present | 1 | 5,096 | 24897.94 | 45159.28 | 390.081 |
| held | 10,000,000 | router | small read | lookup_doc | present | 1 | 5,096 | 15.77 | 63.82 | 0.217 |
| held | 10,000,000 | sqlite | small read | lookup_id | none | 1 | 9,853 | 13.60 | 46.13 | 0.071 |
| held | 10,000,000 | duckdb | small read | lookup_id | present | 1 | 9,853 | 25168.97 | 46445.22 | 207.204 |
| held | 10,000,000 | router | small read | lookup_id | present | 1 | 9,853 | 16.14 | 60.55 | 0.196 |
| held | 10,000,000 | sqlite | small read | lookup_knows | none | 1 | 4,871 | 12.04 | 41.12 | 0.068 |
| held | 10,000,000 | duckdb | small read | lookup_knows | present | 1 | 4,871 | 25675.32 | 49598.92 | 390.899 |
| held | 10,000,000 | router | small read | lookup_knows | present | 1 | 4,871 | 15.05 | 65.56 | 0.231 |
| held | 10,000,000 | sqlite | small read | lookup_kv | none | 1 | 7,496 | 15.16 | 47.93 | 0.651 |
| held | 10,000,000 | duckdb | small read | lookup_kv | present | 1 | 7,496 | 23631.72 | 45195.80 | 308.512 |
| held | 10,000,000 | router | small read | lookup_kv | present | 1 | 7,496 | 18.25 | 63.65 | 0.196 |
| held | 10,000,000 | sqlite | small read | lookup_recent | none | 1 | 14,937 | 75.27 | 119.63 | 0.181 |
| held | 10,000,000 | duckdb | small read | lookup_recent | present | 1 | 14,937 | 26911.78 | 49132.88 | 452.810 |
| held | 10,000,000 | router | small read | lookup_recent | present | 1 | 14,937 | 81.49 | 131.61 | 0.317 |
| held | 10,000,000 | sqlite | small read | lookup_series | none | 1 | 7,547 | 83.74 | 322.68 | 0.494 |
| held | 10,000,000 | duckdb | small read | lookup_series | present | 1 | 7,547 | 23792.72 | 45349.29 | 151.458 |
| held | 10,000,000 | router | small read | lookup_series | present | 1 | 7,547 | 89.63 | 342.11 | 0.468 |
| held | 10,000,000 | sqlite | write transaction | all | none | 1 | 995,004 | 51.16 | 23410.80 | 100.431 |
| held | 10,000,000 | duckdb | write transaction | all | present | 1 | 995,004 | 81.41 | 23584.31 | 157.591 |
| held | 10,000,000 | router | write transaction | all | present | 1 | 995,004 | 67.86 | 23118.22 | 115.695 |
| series | 1,000,000 | sqlite | small read | all | none | 1 | 9,088 | 73.50 | 249.02 | 0.460 |
| series | 1,000,000 | duckdb | small read | all | present | 1 | 9,088 | 21002.15 | 42800.83 | 240.669 |
| series | 1,000,000 | router | small read | all | present | 1 | 1,444 | 76.61 | 268.07 | 0.489 |
| series | 1,000,000 | router | small read | all | given_up | 1 | 7,004 | 74.88 | 244.69 | 0.398 |
| series | 1,000,000 | router | small read | all | running | 1 | 640 | 65.11 | 457.04 | 0.623 |
| series | 1,000,000 | sqlite | small read | series_latest | none | 1 | 2,262 | 61.07 | 104.63 | 0.136 |
| series | 1,000,000 | duckdb | small read | series_latest | present | 1 | 2,262 | 22249.00 | 45833.26 | 240.669 |
| series | 1,000,000 | router | small read | series_latest | present | 1 | 359 | 66.19 | 176.27 | 0.283 |
| series | 1,000,000 | router | small read | series_latest | given_up | 1 | 1,742 | 63.25 | 142.57 | 0.243 |
| series | 1,000,000 | router | small read | series_latest | running | 1 | 161 | 53.61 | 104.00 | 0.250 |
| series | 1,000,000 | sqlite | small read | series_latest_wr | none | 1 | 2,194 | 57.91 | 100.29 | 0.132 |
| series | 1,000,000 | duckdb | small read | series_latest_wr | present | 1 | 2,194 | 19286.78 | 39835.97 | 105.547 |
| series | 1,000,000 | router | small read | series_latest_wr | present | 1 | 344 | 63.19 | 123.35 | 0.388 |
| series | 1,000,000 | router | small read | series_latest_wr | given_up | 1 | 1,676 | 59.82 | 117.22 | 0.246 |
| series | 1,000,000 | router | small read | series_latest_wr | running | 1 | 174 | 50.97 | 83.25 | 0.122 |
| series | 1,000,000 | sqlite | small read | series_recent | none | 1 | 2,355 | 186.34 | 272.61 | 0.460 |
| series | 1,000,000 | duckdb | small read | series_recent | present | 1 | 2,355 | 21464.15 | 43050.70 | 84.473 |
| series | 1,000,000 | router | small read | series_recent | present | 1 | 389 | 197.83 | 343.16 | 0.489 |
| series | 1,000,000 | router | small read | series_recent | given_up | 1 | 1,799 | 184.99 | 273.85 | 0.398 |
| series | 1,000,000 | router | small read | series_recent | running | 1 | 167 | 171.55 | 570.43 | 0.623 |
| series | 1,000,000 | sqlite | small read | series_recent_wr | none | 1 | 2,277 | 80.35 | 134.28 | 0.170 |
| series | 1,000,000 | duckdb | small read | series_recent_wr | present | 1 | 2,277 | 19341.70 | 40477.45 | 101.024 |
| series | 1,000,000 | router | small read | series_recent_wr | present | 1 | 352 | 84.59 | 134.20 | 0.175 |
| series | 1,000,000 | router | small read | series_recent_wr | given_up | 1 | 1,787 | 80.58 | 151.03 | 0.353 |
| series | 1,000,000 | router | small read | series_recent_wr | running | 1 | 138 | 75.92 | 125.41 | 0.135 |
| series | 1,000,000 | sqlite | write transaction | all | none | 1 | 181,506 | 89.88 | 26884.25 | 77.373 |
| series | 1,000,000 | duckdb | write transaction | all | present | 1 | 181,506 | 132.36 | 25324.08 | 295.648 |
| series | 1,000,000 | router | write transaction | all | present | 1 | 29,010 | 101.12 | 25054.44 | 48.620 |
| series | 1,000,000 | router | write transaction | all | given_up | 1 | 139,708 | 94.43 | 25004.85 | 60.878 |
| series | 1,000,000 | router | write transaction | all | running | 1 | 12,788 | 115.06 | 343.78 | 59.869 |
| series | 10,000,000 | sqlite | small read | all | none | 1 | 91,093 | 69.80 | 250.20 | 0.421 |
| series | 10,000,000 | duckdb | small read | all | present | 1 | 91,093 | 20054.99 | 40421.06 | 152.379 |
| series | 10,000,000 | router | small read | all | present | 1 | 10,339 | 72.23 | 241.26 | 0.400 |
| series | 10,000,000 | router | small read | all | given_up | 1 | 77,419 | 72.44 | 242.52 | 0.581 |
| series | 10,000,000 | router | small read | all | running | 1 | 3,335 | 63.77 | 400.62 | 1.131 |
| series | 10,000,000 | sqlite | small read | series_latest | none | 1 | 22,631 | 57.12 | 102.65 | 0.145 |
| series | 10,000,000 | duckdb | small read | series_latest | present | 1 | 22,631 | 21384.71 | 41559.21 | 146.732 |
| series | 10,000,000 | router | small read | series_latest | present | 1 | 2,561 | 62.06 | 111.31 | 0.299 |
| series | 10,000,000 | router | small read | series_latest | given_up | 1 | 19,279 | 60.77 | 108.58 | 0.522 |
| series | 10,000,000 | router | small read | series_latest | running | 1 | 791 | 52.90 | 101.45 | 0.317 |
| series | 10,000,000 | sqlite | small read | series_latest_wr | none | 1 | 22,643 | 53.63 | 97.68 | 0.137 |
| series | 10,000,000 | duckdb | small read | series_latest_wr | present | 1 | 22,643 | 18740.61 | 39036.07 | 132.664 |
| series | 10,000,000 | router | small read | series_latest_wr | present | 1 | 2,588 | 58.80 | 106.02 | 0.272 |
| series | 10,000,000 | router | small read | series_latest_wr | given_up | 1 | 19,219 | 57.65 | 104.08 | 0.296 |
| series | 10,000,000 | router | small read | series_latest_wr | running | 1 | 836 | 48.73 | 91.70 | 0.166 |
| series | 10,000,000 | sqlite | small read | series_recent | none | 1 | 22,886 | 183.64 | 279.77 | 0.421 |
| series | 10,000,000 | duckdb | small read | series_recent | present | 1 | 22,886 | 20725.12 | 41076.25 | 131.602 |
| series | 10,000,000 | router | small read | series_recent | present | 1 | 2,590 | 184.71 | 271.37 | 0.400 |
| series | 10,000,000 | router | small read | series_recent | given_up | 1 | 19,474 | 186.67 | 272.60 | 0.581 |
| series | 10,000,000 | router | small read | series_recent | running | 1 | 822 | 177.11 | 939.68 | 1.131 |
| series | 10,000,000 | sqlite | small read | series_recent_wr | none | 1 | 22,933 | 75.67 | 129.71 | 0.196 |
| series | 10,000,000 | duckdb | small read | series_recent_wr | present | 1 | 22,933 | 18777.38 | 39183.66 | 152.379 |
| series | 10,000,000 | router | small read | series_recent_wr | present | 1 | 2,600 | 80.29 | 134.61 | 0.342 |
| series | 10,000,000 | router | small read | series_recent_wr | given_up | 1 | 19,447 | 79.55 | 131.50 | 0.272 |
| series | 10,000,000 | router | small read | series_recent_wr | running | 1 | 886 | 71.35 | 121.15 | 0.150 |
| series | 10,000,000 | sqlite | write transaction | all | none | 1 | 1,817,518 | 93.48 | 28189.10 | 107.014 |
| series | 10,000,000 | duckdb | write transaction | all | present | 1 | 1,817,518 | 139.96 | 25478.07 | 127.470 |
| series | 10,000,000 | router | write transaction | all | present | 1 | 206,462 | 109.78 | 25338.41 | 57.538 |
| series | 10,000,000 | router | write transaction | all | given_up | 1 | 1,544,509 | 98.65 | 25802.85 | 91.585 |
| series | 10,000,000 | router | write transaction | all | running | 1 | 66,547 | 125.94 | 327.83 | 105.638 |
| tune | 1,000,000 | sqlite | small read | all | none | 1 | 7,696 | 23.14 | 152.98 | 3.054 |
| tune | 1,000,000 | duckdb | small read | all | present | 1 | 7,696 | 26430.37 | 45896.63 | 181.963 |
| tune | 1,000,000 | router | small read | all | present | 1 | 7,696 | 18.11 | 122.48 | 0.568 |
| tune | 1,000,000 | sqlite | small read | lookup_doc | none | 1 | 762 | 15.70 | 43.87 | 0.075 |
| tune | 1,000,000 | duckdb | small read | lookup_doc | present | 1 | 762 | 26145.04 | 44862.62 | 48.905 |
| tune | 1,000,000 | router | small read | lookup_doc | present | 1 | 762 | 12.03 | 66.94 | 0.118 |
| tune | 1,000,000 | sqlite | small read | lookup_id | none | 1 | 1,513 | 18.01 | 51.24 | 0.261 |
| tune | 1,000,000 | duckdb | small read | lookup_id | present | 1 | 1,513 | 26600.77 | 45588.43 | 116.140 |
| tune | 1,000,000 | router | small read | lookup_id | present | 1 | 1,513 | 15.24 | 67.61 | 0.154 |
| tune | 1,000,000 | sqlite | small read | lookup_knows | none | 1 | 754 | 17.32 | 44.26 | 0.067 |
| tune | 1,000,000 | duckdb | small read | lookup_knows | present | 1 | 754 | 26264.99 | 44589.17 | 61.015 |
| tune | 1,000,000 | router | small read | lookup_knows | present | 1 | 754 | 13.00 | 66.23 | 0.207 |
| tune | 1,000,000 | sqlite | small read | lookup_kv | none | 1 | 1,178 | 19.07 | 49.43 | 3.054 |
| tune | 1,000,000 | duckdb | small read | lookup_kv | present | 1 | 1,178 | 25019.12 | 37821.08 | 63.311 |
| tune | 1,000,000 | router | small read | lookup_kv | present | 1 | 1,178 | 16.17 | 64.64 | 0.136 |
| tune | 1,000,000 | sqlite | small read | lookup_recent | none | 1 | 2,334 | 115.46 | 172.21 | 2.993 |
| tune | 1,000,000 | duckdb | small read | lookup_recent | present | 1 | 2,334 | 28271.43 | 48772.01 | 148.266 |
| tune | 1,000,000 | router | small read | lookup_recent | present | 1 | 2,334 | 80.43 | 143.28 | 0.568 |
| tune | 1,000,000 | sqlite | small read | lookup_series | none | 1 | 1,155 | 30.02 | 74.66 | 0.102 |
| tune | 1,000,000 | duckdb | small read | lookup_series | present | 1 | 1,155 | 25235.27 | 45290.08 | 181.963 |
| tune | 1,000,000 | router | small read | lookup_series | present | 1 | 1,155 | 22.56 | 72.49 | 0.210 |
| tune | 1,000,000 | sqlite | write transaction | all | none | 1 | 153,536 | 67.63 | 10698.87 | 73.798 |
| tune | 1,000,000 | duckdb | write transaction | all | present | 1 | 153,536 | 73.27 | 10085.42 | 56.689 |
| tune | 1,000,000 | router | write transaction | all | present | 1 | 153,536 | 60.80 | 10068.95 | 62.092 |
| tune | 10,000,000 | sqlite | small read | all | none | 1 | 76,978 | 18.22 | 246.41 | 0.406 |
| tune | 10,000,000 | duckdb | small read | all | present | 1 | 76,978 | 26902.62 | 45063.51 | 545.405 |
| tune | 10,000,000 | router | small read | all | present | 1 | 76,978 | 19.04 | 251.05 | 0.447 |
| tune | 10,000,000 | sqlite | small read | lookup_doc | none | 1 | 7,748 | 13.22 | 48.53 | 0.080 |
| tune | 10,000,000 | duckdb | small read | lookup_doc | present | 1 | 7,748 | 26438.55 | 41263.74 | 362.728 |
| tune | 10,000,000 | router | small read | lookup_doc | present | 1 | 7,748 | 14.42 | 62.06 | 0.222 |
| tune | 10,000,000 | sqlite | small read | lookup_id | none | 1 | 15,423 | 13.47 | 48.95 | 0.087 |
| tune | 10,000,000 | duckdb | small read | lookup_id | present | 1 | 15,423 | 26726.22 | 45400.41 | 459.866 |
| tune | 10,000,000 | router | small read | lookup_id | present | 1 | 15,423 | 14.74 | 58.80 | 0.274 |
| tune | 10,000,000 | sqlite | small read | lookup_knows | none | 1 | 7,604 | 12.01 | 46.07 | 0.074 |
| tune | 10,000,000 | duckdb | small read | lookup_knows | present | 1 | 7,604 | 27283.69 | 43781.16 | 545.405 |
| tune | 10,000,000 | router | small read | lookup_knows | present | 1 | 7,604 | 13.70 | 62.88 | 0.210 |
| tune | 10,000,000 | sqlite | small read | lookup_kv | none | 1 | 11,568 | 15.21 | 50.69 | 0.075 |
| tune | 10,000,000 | duckdb | small read | lookup_kv | present | 1 | 11,568 | 25195.94 | 42840.07 | 488.489 |
| tune | 10,000,000 | router | small read | lookup_kv | present | 1 | 11,568 | 16.41 | 62.69 | 0.230 |
| tune | 10,000,000 | sqlite | small read | lookup_recent | none | 1 | 23,035 | 73.61 | 113.86 | 0.161 |
| tune | 10,000,000 | duckdb | small read | lookup_recent | present | 1 | 23,035 | 28457.08 | 47477.17 | 398.785 |
| tune | 10,000,000 | router | small read | lookup_recent | present | 1 | 23,035 | 75.84 | 123.99 | 0.447 |
| tune | 10,000,000 | sqlite | small read | lookup_series | none | 1 | 11,600 | 84.24 | 316.15 | 0.406 |
| tune | 10,000,000 | duckdb | small read | lookup_series | present | 1 | 11,600 | 25336.52 | 43749.50 | 426.020 |
| tune | 10,000,000 | router | small read | lookup_series | present | 1 | 11,600 | 87.19 | 329.41 | 0.425 |
| tune | 10,000,000 | sqlite | write transaction | all | none | 1 | 1,535,727 | 49.84 | 21555.22 | 89.007 |
| tune | 10,000,000 | duckdb | write transaction | all | present | 1 | 1,535,727 | 83.11 | 13462.32 | 109.934 |
| tune | 10,000,000 | router | write transaction | all | present | 1 | 1,535,727 | 65.12 | 21267.07 | 152.850 |

## Cost of keeping the copy

| trace | rows | arm | write overhead vs sqlite (s) | sqlite file (MiB) | copy file (MiB) | peak RSS (MiB) | wall (s) |
|---|---|---|---|---|---|---|---|
| held | 1,000,000 | sqlite | 0.0 | 82 | 0 | 71 | 133 |
| held | 1,000,000 | duckdb | -9.4 | 81 | 25 | 150 | 197 |
| held | 1,000,000 | router | -10.2 | 82 | 20 | 153 | 68 |
| held | 10,000,000 | sqlite | 0.0 | 724 | 0 | 154 | 1935 |
| held | 10,000,000 | duckdb | -105.8 | 724 | 115 | 498 | 1908 |
| held | 10,000,000 | router | -112.3 | 726 | 118 | 487 | 710 |
| series | 1,000,000 | sqlite | 0.0 | 137 | 0 | 70 | 160 |
| series | 1,000,000 | duckdb | -8.9 | 138 | 22 | 133 | 364 |
| series | 1,000,000 | router | -29.4 | 193 | 0 | 198 | 132 |
| series | 10,000,000 | sqlite | 0.0 | 1294 | 0 | 146 | 1918 |
| series | 10,000,000 | duckdb | -276.1 | 1294 | 147 | 340 | 3514 |
| series | 10,000,000 | router | -421.7 | 1350 | 0 | 298 | 1507 |
| tune | 1,000,000 | sqlite | 0.0 | 76 | 0 | 74 | 121 |
| tune | 1,000,000 | duckdb | -2.1 | 76 | 28 | 150 | 284 |
| tune | 1,000,000 | router | -2.1 | 77 | 19 | 172 | 82 |
| tune | 10,000,000 | sqlite | 0.0 | 714 | 0 | 176 | 1448 |
| tune | 10,000,000 | duckdb | -11.1 | 714 | 119 | 502 | 2933 |
| tune | 10,000,000 | router | -27.2 | 719 | 108 | 487 | 882 |

## Verdict per model (the reading rule of README.md)

Pays: DuckDB heavy-read time at most 0.5 of SQLite's at 10M on every trace, at most 1.0 at 1M, and no wrong answer on any run of the model's reads. Not worth it: any of those fails. Reaches DuckDB today: at those sizes the router arm's heavy-read time for the model leaves at most 10% of the oracle's gain over SQLite untaken. The speed at other sizes is information and decides nothing.

| model | pays on DuckDB | wrong answers | reaches DuckDB today | numbers |
|---|---|---|---|---|
| table | yes | 0 | no | duckdb/sqlite: held 1M 0.10; tune 1M 0.08; held 10M 0.01; tune 10M 0.01 |
| time series (rowid table) | yes | 0 | yes | duckdb/sqlite: held 1M 0.18; tune 1M 0.14; held 10M 0.02; tune 10M 0.01 |
| time series (WITHOUT ROWID) | NO | 0 | no | duckdb/sqlite: held 1M 1.23; tune 1M 0.93; held 10M 1.01; tune 10M 1.02 |
| document | yes | 0 | no | duckdb/sqlite: held 1M 0.66; tune 1M 0.54; held 10M 0.18; tune 10M 0.18 |
| graph | yes | 0 | yes | duckdb/sqlite: held 1M 0.14; tune 1M 0.10; held 10M 0.02; tune 10M 0.02 |

## Time series trace (read alone)

`_wr` is the layout of MMDBBench's HumemDB and SQLite classes (`WITHOUT ROWID`, which the copy cannot hold: the `duckdb` arm runs it on SQLite). The unsuffixed read is the same question on a rowid table with the same indexes, the form the copy holds. Bucket reads: seconds over the trace; sync is the catch-up the `duckdb` arm paid before the reads (included in its time); lookups: p50 / p99 in microseconds.

| rows | read | sqlite | duckdb | router | oracle | duckdb/sqlite | router/sqlite | sync paid (s) |
|---|---|---|---|---|---|---|---|---|
| 1,000,000 | series_bucket_one | 0.05 | 0.28 | 0.05 | 0.05 | 5.67 | 1.07 | 0.05 |
| 1,000,000 | series_bucket_many | 2.54 | 0.30 | 2.52 | 0.28 | 0.12 | 0.99 | 0.06 |
| 1,000,000 | series_bucket_one_wr | 0.01 | 0.75 | 0.01 | 0.01 | 85.69 | 1.24 | 0.68 |
| 1,000,000 | series_bucket_many_wr | 7.10 | 7.15 | 6.87 | 6.71 | 1.01 | 0.97 | 0.05 |
| 10,000,000 | series_bucket_one | 0.56 | 0.52 | 0.54 | 0.47 | 0.93 | 0.96 | 0.05 |
| 10,000,000 | series_bucket_many | 32.72 | 0.49 | 30.62 | 0.49 | 0.02 | 0.94 | 0.06 |
| 10,000,000 | series_bucket_one_wr | 0.06 | 0.68 | 0.06 | 0.06 | 11.15 | 1.03 | 0.58 |
| 10,000,000 | series_bucket_many_wr | 132.42 | 109.59 | 126.97 | 99.93 | 0.83 | 0.96 | 0.04 |

| rows | lookup | sqlite p50 / p99 (us) | duckdb p50 / p99 (us) | router p50 / p99 (us) |
|---|---|---|---|---|
| 1,000,000 | series_latest | 61 / 105 | 22249 / 45833 | 63 / 143 |
| 1,000,000 | series_latest_wr | 58 / 100 | 19287 / 39836 | 59 / 117 |
| 1,000,000 | series_recent | 186 / 273 | 21464 / 43051 | 186 / 295 |
| 1,000,000 | series_recent_wr | 80 / 134 | 19342 / 40477 | 81 / 147 |
| 10,000,000 | series_latest | 57 / 103 | 21385 / 41559 | 61 / 109 |
| 10,000,000 | series_latest_wr | 54 / 98 | 18741 / 39036 | 57 / 104 |
| 10,000,000 | series_recent | 184 / 280 | 20725 / 41076 | 186 / 278 |
| 10,000,000 | series_recent_wr | 76 / 130 | 18777 / 39184 | 79 / 131 |

Write cost with the change log on, and disk with and without the copy, are in the two tables above for the trace `series`.

Series verdict (README.md): the time series pays on DuckDB when `series_bucket_many` on the rowid table, sync included, is at most 0.5 of `series_bucket_many_wr` on SQLite at 10M and at most 1.0 at 1M, with no wrong answer on any run. The speed at other sizes is information.

| time series | pays on DuckDB | numbers |
|---|---|---|
| write in SQLite, read in DuckDB | yes | duckdb(rowid)/sqlite(WITHOUT ROWID): 1M 0.04; 10M 0.00 |

## Router against always-SQLite on lookups

| trace | rows | router lookup p99 / sqlite lookup p99 | within the limit |
|---|---|---|---|
| held | 1,000,000 | 1.41 | NO |
| held | 10,000,000 | 1.06 | yes |
| series | 1,000,000 | 1.08 | yes |
| series | 10,000,000 | 0.99 | yes |
| tune | 1,000,000 | 0.83 | yes |
| tune | 10,000,000 | 1.04 | yes |
