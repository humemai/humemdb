# Calibration run of 2026-12-31 (kit hdb-616-calib, commit 84e50534; #616)

Made by `summarize.py` from the finished, valid claims on both hosts (the `*-cells.jsonl.gz` files here hold their lines). The mini's throttled claims are left out, so the verdict on a candidate is not decided. The candidate that the summary prints is not usable: the fit on the relative error drives the per-row costs to nearly zero, and it then never picks DuckDB.

cells 842, with another answer 0, refused by the copy 41, unsized 0, with under 3 repetitions 0

## Constants

| host | DuckDB threads | SQLITE_FIXED_NS | SQLITE_NS_PER_ROW | SQLITE_NS_PER_COVERED_ROW | DUCK_FIXED_NS | DUCK_NS_PER_ROW |
|---|---|---|---|---|---|---|
| now in worth.rs | | 30000 | 450 | 4 | 500000 | 8 |
| ex63 | 1 | 1547 | 0.0001297 | 0.05163 | 1.304e+06 | 0 |
| ex63 | 2 | 1486 | 9.496e-05 | 0.05503 | 1.401e+06 | 0 |
| ex63 | 4 | 1539 | 0.0001095 | 0.04992 | 1.576e+06 | 0 |
| mini | 1 | 3875 | 0.000184 | 0.114 | 3.526e+06 | 0.03638 |
| mini | 2 | 3342 | 0.0002376 | 0.08952 | 2.876e+06 | 0.02917 |
| mini | 4 | 3389 | 0.0002352 | 0.07141 | 3.032e+06 | 0.04329 |
| candidate (geometric mean of the hosts at 4 threads) | | 2300 | 0.00016 | 0.06 | 2.2e+06 | 0 |

## The rule against the faster engine

`right`: cells where the engine picked is the faster one or within 5% or 0.1 ms of it. Regret: time above the faster engine, summed. `measured` is the repeated statement through `query_routed` with today's constants and the router's memory; `now` and `candidate` are the first read of a statement, replayed from the estimate.

### 1 DuckDB threads

| group | cells | measured: right, regret ms | now: right, regret ms | candidate: right, regret ms | always SQLite ms | always DuckDB ms |
|---|---|---|---|---|---|---|
| all | 287 | 268, 15513.8 | 240, 4301.2 | 146, 118950.5 | 118950.5 | 486.8 |
| set fit | 189 | 173, 10951.2 | 162, 4229.5 | 91, 86232.6 | 86232.6 | 350.7 |
| set held | 98 | 95, 4562.7 | 78, 71.7 | 55, 32717.9 | 32717.9 | 136.1 |
| cls group | 63 | 61, 75.0 | 54, 49.2 | 22, 30158.6 | 30158.6 | 25.0 |
| cls join | 42 | 41, 11.8 | 34, 54.9 | 15, 20614.9 | 20614.9 | 71.1 |
| cls lookup | 38 | 38, 0.0 | 38, 0.0 | 38, 0.0 | 0.0 | 121.2 |
| cls range | 46 | 43, 16.4 | 43, 51.5 | 42, 408.1 | 408.1 | 197.1 |
| cls setop | 42 | 38, 37.4 | 30, 30.6 | 12, 18138.4 | 18138.4 | 30.6 |
| cls window | 56 | 47, 15373.2 | 41, 4115.0 | 17, 49630.5 | 49630.5 | 41.8 |
| rows 10000 | 80 | 73, 19.1 | 43, 97.4 | 67, 22.3 | 22.3 | 155.5 |
| rows 100000 | 80 | 76, 266.5 | 74, 135.8 | 32, 1493.9 | 1493.9 | 110.2 |
| rows 1000000 | 80 | 76, 2406.6 | 78, 1092.7 | 28, 21071.8 | 21071.8 | 67.7 |
| rows 10000000 | 47 | 43, 12821.6 | 45, 2975.2 | 19, 96362.4 | 96362.4 | 153.4 |

### 2 DuckDB threads

| group | cells | measured: right, regret ms | now: right, regret ms | candidate: right, regret ms | always SQLite ms | always DuckDB ms |
|---|---|---|---|---|---|---|
| all | 278 | 265, 4618.4 | 233, 4092.4 | 144, 116153.3 | 116153.3 | 364.1 |
| set fit | 180 | 168, 3865.3 | 153, 4052.5 | 91, 80165.8 | 80165.8 | 265.5 |
| set held | 98 | 97, 753.2 | 80, 39.8 | 53, 35987.5 | 35987.5 | 98.6 |
| cls group | 63 | 62, 142.4 | 51, 47.1 | 25, 29275.3 | 29275.3 | 22.8 |
| cls join | 38 | 36, 16.1 | 30, 47.3 | 14, 19894.3 | 19894.3 | 45.4 |
| cls lookup | 38 | 38, 0.0 | 38, 0.0 | 38, 0.0 | 0.0 | 88.2 |
| cls range | 46 | 43, 18.3 | 44, 47.2 | 42, 306.3 | 306.3 | 163.8 |
| cls setop | 42 | 38, 42.5 | 30, 29.7 | 12, 18552.7 | 18552.7 | 29.7 |
| cls window | 51 | 48, 4399.1 | 40, 3921.1 | 13, 48124.7 | 48124.7 | 14.1 |
| rows 10000 | 80 | 72, 27.7 | 42, 80.0 | 68, 15.3 | 15.3 | 131.5 |
| rows 100000 | 80 | 78, 12.9 | 76, 82.4 | 30, 1183.2 | 1183.2 | 65.8 |
| rows 1000000 | 71 | 70, 615.0 | 70, 440.9 | 27, 15575.3 | 15575.3 | 73.0 |
| rows 10000000 | 47 | 45, 3962.8 | 45, 3489.0 | 19, 99379.6 | 99379.6 | 93.7 |

### 4 DuckDB threads

| group | cells | measured: right, regret ms | now: right, regret ms | candidate: right, regret ms | always SQLite ms | always DuckDB ms |
|---|---|---|---|---|---|---|
| all | 277 | 263, 4418.6 | 232, 5264.5 | 141, 128923.8 | 128923.8 | 352.3 |
| set fit | 179 | 166, 4288.2 | 153, 5228.5 | 89, 92071.9 | 92071.9 | 256.6 |
| set held | 98 | 97, 130.5 | 79, 36.0 | 52, 36851.9 | 36851.9 | 95.6 |
| cls group | 57 | 54, 39.7 | 46, 43.9 | 23, 25253.9 | 25253.9 | 19.5 |
| cls join | 42 | 40, 23.7 | 34, 50.0 | 15, 22355.2 | 22355.2 | 48.3 |
| cls lookup | 38 | 38, 0.0 | 38, 0.0 | 38, 0.0 | 0.0 | 85.3 |
| cls range | 46 | 42, 16.4 | 43, 48.2 | 41, 324.0 | 324.0 | 165.0 |
| cls setop | 38 | 34, 25.0 | 26, 24.1 | 12, 18277.7 | 18277.7 | 24.1 |
| cls window | 56 | 55, 4313.8 | 45, 5098.3 | 12, 62713.0 | 62713.0 | 10.0 |
| rows 10000 | 80 | 71, 23.6 | 44, 68.7 | 67, 22.6 | 22.6 | 119.7 |
| rows 100000 | 80 | 78, 41.9 | 76, 81.2 | 30, 1336.9 | 1336.9 | 79.5 |
| rows 1000000 | 70 | 70, 45.3 | 68, 1176.9 | 26, 19248.2 | 19248.2 | 73.7 |
| rows 10000000 | 47 | 44, 4307.8 | 44, 3937.8 | 18, 108316.1 | 108316.1 | 79.4 |

replay check: 0 of 550 first reads that cannot end early went to another engine than the replay with today's constants says

## Small reads (10,000 rows, 4 threads), measured

| host | read | SQLite ms | DuckDB ms | routed ms | above the faster ms |
|---|---|---:|---:|---:|---:|
| ex63 | by_agent | 2.06 | 2.27 | 2.37 | 0.30 |
| ex63 | filter | 2.36 | 2.59 | 2.57 | 0.21 |
| ex63 | with_a_note | 0.59 | 2.24 | 2.31 | 1.72 |
| ex63 | except_by_id | 0.40 | 2.12 | 2.31 | 1.90 |
| ex63 | intersect | 0.97 | 2.47 | 2.58 | 1.61 |
| ex63 | gap_to_previous | 6.40 | 5.61 | 6.03 | 0.43 |
| ex63 | number_all | 3.29 | 2.84 | 2.96 | 0.12 |
| ex63 | top3 | 6.17 | 4.41 | 4.74 | 0.32 |
| mini | by_kind_day | 4.49 | 3.72 | 4.05 | 0.34 |
| mini | filter | 4.17 | 4.08 | 4.36 | 0.27 |
| mini | by_team | 6.59 | 3.85 | 5.80 | 1.95 |
| mini | with_a_note | 1.10 | 3.72 | 3.58 | 2.49 |
| mini | newest_quarter | 0.13 | 2.22 | 2.65 | 2.52 |
| mini | except_by_id | 0.68 | 3.61 | 3.93 | 3.25 |
| mini | intersect | 1.75 | 3.99 | 4.34 | 2.59 |
| mini | gap_to_previous | 11.38 | 7.95 | 9.76 | 1.81 |
| mini | newest_per_agent | 9.61 | 6.45 | 7.02 | 0.57 |
| mini | number_all | 5.97 | 4.33 | 4.80 | 0.47 |

## Verdict on the candidate (4 threads)

not decided: 277 of 320 cells have their 3 repetitions
