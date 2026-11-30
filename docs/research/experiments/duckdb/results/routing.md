Results: /home/tk/build-scratch/hdbduck/results/all. Versions: {'apsw': '3.54.1.0', 'duckdb': '2.0.1', 'pyarrow': '26.0.1', 'sqlite': '3.54.1'}. DuckDB threads: 4.

## Oracle (medians)

| statement | family | SQLite ms | DuckDB copy ms | faster | by | same answer | attached ms | Parquet ms |
|---|---|---|---|---|---|---|---|---|
| tpch-q1 | olap | 5098 | 61.3 | duckdb | 83.1x | yes | 804 | 82.5 |
| tpch-q3 | olap | 1473 | 34.1 | duckdb | 43.2x | yes | 523 | 59.0 |
| tpch-q4 | olap | 282 | 26.1 | duckdb | 10.8x | yes | 608 | 37.9 |
| tpch-q5 | olap | 1429 | 33.5 | duckdb | 42.7x | yes | 590 | 63.5 |
| tpch-q6 | olap | 699 | 17.1 | duckdb | 40.9x | yes | 305 | 33.4 |
| tpch-q10 | olap | 3188 | 60.7 | duckdb | 52.5x | yes | 419 | 66.2 |
| tpch-q12 | olap | 1458 | 41.2 | duckdb | 35.4x | yes | 400 | 56.0 |
| tpch-q13 | olap | 3121 | 94.2 | duckdb | 33.1x | yes | 188 | 102 |
| tpch-q14 | olap | 763 | 27.5 | duckdb | 27.8x | yes | 289 | 50.5 |
| tpch-q18 | olap | 974 | 77.7 | duckdb | 12.5x | yes | 500 | 96.1 |
| mem-agent-kind | memory | 521 | 7.4 | duckdb | 70.8x | yes | 87.2 | 5.8 |
| mem-daily | memory | 363 | 7.8 | duckdb | 46.8x | yes | 80.8 | 9.0 |
| mem-top-sessions | memory | 54.8 | 13.5 | duckdb | 4.0x | yes | 64.8 | 11.3 |
| mem-count | memory | 4.1 | 0.509 | duckdb | 8.1x | yes | 49.3 | 0.614 |
| mem-session-newest | memory | 0.098 | 2.8 | sqlite | 28.5x | yes | 1.6 | 9.0 |
| mem-by-id | memory | 0.026 | 0.698 | sqlite | 27.1x | yes | 0.876 | 7.5 |
| mem-session-range | memory | 0.158 | 1.7 | sqlite | 10.5x | yes | 2.1 | 2.4 |
| mem-agent-newest | memory | 103 | 2.1 | duckdb | 50.2x | yes | 45.0 | 6.2 |
| g-top-followed | graph | 16443 | 124 | duckdb | 132.1x | yes | 448 | 120 |
| g-region-pairs | graph | 8119 | 70.9 | duckdb | 114.6x | yes | 405 | 69.2 |
| g-friend-age | graph | 7217 | 64.0 | duckdb | 112.8x | yes | 401 | 70.8 |
| g-two-hop-region | graph | 6907 | 137 | duckdb | 50.5x | yes | 613 | 140 |
| g-two-hop-all | graph | 52257 | 528 | duckdb | 99.0x | yes | 3961 | 432 |
| g-triangles-region | graph | 5640 | 230 | duckdb | 24.5x | yes | 878 | 254 |
| g-reach-all | graph | 4509 | 158 | duckdb | 28.5x | yes | 321 | 2035 |
| g-recommend | graph | 0.072 | 5.9 | sqlite | 80.7x | yes | 299 | 15.1 |
| g-neighbours | graph | 0.060 | 2.8 | sqlite | 46.4x | yes | 3.5 | 8.3 |
| g-node | graph | 0.025 | 0.820 | sqlite | 32.4x | yes | 0.919 | 2.6 |
| g-var-1-3 | graph | 0.151 | 71.2 | sqlite | 470.8x | yes | 233 | 422 |
| g-shortest | graph | 0.614 | 58.5 | sqlite | 95.3x | yes | 232 | 656 |

## Memory, reads and plan estimates per run

| statement | SQLite peak RSS +MiB | DuckDB peak RSS +MiB | SQLite read MiB | DuckDB read MiB | SQLite heap high water MiB | plan scan rows | plan loop rows |
|---|---|---|---|---|---|---|---|
| tpch-q1 | 2.8 | 0.9 | 1242.63 | 0.0 | 4.9 | 6001215 | 6001215 |
| tpch-q3 | 0.3 | 11.2 | 3498.83 | 0.0 | 4.2 | 150000 | 14550000 |
| tpch-q4 | 0.3 | 3.1 | 428.74 | 0.0 | 4.1 | 1500000 | 9000000 |
| tpch-q5 | 0.0 | 6.9 | 2751.09 | 0.0 | 2.7 | 1500000 | 33000000 |
| tpch-q6 | 0.0 | 0.0 | 768.59 | 0.0 | 2.1 | 6001215 | 6001215 |
| tpch-q10 | 0.0 | 17.6 | 7078.78 | 0.0 | 2.2 | 150000 | 14700000 |
| tpch-q12 | 0.1 | 3.5 | 998.96 | 0.0 | 3.1 | 1500000 | 9000000 |
| tpch-q13 | 0.0 | 7.8 | 6064.32 | 0.0 | 4.1 | 150000 | 2550000 |
| tpch-q14 | 0.0 | 9.3 | 1059.28 | 0.0 | 2.1 | 6001215 | 12002430 |
| tpch-q18 | 0.0 | 20.1 | 839.08 | 0.0 | 2.3 | 6001215 | 6001222 |
| mem-agent-kind | 0.0 | 0.1 | 258.84 | 0.0 | 4.2 | 1000000 | 1000000 |
| mem-daily | 0.0 | 0.6 | 242.38 | 0.0 | 4.2 | 1000000 | 1000000 |
| mem-top-sessions | 0.0 | 3.9 | 15.29 | 0.0 | 2.9 | 1000000 | 1000000 |
| mem-count | 0.0 | 0.0 | 15.29 | 0.0 | 2.1 | 1000000 | 1000000 |
| mem-session-newest | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 50 |
| mem-by-id | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 1 |
| mem-session-range | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 250000 |
| mem-agent-newest | 0.0 | 0.1 | 224.22 | 0.0 | 2.2 | 1000000 | 1000000 |
| g-top-followed | 0.0 | 79.3 | 38449.04 | 0.0 | 2.2 | 1000000 | 19000000 |
| g-region-pairs | 0.0 | 31.2 | 13270.11 | 0.0 | 4.3 | 1000000 | 11000000 |
| g-friend-age | 0.0 | 44.9 | 13272.06 | 0.0 | 4.3 | 1000000 | 11000000 |
| g-two-hop-region | 0.0 | 34.2 | 13284.65 | 0.0 | 4.2 | 1000000 | 61000000 |
| g-two-hop-all | 0.0 | 228.1 | 108195.39 | 0.01 | 5.4 | 1000000 | 61000000 |
| g-triangles-region | 0.0 | 57.9 | 12501.62 | 0.0 | 2.1 | 1000000 | 286000000 |
| g-reach-all | 0.0 | 128.3 | 6587.14 | 0.0 | 6.2 | 0 | 5 |
| g-recommend | 0.0 | 0.2 | 0.0 | 0.0 | 2.2 | 0 | 60 |
| g-neighbours | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 11 |
| g-node | 0.0 | 0.0 | 0.0 | 0.0 | 2.1 | 0 | 1 |
| g-var-1-3 | 0.0 | 221.8 | 0.0 | 0.0 | 2.4 | 0 | 10 |
| g-shortest | 0.0 | 128.3 | 0.0 | 0.0 | 2.3 | 0 | 5 |

## Routing approaches

Sum of the best engine's medians over all statements: 1818 ms.

| approach | agrees with oracle | time lost ms | worst single loss ms | decision time | sum of chosen medians ms |
|---|---|---|---|---|---|
| a. hard rules only (every other read to SQLite) | 8/30 | 118804 | 51729 (g-two-hop-all) | 0 | 120622 |
| always DuckDB | 22/30 | 143 | 71.0 (g-var-1-3) | 0 | 1961 |
| b1. statement shape, March 2026 rule | 23/30 | 924 | 682 (tpch-q6) | 13 us (Python regular expressions) | 2742 |
| b2. shape plus plan anchor | 28/30 | 998 | 896 (tpch-q18) | 13 us + the plan (see c) | 2816 |
| c. plan estimate, loop rows >= 100,000 | 28/30 | 4352 | 4351 (g-reach-all) | 0.041 ms median (EXPLAIN QUERY PLAN + estimate) | 6170 |
| f. caller hint (reports marked analytics) | 29/30 | 101 | 101 (mem-agent-newest) | 0 | 1920 |
| d. feedback, SQLite first, 1 run per statement | 8/30 (last run) | 118804 over 1 runs each | 51729 (g-two-hop-all) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, b2 first, explore at 10 ms+, 1 run per statement | 28/30 (last run) | 998 over 1 runs each | 896 (tpch-q18) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, SQLite first, 10 runs per statement | 30/30 (last run) | 118947 over 10 runs each | 51729 (g-two-hop-all) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, b2 first, explore at 10 ms+, 10 runs per statement | 30/30 (last run) | 117931 over 10 runs each | 51729 (g-two-hop-all) | under 1 us (a lookup by fingerprint) | n/a |
| d. feedback, b2 first, explore at 10 ms+, the other engine stopped at the first one's time, 10 runs per statement | 30/30 (last run) | 2719 over 10 runs each | 896 (tpch-q18) | under 1 us (a lookup by fingerprint) | n/a |
| e. LLM classifier, 1000 ms per call, assumed always right | 30/30 (assumed) | 30000 (its own calls) | 1000 per statement | 1000 ms | 31818 |
| e. LLM classifier, 600 ms per call, assumed always right | 30/30 (assumed) | 18000 (its own calls) | 600 per statement | 600 ms | 19818 |

Threshold sweep for c (agreement; tuned on the same statements, so optimistic):

| loop rows >= | agrees |
|---|---|
| 1,000 | 28/30 |
| 10,000 | 28/30 |
| 100,000 | 28/30 |
| 1,000,000 | 29/30 |
| 10,000,000 | 18/30 |

## Picks per statement (S = SQLite, D = DuckDB)

| statement | oracle | b1 | b2 | c | f |
|---|---|---|---|---|---|
| tpch-q1 | duckdb | D | D | D | D |
| tpch-q3 | duckdb | D | D | D | D |
| tpch-q4 | duckdb | D | D | D | D |
| tpch-q5 | duckdb | D | D | D | D |
| tpch-q6 | duckdb | S | D | D | D |
| tpch-q10 | duckdb | D | D | D | D |
| tpch-q12 | duckdb | D | D | D | D |
| tpch-q13 | duckdb | D | D | D | D |
| tpch-q14 | duckdb | D | D | D | D |
| tpch-q18 | duckdb | D | S | D | D |
| mem-agent-kind | duckdb | D | D | D | D |
| mem-daily | duckdb | D | D | D | D |
| mem-top-sessions | duckdb | D | D | D | D |
| mem-count | duckdb | S | D | D | D |
| mem-session-newest | sqlite | S | S | S | S |
| mem-by-id | sqlite | S | S | S | S |
| mem-session-range | sqlite | S | S | D | S |
| mem-agent-newest | duckdb | S | S | D | S |
| g-top-followed | duckdb | D | D | D | D |
| g-region-pairs | duckdb | D | D | D | D |
| g-friend-age | duckdb | D | D | D | D |
| g-two-hop-region | duckdb | D | D | D | D |
| g-two-hop-all | duckdb | D | D | D | D |
| g-triangles-region | duckdb | D | D | D | D |
| g-reach-all | duckdb | D | D | S | D |
| g-recommend | sqlite | D | S | S | S |
| g-neighbours | sqlite | D | S | S | S |
| g-node | sqlite | S | S | S | S |
| g-var-1-3 | sqlite | D | S | S | S |
| g-shortest | sqlite | D | S | S | S |

## When the copy must catch up first

| pending changes | apply ms (lineitem copy, fastest variant) | statements that flip to SQLite | which |
|---|---|---|---|
| 100 | 6.5 | 1 | mem-count |
| 10,000 | 53.1 | 2 | mem-top-sessions, mem-count |

## Short write transactions (insert one row, update one row, commit; 500 each)

| engine | median ms | p99 ms |
|---|---|---|
| duckdb_file | 1.9236 | 3.5074 |
| sqlite_wal_full | 0.1137 | 0.2718 |
| sqlite_wal_normal | 0.0207 | 0.0673 |

