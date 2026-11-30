## Data and files

| item | value |
|---|---|
| rows | lineitem 6,001,215, knows 5,000,000, orders 1,500,000, memories 1,000,000, person 1,000,000, part 200,000, customer 150,000, supplier 10,000, nation 25, region 5 |
| SQLite file with indexes (MiB) | 1541.0 |
| DuckDB copy file, same tables (MiB) | 360.8 |
| Parquet snapshot, same tables (MiB) | 390.8 |
| load into SQLite (ms) | 36,479 |
| SQLite indexes and ANALYZE (ms) | 8,582 |
| load into DuckDB (ms) | 5,378 |
| SQLite page cache | PRAGMA cache_size = -2000 (the default) |

## Speed of each option against SQLite (22 analytical statements, 8 lookups; geometric means of the per-statement median ratios)

| option | analytical, against SQLite | analytical, time against the copy | analytical statements slower than SQLite | worst analytical statement, time / SQLite's | lookups, against SQLite |
|---|---|---|---|---|---|
| DuckDB copy | 37.7x faster | 1.0x | 0 of 22 | mem-top-sessions, 0.25 | 51x slower |
| DuckDB on the attached file (separate process) | 4.3x faster | 8.8x | 3 of 22 | mem-count, 12.00 | 118x slower |
| DuckDB on a Parquet snapshot | 27.0x faster | 1.4x | 0 of 22 | g-reach-all, 0.45 | 209x slower |

Answers: 30 of 30 statements returned the same answer in SQLite and in the DuckDB copy.

Parquet snapshot: 11,237 ms for all tables through the attached file (lineitem 7,799 ms), 390.8 MiB.

## Applying changes to a copy of lineitem (6,001,923 rows; medians of 3, ms)

| changes (a third each inserts, updates, deletes) | file copy, no index | file copy, unique index on the key | copy in memory, no index | of which reading SQLite (no index) | peak RSS +MiB (no index) |
|---|---|---|---|---|---|
| 1 | 3.76 | 4.68 | 3.4 | 0.08 | 1.6 |
| 100 | 8.45 | 15.12 | 6.54 | 0.23 | 0.8 |
| 10,000 | 63.22 | 92.06 | 53.07 | 26.01 | 9.8 |
| 100,000 | 509.72 | 844.11 | 393.22 | 239.22 | 81.7 |

| item | value |
|---|---|
| initial copy of lineitem through the store's own connection (ms) | 24,548 |
| peak RSS above start during it (MiB) | 454 |
| lineitem copy file after the initial copy, then after all applies (MiB) | 180.5, 241.3 |
| building the unique index on the copy's key (ms) | 536 |
| copying the file copy into memory (ms), and its RSS growth (MiB) | 1,232, 1,113 |
| process RSS at the end, with the file and the memory copy open (MiB) | 1,768 |
| copy equals SQLite afterwards (rows, sum, key sum): file, memory | True, True |
| writer transaction, 1 row, without and with the triggers (ms) | 0.018, 0.0234 |
| writer transaction, 100 rows, without and with the triggers (ms) | 0.8088, 0.9365 |

## Freshness while a writer commits (memories, 15 s per row, a query every 100 ms)

| copy | commits/s x rows | mode | apply p50 ms | apply p95 ms | changed rows per apply p50 | staleness p50 ms | staleness p95 ms | staleness max ms | DuckDB query p50 ms | SQLite same query p50 ms | writer commit p99 ms alone / with reader |
|---|---|---|---|---|---|---|---|---|---|---|---|
| file | 50 x 1 | catchup | 4.099 | 6.223 | 6 | 0.0 | 4.369 | 8.135 | 5.723 | 405.144 | 0.191 / 0.176 |
| file | 50 x 1 | interval | 4.451 | 4.675 | 73 | 425.132 | 959.592 | 1343.084 | 6.278 | 402.284 | 0.191 / 0.181 |
| file | 500 x 10 | catchup | 4.987 | 6.895 | 281 | 4.918 | 7.448 | 73.442 | 6.613 | 422.265 | 0.205 / 0.186 |
| file | 500 x 10 | interval | 11.201 | 11.468 | 3811 | 444.44 | 986.38 | 1377.189 | 7.924 | 433.795 | 0.205 / 0.179 |
| memory | 50 x 1 | catchup | 3.468 | 3.684 | 6 | 0.0 | 2.548 | 4.004 | 9.992 | 442.712 | 0.165 / 0.137 |
| memory | 50 x 1 | interval | 3.818 | 3.958 | 77 | 445.68 | 999.455 | 1402.478 | 10.571 | 440.213 | 0.165 / 0.152 |
| memory | 500 x 10 | catchup | 4.333 | 6.199 | 291 | 3.841 | 6.312 | 6.831 | 10.373 | 457.774 | 0.171 / 0.188 |
| memory | 500 x 10 | interval | 8.45 | 9.954 | 2621 | 452.592 | 941.793 | 1319.319 | 11.032 | 468.223 | 0.171 / 0.188 |

Copy equals SQLite after the runs: True.

## Peak resident memory and wall time of each step's process

| step | peak RSS MiB | wall time |
|---|---|---|
| arms-build | 3,889 | 0:58.14 |
| attach | 1,256 | 1:46.19 |
| build | 3,894 | 0:57.38 |
| copy | 1,828 | 1:24.44 |
| freshness-file | 1,152 | 1:24.15 |
| freshness-memory | 1,204 | 1:23.40 |
| oracle | 1,137 | 6:46.45 |

