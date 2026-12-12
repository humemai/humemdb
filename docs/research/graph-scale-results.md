# Latency at scale of the graph storage designs

Research note, 2026-12-12, for [#429](https://github.com/humemai/humemdb/issues/429) (part of [#430](https://github.com/humemai/humemdb/issues/430)). It reports the six kits of the scale study on SQLite at 100k and 1M nodes, against the expectations written before any timed run (the pre-registration is the first comment of the study on #429 and `bench/graph-scale/README.md`), and says which expectations were not met. The kits, their raw results, and the reports are in [`experiments/graph-scale-429/`](experiments/graph-scale-429/README.md).

## The answer

Observed, at 1M nodes unless named. Schema size (the `typecount` kit, 100k nodes): B has 7 objects at 10, 100, and 1,000 types and opens in 718.7 µs; C2 grows to 1506 objects and 4237.1 µs, C to 4502 objects and 15k µs, `a` to 3500 objects and 11k µs. Reads: B costs 3.96x to 4.85x of `a` on a point lookup (36.1 µs for JSONB), and `anyhop` (29.4 µs for B against 46.5 µs for C, 1.58x) is inside the noise band with no A/A check, so it is not read. Property storage inside B: JSONB is 2.55x faster than JSON on an unindexed property filter, its file is 94 percent of the JSON file, and its `insert` median is 7.9 ms against 8.1 ms for JSON (inside the noise band and `b-jsonb` has no A/A check, so the write times are not read). A generated column helps only if the planner uses its index, and in no B design did it without statistics (`filter_idx` 68.1 ms or more in all five, against 13.4 µs or less for `a`, `c`, and `c2`); the `props` rerun shows the index used after `ANALYZE` for each of its B designs (JSON, rows, interned names, relation name, first label), and without it when the first label is on `node` or the properties are rows.

Inferred, not tested: the generic tables rule says a graph write never makes a table per label and declared tables stay as they are. Only B keeps the schema size constant under that rule, so the layout that fits it is B. Within B, the measurements favour JSONB for the properties (smaller file, faster unindexed filters; the write times are not read), and a query shape or `ANALYZE` that makes the planner use the property index, since without it a filter on B is a scan of the whole table for all five storages of the first kit and for four of the six designs of the `props` rerun (`b-eav` and `b-first` use the index). The price against the other designs, at 1M nodes, is a point lookup 3.96x to 4.85x of `a` (31.0 µs to 38.0 µs, the five storages) and a one-hop traversal 2.57x to 5.34x of `a` (`b-json`, which the A/A arm marks noisy, left out). Against `c` and `c2` the one-hop ratios of `b-genstored`, `b-jsonb`, and `b-typed` (1.05x to 1.16x) are inside the noise band with no A/A check and are not read; `b-genvirtual` is 2.18x to 2.25x, noise not bounded. We did not test a mixed layout (typed tables for the hot labels, B for the rest), and the filter after `ANALYZE` was measured in the `props` rerun, not for all five storages.

## The six kits

| kit | question | designs |
|---|---|---|
| `graph-scale` | which design, which property storage | A, B in five property storages (JSON, JSONB, generated `STORED` and `VIRTUAL`, typed), C, C2 |
| `props` | property rows, interned names, relation name, first label | B with each of these |
| `adjacency` | adjacency | B and C2 with covering indexes against a persistent adjacency table, C with the table id inside the node id |
| `superseded` | superseded facts | B with `valid_at` and `invalid_at`, a full against a partial index, at three shares superseded |
| `references` | outside HumemDB | A beside LadybugDB and DuckDB with DuckPGQ, and A as Cypher through HumemDB |
| `typecount` | the number of types | A, B, C, C2 at 10, 100, and 1,000 types |

A is a table per label and type (what HumemDB maps today), B generic `node`, `node_label`, and `edge` tables, C typed tables behind a registry, C2 typed node tables with one edge table (see [graph storage designs](graph-storage-designs.md)). Every kit is one repetition per label times 7 (the `aa` arm repeats the same designs and fixtures as the noise check), p50 and p99 per repetition, the median over repetitions with a bootstrap 95 percent interval, on one lane of two cpus. Figures below are medians of the per-repetition p50 and ratios are ratios of those medians.

## Validity

The rules are V1 to V5 of the pre-registration. Per its edit of 2026-12-08, other jobs on other lanes are recorded, not a void, and the A/A arm measures their effect for the designs it repeated; the A/A arm did not repeat every design, and the rule below says how the other cells are read. The first four of the kits below are reruns (`-r2`) with a private work folder each, after the first runs shared one (void, see the study). The answer check V5 was inactive in the report of the reruns (humemdb#537) and is fixed in #538; the first-run kits ran at a pin where it worked, and the reruns were checked again with the fixed report.

Reruns:

| kit | started (JST) | other jobs at start | other jobs that overlapped the run | longest overlap | repetitions main / A/A | A/A p50 ratio, cells of 100 µs or more | A/A p50 ratio, cells under 100 µs | verdict |
|---|---|---|---|---|---|---|---|---|
| `props` | 2026-12-09 08:16 | 3 | 3 | 4907 s of 4911 s | 7 / 7 | 34 cells, 0.948 to 1.053 | 12 cells, 0.986 to 1.034 | valid for the cells with an A/A check (46 of 268), noise not bounded for the others |
| `adjacency` | 2026-12-09 09:38 | 3 | 3 | 3136 s of 3140 s | 7 / 7 | 30 cells, 0.918 to 1.071 | 16 cells, 0.980 to 1.006 | valid for the cells with an A/A check (46 of 268), noise not bounded for the others |
| `superseded` | 2026-12-09 10:31 | 3 | 3 | 196 s of 200 s | 7 / 7 | 5 cells, 0.962 to 1.027 | 11 cells, 0.963 to 1.020 | valid for the cells with an A/A check (16 of 48), noise not bounded for the others |
| `references` | 2026-12-09 07:57 | 0 | 4 | 1175 s of 1186 s | 7 / 0 | no A/A arm | no A/A arm | valid, noise not bounded; 2 cells wrong |

First-run kits:

| kit | started (JST) | run | other jobs at start | other jobs that overlapped | repetitions main / A/A | A/A, cells of 100 µs or more | answers (V5) | verdict |
|---|---|---|---|---|---|---|---|---|
| `graph-scale` | 2026-12-08 17:48 | 57 min | 2 | 3 | 7 / 7 | 33 cells, 0.843 to 1.868; 3 outside 0.90 to 1.10 | all designs agree on every read query (18 query and size pairs) | valid for the cells with an A/A check (62 of 184; 3 of those noisy, not read), noise not bounded for the others |
| `typecount` | 2026-12-08 20:04 | 24 s | 3 | 3 | 7 / 0 | no A/A arm | no read queries | valid, noise not bounded |

Observed: every kit ran on its lane's cpus (V1) and the throttle counters did not grow (V2 held in all four). `props`, `adjacency`, and `superseded` started with other lanes busy; `references` started with no other job (the other lanes were held), and three other lanes then started within seconds, so it also ran beside neighbours for about 99 percent of its run. The A/A arm repeated only some designs of each of the first three kits (V4 asks for the same designs again), so the range above covers the checked cells only.

**What the A/A arm covered.** A cell is checked when the A/A arm ran it and its A/A ratio is inside 0.90 to 1.10; the A/A arm repeated only some designs, so the other cells have no check and their noise is not bounded. A difference between two cells is read as before when both are checked. When one of them has no check, we read it only if the ratio lies outside the widest A/A band of the study (the widest A/A ratio seen in the kit, never below 1.10, the V4 gate; a kit with no A/A arm takes the widest of all the others, which ran on the same lanes beside the same neighbours), because inside it a difference cannot be told from noise. The band is `props` 1.10, `adjacency` 1.10, `superseded` 1.10, `references` 1.87. A row of the tables below says "not read" when its ratios fall inside the band, and "noise not bounded" when it is read.

- `props`: 46 of 268 cells have an A/A check (`sql` arm, designs `b-eav`, `b-json`); no check for the designs `b-first`, `b-intern`, `b-ml`, `b-relprop` and for the whole `sqla` arm.
- `adjacency`: 46 of 268 cells have an A/A check (`sql` arm, designs `b-json`, `c2`); no check for the designs `b-adj`, `c`, `c-gid`, `c2-adj` and for the whole `sqla` arm.
- `superseded`: 16 of 48 cells have an A/A check (`sql` arm, designs `b-sup-50-full`, `b-sup-50-partial`); no check for the designs `b-sup-0-full`, `b-sup-0-partial`, `b-sup-90-full`, `b-sup-90-partial`.
- `references`: no A/A arm, 78 cells without a check.

Observed: both kits ran on their lane's cpus with the throttle counters flat (V1 and V2 held). The `typecount` kit is 24 seconds long and has no A/A arm, so its figures are not bounded for noise and we read only large differences. In `graph-scale` the A/A arm marks these cells noisy, and we do not read them: `b-json` `update` at 100k, `b-json` `hop1` at 1M, `b-json` `hop2` at 1M. The A/A arm repeated only 3 of the 8 designs (`a`, `b-json`, `c2`), so the cells of the others are not checked.

**What the A/A arm covered.** A cell is checked when the A/A arm ran it and its A/A ratio is inside 0.90 to 1.10; the A/A arm repeated only some designs, so the other cells have no check and their noise is not bounded. A difference between two cells is read as before when both are checked. When one of them has no check, we read it only if the ratio lies outside the widest A/A band of the study (the widest A/A ratio seen in the kit, never below 1.10, the V4 gate; a kit with no A/A arm takes the widest of all the others, which ran on the same lanes beside the same neighbours), because inside it a difference cannot be told from noise. The band is `graph-scale` 1.87, `typecount` 1.87. A row of the tables below says "not read" when its ratios fall inside the band, and "noise not bounded" when it is read.

## Which design, which property storage (`graph-scale`)

Measured: p50 of one repetition, median over the repetitions, `sql` arm (hand-written SQL, no `ANALYZE`; this kit has no `sqla` arm, that is in the `props` rerun), at 1M nodes. Designs: `a` a table per label and type, `b-*` generic tables with the property storage named, `c` typed tables behind a registry, `c2` one edge table with a property table per type.

| query | `a` | `b-json` | `b-jsonb` | `b-genstored` | `b-genvirtual` | `b-typed` | `c` | `c2` |
|---|---|---|---|---|---|---|---|---|
| `point` | 7.8 µs | 37.6 µs | 36.1 µs | 36.0 µs | 38.0 µs | 31.0 µs | 7.8 µs | 7.9 µs |
| `filter_idx` | 13.2 µs | 319.2 ms | 120.4 ms | 72.8 ms | 326.1 ms | 68.1 ms | 13.3 µs | 13.4 µs |
| `filter_noidx` | 38.5 ms | 326.6 ms | 127.9 ms | 332.6 ms | 328.7 ms | 70.2 ms | 39.0 ms | 36.8 ms |
| `hop1` | 37.3 µs | noisy, not read | 102.7 µs | 96.3 µs | 199.0 µs | 95.9 µs | 88.5 µs | 91.5 µs |
| `hop2` | 85.3 µs | noisy, not read | 160.9 µs | 152.4 µs | 719.9 µs | 169.7 µs | 113.9 µs | 139.8 µs |
| `anyhop` | 15.5 µs | 30.2 µs | 29.4 µs | 29.9 µs | 33.7 µs | 29.6 µs | 46.5 µs | 30.1 µs |
| `path13` | 998.1 µs | 1.2 ms | 1.1 ms | 1.2 ms | 2.5 ms | 1.1 ms | 1.1 ms | 1.2 ms |
| `insert` | 8.4 ms | 8.1 ms | 7.9 ms | 8.5 ms | 8.8 ms | 8.1 ms | 7.7 ms | 7.9 ms |
| `update` | 8.3 ms | 8.0 ms | 7.7 ms | 8.4 ms | 8.5 ms | 7.9 ms | 7.4 ms | 7.7 ms |
| file | 270 MB | 488 MB | 459 MB | 503 MB | 488 MB | 377 MB | 311 MB | 409 MB |

The same table at 100k nodes is the section `sql arm, 100000 nodes` of the kit's report, [`graph-scale-33227fca65-20261208/main/analysis.txt`](experiments/graph-scale-429/graph-scale-33227fca65-20261208/main/analysis.txt).

| pre-registered expectation | measured | result |
|---|---|---|
| Point lookup: `a`, `c`, `c2` about 5 µs | 7.4 µs to 7.9 µs | not met, noise not bounded |
| Point: B 3 to 8 times slower than `a` (JSON, JSONB, generated) | 4.60x to 4.85x of `a` | met, noise not bounded |
| Point: JSONB about 1.5 times faster than JSON | JSON over JSONB 1.02x to 1.04x | not read: inside the noise band, no A/A check |
| Point: typed columns the closest of B to `a` | `b-typed` 3.95x to 3.96x of `a`; the others in B 4.60x to 4.85x | met, noise not bounded |
| Point: growth from 100k to 1M under 1.5 times, all designs | 1.03x to 1.06x | not read: inside the noise band, no A/A check |
| Filter with its index, no statistics: B does not use the index, tens to hundreds of milliseconds at 1M; `a`, `c`, `c2` under 20 µs | B 68.1 ms to 326.1 ms; `a`, `c`, `c2` 13.2 µs to 13.4 µs | met, noise not bounded |
| Property reads: JSONB 1.5 to 3 times faster than JSON | `filter_noidx` JSON over JSONB 2.52x to 2.55x | met, noise not bounded |
| Property reads: typed columns 3 to 6 times faster than JSON | `filter_noidx` JSON over typed 4.60x to 4.65x | met, noise not bounded |
| `STORED` file about 10 percent larger than `VIRTUAL` | 1.03x | not met |
| Update of one property hidden by the commit sync | `update` p50 7.7 ms to 8.5 ms across the five storages and both sizes (noisy cells left out) | range only |
| One hop: `a`, `c`, `c2` ahead of B (JSON) by 1.5 to 3 times | `b-json` `hop1` over `a`, `c`, `c2` 1.46x to 2.82x (the 1M cell of `b-json` is noisy and left out) | not read: inside the noise band, no A/A check |
| One hop 20 to 80 µs | 25.8 µs to 199.0 µs across designs and sizes (noisy cells left out) | not met, noise not bounded |
| `*1..3` about equal across designs, 1 to 3 ms at 100k | at 100k 754.1 µs to 894.1 µs, spread 1.19x | equal: not read: inside the noise band, no A/A check; absolute: not met, noise not bounded |

## Type count (`typecount`)

Measured: 100k nodes and 300k relationships over 10, 100, or 1,000 types, p50 over 7 repetitions (VM steps in brackets where the expectation was about steps). `b-json` is design B.

| types | design | schema objects | first query on a new connection | `hop1` | `hop2` | untyped hop, label known | untyped hop, every type | delete one node |
|---|---|---|---|---|---|---|---|---|
| 10 | `a` | 35 | 774.5 µs | 20.7 µs | 29.5 µs | 7.4 µs | 7.7 µs (74 st) | 99k µs (327 st) |
| 10 | `b-json` | 7 | 711.4 µs | 41.6 µs | 60.1 µs | 4.5 µs | 4.1 µs (29 st) | 41k µs (210 st) |
| 10 | `c` | 47 | 819.8 µs | 35.0 µs | 46.7 µs | 41.7 µs | 7.9 µs (74 st) | 44k µs (341 st) |
| 10 | `c2` | 21 | 728.8 µs | 39.0 µs | 55.2 µs | 21.8 µs | 4.2 µs (29 st) | 39k µs (172 st) |
| 100 | `a` | 350 | 1521.6 µs | 16.0 µs | 26.5 µs | 6.6 µs | 99.9 µs (514 st) | 109k µs (327 st) |
| 100 | `b-json` | 7 | 717.0 µs | 31.7 µs | 50.5 µs | 3.7 µs | 3.6 µs (19 st) | 37k µs (210 st) |
| 100 | `c` | 452 | 1928.7 µs | 27.9 µs | 40.3 µs | 37.8 µs | 95.6 µs (514 st) | 45k µs (2051 st) |
| 100 | `c2` | 156 | 1003.7 µs | 30.1 µs | 46.1 µs | 19.9 µs | 3.6 µs (19 st) | 37k µs (172 st) |
| 1000 | `a` | 3500 | 11k µs | 15.8 µs | 26.3 µs | 6.0 µs | 4230.9 µs (5022 st) | 111k µs (327 st) |
| 1000 | `b-json` | 7 | 718.7 µs | 31.2 µs | 48.6 µs | 3.5 µs | 3.5 µs (19 st) | 42k µs (210 st) |
| 1000 | `c` | 4502 | 15k µs | 27.8 µs | 40.3 µs | 38.5 µs | 4361.1 µs (5022 st) | 78k µs (19151 st) |
| 1000 | `c2` | 1506 | 4237.1 µs | 30.5 µs | 46.1 µs | 20.4 µs | 3.6 µs (19 st) | 41k µs (172 st) |

| pre-registered expectation | measured | result |
|---|---|---|
| C: `hop1` and `hop2` within 1.3 times at every type count | `hop1` 0.79x to 0.80x, `hop2` 0.86x of the 10-type time | not read: inside the noise band, no A/A check |
| C: schema objects about 4.5 per type (4,502 at 1,000 types) | 4502 at 1,000 types (4.50 per type); B 7, C2 1506, `a` 3500 | met |
| First query on a new connection: milliseconds at 1,000 types in C, under 1 ms for B | C 15k µs, `a` 11k µs, C2 4237.1 µs, B 718.7 µs | met |
| Untyped hop from an unknown label: 5,000 VM steps at 1,000 types for C, 29 for B and C2 | C 5022 st, B 19 st, C2 19 st | C met; B and C2 below 29 |
| Delete of a node in C costs one trigger per type: about 19,000 VM steps at 1,000 types, against 200 for B | C 19151 st, B 210 st (time 78k µs against 42k µs) | met |

## Property storage in B (`props`)

Measured: p50 of one repetition, median over the repetitions, `sql` arm (hand-written SQL, no `ANALYZE`) unless named, baseline `b-json`.

| pre-registered expectation | measured | result |
|---|---|---|
| Rows (`b-eav`): reading a node 3 to 5 times JSON | `point` 1.44x to 1.53x of JSON | not met |
| Rows: the filter on one key through the partial index is the fastest | `filter_idx` 58.8 µs at 1M against 331.1 ms for JSON (0.02 percent to 0.15 percent of JSON) | met |
| Rows: file 1.5 to 2 times JSON | 1.06x of JSON | not met |
| Interned names (`b-intern`): reads within 10 percent of text | 0.95x to 1.07x of JSON over `point`, `hop1`, `hop2`, `path13`, `shortest` | not read: inside the noise band, no A/A check |
| Interned: file 5 to 15 percent smaller | 14.7 percent to 15.4 percent smaller | not met, by 0.4 points |
| Interned: the untyped hop is slower | `anyhop` 1.20x to 1.21x of JSON | met, noise not bounded |
| Relation name as a property (`b-relprop`): one hop within 1.3 times | `hop1` 1.07x to 1.09x of JSON | not read: inside the noise band, no A/A check |
| Relation name as a property: file larger | 1.06x of JSON | met |
| First label on `node` (`b-first`): label count 1.5 to 3 times faster than the `node_label` join (`b-ml`) | `label_count` 0.98x to 1.04x; for the same pair `point` 3.51x to 3.52x and `hop1` 1.34x to 1.70x faster | not read: inside the noise band, no A/A check |
| Writes: the property storage is hidden by the commit sync | `insert` and `update` p50 7.9 ms to 8.9 ms across the six designs and both sizes | range only |

The filter without statistics, where we expected B to scan (sql arm, no `ANALYZE`) and to use the index afterwards (`sqla` arm, after `ANALYZE`):

| design | `filter_idx` sql, 100k | sql, 1M | VM steps, 1M | `sqla`, 100k | `sqla`, 1M |
|---|---|---|---|---|---|
| `b-eav` | 49.0 µs | 58.8 µs | 33 | 52.9 µs | 59.7 µs |
| `b-first` | 15.0 µs | 17.3 µs | 19 | 27.3 µs | 25.4 µs |
| `b-intern` | 33.3 ms | 324.3 ms | 3500016 | 35.7 µs | 36.0 µs |
| `b-json` | 33.0 ms | 331.1 ms | 3500014 | 35.0 µs | 33.2 µs |
| `b-ml` | 33.1 ms | 330.6 ms | 3500016 | 36.3 µs | 35.4 µs |
| `b-relprop` | 33.2 ms | 329.6 ms | 3500016 | 36.8 µs | 35.1 µs |

Observed: without `ANALYZE`, `b-intern`, `b-json`, `b-ml`, `b-relprop` scan (324.3 ms or more at 1M), and `b-eav`, `b-first` use the index; after `ANALYZE` every design uses it. So the expectation that B will not use the index holds for the 4 designs that join `node_label` first, and not for the two that do not. Also observed: after `ANALYZE`, the unindexed filter of `b-first` got slower (1.79x to 1.81x of its time without) and its indexed filter too (15.0 µs to 27.3 µs at 100k). We did not look at the plan to say why.

## Adjacency (`adjacency`)

Measured the same way (sql arm, median over repetitions of the p50). `b-adj` is read against `b-json` and `c2-adj` against `c2` (the same schema with covering indexes), `c-gid` against `c`.

| pre-registered expectation | measured | result |
|---|---|---|
| Adjacency table against covering indexes: reads within 10 percent | B: 0.93x to 1.01x; C2: 0.99x to 1.02x of the covering-index design, over `hop1`, `hop2`, `anyhop`, `path13`, `shortest` at both sizes | not read: inside the noise band, no A/A check |
| Adjacency table: file within 10 percent | 1.00x | met |
| Adjacency table: inserts 10 to 20 percent slower | p50 of `insert`: B 1.00x to 1.02x, C2 1.01x to 1.03x; VM steps at 100k: B 1.28x, C2 1.07x | not read: inside the noise band, no A/A check |
| Table id inside the node id (`c-gid`): `hop1` and `hop2` 20 to 40 percent faster than `c` | `hop1` 0.44x to 0.59x, `hop2` 0.73x to 0.80x of `c` | not met, noise not bounded |
| `c-gid`: the untyped hop about equal | `anyhop` 0.23x to 0.37x of `c` | not met, noise not bounded |
| `c-gid`: insert faster (no registry row) | p50 of `insert` 0.97x to 0.98x of `c`; VM steps at 100k 0.59x | not read: inside the noise band, no A/A check |

Observed: the persistent adjacency table did not change the file (1.00x), as we expected. Its read and insert ratios are inside the noise band with no A/A check, so these runs do not say whether it changes read or insert time. Its inserts do cost more VM steps at 100k (B 1.28x, C2 1.07x), a count that timing noise does not move. For `c-gid`, `hop2` is inside the expected band, `hop1` and the untyped hop are faster than we expected (0.44x to 0.59x and 0.23x to 0.37x of the time of `c`).

## Superseded facts (`superseded`)

Measured: p50, median over the repetitions, `sql` arm, B with `valid_at` and `invalid_at`; edges are superseded at random, so the number of live edges per person falls as the share rises (VM steps for `hop1` below).

| share superseded | index | `hop1` 100k | `hop1` 1M | VM steps, 1M | `hop1_all` 1M |
|---|---|---|---|---|---|
| 0 percent | full | 105.5 µs | 137.1 µs | 167 | 102.7 µs |
| 0 percent | partial | 94.5 µs | 112.2 µs | 149 | 220.0 ms |
| 50 percent | full | 90.2 µs | 108.6 µs | 123 | 106.1 µs |
| 50 percent | partial | 76.8 µs | 82.7 µs | 93 | 219.3 ms |
| 90 percent | full | 67.7 µs | 81.3 µs | 68 | 104.5 µs |
| 90 percent | partial | 53.3 µs | 53.8 µs | 23 | 217.4 ms |

| pre-registered expectation | measured | result |
|---|---|---|
| A full index: `hop1` with `invalid_at IS NULL` grows with the share, 90 percent up to 3 times 0 percent (at the same live degree) | 90 percent is 0.59x to 0.64x of 0 percent (it falls) | not met, noise not bounded |
| A partial index keeps `hop1` flat across 0, 50, and 90 percent | 90 percent is 0.48x to 0.56x of 0 percent (it also falls with the live edges) | not met, noise not bounded |
| The partial index wins by about the share | full over partial: 0 percent 1.12x to 1.22x, 50 percent 1.17x to 1.31x, 90 percent 1.27x to 1.51x | partly: it wins at every share, by less than the share |
| `hop1_all` cannot use the partial index and scans (hundreds of milliseconds at 1M) | 217.4 ms to 220.0 ms at 1M with the partial index, against 102.7 µs to 106.1 µs with the full one | met, noise not bounded |

Inferred, not tested: the fixture supersedes edges at random with the total degree fixed, so the live degree falls with the share and the comparison at the same live degree that we pre-registered is not the one this fixture makes. The partial index is also cheaper to open: the first query after open at 1M takes 680.4 ms against 2.26 s with the full index at 90 percent, and the file after the writes of the run is 453 MB against 517 MB.

## Reference engines (`references`)

Measured: p50, median over the repetitions, design `a`. `sql` is hand-written SQL on SQLite, `hdb` the same questions as Cypher through HumemDB, `ladybug` LadybugDB 0.23.1, `duckpgq` DuckDB 1.4.4 with DuckPGQ. The last three go through Python or a per-call API, so per-call overhead is part of their small figures. This kit has no A/A arm, and it ran beside other lanes, so we read only large ratios between engines.

| query | nodes | `sql` | `hdb` | `ladybug` | `duckpgq` |
|---|---|---|---|---|---|
| `point` | 100k | 7.4 µs | 8.7 µs | 74.2 µs | 539.9 µs |
| `point` | 1M | 8.1 µs | 9.4 µs | 98.0 µs | 593.7 µs |
| `hop1` | 100k | 26.3 µs | 35.6 µs | 110.7 µs | 2.7 ms |
| `hop1` | 1M | 38.4 µs | 44.9 µs | 192.3 µs | 5.3 ms |
| `hop2` | 100k | 41.1 µs | 52.5 µs | 799.6 µs | 5.6 ms |
| `hop2` | 1M | 86.8 µs | 75.0 µs | 962.9 µs | 10.7 ms |
| `anyhop` | 100k | 7.8 µs | 11.3 µs | 485.0 µs | 924.6 µs |
| `anyhop` | 1M | 15.6 µs | 14.1 µs | 1.0 ms | 1.7 ms |
| `path13` | 100k | 754.0 µs | 462.7 µs | 2.0 ms | wrong, not timed |
| `path13` | 1M | 1.0 ms | 558.0 µs | 2.1 ms | wrong, not timed |
| `shortest` | 100k | 682.7 µs | unsupported | 386.1 µs | 135.1 ms |
| `shortest` | 1M | 771.1 µs | unsupported | 426.7 µs | 1.36 s |
| `filter_idx` | 100k | 9.5 µs | 10.9 µs | 4.6 ms | 901.3 µs |
| `filter_idx` | 1M | 13.8 µs | 15.0 µs | 34.6 ms | 3.2 ms |
| `filter_noidx` | 100k | 3.6 ms | 3.7 ms | 4.5 ms | 660.9 µs |
| `filter_noidx` | 1M | 39.2 ms | 47.4 ms | 29.4 ms | 1.8 ms |

| pre-registered expectation | measured | result |
|---|---|---|
| LadybugDB faster than HumemDB on SQLite on `*1..3` and shortest | `path13` 2.10x to 2.59x of the `sql` time (slower), `shortest` 0.55x to 0.57x (faster) | `shortest` met, `path13` not met, noise not bounded |
| LadybugDB slower on point lookups and one hop, about 10 times | `point` 10.04x to 12.07x, `hop1` 4.21x to 5.01x of `sql` | `point` met; `hop1` is smaller than expected, noise not bounded |
| LadybugDB filter on an unindexed property scans | `filter_idx` is 1.02x to 1.18x of its `filter_noidx` time (no index used) | not read: inside the noise band, no A/A check |
| DuckPGQ takes hundreds of milliseconds to seconds on one hop | `hop1` 2.7 ms at 100k, 5.3 ms at 1M | not met, noise not bounded |
| DuckPGQ wins on shortest at 1M | `shortest` 198x to 1,767x the `sql` time | not met, noise not bounded |
| DuckPGQ `*1..3` gives another answer than SQL | checksums differ on `path13` at both sizes | as expected: reported wrong, not timed |

Observed: the Cypher arm costs 1.17x to 1.35x of the `sql` time on `hop1` and 0.55x to 0.61x on `path13`. Its writes (1.0 ms `insert` at 100k against 8.7 ms for `sql`) are not comparable with the `sql` arm: the recorded SQLite `synchronous` setting is 1 (NORMAL) for `hdb` and 2 (FULL) for `sql`, so they commit with a different sync. We did not test whether that explains the whole difference.

## Expectations that were not met

Rows of the tables above whose result is not met, partly met, or noted, copied by script:

| pre-registered expectation | measured | result |
|---|---|---|
| Rows (`b-eav`): reading a node 3 to 5 times JSON | `point` 1.44x to 1.53x of JSON | not met |
| Rows: file 1.5 to 2 times JSON | 1.06x of JSON | not met |
| Interned names (`b-intern`): reads within 10 percent of text | 0.95x to 1.07x of JSON over `point`, `hop1`, `hop2`, `path13`, `shortest` | not read: inside the noise band, no A/A check |
| Interned: file 5 to 15 percent smaller | 14.7 percent to 15.4 percent smaller | not met, by 0.4 points |
| Relation name as a property (`b-relprop`): one hop within 1.3 times | `hop1` 1.07x to 1.09x of JSON | not read: inside the noise band, no A/A check |
| First label on `node` (`b-first`): label count 1.5 to 3 times faster than the `node_label` join (`b-ml`) | `label_count` 0.98x to 1.04x; for the same pair `point` 3.51x to 3.52x and `hop1` 1.34x to 1.70x faster | not read: inside the noise band, no A/A check |
| Adjacency table against covering indexes: reads within 10 percent | B: 0.93x to 1.01x; C2: 0.99x to 1.02x of the covering-index design, over `hop1`, `hop2`, `anyhop`, `path13`, `shortest` at both sizes | not read: inside the noise band, no A/A check |
| Adjacency table: inserts 10 to 20 percent slower | p50 of `insert`: B 1.00x to 1.02x, C2 1.01x to 1.03x; VM steps at 100k: B 1.28x, C2 1.07x | not read: inside the noise band, no A/A check |
| Table id inside the node id (`c-gid`): `hop1` and `hop2` 20 to 40 percent faster than `c` | `hop1` 0.44x to 0.59x, `hop2` 0.73x to 0.80x of `c` | not met, noise not bounded |
| `c-gid`: the untyped hop about equal | `anyhop` 0.23x to 0.37x of `c` | not met, noise not bounded |
| `c-gid`: insert faster (no registry row) | p50 of `insert` 0.97x to 0.98x of `c`; VM steps at 100k 0.59x | not read: inside the noise band, no A/A check |
| A full index: `hop1` with `invalid_at IS NULL` grows with the share, 90 percent up to 3 times 0 percent (at the same live degree) | 90 percent is 0.59x to 0.64x of 0 percent (it falls) | not met, noise not bounded |
| A partial index keeps `hop1` flat across 0, 50, and 90 percent | 90 percent is 0.48x to 0.56x of 0 percent (it also falls with the live edges) | not met, noise not bounded |
| The partial index wins by about the share | full over partial: 0 percent 1.12x to 1.22x, 50 percent 1.17x to 1.31x, 90 percent 1.27x to 1.51x | partly: it wins at every share, by less than the share |
| LadybugDB faster than HumemDB on SQLite on `*1..3` and shortest | `path13` 2.10x to 2.59x of the `sql` time (slower), `shortest` 0.55x to 0.57x (faster) | `shortest` met, `path13` not met, noise not bounded |
| LadybugDB filter on an unindexed property scans | `filter_idx` is 1.02x to 1.18x of its `filter_noidx` time (no index used) | not read: inside the noise band, no A/A check |
| DuckPGQ takes hundreds of milliseconds to seconds on one hop | `hop1` 2.7 ms at 100k, 5.3 ms at 1M | not met, noise not bounded |
| DuckPGQ wins on shortest at 1M | `shortest` 198x to 1,767x the `sql` time | not met, noise not bounded |
| Point lookup: `a`, `c`, `c2` about 5 µs | 7.4 µs to 7.9 µs | not met, noise not bounded |
| Point: JSONB about 1.5 times faster than JSON | JSON over JSONB 1.02x to 1.04x | not read: inside the noise band, no A/A check |
| Point: growth from 100k to 1M under 1.5 times, all designs | 1.03x to 1.06x | not read: inside the noise band, no A/A check |
| `STORED` file about 10 percent larger than `VIRTUAL` | 1.03x | not met |
| One hop: `a`, `c`, `c2` ahead of B (JSON) by 1.5 to 3 times | `b-json` `hop1` over `a`, `c`, `c2` 1.46x to 2.82x (the 1M cell of `b-json` is noisy and left out) | not read: inside the noise band, no A/A check |
| One hop 20 to 80 µs | 25.8 µs to 199.0 µs across designs and sizes (noisy cells left out) | not met, noise not bounded |
| `*1..3` about equal across designs, 1 to 3 ms at 100k | at 100k 754.1 µs to 894.1 µs, spread 1.19x | equal: not read: inside the noise band, no A/A check; absolute: not met, noise not bounded |
| C: `hop1` and `hop2` within 1.3 times at every type count | `hop1` 0.79x to 0.80x, `hop2` 0.86x of the 10-type time | not read: inside the noise band, no A/A check |
| Untyped hop from an unknown label: 5,000 VM steps at 1,000 types for C, 29 for B and C2 | C 5022 st, B 19 st, C2 19 st | C met; B and C2 below 29 |

## Not measured

The study did not measure these items of the prior-art survey ([storage prior art](storage-prior-art.md)), and the generic tables decision does not depend on them: the per-query CSR build and its break-even in SQLite, a cached CSR and its rebuild after an edge write, the clustered `WITHOUT ROWID` edge table with a covering reverse index that stores the edge properties, the element id along a path (rowid against the declared key), the dangling-edge options on a node delete (foreign key cascade, trigger, none), and a CSR built inside HumemDB (DuckPGQ stands in for it). Also open: why DuckPGQ answers `*1..3` differently from SQL, the `ANALYZE` arm for the five property storages of B, and a mixed layout (typed tables for the hot labels, B for the rest).

The kit scripts (`run_ab.sh`, `pin.sh`, `kit.env`) are the record of what ran and are not edited. Their known defects (the stale-lock takeover, the reused `main` output folder, the end counters written after the report, the shared work folder in `pin.sh`, the partial A/A arm) are listed for the next kit in [#542](https://github.com/humemai/humemdb/issues/542).

## Files

Each kit folder under [`experiments/graph-scale-429/`](experiments/graph-scale-429/README.md) holds the kit files that produced it, `main/results.jsonl` (every sample), `main/analysis.txt` (the report of the time), and the environment and lane records.
