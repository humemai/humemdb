# load-forms summary (humemdb#751)

Durability: HumemDB default (`relaxed`: WAL, synchronous=NORMAL). Time is BEGIN to COMMIT including index work; peak extra = process peak minus the memory held by the input rows.

### Q1 doc

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | rows | 1.0 ms | 38.0% | 1 | 0.4 |  |  |
| 1,000 | 0 | json | 1.9 ms | 36.7% | 2 | 0.4 | 1.91x | json slower (noise 39.7%) |
| 1,000 | 0 | rows2 | 1.0 ms | 37.4% | 1 | 0.4 |  | A/A control |
| 10,000 | 0 | rows | 21.2 ms | 55.4% | 5 | 4.3 |  |  |
| 10,000 | 0 | json | 30.3 ms | 68.6% | 20 | 4.3 | 1.43x | json same (noise 61.6%) |
| 10,000 | 0 | rows2 | 21.4 ms | 60.0% | 5 | 4.3 |  | A/A control |
| 100,000 | 0 | rows | 153.2 ms | 76.9% | 33 | 43.5 |  |  |
| 100,000 | 0 | json | 231.6 ms | 43.1% | 184 | 43.5 | 1.50x | json same (noise 76.4%) |
| 100,000 | 0 | rows2 | 155.5 ms | 46.2% | 33 | 43.5 |  | A/A control |

### Q1 fts

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | rows | 14.5 ms | 29.0% | 3 | 1.9 |  |  |
| 1,000 | 0 | json | 17.5 ms | 24.7% | 7 | 1.9 | 1.21x | json same (noise 29.0%) |
| 1,000 | 0 | rows2 | 14.5 ms | 25.1% | 3 | 1.9 |  | A/A control |
| 10,000 | 0 | rows | 202.5 ms | 37.9% | 23 | 19.2 |  |  |
| 10,000 | 0 | json | 235.5 ms | 32.6% | 62 | 19.2 | 1.15x | json same (noise 37.6%) |
| 10,000 | 0 | rows2 | 206.3 ms | 31.4% | 23 | 19.2 |  | A/A control |
| 100,000 | 0 | rows | 2.48 s | 47.6% | 36 | 184.6 |  |  |
| 100,000 | 0 | json | 2.76 s | 35.5% | 440 | 184.6 | 1.10x | json same (noise 47.6%) |
| 100,000 | 0 | rows2 | 2.52 s | 45.6% | 36 | 184.6 |  | A/A control |

### Q1 kv

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | rows | 0.8 ms | 40.3% | 0 | 0.2 |  |  |
| 1,000 | 0 | json | 3.2 ms | 19.9% | 1 | 0.2 | 3.92x | json slower (noise 41.3%) |
| 1,000 | 0 | rows2 | 0.8 ms | 23.8% | 0 | 0.2 |  | A/A control |
| 10,000 | 0 | rows | 9.0 ms | 749.0% | 2 | 1.5 |  |  |
| 10,000 | 0 | json | 33.0 ms | 267.7% | 11 | 1.5 | 3.74x | json same (noise 760.3%) |
| 10,000 | 0 | rows2 | 8.6 ms | 21.8% | 2 | 1.5 |  | A/A control |
| 100,000 | 0 | rows | 182.1 ms | 60.8% | 16 | 14.8 |  |  |
| 100,000 | 0 | json | 414.4 ms | 26.6% | 115 | 14.8 | 2.37x | json slower (noise 63.3%) |
| 100,000 | 0 | rows2 | 167.2 ms | 61.8% | 16 | 14.8 |  | A/A control |

### Q1 rel

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | rows | 0.9 ms | 36.2% | 2 | 0.8 |  |  |
| 1,000 | 0 | json | 1.3 ms | 29.5% | 2 | 0.8 | 1.43x | json slower (noise 42.9%) |
| 1,000 | 0 | rows2 | 0.9 ms | 42.8% | 2 | 0.8 |  | A/A control |
| 10,000 | 0 | rows | 7.6 ms | 28.3% | 2 | 1.1 |  |  |
| 10,000 | 0 | json | 10.1 ms | 27.0% | 2 | 1.1 | 1.36x | json slower (noise 28.7%) |
| 10,000 | 0 | rows2 | 7.3 ms | 26.1% | 2 | 1.1 |  | A/A control |
| 100,000 | 0 | rows | 91.5 ms | 33.7% | 5 | 4.6 |  |  |
| 100,000 | 0 | json | 118.4 ms | 30.6% | 12 | 4.6 | 1.30x | json same (noise 122.1%) |
| 100,000 | 0 | rows2 | 91.3 ms | 122.3% | 5 | 4.6 |  | A/A control |

### Q1 table

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | rows | 0.4 ms | 37.0% | 0 | 0.1 |  |  |
| 1,000 | 0 | json | 1.2 ms | 26.7% | 0 | 0.1 | 3.22x | json slower (noise 38.4%) |
| 1,000 | 0 | rows2 | 0.4 ms | 36.9% | 0 | 0.1 |  | A/A control |
| 10,000 | 0 | rows | 3.0 ms | 29.1% | 1 | 0.7 |  |  |
| 10,000 | 0 | json | 10.6 ms | 66.6% | 3 | 0.7 | 3.45x | json slower (noise 86.9%) |
| 10,000 | 0 | rows2 | 3.1 ms | 84.5% | 1 | 0.7 |  | A/A control |
| 100,000 | 0 | rows | 48.0 ms | 56.8% | 7 | 6.6 |  |  |
| 100,000 | 0 | json | 125.9 ms | 24.1% | 35 | 6.6 | 2.62x | json slower (noise 59.4%) |
| 100,000 | 0 | rows2 | 48.0 ms | 59.5% | 7 | 6.6 |  | A/A control |

### Q1 ts

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | rows | 0.4 ms | 98.0% | 0 | 0.0 |  |  |
| 1,000 | 0 | json | 0.9 ms | 44.1% | 0 | 0.0 | 1.94x | json same (noise 198.6%) |
| 1,000 | 0 | rows2 | 0.4 ms | 203.0% | 0 | 0.0 |  | A/A control |
| 10,000 | 0 | rows | 4.7 ms | 23.3% | 0 | 0.3 |  |  |
| 10,000 | 0 | json | 8.4 ms | 12.6% | 1 | 0.3 | 1.81x | json slower (noise 23.6%) |
| 10,000 | 0 | rows2 | 4.6 ms | 17.5% | 0 | 0.3 |  | A/A control |
| 100,000 | 0 | rows | 52.8 ms | 22.3% | 3 | 2.6 |  |  |
| 100,000 | 0 | json | 91.9 ms | 16.3% | 13 | 2.6 | 1.73x | json slower (noise 22.2%) |
| 100,000 | 0 | rows2 | 53.2 ms | 19.2% | 3 | 2.6 |  | A/A control |

### Q1 vec

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | rows | 24.5 ms | 56.3% | 9 | 7.8 |  |  |
| 1,000 | 0 | json | 280.4 ms | 19.9% | 75 | 7.8 | 11.68x | json slower (noise 66.2%) |
| 1,000 | 0 | rows-vec1json | 177.1 ms | 25.4% | 30 | 7.8 | 7.37x | rows-vec1json slower (noise 66.2%) |
| 1,000 | 0 | rows2 | 23.0 ms | 68.1% | 9 | 7.8 |  | A/A control |
| 10,000 | 0 | rows | 181.7 ms | 69.9% | 34 | 78.2 |  |  |
| 10,000 | 0 | json | 2.73 s | 42.6% | 692 | 78.2 | 14.96x | json slower (noise 71.2%) |
| 10,000 | 0 | rows-vec1json | 1.72 s | 33.8% | 241 | 78.2 | 9.46x | rows-vec1json slower (noise 71.2%) |
| 10,000 | 0 | rows2 | 182.8 ms | 71.0% | 33 | 78.2 |  | A/A control |
| 100,000 | 0 | rows | 1.69 s | 77.4% | 35 | 782.2 |  |  |
| 100,000 | 0 | json | 25.85 s | 23.6% | 712 | 782.2 | 15.43x | json slower (noise 148.3%) |
| 100,000 | 0 | rows-vec1json | 16.43 s | 24.3% | 350 | 782.2 | 9.81x | rows-vec1json slower (noise 148.3%) |
| 100,000 | 0 | rows2 | 1.66 s | 149.9% | 35 | 782.2 |  | A/A control |

### Q2 doc

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 10,000 | keep | 9.3 ms | 231.5% | 1 | 5.0 |  |  |
| 1,000 | 10,000 | drop | 23.0 ms | 255.1% | 6 | 5.0 | 2.62x | drop same (noise 1498.6%) |
| 1,000 | 10,000 | keep2 | 8.7 ms | 1509.6% | 1 | 5.0 |  | A/A control |
| 10,000 | 0 | during | 31.9 ms | 95.8% | 5 | 4.6 |  |  |
| 10,000 | 0 | after | 34.3 ms | 222.0% | 5 | 4.6 | 1.06x | after same (noise 112.3%) |
| 10,000 | 0 | during2 | 32.6 ms | 111.0% | 5 | 4.6 |  | A/A control |
| 10,000 | 100,000 | keep | 65.7 ms | 69.3% | 7 | 50.7 |  |  |
| 10,000 | 100,000 | drop | 196.6 ms | 86.5% | 37 | 50.5 | 3.38x | drop slower (noise 106.1%) |
| 10,000 | 100,000 | keep2 | 50.4 ms | 122.5% | 7 | 50.7 |  | A/A control |
| 100,000 | 0 | during | 299.1 ms | 63.4% | 34 | 46.2 |  |  |
| 100,000 | 0 | after | 287.2 ms | 33.0% | 36 | 45.9 | 0.97x | after same (noise 63.9%) |
| 100,000 | 0 | during2 | 294.6 ms | 42.8% | 34 | 46.2 |  | A/A control |

### Q2 fts

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 10,000 | keep | 185.7 ms | 97.5% | 9 | 20.9 |  |  |
| 1,000 | 10,000 | drop | 221.9 ms | 80.2% | 26 | 20.9 | 1.18x | drop same (noise 97.2%) |
| 1,000 | 10,000 | keep2 | 189.1 ms | 68.7% | 9 | 20.9 |  | A/A control |
| 10,000 | 0 | during | 753.7 ms | 21.6% | 22 | 18.8 |  |  |
| 10,000 | 0 | after | 192.3 ms | 85.0% | 24 | 19.6 | 0.25x | after faster (noise 38.0%) |
| 10,000 | 0 | during+cmd | 803.2 ms | 23.1% | 27 | 23.1 | 1.05x | during+cmd same (noise 38.0%) |
| 10,000 | 0 | during2 | 775.0 ms | 37.5% | 22 | 18.8 |  | A/A control |
| 10,000 | 100,000 | keep | 2.09 s | 37.4% | 34 | 202.3 |  |  |
| 10,000 | 100,000 | drop | 2.45 s | 34.9% | 37 | 201.7 | 1.14x | drop same (noise 36.5%) |
| 10,000 | 100,000 | keep2 | 2.20 s | 33.2% | 34 | 202.3 |  | A/A control |
| 100,000 | 0 | during | 8.47 s | 21.9% | 36 | 182.7 |  |  |
| 100,000 | 0 | after | 2.31 s | 34.7% | 37 | 184.9 | 0.27x | after faster (noise 34.3%) |
| 100,000 | 0 | during+cmd | 8.83 s | 23.6% | 36 | 187.1 | 1.04x | during+cmd same (noise 34.3%) |
| 100,000 | 0 | during2 | 8.53 s | 34.1% | 36 | 182.7 |  | A/A control |

### Q2 table

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 10,000 | keep | 8.8 ms | 473.0% | 1 | 1.3 |  |  |
| 1,000 | 10,000 | drop | 13.6 ms | 156.6% | 2 | 1.2 | 1.80x | drop same (noise 553.1%) |
| 1,000 | 10,000 | keep2 | 6.6 ms | 522.4% | 1 | 1.3 |  | A/A control |
| 10,000 | 0 | during | 14.8 ms | 115.7% | 2 | 1.2 |  |  |
| 10,000 | 0 | after | 9.1 ms | 20.1% | 2 | 1.1 | 0.62x | after same (noise 116.6%) |
| 10,000 | 0 | during2 | 14.6 ms | 15.7% | 2 | 1.2 |  | A/A control |
| 10,000 | 100,000 | keep | 55.5 ms | 264.9% | 8 | 13.1 |  |  |
| 10,000 | 100,000 | drop | 133.3 ms | 106.0% | 21 | 12.5 | 2.40x | drop same (noise 264.9%) |
| 10,000 | 100,000 | keep2 | 55.5 ms | 176.6% | 8 | 13.1 |  | A/A control |
| 100,000 | 0 | during | 241.2 ms | 35.2% | 14 | 11.8 |  |  |
| 100,000 | 0 | after | 154.4 ms | 104.5% | 16 | 11.3 | 0.63x | after same (noise 36.9%) |
| 100,000 | 0 | during2 | 247.8 ms | 35.5% | 14 | 11.8 |  | A/A control |

### Q2 vec

| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 0 | during | 62.0 ms | 88.6% | 19 | 14.4 |  |  |
| 1,000 | 0 | after | 63.6 ms | 95.5% | 22 | 15.7 | 1.02x | after same (noise 104.9%) |
| 1,000 | 0 | during+cmd | 81.4 ms | 47.3% | 23 | 15.7 | 1.31x | during+cmd same (noise 104.9%) |
| 1,000 | 0 | during2 | 62.4 ms | 104.6% | 19 | 14.4 |  | A/A control |
| 1,000 | 10,000 | keep | 96.0 ms | 126.8% | 19 | 156.5 |  |  |
| 1,000 | 10,000 | drop | 572.2 ms | 56.8% | 39 | 172.1 | 5.85x | drop slower (noise 127.2%) |
| 1,000 | 10,000 | keep2 | 99.2 ms | 108.1% | 19 | 156.5 |  | A/A control |
| 10,000 | 0 | during | 2.31 s | 76.7% | 39 | 143.5 |  |  |
| 10,000 | 0 | after | 656.5 ms | 98.8% | 38 | 156.5 | 0.29x | after same (noise 77.4%) |
| 10,000 | 0 | during+cmd | 2.67 s | 86.2% | 42 | 156.5 | 1.17x | during+cmd same (noise 77.4%) |
| 10,000 | 0 | during2 | 2.27 s | 51.1% | 39 | 143.5 |  | A/A control |
| 10,000 | 100,000 | keep | 3.43 s | 94.5% | 40 | 1564.5 |  |  |
| 10,000 | 100,000 | drop | 7.10 s | 47.3% | 41 | 1720.9 | 2.18x | drop slower (noise 99.5%) |
| 10,000 | 100,000 | keep2 | 3.10 s | 50.2% | 40 | 1564.5 |  | A/A control |

## Decision by the rules

- Q1 doc: json_each vs rows at 1,000 / 10,000 / 100,000 = slower / same / same; recommended form: **rows**
- Q1 fts: json_each vs rows at 1,000 / 10,000 / 100,000 = same / same / same; recommended form: **rows**
- Q1 kv: json_each vs rows at 1,000 / 10,000 / 100,000 = slower / same / slower; recommended form: **rows**
- Q1 rel: json_each vs rows at 1,000 / 10,000 / 100,000 = slower / slower / same; recommended form: **rows**
- Q1 table: json_each vs rows at 1,000 / 10,000 / 100,000 = slower / slower / slower; recommended form: **rows**
- Q1 ts: json_each vs rows at 1,000 / 10,000 / 100,000 = same / slower / slower; recommended form: **rows**
- Q1 vec: json_each vs rows at 1,000 / 10,000 / 100,000 = slower / slower / slower; recommended form: **rows**
  - vectors as JSON text per row (`vec1_from_json`) vs blob rows: slower / slower / slower
- Q2 doc, empty table, after vs during, by load size 10,000: same, 100,000: same
- Q2 doc, existing table of 10x rows, drop and rebuild vs keep, by load size 1,000: same, 10,000: slower
- Q2 fts, empty table, after vs during, by load size 10,000: faster, 100,000: faster
- Q2 fts, empty table, during+cmd vs during, by load size 10,000: same, 100,000: same
- Q2 fts, existing table of 10x rows, drop and rebuild vs keep, by load size 1,000: same, 10,000: same
- Q2 table, empty table, after vs during, by load size 10,000: same, 100,000: same
- Q2 table, existing table of 10x rows, drop and rebuild vs keep, by load size 1,000: same, 10,000: same
- Q2 vec, empty table, after vs during, by load size 1,000: same, 10,000: same
- Q2 vec, empty table, during+cmd vs during, by load size 1,000: same, 10,000: same
- Q2 vec, existing table of 10x rows, drop and rebuild vs keep, by load size 1,000: slower, 10,000: slower
