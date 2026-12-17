# Storage per data model: the decision for each

Research note, 2026-12-17, for [#430](https://github.com/humemai/humemdb/issues/430). It reports the timed confirmation of the three screenings (key-value, document, time series) against the rules written before the run (`bench/storage-models/README.md`, pre-registered in the issue), and records the decision of every row of the issue. The graph row was decided by the scale study ([graph scale results](graph-scale-results.md), #429).

## The answer

| Model | Decision | Rule | Evidence |
|---|---|---|---|
| Graph | Generic tables (design B) for names that no declared table has, with JSONB properties; declared tables stay as they are | the open-graph row of [`docs/README.md`](../README.md), [graph scale results](graph-scale-results.md) | 7 objects at 1,000 types against 4502 for typed tables behind a registry (#429) |
| Document | JSON text with an index on the extracted field. Never an unindexed filter. JSONB only when size matters. No shredded side table. | D1 to D4 held | indexed against unindexed filter: 13,634 times at 100k rows and 121,186 times at 1M; JSONB file 0.76 and 0.79; shredded file 3.03 and 3.04 times |
| Key-value | One table of key and `BLOB` value, `WITHOUT ROWID`. No typed value columns. | K1 and K2 held | file 0.85 at both sizes, `put_new` 0.72 and 0.85, `get` 0.78 and 0.88; typed columns `get` 1.13 and 1.12 |
| Table | The user's own tables. HumemDB maps to them and does not own them. | none (a design, not a measurement) | |
| Time series | A plain table with key `(series, ts)`, `WITHOUT ROWID`. Bucketed rows are not chosen. | T1 held, T2 did not | window 0.59 and 0.38, average of a series 0.21 and 0.10, append 0.55 and 0.61, file 0.47; bucketed append is 3.65 and 5.17 times slower than `WITHOUT ROWID` |
| Vector and text | `vec1` and FTS5 as built. | none | [vector path](vector-path.md), [FTS quality](fts-quality.md) |

The decision text is in the "Decided on 2026-11-30" table of [`docs/README.md`](../README.md) (the row dated 2026-12-17).

## What was run

The kit of `bench/storage-models/` on the mini, Tower queue, study `hdb430-storage-79f923d9d0-20261209`, label `main`, claim on the lane `compare2` (cores 4 and 6, solo, `no_turbo` 1, governor `powersave`), 2026-12-09 02:43 to 02:51 UTC, 432 s of wall time. Python 3.14.4 with SQLite 3.46.1 (not the SQLite inside HumemDB, 3.54.1). Sizes 100,000 and 1,000,000 rows, 5 runs per size, 2,000 statements per kind, a fresh file per candidate and run. The lane's throttle counters did not change (0 ms), the temperature gate passed (50 C), and the largest foreign CPU use was 0.021 cores. Every figure a rule reads had a spread of at most 0.5, so no rule is NOT DECIDED. The laptop claim of the same kit failed before it started and produced nothing; this mini run is the only timed result.

The kit's `model_storage.py` (`79f923d9d0...`, kept as `kit_model_storage.py` in the results) differs from the file now in `bench/storage-models/` only by ruff formatting and two key widths (`user:{i:012d}:pref` against `014d`, and `new:{i}` against `new:{i:020d}`). The figures below are from the kit's version. `kit_summarize.py` run on the two result files reproduces the verdicts of `summary.txt` line for line.

Limits, stated before the run and unchanged: Python `sqlite3`, not the SQLite inside HumemDB; one value size (100 bytes) and one document shape (12 fields, about 10 documents per queried value); the bucketed time series decodes in Python and the others in SQL; the `insert` row of the shredded table writes only the main table and no rule reads it. The lane check at start and end printed "unreadable" (the Worker reported no lane heartbeat), so the co-runner count at the start is 0 by the lane evidence file and not by a heartbeat.

## Results

Each cell is the ratio of the candidate's median p50 to the baseline's, at 100,000 rows then 1,000,000 rows. Under 1 is better than the baseline for time and size. The raw p50 and p99 with spreads are in `experiments/storage-models-430/results/summary.txt`, the per-run files in `out-100000.json` and `out-1000000.json`.

### Key-value (baseline `rowid_blob`)

| candidate | file_mib | get | put_existing | put_new | prefix_scan_100 | delete |
|---|---|---|---|---|---|---|
| `without_rowid_blob` | 0.85 / 0.85 | 0.78 / 0.88 | 0.91 / 0.98 | 0.72 / 0.85 | 1.11 / 1.12 | 0.68 / 0.75 |
| `typed_columns` | 1.03 / 1.03 | 1.13 / 1.12 | 0.99 / 1.01 | 1.10 / 1.02 | 1.00 / 1.00 | 1.00 / 1.01 |

K1 held: `WITHOUT ROWID` is smaller and faster on `get`, `put_new`, `put_existing`, and `delete`, and 1.11 to 1.12 times on a 100-key prefix scan (the limit was 1.25). K2 held: typed columns are not smaller (1.03) and read 1.12 to 1.13 times slower.

### Document (baseline `json_text_expr_index`)

| candidate | file_mib | get_by_id | filter_by_field | update_one_field | insert |
|---|---|---|---|---|---|
| `json_text` | 0.96 / 0.96 | 0.99 / 1.00 | 13633.89 / 121185.62 | 0.69 / 0.66 | 0.73 / 0.73 |
| `jsonb_expr_index` | 0.76 / 0.79 | 1.18 / 1.18 | 1.01 / 1.00 | 0.91 / 0.89 | 1.00 / 0.99 |
| `json_generated_column` | 1.00 / 1.00 | 1.01 / 1.00 | 1.00 / 1.00 | 1.01 / 1.01 | 1.00 / 1.00 |
| `shredded_side_table` | 3.03 / 3.04 | 1.01 / 1.01 | 1.11 / 1.05 | 1.77 / 1.78 | 0.73 / 0.73 |

D1 held. D2 held: an expression index and a generated column read the same (1.00 to 1.01 on every statement), so the choice between them is style; the expression index needs no schema column. D3 held: JSONB is 21 to 24 percent smaller and reads `get_by_id` 1.18 times slower. D4 held: the shredded side table is 3 times the size and 1.77 times slower on a field update. Without the index, a write is cheaper (update 0.66 to 0.69, insert 0.73) and a filter costs a scan, which is why the rule is never an unindexed filter.

### Time series (baseline `plain_rowid`)

| candidate | file_mib | append_one_point | window_1000_points | avg_whole_series |
|---|---|---|---|---|
| `without_rowid` | 0.47 / 0.47 | 0.55 / 0.61 | 0.59 / 0.38 | 0.21 / 0.10 |
| `bucketed_blob` | 0.25 / 0.26 | 2.02 / 3.15 | 0.25 / 0.29 | 0.10 / 0.03 |

T1 held. Against `WITHOUT ROWID`, the bucketed blob (1,000 points per row):

| candidate | file_mib | append_one_point | window_1000_points | avg_whole_series |
|---|---|---|---|---|
| `bucketed_blob` | 0.53 / 0.55 | 3.65 / 5.17 | 0.42 / 0.77 | 0.45 / 0.34 |

T2 did not hold: bucketed rows are 0.53 and 0.55 of the size, and the window is faster (0.42 and 0.77), but an append is 3.65 and 5.17 times slower (the limit was 1.5). By rule 5 of the pre-registration, the row is written down as it is: bucketed rows are not chosen, and a design that needs the size gain, with its append cost, is a new design decision with these figures, not a repeat with other thresholds.

## Where the decisions go

- `docs/README.md`: one row in the decision table, and one row in "The newest notes".
- The graph row keeps its row (the open graph of generic tables) and is not reopened here.
