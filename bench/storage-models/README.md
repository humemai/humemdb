# Storage candidates for key-value, document, and time-series data (humemdb#430)

The timed confirmation of the first screening in #430: the same candidates, at 100,000 and 1,000,000 rows, on a Tower compare lane. The graph row is not here (it is #429).

| file | what it is |
|---|---|
| `model_storage.py` | builds a fresh SQLite file per candidate and run (WAL, `synchronous=NORMAL`, one transaction per write statement) and times each statement kind, wall clock, p50 and p99 in microseconds. `MODELS=kv,doc,ts` picks the models. The script of the screening in #430, plus `MODELS`, the Python version in the report, the removal of each file after its measurement, and three fixes found in review before any timed run: the key-value prefix scan covers 100 keys (the screening's covered 10), the bucketed append opens a new bucket when the last one holds 1,000 points, and the bucketed average is one number per series |
| `summarize.py` | reads the two result files (one per size), prints the tables, and applies the rules below |

By hand: `uv run --no-project python -I bench/storage-models/model_storage.py out-100000.json WORKDIR 100000 5 2000`, the same with `1000000`, then `uv run --no-project python -I bench/storage-models/summarize.py out-100000.json out-1000000.json`. The study runs from a kit (`run_ab.sh` with `config.env` and `SHA256SUMS`) in its own work folder with a lock, so that two kits never share a database file.

## Pre-registration (written before any timed run)

**Question.** For each model, does the candidate the screening favoured beat the plain one by the margins below at both sizes, on a timed lane? The screening ran on Python `sqlite3` 3.46.1 on cores 0 to 3 of the laptop with other work running, so it gives ratios and signs only. The rules were written after it, from it, and before the timed run.

**Candidates and baselines.** The baseline is the plain candidate of each model.

| Model | Baseline | Others |
|---|---|---|
| key-value (24 byte keys, 100 byte values) | `rowid_blob`: `k TEXT PRIMARY KEY, v BLOB` | `without_rowid_blob`, `typed_columns` |
| document (12 fields, about 10 documents per queried value) | `json_text_expr_index`: JSON text with an expression index on the queried field | `json_text` (no index), `jsonb_expr_index`, `json_generated_column`, `shredded_side_table` |
| time series (100 series, points interleaved) | `plain_rowid`: a rowid table with an index on `(series, ts)` | `without_rowid` (key `(series, ts)`), `bucketed_blob` (1,000 points per row) |

**Design.** Sizes 100,000 and 1,000,000 rows; 5 runs, each a fresh file per candidate; 2,000 statements for the get, put, and append kinds (a quarter of that for the filter, window, and prefix-scan kinds, half for delete and insert, 50 for the series average, 5 for the unindexed filter); the runs use the seeds 1000 to 1004. A figure is the median over the 5 runs of the run's p50 (and p99). A ratio is the candidate's figure over the baseline's.

**Rules.**

1. A result needs both sizes, 5 runs, and 2,000 statements per kind, on a compare lane (the kit refuses other cores), with the work on disk. A smoke run (100,000 rows, 1 run, 200 statements) is never a result.
2. A rule reads figures with a spread (max minus min of the run p50s, over their median) of at most 0.5, for the candidate and the baseline. If one is above, that rule is NOT DECIDED and the run is repeated, never averaged with another.
3. The lane's thermal throttle time (the counters of its cores, read at the start and the end) must not exceed 1 percent of the run's wall time. Otherwise the run is invalid and repeated.
4. A rule holds when every line of it holds at both sizes:
   - K1, key-value `WITHOUT ROWID` is the choice: `without_rowid_blob` file size and `put_new` below 0.9; `get` at most 1.1; `put_existing`, `prefix_scan_100`, and `delete` at most 1.25.
   - K2, typed value columns do not pay: `typed_columns` `get` and file size are both at least 0.9.
   - D1, never an unindexed filter: `json_text` `filter_by_field` is at least 100 times the indexed one.
   - D2, an expression index and a generated column read the same: `json_generated_column` is within 0.9 and 1.1 on `get_by_id`, `filter_by_field`, `update_one_field`, and `insert`.
   - D3, JSONB is the size option: `jsonb_expr_index` file size below 0.9 and no statement above 1.25.
   - D4, a shredded side table is rejected: at each size, its file size above 1.5 or its `update_one_field` above 1.25.
   - T1, time series `WITHOUT ROWID` with key `(series, ts)` is the choice: window of 1,000 points and average of a series below 0.9; `append_one_point` at most 1.1; file size below 1.
   - T2, bucketed rows only if size dominates, against `without_rowid`: file size below 0.7, `append_one_point` at most 1.5, window at most 1.
5. A rule that holds becomes the decision of its row in `docs/README.md`, with the figures and the raw files in a note in `docs/research/`. A rule that does not hold is written down as it is, and the row waits for a design decision with the measurements, not for a repeat with other thresholds.

**Limits, stated before the run.** Python `sqlite3` with the SQLite of the uv-managed Python the kit pins, not the SQLite inside HumemDB (the report records both versions). One value size (100 bytes) and one document shape. The bucketed time series decodes in Python and the others in SQL. The shredded side table's `insert` row writes only the main table and is not read by any rule.

**Host.** The Tower queue, on a laptop compare lane (2 E cores, turbo off), beside whatever the other lanes run. Noise is measured, not excluded: the co-runners at the start and the end and the throttle counters go into the run files, and rules 2 and 3 are the validity checks.
