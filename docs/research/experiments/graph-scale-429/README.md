# Kits and raw results of the graph storage scale study (#429)

One folder per kit, named as the kit was queued (`<question>-<humemdb pin>-<date>`; `-r2` is the rerun with its own work folder). The note [graph scale results](../../graph-scale-results.md) reads them. The harness is `bench/graph-scale` at the pin in the name.

| folder | question |
|---|---|
| `graph-scale-33227fca65-20261208` | which design, which property storage |
| `props-f0b36a2bd9-20261208-r2` | property rows, interned names, relation name, first label |
| `adjacency-f0b36a2bd9-20261208-r2` | covering indexes against an adjacency table, table id in the node id |
| `superseded-f0b36a2bd9-20261208-r2` | superseded facts, full against partial index |
| `references-f0b36a2bd9-20261208-r2` | LadybugDB and DuckDB with DuckPGQ beside A |
| `typecount-f0b36a2bd9-20261208` | 10, 100, and 1,000 types |

Each folder holds the kit files (`run_ab.sh`, `kit.env` where the kit has one, `config.env`, `make_fixtures.sh`, `pin.sh`, `lanes_idle.py`, `build-info.txt`, `provenance.txt`, `fixtures.sha256`, `SHA256SUMS`, `night.log`) and `main/` with `results.jsonl` (every sample), `growth.jsonl`, `analysis.txt` (the report as it was written at the end of the run), `env.txt`, `lane-evidence.json`, `lanes-start.txt`, `lanes-end.txt`, and `log.txt`.

Left out: the per-run counter samples (`main/sc/`, `lane-samples.jsonl`, `lane-usage.json`), and the binary and fixtures (rebuilt from the pin and `make_fixtures.sh`). `config.env` and `build-info.txt` name the work folders of the laptop; the home directory in them is written `$HOME`, so those two files no longer match `SHA256SUMS` (every other file does).

To regenerate a table: `uv run --no-project python -I -B bench/graph-scale/report.py <kit>/main/results.jsonl --growth <kit>/main/growth.jsonl --env <kit>/main/env.txt --lanes <kit>/main/lanes-start.txt`. The report of the first kit was written by the report of its own pin (its growth rows have another format); the answer check of the other five was inactive when they were written, and the note says what the fixed check (#538) changes.
