# Cold rebuild of the DuckDB copy (humemdb#22)

Measures what decides the file layout of the analytical copy ([analytics-path](../../docs/research/analytics-path.md)): the
time to rebuild a DuckDB file from nothing, through HumemDB's own SQLite connection, up to the first analytical answer, at one
million memory rows and at TPC-H SF1, with the Rust `duckdb` crate linked `bundled`. Near one second per million rows means a
temporary file is enough and no sidecar must persist.

| file | what it is |
|---|---|
| `src/main.rs` | `duckdb-rebuild <sqlite> <fresh-duckdb> <memories\|tpch> <result.json> [threads]`: opens the SQLite file with `humemdb::Database`, reads each table a page of 50,000 rows at a time by `rowid` (`Database::query`), appends them to DuckDB, answers the first question (the memories aggregate, TPC-H Q1), then checks the row counts, checkpoints, and writes one JSON line: phases in ms with the peak resident memory (`VmHWM`) after each, file sizes, row counts |
| `src/bin/baseline.rs` | humemdb alone, without DuckDB: its size and memory are subtracted |
| `make_fixture.py` | the SQLite fixtures (not timed), schemas as in `m0/scan_speed.py` |
| `smoke.sh` | the smallest scale, as CI runs it |

The clock starts when the SQLite file is opened and stops at the answer; `checkpoint_ms` follows it. Each page is its own read
snapshot, so a rebuild under writes would need one read transaction; this harness measures an idle file. The timed study that
reads these numbers (cold page cache, repetitions, lane) is a kit under the benchmark notes; its figures go to #22.

Not a member of the workspace: the bundled DuckDB takes minutes to compile and must not slow every check. CI:
`.github/workflows/duckdb-rebuild.yml`.
