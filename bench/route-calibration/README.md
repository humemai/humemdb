# Calibration of the automatic engine choice (humemdb#616)

`Database::query` (cargo feature `analytics`) picks SQLite or the DuckDB copy per read by the W2 break-even rule
([`crates/humemdb/src/worth.rs`](../../crates/humemdb/src/worth.rs)). The constants of that file come from this study; until its timed run
is committed they are the numbers of the 2026-12-01 laptop run of #22 (TPC-H SF1, DuckDB on 2 threads), reduced by hand: provisional,
not results of this study, and a smoke run is not a validation of the break-even model.

The rule compares, per read: the DuckDB path (catch-up for the changes pending since the copy's watermark, plus DuckDB's fixed cost,
plus rows times its per-row cost) against the SQLite path (its small fixed cost plus the rows its plan touches times its per-row cost).
Catch-up is charged wholly to the read that triggers it, although later reads then find the copy fresh (conservative on purpose). The
router itself costs time on every read, including the ones that stay on SQLite, so the study measures that too. A copy that is missing
or due for a rebuild is never waited for.

| file | what it is |
|---|---|
| `src/main.rs` | `route-calibration <fixture.db> <tpch\|memories> <label> <out.jsonl> <reps> <pending,...> <duckdb-threads>`: measures each term alone, then every statement at each number of pending changes on SQLite, on the copy (catch-up included) and through `query_routed`; one JSON object per line |
| `summarize.py` | the tables: the constant of each term, how often the rule picks the faster engine, and time lost against the oracle for the rule, always-SQLite and always-DuckDB, per class, scale, pending level and thread count |
| `run.sh <work> <results> [reps]` | the timed study: TPC-H SF0.1, SF1, SF10, one million memories, DuckDB on 1, 2 and 4 threads (DuckDB's own `SET threads`; the value read back is in every line, no core pinning), 0, 100 and 10000 changes pending. Timed: run it on a quiet host through the Tower, not on the laptop |
| `src/bin/catchup_large.rs`, `kit/`, `make-catchup-kit.sh`, `summarize_catchup.py` | the large catch-up study (humemdb#688): only the catch-up of the copy at 100 to 1,000,000 pending inserts and updates, in 1M and 10M rows, next to the full rebuild, with the writer's waits, the cost of the log to a writer (plain against logged inserts) and the router's overhead on a lookup; a kit folder for the Tower (`make-catchup-kit.sh <commit> <dest>`, then `run_ab.sh` with `OUT=build`, `smoke`, `catchup-<1m\|10m>-<insert\|update>`). It writes numbers and changes no constant of `worth.rs` |
| `smoke.sh <work>` | untimed, the smallest scale, one repetition; fails when there are no scored cells |

Terms reported, each with its own constant (`kind: "const"`): `sqlite_fixed`, `sqlite_per_row` (a full-table aggregate, so every row
counts), `sqlite_per_covered_row`, `duckdb_fixed`, `duckdb_per_row` and
`router_overhead_warm` and `router_overhead_cold` (what `query_routed` adds to a lookup that stays on SQLite). Reported beside them,
but fixed costs of turning `analytics` on and not terms of the rule: `write_without_triggers`, `write_with_triggers`, `copy_disk_share`,
`peak_rss`.

The catch-up terms are not `const` lines. The binary writes `kind: "catchup"` points (`changes`, `ns`), and `summarize.py` fits the line
and prints `catchup_fixed` (intercept) and `catchup_per_change` (slope); a JSONL consumer fits them the same way. Every cell takes the
smallest of `reps` samples on each arm (SQLite, the copy with catch-up, `query_routed`), each from a fresh copy with exactly the cell's
number of changes pending.

Fixtures come from `bench/duckdb-rebuild/make_fixture.py` (the SQLite schemas and indexes of the #22 study). The study writes a
`route_scratch` table into a copy of the fixture. The binary changes the file it is given: run it on a disposable copy (`run.sh` and
`smoke.sh` copy first), never on the only fixture.

Not a member of the workspace (the bundled DuckDB takes minutes to compile).
