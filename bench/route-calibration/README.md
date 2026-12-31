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

## The study of the cost constants

No change waits for the copy in it: the price of a catch-up is fitted by the catch-up study below (#688). Each cell is one read on a fixture of 10,000, 100,000, 1,000,000, or 10,000,000 memories (with 1,000 agents, a quarter as many notes, and half as many metric points), DuckDB on 1, 2, or 4 threads, on two bench hosts. A cell's time on each engine is the median of 3 processes, each the median of the timed calls after a warming call. The reads of the classes lookup, range, group, set operation, join, and window are fitted on; the 14 reads of the `held` set are never fitted on.

Questions: how often does the rule pick the faster engine, per kind of read; how much time does it lose against the faster engine (regret), beside always SQLite and always DuckDB; do other constants do better on reads they did not see; how much does the rule lose on small reads; and what does the choice cost on a large read.

### Reading rule (written before any result of this study)

* A cell where the three answers (SQLite, the copy, `query_routed`) differ fails its run, and no constant changes until it is understood.
* A pick is right when the picked engine is the faster one or within 5% or 0.1 ms of it. A read that the copy refuses counts as SQLite's time for both engines.
* Constants: for each host and thread count, non-negative least squares on the relative error over the fitted reads, from the features of the rule's own estimate (rows not covered by an index, covered rows, rows DuckDB scans). The candidate for `worth.rs` is the geometric mean of the hosts' fits at 4 threads (the copy's default), rounded to 2 significant digits.
* The candidate and today's constants are compared by replaying the first read of a statement (with the share that SQLite gets first for a read that may end early). The candidate is adopted only if, at 4 threads, both on the fitted and on the held-out reads, it picks right in at least as many cells and loses no more time in total. A class that gets worse by more than a tenth of its regret is named in the report, whatever the total.
* The repeated statement (`measured`) is what a user sees with today's constants and the router's memory. After a change of constants it is measured again before anything is claimed for it.
* 1 and 2 threads are reported and do not decide.
* Small reads: at 10,000 rows, every read that the rule runs more than 0.1 ms above the faster engine is listed. The mark is that none is above by more than 1 ms. If the fit does not reach it, a fix is a separate change with its own measurement.
* The choice on a large read: the mark of 2026-12-18 (under 1% of the read's time), read as in the `route-cost` kit.
* A cell of a run marked throttled is left out and its claim runs again.

| file | what it is |
|---|---|
| `src/main.rs` | `route-calibration make <db> <rows>` writes the fixture and its copy; `run <db> <rows> <point\|agg\|joinwin\|held\|all> <threads> <rep> <out.jsonl>` measures the reads of a group |
| `summarize.py` | `<host>=<folder>...`: the fitted constants, the rule against the faster engine (measured, replayed with today's constants, replayed with the candidate), small reads, and the verdict |
| `cells/`, `make-cells-kit.sh` | the kit folder for the Tower: `make-cells-kit.sh <commit> <dest>`, then `run_ab.sh` with `OUT=build`, `smoke`, `data-<size>`, `cells-<size>-t<threads>-<group>`, `choice` |
| `src/bin/catchup_large.rs`, `kit/`, `make-catchup-kit.sh`, `summarize_catchup.py` | the large catch-up study (humemdb#688): only the catch-up of the copy at 100 to 1,000,000 pending inserts and updates, in 1M and 10M rows, next to the full rebuild, with the writer's waits, the cost of the log to a writer (plain against logged inserts) and the router's overhead on a lookup; a kit folder for the Tower (`make-catchup-kit.sh <commit> <dest>`, then `run_ab.sh` with `OUT=build`, `smoke`, `catchup-<1m\|10m>-<insert\|update>`). It writes numbers and changes no constant of `worth.rs` |

Not a member of the workspace (the bundled DuckDB takes minutes to compile).
