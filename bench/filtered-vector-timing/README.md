# Timing of the two plans of a filtered vector search (humemdb#160)

The last open part of #160: the time of the two plans of `SEARCH ... WHERE` on the flat `vec1` index, and whether `Options::search_scan_up_to` (1,000 rows when the study was written) sits where they cross. The recall half is a job already (`filtered-vector-recall.yml`, #419).

| file | what it is |
|---|---|
| `crates/humemdb/tests/filtered_vector_timing.rs` | builds one database file of generated 768-dimension vectors with a random filter column, then times the Cypher statement `SEARCH m IN (VECTOR INDEX ... WHERE m.bucket < $b LIMIT 10)` with each plan forced through `search_scan_up_to` (`i64::MAX` is the scan of the selected rows, `0` is the index) |
| `summarize.py` | reads its JSON, prints the table, and applies the rules below; for one or more files it also prints which plan is faster at each share (Amendment 2) |
| `results/` | the run files of the two timed runs, and `decided.md`, the table that `summarize.py --decided` writes from them |
| `make-kit.sh`, `kit/` | the folder the Tower queue runs: `bash ./run_ab.sh LABEL` with `build`, `smoke`, `crossover` (the timed run), and `summary` |

Run by hand, as the study does: `HUMEMDB_FVT_ROWS=99000 HUMEMDB_FVT_QUERIES=200 HUMEMDB_FVT_TIMED=1 HUMEMDB_FVT_DIR=<disk dir> HUMEMDB_FVT_OUT=out.json cargo test --release --locked -p humemdb --test filtered_vector_timing -- --ignored --nocapture`, then `uv run python -I -B bench/filtered-vector-timing/summarize.py out.json`. CI (`filtered-vector-timing.yml`) runs the smallest scale (2,000 rows, 10 queries) and reads no time.

## Pre-registration (written before any timed run)

**Question.** At which number of selected rows does ranking the index and keeping the first rows that pass become faster than ranking the selected rows, for a statement of the form above on 99,000 vectors of 768 dimensions on the flat index? Does the default of 1,000 sit within a factor of 2 of it?

**Design.** 99,000 generated vectors (the generator of the recall test, the same seed), 200 held-out queries, `LIMIT 10`, the filter `m.bucket < b` on an indexed column that is independent of the vector, at 0.1, 0.5, 1, 2, 5, 10, and 50 percent of the rows (99 to 49,500 rows). The file is built once and reopened for each round, the rounds run in the order scan, index, index, scan. A round warms the page cache with one untimed pass, then times each query at each share once, one call at a time, alone in the process. The cell is the median of the 200 query times, and a plan's figure is the mean of its two rounds.

**Rules.**

1. A result needs 99,000 rows, `HUMEMDB_FVT_TIMED=1`, and a file on disk (not a temporary file system). A smoke run is never a result.
2. Before the timed rounds, both plans must return the same ids in the same order for every query and share, and 10 rows whenever 10 rows pass. The test fails otherwise, and no time is read.
3. The two rounds of one plan must agree within 10 percent at 1 percent of rows passing. Otherwise the run is invalid (the host drifted) and is repeated, not averaged.
4. The crossover is the number of passing rows where the scan time first exceeds the index time, interpolated in the logarithm between the two shares around it. The threshold stands when the crossover is between 500 and 2,000 rows. If it is outside, `search_scan_up_to` is set to the crossover rounded to a round number, in one pull request with the run attached.
5. If the scan is faster at every share up to 49,500 rows, or slower at every share, the shares are widened and the run repeated once, and the threshold follows the crossover found.
6. The index plan on the flat index is exact, so no recall is read. A change of the index to IVF is a different study and not decided here.

**Host.** Any host that runs the job with its own cpu and memory limit (the queue claim names them). The claim lists the cpus, all of one core type (all efficiency or all performance cores), so that a plan's rounds never run on faster cores than the other plan's: on a host with two core types an unrestricted job could run both scan rounds on slow cores and both index rounds on fast ones, and each plan would still pass the drift check. The cpus the run used are written into the run files. The first draft named a laptop lane; lanes no longer exist (#971), and the study does not depend on a named host. Noise is measured, not excluded: the co-runners at the start and the end of the run, and the throttle counters of the cores the job ran on, are written into the run files, and the drift rule (rule 3) is the validity check. A cause outside the job (another process, throttling) voids a run; the job's own load does not. Two runs on two days are not needed. The queue parameters go with the issue.

## Amendment 1 (2026-12-23, written before any timed run)

The first kit pinned `f0b36a2b`, whose vector storage no longer exists, and never finished: a scan cost about 0.66 ms per selected row (#525, fixed since). The study is pinned to the commit in the kit's `COMMIT` file instead. Rows, queries, `LIMIT`, rounds, the drift rule, and the 1,000-row threshold under test are unchanged. An untimed run at the full size with 2 queries on a shared laptop puts the 200-query run at about 2 hours there, so nothing is cut.

1. **Shares.** A share of 100 percent (99,000 rows) is added to the seven. The untimed run already showed the scan ahead at every share, which is the case of rule 5, so the widened share is part of the one run and there is no second run. If the scan is still faster at every share, there is no crossover and `search_scan_up_to` is set so that the flat index is always scanned.
2. **Host.** The claim names a core type (performance) and a number of cpus, not a list of cpus, which the queue no longer accepts. The kit writes the allowed cpus, the load, and the busiest processes at the start and end of the run.
3. **Heat.** "Throttling voids a run" is read as for the other timing studies here: an attempt counts when the host's throttled time is at most 1 percent of its wall time, at most three attempts.
4. **Scored calls.** The run file holds the number of timed calls that returned rows, and the kit fails unless all of them did.

**What the run measures.** The library code is that of `599bd30c` on `main`, where the filter `m.bucket < b` inside `SEARCH ... WHERE` uses the index on `bucket` (#882, fixed by #899): the scan plan reads only the rows that pass, so its time grows with their number. The kit is `humemdb-filtered-timing-599bd30c-20261223`, and its `COMMIT` file names the commit of this study's pull request (#883), which adds to `599bd30c` the harness and nothing in the library. A first kit of this amendment, `humemdb-filtered-timing-20261223`, was made before the fix, was never queued, and is removed: its scan plan read the whole table, so it would have timed a cost that does not depend on the number of rows that pass. The rules above and the items of this amendment are unchanged.

## Amendment 2 (2026-12-24, written after seeing both timed runs)

This amendment was not registered in advance. I wrote it after reading the results of the two timed runs on the host EX63 (`results/ex63-20261223.json` and `results/ex63-20261224.json`).

Both runs are invalid by rule 3: at 1 percent of rows passing, the two scan rounds differ by more than 10 percent. That verdict stands. Neither run gives a time figure, a ratio, or an interpolated crossover.

1. **Which plan is faster at a share** is a weaker question than how long each takes. It counts as decided when the slowest round of one plan is below the fastest round of the other plan in every run.
2. **Result.** The scan is the faster plan in this sense at every share, up to all 99,000 rows, in both runs ([`results/decided.md`](results/decided.md)). There is therefore no crossover up to 99,000 rows, and item 1 of Amendment 1 applies.
3. **Scope.** This is about the flat index only, with an index on the filter's column. It says nothing about an IVF index. `results/` holds the run files only; the kit's host, load, and heat records are not committed.
4. **Decision.** The default of `search_scan_up_to` is 100,000. This differs from item 1 of Amendment 1, which says the flat index is then always scanned: more than 99,000 selected rows were not measured, so the index plan stays above the limit, and an IVF index that someone trained by hand must stay reachable.

The table is written by `uv run --no-project python -I -B bench/filtered-vector-timing/summarize.py --decided bench/filtered-vector-timing/results/ex63-20261223.json bench/filtered-vector-timing/results/ex63-20261224.json > bench/filtered-vector-timing/results/decided.md`.
