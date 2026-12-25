# The agent-memory scenario for the DuckDB path (humemdb#651)

HumemDB stores everything in SQLite and can keep a DuckDB copy for heavy reads (cargo feature `analytics`, which the Python package has from 0.6). This study replays one realistic agent-memory trace against every policy, to answer, per data model, whether the DuckDB path pays, and whether the router reaches it today. Written before any run: the questions, the reading rule and the "not worth it" conditions below do not change after a result is read; an amendment is dated and posted on #651 first.

The correctness gate is separate and comes first: `crates/humemdb/tests/differential.rs` and the shadow mode (`HUMEMDB_SHADOW=1`) run every statement that goes to DuckDB on SQLite too and compare the answers. This kit also compares every heavy read of the `duckdb` and `router` arms with the `sqlite` arm (a checksum per read), and a wrong answer voids the model.

## Questions

| # | question | answered by |
|---|---|---|
| Q1 | For each data model, how much faster is its heavy read on the DuckDB copy than on SQLite, with the catch-up for the changes pending paid by the read, at 1M and at 10M rows? | `duckdb` arm against `sqlite` arm, per model |
| Q2 | How much of that gain does the router take today, and where is the gap (a read that cannot reach the copy, or a wrong pick)? | `router` arm against `sqlite` and the oracle |
| Q3 | Does the router make lookups worse than always-SQLite? | lookup p99, `router` against `sqlite` |
| Q4 | What does keeping the copy cost: writes with the change log on, disk, memory? | write times, file sizes, peak RSS |
| Q5 | Do the settings chosen on the first trace hold on the held-out one? | `tune` against `held` |
| Q6 | For time series: does "write in SQLite, read in DuckDB" pay, and does the layout of MMDBBench's HumemDB class (`WITHOUT ROWID`) allow it? | the `series` trace, read alone |

## The trace

Seeded and built on the fly (`src/main.rs`), never stored: the same seed gives the same operations in every arm, and every arm prints a digest of the operations it replayed. The database grows from empty to 1M and to 10M rows over five models, with the shares fixed (the model that is furthest behind its share writes next).

| model | table | share of rows | what the agent does with it |
|---|---|---|---|
| table | `facts` (35%), `topics` (1 per 200 rows, at most 5,000) | facts logged with agent, topic, kind, importance, hits | recall of recent context by agent, a fact by id; heavy: `table_agg`, `table_join`, `table_intsum` (counts, averages, a join with `topics`, an integer `sum`) |
| time series | `readings` (rowid table) and `readings_wr` (`WITHOUT ROWID`, the layout of #430), 25% (the second table repeats the points and is not counted) | one reading per row, 1,000 series, one point per series every 20 s | a short range of one series; heavy: `ts_hourly` (averages per hour over the last 40% of time, all series), `ts_series` (average per series), each on both tables |
| document | `docs` with an expression index on `$.kind`, 15% | JSON documents with kind, amount, tags, text | a document by id; heavy: `doc_total` (totals over a JSON field of every document, by kind), `doc_avg` |
| key-value | `kv` (`WITHOUT ROWID`), 5% | 100-byte values | lookups only; none expected to reach DuckDB, reported to show it |
| graph | `person` and `knows` (declared with `CREATE NODE TABLE` and `CREATE REL TABLE`), 20% (a person and its 7 relationships) | people who know people | a person's `knows` list; heavy: `graph_triangles` (a pattern over the whole graph), `graph_paths` (`*1..5` from one person) as Cypher on SQLite and as hand-written SQL on DuckDB |

Writes: one transaction per tick of 1 to 8 rows (steady), and a burst (one transaction of `burst_rows` rows) every `burst_every` ticks. Lookups: one every 20 ticks. Heavy reads: every model's heavy reads at each of the `checkpoints` points of the growth (every 1/40 of the rows for `tune`, 1/80 for `held`).

| trace | seed | checkpoints | burst | purpose |
|---|---|---|---|---|
| `tune` | 2026121801 | 40 | 400 rows every 400 ticks | settings are chosen on this one |
| `held` | 2026121802 | 80 (more analytics) | 4,000 rows every 1,000 ticks (bigger, rarer) | only checked, never tuned on |
| `series` | 2026121803 | 40 | 400 points every 400 ticks | time series alone (below) |

The mix of each trace is the three numbers in `trace()`; a change of them is a new trace, with a new name.

### The `series` trace (time series alone)

Append-only points: a series id, a timestamp and three values, in the layout of MMDBBench's HumemDB and SQLite time series classes (mmdbbench `docs/decisions.md`, 2026-12-18): keyed `(series, ts)`, `WITHOUT ROWID`, with an index on `ts` (`points`). The copy does not hold `WITHOUT ROWID` tables (`tables()` in `analytics.rs`), so the same points are written to a rowid table with the same two indexes (`points_rowid`). The reads of the issue, each on both tables (`_wr` is the `WITHOUT ROWID` table):

| read | SQL (SQLite) | kind |
|---|---|---|
| `series_latest` | latest point of a series (`ORDER BY ts DESC LIMIT 1`) | lookup, p50 and p99 |
| `series_recent` | one series, the last 1,000 s | lookup, p50 and p99 |
| `series_bucket_one` | hourly `avg` and `max` of one series over its whole history | heavy, each checkpoint |
| `series_bucket_many` | the same over every series, for the last 40% of time | heavy, each checkpoint |

Reported per read: time per arm, the sync cost (the catch-up paid before the read, measured alone and included in the `duckdb` arm's time), write cost with the change log on, disk with and without the copy.

## Arms

| arm | what runs |
|---|---|
| `sqlite` | every read on SQLite, by a program built without the feature `analytics`: no DuckDB, no copy, no triggers, no engine choice |
| `duckdb` | every read on the copy as hand-written DuckDB SQL (`Database::analytical_internal`), catch-up before each read charged to it; `SET threads` as the claim says. A read on a table the copy cannot hold (`WITHOUT ROWID`) runs on SQLite and is marked `avail: false` |
| `router` | every read on the engine HumemDB picks: `Database::query_routed`, and `Database::cypher` for a Cypher read, which picks by itself and does not say which engine answered (`engine: auto`) |
| oracle | not run: for each read, the faster of the `sqlite` and `duckdb` arm at the same place of the same trace, taken by `summarize.py` after the run |

The copy of the two copy arms is created empty, before the first write (setup costs nothing, every write is logged). The router's settings (break-even margin, when the copy is built, pending limit, idle catch-up, copy dropping) are the constants of `worth.rs` and the code as they are: this kit measures, it does not tune. The one setting the claims vary is DuckDB's thread count (`SET threads`, the value read back is in the first line of every result file).

The oracle is optimistic: its DuckDB side comes from a run that catches up before every read, which is not the catch-up pattern of a mixed policy.

Amended 2026-12-19: the `sqlite` arm used to run on the build with DuckDB. Since #704 `Database::cypher` picks the engine itself there, so in the runs of kit 42716c18 some graph reads of the `sqlite` arm ran on DuckDB and that arm kept a copy. Its graph times, whole-run times and peak memory on `tune` and `held` are void; `series` has no graph read and no copy, and stands. The arm now runs on the build without DuckDB, each build refuses the other's arms, and `summarize.py` reports a `sqlite` arm with a copy as incomplete.

## Reading rule per model

Fixed here, before any run; `summarize.py` is this rule and nothing else. Heavy-read time of a model is the sum over its reads and checkpoints, per trace and size, `duckdb` arm (catch-up included) over `sqlite` arm.

| model | the DuckDB path pays when |
|---|---|
| table, document, graph | the ratio is at most 0.5 at 10M on both `tune` and `held`, at most 1.0 at 1M on both, and no heavy read of the model gave a different answer from SQLite's in any run |
| time series (rowid table) | the same, for `ts_hourly` and `ts_series` |
| time series (`WITHOUT ROWID`, the layout of #430) | the same, for the `_wr` reads; the `duckdb` arm cannot hold them, so this row reads as "no" until the layout reaches the copy, and the first table shows what that costs |
| time series (the `series` trace) | `series_bucket_many` on the rowid table, sync included, over `series_bucket_many_wr` on SQLite: at most 0.5 at 10M, at most 1.0 at 1M |
| key-value | not expected; only lookups, never a verdict |

Router rules, read separately from "pays": the router reaches the model when its heavy-read time is within 10% of the oracle's gain of the model (`router gap` at most 0.10) on `tune` and `held` at 1M and 10M; lookups pass when the router's worst class p99 is at most 1.1 times the `sqlite` arm's.

Amended 2026-12-23, before any new timed run: `bench/route-scenario` can now run at 1k, 10k, and 100k rows (#874), so the reading rule says what each size decides, and `summarize.py` follows it. Only 1M and 10M decide a verdict about speed (pays, reaches DuckDB today, and the router's lookups); the other sizes are information. A wrong answer at any size makes the verdict "no", also while a run is still missing. A verdict needs `tune` and `held` at both 1M and 10M: before, `summarize.py` took the 10M bar for the largest size it was given, so it judged a set of 1M runs by the 10M bar. The router rule read "on every trace and size" and now reads 1M and 10M. When the arms of a trace and size did not replay the same trace, their answers are not compared, and at 1M or 10M the verdict is not decided. Below 20,000 rows there is no `ts_hourly` read.

### Writes by the state of the copy, and the `series400` trace (humemdb#783)

Every steady write (and every burst, flagged) is counted under the state of the copy when it began: `none` (the `sqlite` arm, which has no copy), `present` (triggers and log on), `given_up` (the capture was there and #786 dropped it). The state is read from SQLite's schema before the timer starts; `k: copy_state` lines mark each change, `k: write_state` holds n, p50, p99 per state and burst flag, and `done` carries `copy_builds_started`. `summarize.py` prints them as "Writes by the state of the copy". The copy of the copy arms is made before the first write, so `none` appears only in the `sqlite` arm.

The router gives the copy up at its fourth background start with no read answered by it. The `series` trace starts it 3 times by 1M rows, so its copy stays; `held` uses it. `series400` is `series` with 400 checkpoints (seed 2026121804): the same appended points, ten times the reads, all kept on SQLite, so the starts come fast enough for the give-up. It is a trace of its own, read for writes only (no verdict). The smoke claim `smoke-states` fails unless `none` and `present` each hold steady writes. It reports whether the copy was given up and does not fail without it: on a host where a read uses the copy in time, the copy stays. That the give-up happens is checked by the tests of the crate (`tests/routing.rs`), not here.

### Small reads and writes while the copy is busy (humemdb#748)

Every lookup and every steady write is also counted under the state of the copy when it began. `running` means that a build or a catch-up of the copy runs in the background (`Database::copy_is_building`, which also covers the drop of a change log that nothing reads); it replaces the state of the copy for that operation. The other states are `none`, `present`, and `given_up` as above, so `present` now means that the copy is there and nothing runs. `k: read_state` lines hold n, p50, p99, and the slowest by state and class (`all` is every lookup), `k: write_state` the same for writes. `summarize.py --small-ops <file or folder>` prints them, pooling the runs below a folder (count summed, p50 and p99 as the median of the runs, the slowest of any run), and exits 1 when a needed state has no rows: `none` for the `sqlite` arm, `present` and `running` for the `router` arm, for small reads and for writes.

The trace is one thread, so the operations counted as `running` are the ones that the agent issues while the background thread works, and there are as many of them as fit in that time. An operation that began while it ran and ended after it counts as `running`. This is a measurement beside `none` (SQLite alone) and `present`, with no pass mark of its own. It does not match operations one by one: the `running` operations sit at particular places of the growth, after the heavy reads of a checkpoint.

The claims of this measurement: `series` at 1M, arms `sqlite` and `router-t4`, r1 to r3; the same at 10M, r1 and r2; then `small-ops`. It is the `series` trace because its background work overlaps the writes and the short reads. In `tune` at 1M the reads that start a build wait for it, and a local run had no operation in the state `running`.

### What makes a model NOT worth it

Any of these, decided from the files, before anyone argues for the model:

1. the ratio is above 0.5 at 10M or above 1.0 at 1M on either trace (it is not clearly faster, or it is slower at the small size, where most users are);
2. one heavy read of the model gave an answer different from SQLite's (a wrong answer is a bug first, and the model stays on SQLite until it is fixed and the study rerun);
3. its reads cannot reach the copy and no translation is planned (the gain exists but nothing can use it: reported as a gap, not as a win);
4. across all models, the total saving of the models that pass is not larger than the write overhead of the copy over the whole trace, at 10M on `held`: then the copy does not pay for itself as a feature, whatever a single read shows.

A model that passes 1 and 2 but fails the router rule is reported as "pays, router gap", with the gap in seconds: that is a router task, not a verdict against the model.

## Measured

Per run (`k` lines of the result file): every heavy read (`ns`, engine, `avail`, checksum of the answer, rows at the time, pending changes, sync cost); lookup and write quantiles per decile of the growth; `done` with the digest of the trace, wall time, peak RSS, SQLite and copy file sizes. `summarize.py` prints: validity (same digest in all arms, no wrong answer), heavy reads per model, lookups and writes, cost of the copy, the verdict table, router lookups against `sqlite`, and the time series table.

## Files and use

| file | what it is |
|---|---|
| `src/main.rs` | `route-scenario <tune\|held\|series> <rows> <sqlite\|duckdb\|router> <duckdb-threads> <work.db> <out.jsonl>`; the file is removed at the end |
| `full-read/`, `src/full_read.rs` | a full read without filter, grouping, sort, or join on both engines, engine forced (#985): tables of 3 integer columns, 10 mixed columns, and one text of 1,000 characters, at 100k and 1M rows, all columns and one column; `full-read/make-kit.sh <commit> <dest>` builds its kit |
| `summarize.py` | the tables and verdicts; `--strict` fails on a wrong answer or arms that replayed different traces |
| `smoke.sh <work> [rows]` | untimed, 20,000 rows, all arms and traces, `--strict` summary; fails when a model prints no scored read. Not a result |
| `make-kit.sh <commit> <dest>` | builds the folder for the study root (`run_ab.sh`, `config.env`, `README.txt`, `COMMIT`, `src/`, `SHA256SUMS`) from a commit |
| `kit/` | the files that `make-kit.sh` copies into that folder |
| `results/` | the timed runs: result files, summary, and findings ([2026-12-24](results/2026-12-24/README.md)) |

Not a member of the workspace (the bundled DuckDB takes minutes to compile).

## Claims, sizes, and where the estimates come from

A claim is one run of the binary: `<trace>-<size>-<arm>[-t<N>]-r<k>`, for example `held-10m-duckdb-t4-r1`. The size is `1k`, `10k`, `100k`, `1m`, or `10m`; `topics` holds one row per 200 rows, at most 5,000. The verdict rules above are written for 1M and 10M, and only those sizes decide a verdict about speed in `summarize.py`; it lists the speed of the others as information, while a wrong answer at any size makes the verdict NO. Sizes below 100k are untimed information: a run there can end between two samples of the heat check. Below 20,000 rows there is no `ts_hourly` read (the timestamps are too few for "the last 40% of time"), and at 1k `series_bucket_many` reads every point. `--small-ops` asks a `series` trace for small reads from 10k rows, and asks for the state `running` from 1M. Timed: run them through the Tower on a host the Tower assigns, never on the laptop; they may share the host with other jobs (see "Side by side").

| claims (r1) | CPUs | memory | disk | hours each (10M / 1M) | count |
|---|---|---|---|---|---|
| `sqlite` arm, every trace | 2 | 6 GiB at 10M, 3 GiB at 1M | 5 GiB / 1 GiB | 0.3 / 0.03 | 3 traces x 2 sizes = 6 |
| `duckdb` and `router` arms at 4 threads | 6 | 12 GiB at 10M, 6 GiB at 1M | 9 GiB / 1 GiB | 0.45 / 0.05 | 3 x 2 x 2 = 12 |
| `duckdb` and `router` at 1 and 2 threads, `tune` only | 3 and 4 | as above | as above | 0.6 / 0.07 | 2 arms x 2 thread counts x 2 sizes = 8 |

About 8 hours of claims for r1 on one host if they ran one at a time; the Tower packs them, so they may run beside each other and beside other jobs (see "Side by side"). Sources, not measurements of this study:

* the scan costs are the constants of `crates/humemdb/src/worth.rs` (450 ns a row for an SQLite scan, 8 ns for DuckDB, catch-up 7.35 ms plus 29.9 microseconds a change at the time of that kit, refitted in humemdb#688), themselves from the 2026-12-01 run of #22: a heavy read at the full 10M is about 20 s on SQLite, about 10 s over the whole growth on average, 40 checkpoints (80 for `held`);
* the always-DuckDB arm pays the catch-up fixed cost on every lookup it runs (one every 20 ticks, about 90,000 at 10M on `tune`): about 12 minutes, the largest term of that arm;
* the CPU count follows the calibration kit (`humemdb-route-calib-20261216`: one process of at most 4 DuckDB threads plus SQLite and the harness, 6 CPUs); the memory is smaller than its 12 and 24 GiB because there is one copy and no sample copies: the SQLite file at 10M is about 3 GiB, the copy about 2 GiB, DuckDB's working set for the triangle join and 1.5M documents about 3 GiB.

These are estimates: the 1M claims run first, and the 10M claims are queued only after the `peak_rss_kib` of the 1M claims is read (the 10M claim must be above 10 times that, and is raised if not). Heat rule (as the amended rule of the calibration study, 2026-12-17): an attempt counts when the host's throttled time is at most 1% of its wall time; the first attempt that passes counts, at most three attempts; if none passes, the cell is reported as not decided because of heat. Repetitions: r1 of every cell; r2 and r3 of a trace and size follow when the `sqlite` arm's heavy-read total of r1 differs from the `sqlite` arm of the same trace in the other thread cells by more than 5% (it must not depend on DuckDB's threads).

## Side by side

Claims of this kit may run beside each other and beside other jobs; nothing in the kit assumes a quiet host. `$SCEN_ROOT` carries the first 8 characters of the harness commit, so kits of two commits on one host share neither the binary nor the result files. Each claim owns its work folder `$SCEN_ROOT/work/<claim>/` (the SQLite file, its write-ahead log, the DuckDB copy `run.db-duckdb`, and DuckDB's temporary files next to it), which `run_ab.sh` empties after every attempt and removes on exit by a trap that touches only that folder. The only shared paths are the read-only binaries `$SCEN_ROOT/target/release/route-scenario` and `$SCEN_ROOT/target-plain/release/route-scenario`, and the counted results `$SCEN_ROOT/results/r<k>/<claim>.jsonl`, one distinct file per claim. A claim needs room in `$SCEN_ROOT` for the claims of its size that run at the same time: about 9 GiB each at 10M and 1 GiB at 1M; at most 4 claims of 10M overlap (a claim starts only with 41 GiB free, `SCEN_MIN_FREE_GIB_10M`, and 9 GiB free at 1M). CPU and memory are the claim's own limits (table above), so neighbours cost time through the shared memory bus and cache, not space: the report names the neighbours of every claim (the Tower's record of what ran beside it), and the heat rule still voids an attempt that was throttled.

A ratio close to its limit is not decided from one run: when the DuckDB-over-SQLite ratio of a model at some size is within 10 percent of its limit (0.45 to 0.55 against 0.5 at 10M, 0.9 to 1.1 against 1.0 at 1M), r2 and r3 of the trace and size are run, and the verdict uses the median of the three ratios (from `summary-r1`, `summary-r2` and `summary-r3`). Written before any run.

## Limits

* One host, one size ladder, one seed per trace: the findings are about this mix. The held-out trace is the check, not a second sample of the same one.
* The DuckDB side of a model is hand-written SQL, not what a translator (#49) would produce; a gain measured here is an upper bound of what a translator can reach, and its answers are compared with SQLite's by checksum (REALs to 9 digits, because DuckDB adds in parallel).
* `graph_paths` counts trails of 1 to 5 hops from one person; at the sizes here it is a small read next to the triangle count.
* The router arm starts with an empty copy, so the measured cost of building a copy from a populated file (#616's rebuild) is not in this study.
