# Benchmark plan: HumemDB as an arm in MMDBBench

Research note for [#20](https://github.com/humemai/humemdb/issues/20), 2026-11-30. It describes the harness at [`humemai/mmdbbench`](https://github.com/humemai/mmdbbench) commit `7821379`. Nothing here is measured on HumemDB, which has no code yet. Updated on 2026-12-01 with the decisions of the [#20 thread](https://github.com/humemai/humemdb/issues/20): each changed statement gives the date and what replaced it. HumemDB has code by now ([#21](https://github.com/humemai/humemdb/issues/21)), and still no number in MMDBBench.

## Recommendation

1. HumemDB is one more arm in the existing harness, under the same rules as every other engine. No separate script, no separate machine, no separate scale of success. **Changed on 2026-12-01 ([decision](https://github.com/humemai/humemdb/issues/20#issuecomment-7282288198)):** the arm is HumemDB itself, not `humemdb-cypher` alone, and it runs in the lanes of the next, table-shaped MMDBBench instrument ([mmdbbench#118](https://github.com/humemai/mmdbbench/issues/118), draft in [`docs/preregistration-draft.md`](https://github.com/humemai/mmdbbench/blob/main/docs/preregistration-draft.md)), not in the existing harness. HumemDB joins that instrument later, once the instrument and HumemDB's first installable release (M2) exist, and not in the 26.12.1 landing (the owner, 2026-12-01; [timing](https://github.com/humemai/humemdb/issues/20#issuecomment-7282138187)). The rest holds: one more arm, under the same rules as every other engine.
2. Embedded only. Both durability classes (relaxed and strict). HumemDB runs its defaults, with no setting that only the benchmark uses. Note of 2026-12-01: durability classes come with M5 ([state of the research](../README.md#decided-on-2026-11-30)), so rows before M5 carry the one setting the release has, read back as in the table below.
3. The lead lane is the cross-model lane (`e2`): one transaction that does a vector search, a one-hop graph expansion, and a record update. It already has the stack that HumemDB wants to replace, `composed_embedded_sqlite_lance_ladybug` (SQLite, LanceDB, and LadybugDB with glue code and no shared transaction). **Changed on 2026-12-01 ([decision](https://github.com/humemai/humemdb/issues/20#issuecomment-7282288198)):** this lane comes with the first release (M2), not with M5, because SQL, Cypher, and keyword and vector search are all in M2 on SQLite. The DuckDB arm joins when M5 brings DuckDB and routing.
4. A lane starts when its feature works, not before. The adapter is merged before the first number is read, so the rules cannot be fitted to a result.
5. Every table that shows HumemDB also shows the plain engine under it (SQLite, DuckDB, or the vector extension alone), so the cost of the glue is visible in the same table.
6. Added on 2026-12-01 (the owner): the published numbers are fair, weak spots included, and every latency is end to end ([What is measured](#what-is-measured)).

## Lanes

| Lane | Needs milestone | Compared with | Question it answers | Plan |
|---|---|---|---|---|
| `lifecycle`, `restart` | M2 (M5 until 2026-12-01) | SQLite, DuckDB, other embedded arms | What do open, close, and reopen cost? Close must follow what was written, not what is stored (rule F13). | first |
| `l1tpc` documents, OLTP | M2 (M5 until 2026-12-01) | SQLite, DuckDB, ArcadeDB embedded | What does the glue add to a point read and a small write over SQLite alone? | first |
| `l1tpc` documents, OLAP | M5 | DuckDB, SQLite | What does the maintained DuckDB copy cost in slower writes and catch-up time, and how fast are its queries against SQLite and plain DuckDB ([#10](https://github.com/humemai/humemdb/issues/10))? | second |
| `l2` graph | M1 for the Cypher read path, rows with M2 (2026-12-01) | hand-written SQL on the same tables, LadybugDB over the attached SQLite file, and GraphQLite (added on 2026-12-01, as in the [graph engines A/B](graph-engines-ab.md)); LadybugDB, DuckPGQ, ArcadeDB, Neo4j | Cypher over tables against native graph engines ([#45](https://github.com/humemai/humemdb/issues/45)) | third |
| `l3d` dense vectors | M2 (M5 until 2026-12-01) | `sqlite_vec_dense`, LanceDB, DuckDB VSS | Recall, latency at matched recall, insert and delete cost, build time | fourth |
| `e2` cross-model | M2 (M5 until 2026-12-01; SQL joins are enough, Cypher can follow); the DuckDB arm with M5 | the composed embedded stack, DuckDB, LadybugDB, ArcadeDB embedded | Does one file with one transaction beat three stores with glue, and is it atomic? | headline, runs with `l3d` |
| `e3` crash recovery | M2 (M5 until 2026-12-01) | today ArcadeDB only | Do acknowledged writes survive a kill, and what does recovery take ([#18](https://github.com/humemai/humemdb/issues/18))? | needs the lane to take more engines |
| `l3s` sparse vectors | none planned | | HumemDB plans no sparse index | out |
| `l4` time series | none planned | | HumemDB plans no time-series feature | out |

An absent lane is stated on the page as "not offered", never left blank.

Milestones renumbered on 2026-11-30, when the first product became the `humemdb-cypher` library and the database layer was held until three schemas or users from outside the project want the Cypher path ([state of the research](../README.md#decided-on-2026-11-30)). The column above uses the new numbers: M1 is the Cypher read path on SQLite and M5 the database layer, so only `l2` can start before the database exists. The order in the last column was written before that decision.

**Changed on 2026-12-01 ([decision](https://github.com/humemai/humemdb/issues/20#issuecomment-7282288198)):** late on 2026-11-30 the database itself (one SQLite file, SQL and Cypher, keyword and vector search, the first crash test) became the first release, M2, and M5 is now DuckDB, routing, and durability classes ([state of the research](../README.md#decided-on-2026-11-30)). So every lane whose feature runs on SQLite has its first rows with M2, `e2` included, and only the OLAP lane and the DuckDB arm wait for M5. This replaces the order in the last column, and the decision of 2026-11-30 that the first arm is `humemdb-cypher` on `l2`. The lane ids are those of the 2026-11 harness; the next instrument groups its lanes by standard suite (draft pre-registration), and its rename map gives the new ids ([mmdbbench#118](https://github.com/humemai/mmdbbench/issues/118)).

Later finding, 2026-11-30: for graph over tables, the [landscape note](landscape.md) recommends comparing with hand-written SQL, LadybugDB over an attached SQLite file, and GraphQLite. The `l2` row above does not have these three as such. **Added to the row on 2026-12-01**, as decided in [#20](https://github.com/humemai/humemdb/issues/20#issuecomment-7272661622).

The OLAP lane measures a maintained copy, not DuckDB attached to the SQLite file. The [analytics note](analytics-path.md) found that attaching in the same process loses acknowledged commits, and recommends a DuckDB copy fed from a trigger-filled change log, read through HumemDB's own SQLite connection and caught up before each analytical query. The triggers add to every write (1.04 to 1.50 times in that note's Python test of triggers into a log table), so an OLTP row also says whether they were installed, and an OLAP row records the catch-up time apart from the query time. The analytics note and the [product note](product-note.md) both recommend leaving analytics out of the first release. If that holds, this lane waits. It holds (2026-12-01): DuckDB comes with M5 ([state of the research](../README.md#decided-on-2026-11-30)), and so do this lane and the DuckDB arm.

## What is measured

Added on 2026-12-01 from the [owner's rule](https://github.com/humemai/humemdb/issues/20#issuecomment-7282072398). HumemDB is measured the way MMDBBench measures every other engine, and every latency is end to end: query in, result out, including compile, routing, catch-up, translation, execution, and results.

- End-to-end latency (p50, p95, p99), with its parts beside it: compile, routing decision, DuckDB catch-up, translation, execution, result conversion.
- Throughput for the transactional workloads, and write latency with and without the search-index triggers.
- Peak memory (RSS), disk size of the SQLite file and of the DuckDB copy, load time, pages read, and write volume.
- Freshness: how far the DuckDB copy is behind when an analytical query runs.
- Recall for vector search, and answers checked against the reference. A wrong answer is reported as wrong, never as a fast row.

The numbers are fair and include the weak spots. HumemDB runs under MMDBBench's neutrality rules like any engine: same harness, same defaults policy, no tuning the others do not get, rules registered before the runs, raw files published. The weak spots stay in the published tables, for example key lookups on DuckDB, and `tpch.by_region`, which stays over rule R3 by decision in [#115](https://github.com/humemai/humemdb/issues/115) (1.31 times hand-written SQL when the rule was written; the [overhead note](cypher-overhead.md) has the current ratios).

## What the arm declares

These are rules the harness already enforces on every arm; the right column is what HumemDB has to provide for them.

| Harness rule | What HumemDB must expose |
|---|---|
| Exact versions on every row | the HumemDB commit, and the SQLite, DuckDB, and vector index versions read back from the engines (`info()` in [#19](https://github.com/humemai/humemdb/issues/19)). `vec1` reports 0.8 for both the 3.54.1 release and a newer trunk ([vector note](vector-path.md)), so the row records its source too |
| Durability class read back, not assumed | the `synchronous` value in force on the write connection, and what each derived store syncs ([#17](https://github.com/humemai/humemdb/issues/17)) |
| Transaction scope (`TXN_SCOPE`) | `whole` only if the vector search, the hop, and the update run in one transaction. With a derived vector index outside the SQLite transaction it is less, and the row says so |
| Index decisions declared and measured (F14) | an index build that can be timed apart from ingest, and the list of indexes that exist after the load |
| Overridden defaults printed under the table (F15) | none planned |
| Recall beside every vector latency (F7) | a search-time breadth setting (for vec1: `nprobe` and the rerank size), calibrated to the lane's recall target of 0.95 |
| Answers checked by digest | ordinary rows in a defined order; the same SQL as the SQLite arm where the lane uses SQL. An analytical query is requested per call and written for DuckDB ([routing note](routing-and-dialect.md)), so it uses the SQL of the DuckDB arm. Changed by the dialect decision of 2026-11-30 ([state of the research](../README.md#decided-on-2026-11-30)): HumemDB has one SQL dialect, SQLite's, and translates what it routes to DuckDB, so the HumemDB arm sends the SQLite arm's SQL, and the translation counts in its latency (2026-12-01) |
| Bulk load | transactions of the lane's batch size (5,000 rows in `e2`) through the public API |

The vector choice of [#14](https://github.com/humemai/humemdb/issues/14) changes two things. If HumemDB uses `vec1`, add a `vec1` arm without HumemDB to `l3d` first: it is the baseline for the glue, and it is useful to the benchmark even if HumemDB never ships. If it uses a derived index, the `e2` atomicity workload is the test of whether that index can disagree with the rows.

## Pins

- HumemDB is built from one commit, as a Python wheel, and the commit is stamped on the row, the same way the ArcadeDB arms pin an upstream commit. No row mixes commits.
- The SQLite, DuckDB, and vector index versions inside HumemDB are not chosen by the harness. They are what that commit bundles ([#16](https://github.com/humemai/humemdb/issues/16)). The plain arms in the same table should run the same SQLite and DuckDB versions where their pins allow it, and the table says when they differ.
- Comparator pins stay the harness's.

## How to add an arm

The composed embedded stack is the closest existing arm. It touches these files in `experiments/`: `e2_hybrid.py` (adapter, 305 lines), `runner.py`, `fairness_check.py`, `export_web.py`, `page_check.py`, `roster_2611.json`, `build_images.sh`, `COMPARATORS.md`, `CAMPAIGN.md`, `RENAME-MAP.md`, and tests (`test_cross_model_step_and_tags.py`, `test_e2_recall_point.py`, `test_stage_generator_2611.py`). For scale, the SQLite document adapter is 94 lines, the sqlite-vec dense adapter 53, and the LadybugDB graph adapter 314. Note of 2026-12-01: these are the files of the 2026-11 harness, and HumemDB joins the next instrument instead, so the list is checked against that instrument's code when HumemDB is added.

Steps, in order, for each lane:

1. Write the adapter class (`humemdb_e2`, `humemdb_tpc`, and so on) with the methods of the nearest arm. For `e2`: `build`, `hybrid_op`, `total_views`, `close`, and the readbacks.
2. Declare the index decision and the transaction scope, and add the arm to the roster and the pins.
3. Smoke it at the smallest size on a laptop or in CI, and check the answer digests against the SQLite arm.
4. Merge the adapter. Only then queue the measured cells on the benchmark host.
5. Publish what comes out, including the cells HumemDB loses.

Sizes and repetitions follow the harness: small sizes first, three repetitions per cell, on the one benchmark host. Large sizes run on the new host from February 2027 ([timing](https://github.com/humemai/humemdb/issues/20#issuecomment-7282138187)).

## Reading the results

I maintain both the benchmark and this database, so the published page should say so next to HumemDB's rows. Two further protections cost little: the plain-engine arm beside every HumemDB arm, and no HumemDB default changed for a benchmark without a HumemDB release that ships the change to every user. **Changed on 2026-11-30 in [mmdbbench#118](https://github.com/humemai/mmdbbench/issues/118#issuecomment-7272976030):** the next instrument has no conflict-of-interest statement on the page (rule N7 dropped), and the method disclosures under each table stay. HumemDB was named there as a planned arm before any of its runs ([comment](https://github.com/humemai/mmdbbench/issues/118#issuecomment-7282137587)), so nothing in that design is chosen after seeing its numbers.

## Open decisions

1. Which result would stop the project? **Answered on 2026-12-01 (the owner): none. There is no rule for stopping the project ([decision](../README.md#decided-on-2026-11-30)); the limits that stay are the speed gate of the first release and the W2 condition for DuckDB, both rows of the same table.** The question as it was: the harness can show the cost of the glue, but not how much is acceptable. My suggestion is to write one line before the first run, for example: on `e2`, HumemDB must be atomic and must not be slower than the composed stack at the same recall. A numeric limit for the overhead over plain SQLite is a product choice for [#8](https://github.com/humemai/humemdb/issues/8). The [product note](product-note.md#when-the-project-should-stop) proposes a different test (stop if none of three criteria holds after the first usable slice), and the two are not yet one rule.
2. Whether HumemDB rows go on the public page from the first measured release, or only from the first release that others can install. **Answered on 2026-11-30 ([#20](https://github.com/humemai/humemdb/issues/20#issuecomment-7272661622)): from the first release that others can install, because a row that nobody else can reproduce does not belong on a page that grades other engines with the same harness.**

## Sources

For the next instrument: [mmdbbench#118](https://github.com/humemai/mmdbbench/issues/118) and its [draft pre-registration](https://github.com/humemai/mmdbbench/blob/main/docs/preregistration-draft.md). For the 2026-11 harness: `experiments/e2_hybrid.py` (the `ComposedEmbeddedE2` and `DuckE2` arms), `experiments/cap_rule.py` (lane ids), `experiments/make_2611_stages.py` (lane aliases and profiles), `experiments/bench_common.py` (durability classes), `experiments/FAIRNESS.md` (rules F7, F13, F14, F15), and [`docs/methodology.md`](https://github.com/humemai/mmdbbench/blob/main/docs/methodology.md).
