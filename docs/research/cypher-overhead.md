# Overhead of humemdb-cypher against hand-written SQL

Research note for [#96](https://github.com/humemai/humemdb/issues/96), 2026-11-30. It asks what `humemdb-cypher` adds over the SQL a developer would write by hand for the same question on the same SQLite tables, and what one label over several tables costs against the same rows in one table (the `UNION ALL` of the [decision of 2026-11-30](../README.md#decided-on-2026-11-30)).

## Answer

Compile time is not the cost: every statement compiles far under the 1 ms limit (the largest median is 746.1 µs, the largest peak allocation 149 KiB), so R1 holds.

The first run crossed R3 where SQLite could not flatten the compiled SQL: its inner subqueries carried every property and id of the path, and it joined node tables whose key was all it read. The renderer now carries only the columns read, skips the join to a node table whose key alone is read when the reference is enforced, and drops a last projection that only renames ([#115](https://github.com/humemai/humemdb/issues/115)). The geometric mean over the 16 large TPC-H and LDBC pairs went from 1.12 to 1.06, within the 1.10 of R3. `ldbc.friends_of_friends` went from 1.65 to 1.25, `ldbc.reach2` from 1.53 to 1.03, and `labels.top10` from about 1.5 to 1.01, with the same VM steps as the hand-written `UNION ALL`. One pair stays over R3: `tpch.by_region` at 1.30 in the latest run, with the same plan and pages as by hand and 1.06 times the VM steps. Cypher groups by the region name, a text, where the hand-written SQL groups by the integer key; that this is the cause is inferred, not measured.

A second round of #115 brought R4 within its limit. `RETURN DISTINCT ... ORDER BY` kept its rows in a temporary B-tree and sorted them again, because SQLite turns `DISTINCT` under the same `ORDER BY` into one `GROUP BY` only when the sort carries no `NULLS LAST`; the renderer now writes that `GROUP BY` itself, with a null test before each sort key so that nulls stay where Cypher puts them. `count(DISTINCT f)` over the lengths of a variable-length path is now `count(f)` over a `UNION`, as written by hand, when the filters fix every other column to one value. Memory went from 101 to 4 KiB for both `friends_of_friends` pairs and from 96 to 8 KiB for `ldbc.reach2`, the same as by hand. It costs VM steps: `ldbc.reach2` runs 7,045 against 4,878 by hand (3,388 before) and its time went from 1.03 to 1.19, `ldbc.friends_of_friends` 5,996 against 4,648 (3,300 before) at 1.26, within R3 since the hand-written median is under 50 µs; the geometric mean is 1.07. The 96 KiB was the same at both sizes, so it is SQLite's fixed page cache of a temporary B-tree (inferred, not measured), not a cost that grows with the rows. The timed study decides whether the memory is worth these steps. `own.s12` now reads the foreign key column of the fact itself in place of a correlated `NOT EXISTS`, as by hand (52 VM steps against 46).

Still over a limit: R3 for `tpch.by_region` (kept, decided in [#115](https://github.com/humemai/humemdb/issues/115)) and R5 for the variable-length and undirected forms below. The memory and page counts do not depend on the runner. The times come from shared CI runners and are indicative until the timed study.

One label over several tables: the compiled form pushes filters and joins into each branch, so over 8 tables a point lookup costs 1.15 times one table, a filtered scan 1.09, and the top 10 by a sort 1.03. A hop with a filter on the far end costs 3.46 times (eight index probes in place of one), within the page limit, and the hand-written `UNION ALL` view is slower than the compiled form there. By rule L the mapping stays as decided, and the documentation should state the cost per table.

The timed study ran twice on the laptop ([below](#run-of-2026-12-01-on-the-laptop)). The second run is valid by the rule written before it (the lane ran alone and its throttle counters did not grow): execution alone, the geometric mean over the 16 large TPC-H and LDBC pairs is 1.064 (bootstrap 95% 1.053 to 1.081), within 1.10. No pair is over R3 (101 of 105 within, 4 gray: `ldbc.friends_of_friends` and `ldbc.reach2` at the large size, and `tpch.by_region` at both sizes), and 32 of 32 A/A intervals contain 1. So R3, the speed gate of the first release, holds on this host. The first run, beside a DuckDB study with growing throttle counters, decides nothing; its files stay in [`timed-laptop-20261201`](experiments/overhead/results/timed-laptop-20261201/). End to end and cold (every call compiles), compile is most of the latency of a small query: for the 66 pairs whose hand-written end-to-end median is under 50 µs, the compiled side takes 4.4 to 18.0 times as long (median 7.7). The cache of compiled programs ([#131](https://github.com/humemai/humemdb/issues/131)) removes that for repeated statements, and a warm run through it is the next measurement.

## The rule, written before the first run

Each limit below says what would make me change something, and what. A limit that is crossed on CI is a lead, not a verdict: CI runners are shared, so a crossing becomes a claim only after the timed study below.

| id | measure | acceptable | if crossed |
|---|---|---|---|
| R1 | compile time and peak allocation of `compile`, warm | median at most 1 ms and peak at most 1 MiB for every statement | a cache of compiled programs in the bindings, keyed by statement and mapping version, before the first release; the renderer stays |
| R2 | SQLite plan (`EXPLAIN QUERY PLAN`) | no full table scan, temporary B-tree, correlated subquery, or automatic index that the hand-written plan does not have | an issue against the renderer, or a stated reason when Cypher's meaning needs it |
| R3 | execution time, compiled median over hand-written median | at most 1.25 times per pair (when the hand-written median is under 50 µs: at most 20 µs more), and a geometric mean of at most 1.10 over the TPC-H and LDBC shaped pairs at the large size | an issue against the renderer for the pair; a crossed geometric mean means the renderer's general form (subquery wrapping, type tests) changes |
| R4 | SQLite memory high-water mark during execution | at most 1.5 times the hand-written one plus 64 KiB | an issue against the renderer |
| R5 | pages read, warm (cache hits and misses) | at most 1.1 times the hand-written count plus 4 pages | an issue against the renderer: the compiled SQL reads tables or index pages that the question does not need |
| L | one label over 8 tables against the same rows in one table, large size | at most 2 times the one-table time, and at most 1.1 times its pages plus 3 pages per extra table | if the hand-written `UNION ALL` over the same tables is within R3 of one table and the compiled one is not, the renderer changes (filters, `ORDER BY` with `LIMIT`, and aggregates go into each branch); if both cost the same, the mapping stays and the documentation states the cost per table |

## Method

The harness is [`bench/overhead`](../../bench/overhead/), a binary in the workspace that links `humemdb-cypher` and the conformance fixtures and does not change either. Every pair is one question asked twice on the same file, connection, data, and indexes: the Cypher through the mapping, and the SQL I would write by hand (plain joins on the foreign key columns, no type tests). No `ANALYZE` is run, as on a user's fresh tables.

| measure | how |
|---|---|
| compile time | `compile` alone, three warm-up calls, then repeated within half the budget (at least 20 calls), median |
| compile memory | a counting global allocator: peak bytes above the start of one `compile` call, bytes and allocations in total |
| plan | `EXPLAIN QUERY PLAN` of both statements with the same bound values, kept as text; the program length from `EXPLAIN` |
| execution time | both statements prepared and bound once, then run to the last row, interleaved (compiled first on even rounds, hand-written first on odd ones) for 300 ms per pair, at least 5 and at most 1,000 rounds; also the time to prepare each statement |
| memory | `sqlite3_status64(SQLITE_STATUS_MEMORY_USED)` high-water mark during one warm run, above the value before it; the prepared statement's own size (`SQLITE_STMTSTATUS_MEMUSED`) |
| I/O | page cache hits and misses (`sqlite3_db_status`) for one warm run, and the misses of one run on a new connection (pages read from the file, served by the operating system's cache) |
| work | virtual machine steps, full scan steps, sorts, and automatic indexes from `sqlite3_stmt_status` |
| answer | the rows of both sides as a sorted multiset; a pair whose rows differ is not compared |

The statements:

| set | statements | hand-written pairs | data |
|---|---|---|---|
| conformance, agent Cypher corpus | 158 | 16 agent-written statements, SQL written for this note (`collect()` and map results left out, since their order is not defined) | the corpus fixtures |
| conformance, graph engines A/B | 35 | the hand-written SQLite of the [A/B](graph-engines-ab.md) | the A/B fixtures |
| TPC-H shaped | 8 | 8 | 7 tables (no `partsupp`), small: 1,500 customers, 15,000 orders, 1 to 7 line items per order; large: 10 times that |
| LDBC SNB shaped | 8 | 8 | 7 tables, small: 1,000 persons, 10,000 friendships stored once, 10,000 posts with 3 tags each, 20,000 likes; large: 10 times that |
| one label over N tables | 5 per N, N = 1, 2, 4, 8 | 4 per N, as a `UNION ALL` subquery over the same tables | 20,000 persons (small) or 200,000 (large) split round robin, the same rows for every N |

Every statement that compiles is timed. A statement that Neo4j answered in the conformance fixtures is also run; a statement with an expected error is compiled only. The generators use a fixed seed, so a size always holds the same rows, and a load is checked with `PRAGMA foreign_key_check`.

The figures below come from GitHub's shared runners (the [`overhead` workflow](../../.github/workflows/overhead.yml), seven parts, at most four at a time), one process per part. They are indicative: they can show a plan that differs or a ratio far from 1, not a difference of 10 percent.

## Results

<!-- results:begin -->
Generated by `report.py` from `results/ci-46444644286`: 7 parts, commit 26a2611874, SQLite 3.54.1, release build, budget 300 ms per pair, on AMD EPYC 7763 64-Core Processor; AMD EPYC 9V45 96-Core Processor; AMD EPYC 9V74 80-Core Processor; Intel(R) Xeon(R) 6975P-C.

Compile time of every statement, warm, median of each statement's runs:

| statements | n | refused | median µs | p90 µs | max µs | peak KiB median | peak KiB max |
|---|---|---|---|---|---|---|---|
| agent-corpus | 158 | 9 | 109.5 | 281.1 | 746.1 | 24 | 149 |
| graph-ab | 35 | 5 | 82.7 | 149.4 | 243.8 | 22 | 63 |
| labels | 40 | 0 | 52.7 | 93.5 | 161.5 | 16 | 40 |
| ldbc | 16 | 0 | 86.5 | 112.9 | 114.7 | 26 | 30 |
| tpch | 16 | 0 | 91.1 | 124.7 | 140.4 | 21 | 25 |

Pairs, compiled against hand-written, on the same connection (ratio = compiled median / hand median; pages = warm page reads):

| workload | pairs | not comparable | time ratio, geomean | highest | pages ratio, geomean | plans differ |
|---|---|---|---|---|---|---|
| agent-corpus/agent | 16 | 0 | 0.99 | 1.02 (agent.importance_bucket) | 1.02 | 6 |
| graph-ab/memory0 | 4 | 0 | 1.06 | 1.32 (own.s13) | 1.33 | 2 |
| graph-ab/toy | 21 | 4 | 0.95 | 1.15 (null.literals) | 1.12 | 5 |
| ldbc-large | 8 | 0 | 1.08 | 1.26 (ldbc.friends_of_friends) | 1.00 | 2 |
| ldbc-small | 8 | 0 | 1.07 | 1.23 (ldbc.friends_of_friends) | 1.00 | 2 |
| tpch-large | 8 | 0 | 1.06 | 1.30 (tpch.by_region) | 1.01 | 0 |
| tpch-small | 8 | 0 | 1.05 | 1.28 (tpch.by_region) | 1.01 | 0 |

TPC-H and LDBC shaped pairs (c/h = compiled/hand):

| pair | compile µs | hand µs small | ratio small | hand µs large | ratio large | pages c/h large | memory KiB c/h large | plan, large |
|---|---|---|---|---|---|---|---|---|
| ldbc.profile | 72.1 | 7.3 | 1.00 | 5.5 | 1.00 | 4/4 | 0/0 | same |
| ldbc.friends | 112.9 | 17.6 | 1.05 | 16.3 | 1.05 | 110/110 | 8/8 | same |
| ldbc.recent_posts | 67.1 | 11.6 | 1.01 | 9.2 | 1.03 | 35/35 | 96/96 | same |
| ldbc.friends_of_friends | 93.7 | 27.6 | 1.23 | 45.7 | 1.26 | 407/407 | 4/4 | differs, no extra scan |
| ldbc.friend_post_tags | 114.7 | 72.4 | 1.09 | 195.9 | 1.15 | 1542/1542 | 129/129 | same |
| ldbc.reach2 | 86.5 | 27.4 | 1.19 | 42.7 | 1.19 | 443/443 | 8/8 | differs, no extra scan |
| ldbc.fans | 88.0 | 22.1 | 1.00 | 13.8 | 1.00 | 88/88 | 101/101 | same |
| ldbc.long_posts | 30.5 | 280.0 | 1.00 | 2,593.6 | 1.00 | 876/876 | 0/0 | same |
| tpch.point | 47.7 | 9.2 | 1.00 | 7.3 | 1.00 | 3/3 | 0/0 | same |
| tpch.orders_of | 91.1 | 11.5 | 1.02 | 8.8 | 1.04 | 19/17 | 0/0 | same |
| tpch.revenue_of | 120.2 | 14.4 | 1.02 | 11.5 | 1.03 | 30/30 | 0/0 | same |
| tpch.by_nation | 140.4 | 1,908.9 | 1.07 | 21,366 | 1.07 | 22676/22676 | 1,028/1,028 | same |
| tpch.top_orders | 48.5 | 836.2 | 1.01 | 8,665.5 | 1.02 | 1221/1221 | 96/96 | same |
| tpch.by_region | 99.3 | 272.1 | 1.28 | 2,694.3 | 1.30 | 40/40 | 516/516 | same |
| tpch.orders_with_part | 116.1 | 22.7 | 1.02 | 22.7 | 1.02 | 126/126 | 4/4 | same |
| tpch.segment_scan | 51.5 | 76.3 | 1.00 | 809.3 | 1.03 | 176/176 | 0/0 | same |

One label over N tables, large size, compiled time at N tables divided by compiled time at one table:

| statement | 1 table µs | 2 tables | 4 tables | 8 tables | pages 8/1 | 8 tables, compiled/hand union |
|---|---|---|---|---|---|---|
| labels.point | 7.3 | 1.03 | 1.07 | 1.14 | 17/4 | 1.00 |
| labels.filter_count | 6,687.0 | 1.09 | 1.10 | 1.11 | 961/954 | 0.99 |
| labels.top10 | 10,534 | 1.01 | 1.01 | 1.05 | 961/954 | 0.99 |
| labels.hop_count | 112.9 | 2.98 | 3.10 | 3.28 | 36/16 | 0.00 |
| labels.node | 8.9 | 1.04 | 1.08 | 1.17 | 17/4 |  |

The same at the small size:

| statement | 1 table µs | 2 tables | 4 tables | 8 tables | pages 8/1 | 8 tables, compiled/hand union |
|---|---|---|---|---|---|---|
| labels.point | 7.1 | 1.02 | 1.05 | 1.11 | 17/3 | 1.00 |
| labels.filter_count | 486.4 | 1.11 | 1.10 | 1.10 | 97/89 | 0.97 |
| labels.top10 | 933.7 | 0.92 | 1.03 | 1.24 | 97/89 | 1.03 |
| labels.hop_count | 16.7 | 2.24 | 2.47 | 3.02 | 25/5 | 0.01 |
| labels.node | 8.4 | 1.03 | 1.07 | 1.13 | 17/3 |  |

The rule against these figures:

| rule | limit | checked | over | which |
|---|---|---|---|---|
| R1 compile | median ≤ 1 ms, peak ≤ 1 MiB | 251 | 0 |  |
| R2 plan | no extra scan, temp b-tree, correlated subquery, automatic index | 105 | 1 | agent.thread_after |
| R3 time | ≤ 1.25× (≤ +20 µs under 50 µs) | 105 | 2 | tpch.by_region (large), tpch.by_region (small) |
| R3 geomean | TPC-H and LDBC large ≤ 1.10× | 16 | 0 | 1.07 |
| R4 memory | ≤ 1.5× + 64 KiB | 105 | 0 |  |
| R5 pages | ≤ 1.1× + 4 | 105 | 3 | agent.thread_after, own.s14, var.undirected |
| L labels | 8 tables ≤ 2× time, ≤ 1.1× + 3 pages per extra table | 5 | 1 | labels.hop_count |

<details><summary>Pairs whose plan differs (aliases and numbers removed)</summary>

- `agent.friends_of_friends` (agent-corpus/agent): compiled `SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX knows__person__person_from (_from=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / CORRELATED SCALAR SUBQUERY # / SEARCH USING INDEX knows__user__person_to (_to=?) / USE TEMP B-TREE FOR GROUP BY`; hand `SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX knows__person__person_from (_from=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / CORRELATED SCALAR SUBQUERY # / SEARCH USING INDEX knows__user__person_to (_to=?) / USE TEMP B-TREE FOR DISTINCT`
- `agent.people_on_topic` (agent-corpus/agent): compiled `SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX about_from (_from=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / USE TEMP B-TREE FOR DISTINCT`; hand `SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX mentions_from (_from=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / USE TEMP B-TREE FOR DISTINCT`
- `agent.count_per_topic` (agent-corpus/agent): compiled `SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / USE TEMP B-TREE FOR GROUP BY / USE TEMP B-TREE FOR ORDER BY`; hand `SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / USE TEMP B-TREE FOR GROUP BY / USE TEMP B-TREE FOR ORDER BY`
- `agent.thread_after` (agent-corpus/agent): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INDEX next_to (_to=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SCAN / USE TEMP B-TREE FOR ORDER BY`; hand `CO-ROUTINE / SETUP / SCAN / RECURSIVE STEP / SCAN / SEARCH USING INDEX next_from (_from=?) / SCAN / BLOOM FILTER ON w (n=?) / SEARCH USING AUTOMATIC PARTIAL COVERING INDEX (n=?) / USE TEMP B-TREE FOR ORDER BY`
- `agent.topics_without_memories` (agent-corpus/agent): compiled `SCAN / CORRELATED SCALAR SUBQUERY # / SEARCH USING COVERING INDEX about_to (_to=?)`; hand `SCAN / CORRELATED SCALAR SUBQUERY # / SEARCH USING INDEX about_to (_to=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?)`
- `agent.active_topics` (agent-corpus/agent): compiled `CO-ROUTINE / SCAN / SEARCH USING INDEX about_to (_to=?) / SCAN`; hand `SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / USE TEMP B-TREE FOR GROUP BY`
- `own.s13` (graph-ab/memory0): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING COVERING INDEX sqlite_autoindex_person_1 (name=?) / SEARCH USING INDEX message_author (author_id=?) / UNION ALL / SEARCH USING COVERING INDEX sqlite_autoindex_person_1 (name=?) / SEARCH USING INDEX fact_subject (subject_id=?) / SCAN`; hand `COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING COVERING INDEX sqlite_autoindex_person_1 (name=?) / SEARCH USING INDEX message_author (author_id=?) / UNION ALL / SEARCH USING COVERING INDEX sqlite_autoindex_person_1 (name=?) / SEARCH USING INDEX fact_subject (subject_id=?)`
- `own.s14` (graph-ab/memory0): compiled `COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?)`; hand `CO-ROUTINE / SETUP / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / RECURSIVE STEP / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?)`
- `var.cycle` (graph-ab/toy): compiled `COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?)`; hand `CO-ROUTINE / SETUP / SCAN ROW / RECURSIVE STEP / SCAN / SEARCH USING INDEX knows_a (a=?) / SCAN`
- `var.undirected` (graph-ab/toy): compiled `COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_b (b=?) / UNION ALL / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_b (b=?) / UNION ALL / SEARCH USING INDEX knows_b (b=?) / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_b (b=?) / SEARCH USING INDEX knows_b (b=?)`; hand `CO-ROUTINE / SETUP / SCAN ROW / RECURSIVE STEP / CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / UNION ALL / SCAN / SCAN / BLOOM FILTER ON e (a=?) / SEARCH USING AUTOMATIC COVERING INDEX (a=?) / SCAN`
- `var.zero` (graph-ab/toy): compiled `COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / UNION ALL / SEARCH USING INDEX knows_a (a=?)`; hand `COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN ROW / UNION ALL / SEARCH USING INDEX knows_a (a=?)`
- `dir.two_hop` (graph-ab/toy): compiled `COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_b (b=?) / UNION ALL / SEARCH USING INDEX knows_b (b=?) / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_b (b=?) / SEARCH USING INDEX knows_b (b=?)`; hand `COMPOUND QUERY / LEFT-MOST SUBQUERY / COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_b (b=?) / UNION ALL / COMPOUND QUERY / LEFT-MOST SUBQUERY / SEARCH USING INDEX knows_b (b=?) / SEARCH USING INDEX knows_a (a=?) / UNION ALL / SEARCH USING INDEX knows_b (b=?) / SEARCH USING INDEX knows_b (b=?)`
- `opt.whole` (graph-ab/toy): compiled `MATERIALIZE / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SCAN / BLOOM FILTER ON m32 (c8=?) / SEARCH USING AUTOMATIC COVERING INDEX (c8=?) LEFT-JOIN`; hand `MATERIALIZE / SCAN / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SEARCH USING INTEGER PRIMARY KEY (rowid=?) / SCAN / BLOOM FILTER ON x (src=?) / SEARCH USING AUTOMATIC COVERING INDEX (src=?) LEFT-JOIN`
- `labels.hop_count` (labels-large-n2): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / SEARCH USING COVERING INDEX person_1_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_2_city (city_id=?) / SCAN`; hand `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / UNION ALL / SCAN / SCAN / BLOOM FILTER ON p (city_id=?) / SEARCH USING AUTOMATIC COVERING INDEX (city_id=?)`
- `labels.hop_count` (labels-large-n4): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / SEARCH USING COVERING INDEX person_1_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_2_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_3_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_4_city (city_id=?) / SCAN`; hand `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / SCAN / BLOOM FILTER ON p (city_id=?) / SEARCH USING AUTOMATIC COVERING INDEX (city_id=?)`
- `labels.hop_count` (labels-large-n8): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / SEARCH USING COVERING INDEX person_1_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_2_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_3_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_4_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_5_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_6_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_7_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_8_city (city_id=?) / SCAN`; hand `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / SCAN / BLOOM FILTER ON p (city_id=?) / SEARCH USING AUTOMATIC COVERING INDEX (city_id=?)`
- `labels.hop_count` (labels-small-n2): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / SEARCH USING COVERING INDEX person_1_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_2_city (city_id=?) / SCAN`; hand `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / UNION ALL / SCAN / SCAN / BLOOM FILTER ON p (city_id=?) / SEARCH USING AUTOMATIC COVERING INDEX (city_id=?)`
- `labels.hop_count` (labels-small-n4): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / SEARCH USING COVERING INDEX person_1_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_2_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_3_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_4_city (city_id=?) / SCAN`; hand `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / SCAN / BLOOM FILTER ON p (city_id=?) / SEARCH USING AUTOMATIC COVERING INDEX (city_id=?)`
- `labels.hop_count` (labels-small-n8): compiled `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / SEARCH USING COVERING INDEX person_1_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_2_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_3_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_4_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_5_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_6_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_7_city (city_id=?) / UNION ALL / SCAN / SEARCH USING COVERING INDEX person_8_city (city_id=?) / SCAN`; hand `CO-ROUTINE / COMPOUND QUERY / LEFT-MOST SUBQUERY / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / UNION ALL / SCAN / SCAN / BLOOM FILTER ON p (city_id=?) / SEARCH USING AUTOMATIC COVERING INDEX (city_id=?)`
- `ldbc.friends_of_friends` (ldbc-large): compiled `SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR GROUP BY`; hand `SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR DISTINCT`
- `ldbc.reach2` (ldbc-large): compiled `CO-ROUTINE / MERGE (UNION) / LEFT / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR LAST TERM OF ORDER BY / RIGHT / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR LAST TERM OF ORDER BY / SCAN`; hand `CO-ROUTINE / MERGE (UNION) / LEFT / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR ORDER BY / RIGHT / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR ORDER BY / SCAN`
- `ldbc.friends_of_friends` (ldbc-small): compiled `SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR GROUP BY`; hand `SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR DISTINCT`
- `ldbc.reach2` (ldbc-small): compiled `CO-ROUTINE / MERGE (UNION) / LEFT / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR LAST TERM OF ORDER BY / RIGHT / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR LAST TERM OF ORDER BY / SCAN`; hand `CO-ROUTINE / MERGE (UNION) / LEFT / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR ORDER BY / RIGHT / SEARCH USING INDEX knows_a (a=?) / SEARCH USING INDEX knows_a (a=?) / USE TEMP B-TREE FOR ORDER BY / SCAN`

</details>
<!-- results:end -->

## Plan differences and their reasons

Every pair whose plan differs from the hand-written one falls under one of these.

| difference | pairs | reason or issue |
|---|---|---|
| a `GROUP BY` with a null test before each sort key in place of `DISTINCT ... ORDER BY`, and a `UNION` that carries the start node's key next to the end node | `ldbc.friends_of_friends`, `agent.friends_of_friends`, `ldbc.reach2` | Cypher puts nulls last in ascending order, which SQLite's own rewrite of `DISTINCT` does not keep; the `UNION` branches carry the column that the filter fixes. Within R3 and R4, with more VM steps than by hand (above) |
| a bounded variable-length path expanded into one branch per length, against a recursive CTE by hand, and an undirected hop as two directions | `var.cycle`, `var.undirected`, `agent.thread_after`, `own.s14`, `dir.two_hop` | more pages on these small fixtures, but the time is within R3 or lower than by hand (0.47 to 1.01 for the three over R5 in the latest run). Kept: a recursive CTE would have to carry the relationships of each path to keep Cypher's rule that a path uses a relationship once, which is a new renderer form, not a small change. I would leave the form until a fixture with long paths shows a time cost |
| the outer projection, carried columns, and node joins of the first run | the rest | fixed in [#115](https://github.com/humemai/humemdb/issues/115): what remains is aliases and the order of joins, with no extra scan |

## What this changes

- R1 holds: compile alone stays under its limit. End to end it is not small next to a query of a few microseconds (the timed study below, cold), which is why the `Database` API caches compiled programs ([#131](https://github.com/humemai/humemdb/issues/131), built in [#136](https://github.com/humemai/humemdb/pull/136)). The end-to-end run with a warm cache is the next measurement.
- The renderer changes of [#115](https://github.com/humemai/humemdb/issues/115) hold R3's geometric mean on the counters and on CI times. R3 (at most 1.25 times per pair, 1.10 geometric mean) is the speed gate of the first release (M2), decided on 2026-11-30, and the timed study below checks it.
- The mapping decision of 2026-11-30 (one label may be on several tables, read as `UNION ALL`) stands. Its documentation should say that each extra table adds one probe per lookup.
- The hand-written SQL arm of the graph lane `l2` in the [benchmark plan](benchmark-plan.md) can reuse the TPC-H and LDBC shaped pairs of `bench/overhead`.

## Open decisions

| decision | recommendation |
|---|---|
| Keep the `UNION` form of `count(DISTINCT)` and the `GROUP BY` form of `DISTINCT ... ORDER BY`, which trade a fixed 88 to 97 KiB of memory for up to 2.1 times the VM steps? | Yes while R3 holds; if the timed study puts `ldbc.reach2` over 1.25, go back to `count(DISTINCT)` and widen R4's slack by the fixed cost of a temporary B-tree |

Decided in [#115](https://github.com/humemai/humemdb/issues/115): grouping by a node property stays grouping by that property, since the key changes the answer when the property is not unique (`tpch.by_region`).

## Timed study

The kit is [`bench/overhead/study.sh`](../../bench/overhead/study.sh) for one Tower compare lane. It runs once the renderer changes of [#115](https://github.com/humemai/humemdb/issues/115) are merged. Written before any timed run:

- Repetitions follow the size of the claim: a ratio of 2 or more needs 3 repetitions per arm, 1.3 to 2 needs at least 5, and under 1.3 at least 10. The limits of R3 (1.25 and 1.10) are under 1.3, so the study runs 10 repetitions, each a fresh process per part, parts in a rotated order. That is about two hours on the mini (an estimate from the CI run times).
- Each repetition gives one median per side and pair. The figure that decides is the ratio of the medians over the 10 repetitions, with a bootstrap 95% interval and the two-sided Mann-Whitney U p-value (`report.py --study`). A pair crosses R3 only when the whole interval is above the limit; when the interval contains the limit, the verdict is gray and stays gray (no rerun, unless one confirmatory rerun is declared in the issue before the study starts).
- A/A arm: the hand-written SQL on both sides for the large TPC-H and LDBC parts in every repetition (`--aa 1`). If an A/A interval does not contain 1, the study is invalid and reports nothing.
- The run is valid only if the lane's `Cpus_allowed_list` (written to `host.txt`) is the lane's own cores, and the throttle counters of the host did not grow during the run.
- Changing a limit after seeing the data makes a new study.
- Owner rule of 2026-12-01 ([comment on #96](https://github.com/humemai/humemdb/issues/96#issuecomment-7281988937)): query latency means query in, results out, end to end, and the study reports that first. The harness times each side end to end (compile for the compiled side, prepare and bind, step every row and turn it into owned values) with the parts timed inside the same run, and `report.py --study` prints the end-to-end ratios first, then the parts beside them (results = the end-to-end step minus the step alone), then the execution ratio that R3 decides on, then the peak RSS of each part's process and the load time and file size of each workload. Routing and the DuckDB copy are not on this path (SQLite only), so they have no part here. The rules R1 to R5 and their limits are unchanged; the end-to-end figures are reported, not judged.
- Warm arm ([#131](https://github.com/humemai/humemdb/issues/131)), written on 2026-12-01 before its first timed run. In every repetition, after the A/A arm, every part runs again with `--warm 1` (`warm-N`): the same pairs and workloads in the same order, end to end only. The compiled side is one `cypher()` call on a connection of `Database::open_with` over the same file, with the workload's mapping declared so that it compiles the same SQL as the cold arm, after one untimed call per statement that fills the cache of compiled programs. The call includes what the API adds around the program: its savepoint, the mapping version, the cache lookup, `prepare_cached`, and the rows as `humemdb` values. The hand-written side is the cold arm's, unchanged, and the two sides are interleaved as in the cold arm within half the budget; both read the file in WAL mode, which `Database` sets. The harness records the cache's hits and misses around the timed calls and fails if a timed call does not hit, and a pair counts only when the cold arm compared it and its rows match. What it is compared against: the hand-written side end to end in the same arm (the ratio of the medians over the repetitions, with the same bootstrap 95% interval and Mann-Whitney p), shown beside the cold ratio of the same pair, and read against R3's limit for the pair (1.25, or 20 µs more when the hand-written median is under 50 µs) and the geometric mean of the large TPC-H and LDBC pairs against 1.10, within, gray, or over as for R3. This is a measurement, not a gate: R1 to R5 and their limits are unchanged, and R3 is still decided on execution alone. The cold arm and the A/A arm run as in the run of 2026-12-01, so their figures stay comparable with it.
- The lane and its cores are chosen when the study is queued. A laptop compare lane has two cores; the harness runs on one thread, so the second core takes the system's noise. `host.txt` records the lane, turbo and governor, and the throttle counters of the lane's cores at the start and the end.

### Run of 2026-12-01 on the laptop

The study ran on the laptop's compare lane `compare1` (two efficiency cores) at commit `cc55efb6f9`, with 10 repetitions and 10 A/A repetitions, twice: first beside a DuckDB study on the other compare lane (raw outputs in [`experiments/overhead/results/timed-laptop-20261201`](experiments/overhead/results/timed-laptop-20261201/), not valid), then alone (raw outputs in [`experiments/overhead/results/timed-laptop-20261201-r2`](experiments/overhead/results/timed-laptop-20261201-r2/)). Each folder holds the study's files as written, the lane's evidence and samples, and the per-process samples of the lane's sidecar packed as `sc.tar.gz`. Local paths in them are shortened to `$OUT`, `$CHECKOUT`, `$CARGO_TARGET_DIR`, and `~/`. Everything between the markers below is generated by `report.py --timed`.

How to read it:

- The end-to-end figures are cold. The harness calls `compile` on every call, and this path has no cache of compiled programs, so for a query that SQLite answers in a few microseconds, compile is most of the latency. A warm run through the cache of the `Database` API ([#131](https://github.com/humemai/humemdb/issues/131), built in [#136](https://github.com/humemai/humemdb/pull/136)) is the next measurement; it is not in this run.
- R3 decides on execution alone, read with the host conditions in the first lines below. The second run is the one generated below: it ran alone on the host, its throttle counters did not grow, and it is valid. In the first run the throttle counters grew while a DuckDB study ran on the other lane, so that run decides nothing; its execution-alone geometric mean was 1.069 (1.056 to 1.081), close to the second run's.
- `ldbc.reach2` reads gray, not over, so the open decision above keeps its recommendation.

<!-- study:begin -->
Generated by `report.py --timed results/timed-laptop-20261201-r2`: 10 repetitions of 7 parts and 10 A/A repetitions, commit cc55efb6f9, SQLite 3.54.1, release build, budget 1000 ms per pair, on Intel(R) Core(TM) Ultra X9 388H.

Host: lane `compare1`, cores 6-7 (`Cpus_allowed_list` 6-7), governor `powersave`, turbo on, 2026-11-30T17:26:34Z to 2026-11-30T17:54:55Z (28 min). Package temperature 49 °C at the start and 61 °C at the end. Beside it on the host: nothing. Throttle counters of the lane's cores during the run: cpu6: core +0 events (+0.0 s), package +0 events (+0.0 s); cpu7: core +0 events (+0.0 s), package +0 events (+0.0 s).

Validity by the rule written before the run: the cores are the lane's own, yes; the throttle counters did not grow, yes. The run is valid.

- End to end and cold (every call compiles; this path has no cache of compiled programs): for the 66 pairs whose hand-written end-to-end median is under 50 µs, the compiled side takes 4.4 to 18.0 times as long (median 7.7), and compile alone is 25.1 to 397.9 µs of it (median per pair).
- Execution alone (R3): the geometric mean over the 16 large TPC-H and LDBC pairs is 1.064 (bootstrap 95% 1.053 to 1.081, limit 1.10), within. Large pairs whose ratio of medians is over 1.25: `ldbc.friends_of_friends` 1.302 (95% 1.206 to 1.369, limit 1.250, gray).
- A/A arm (hand-written SQL on both sides, large TPC-H and LDBC, end to end and execution): 32 of 32 intervals contain 1.

End to end, query in and results out, cold (compile, prepare and bind, step, rows to owned values):

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 127.3 | 14.6 | 8.730 | 8.647 to 8.776 | 0.000183 |
| agent-corpus/agent | agent.count_per_topic | 10 | 101.5 | 14.3 | 7.112 | 7.064 to 7.137 | 0.000183 |
| agent-corpus/agent | agent.default_role | 10 | 57.0 | 8.0 | 7.161 | 7.095 to 7.200 | 0.000183 |
| agent-corpus/agent | agent.friends_of_friends | 10 | 209.7 | 27.0 | 7.778 | 7.722 to 7.823 | 0.000183 |
| agent-corpus/agent | agent.importance_bucket | 10 | 77.2 | 8.8 | 8.783 | 8.739 to 8.880 | 0.000183 |
| agent-corpus/agent | agent.important | 10 | 66.8 | 7.9 | 8.431 | 8.325 to 8.543 | 0.000182 |
| agent-corpus/agent | agent.last_messages | 10 | 102.8 | 14.1 | 7.296 | 7.240 to 7.360 | 0.000183 |
| agent-corpus/agent | agent.mentions_between | 10 | 202.2 | 56.5 | 3.577 | 3.551 to 3.600 | 0.000182 |
| agent-corpus/agent | agent.people_on_topic | 10 | 125.5 | 24.0 | 5.222 | 5.168 to 5.245 | 0.000182 |
| agent-corpus/agent | agent.preferences | 10 | 97.0 | 11.8 | 8.244 | 8.141 to 8.324 | 0.000183 |
| agent-corpus/agent | agent.recall_topic | 10 | 160.0 | 29.4 | 5.433 | 5.403 to 5.446 | 0.000183 |
| agent-corpus/agent | agent.recent_memories | 10 | 109.1 | 14.6 | 7.490 | 7.452 to 7.571 | 0.000183 |
| agent-corpus/agent | agent.search_text | 10 | 67.8 | 8.2 | 8.281 | 8.244 to 8.381 | 0.000181 |
| agent-corpus/agent | agent.thread_after | 10 | 560.6 | 41.8 | 13.424 | 13.407 to 13.471 | 0.000183 |
| agent-corpus/agent | agent.topics_without_memories | 10 | 94.5 | 10.7 | 8.860 | 8.789 to 8.913 | 0.000183 |
| agent-corpus/agent | agent.who_do_i_know | 10 | 100.0 | 11.9 | 8.389 | 8.315 to 8.421 | 0.000182 |
| graph-ab/memory0 | own.s12 | 10 | 142.2 | 12.4 | 11.470 | 11.387 to 11.577 | 0.000183 |
| graph-ab/memory0 | own.s13 | 10 | 153.9 | 15.8 | 9.710 | 9.634 to 9.790 | 0.000183 |
| graph-ab/memory0 | own.s14 | 10 | 355.0 | 46.4 | 7.650 | 7.585 to 7.697 | 0.000183 |
| graph-ab/memory0 | own.used | 10 | 96.8 | 7.8 | 12.424 | 12.286 to 12.539 | 0.000182 |
| graph-ab/toy | agg.empty | 10 | 78.2 | 8.5 | 9.243 | 9.062 to 9.294 | 0.000183 |
| graph-ab/toy | dir.selfloop | 10 | 126.1 | 9.3 | 13.606 | 13.416 to 13.703 | 0.000183 |
| graph-ab/toy | dir.two_hop | 10 | 301.9 | 46.8 | 6.457 | 6.414 to 6.514 | 0.000183 |
| graph-ab/toy | null.in | 10 | 51.1 | 6.7 | 7.589 | 7.565 to 7.687 | 0.000183 |
| graph-ab/toy | null.literals | 10 | 27.6 | 1.5 | 18.037 | 17.816 to 18.185 | 0.000182 |
| graph-ab/toy | null.neq | 10 | 44.6 | 5.9 | 7.520 | 7.445 to 7.618 | 0.000183 |
| graph-ab/toy | null.order | 10 | 47.8 | 7.2 | 6.600 | 6.554 to 6.658 | 0.000183 |
| graph-ab/toy | opt.count | 10 | 117.9 | 11.5 | 10.253 | 10.174 to 10.338 | 0.000183 |
| graph-ab/toy | opt.where | 10 | 117.5 | 9.6 | 12.253 | 12.174 to 12.440 | 0.000183 |
| graph-ab/toy | opt.whole | 10 | 136.0 | 19.7 | 6.889 | 6.826 to 6.959 | 0.000183 |
| graph-ab/toy | param.list | 10 | 51.5 | 10.4 | 4.942 | 4.864 to 5.007 | 0.000182 |
| graph-ab/toy | param.quote | 10 | 42.6 | 6.0 | 7.125 | 7.070 to 7.188 | 0.000183 |
| graph-ab/toy | str.contains | 10 | 46.4 | 6.6 | 7.031 | 6.914 to 7.077 | 0.000183 |
| graph-ab/toy | type.int_string | 10 | 46.5 | 5.2 | 9.018 | 8.990 to 9.074 | 0.000182 |
| graph-ab/toy | uniq.comma | 10 | 99.6 | 8.4 | 11.812 | 11.737 to 11.852 | 0.000183 |
| graph-ab/toy | uniq.nodes_repeat | 10 | 117.0 | 11.3 | 10.349 | 10.289 to 10.443 | 0.000183 |
| graph-ab/toy | uniq.one_pattern | 10 | 121.0 | 11.1 | 10.947 | 10.870 to 11.075 | 0.000183 |
| graph-ab/toy | uniq.two_clauses | 10 | 97.6 | 6.8 | 14.280 | 14.220 to 14.400 | 0.000183 |
| graph-ab/toy | var.cycle | 10 | 202.9 | 33.8 | 5.996 | 5.971 to 6.031 | 0.000183 |
| graph-ab/toy | var.undirected | 10 | 337.7 | 54.4 | 6.211 | 6.185 to 6.275 | 0.000183 |
| graph-ab/toy | var.zero | 10 | 93.1 | 6.9 | 13.578 | 13.479 to 13.763 | 0.000183 |
| labels-large-n1 | labels.filter_count | 10 | 4,810.1 | 4,731.2 | 1.017 | 0.972 to 1.032 | 0.0757 |
| labels-large-n1 | labels.hop_count | 10 | 141.9 | 79.4 | 1.787 | 1.774 to 1.792 | 0.000183 |
| labels-large-n1 | labels.point | 10 | 43.2 | 5.6 | 7.715 | 7.652 to 7.860 | 0.000182 |
| labels-large-n1 | labels.top10 | 10 | 7,356.1 | 7,322.4 | 1.005 | 0.991 to 1.053 | 0.345 |
| labels-large-n2 | labels.filter_count | 10 | 5,456.7 | 5,521.3 | 0.988 | 0.970 to 1.013 | 0.212 |
| labels-large-n2 | labels.hop_count | 10 | 502.6 | 93,777 | 0.005 | 0.005 to 0.006 | 0.000183 |
| labels-large-n2 | labels.point | 10 | 50.1 | 9.1 | 5.530 | 5.472 to 5.579 | 0.000183 |
| labels-large-n2 | labels.top10 | 10 | 7,474.0 | 7,274.9 | 1.027 | 1.006 to 1.038 | 0.0058 |
| labels-large-n4 | labels.filter_count | 10 | 5,480.7 | 5,401.1 | 1.015 | 0.982 to 1.028 | 0.623 |
| labels-large-n4 | labels.hop_count | 10 | 518.8 | 95,137 | 0.005 | 0.005 to 0.006 | 0.000183 |
| labels-large-n4 | labels.point | 10 | 61.8 | 11.5 | 5.373 | 5.331 to 5.430 | 0.000183 |
| labels-large-n4 | labels.top10 | 10 | 7,735.8 | 7,481.5 | 1.034 | 1.013 to 1.050 | 0.00171 |
| labels-large-n8 | labels.filter_count | 10 | 5,428.3 | 5,500.0 | 0.987 | 0.968 to 1.008 | 0.345 |
| labels-large-n8 | labels.hop_count | 10 | 648.7 | 94,126 | 0.007 | 0.006 to 0.008 | 0.000183 |
| labels-large-n8 | labels.point | 10 | 87.5 | 18.8 | 4.661 | 4.626 to 4.680 | 0.000183 |
| labels-large-n8 | labels.top10 | 10 | 7,906.7 | 7,668.9 | 1.031 | 1.021 to 1.050 | 0.000183 |
| labels-small-n1 | labels.filter_count | 10 | 459.5 | 419.1 | 1.096 | 1.089 to 1.105 | 0.000183 |
| labels-small-n1 | labels.hop_count | 10 | 78.6 | 16.8 | 4.668 | 4.650 to 4.708 | 0.000183 |
| labels-small-n1 | labels.point | 10 | 42.6 | 5.6 | 7.658 | 7.629 to 7.733 | 0.000183 |
| labels-small-n1 | labels.top10 | 10 | 773.0 | 704.8 | 1.097 | 1.094 to 1.103 | 0.000183 |
| labels-small-n2 | labels.filter_count | 10 | 535.0 | 504.7 | 1.060 | 1.048 to 1.071 | 0.000183 |
| labels-small-n2 | labels.hop_count | 10 | 151.2 | 7,696.2 | 0.020 | 0.020 to 0.020 | 0.000183 |
| labels-small-n2 | labels.point | 10 | 50.0 | 9.0 | 5.522 | 5.475 to 5.607 | 0.000183 |
| labels-small-n2 | labels.top10 | 10 | 809.6 | 732.3 | 1.105 | 1.100 to 1.109 | 0.000183 |
| labels-small-n4 | labels.filter_count | 10 | 546.6 | 506.6 | 1.079 | 1.068 to 1.090 | 0.000183 |
| labels-small-n4 | labels.hop_count | 10 | 186.9 | 7,689.3 | 0.024 | 0.024 to 0.025 | 0.000183 |
| labels-small-n4 | labels.point | 10 | 62.1 | 11.5 | 5.406 | 5.292 to 5.461 | 0.000183 |
| labels-small-n4 | labels.top10 | 10 | 885.7 | 791.6 | 1.119 | 1.115 to 1.122 | 0.000183 |
| labels-small-n8 | labels.filter_count | 10 | 564.0 | 512.9 | 1.100 | 1.094 to 1.113 | 0.000183 |
| labels-small-n8 | labels.hop_count | 10 | 260.8 | 7,628.6 | 0.034 | 0.034 to 0.034 | 0.000183 |
| labels-small-n8 | labels.point | 10 | 87.1 | 18.8 | 4.640 | 4.606 to 4.718 | 0.000183 |
| labels-small-n8 | labels.top10 | 10 | 1,037.1 | 912.3 | 1.137 | 1.131 to 1.144 | 0.000183 |
| ldbc-large | ldbc.fans | 10 | 151.8 | 26.4 | 5.756 | 5.732 to 5.786 | 0.000183 |
| ldbc-large | ldbc.friend_post_tags | 10 | 625.5 | 382.9 | 1.634 | 1.629 to 1.640 | 0.000183 |
| ldbc-large | ldbc.friends | 10 | 201.1 | 37.3 | 5.389 | 5.371 to 5.417 | 0.000183 |
| ldbc-large | ldbc.friends_of_friends | 10 | 241.3 | 84.9 | 2.841 | 2.826 to 2.856 | 0.000183 |
| ldbc-large | ldbc.long_posts | 10 | 2,991.0 | 2,931.7 | 1.020 | 1.011 to 1.032 | 0.00283 |
| ldbc-large | ldbc.profile | 10 | 98.9 | 8.9 | 11.140 | 11.065 to 11.232 | 0.000183 |
| ldbc-large | ldbc.reach2 | 10 | 234.8 | 84.4 | 2.781 | 2.769 to 2.800 | 0.000183 |
| ldbc-large | ldbc.recent_posts | 10 | 106.4 | 15.2 | 7.005 | 6.987 to 7.050 | 0.000183 |
| ldbc-small | ldbc.fans | 10 | 153.8 | 27.6 | 5.564 | 5.537 to 5.591 | 0.000183 |
| ldbc-small | ldbc.friend_post_tags | 10 | 298.5 | 104.4 | 2.858 | 2.845 to 2.861 | 0.000183 |
| ldbc-small | ldbc.friends | 10 | 190.7 | 30.5 | 6.243 | 6.230 to 6.321 | 0.000183 |
| ldbc-small | ldbc.friends_of_friends | 10 | 174.5 | 35.8 | 4.870 | 4.845 to 4.896 | 0.000183 |
| ldbc-small | ldbc.long_posts | 10 | 286.5 | 245.3 | 1.168 | 1.162 to 1.175 | 0.000183 |
| ldbc-small | ldbc.profile | 10 | 98.9 | 8.8 | 11.176 | 11.068 to 11.259 | 0.000183 |
| ldbc-small | ldbc.reach2 | 10 | 174.6 | 39.2 | 4.449 | 4.435 to 4.457 | 0.000183 |
| ldbc-small | ldbc.recent_posts | 10 | 105.3 | 14.0 | 7.505 | 7.451 to 7.526 | 0.000183 |
| tpch-large | tpch.by_nation | 10 | 17,925 | 16,651 | 1.077 | 1.054 to 1.108 | 0.000183 |
| tpch-large | tpch.by_region | 10 | 2,498.8 | 1,900.4 | 1.315 | 1.235 to 1.443 | 0.000183 |
| tpch-large | tpch.orders_of | 10 | 94.2 | 9.2 | 10.224 | 10.134 to 10.277 | 0.000183 |
| tpch-large | tpch.orders_with_part | 10 | 138.4 | 23.6 | 5.851 | 5.823 to 5.893 | 0.000182 |
| tpch-large | tpch.point | 10 | 53.7 | 5.9 | 9.131 | 9.067 to 9.237 | 0.000183 |
| tpch-large | tpch.revenue_of | 10 | 129.8 | 13.4 | 9.667 | 9.611 to 9.712 | 0.000183 |
| tpch-large | tpch.segment_scan | 10 | 630.4 | 579.9 | 1.087 | 1.083 to 1.094 | 0.000183 |
| tpch-large | tpch.top_orders | 10 | 6,194.9 | 6,120.7 | 1.012 | 0.967 to 1.034 | 0.85 |
| tpch-small | tpch.by_nation | 10 | 1,684.1 | 1,406.7 | 1.197 | 1.190 to 1.201 | 0.000183 |
| tpch-small | tpch.by_region | 10 | 339.9 | 187.9 | 1.809 | 1.750 to 1.818 | 0.000183 |
| tpch-small | tpch.orders_of | 10 | 94.0 | 9.8 | 9.624 | 9.552 to 9.691 | 0.000183 |
| tpch-small | tpch.orders_with_part | 10 | 136.5 | 21.9 | 6.219 | 6.181 to 6.249 | 0.000183 |
| tpch-small | tpch.point | 10 | 53.7 | 5.9 | 9.148 | 9.043 to 9.191 | 0.000183 |
| tpch-small | tpch.revenue_of | 10 | 130.4 | 14.3 | 9.128 | 9.026 to 9.153 | 0.000183 |
| tpch-small | tpch.segment_scan | 10 | 115.5 | 63.8 | 1.809 | 1.799 to 1.813 | 0.000183 |
| tpch-small | tpch.top_orders | 10 | 616.7 | 572.5 | 1.077 | 1.075 to 1.082 | 0.000183 |

Its parts, µs, median over the repetitions (results = end-to-end step and results minus step alone; routing and the DuckDB copy are not on this path); pages = warm page reads:

| workload | pair | c compile | c prepare | c execute | c results | h prepare | h execute | h results | c pages | h pages |
|---|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 100.5 | 17.1 | 4.1 | 5.5 | 7.8 | 4.2 | 2.4 | 4 | 4 |
| agent-corpus/agent | agent.count_per_topic | 79.6 | 12.0 | 5.0 | 5.3 | 7.3 | 4.9 | 1.9 | 3 | 4 |
| agent-corpus/agent | agent.default_role | 43.7 | 6.0 | 3.8 | 3.4 | 2.9 | 3.8 | 1.3 | 2 | 2 |
| agent-corpus/agent | agent.friends_of_friends | 163.5 | 34.3 | 4.6 | 7.1 | 19.4 | 4.5 | 2.9 | 8 | 8 |
| agent-corpus/agent | agent.importance_bucket | 62.5 | 7.1 | 3.9 | 3.7 | 3.5 | 3.8 | 1.4 | 2 | 2 |
| agent-corpus/agent | agent.important | 53.5 | 6.4 | 3.6 | 3.3 | 3.1 | 3.6 | 1.2 | 2 | 2 |
| agent-corpus/agent | agent.last_messages | 79.8 | 12.6 | 5.2 | 5.2 | 7.2 | 5.2 | 1.6 | 4 | 4 |
| agent-corpus/agent | agent.mentions_between | 135.8 | 55.6 | 4.6 | 6.2 | 49.0 | 4.6 | 2.7 | 9 | 9 |
| agent-corpus/agent | agent.people_on_topic | 98.6 | 16.5 | 4.9 | 5.6 | 16.9 | 4.9 | 2.0 | 6 | 7 |
| agent-corpus/agent | agent.preferences | 77.5 | 11.5 | 3.8 | 4.2 | 6.6 | 3.8 | 1.4 | 4 | 4 |
| agent-corpus/agent | agent.recall_topic | 120.4 | 29.0 | 4.6 | 5.5 | 22.5 | 4.6 | 2.2 | 7 | 7 |
| agent-corpus/agent | agent.recent_memories | 85.5 | 12.8 | 5.5 | 5.2 | 7.2 | 5.5 | 1.8 | 4 | 4 |
| agent-corpus/agent | agent.search_text | 54.2 | 7.0 | 3.5 | 3.2 | 3.5 | 3.5 | 1.1 | 2 | 2 |
| agent-corpus/agent | agent.thread_after | 397.9 | 144.3 | 7.3 | 10.5 | 24.5 | 8.0 | 9.1 | 33 | 8 |
| agent-corpus/agent | agent.topics_without_memories | 77.1 | 10.5 | 3.3 | 3.6 | 5.6 | 3.7 | 1.2 | 6 | 12 |
| agent-corpus/agent | agent.who_do_i_know | 80.1 | 11.7 | 3.8 | 4.3 | 6.7 | 3.8 | 1.4 | 4 | 4 |
| graph-ab/memory0 | own.s12 | 119.3 | 13.9 | 3.9 | 5.1 | 6.8 | 3.8 | 1.6 | 4 | 4 |
| graph-ab/memory0 | own.s13 | 122.6 | 19.6 | 5.4 | 6.5 | 9.4 | 4.2 | 2.1 | 7 | 7 |
| graph-ab/memory0 | own.s14 | 236.2 | 109.2 | 4.4 | 5.3 | 35.8 | 5.0 | 5.4 | 21 | 6 |
| graph-ab/memory0 | own.used | 81.8 | 8.8 | 3.0 | 3.3 | 3.7 | 3.0 | 1.0 | 3 | 3 |
| graph-ab/toy | agg.empty | 63.1 | 8.9 | 3.1 | 3.2 | 4.3 | 3.0 | 1.1 | 2 | 2 |
| graph-ab/toy | dir.selfloop | 106.6 | 12.2 | 3.4 | 3.8 | 4.7 | 3.4 | 1.2 | 5 | 5 |
| graph-ab/toy | dir.two_hop | 244.1 | 45.1 | 6.1 | 6.3 | 37.3 | 5.9 | 3.4 | 17 | 17 |
| graph-ab/toy | null.in | 39.7 | 5.4 | 3.3 | 2.7 | 2.4 | 3.3 | 1.0 | 2 | 2 |
| graph-ab/toy | null.literals | 25.1 | 2.1 | 0.1 | 0.3 | 1.3 | 0.1 | 0.1 | 0 | 0 |
| graph-ab/toy | null.neq | 34.3 | 4.9 | 3.1 | 2.4 | 2.0 | 3.0 | 0.9 | 2 | 2 |
| graph-ab/toy | null.order | 36.0 | 5.2 | 3.9 | 2.8 | 2.3 | 3.9 | 1.0 | 2 | 2 |
| graph-ab/toy | opt.count | 95.5 | 13.0 | 4.7 | 4.7 | 5.4 | 4.6 | 1.5 | 3 | 3 |
| graph-ab/toy | opt.where | 98.0 | 11.3 | 4.1 | 4.0 | 4.3 | 4.0 | 1.3 | 4 | 4 |
| graph-ab/toy | opt.whole | 107.4 | 14.7 | 8.0 | 5.8 | 9.6 | 8.0 | 2.0 | 4 | 5 |
| graph-ab/toy | param.list | 35.5 | 7.0 | 5.1 | 4.0 | 4.1 | 5.1 | 1.3 | 2 | 2 |
| graph-ab/toy | param.quote | 32.2 | 5.1 | 3.0 | 2.3 | 2.2 | 2.9 | 0.8 | 2 | 2 |
| graph-ab/toy | str.contains | 34.9 | 5.7 | 3.1 | 2.6 | 2.6 | 3.1 | 1.0 | 2 | 2 |
| graph-ab/toy | type.int_string | 35.7 | 5.7 | 2.9 | 2.3 | 1.8 | 2.7 | 0.6 | 2 | 1 |
| graph-ab/toy | uniq.comma | 83.5 | 8.3 | 4.3 | 3.4 | 3.1 | 4.3 | 1.0 | 3 | 3 |
| graph-ab/toy | uniq.nodes_repeat | 97.1 | 10.7 | 5.2 | 4.0 | 4.7 | 5.1 | 1.5 | 4 | 4 |
| graph-ab/toy | uniq.one_pattern | 101.3 | 10.7 | 5.0 | 3.9 | 4.7 | 5.0 | 1.3 | 4 | 4 |
| graph-ab/toy | uniq.two_clauses | 83.0 | 7.9 | 3.4 | 3.2 | 2.5 | 3.4 | 0.9 | 3 | 3 |
| graph-ab/toy | var.cycle | 161.1 | 30.3 | 5.9 | 5.2 | 17.4 | 10.0 | 6.1 | 13 | 15 |
| graph-ab/toy | var.undirected | 265.0 | 59.0 | 6.4 | 7.3 | 31.1 | 12.8 | 10.3 | 21 | 3 |
| graph-ab/toy | var.zero | 74.8 | 11.7 | 3.0 | 3.6 | 3.1 | 2.9 | 0.9 | 4 | 2 |
| labels-large-n1 | labels.filter_count | 50.9 | 8.8 | 5,497.9 | -360.7 | 4.8 | 5,493.6 | -359.8 | 954 | 954 |
| labels-large-n1 | labels.hop_count | 55.8 | 8.3 | 77.7 | 1.3 | 4.6 | 78.7 | -1.2 | 16 | 16 |
| labels-large-n1 | labels.point | 33.4 | 4.4 | 3.0 | 2.4 | 1.8 | 2.9 | 0.8 | 4 | 4 |
| labels-large-n1 | labels.top10 | 69.5 | 11.1 | 7,872.0 | -299.3 | 5.9 | 7,691.4 | -363.0 | 954 | 954 |
| labels-large-n2 | labels.filter_count | 56.0 | 10.9 | 5,549.2 | -149.9 | 9.8 | 5,621.6 | -164.7 | 957 | 957 |
| labels-large-n2 | labels.hop_count | 176.4 | 52.7 | 256.0 | -0.8 | 24.9 | 93,990 | -136.4 | 18 | 958 |
| labels-large-n2 | labels.point | 38.6 | 5.9 | 3.1 | 2.6 | 5.0 | 3.1 | 1.0 | 7 | 7 |
| labels-large-n2 | labels.top10 | 76.9 | 15.2 | 7,652.4 | -287.6 | 13.4 | 7,522.3 | -214.4 | 957 | 957 |
| labels-large-n4 | labels.filter_count | 65.5 | 12.8 | 5,979.5 | -548.9 | 12.7 | 6,125.4 | -575.5 | 957 | 957 |
| labels-large-n4 | labels.hop_count | 207.3 | 63.0 | 259.9 | -11.6 | 26.7 | 95,193 | -230.3 | 24 | 958 |
| labels-large-n4 | labels.point | 47.9 | 8.1 | 3.3 | 2.6 | 7.1 | 3.4 | 1.0 | 9 | 9 |
| labels-large-n4 | labels.top10 | 93.6 | 21.8 | 8,014.7 | -304.3 | 19.6 | 7,791.6 | -287.7 | 957 | 957 |
| labels-large-n8 | labels.filter_count | 86.4 | 16.9 | 6,101.8 | -494.1 | 20.1 | 6,311.8 | -445.1 | 961 | 961 |
| labels-large-n8 | labels.hop_count | 296.7 | 78.9 | 279.4 | 7.8 | 34.7 | 94,480 | -202.0 | 36 | 962 |
| labels-large-n8 | labels.point | 67.4 | 13.5 | 4.0 | 2.6 | 13.8 | 4.0 | 1.0 | 17 | 17 |
| labels-large-n8 | labels.top10 | 121.9 | 40.4 | 8,183.0 | -425.4 | 35.8 | 8,043.3 | -437.4 | 961 | 961 |
| labels-small-n1 | labels.filter_count | 36.6 | 5.3 | 496.5 | -73.1 | 2.6 | 496.6 | -72.6 | 89 | 89 |
| labels-small-n1 | labels.hop_count | 55.4 | 8.2 | 12.6 | 2.5 | 4.6 | 12.6 | 0.1 | 5 | 5 |
| labels-small-n1 | labels.point | 33.0 | 4.4 | 2.9 | 2.3 | 1.8 | 2.9 | 0.8 | 3 | 3 |
| labels-small-n1 | labels.top10 | 51.1 | 7.1 | 774.5 | -51.4 | 3.5 | 759.4 | -50.7 | 89 | 89 |
| labels-small-n2 | labels.filter_count | 41.6 | 7.2 | 578.9 | -81.3 | 6.3 | 609.6 | -104.8 | 91 | 91 |
| labels-small-n2 | labels.hop_count | 97.7 | 21.0 | 29.8 | 3.0 | 18.0 | 7,726.7 | -43.2 | 8 | 92 |
| labels-small-n2 | labels.point | 38.6 | 5.9 | 3.0 | 2.5 | 5.0 | 3.1 | 1.0 | 5 | 5 |
| labels-small-n2 | labels.top10 | 59.7 | 11.0 | 789.9 | -49.5 | 9.1 | 772.3 | -46.8 | 91 | 91 |
| labels-small-n4 | labels.filter_count | 49.7 | 8.9 | 533.0 | -16.7 | 8.6 | 561.9 | -25.6 | 93 | 93 |
| labels-small-n4 | labels.hop_count | 124.2 | 26.3 | 33.2 | 2.8 | 20.6 | 7,701.8 | -21.8 | 13 | 94 |
| labels-small-n4 | labels.point | 48.2 | 8.1 | 3.3 | 2.6 | 7.1 | 3.3 | 1.0 | 9 | 9 |
| labels-small-n4 | labels.top10 | 73.1 | 17.0 | 842.5 | -48.0 | 14.7 | 824.7 | -49.1 | 93 | 93 |
| labels-small-n8 | labels.filter_count | 67.5 | 12.6 | 574.6 | -82.0 | 15.0 | 603.0 | -104.2 | 97 | 97 |
| labels-small-n8 | labels.hop_count | 177.4 | 40.3 | 40.6 | 2.6 | 26.2 | 7,656.7 | -26.9 | 25 | 98 |
| labels-small-n8 | labels.point | 67.3 | 13.4 | 3.9 | 2.6 | 13.8 | 3.8 | 1.0 | 17 | 17 |
| labels-small-n8 | labels.top10 | 100.0 | 34.7 | 948.4 | -46.4 | 28.9 | 930.1 | -46.5 | 97 | 97 |
| ldbc-large | ldbc.fans | 113.6 | 15.6 | 15.5 | 7.0 | 8.6 | 15.5 | 2.3 | 88 | 88 |
| ldbc-large | ldbc.friend_post_tags | 175.8 | 32.6 | 386.3 | 33.1 | 21.5 | 339.3 | 23.5 | 1542 | 1542 |
| ldbc-large | ldbc.friends | 147.0 | 23.4 | 19.2 | 11.0 | 12.7 | 18.0 | 6.3 | 110 | 110 |
| ldbc-large | ldbc.friends_of_friends | 126.3 | 19.1 | 78.0 | 17.6 | 9.5 | 59.9 | 16.2 | 407 | 407 |
| ldbc-large | ldbc.long_posts | 47.7 | 8.5 | 3,341.8 | -362.1 | 4.5 | 3,350.7 | -275.6 | 876 | 876 |
| ldbc-large | ldbc.profile | 83.0 | 9.5 | 3.1 | 3.4 | 4.6 | 3.1 | 1.1 | 4 | 4 |
| ldbc-large | ldbc.reach2 | 123.6 | 23.8 | 69.5 | 17.2 | 14.3 | 58.8 | 12.0 | 443 | 443 |
| ldbc-large | ldbc.recent_posts | 81.5 | 10.0 | 9.0 | 6.0 | 4.4 | 8.8 | 1.9 | 35 | 35 |
| ldbc-small | ldbc.fans | 114.0 | 15.7 | 17.0 | 7.0 | 8.6 | 16.9 | 2.2 | 57 | 57 |
| ldbc-small | ldbc.friend_post_tags | 166.5 | 29.0 | 77.8 | 26.3 | 19.2 | 68.8 | 17.8 | 158 | 158 |
| ldbc-small | ldbc.friends | 144.8 | 22.7 | 14.1 | 9.0 | 12.2 | 13.1 | 4.8 | 59 | 59 |
| ldbc-small | ldbc.friends_of_friends | 120.1 | 17.2 | 28.5 | 8.5 | 8.3 | 22.3 | 5.1 | 94 | 94 |
| ldbc-small | ldbc.long_posts | 36.8 | 5.3 | 283.2 | -18.3 | 2.5 | 280.6 | -20.7 | 85 | 85 |
| ldbc-small | ldbc.profile | 82.9 | 9.5 | 3.1 | 3.4 | 4.6 | 3.1 | 1.1 | 4 | 4 |
| ldbc-small | ldbc.reach2 | 117.5 | 21.6 | 29.5 | 7.2 | 12.7 | 24.0 | 3.8 | 107 | 107 |
| ldbc-small | ldbc.recent_posts | 81.6 | 10.0 | 7.8 | 6.0 | 4.4 | 7.6 | 1.9 | 17 | 17 |
| tpch-large | tpch.by_nation | 225.4 | 41.6 | 18,491 | -767.6 | 28.9 | 17,330 | -728.3 | 22676 | 22676 |
| tpch-large | tpch.by_region | 95.7 | 14.6 | 2,511.6 | -146.2 | 9.2 | 2,146.4 | -228.2 | 40 | 40 |
| tpch-large | tpch.orders_of | 76.9 | 8.9 | 4.5 | 4.0 | 3.7 | 4.2 | 1.3 | 19 | 17 |
| tpch-large | tpch.orders_with_part | 105.1 | 12.1 | 14.9 | 6.3 | 6.1 | 14.5 | 3.0 | 126 | 126 |
| tpch-large | tpch.point | 43.1 | 5.1 | 2.9 | 2.6 | 2.0 | 2.9 | 0.9 | 3 | 3 |
| tpch-large | tpch.revenue_of | 106.0 | 12.7 | 6.4 | 4.6 | 5.8 | 6.2 | 1.3 | 30 | 30 |
| tpch-large | tpch.segment_scan | 47.2 | 6.9 | 627.1 | -49.7 | 3.4 | 626.9 | -49.7 | 176 | 176 |
| tpch-large | tpch.top_orders | 70.0 | 11.1 | 6,530.9 | -379.1 | 6.1 | 6,528.8 | -252.3 | 1221 | 1221 |
| tpch-small | tpch.by_nation | 152.1 | 26.5 | 1,566.4 | -58.8 | 17.8 | 1,454.6 | -65.9 | 2298 | 2298 |
| tpch-small | tpch.by_region | 91.3 | 13.6 | 257.1 | -22.9 | 8.2 | 215.6 | -33.2 | 8 | 8 |
| tpch-small | tpch.orders_of | 76.1 | 8.9 | 4.9 | 4.1 | 3.7 | 4.7 | 1.3 | 15 | 14 |
| tpch-small | tpch.orders_with_part | 105.2 | 12.0 | 13.6 | 5.9 | 6.1 | 13.3 | 2.6 | 98 | 98 |
| tpch-small | tpch.point | 43.0 | 5.1 | 2.9 | 2.6 | 2.0 | 2.9 | 0.9 | 3 | 3 |
| tpch-small | tpch.revenue_of | 105.8 | 12.8 | 7.3 | 4.5 | 5.9 | 7.0 | 1.3 | 35 | 35 |
| tpch-small | tpch.segment_scan | 46.0 | 6.7 | 59.2 | 3.6 | 3.3 | 59.1 | 1.5 | 20 | 20 |
| tpch-small | tpch.top_orders | 45.7 | 6.4 | 615.8 | -49.1 | 3.3 | 616.5 | -45.6 | 120 | 120 |

Execution alone, the figure R3 decides on (step every row, prepared statement), with R3's limit as a ratio for the pair and the reading of its interval:

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p | R3 limit | R3 |
|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 4.1 | 4.2 | 0.974 | 0.948 to 0.998 | 0.014 | 5.765 | within |
| agent-corpus/agent | agent.count_per_topic | 10 | 5.0 | 4.9 | 1.016 | 0.994 to 1.024 | 0.121 | 5.088 | within |
| agent-corpus/agent | agent.default_role | 10 | 3.8 | 3.8 | 1.013 | 0.997 to 1.028 | 0.0412 | 6.328 | within |
| agent-corpus/agent | agent.friends_of_friends | 10 | 4.6 | 4.5 | 1.025 | 1.007 to 1.046 | 0.00457 | 5.435 | within |
| agent-corpus/agent | agent.importance_bucket | 10 | 3.9 | 3.8 | 1.010 | 0.983 to 1.039 | 0.13 | 6.247 | within |
| agent-corpus/agent | agent.important | 10 | 3.6 | 3.6 | 1.002 | 0.986 to 1.025 | 0.427 | 6.605 | within |
| agent-corpus/agent | agent.last_messages | 10 | 5.2 | 5.2 | 1.002 | 0.984 to 1.024 | 0.307 | 4.826 | within |
| agent-corpus/agent | agent.mentions_between | 10 | 4.6 | 4.6 | 1.000 | 0.992 to 1.016 | 0.52 | 5.355 | within |
| agent-corpus/agent | agent.people_on_topic | 10 | 4.9 | 4.9 | 0.988 | 0.977 to 1.001 | 0.0312 | 5.051 | within |
| agent-corpus/agent | agent.preferences | 10 | 3.8 | 3.8 | 1.005 | 0.991 to 1.019 | 0.65 | 6.306 | within |
| agent-corpus/agent | agent.recall_topic | 10 | 4.6 | 4.6 | 1.004 | 0.983 to 1.022 | 0.45 | 5.355 | within |
| agent-corpus/agent | agent.recent_memories | 10 | 5.5 | 5.5 | 1.010 | 1.000 to 1.027 | 0.089 | 4.642 | within |
| agent-corpus/agent | agent.search_text | 10 | 3.5 | 3.5 | 1.004 | 0.978 to 1.025 | 0.678 | 6.726 | within |
| agent-corpus/agent | agent.thread_after | 10 | 7.3 | 8.0 | 0.916 | 0.909 to 0.929 | 0.000183 | 3.500 | within |
| agent-corpus/agent | agent.topics_without_memories | 10 | 3.3 | 3.7 | 0.889 | 0.878 to 0.913 | 0.000183 | 6.450 | within |
| agent-corpus/agent | agent.who_do_i_know | 10 | 3.8 | 3.8 | 1.006 | 0.988 to 1.021 | 0.473 | 6.276 | within |
| graph-ab/memory0 | own.s12 | 10 | 3.9 | 3.8 | 1.014 | 0.998 to 1.030 | 0.0311 | 6.223 | within |
| graph-ab/memory0 | own.s13 | 10 | 5.4 | 4.2 | 1.288 | 1.269 to 1.316 | 0.000183 | 5.795 | within |
| graph-ab/memory0 | own.s14 | 10 | 4.4 | 5.0 | 0.882 | 0.874 to 0.891 | 0.000182 | 5.026 | within |
| graph-ab/memory0 | own.used | 10 | 3.0 | 3.0 | 1.014 | 0.993 to 1.030 | 0.0959 | 7.725 | within |
| graph-ab/toy | agg.empty | 10 | 3.1 | 3.0 | 1.006 | 0.993 to 1.018 | 0.545 | 7.575 | within |
| graph-ab/toy | dir.selfloop | 10 | 3.4 | 3.4 | 1.009 | 0.996 to 1.024 | 0.162 | 6.944 | within |
| graph-ab/toy | dir.two_hop | 10 | 6.1 | 5.9 | 1.031 | 1.016 to 1.045 | 0.00219 | 4.394 | within |
| graph-ab/toy | null.in | 10 | 3.3 | 3.3 | 1.005 | 0.986 to 1.031 | 0.241 | 7.039 | within |
| graph-ab/toy | null.literals | 10 | 0.1 | 0.1 | 1.000 | 0.952 to 1.042 | 0.613 | 169.067 | within |
| graph-ab/toy | null.neq | 10 | 3.1 | 3.0 | 1.010 | 0.994 to 1.023 | 0.0757 | 7.594 | within |
| graph-ab/toy | null.order | 10 | 3.9 | 3.9 | 0.998 | 0.981 to 1.022 | 0.734 | 6.156 | within |
| graph-ab/toy | opt.count | 10 | 4.7 | 4.6 | 1.015 | 1.003 to 1.032 | 0.0113 | 5.324 | within |
| graph-ab/toy | opt.where | 10 | 4.1 | 4.0 | 1.031 | 1.020 to 1.050 | 0.000435 | 5.969 | within |
| graph-ab/toy | opt.whole | 10 | 8.0 | 8.0 | 0.992 | 0.968 to 1.011 | 0.162 | 3.488 | within |
| graph-ab/toy | param.list | 10 | 5.1 | 5.1 | 1.003 | 0.980 to 1.029 | 0.623 | 4.942 | within |
| graph-ab/toy | param.quote | 10 | 3.0 | 2.9 | 1.005 | 0.997 to 1.015 | 0.289 | 7.810 | within |
| graph-ab/toy | str.contains | 10 | 3.1 | 3.1 | 1.003 | 0.992 to 1.016 | 0.212 | 7.494 | within |
| graph-ab/toy | type.int_string | 10 | 2.9 | 2.7 | 1.086 | 1.063 to 1.107 | 0.000183 | 8.491 | within |
| graph-ab/toy | uniq.comma | 10 | 4.3 | 4.3 | 1.005 | 0.977 to 1.035 | 0.307 | 5.636 | within |
| graph-ab/toy | uniq.nodes_repeat | 10 | 5.2 | 5.1 | 1.014 | 0.997 to 1.033 | 0.0257 | 4.909 | within |
| graph-ab/toy | uniq.one_pattern | 10 | 5.0 | 5.0 | 1.005 | 0.988 to 1.021 | 0.571 | 5.011 | within |
| graph-ab/toy | uniq.two_clauses | 10 | 3.4 | 3.4 | 1.010 | 0.985 to 1.023 | 0.104 | 6.893 | within |
| graph-ab/toy | var.cycle | 10 | 5.9 | 10.0 | 0.588 | 0.569 to 0.594 | 0.000182 | 2.993 | within |
| graph-ab/toy | var.undirected | 10 | 6.4 | 12.8 | 0.503 | 0.490 to 0.518 | 0.000183 | 2.561 | within |
| graph-ab/toy | var.zero | 10 | 3.0 | 2.9 | 1.050 | 1.036 to 1.063 | 0.000246 | 7.952 | within |
| labels-large-n1 | labels.filter_count | 10 | 5,497.9 | 5,493.6 | 1.001 | 0.922 to 1.099 | 0.678 | 1.250 | within |
| labels-large-n1 | labels.hop_count | 10 | 77.7 | 78.7 | 0.987 | 0.909 to 1.093 | 0.85 | 1.250 | within |
| labels-large-n1 | labels.point | 10 | 3.0 | 2.9 | 1.012 | 0.990 to 1.027 | 0.212 | 7.849 | within |
| labels-large-n1 | labels.top10 | 10 | 7,872.0 | 7,691.4 | 1.023 | 0.940 to 1.080 | 0.571 | 1.250 | within |
| labels-large-n2 | labels.filter_count | 10 | 5,549.2 | 5,621.6 | 0.987 | 0.821 to 1.144 | 0.273 | 1.250 | within |
| labels-large-n2 | labels.hop_count | 10 | 256.0 | 93,990 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n2 | labels.point | 10 | 3.1 | 3.1 | 0.994 | 0.983 to 1.011 | 1 | 7.412 | within |
| labels-large-n2 | labels.top10 | 10 | 7,652.4 | 7,522.3 | 1.017 | 0.993 to 1.043 | 0.0539 | 1.250 | within |
| labels-large-n4 | labels.filter_count | 10 | 5,979.5 | 6,125.4 | 0.976 | 0.858 to 1.094 | 0.273 | 1.250 | within |
| labels-large-n4 | labels.hop_count | 10 | 259.9 | 95,193 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n4 | labels.point | 10 | 3.3 | 3.4 | 0.997 | 0.987 to 1.011 | 0.762 | 6.954 | within |
| labels-large-n4 | labels.top10 | 10 | 8,014.7 | 7,791.6 | 1.029 | 0.997 to 1.044 | 0.014 | 1.250 | within |
| labels-large-n8 | labels.filter_count | 10 | 6,101.8 | 6,311.8 | 0.967 | 0.890 to 1.070 | 0.345 | 1.250 | within |
| labels-large-n8 | labels.hop_count | 10 | 279.4 | 94,480 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n8 | labels.point | 10 | 4.0 | 4.0 | 1.000 | 0.991 to 1.008 | 0.97 | 6.011 | within |
| labels-large-n8 | labels.top10 | 10 | 8,183.0 | 8,043.3 | 1.017 | 1.009 to 1.033 | 0.0022 | 1.250 | within |
| labels-small-n1 | labels.filter_count | 10 | 496.5 | 496.6 | 1.000 | 0.967 to 1.033 | 0.85 | 1.250 | within |
| labels-small-n1 | labels.hop_count | 10 | 12.6 | 12.6 | 0.998 | 0.909 to 1.105 | 0.734 | 2.588 | within |
| labels-small-n1 | labels.point | 10 | 2.9 | 2.9 | 1.004 | 0.994 to 1.022 | 0.226 | 7.835 | within |
| labels-small-n1 | labels.top10 | 10 | 774.5 | 759.4 | 1.020 | 0.972 to 1.058 | 0.241 | 1.250 | within |
| labels-small-n2 | labels.filter_count | 10 | 578.9 | 609.6 | 0.950 | 0.866 to 1.043 | 0.186 | 1.250 | within |
| labels-small-n2 | labels.hop_count | 10 | 29.8 | 7,726.7 | 0.004 | 0.004 to 0.004 | 0.000183 | 1.250 | within |
| labels-small-n2 | labels.point | 10 | 3.0 | 3.1 | 0.996 | 0.981 to 1.017 | 0.791 | 7.542 | within |
| labels-small-n2 | labels.top10 | 10 | 789.9 | 772.3 | 1.023 | 1.013 to 1.031 | 0.000583 | 1.250 | within |
| labels-small-n4 | labels.filter_count | 10 | 533.0 | 561.9 | 0.948 | 0.805 to 1.127 | 0.212 | 1.250 | within |
| labels-small-n4 | labels.hop_count | 10 | 33.2 | 7,701.8 | 0.004 | 0.004 to 0.004 | 0.000183 | 1.250 | within |
| labels-small-n4 | labels.point | 10 | 3.3 | 3.3 | 0.989 | 0.975 to 1.013 | 0.162 | 7.017 | within |
| labels-small-n4 | labels.top10 | 10 | 842.5 | 824.7 | 1.022 | 1.014 to 1.027 | 0.000183 | 1.250 | within |
| labels-small-n8 | labels.filter_count | 10 | 574.6 | 603.0 | 0.953 | 0.839 to 1.088 | 0.0757 | 1.250 | within |
| labels-small-n8 | labels.hop_count | 10 | 40.6 | 7,656.7 | 0.005 | 0.005 to 0.005 | 0.000183 | 1.250 | within |
| labels-small-n8 | labels.point | 10 | 3.9 | 3.8 | 1.003 | 0.986 to 1.013 | 0.82 | 6.210 | within |
| labels-small-n8 | labels.top10 | 10 | 948.4 | 930.1 | 1.020 | 1.014 to 1.023 | 0.00033 | 1.250 | within |
| ldbc-large | ldbc.fans | 10 | 15.5 | 15.5 | 1.004 | 0.996 to 1.017 | 0.345 | 2.292 | within |
| ldbc-large | ldbc.friend_post_tags | 10 | 386.3 | 339.3 | 1.138 | 1.106 to 1.162 | 0.000183 | 1.250 | within |
| ldbc-large | ldbc.friends | 10 | 19.2 | 18.0 | 1.071 | 1.055 to 1.093 | 0.000183 | 2.114 | within |
| ldbc-large | ldbc.friends_of_friends | 10 | 78.0 | 59.9 | 1.302 | 1.206 to 1.369 | 0.000183 | 1.250 | gray |
| ldbc-large | ldbc.long_posts | 10 | 3,341.8 | 3,350.7 | 0.997 | 0.935 to 1.068 | 0.791 | 1.250 | within |
| ldbc-large | ldbc.profile | 10 | 3.1 | 3.1 | 1.002 | 0.983 to 1.027 | 0.571 | 7.416 | within |
| ldbc-large | ldbc.reach2 | 10 | 69.5 | 58.8 | 1.181 | 1.123 to 1.277 | 0.000183 | 1.250 | gray |
| ldbc-large | ldbc.recent_posts | 10 | 9.0 | 8.8 | 1.020 | 1.011 to 1.032 | 0.000437 | 3.272 | within |
| ldbc-small | ldbc.fans | 10 | 17.0 | 16.9 | 1.006 | 0.979 to 1.031 | 0.212 | 2.186 | within |
| ldbc-small | ldbc.friend_post_tags | 10 | 77.8 | 68.8 | 1.129 | 1.064 to 1.195 | 0.000183 | 1.250 | within |
| ldbc-small | ldbc.friends | 10 | 14.1 | 13.1 | 1.077 | 1.055 to 1.095 | 0.000183 | 2.524 | within |
| ldbc-small | ldbc.friends_of_friends | 10 | 28.5 | 22.3 | 1.279 | 1.243 to 1.305 | 0.000183 | 1.897 | within |
| ldbc-small | ldbc.long_posts | 10 | 283.2 | 280.6 | 1.009 | 0.896 to 1.124 | 0.791 | 1.250 | within |
| ldbc-small | ldbc.profile | 10 | 3.1 | 3.1 | 1.008 | 0.986 to 1.023 | 0.14 | 7.496 | within |
| ldbc-small | ldbc.reach2 | 10 | 29.5 | 24.0 | 1.229 | 1.140 to 1.312 | 0.000183 | 1.834 | within |
| ldbc-small | ldbc.recent_posts | 10 | 7.8 | 7.6 | 1.026 | 1.001 to 1.036 | 0.00361 | 3.623 | within |
| tpch-large | tpch.by_nation | 10 | 18,491 | 17,330 | 1.067 | 1.019 to 1.126 | 0.00171 | 1.250 | within |
| tpch-large | tpch.by_region | 10 | 2,511.6 | 2,146.4 | 1.170 | 1.069 to 1.377 | 0.000183 | 1.250 | gray |
| tpch-large | tpch.orders_of | 10 | 4.5 | 4.2 | 1.059 | 1.046 to 1.071 | 0.000183 | 5.749 | within |
| tpch-large | tpch.orders_with_part | 10 | 14.9 | 14.5 | 1.023 | 1.017 to 1.034 | 0.00361 | 2.377 | within |
| tpch-large | tpch.point | 10 | 2.9 | 2.9 | 1.000 | 0.992 to 1.011 | 0.623 | 7.840 | within |
| tpch-large | tpch.revenue_of | 10 | 6.4 | 6.2 | 1.032 | 1.020 to 1.046 | 0.000246 | 4.231 | within |
| tpch-large | tpch.segment_scan | 10 | 627.1 | 626.9 | 1.000 | 0.916 to 1.094 | 0.734 | 1.250 | within |
| tpch-large | tpch.top_orders | 10 | 6,530.9 | 6,528.8 | 1.000 | 0.987 to 1.037 | 0.678 | 1.250 | within |
| tpch-small | tpch.by_nation | 10 | 1,566.4 | 1,454.6 | 1.077 | 1.061 to 1.093 | 0.000183 | 1.250 | within |
| tpch-small | tpch.by_region | 10 | 257.1 | 215.6 | 1.192 | 1.078 to 1.352 | 0.000183 | 1.250 | gray |
| tpch-small | tpch.orders_of | 10 | 4.9 | 4.7 | 1.047 | 1.040 to 1.066 | 0.000183 | 5.249 | within |
| tpch-small | tpch.orders_with_part | 10 | 13.6 | 13.3 | 1.025 | 1.009 to 1.042 | 0.00171 | 2.504 | within |
| tpch-small | tpch.point | 10 | 2.9 | 2.9 | 1.004 | 0.974 to 1.034 | 0.623 | 7.849 | within |
| tpch-small | tpch.revenue_of | 10 | 7.3 | 7.0 | 1.032 | 1.011 to 1.054 | 0.000583 | 3.838 | within |
| tpch-small | tpch.segment_scan | 10 | 59.2 | 59.1 | 1.001 | 0.971 to 1.034 | 0.791 | 1.250 | within |
| tpch-small | tpch.top_orders | 10 | 615.8 | 616.5 | 0.999 | 0.951 to 1.059 | 0.85 | 1.250 | within |

R3's verdicts:

| rule | limit | checked | within | gray | over | which gray | which over |
|---|---|---|---|---|---|---|---|
| R3 time, per pair | ≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval | 105 | 101 | 4 | 0 | `ldbc.friends_of_friends` (ldbc-large, 1.302), `ldbc.reach2` (ldbc-large, 1.181), `tpch.by_region` (tpch-large, 1.170), `tpch.by_region` (tpch-small, 1.192) | none |
| R3 geometric mean | 16 large TPC-H and LDBC pairs ≤ 1.10×, whole 95% interval | 1 | 1 | 0 | 0 |  |  |

A/A check: 32 of 32 intervals contain 1.

<details><summary>The A/A arm, end to end and execution alone</summary>

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 23.8 | 23.8 | 0.999 | 0.989 to 1.011 | 0.791 |
| ldbc-large | ldbc.friend_post_tags | 10 | 327.0 | 326.8 | 1.001 | 0.997 to 1.005 | 0.678 |
| ldbc-large | ldbc.friends | 10 | 30.7 | 30.7 | 1.000 | 0.996 to 1.003 | 0.821 |
| ldbc-large | ldbc.friends_of_friends | 10 | 68.0 | 68.0 | 1.000 | 0.939 to 1.057 | 0.85 |
| ldbc-large | ldbc.long_posts | 10 | 3,263.1 | 3,278.1 | 0.995 | 0.938 to 1.054 | 0.571 |
| ldbc-large | ldbc.profile | 10 | 8.0 | 8.0 | 1.001 | 0.986 to 1.014 | 0.85 |
| ldbc-large | ldbc.reach2 | 10 | 68.5 | 68.6 | 0.999 | 0.968 to 1.031 | 1 |
| ldbc-large | ldbc.recent_posts | 10 | 13.9 | 13.9 | 1.000 | 0.990 to 1.008 | 0.734 |
| tpch-large | tpch.by_nation | 10 | 17,271 | 17,193 | 1.004 | 0.965 to 1.053 | 0.678 |
| tpch-large | tpch.by_region | 10 | 2,147.2 | 2,138.5 | 1.004 | 0.888 to 1.126 | 0.791 |
| tpch-large | tpch.orders_of | 10 | 8.1 | 8.1 | 0.998 | 0.992 to 1.004 | 0.29 |
| tpch-large | tpch.orders_with_part | 10 | 21.8 | 21.8 | 1.000 | 0.991 to 1.008 | 0.791 |
| tpch-large | tpch.point | 10 | 5.4 | 5.5 | 0.999 | 0.987 to 1.010 | 0.705 |
| tpch-large | tpch.revenue_of | 10 | 11.6 | 11.6 | 1.001 | 0.986 to 1.013 | 0.85 |
| tpch-large | tpch.segment_scan | 10 | 654.9 | 654.8 | 1.000 | 0.986 to 1.014 | 0.97 |
| tpch-large | tpch.top_orders | 10 | 6,670.4 | 6,569.8 | 1.015 | 0.965 to 1.028 | 0.85 |

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 15.4 | 15.3 | 1.006 | 0.977 to 1.034 | 0.571 |
| ldbc-large | ldbc.friend_post_tags | 10 | 310.5 | 310.4 | 1.000 | 0.944 to 1.052 | 0.734 |
| ldbc-large | ldbc.friends | 10 | 17.8 | 17.9 | 0.996 | 0.987 to 1.007 | 0.427 |
| ldbc-large | ldbc.friends_of_friends | 10 | 55.9 | 55.9 | 1.000 | 0.948 to 1.054 | 1 |
| ldbc-large | ldbc.long_posts | 10 | 3,312.4 | 3,287.2 | 1.008 | 0.934 to 1.082 | 0.97 |
| ldbc-large | ldbc.profile | 10 | 3.1 | 3.1 | 1.004 | 0.990 to 1.016 | 0.496 |
| ldbc-large | ldbc.reach2 | 10 | 57.8 | 57.8 | 1.000 | 0.962 to 1.038 | 0.97 |
| ldbc-large | ldbc.recent_posts | 10 | 8.6 | 8.6 | 1.000 | 0.988 to 1.011 | 0.791 |
| tpch-large | tpch.by_nation | 10 | 17,385 | 17,402 | 0.999 | 0.958 to 1.075 | 0.91 |
| tpch-large | tpch.by_region | 10 | 1,904.1 | 1,906.6 | 0.999 | 0.935 to 1.064 | 0.91 |
| tpch-large | tpch.orders_of | 10 | 4.2 | 4.2 | 1.002 | 0.999 to 1.007 | 0.0884 |
| tpch-large | tpch.orders_with_part | 10 | 14.5 | 14.5 | 0.998 | 0.988 to 1.009 | 0.791 |
| tpch-large | tpch.point | 10 | 2.9 | 2.9 | 1.003 | 0.984 to 1.016 | 0.88 |
| tpch-large | tpch.revenue_of | 10 | 6.2 | 6.2 | 1.001 | 0.989 to 1.013 | 0.821 |
| tpch-large | tpch.segment_scan | 10 | 636.3 | 636.3 | 1.000 | 0.912 to 1.096 | 1 |
| tpch-large | tpch.top_orders | 10 | 6,612.4 | 6,626.4 | 0.998 | 0.961 to 1.039 | 0.91 |

</details>

Peak RSS of each part's process, MiB (largest over the repetitions):

| part | peak RSS MiB |
|---|---|
| conformance | 10.0 |
| labels-large | 13.5 |
| labels-small | 8.8 |
| ldbc-large | 11.2 |
| ldbc-small | 8.8 |
| tpch-large | 12.1 |
| tpch-small | 8.4 |

Load time and file size of each workload (median over the repetitions):

| workload | loads | load ms | file bytes |
|---|---|---|---|
| labels-large-n1 | 10 | 261.7 | 6168576 |
| labels-large-n2 | 10 | 301.8 | 6230016 |
| labels-large-n4 | 10 | 395.6 | 6111232 |
| labels-large-n8 | 10 | 566.3 | 6148096 |
| labels-small-n1 | 10 | 102.2 | 573440 |
| labels-small-n2 | 10 | 136.5 | 585728 |
| labels-small-n4 | 10 | 198.4 | 602112 |
| labels-small-n8 | 10 | 331.2 | 647168 |
| ldbc-large | 10 | 1626.0 | 31825920 |
| ldbc-small | 10 | 414.6 | 2932736 |
| tpch-large | 10 | 2051.2 | 45916160 |
| tpch-small | 10 | 417.4 | 4395008 |
<!-- study:end -->

## Sources

The compiler at the commit named in the results, `crates/humemdb-conformance/fixtures`, and `docs/research/experiments/graph-ab/results/raw/cases.json` for the A/B's hand-written SQL. The report script is [`experiments/overhead/report.py`](experiments/overhead/report.py), and the raw results are in [`experiments/overhead/results`](experiments/overhead/results/) (CI runs in `ci-*`, the timed study of 2026-12-01 in `timed-laptop-20261201`).
