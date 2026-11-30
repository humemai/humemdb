# Overhead of humemdb-cypher against hand-written SQL

Research note for [#96](https://github.com/humemai/humemdb/issues/96), 2026-11-30. It asks what `humemdb-cypher` adds over the SQL a developer would write by hand for the same question on the same SQLite tables, and what one label over several tables costs against the same rows in one table (the `UNION ALL` of the [decision of 2026-11-30](../README.md#decided-on-2026-11-30)).

## Answer

Compile time is not the cost: every statement compiles far under the 1 ms limit (the largest median is 746.1 µs, the largest peak allocation 149 KiB), so R1 holds.

The first run crossed R3 where SQLite could not flatten the compiled SQL: its inner subqueries carried every property and id of the path, and it joined node tables whose key was all it read. The renderer now carries only the columns read, skips the join to a node table whose key alone is read when the reference is enforced, and drops a last projection that only renames ([#115](https://github.com/humemai/humemdb/issues/115)). The geometric mean over the 16 large TPC-H and LDBC pairs went from 1.12 to 1.06, within the 1.10 of R3. `ldbc.friends_of_friends` went from 1.65 to 1.25, `ldbc.reach2` from 1.53 to 1.03, and `labels.top10` from about 1.5 to 1.01, with the same VM steps as the hand-written `UNION ALL`. One pair stays over R3: `tpch.by_region` at 1.30 in the latest run, with the same plan and pages as by hand and 1.06 times the VM steps. Cypher groups by the region name, a text, where the hand-written SQL groups by the integer key; that this is the cause is inferred, not measured.

A second round of #115 brought R4 within its limit. `RETURN DISTINCT ... ORDER BY` kept its rows in a temporary B-tree and sorted them again, because SQLite turns `DISTINCT` under the same `ORDER BY` into one `GROUP BY` only when the sort carries no `NULLS LAST`; the renderer now writes that `GROUP BY` itself, with a null test before each sort key so that nulls stay where Cypher puts them. `count(DISTINCT f)` over the lengths of a variable-length path is now `count(f)` over a `UNION`, as written by hand, when the filters fix every other column to one value. Memory went from 101 to 4 KiB for both `friends_of_friends` pairs and from 96 to 8 KiB for `ldbc.reach2`, the same as by hand. It costs VM steps: `ldbc.reach2` runs 7,045 against 4,878 by hand (3,388 before) and its time went from 1.03 to 1.19, `ldbc.friends_of_friends` 5,996 against 4,648 (3,300 before) at 1.26, within R3 since the hand-written median is under 50 µs; the geometric mean is 1.07. The 96 KiB was the same at both sizes, so it is SQLite's fixed page cache of a temporary B-tree (inferred, not measured), not a cost that grows with the rows. The timed study decides whether the memory is worth these steps. `own.s12` now reads the foreign key column of the fact itself in place of a correlated `NOT EXISTS`, as by hand (52 VM steps against 46).

Still over a limit: R3 for `tpch.by_region` (kept, decided in [#115](https://github.com/humemai/humemdb/issues/115)) and R5 for the variable-length and undirected forms below. The memory and page counts do not depend on the runner. The times come from shared CI runners and are indicative until the timed study.

One label over several tables: the compiled form pushes filters and joins into each branch, so over 8 tables a point lookup costs 1.15 times one table, a filtered scan 1.09, and the top 10 by a sort 1.03. A hop with a filter on the far end costs 3.46 times (eight index probes in place of one), within the page limit, and the hand-written `UNION ALL` view is slower than the compiled form there. By rule L the mapping stays as decided, and the documentation should state the cost per table.

The timed study ran once, on the laptop ([below](#run-of-2026-12-01-on-the-laptop)). Execution alone, the geometric mean over the 16 large TPC-H and LDBC pairs is 1.069 (bootstrap 95% 1.056 to 1.081), within 1.10. No pair is over R3, and four readings are gray: `ldbc.friends_of_friends` and `ldbc.reach2` at the large size, and `tpch.by_region` at both sizes. All 32 A/A intervals contain 1. The throttle counters of the lane's cores grew during the run, so by the rule written before it this run decides nothing. End to end and cold (every call compiles), compile is most of the latency of a small query: for the 66 pairs whose hand-written end-to-end median is under 50 µs, the compiled side takes 4.5 to 17.9 times as long. The cache of compiled programs ([#131](https://github.com/humemai/humemdb/issues/131)) removes that for repeated statements, and a warm run through it is the next measurement.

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
- The lane and its cores are chosen when the study is queued. A laptop compare lane has two cores; the harness runs on one thread, so the second core takes the system's noise. `host.txt` records the lane, turbo and governor, and the throttle counters of the lane's cores at the start and the end.

### Run of 2026-12-01 on the laptop

The study ran on the laptop's compare lane `compare1` (two efficiency cores) at commit `cc55efb6f9`, with 10 repetitions and 10 A/A repetitions. The raw outputs are in [`experiments/overhead/results/timed-laptop-20261201`](experiments/overhead/results/timed-laptop-20261201/): the study's files as written, the lane's evidence and samples, and the per-process samples of the lane's sidecar packed as `sc.tar.gz`. Local paths in them are shortened to `$OUT`, `$CHECKOUT`, `$CARGO_TARGET_DIR`, and `~/`. Everything between the markers below is generated by `report.py --timed`.

How to read it:

- The end-to-end figures are cold. The harness calls `compile` on every call, and this path has no cache of compiled programs, so for a query that SQLite answers in a few microseconds, compile is most of the latency. A warm run through the cache of the `Database` API ([#131](https://github.com/humemai/humemdb/issues/131), built in [#136](https://github.com/humemai/humemdb/pull/136)) is the next measurement; it is not in this run.
- R3 decides on execution alone, read with the host conditions in the first lines below. The throttle counters of the lane's cores grew during the run, and another lane ran a DuckDB study beside it for part of the run. By the rule written before the run, this run is not valid, and its R3 readings decide nothing. The A/A arm stays at 1, and both sides run interleaved in every round, so the ratios are less exposed to the throttling than the absolute times (inferred, not measured). A run that decides needs a lane whose throttle counters stay flat.
- `ldbc.reach2` reads gray, not over, so the open decision above keeps its recommendation.

<!-- study:begin -->
Generated by `report.py --timed results/timed-laptop-20261201`: 10 repetitions of 7 parts and 10 A/A repetitions, commit cc55efb6f9, SQLite 3.54.1, release build, budget 1000 ms per pair, on Intel(R) Core(TM) Ultra X9 388H.

Host: lane `compare1`, cores 6-7 (`Cpus_allowed_list` 6-7), governor `powersave`, turbo on, 2026-11-30T16:16:12Z to 2026-11-30T16:44:34Z (28 min). Package temperature 48 °C at the start and 84 °C at the end. Beside it on the host: `night1-hdb22-duckdb-20261201@main` on lane `compare2` for 555 s, `night1-hdb22-duckdb-20261201@smoke` on lane `compare2` for 186 s. Throttle counters of the lane's cores during the run: cpu6: core +1,720 events (+22.7 s), package +2,861 events (+37.6 s); cpu7: core +1,720 events (+22.7 s), package +2,861 events (+37.6 s).

Validity by the rule written before the run: the cores are the lane's own, yes; the throttle counters did not grow, no. The run is not valid by that rule: its figures are reported, and its verdicts decide nothing.

- End to end and cold (every call compiles; this path has no cache of compiled programs): for the 66 pairs whose hand-written end-to-end median is under 50 µs, the compiled side takes 4.5 to 17.9 times as long (median 7.7), and compile alone is 24.9 to 399.7 µs of it (median per pair).
- Execution alone (R3): the geometric mean over the 16 large TPC-H and LDBC pairs is 1.069 (bootstrap 95% 1.056 to 1.081, limit 1.10), within. Large pairs whose ratio of medians is over 1.25: `ldbc.friends_of_friends` 1.276 (95% 1.223 to 1.349, limit 1.250, gray).
- A/A arm (hand-written SQL on both sides, large TPC-H and LDBC, end to end and execution): 32 of 32 intervals contain 1.

End to end, query in and results out, cold (compile, prepare and bind, step, rows to owned values):

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 127.2 | 14.6 | 8.688 | 8.611 to 8.730 | 0.000183 |
| agent-corpus/agent | agent.count_per_topic | 10 | 101.2 | 14.4 | 7.047 | 6.979 to 7.090 | 0.000183 |
| agent-corpus/agent | agent.default_role | 10 | 57.1 | 8.0 | 7.110 | 6.983 to 7.227 | 0.000182 |
| agent-corpus/agent | agent.friends_of_friends | 10 | 208.2 | 26.9 | 7.729 | 7.649 to 7.795 | 0.000183 |
| agent-corpus/agent | agent.importance_bucket | 10 | 77.4 | 8.9 | 8.737 | 8.592 to 8.807 | 0.000183 |
| agent-corpus/agent | agent.important | 10 | 67.4 | 8.0 | 8.454 | 8.140 to 8.506 | 0.000183 |
| agent-corpus/agent | agent.last_messages | 10 | 102.5 | 14.2 | 7.225 | 7.184 to 7.289 | 0.000183 |
| agent-corpus/agent | agent.mentions_between | 10 | 202.2 | 56.4 | 3.584 | 3.554 to 3.609 | 0.000183 |
| agent-corpus/agent | agent.people_on_topic | 10 | 124.3 | 23.7 | 5.247 | 5.173 to 5.274 | 0.000183 |
| agent-corpus/agent | agent.preferences | 10 | 97.3 | 11.9 | 8.186 | 8.070 to 8.258 | 0.000182 |
| agent-corpus/agent | agent.recall_topic | 10 | 159.5 | 29.4 | 5.427 | 5.367 to 5.465 | 0.000183 |
| agent-corpus/agent | agent.recent_memories | 10 | 108.3 | 14.7 | 7.371 | 7.350 to 7.444 | 0.000183 |
| agent-corpus/agent | agent.search_text | 10 | 67.6 | 8.3 | 8.171 | 8.158 to 8.267 | 0.000183 |
| agent-corpus/agent | agent.thread_after | 10 | 562.6 | 41.9 | 13.426 | 13.290 to 13.537 | 0.000183 |
| agent-corpus/agent | agent.topics_without_memories | 10 | 94.6 | 10.8 | 8.790 | 8.751 to 8.893 | 0.000182 |
| agent-corpus/agent | agent.who_do_i_know | 10 | 99.9 | 12.0 | 8.328 | 8.286 to 8.443 | 0.000182 |
| graph-ab/memory0 | own.s12 | 10 | 142.6 | 12.4 | 11.504 | 11.322 to 11.561 | 0.000183 |
| graph-ab/memory0 | own.s13 | 10 | 154.6 | 15.9 | 9.703 | 9.575 to 9.727 | 0.000183 |
| graph-ab/memory0 | own.s14 | 10 | 355.1 | 46.2 | 7.684 | 7.627 to 7.758 | 0.000183 |
| graph-ab/memory0 | own.used | 10 | 96.8 | 7.8 | 12.393 | 12.179 to 12.510 | 0.000183 |
| graph-ab/toy | agg.empty | 10 | 78.5 | 8.6 | 9.096 | 8.904 to 9.219 | 0.000183 |
| graph-ab/toy | dir.selfloop | 10 | 126.5 | 9.4 | 13.389 | 13.237 to 13.637 | 0.000183 |
| graph-ab/toy | dir.two_hop | 10 | 302.4 | 46.6 | 6.492 | 6.404 to 6.554 | 0.000183 |
| graph-ab/toy | null.in | 10 | 51.3 | 6.8 | 7.572 | 7.406 to 7.690 | 0.000183 |
| graph-ab/toy | null.literals | 10 | 27.5 | 1.5 | 17.880 | 17.690 to 18.105 | 0.000182 |
| graph-ab/toy | null.neq | 10 | 44.9 | 6.0 | 7.494 | 7.420 to 7.595 | 0.000183 |
| graph-ab/toy | null.order | 10 | 47.9 | 7.3 | 6.568 | 6.486 to 6.627 | 0.000183 |
| graph-ab/toy | opt.count | 10 | 117.8 | 11.5 | 10.207 | 10.063 to 10.320 | 0.000182 |
| graph-ab/toy | opt.where | 10 | 117.5 | 9.7 | 12.137 | 12.011 to 12.354 | 0.000183 |
| graph-ab/toy | opt.whole | 10 | 135.5 | 19.7 | 6.870 | 6.796 to 6.941 | 0.000183 |
| graph-ab/toy | param.list | 10 | 51.5 | 10.4 | 4.936 | 4.840 to 4.985 | 0.000183 |
| graph-ab/toy | param.quote | 10 | 42.6 | 6.0 | 7.072 | 6.996 to 7.174 | 0.000183 |
| graph-ab/toy | str.contains | 10 | 46.5 | 6.7 | 6.970 | 6.882 to 7.043 | 0.000183 |
| graph-ab/toy | type.int_string | 10 | 46.7 | 5.2 | 8.930 | 8.811 to 9.053 | 0.000183 |
| graph-ab/toy | uniq.comma | 10 | 99.6 | 8.5 | 11.717 | 11.538 to 11.822 | 0.000183 |
| graph-ab/toy | uniq.nodes_repeat | 10 | 117.2 | 11.4 | 10.271 | 10.202 to 10.395 | 0.000183 |
| graph-ab/toy | uniq.one_pattern | 10 | 121.2 | 11.1 | 10.932 | 10.804 to 10.992 | 0.000183 |
| graph-ab/toy | uniq.two_clauses | 10 | 97.8 | 6.9 | 14.171 | 13.944 to 14.362 | 0.000183 |
| graph-ab/toy | var.cycle | 10 | 202.7 | 33.6 | 6.033 | 5.963 to 6.061 | 0.000183 |
| graph-ab/toy | var.undirected | 10 | 337.4 | 54.1 | 6.233 | 6.192 to 6.289 | 0.000183 |
| graph-ab/toy | var.zero | 10 | 93.5 | 7.0 | 13.388 | 13.323 to 13.603 | 0.000183 |
| labels-large-n1 | labels.filter_count | 10 | 4,985.6 | 4,913.1 | 1.015 | 0.978 to 1.052 | 0.14 |
| labels-large-n1 | labels.hop_count | 10 | 142.5 | 79.5 | 1.793 | 1.763 to 1.804 | 0.000183 |
| labels-large-n1 | labels.point | 10 | 43.1 | 5.6 | 7.661 | 7.590 to 7.755 | 0.000183 |
| labels-large-n1 | labels.top10 | 10 | 7,447.1 | 7,397.0 | 1.007 | 0.966 to 1.067 | 0.345 |
| labels-large-n2 | labels.filter_count | 10 | 5,451.6 | 5,566.2 | 0.979 | 0.956 to 1.028 | 0.385 |
| labels-large-n2 | labels.hop_count | 10 | 464.0 | 93,877 | 0.005 | 0.005 to 0.005 | 0.000183 |
| labels-large-n2 | labels.point | 10 | 50.4 | 9.2 | 5.499 | 5.441 to 5.574 | 0.000183 |
| labels-large-n2 | labels.top10 | 10 | 7,623.5 | 7,469.5 | 1.021 | 0.999 to 1.051 | 0.0376 |
| labels-large-n4 | labels.filter_count | 10 | 5,547.7 | 5,580.4 | 0.994 | 0.971 to 1.029 | 1 |
| labels-large-n4 | labels.hop_count | 10 | 512.9 | 95,344 | 0.005 | 0.005 to 0.006 | 0.000183 |
| labels-large-n4 | labels.point | 10 | 62.5 | 11.6 | 5.379 | 5.333 to 5.420 | 0.000183 |
| labels-large-n4 | labels.top10 | 10 | 7,836.2 | 7,548.0 | 1.038 | 0.984 to 1.059 | 0.0452 |
| labels-large-n8 | labels.filter_count | 10 | 5,541.5 | 5,620.4 | 0.986 | 0.954 to 1.030 | 0.791 |
| labels-large-n8 | labels.hop_count | 10 | 616.8 | 94,601 | 0.007 | 0.006 to 0.007 | 0.000183 |
| labels-large-n8 | labels.point | 10 | 87.8 | 19.0 | 4.626 | 4.608 to 4.702 | 0.000183 |
| labels-large-n8 | labels.top10 | 10 | 7,972.9 | 7,849.8 | 1.016 | 0.996 to 1.049 | 0.0257 |
| labels-small-n1 | labels.filter_count | 10 | 461.5 | 421.0 | 1.096 | 1.088 to 1.115 | 0.0022 |
| labels-small-n1 | labels.hop_count | 10 | 78.7 | 16.7 | 4.720 | 4.692 to 4.744 | 0.000183 |
| labels-small-n1 | labels.point | 10 | 43.1 | 5.6 | 7.708 | 7.621 to 7.850 | 0.000182 |
| labels-small-n1 | labels.top10 | 10 | 774.3 | 705.8 | 1.097 | 1.092 to 1.102 | 0.000183 |
| labels-small-n2 | labels.filter_count | 10 | 540.8 | 503.8 | 1.074 | 1.046 to 1.080 | 0.000183 |
| labels-small-n2 | labels.hop_count | 10 | 151.6 | 7,686.6 | 0.020 | 0.019 to 0.020 | 0.000183 |
| labels-small-n2 | labels.point | 10 | 50.1 | 9.0 | 5.561 | 5.503 to 5.626 | 0.000183 |
| labels-small-n2 | labels.top10 | 10 | 815.4 | 735.6 | 1.108 | 1.099 to 1.114 | 0.000183 |
| labels-small-n4 | labels.filter_count | 10 | 544.3 | 507.1 | 1.074 | 1.069 to 1.085 | 0.000183 |
| labels-small-n4 | labels.hop_count | 10 | 187.1 | 7,703.4 | 0.024 | 0.024 to 0.025 | 0.000183 |
| labels-small-n4 | labels.point | 10 | 62.4 | 11.5 | 5.412 | 5.350 to 5.470 | 0.000183 |
| labels-small-n4 | labels.top10 | 10 | 883.5 | 790.8 | 1.117 | 1.113 to 1.128 | 0.000183 |
| labels-small-n8 | labels.filter_count | 10 | 570.3 | 513.7 | 1.110 | 1.097 to 1.118 | 0.000183 |
| labels-small-n8 | labels.hop_count | 10 | 262.2 | 7,682.8 | 0.034 | 0.034 to 0.035 | 0.000183 |
| labels-small-n8 | labels.point | 10 | 87.5 | 18.7 | 4.676 | 4.641 to 4.714 | 0.000183 |
| labels-small-n8 | labels.top10 | 10 | 1,035.1 | 913.0 | 1.134 | 1.125 to 1.150 | 0.000183 |
| ldbc-large | ldbc.fans | 10 | 152.6 | 26.5 | 5.756 | 5.735 to 5.779 | 0.000183 |
| ldbc-large | ldbc.friend_post_tags | 10 | 625.8 | 382.4 | 1.636 | 1.630 to 1.642 | 0.000183 |
| ldbc-large | ldbc.friends | 10 | 201.2 | 37.3 | 5.389 | 5.354 to 5.407 | 0.000183 |
| ldbc-large | ldbc.friends_of_friends | 10 | 243.7 | 85.6 | 2.849 | 2.835 to 2.859 | 0.000183 |
| ldbc-large | ldbc.long_posts | 10 | 3,011.4 | 2,956.3 | 1.019 | 0.981 to 1.045 | 0.0757 |
| ldbc-large | ldbc.profile | 10 | 99.2 | 8.9 | 11.104 | 11.079 to 11.140 | 0.000183 |
| ldbc-large | ldbc.reach2 | 10 | 235.2 | 84.4 | 2.785 | 2.771 to 2.805 | 0.000183 |
| ldbc-large | ldbc.recent_posts | 10 | 106.7 | 15.3 | 6.968 | 6.882 to 7.002 | 0.000183 |
| ldbc-small | ldbc.fans | 10 | 154.5 | 27.6 | 5.589 | 5.529 to 5.624 | 0.000183 |
| ldbc-small | ldbc.friend_post_tags | 10 | 299.5 | 105.2 | 2.847 | 2.839 to 2.857 | 0.000183 |
| ldbc-small | ldbc.friends | 10 | 192.1 | 30.3 | 6.338 | 6.281 to 6.399 | 0.000183 |
| ldbc-small | ldbc.friends_of_friends | 10 | 173.9 | 35.8 | 4.855 | 4.837 to 4.887 | 0.000183 |
| ldbc-small | ldbc.long_posts | 10 | 286.6 | 245.0 | 1.170 | 1.164 to 1.177 | 0.000183 |
| ldbc-small | ldbc.profile | 10 | 99.3 | 8.8 | 11.254 | 11.157 to 11.356 | 0.000182 |
| ldbc-small | ldbc.reach2 | 10 | 174.0 | 39.0 | 4.457 | 4.413 to 4.489 | 0.000183 |
| ldbc-small | ldbc.recent_posts | 10 | 106.0 | 14.1 | 7.495 | 7.473 to 7.533 | 0.000183 |
| tpch-large | tpch.by_nation | 10 | 18,027 | 16,886 | 1.068 | 1.038 to 1.098 | 0.000183 |
| tpch-large | tpch.by_region | 10 | 2,383.8 | 1,772.5 | 1.345 | 1.200 to 1.413 | 0.000183 |
| tpch-large | tpch.orders_of | 10 | 94.0 | 9.3 | 10.136 | 10.081 to 10.216 | 0.000183 |
| tpch-large | tpch.orders_with_part | 10 | 138.6 | 23.7 | 5.836 | 5.817 to 5.869 | 0.000183 |
| tpch-large | tpch.point | 10 | 53.2 | 5.9 | 8.962 | 8.904 to 9.065 | 0.000183 |
| tpch-large | tpch.revenue_of | 10 | 128.3 | 13.4 | 9.544 | 9.469 to 9.601 | 0.000183 |
| tpch-large | tpch.segment_scan | 10 | 635.3 | 576.8 | 1.101 | 1.085 to 1.121 | 0.000183 |
| tpch-large | tpch.top_orders | 10 | 6,308.8 | 6,279.6 | 1.005 | 0.981 to 1.052 | 0.385 |
| tpch-small | tpch.by_nation | 10 | 1,684.6 | 1,413.8 | 1.192 | 1.185 to 1.202 | 0.000183 |
| tpch-small | tpch.by_region | 10 | 337.9 | 187.7 | 1.800 | 1.774 to 1.840 | 0.000183 |
| tpch-small | tpch.orders_of | 10 | 94.5 | 9.7 | 9.721 | 9.606 to 9.893 | 0.000183 |
| tpch-small | tpch.orders_with_part | 10 | 136.8 | 21.8 | 6.266 | 6.220 to 6.284 | 0.000183 |
| tpch-small | tpch.point | 10 | 53.6 | 5.9 | 9.128 | 8.936 to 9.207 | 0.000183 |
| tpch-small | tpch.revenue_of | 10 | 130.6 | 14.3 | 9.115 | 9.057 to 9.252 | 0.000183 |
| tpch-small | tpch.segment_scan | 10 | 115.7 | 63.8 | 1.814 | 1.799 to 1.828 | 0.000182 |
| tpch-small | tpch.top_orders | 10 | 616.6 | 571.9 | 1.078 | 1.075 to 1.084 | 0.000183 |

Its parts, µs, median over the repetitions (results = end-to-end step and results minus step alone; routing and the DuckDB copy are not on this path); pages = warm page reads:

| workload | pair | c compile | c prepare | c execute | c results | h prepare | h execute | h results | c pages | h pages |
|---|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 100.3 | 17.1 | 4.1 | 5.6 | 7.7 | 4.3 | 2.4 | 4 | 4 |
| agent-corpus/agent | agent.count_per_topic | 78.9 | 12.0 | 5.0 | 5.3 | 7.4 | 5.0 | 2.0 | 3 | 4 |
| agent-corpus/agent | agent.default_role | 43.7 | 6.0 | 3.8 | 3.5 | 2.9 | 3.8 | 1.3 | 2 | 2 |
| agent-corpus/agent | agent.friends_of_friends | 162.1 | 33.9 | 4.7 | 7.0 | 19.2 | 4.5 | 3.0 | 8 | 8 |
| agent-corpus/agent | agent.importance_bucket | 62.6 | 7.1 | 3.9 | 3.8 | 3.6 | 3.9 | 1.4 | 2 | 2 |
| agent-corpus/agent | agent.important | 54.1 | 6.3 | 3.6 | 3.3 | 3.2 | 3.6 | 1.2 | 2 | 2 |
| agent-corpus/agent | agent.last_messages | 79.3 | 12.7 | 5.2 | 5.3 | 7.2 | 5.3 | 1.6 | 4 | 4 |
| agent-corpus/agent | agent.mentions_between | 135.6 | 55.6 | 4.7 | 6.4 | 48.9 | 4.6 | 2.8 | 9 | 9 |
| agent-corpus/agent | agent.people_on_topic | 97.3 | 16.3 | 4.9 | 5.6 | 16.4 | 5.0 | 2.1 | 6 | 7 |
| agent-corpus/agent | agent.preferences | 77.6 | 11.7 | 3.8 | 4.3 | 6.6 | 3.8 | 1.4 | 4 | 4 |
| agent-corpus/agent | agent.recall_topic | 120.2 | 28.9 | 4.7 | 5.6 | 22.3 | 4.7 | 2.3 | 7 | 7 |
| agent-corpus/agent | agent.recent_memories | 84.6 | 12.9 | 5.6 | 5.2 | 7.3 | 5.5 | 1.8 | 4 | 4 |
| agent-corpus/agent | agent.search_text | 54.0 | 7.0 | 3.5 | 3.2 | 3.5 | 3.5 | 1.2 | 2 | 2 |
| agent-corpus/agent | agent.thread_after | 399.7 | 144.9 | 7.4 | 10.6 | 24.6 | 8.0 | 9.2 | 33 | 8 |
| agent-corpus/agent | agent.topics_without_memories | 77.1 | 10.5 | 3.3 | 3.7 | 5.7 | 3.7 | 1.3 | 6 | 12 |
| agent-corpus/agent | agent.who_do_i_know | 80.2 | 11.7 | 3.8 | 4.3 | 6.7 | 3.8 | 1.4 | 4 | 4 |
| graph-ab/memory0 | own.s12 | 119.6 | 13.9 | 3.9 | 5.2 | 6.9 | 3.8 | 1.6 | 4 | 4 |
| graph-ab/memory0 | own.s13 | 122.9 | 19.5 | 5.4 | 6.6 | 9.4 | 4.2 | 2.2 | 7 | 7 |
| graph-ab/memory0 | own.s14 | 236.8 | 108.9 | 4.4 | 5.4 | 35.6 | 5.0 | 5.4 | 21 | 6 |
| graph-ab/memory0 | own.used | 81.7 | 8.8 | 3.0 | 3.4 | 3.7 | 3.0 | 1.1 | 3 | 3 |
| graph-ab/toy | agg.empty | 63.3 | 8.9 | 3.1 | 3.2 | 4.3 | 3.1 | 1.2 | 2 | 2 |
| graph-ab/toy | dir.selfloop | 106.9 | 12.3 | 3.4 | 3.9 | 4.8 | 3.4 | 1.2 | 5 | 5 |
| graph-ab/toy | dir.two_hop | 245.0 | 45.1 | 6.2 | 6.4 | 37.2 | 6.0 | 3.5 | 17 | 17 |
| graph-ab/toy | null.in | 39.8 | 5.4 | 3.4 | 2.7 | 2.4 | 3.3 | 1.0 | 2 | 2 |
| graph-ab/toy | null.literals | 24.9 | 2.1 | 0.1 | 0.3 | 1.3 | 0.1 | 0.1 | 0 | 0 |
| graph-ab/toy | null.neq | 34.5 | 4.9 | 3.1 | 2.4 | 2.0 | 3.1 | 0.9 | 2 | 2 |
| graph-ab/toy | null.order | 36.0 | 5.2 | 3.9 | 2.8 | 2.4 | 3.9 | 1.0 | 2 | 2 |
| graph-ab/toy | opt.count | 95.3 | 13.1 | 4.7 | 4.7 | 5.3 | 4.7 | 1.5 | 3 | 3 |
| graph-ab/toy | opt.where | 97.9 | 11.4 | 4.2 | 4.1 | 4.3 | 4.0 | 1.3 | 4 | 4 |
| graph-ab/toy | opt.whole | 107.3 | 14.6 | 8.1 | 5.8 | 9.5 | 8.1 | 2.0 | 4 | 5 |
| graph-ab/toy | param.list | 35.4 | 7.1 | 5.1 | 4.0 | 4.1 | 5.1 | 1.3 | 2 | 2 |
| graph-ab/toy | param.quote | 32.2 | 5.1 | 3.0 | 2.3 | 2.2 | 3.0 | 0.8 | 2 | 2 |
| graph-ab/toy | str.contains | 35.0 | 5.7 | 3.1 | 2.7 | 2.6 | 3.1 | 1.0 | 2 | 2 |
| graph-ab/toy | type.int_string | 35.8 | 5.7 | 2.9 | 2.3 | 1.9 | 2.7 | 0.6 | 2 | 1 |
| graph-ab/toy | uniq.comma | 83.5 | 8.4 | 4.3 | 3.4 | 3.2 | 4.3 | 1.1 | 3 | 3 |
| graph-ab/toy | uniq.nodes_repeat | 97.2 | 10.7 | 5.2 | 4.1 | 4.7 | 5.2 | 1.5 | 4 | 4 |
| graph-ab/toy | uniq.one_pattern | 101.4 | 10.8 | 5.0 | 4.0 | 4.7 | 5.0 | 1.4 | 4 | 4 |
| graph-ab/toy | uniq.two_clauses | 83.3 | 7.9 | 3.4 | 3.2 | 2.5 | 3.4 | 1.0 | 3 | 3 |
| graph-ab/toy | var.cycle | 160.9 | 30.2 | 6.0 | 5.3 | 17.3 | 10.2 | 6.0 | 13 | 15 |
| graph-ab/toy | var.undirected | 264.8 | 58.7 | 6.6 | 7.3 | 31.0 | 13.3 | 9.7 | 21 | 3 |
| graph-ab/toy | var.zero | 75.1 | 11.7 | 3.0 | 3.6 | 3.1 | 2.9 | 0.9 | 4 | 2 |
| labels-large-n1 | labels.filter_count | 75.7 | 12.6 | 5,175.9 | -262.7 | 6.8 | 5,152.6 | -183.7 | 954 | 954 |
| labels-large-n1 | labels.hop_count | 56.1 | 8.3 | 79.1 | 2.0 | 4.6 | 79.1 | -1.3 | 16 | 16 |
| labels-large-n1 | labels.point | 33.4 | 4.4 | 3.0 | 2.4 | 1.8 | 3.0 | 0.8 | 4 | 4 |
| labels-large-n1 | labels.top10 | 85.9 | 12.8 | 8,015.0 | -611.5 | 6.8 | 7,888.8 | -458.0 | 954 | 954 |
| labels-large-n2 | labels.filter_count | 79.8 | 13.3 | 5,855.6 | -231.9 | 12.2 | 6,034.2 | -341.0 | 957 | 957 |
| labels-large-n2 | labels.hop_count | 169.0 | 54.6 | 250.0 | -8.3 | 22.5 | 93,731 | 204.6 | 18 | 958 |
| labels-large-n2 | labels.point | 38.7 | 6.0 | 3.2 | 2.5 | 4.9 | 3.2 | 1.0 | 7 | 7 |
| labels-large-n2 | labels.top10 | 101.9 | 18.2 | 7,881.9 | -209.0 | 17.1 | 7,764.4 | -219.1 | 957 | 957 |
| labels-large-n4 | labels.filter_count | 85.8 | 14.2 | 6,252.1 | -686.3 | 14.6 | 6,549.4 | -907.3 | 957 | 957 |
| labels-large-n4 | labels.hop_count | 203.9 | 62.3 | 259.4 | -4.7 | 26.7 | 95,877 | -79.4 | 24 | 958 |
| labels-large-n4 | labels.point | 48.2 | 8.1 | 3.4 | 2.6 | 7.1 | 3.4 | 1.0 | 9 | 9 |
| labels-large-n4 | labels.top10 | 129.4 | 27.3 | 8,290.3 | -371.9 | 27.4 | 8,093.4 | -321.8 | 957 | 957 |
| labels-large-n8 | labels.filter_count | 116.2 | 20.4 | 6,022.2 | -483.6 | 26.1 | 6,226.7 | -593.0 | 961 | 961 |
| labels-large-n8 | labels.hop_count | 261.6 | 81.2 | 271.3 | 1.1 | 35.4 | 94,614 | -174.8 | 36 | 962 |
| labels-large-n8 | labels.point | 67.7 | 13.5 | 4.0 | 2.7 | 13.9 | 4.0 | 1.1 | 17 | 17 |
| labels-large-n8 | labels.top10 | 146.9 | 44.2 | 8,439.3 | -554.7 | 42.3 | 8,178.5 | -445.8 | 961 | 961 |
| labels-small-n1 | labels.filter_count | 36.7 | 5.3 | 473.5 | -27.7 | 2.6 | 473.6 | -25.4 | 89 | 89 |
| labels-small-n1 | labels.hop_count | 55.6 | 8.2 | 11.1 | 3.6 | 4.5 | 11.1 | 1.0 | 5 | 5 |
| labels-small-n1 | labels.point | 33.4 | 4.4 | 2.9 | 2.4 | 1.8 | 2.9 | 0.8 | 3 | 3 |
| labels-small-n1 | labels.top10 | 51.3 | 7.0 | 762.9 | -28.8 | 3.5 | 747.3 | -19.3 | 89 | 89 |
| labels-small-n2 | labels.filter_count | 41.7 | 7.1 | 558.2 | -12.9 | 6.3 | 592.2 | -25.1 | 91 | 91 |
| labels-small-n2 | labels.hop_count | 97.6 | 20.9 | 30.1 | 3.6 | 17.9 | 7,746.4 | -34.6 | 8 | 92 |
| labels-small-n2 | labels.point | 38.6 | 5.9 | 3.0 | 2.6 | 5.0 | 3.0 | 1.0 | 5 | 5 |
| labels-small-n2 | labels.top10 | 59.6 | 10.8 | 792.5 | -52.9 | 8.9 | 774.7 | -47.3 | 91 | 91 |
| labels-small-n4 | labels.filter_count | 50.0 | 8.9 | 557.8 | -72.7 | 8.6 | 591.6 | -84.2 | 93 | 93 |
| labels-small-n4 | labels.hop_count | 124.3 | 26.3 | 33.3 | 3.0 | 20.5 | 7,756.9 | -36.4 | 13 | 94 |
| labels-small-n4 | labels.point | 48.3 | 8.1 | 3.3 | 2.7 | 7.1 | 3.3 | 1.0 | 9 | 9 |
| labels-small-n4 | labels.top10 | 73.0 | 16.9 | 845.6 | -54.5 | 14.7 | 828.2 | -54.3 | 93 | 93 |
| labels-small-n8 | labels.filter_count | 67.9 | 12.6 | 520.1 | -26.5 | 14.9 | 540.7 | -34.9 | 97 | 97 |
| labels-small-n8 | labels.hop_count | 179.1 | 40.2 | 40.8 | 3.2 | 26.5 | 7,663.0 | -31.0 | 25 | 98 |
| labels-small-n8 | labels.point | 67.5 | 13.5 | 3.8 | 2.7 | 13.8 | 3.8 | 1.1 | 17 | 17 |
| labels-small-n8 | labels.top10 | 100.2 | 34.4 | 951.6 | -50.5 | 28.8 | 934.2 | -50.5 | 97 | 97 |
| ldbc-large | ldbc.fans | 114.1 | 15.7 | 15.5 | 7.0 | 8.7 | 15.4 | 2.4 | 88 | 88 |
| ldbc-large | ldbc.friend_post_tags | 175.8 | 32.7 | 382.7 | 34.5 | 21.5 | 341.2 | 21.9 | 1542 | 1542 |
| ldbc-large | ldbc.friends | 147.2 | 23.4 | 19.4 | 11.0 | 12.7 | 18.0 | 6.4 | 110 | 110 |
| ldbc-large | ldbc.friends_of_friends | 127.5 | 19.2 | 77.2 | 19.3 | 9.6 | 60.5 | 15.8 | 407 | 407 |
| ldbc-large | ldbc.long_posts | 48.3 | 8.4 | 3,301.6 | -226.5 | 4.6 | 3,296.3 | -224.1 | 876 | 876 |
| ldbc-large | ldbc.profile | 83.2 | 9.5 | 3.1 | 3.4 | 4.6 | 3.1 | 1.1 | 4 | 4 |
| ldbc-large | ldbc.reach2 | 123.4 | 23.8 | 72.1 | 17.3 | 14.3 | 60.9 | 11.1 | 443 | 443 |
| ldbc-large | ldbc.recent_posts | 81.7 | 10.0 | 9.0 | 6.2 | 4.4 | 8.7 | 2.1 | 35 | 35 |
| ldbc-small | ldbc.fans | 114.6 | 15.7 | 16.9 | 7.2 | 8.7 | 16.9 | 2.3 | 57 | 57 |
| ldbc-small | ldbc.friend_post_tags | 167.4 | 29.1 | 77.3 | 25.8 | 19.3 | 69.0 | 16.6 | 158 | 158 |
| ldbc-small | ldbc.friends | 146.1 | 23.0 | 14.0 | 9.0 | 12.3 | 13.0 | 4.8 | 59 | 59 |
| ldbc-small | ldbc.friends_of_friends | 119.7 | 17.2 | 28.8 | 7.9 | 8.4 | 22.7 | 4.5 | 94 | 94 |
| ldbc-small | ldbc.long_posts | 36.8 | 5.3 | 283.5 | -32.8 | 2.5 | 283.9 | -33.9 | 85 | 85 |
| ldbc-small | ldbc.profile | 83.4 | 9.5 | 3.1 | 3.3 | 4.6 | 3.1 | 1.1 | 4 | 4 |
| ldbc-small | ldbc.reach2 | 117.0 | 21.5 | 29.6 | 5.7 | 12.6 | 24.2 | 2.3 | 107 | 107 |
| ldbc-small | ldbc.recent_posts | 82.2 | 10.1 | 7.8 | 6.2 | 4.5 | 7.6 | 2.0 | 17 | 17 |
| tpch-large | tpch.by_nation | 232.0 | 51.8 | 18,712 | -769.2 | 37.8 | 17,462 | -495.4 | 22676 | 22676 |
| tpch-large | tpch.by_region | 95.9 | 14.8 | 2,627.3 | -277.9 | 9.2 | 2,127.4 | -230.1 | 40 | 40 |
| tpch-large | tpch.orders_of | 76.5 | 9.0 | 4.6 | 3.9 | 3.7 | 4.3 | 1.2 | 19 | 17 |
| tpch-large | tpch.orders_with_part | 105.2 | 12.1 | 15.0 | 6.3 | 6.2 | 14.7 | 2.9 | 126 | 126 |
| tpch-large | tpch.point | 42.7 | 5.1 | 3.0 | 2.5 | 2.0 | 3.0 | 0.9 | 3 | 3 |
| tpch-large | tpch.revenue_of | 104.7 | 12.7 | 6.6 | 4.4 | 5.8 | 6.4 | 1.2 | 30 | 30 |
| tpch-large | tpch.segment_scan | 47.3 | 6.9 | 617.5 | -37.0 | 3.5 | 603.6 | -39.0 | 176 | 176 |
| tpch-large | tpch.top_orders | 83.1 | 12.5 | 6,783.5 | -478.8 | 7.6 | 6,727.5 | -404.8 | 1221 | 1221 |
| tpch-small | tpch.by_nation | 152.1 | 26.5 | 1,648.2 | -121.1 | 17.8 | 1,546.1 | -113.2 | 2298 | 2298 |
| tpch-small | tpch.by_region | 92.0 | 13.7 | 260.1 | -20.7 | 8.2 | 213.6 | -34.1 | 8 | 8 |
| tpch-small | tpch.orders_of | 76.6 | 9.0 | 5.0 | 4.0 | 3.7 | 4.7 | 1.3 | 15 | 14 |
| tpch-small | tpch.orders_with_part | 105.3 | 12.0 | 13.4 | 6.0 | 6.1 | 13.0 | 2.7 | 98 | 98 |
| tpch-small | tpch.point | 42.8 | 5.2 | 2.9 | 2.6 | 2.1 | 2.9 | 0.9 | 3 | 3 |
| tpch-small | tpch.revenue_of | 105.9 | 12.9 | 7.3 | 4.5 | 5.9 | 7.1 | 1.3 | 35 | 35 |
| tpch-small | tpch.segment_scan | 46.2 | 6.7 | 61.2 | 1.9 | 3.3 | 61.1 | -0.2 | 20 | 20 |
| tpch-small | tpch.top_orders | 45.8 | 6.5 | 616.1 | -52.9 | 3.3 | 613.1 | -46.1 | 120 | 120 |

Execution alone, the figure R3 decides on (step every row, prepared statement), with R3's limit as a ratio for the pair and the reading of its interval:

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p | R3 limit | R3 |
|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 4.1 | 4.3 | 0.972 | 0.952 to 0.988 | 0.0022 | 5.686 | within |
| agent-corpus/agent | agent.count_per_topic | 10 | 5.0 | 5.0 | 1.017 | 0.996 to 1.025 | 0.121 | 5.039 | within |
| agent-corpus/agent | agent.default_role | 10 | 3.8 | 3.8 | 1.007 | 0.991 to 1.028 | 0.199 | 6.263 | within |
| agent-corpus/agent | agent.friends_of_friends | 10 | 4.7 | 4.5 | 1.036 | 1.018 to 1.047 | 0.000583 | 5.435 | within |
| agent-corpus/agent | agent.importance_bucket | 10 | 3.9 | 3.9 | 1.006 | 0.993 to 1.031 | 0.226 | 6.187 | within |
| agent-corpus/agent | agent.important | 10 | 3.6 | 3.6 | 1.001 | 0.984 to 1.020 | 0.364 | 6.594 | within |
| agent-corpus/agent | agent.last_messages | 10 | 5.2 | 5.3 | 0.995 | 0.981 to 1.008 | 0.241 | 4.804 | within |
| agent-corpus/agent | agent.mentions_between | 10 | 4.7 | 4.6 | 1.012 | 0.988 to 1.024 | 0.162 | 5.332 | within |
| agent-corpus/agent | agent.people_on_topic | 10 | 4.9 | 5.0 | 0.985 | 0.971 to 1.002 | 0.0172 | 5.003 | within |
| agent-corpus/agent | agent.preferences | 10 | 3.8 | 3.8 | 1.007 | 0.984 to 1.024 | 0.677 | 6.278 | within |
| agent-corpus/agent | agent.recall_topic | 10 | 4.7 | 4.7 | 0.997 | 0.983 to 1.012 | 0.521 | 5.285 | within |
| agent-corpus/agent | agent.recent_memories | 10 | 5.6 | 5.5 | 1.009 | 0.994 to 1.021 | 0.186 | 4.614 | within |
| agent-corpus/agent | agent.search_text | 10 | 3.5 | 3.5 | 1.004 | 0.982 to 1.032 | 0.326 | 6.729 | within |
| agent-corpus/agent | agent.thread_after | 10 | 7.4 | 8.0 | 0.925 | 0.918 to 0.948 | 0.00018 | 3.488 | within |
| agent-corpus/agent | agent.topics_without_memories | 10 | 3.3 | 3.7 | 0.891 | 0.886 to 0.908 | 0.000183 | 6.451 | within |
| agent-corpus/agent | agent.who_do_i_know | 10 | 3.8 | 3.8 | 1.010 | 0.991 to 1.023 | 0.212 | 6.253 | within |
| graph-ab/memory0 | own.s12 | 10 | 3.9 | 3.8 | 1.010 | 0.997 to 1.028 | 0.082 | 6.203 | within |
| graph-ab/memory0 | own.s13 | 10 | 5.4 | 4.2 | 1.282 | 1.253 to 1.293 | 0.000183 | 5.792 | within |
| graph-ab/memory0 | own.s14 | 10 | 4.4 | 5.0 | 0.887 | 0.877 to 0.898 | 0.000183 | 5.035 | within |
| graph-ab/memory0 | own.used | 10 | 3.0 | 3.0 | 1.016 | 0.983 to 1.036 | 0.151 | 7.689 | within |
| graph-ab/toy | agg.empty | 10 | 3.1 | 3.1 | 0.998 | 0.986 to 1.020 | 0.791 | 7.504 | within |
| graph-ab/toy | dir.selfloop | 10 | 3.4 | 3.4 | 0.998 | 0.988 to 1.022 | 0.545 | 6.851 | within |
| graph-ab/toy | dir.two_hop | 10 | 6.2 | 6.0 | 1.033 | 1.009 to 1.049 | 0.00514 | 4.354 | within |
| graph-ab/toy | null.in | 10 | 3.4 | 3.3 | 1.005 | 0.997 to 1.017 | 0.151 | 6.997 | within |
| graph-ab/toy | null.literals | 10 | 0.1 | 0.1 | 1.000 | 0.917 to 1.073 | 0.819 | 170.492 | within |
| graph-ab/toy | null.neq | 10 | 3.1 | 3.1 | 1.007 | 0.997 to 1.017 | 0.0636 | 7.547 | within |
| graph-ab/toy | null.order | 10 | 3.9 | 3.9 | 0.999 | 0.985 to 1.025 | 0.762 | 6.128 | within |
| graph-ab/toy | opt.count | 10 | 4.7 | 4.7 | 1.018 | 1.001 to 1.027 | 0.0113 | 5.299 | within |
| graph-ab/toy | opt.where | 10 | 4.2 | 4.0 | 1.035 | 1.014 to 1.051 | 0.00101 | 5.959 | within |
| graph-ab/toy | opt.whole | 10 | 8.1 | 8.1 | 0.994 | 0.975 to 1.020 | 0.623 | 3.469 | within |
| graph-ab/toy | param.list | 10 | 5.1 | 5.1 | 1.002 | 0.977 to 1.032 | 0.705 | 4.903 | within |
| graph-ab/toy | param.quote | 10 | 3.0 | 3.0 | 1.007 | 0.996 to 1.015 | 0.273 | 7.780 | within |
| graph-ab/toy | str.contains | 10 | 3.1 | 3.1 | 1.004 | 0.994 to 1.017 | 0.241 | 7.479 | within |
| graph-ab/toy | type.int_string | 10 | 2.9 | 2.7 | 1.084 | 1.071 to 1.096 | 0.000183 | 8.427 | within |
| graph-ab/toy | uniq.comma | 10 | 4.3 | 4.3 | 1.002 | 0.985 to 1.023 | 0.545 | 5.639 | within |
| graph-ab/toy | uniq.nodes_repeat | 10 | 5.2 | 5.2 | 1.013 | 1.006 to 1.028 | 0.00726 | 4.868 | within |
| graph-ab/toy | uniq.one_pattern | 10 | 5.0 | 5.0 | 1.007 | 0.997 to 1.021 | 0.29 | 4.994 | within |
| graph-ab/toy | uniq.two_clauses | 10 | 3.4 | 3.4 | 1.011 | 1.001 to 1.020 | 0.0376 | 6.869 | within |
| graph-ab/toy | var.cycle | 10 | 6.0 | 10.2 | 0.585 | 0.578 to 0.592 | 0.000183 | 2.966 | within |
| graph-ab/toy | var.undirected | 10 | 6.6 | 13.3 | 0.498 | 0.484 to 0.518 | 0.000182 | 2.503 | within |
| graph-ab/toy | var.zero | 10 | 3.0 | 2.9 | 1.050 | 1.036 to 1.057 | 0.000181 | 7.935 | within |
| labels-large-n1 | labels.filter_count | 10 | 5,175.9 | 5,152.6 | 1.005 | 0.931 to 1.080 | 0.85 | 1.250 | within |
| labels-large-n1 | labels.hop_count | 10 | 79.1 | 79.1 | 1.000 | 0.862 to 1.146 | 0.521 | 1.250 | within |
| labels-large-n1 | labels.point | 10 | 3.0 | 3.0 | 1.002 | 0.989 to 1.028 | 0.212 | 7.707 | within |
| labels-large-n1 | labels.top10 | 10 | 8,015.0 | 7,888.8 | 1.016 | 0.957 to 1.055 | 0.473 | 1.250 | within |
| labels-large-n2 | labels.filter_count | 10 | 5,855.6 | 6,034.2 | 0.970 | 0.865 to 1.077 | 0.212 | 1.250 | within |
| labels-large-n2 | labels.hop_count | 10 | 250.0 | 93,731 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n2 | labels.point | 10 | 3.2 | 3.2 | 1.000 | 0.972 to 1.033 | 0.91 | 7.339 | within |
| labels-large-n2 | labels.top10 | 10 | 7,881.9 | 7,764.4 | 1.015 | 0.990 to 1.040 | 0.162 | 1.250 | within |
| labels-large-n4 | labels.filter_count | 10 | 6,252.1 | 6,549.4 | 0.955 | 0.895 to 1.038 | 0.064 | 1.250 | within |
| labels-large-n4 | labels.hop_count | 10 | 259.4 | 95,877 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n4 | labels.point | 10 | 3.4 | 3.4 | 1.002 | 0.962 to 1.041 | 0.762 | 6.882 | within |
| labels-large-n4 | labels.top10 | 10 | 8,290.3 | 8,093.4 | 1.024 | 0.974 to 1.070 | 0.212 | 1.250 | within |
| labels-large-n8 | labels.filter_count | 10 | 6,022.2 | 6,226.7 | 0.967 | 0.910 to 1.044 | 0.307 | 1.250 | within |
| labels-large-n8 | labels.hop_count | 10 | 271.3 | 94,614 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n8 | labels.point | 10 | 4.0 | 4.0 | 1.001 | 0.983 to 1.014 | 1 | 5.985 | within |
| labels-large-n8 | labels.top10 | 10 | 8,439.3 | 8,178.5 | 1.032 | 1.008 to 1.044 | 0.0058 | 1.250 | within |
| labels-small-n1 | labels.filter_count | 10 | 473.5 | 473.6 | 1.000 | 0.895 to 1.124 | 0.791 | 1.250 | within |
| labels-small-n1 | labels.hop_count | 10 | 11.1 | 11.1 | 1.003 | 0.908 to 1.104 | 0.85 | 2.801 | within |
| labels-small-n1 | labels.point | 10 | 2.9 | 2.9 | 1.014 | 0.992 to 1.024 | 0.104 | 7.954 | within |
| labels-small-n1 | labels.top10 | 10 | 762.9 | 747.3 | 1.021 | 0.971 to 1.067 | 0.307 | 1.250 | within |
| labels-small-n2 | labels.filter_count | 10 | 558.2 | 592.2 | 0.942 | 0.809 to 1.111 | 0.089 | 1.250 | within |
| labels-small-n2 | labels.hop_count | 10 | 30.1 | 7,746.4 | 0.004 | 0.004 to 0.004 | 0.000183 | 1.250 | within |
| labels-small-n2 | labels.point | 10 | 3.0 | 3.0 | 1.000 | 0.991 to 1.009 | 0.623 | 7.625 | within |
| labels-small-n2 | labels.top10 | 10 | 792.5 | 774.7 | 1.023 | 0.987 to 1.051 | 0.0173 | 1.250 | within |
| labels-small-n4 | labels.filter_count | 10 | 557.8 | 591.6 | 0.943 | 0.863 to 1.047 | 0.14 | 1.250 | within |
| labels-small-n4 | labels.hop_count | 10 | 33.3 | 7,756.9 | 0.004 | 0.004 to 0.004 | 0.000183 | 1.250 | within |
| labels-small-n4 | labels.point | 10 | 3.3 | 3.3 | 0.992 | 0.980 to 1.007 | 0.173 | 7.057 | within |
| labels-small-n4 | labels.top10 | 10 | 845.6 | 828.2 | 1.021 | 1.004 to 1.039 | 0.0058 | 1.250 | within |
| labels-small-n8 | labels.filter_count | 10 | 520.1 | 540.7 | 0.962 | 0.858 to 1.061 | 0.241 | 1.250 | within |
| labels-small-n8 | labels.hop_count | 10 | 40.8 | 7,663.0 | 0.005 | 0.005 to 0.005 | 0.000183 | 1.250 | within |
| labels-small-n8 | labels.point | 10 | 3.8 | 3.8 | 1.000 | 0.982 to 1.019 | 0.91 | 6.221 | within |
| labels-small-n8 | labels.top10 | 10 | 951.6 | 934.2 | 1.019 | 1.011 to 1.028 | 0.00361 | 1.250 | within |
| ldbc-large | ldbc.fans | 10 | 15.5 | 15.4 | 1.007 | 0.981 to 1.028 | 0.307 | 2.296 | within |
| ldbc-large | ldbc.friend_post_tags | 10 | 382.7 | 341.2 | 1.122 | 1.092 to 1.168 | 0.000183 | 1.250 | within |
| ldbc-large | ldbc.friends | 10 | 19.4 | 18.0 | 1.080 | 1.074 to 1.086 | 0.000183 | 2.114 | within |
| ldbc-large | ldbc.friends_of_friends | 10 | 77.2 | 60.5 | 1.276 | 1.223 to 1.349 | 0.000183 | 1.250 | gray |
| ldbc-large | ldbc.long_posts | 10 | 3,301.6 | 3,296.3 | 1.002 | 0.943 to 1.059 | 0.91 | 1.250 | within |
| ldbc-large | ldbc.profile | 10 | 3.1 | 3.1 | 1.000 | 0.990 to 1.006 | 0.82 | 7.429 | within |
| ldbc-large | ldbc.reach2 | 10 | 72.1 | 60.9 | 1.184 | 1.101 to 1.275 | 0.000183 | 1.250 | gray |
| ldbc-large | ldbc.recent_posts | 10 | 9.0 | 8.7 | 1.024 | 1.009 to 1.033 | 0.00101 | 3.287 | within |
| ldbc-small | ldbc.fans | 10 | 16.9 | 16.9 | 1.000 | 0.977 to 1.028 | 0.91 | 2.184 | within |
| ldbc-small | ldbc.friend_post_tags | 10 | 77.3 | 69.0 | 1.120 | 1.092 to 1.162 | 0.000183 | 1.250 | within |
| ldbc-small | ldbc.friends | 10 | 14.0 | 13.0 | 1.077 | 1.064 to 1.088 | 0.000183 | 2.538 | within |
| ldbc-small | ldbc.friends_of_friends | 10 | 28.8 | 22.7 | 1.270 | 1.181 to 1.372 | 0.000183 | 1.882 | within |
| ldbc-small | ldbc.long_posts | 10 | 283.5 | 283.9 | 0.998 | 0.862 to 1.161 | 0.97 | 1.250 | within |
| ldbc-small | ldbc.profile | 10 | 3.1 | 3.1 | 1.003 | 0.985 to 1.017 | 0.821 | 7.462 | within |
| ldbc-small | ldbc.reach2 | 10 | 29.6 | 24.2 | 1.226 | 1.130 to 1.314 | 0.000183 | 1.827 | within |
| ldbc-small | ldbc.recent_posts | 10 | 7.8 | 7.6 | 1.019 | 1.002 to 1.031 | 0.00319 | 3.628 | within |
| tpch-large | tpch.by_nation | 10 | 18,712 | 17,462 | 1.072 | 1.026 to 1.144 | 0.000769 | 1.250 | within |
| tpch-large | tpch.by_region | 10 | 2,627.3 | 2,127.4 | 1.235 | 1.123 to 1.368 | 0.00033 | 1.250 | gray |
| tpch-large | tpch.orders_of | 10 | 4.6 | 4.3 | 1.062 | 1.047 to 1.071 | 0.000183 | 5.664 | within |
| tpch-large | tpch.orders_with_part | 10 | 15.0 | 14.7 | 1.022 | 1.015 to 1.035 | 0.000583 | 2.361 | within |
| tpch-large | tpch.point | 10 | 3.0 | 3.0 | 1.003 | 0.987 to 1.019 | 0.545 | 7.752 | within |
| tpch-large | tpch.revenue_of | 10 | 6.6 | 6.4 | 1.030 | 1.021 to 1.039 | 0.00219 | 4.141 | within |
| tpch-large | tpch.segment_scan | 10 | 617.5 | 603.6 | 1.023 | 0.944 to 1.074 | 0.623 | 1.250 | within |
| tpch-large | tpch.top_orders | 10 | 6,783.5 | 6,727.5 | 1.008 | 0.958 to 1.050 | 0.734 | 1.250 | within |
| tpch-small | tpch.by_nation | 10 | 1,648.2 | 1,546.1 | 1.066 | 1.013 to 1.137 | 0.00361 | 1.250 | within |
| tpch-small | tpch.by_region | 10 | 260.1 | 213.6 | 1.218 | 1.108 to 1.342 | 0.000183 | 1.250 | gray |
| tpch-small | tpch.orders_of | 10 | 5.0 | 4.7 | 1.052 | 1.042 to 1.070 | 0.00131 | 5.236 | within |
| tpch-small | tpch.orders_with_part | 10 | 13.4 | 13.0 | 1.029 | 0.999 to 1.056 | 0.0211 | 2.538 | within |
| tpch-small | tpch.point | 10 | 2.9 | 2.9 | 0.999 | 0.987 to 1.020 | 0.91 | 7.800 | within |
| tpch-small | tpch.revenue_of | 10 | 7.3 | 7.1 | 1.031 | 1.020 to 1.043 | 0.00283 | 3.834 | within |
| tpch-small | tpch.segment_scan | 10 | 61.2 | 61.1 | 1.001 | 0.938 to 1.054 | 0.91 | 1.250 | within |
| tpch-small | tpch.top_orders | 10 | 616.1 | 613.1 | 1.005 | 0.951 to 1.050 | 0.385 | 1.250 | within |

R3's verdicts:

| rule | limit | checked | within | gray | over | which gray | which over |
|---|---|---|---|---|---|---|---|
| R3 time, per pair | ≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval | 105 | 101 | 4 | 0 | `ldbc.friends_of_friends` (ldbc-large, 1.276), `ldbc.reach2` (ldbc-large, 1.184), `tpch.by_region` (tpch-large, 1.235), `tpch.by_region` (tpch-small, 1.218) | none |
| R3 geometric mean | 16 large TPC-H and LDBC pairs ≤ 1.10×, whole 95% interval | 1 | 1 | 0 | 0 |  |  |

A/A check: 32 of 32 intervals contain 1.

<details><summary>The A/A arm, end to end and execution alone</summary>

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 23.7 | 23.7 | 1.000 | 0.994 to 1.005 | 0.85 |
| ldbc-large | ldbc.friend_post_tags | 10 | 328.8 | 328.6 | 1.001 | 0.991 to 1.008 | 0.85 |
| ldbc-large | ldbc.friends | 10 | 30.4 | 30.4 | 1.000 | 0.995 to 1.006 | 0.734 |
| ldbc-large | ldbc.friends_of_friends | 10 | 66.9 | 66.7 | 1.003 | 0.958 to 1.047 | 0.734 |
| ldbc-large | ldbc.long_posts | 10 | 3,312.8 | 3,346.7 | 0.990 | 0.935 to 1.061 | 0.791 |
| ldbc-large | ldbc.profile | 10 | 8.0 | 8.0 | 0.999 | 0.986 to 1.011 | 0.521 |
| ldbc-large | ldbc.reach2 | 10 | 68.3 | 68.4 | 0.999 | 0.988 to 1.008 | 0.97 |
| ldbc-large | ldbc.recent_posts | 10 | 13.9 | 13.9 | 1.000 | 0.978 to 1.013 | 0.762 |
| tpch-large | tpch.by_nation | 10 | 17,223 | 17,177 | 1.003 | 0.981 to 1.037 | 0.734 |
| tpch-large | tpch.by_region | 10 | 2,123.9 | 2,107.7 | 1.008 | 0.910 to 1.104 | 0.91 |
| tpch-large | tpch.orders_of | 10 | 8.1 | 8.2 | 1.000 | 0.989 to 1.009 | 0.677 |
| tpch-large | tpch.orders_with_part | 10 | 21.7 | 21.7 | 1.000 | 0.992 to 1.010 | 1 |
| tpch-large | tpch.point | 10 | 5.5 | 5.5 | 1.001 | 0.984 to 1.016 | 0.94 |
| tpch-large | tpch.revenue_of | 10 | 11.7 | 11.7 | 0.999 | 0.989 to 1.010 | 0.791 |
| tpch-large | tpch.segment_scan | 10 | 635.8 | 636.8 | 0.998 | 0.982 to 1.016 | 0.97 |
| tpch-large | tpch.top_orders | 10 | 6,603.6 | 6,548.9 | 1.008 | 0.942 to 1.067 | 0.85 |

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 15.3 | 15.3 | 0.997 | 0.976 to 1.017 | 0.623 |
| ldbc-large | ldbc.friend_post_tags | 10 | 313.5 | 312.5 | 1.003 | 0.979 to 1.030 | 0.521 |
| ldbc-large | ldbc.friends | 10 | 17.5 | 17.6 | 0.995 | 0.974 to 1.014 | 0.496 |
| ldbc-large | ldbc.friends_of_friends | 10 | 55.5 | 55.5 | 1.001 | 0.984 to 1.017 | 0.623 |
| ldbc-large | ldbc.long_posts | 10 | 3,364.6 | 3,365.5 | 1.000 | 0.959 to 1.042 | 0.97 |
| ldbc-large | ldbc.profile | 10 | 3.1 | 3.1 | 1.002 | 0.965 to 1.038 | 1 |
| ldbc-large | ldbc.reach2 | 10 | 59.4 | 59.4 | 1.001 | 0.929 to 1.072 | 0.791 |
| ldbc-large | ldbc.recent_posts | 10 | 8.5 | 8.5 | 1.000 | 0.994 to 1.005 | 0.762 |
| tpch-large | tpch.by_nation | 10 | 17,230 | 17,237 | 1.000 | 0.965 to 1.031 | 0.85 |
| tpch-large | tpch.by_region | 10 | 1,951.1 | 1,943.8 | 1.004 | 0.860 to 1.172 | 0.91 |
| tpch-large | tpch.orders_of | 10 | 4.2 | 4.2 | 0.998 | 0.987 to 1.006 | 0.65 |
| tpch-large | tpch.orders_with_part | 10 | 14.3 | 14.3 | 0.999 | 0.986 to 1.013 | 1 |
| tpch-large | tpch.point | 10 | 2.9 | 2.9 | 0.999 | 0.983 to 1.017 | 0.82 |
| tpch-large | tpch.revenue_of | 10 | 6.2 | 6.2 | 0.999 | 0.989 to 1.011 | 0.623 |
| tpch-large | tpch.segment_scan | 10 | 627.3 | 627.4 | 1.000 | 0.940 to 1.064 | 1 |
| tpch-large | tpch.top_orders | 10 | 6,377.7 | 6,413.0 | 0.994 | 0.922 to 1.079 | 0.791 |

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
| tpch-small | 8.5 |

Load time and file size of each workload (median over the repetitions):

| workload | loads | load ms | file bytes |
|---|---|---|---|
| labels-large-n1 | 10 | 260.4 | 6168576 |
| labels-large-n2 | 10 | 291.1 | 6230016 |
| labels-large-n4 | 10 | 377.8 | 6111232 |
| labels-large-n8 | 10 | 526.1 | 6148096 |
| labels-small-n1 | 10 | 92.0 | 573440 |
| labels-small-n2 | 10 | 134.3 | 585728 |
| labels-small-n4 | 10 | 206.5 | 602112 |
| labels-small-n8 | 10 | 328.2 | 647168 |
| ldbc-large | 10 | 1597.3 | 31825920 |
| ldbc-small | 10 | 394.9 | 2932736 |
| tpch-large | 10 | 2097.7 | 45916160 |
| tpch-small | 10 | 396.1 | 4395008 |
<!-- study:end -->

## Sources

The compiler at the commit named in the results, `crates/humemdb-conformance/fixtures`, and `docs/research/experiments/graph-ab/results/raw/cases.json` for the A/B's hand-written SQL. The report script is [`experiments/overhead/report.py`](experiments/overhead/report.py), and the raw results are in [`experiments/overhead/results`](experiments/overhead/results/) (CI runs in `ci-*`, the timed study of 2026-12-01 in `timed-laptop-20261201`).
