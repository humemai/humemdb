# Overhead of humemdb-cypher against hand-written SQL

Research note for [#96](https://github.com/humemai/humemdb/issues/96), 2026-11-30. It asks what `humemdb-cypher` adds over the SQL a developer would write by hand for the same question on the same SQLite tables, and what one label over several tables costs against the same rows in one table (the `UNION ALL` of the [decision of 2026-11-30](../README.md#decided-on-2026-11-30)).

## Answer

Compile time is not the cost: every statement compiles far under the 1 ms limit (the largest median is 746.1 µs, the largest peak allocation 149 KiB), so R1 holds.

The first run crossed R3 where SQLite could not flatten the compiled SQL: its inner subqueries carried every property and id of the path, and it joined node tables whose key was all it read. The renderer now carries only the columns read, skips the join to a node table whose key alone is read when the reference is enforced, and drops a last projection that only renames ([#115](https://github.com/humemai/humemdb/issues/115)). The geometric mean over the 16 large TPC-H and LDBC pairs went from 1.12 to 1.06, within the 1.10 of R3. `ldbc.friends_of_friends` went from 1.65 to 1.25, `ldbc.reach2` from 1.53 to 1.03, and `labels.top10` from about 1.5 to 1.01, with the same VM steps as the hand-written `UNION ALL`. One pair stays over R3: `tpch.by_region` at 1.30 in the latest run, with the same plan and pages as by hand and 1.06 times the VM steps. Cypher groups by the region name, a text, where the hand-written SQL groups by the integer key; that this is the cause is inferred, not measured.

A second round of #115 brought R4 within its limit. `RETURN DISTINCT ... ORDER BY` kept its rows in a temporary B-tree and sorted them again, because SQLite turns `DISTINCT` under the same `ORDER BY` into one `GROUP BY` only when the sort carries no `NULLS LAST`; the renderer now writes that `GROUP BY` itself, with a null test before each sort key so that nulls stay where Cypher puts them. `count(DISTINCT f)` over the lengths of a variable-length path is now `count(f)` over a `UNION`, as written by hand, when the filters fix every other column to one value. Memory went from 101 to 4 KiB for both `friends_of_friends` pairs and from 96 to 8 KiB for `ldbc.reach2`, the same as by hand. It costs VM steps: `ldbc.reach2` runs 7,045 against 4,878 by hand (3,388 before) and its time went from 1.03 to 1.19, `ldbc.friends_of_friends` 5,996 against 4,648 (3,300 before) at 1.26, within R3 since the hand-written median is under 50 µs; the geometric mean is 1.07. The 96 KiB was the same at both sizes, so it is SQLite's fixed page cache of a temporary B-tree (inferred, not measured), not a cost that grows with the rows. The timed study decides whether the memory is worth these steps. `own.s12` now reads the foreign key column of the fact itself in place of a correlated `NOT EXISTS`, as by hand (52 VM steps against 46).

Still over a limit: R3 for `tpch.by_region` (kept, decided in [#115](https://github.com/humemai/humemdb/issues/115)) and R5 for the variable-length and undirected forms below. The memory and page counts do not depend on the runner. The times come from shared CI runners and are indicative until the timed study.

One label over several tables: the compiled form pushes filters and joins into each branch, so over 8 tables a point lookup costs 1.15 times one table, a filtered scan 1.09, and the top 10 by a sort 1.03. A hop with a filter on the far end costs 3.46 times (eight index probes in place of one), within the page limit, and the hand-written `UNION ALL` view is slower than the compiled form there. By rule L the mapping stays as decided, and the documentation should state the cost per table.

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

- R1 holds, so the bindings need no cache of compiled programs for the sake of compile time.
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

## Sources

The compiler at the commit named in the results, `crates/humemdb-conformance/fixtures`, and `docs/research/experiments/graph-ab/results/raw/cases.json` for the A/B's hand-written SQL. The report script is [`experiments/overhead/report.py`](experiments/overhead/report.py), and the raw results are in [`experiments/overhead/results`](experiments/overhead/results/).
