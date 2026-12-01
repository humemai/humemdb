# Overhead of humemdb-cypher against hand-written SQL

Research note for [#96](https://github.com/humemai/humemdb/issues/96), 2026-11-30. It asks what `humemdb-cypher` adds over the SQL a developer would write by hand for the same question on the same SQLite tables, and what one label over several tables costs against the same rows in one table (the `UNION ALL` of the [decision of 2026-11-30](../README.md#decided-on-2026-11-30)).

## Answer

Compile time is not the cost: every statement compiles far under the 1 ms limit (the largest median is 746.1 µs, the largest peak allocation 149 KiB), so R1 holds.

The first run crossed R3 where SQLite could not flatten the compiled SQL: its inner subqueries carried every property and id of the path, and it joined node tables whose key was all it read. The renderer now carries only the columns read, skips the join to a node table whose key alone is read when the reference is enforced, and drops a last projection that only renames ([#115](https://github.com/humemai/humemdb/issues/115)). The geometric mean over the 16 large TPC-H and LDBC pairs went from 1.12 to 1.06, within the 1.10 of R3. `ldbc.friends_of_friends` went from 1.65 to 1.25, `ldbc.reach2` from 1.53 to 1.03, and `labels.top10` from about 1.5 to 1.01, with the same VM steps as the hand-written `UNION ALL`. One pair stays over R3: `tpch.by_region` at 1.30 in the latest run, with the same plan and pages as by hand and 1.06 times the VM steps. Cypher groups by the region name, a text, where the hand-written SQL groups by the integer key; that this is the cause is inferred, not measured.

A second round of #115 brought R4 within its limit. `RETURN DISTINCT ... ORDER BY` kept its rows in a temporary B-tree and sorted them again, because SQLite turns `DISTINCT` under the same `ORDER BY` into one `GROUP BY` only when the sort carries no `NULLS LAST`; the renderer now writes that `GROUP BY` itself, with a null test before each sort key so that nulls stay where Cypher puts them. `count(DISTINCT f)` over the lengths of a variable-length path is now `count(f)` over a `UNION`, as written by hand, when the filters fix every other column to one value. Memory went from 101 to 4 KiB for both `friends_of_friends` pairs and from 96 to 8 KiB for `ldbc.reach2`, the same as by hand. It costs VM steps: `ldbc.reach2` runs 7,045 against 4,878 by hand (3,388 before) and its time went from 1.03 to 1.19, `ldbc.friends_of_friends` 5,996 against 4,648 (3,300 before) at 1.26, within R3 since the hand-written median is under 50 µs; the geometric mean is 1.07. The 96 KiB was the same at both sizes, so it is SQLite's fixed page cache of a temporary B-tree (inferred, not measured), not a cost that grows with the rows. The timed study decides whether the memory is worth these steps. `own.s12` now reads the foreign key column of the fact itself in place of a correlated `NOT EXISTS`, as by hand (52 VM steps against 46).

Still over a limit: R3 for `tpch.by_region` (kept, decided in [#115](https://github.com/humemai/humemdb/issues/115)) and R5 for the variable-length and undirected forms below. The memory and page counts do not depend on the runner. The times come from shared CI runners and are indicative until the timed study.

One label over several tables: the compiled form pushes filters and joins into each branch, so over 8 tables a point lookup costs 1.15 times one table, a filtered scan 1.09, and the top 10 by a sort 1.03. A hop with a filter on the far end costs 3.46 times (eight index probes in place of one), within the page limit, and the hand-written `UNION ALL` view is slower than the compiled form there. By rule L the mapping stays as decided, and the documentation should state the cost per table.

The timed study ran three times on the laptop ([below](#run-of-2026-12-01-on-the-laptop)). The first run, beside a DuckDB study with growing throttle counters, decides nothing; its files stay in [`timed-laptop-20261201`](experiments/overhead/results/timed-laptop-20261201/). The second run ([`timed-laptop-20261201-r2`](experiments/overhead/results/timed-laptop-20261201-r2/)) and the third, which adds a warm arm through the cache of compiled programs ([#131](https://github.com/humemai/humemdb/issues/131), generated below), are valid by the rule written before them (each lane ran alone and its throttle counters did not grow). Execution alone, the third run's geometric mean over the 16 large TPC-H and LDBC pairs is 1.066 (bootstrap 95% 1.054 to 1.078), within 1.10, and no pair is over R3 (101 of 105 within, 4 gray); the second run gave 1.064 (1.053 to 1.081). So R3, the speed gate of the first release, holds on this host. 32 of 32 A/A intervals contain 1. End to end, for the 66 pairs whose hand-written median is under 50 µs, the compiled side takes 4.4 to 18.1 times as long when every call compiles (median 7.8) and 0.27 to 5.23 times as long with a warm cache (median 0.99); every timed warm call hit the cache (801,340 of 801,340). Warm end to end, the geometric mean over the 16 large pairs is 1.385 (bootstrap 95% 1.372 to 1.398), and read against R3's limits as a measurement, not a gate, 98 of 105 pairs are within, 3 gray, and 4 over; R3 itself decides on execution alone.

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
| steps | the compiled side is every step of its program, as `Database::cypher()` runs it: the `Check` steps in order, each stepped once (a row stops the statement), then the query. The checks run on every call, since no result of a check is kept, and are timed together with the query: in execution alone (what R3 decides on), end to end cold (compiled, prepared, and bound on every call), and end to end warm (inside `cypher()`, with their prepared statements cached). The plan, the pages, the counters, and the memory also cover them. A parameter check (`Parameter::check`) is not a step, and the cold arm does not apply it ([#224](https://github.com/humemai/humemdb/issues/224)) |
| missing pairs | every pair with hand-written SQL whose statement Neo4j answered must be compared, except 8 A/B cases: the hand-written SQL of `num.arithmetic`, `unknown.label`, `unknown.type`, and `unknown.property` does not run on the fixtures, and `humemdb-cypher` refuses `type.cross`, `var.long_chain`, `var.rel_list`, and `var.unbounded`. `report.py` fails when one is missing from any directory of an arm, and CI runs that check on tiny data for every pull request |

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
- Check steps ([#224](https://github.com/humemai/humemdb/issues/224)), written on 2026-12-01 before the first timed run that counts them: since [#219](https://github.com/humemai/humemdb/pull/219) a program can start with `Check` steps, and the compiled side runs and times them with its query in every arm (the method's `steps` row above). The harness read only the first step until then, so at a commit with #219 and without #224 the pairs with a check step are missing, and such a run does not check R3. A study in which an expected pair is missing from any repetition of any arm is not valid: `report.py` stops and writes nothing. The runs of 2026-12-01 at commits before #219 are not affected. The limits do not change.
- Owner rule of 2026-12-01 ([comment on #96](https://github.com/humemai/humemdb/issues/96#issuecomment-7281988937)): query latency means query in, results out, end to end, and the study reports that first. The harness times each side end to end (compile for the compiled side, prepare and bind, step every row and turn it into owned values) with the parts timed inside the same run, and `report.py --study` prints the end-to-end ratios first, then the parts beside them (results = the end-to-end step minus the step alone), then the execution ratio that R3 decides on, then the peak RSS of each part's process and the load time and file size of each workload. Routing and the DuckDB copy are not on this path (SQLite only), so they have no part here. The rules R1 to R5 and their limits are unchanged; the end-to-end figures are reported, not judged.
- Warm arm ([#131](https://github.com/humemai/humemdb/issues/131)), written on 2026-12-01 before its first timed run. In every repetition, after the A/A arm, every part runs again with `--warm 1` (`warm-N`): the same pairs and workloads in the same order, end to end only. The compiled side is one `cypher()` call on a connection of `Database::open_with` over the same file, with the workload's mapping declared so that it compiles the same SQL as the cold arm, after one untimed call per statement that fills the cache of compiled programs. The call includes what the API adds around the program: its savepoint, the mapping version, the cache lookup, `prepare_cached`, and the rows as `humemdb` values. The hand-written side is the cold arm's, unchanged, and the two sides are interleaved as in the cold arm within half the budget; both read the file in WAL mode, which `Database` sets. The harness records the cache's hits and misses around the timed calls and fails if a timed call does not hit, and a pair counts only when the cold arm compared it and its rows match. What it is compared against: the hand-written side end to end in the same arm (the ratio of the medians over the repetitions, with the same bootstrap 95% interval and Mann-Whitney p), shown beside the cold ratio of the same pair, and read against R3's limit for the pair (1.25, or 20 µs more when the hand-written median is under 50 µs) and the geometric mean of the large TPC-H and LDBC pairs against 1.10, within, gray, or over as for R3. This is a measurement, not a gate: R1 to R5 and their limits are unchanged, and R3 is still decided on execution alone. The cold arm and the A/A arm run as in the run of 2026-12-01, so their figures stay comparable with it.
- The lane and its cores are chosen when the study is queued. A laptop compare lane has two cores; the harness runs on one thread, so the second core takes the system's noise. `host.txt` records the lane, turbo and governor, and the throttle counters of the lane's cores at the start and the end.

### Run of 2026-12-01 on the laptop

The study ran on the laptop's compare lane `compare1` (two efficiency cores), with 10 repetitions and 10 A/A repetitions, three times: at commit `cc55efb6f9` first beside a DuckDB study on the other compare lane (raw outputs in [`experiments/overhead/results/timed-laptop-20261201`](experiments/overhead/results/timed-laptop-20261201/), not valid), then alone (raw outputs in [`experiments/overhead/results/timed-laptop-20261201-r2`](experiments/overhead/results/timed-laptop-20261201-r2/)); and at commit `5b4f1cae6e` alone with 10 warm repetitions as well (raw outputs in [`experiments/overhead/results/timed-laptop-20261201-warm`](experiments/overhead/results/timed-laptop-20261201-warm/)), the run generated below. Each folder holds the study's files as written, the lane's evidence and samples, and the per-process samples of the lane's sidecar packed as `sc.tar.gz`. Local paths in them are shortened to `$OUT`, `$CHECKOUT`, `$CARGO_TARGET_DIR`, and `~/`. Everything between the markers below is generated by `report.py --timed`.

How to read it:

- The cold end-to-end figures call `compile` on every call, so for a query that SQLite answers in a few microseconds, compile is most of the latency. The warm figures go through the `Database` connection's `cypher()` with its cache of compiled programs ([#131](https://github.com/humemai/humemdb/issues/131), built in [#136](https://github.com/humemai/humemdb/pull/136)) warmed by one untimed call per statement, and the report checks that every timed call hit the cache.
- R3 decides on execution alone, read with the host conditions in the first lines below. The third run is the one generated below: it ran alone on the host, its throttle counters did not grow, and it is valid; the second run, also valid, gave 1.064 (1.053 to 1.081) for execution alone. In the first run the throttle counters grew while a DuckDB study ran on the other lane, so that run decides nothing; its execution-alone geometric mean was 1.069 (1.056 to 1.081).
- `ldbc.reach2` reads gray, not over, so the open decision above keeps its recommendation.

<!-- study:begin -->
Generated by `report.py --timed results/timed-laptop-20261201-warm`: 10 repetitions of 7 parts and 10 A/A repetitions and 10 warm repetitions, commit 5b4f1cae6e, SQLite 3.54.1, release build, budget 1000 ms per pair, on Intel(R) Core(TM) Ultra X9 388H.

Host: lane `compare1`, cores 6-7 (`Cpus_allowed_list` 6-7), governor `powersave`, turbo on, 2026-11-30T20:21:46Z to 2026-11-30T20:55:37Z (34 min). Package temperature 42 °C at the start and 42 °C at the end. Beside it on the host: nothing. Throttle counters of the lane's cores during the run: cpu6: core +0 events (+0.0 s), package +0 events (+0.0 s); cpu7: core +0 events (+0.0 s), package +0 events (+0.0 s).

Validity by the rule written before the run: the cores are the lane's own, yes; the throttle counters did not grow, yes. The run is valid.

- End to end and cold (every call compiles; this path has no cache of compiled programs): for the 66 pairs whose hand-written end-to-end median is under 50 µs, the compiled side takes 4.4 to 18.1 times as long (median 7.8), and compile alone is 25.1 to 396.4 µs of it (median per pair).
- End to end and warm (the compiled side through the `Database` connection's `cypher()`, its cache of compiled programs warmed by one untimed call per statement): for the same 66 pairs, the compiled side takes 0.27 to 5.23 times as long (median 0.99). The geometric mean over the 16 large TPC-H and LDBC pairs is 1.385 (bootstrap 95% 1.372 to 1.398). Read against R3's limits, as a measurement and not a gate: 98 of 105 pairs within, 3 gray, 4 over; the geometric mean over.
- The cache in the warm arm: 801,340 hits in 801,340 compiled calls after the warm-up (1,050 pair runs), 0 misses, 0 evictions, 0 bypasses; every timed call hit the cache: yes.
- Execution alone (R3): the geometric mean over the 16 large TPC-H and LDBC pairs is 1.066 (bootstrap 95% 1.054 to 1.078, limit 1.10), within. Large pairs whose ratio of medians is over 1.25: `ldbc.friends_of_friends` 1.279 (95% 1.233 to 1.373, limit 1.250, gray), `tpch.by_region` 1.255 (95% 1.052 to 1.436, limit 1.250, gray).
- A/A arm (hand-written SQL on both sides, large TPC-H and LDBC, end to end and execution): 32 of 32 intervals contain 1.

End to end, query in and results out (rows to owned values), cold and warm side by side. Cold: every call compiles (compile, prepare and bind, step), on the harness's connection. Warm: the compiled side is one `cypher()` call on a `Database` connection whose cache holds the program; the hand-written side is the same as cold. Ratio of the medians over the repetitions with its bootstrap 95% interval, the Mann-Whitney p, and the warm ratio read against R3's limit for the pair (a measurement, not a gate):

| workload | pair | reps | cold c µs | cold h µs | cold ratio (95%) | cold p | warm c µs | warm h µs | warm ratio (95%) | warm p | R3 limit | warm reading |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 128.2 | 14.6 | 8.777 (8.689 to 8.898) | 0.000182 | 5.4 | 9.5 | 0.565 (0.560 to 0.571) | 0.000182 | 3.099 | within |
| agent-corpus/agent | agent.count_per_topic | 10 | 101.7 | 14.5 | 7.001 (6.971 to 7.188) | 0.000183 | 6.3 | 10.2 | 0.622 (0.614 to 0.632) | 0.000182 | 2.959 | within |
| agent-corpus/agent | agent.default_role | 10 | 57.9 | 8.0 | 7.236 (7.099 to 7.340) | 0.000183 | 5.1 | 5.5 | 0.933 (0.928 to 0.955) | 0.000246 | 4.643 | within |
| agent-corpus/agent | agent.friends_of_friends | 10 | 206.8 | 26.5 | 7.803 (7.705 to 7.842) | 0.000183 | 6.1 | 14.9 | 0.407 (0.403 to 0.414) | 0.000183 | 2.344 | within |
| agent-corpus/agent | agent.importance_bucket | 10 | 78.3 | 8.8 | 8.893 (8.816 to 9.044) | 0.000182 | 5.3 | 6.1 | 0.869 (0.862 to 0.888) | 0.000183 | 4.275 | within |
| agent-corpus/agent | agent.important | 10 | 66.7 | 8.0 | 8.379 (8.260 to 8.652) | 0.000183 | 4.7 | 5.2 | 0.908 (0.897 to 0.920) | 0.000183 | 4.852 | within |
| agent-corpus/agent | agent.last_messages | 10 | 102.8 | 14.1 | 7.308 (7.225 to 7.386) | 0.000183 | 19.5 | 10.8 | 1.798 (1.780 to 1.822) | 0.000183 | 2.845 | within |
| agent-corpus/agent | agent.mentions_between | 10 | 204.1 | 56.8 | 3.591 (3.557 to 3.614) | 0.000183 | 6.2 | 24.9 | 0.247 (0.244 to 0.251) | 0.000183 | 1.803 | within |
| agent-corpus/agent | agent.people_on_topic | 10 | 124.5 | 23.3 | 5.344 (5.314 to 5.401) | 0.000183 | 20.4 | 15.2 | 1.340 (1.332 to 1.346) | 0.000183 | 2.312 | within |
| agent-corpus/agent | agent.preferences | 10 | 98.1 | 11.8 | 8.287 (8.192 to 8.367) | 0.000183 | 5.0 | 8.7 | 0.571 (0.568 to 0.584) | 0.000182 | 3.300 | within |
| agent-corpus/agent | agent.recall_topic | 10 | 160.6 | 29.4 | 5.460 (5.434 to 5.500) | 0.000183 | 67.2 | 39.5 | 1.703 (1.491 to 1.925) | 0.000183 | 1.506 | gray |
| agent-corpus/agent | agent.recent_memories | 10 | 109.1 | 14.6 | 7.482 (7.432 to 7.587) | 0.000183 | 20.2 | 11.4 | 1.765 (1.220 to 2.608) | 0.000183 | 2.751 | within |
| agent-corpus/agent | agent.search_text | 10 | 68.4 | 8.3 | 8.270 (8.224 to 8.400) | 0.000183 | 4.6 | 5.6 | 0.822 (0.809 to 0.839) | 0.000183 | 4.596 | within |
| agent-corpus/agent | agent.thread_after | 10 | 558.3 | 41.6 | 13.431 (13.378 to 13.505) | 0.000183 | 118.2 | 22.6 | 5.234 (5.223 to 5.285) | 0.000183 | 1.885 | over |
| agent-corpus/agent | agent.topics_without_memories | 10 | 95.4 | 10.7 | 8.896 (8.828 to 8.991) | 0.000183 | 4.3 | 7.2 | 0.599 (0.595 to 0.603) | 0.000182 | 3.785 | within |
| agent-corpus/agent | agent.who_do_i_know | 10 | 100.0 | 11.9 | 8.434 (8.328 to 8.507) | 0.000183 | 5.0 | 8.8 | 0.574 (0.568 to 0.584) | 0.000183 | 3.279 | within |
| graph-ab/memory0 | own.s12 | 10 | 143.0 | 12.3 | 11.587 (11.342 to 11.736) | 0.000183 | 13.7 | 21.9 | 0.626 (0.612 to 0.640) | 0.000183 | 1.913 | within |
| graph-ab/memory0 | own.s13 | 10 | 153.9 | 15.7 | 9.779 (9.669 to 9.843) | 0.000182 | 20.5 | 29.4 | 0.697 (0.677 to 0.737) | 0.0022 | 1.679 | within |
| graph-ab/memory0 | own.s14 | 10 | 355.3 | 46.7 | 7.601 (7.542 to 7.679) | 0.000183 | 11.9 | 44.6 | 0.266 (0.141 to 0.514) | 0.000182 | 1.448 | within |
| graph-ab/memory0 | own.used | 10 | 97.2 | 7.8 | 12.520 (12.327 to 12.601) | 0.000183 | 4.0 | 5.1 | 0.781 (0.770 to 0.806) | 0.0022 | 4.900 | within |
| graph-ab/toy | agg.empty | 10 | 79.8 | 8.5 | 9.395 (9.168 to 9.448) | 0.000183 | 4.2 | 5.9 | 0.707 (0.700 to 0.717) | 0.000182 | 4.403 | within |
| graph-ab/toy | dir.selfloop | 10 | 126.6 | 9.3 | 13.681 (13.567 to 13.945) | 0.000183 | 4.5 | 6.2 | 0.718 (0.711 to 0.728) | 0.000183 | 4.209 | within |
| graph-ab/toy | dir.two_hop | 10 | 301.0 | 46.3 | 6.496 (6.408 to 6.562) | 0.000183 | 8.0 | 28.8 | 0.277 (0.272 to 0.281) | 0.000182 | 1.693 | within |
| graph-ab/toy | null.in | 10 | 52.8 | 6.7 | 7.862 (7.698 to 7.979) | 0.000183 | 4.3 | 4.4 | 0.995 (0.986 to 1.009) | 0.473 | 5.575 | within |
| graph-ab/toy | null.literals | 10 | 27.7 | 1.5 | 18.125 (17.922 to 18.264) | 0.000182 | 3.6 | 1.8 | 1.934 (1.901 to 1.951) | 0.000182 | 11.881 | within |
| graph-ab/toy | null.neq | 10 | 45.8 | 5.9 | 7.786 (7.639 to 7.888) | 0.000183 | 3.8 | 3.6 | 1.076 (1.069 to 1.101) | 0.000183 | 6.613 | within |
| graph-ab/toy | null.order | 10 | 49.0 | 7.3 | 6.703 (6.607 to 6.889) | 0.000183 | 4.9 | 4.9 | 1.004 (0.994 to 1.025) | 0.041 | 5.074 | within |
| graph-ab/toy | opt.count | 10 | 117.9 | 11.5 | 10.271 (10.081 to 10.396) | 0.000183 | 6.1 | 8.4 | 0.724 (0.718 to 0.731) | 0.000182 | 3.376 | within |
| graph-ab/toy | opt.where | 10 | 118.0 | 9.6 | 12.328 (12.126 to 12.446) | 0.000183 | 5.3 | 6.6 | 0.807 (0.792 to 0.816) | 0.000183 | 4.047 | within |
| graph-ab/toy | opt.whole | 10 | 135.5 | 19.6 | 6.916 (6.814 to 6.978) | 0.000182 | 9.6 | 15.5 | 0.622 (0.616 to 0.625) | 0.000183 | 2.293 | within |
| graph-ab/toy | param.list | 10 | 51.8 | 10.4 | 4.962 (4.892 to 5.018) | 0.000183 | 6.4 | 7.7 | 0.831 (0.821 to 0.840) | 0.000183 | 3.601 | within |
| graph-ab/toy | param.quote | 10 | 43.5 | 6.0 | 7.278 (7.200 to 7.328) | 0.000183 | 3.9 | 3.7 | 1.052 (1.043 to 1.063) | 0.000181 | 6.447 | within |
| graph-ab/toy | str.contains | 10 | 47.6 | 6.6 | 7.217 (7.109 to 7.295) | 0.000182 | 3.9 | 4.2 | 0.935 (0.921 to 0.951) | 0.000182 | 5.777 | within |
| graph-ab/toy | type.int_string | 10 | 47.7 | 5.1 | 9.295 (9.137 to 9.344) | 0.000183 | 3.7 | 2.9 | 1.289 (1.276 to 1.306) | 0.000182 | 7.986 | within |
| graph-ab/toy | uniq.comma | 10 | 99.8 | 8.4 | 11.822 (11.647 to 11.976) | 0.000183 | 5.4 | 5.9 | 0.911 (0.883 to 0.928) | 0.000182 | 4.362 | within |
| graph-ab/toy | uniq.nodes_repeat | 10 | 117.2 | 11.2 | 10.463 (10.306 to 10.578) | 0.000183 | 6.8 | 8.2 | 0.820 (0.816 to 0.827) | 0.000182 | 3.428 | within |
| graph-ab/toy | uniq.one_pattern | 10 | 121.2 | 10.9 | 11.073 (10.958 to 11.192) | 0.000183 | 6.4 | 8.0 | 0.807 (0.797 to 0.815) | 0.000183 | 3.511 | within |
| graph-ab/toy | uniq.two_clauses | 10 | 97.7 | 6.9 | 14.236 (14.119 to 14.528) | 0.000183 | 4.3 | 4.3 | 1.009 (0.996 to 1.025) | 0.0451 | 5.684 | within |
| graph-ab/toy | var.cycle | 10 | 202.4 | 33.7 | 6.006 (5.962 to 6.055) | 0.000183 | 18.9 | 53.4 | 0.353 (0.151 to 0.886) | 0.000183 | 1.250 | within |
| graph-ab/toy | var.undirected | 10 | 337.4 | 53.8 | 6.273 (6.162 to 6.328) | 0.000183 | 9.0 | 30.5 | 0.295 (0.150 to 0.518) | 0.000183 | 1.656 | within |
| graph-ab/toy | var.zero | 10 | 93.7 | 6.8 | 13.724 (13.491 to 14.045) | 0.000183 | 3.9 | 4.0 | 0.984 (0.966 to 0.992) | 0.000769 | 6.021 | within |
| labels-large-n1 | labels.filter_count | 10 | 4,861.2 | 4,812.0 | 1.010 (0.946 to 1.075) | 0.473 | 5,093.3 | 5,134.2 | 0.992 (0.913 to 1.126) | 0.734 | 1.250 | within |
| labels-large-n1 | labels.hop_count | 10 | 142.4 | 79.9 | 1.783 (1.771 to 1.796) | 0.000183 | 93.1 | 87.6 | 1.062 (0.989 to 1.154) | 0.0539 | 1.250 | within |
| labels-large-n1 | labels.point | 10 | 44.1 | 5.6 | 7.849 (7.719 to 7.894) | 0.000183 | 4.1 | 3.5 | 1.167 (1.148 to 1.231) | 0.000183 | 6.736 | within |
| labels-large-n1 | labels.top10 | 10 | 7,579.7 | 7,412.5 | 1.023 (0.997 to 1.043) | 0.0757 | 8,628.5 | 8,422.0 | 1.025 (0.936 to 1.147) | 0.273 | 1.250 | within |
| labels-large-n2 | labels.filter_count | 10 | 5,391.2 | 5,529.7 | 0.975 (0.967 to 0.994) | 0.00283 | 5,871.6 | 5,973.1 | 0.983 (0.891 to 1.073) | 0.521 | 1.250 | within |
| labels-large-n2 | labels.hop_count | 10 | 459.6 | 93,705 | 0.005 (0.005 to 0.005) | 0.000183 | 312.4 | 93,358 | 0.003 (0.003 to 0.003) | 0.000183 | 1.250 | within |
| labels-large-n2 | labels.point | 10 | 51.5 | 9.1 | 5.632 (5.536 to 5.736) | 0.000183 | 4.4 | 6.7 | 0.663 (0.632 to 0.678) | 0.000183 | 3.995 | within |
| labels-large-n2 | labels.top10 | 10 | 7,693.4 | 7,445.6 | 1.033 (0.996 to 1.055) | 0.0539 | 7,971.0 | 7,872.2 | 1.013 (0.950 to 1.113) | 0.162 | 1.250 | within |
| labels-large-n4 | labels.filter_count | 10 | 5,395.3 | 5,543.0 | 0.973 (0.966 to 0.996) | 0.0257 | 6,280.0 | 6,272.5 | 1.001 (0.949 to 1.106) | 1 | 1.250 | within |
| labels-large-n4 | labels.hop_count | 10 | 504.1 | 94,891 | 0.005 (0.005 to 0.007) | 0.000183 | 330.3 | 94,703 | 0.003 (0.003 to 0.004) | 0.000183 | 1.250 | within |
| labels-large-n4 | labels.point | 10 | 63.0 | 11.6 | 5.447 (5.394 to 5.506) | 0.000183 | 4.7 | 9.1 | 0.518 (0.505 to 0.536) | 0.000183 | 3.187 | within |
| labels-large-n4 | labels.top10 | 10 | 7,744.4 | 7,493.2 | 1.034 (1.028 to 1.050) | 0.000246 | 8,390.3 | 8,146.1 | 1.030 (0.966 to 1.096) | 0.104 | 1.250 | within |
| labels-large-n8 | labels.filter_count | 10 | 5,454.6 | 5,406.5 | 1.009 (0.968 to 1.016) | 0.623 | 6,219.7 | 6,322.4 | 0.984 (0.908 to 1.100) | 0.623 | 1.250 | within |
| labels-large-n8 | labels.hop_count | 10 | 670.3 | 93,687 | 0.007 (0.006 to 0.008) | 0.000183 | 371.7 | 94,293 | 0.004 (0.004 to 0.004) | 0.000183 | 1.250 | within |
| labels-large-n8 | labels.point | 10 | 88.4 | 19.0 | 4.644 (4.623 to 4.711) | 0.000182 | 5.3 | 15.8 | 0.333 (0.331 to 0.339) | 0.000183 | 2.266 | within |
| labels-large-n8 | labels.top10 | 10 | 7,905.2 | 7,617.4 | 1.038 (1.027 to 1.053) | 0.0022 | 8,015.5 | 8,014.3 | 1.000 (0.973 to 1.067) | 0.678 | 1.250 | within |
| labels-small-n1 | labels.filter_count | 10 | 458.4 | 417.6 | 1.098 (1.083 to 1.116) | 0.0022 | 477.4 | 477.8 | 0.999 (0.887 to 1.131) | 0.791 | 1.250 | within |
| labels-small-n1 | labels.hop_count | 10 | 79.1 | 16.7 | 4.726 (4.668 to 4.783) | 0.000183 | 20.8 | 15.3 | 1.365 (1.255 to 1.447) | 0.000182 | 2.310 | within |
| labels-small-n1 | labels.point | 10 | 44.2 | 5.5 | 8.025 (7.811 to 8.158) | 0.000183 | 8.7 | 7.4 | 1.175 (1.118 to 1.220) | 0.00361 | 3.693 | within |
| labels-small-n1 | labels.top10 | 10 | 773.3 | 704.1 | 1.098 (1.087 to 1.107) | 0.000183 | 820.1 | 793.6 | 1.033 (0.943 to 1.123) | 0.307 | 1.250 | within |
| labels-small-n2 | labels.filter_count | 10 | 532.9 | 501.9 | 1.062 (1.054 to 1.073) | 0.000183 | 583.8 | 596.9 | 0.978 (0.950 to 1.012) | 0.0539 | 1.250 | within |
| labels-small-n2 | labels.hop_count | 10 | 150.8 | 7,683.8 | 0.020 (0.020 to 0.020) | 0.000183 | 53.3 | 7,680.4 | 0.007 (0.007 to 0.007) | 0.000183 | 1.250 | within |
| labels-small-n2 | labels.point | 10 | 51.2 | 8.9 | 5.743 (5.611 to 5.770) | 0.000183 | 8.0 | 12.6 | 0.637 (0.627 to 0.665) | 0.000183 | 2.586 | within |
| labels-small-n2 | labels.top10 | 10 | 810.7 | 729.7 | 1.111 (1.105 to 1.123) | 0.000183 | 825.8 | 806.8 | 1.023 (0.977 to 1.053) | 0.307 | 1.250 | within |
| labels-small-n4 | labels.filter_count | 10 | 547.0 | 507.5 | 1.078 (1.067 to 1.094) | 0.000183 | 595.2 | 613.9 | 0.970 (0.917 to 1.016) | 0.162 | 1.250 | within |
| labels-small-n4 | labels.hop_count | 10 | 187.2 | 7,664.9 | 0.024 (0.024 to 0.025) | 0.000183 | 64.9 | 7,691.2 | 0.008 (0.008 to 0.009) | 0.000183 | 1.250 | within |
| labels-small-n4 | labels.point | 10 | 63.0 | 11.5 | 5.487 (5.440 to 5.531) | 0.000183 | 10.1 | 20.4 | 0.495 (0.362 to 0.695) | 0.000183 | 1.981 | within |
| labels-small-n4 | labels.top10 | 10 | 879.8 | 785.9 | 1.120 (1.118 to 1.125) | 0.000183 | 876.6 | 870.3 | 1.007 (0.981 to 1.031) | 0.623 | 1.250 | within |
| labels-small-n8 | labels.filter_count | 10 | 566.6 | 510.6 | 1.110 (1.093 to 1.117) | 0.000183 | 550.0 | 565.1 | 0.973 (0.907 to 1.045) | 0.14 | 1.250 | within |
| labels-small-n8 | labels.hop_count | 10 | 261.6 | 7,606.2 | 0.034 (0.034 to 0.035) | 0.000183 | 86.6 | 7,560.2 | 0.011 (0.011 to 0.012) | 0.000183 | 1.250 | within |
| labels-small-n8 | labels.point | 10 | 88.4 | 18.8 | 4.707 (4.671 to 4.741) | 0.000183 | 12.2 | 38.1 | 0.320 (0.293 to 0.352) | 0.000183 | 1.525 | within |
| labels-small-n8 | labels.top10 | 10 | 1,031.7 | 904.2 | 1.141 (1.135 to 1.146) | 0.000183 | 845.1 | 852.2 | 0.992 (0.924 to 1.064) | 0.678 | 1.250 | within |
| ldbc-large | ldbc.fans | 10 | 152.2 | 26.2 | 5.802 (5.744 to 5.837) | 0.000183 | 31.0 | 21.9 | 1.415 (1.403 to 1.431) | 0.000183 | 1.912 | within |
| ldbc-large | ldbc.friend_post_tags | 10 | 623.3 | 380.7 | 1.637 (1.633 to 1.646) | 0.000183 | 430.0 | 366.2 | 1.174 (1.136 to 1.201) | 0.000183 | 1.250 | within |
| ldbc-large | ldbc.friends | 10 | 200.1 | 37.0 | 5.411 (5.381 to 5.445) | 0.000183 | 47.4 | 29.2 | 1.624 (1.612 to 1.641) | 0.000183 | 1.685 | within |
| ldbc-large | ldbc.friends_of_friends | 10 | 240.6 | 84.4 | 2.852 (2.842 to 2.864) | 0.000183 | 104.5 | 71.4 | 1.463 (1.426 to 1.476) | 0.000183 | 1.250 | over |
| ldbc-large | ldbc.long_posts | 10 | 3,007.5 | 2,939.9 | 1.023 (0.927 to 1.054) | 0.162 | 3,356.1 | 3,380.5 | 0.993 (0.916 to 1.086) | 0.97 | 1.250 | within |
| ldbc-large | ldbc.profile | 10 | 99.7 | 9.0 | 11.127 (10.823 to 11.182) | 0.000183 | 15.0 | 6.2 | 2.415 (2.387 to 2.434) | 0.000183 | 4.221 | within |
| ldbc-large | ldbc.reach2 | 10 | 233.6 | 84.2 | 2.773 (2.759 to 2.790) | 0.000183 | 98.3 | 71.0 | 1.385 (1.341 to 1.412) | 0.000183 | 1.250 | over |
| ldbc-large | ldbc.recent_posts | 10 | 106.6 | 15.4 | 6.932 (6.830 to 6.977) | 0.000183 | 20.3 | 12.1 | 1.674 (1.657 to 1.690) | 0.000183 | 2.649 | within |
| ldbc-small | ldbc.fans | 10 | 152.9 | 27.5 | 5.565 (5.502 to 5.640) | 0.000183 | 32.5 | 23.5 | 1.383 (1.375 to 1.397) | 0.000183 | 1.852 | within |
| ldbc-small | ldbc.friend_post_tags | 10 | 298.5 | 104.1 | 2.868 (2.856 to 2.892) | 0.000183 | 106.6 | 81.7 | 1.305 (1.288 to 1.321) | 0.000183 | 1.250 | over |
| ldbc-small | ldbc.friends | 10 | 188.7 | 29.7 | 6.347 (6.326 to 6.412) | 0.000183 | 39.7 | 23.5 | 1.688 (1.664 to 1.696) | 0.000183 | 1.851 | within |
| ldbc-small | ldbc.friends_of_friends | 10 | 173.1 | 35.1 | 4.929 (4.853 to 4.947) | 0.000183 | 49.2 | 29.7 | 1.657 (1.627 to 1.693) | 0.000183 | 1.673 | gray |
| ldbc-small | ldbc.long_posts | 10 | 287.9 | 246.7 | 1.167 (1.156 to 1.183) | 0.000183 | 292.1 | 293.2 | 0.996 (0.950 to 1.054) | 0.85 | 1.250 | within |
| ldbc-small | ldbc.profile | 10 | 99.3 | 9.0 | 11.032 (11.002 to 11.363) | 0.000182 | 14.9 | 6.2 | 2.383 (2.354 to 2.402) | 0.000183 | 4.206 | within |
| ldbc-small | ldbc.reach2 | 10 | 173.7 | 39.2 | 4.433 (4.413 to 4.475) | 0.000183 | 48.8 | 31.0 | 1.572 (1.533 to 1.602) | 0.000183 | 1.644 | within |
| ldbc-small | ldbc.recent_posts | 10 | 105.3 | 14.1 | 7.445 (7.365 to 7.566) | 0.000183 | 18.9 | 10.9 | 1.735 (1.717 to 1.741) | 0.000183 | 2.838 | within |
| tpch-large | tpch.by_nation | 10 | 17,880 | 16,741 | 1.068 (1.035 to 1.109) | 0.000183 | 18,398 | 17,331 | 1.062 (1.015 to 1.129) | 0.00283 | 1.250 | within |
| tpch-large | tpch.by_region | 10 | 2,418.3 | 1,870.6 | 1.293 (1.204 to 1.446) | 0.000183 | 2,539.2 | 2,045.8 | 1.241 (1.155 to 1.318) | 0.000183 | 1.250 | gray |
| tpch-large | tpch.orders_of | 10 | 93.5 | 9.2 | 10.222 (10.160 to 10.302) | 0.000183 | 13.7 | 6.4 | 2.154 (2.130 to 2.188) | 0.000183 | 4.135 | within |
| tpch-large | tpch.orders_with_part | 10 | 137.5 | 23.5 | 5.844 (5.823 to 5.865) | 0.000183 | 28.4 | 19.9 | 1.424 (1.417 to 1.433) | 0.000183 | 2.004 | within |
| tpch-large | tpch.point | 10 | 54.0 | 5.9 | 9.091 (9.036 to 9.155) | 0.000183 | 4.1 | 3.7 | 1.108 (1.080 to 1.140) | 0.000182 | 6.451 | within |
| tpch-large | tpch.revenue_of | 10 | 127.2 | 13.5 | 9.430 (9.388 to 9.584) | 0.000183 | 18.6 | 10.0 | 1.863 (1.833 to 1.874) | 0.000183 | 2.999 | within |
| tpch-large | tpch.segment_scan | 10 | 629.7 | 579.0 | 1.088 (1.076 to 1.095) | 0.000183 | 650.4 | 652.5 | 0.997 (0.949 to 1.053) | 0.791 | 1.250 | within |
| tpch-large | tpch.top_orders | 10 | 6,347.7 | 6,277.1 | 1.011 (0.964 to 1.031) | 0.91 | 6,660.3 | 6,658.7 | 1.000 (0.938 to 1.061) | 0.97 | 1.250 | within |
| tpch-small | tpch.by_nation | 10 | 1,679.8 | 1,405.2 | 1.195 (1.178 to 1.199) | 0.000183 | 1,630.6 | 1,512.9 | 1.078 (1.030 to 1.127) | 0.00101 | 1.250 | within |
| tpch-small | tpch.by_region | 10 | 339.4 | 182.5 | 1.860 (1.804 to 1.894) | 0.000183 | 261.7 | 216.2 | 1.210 (1.149 to 1.242) | 0.000183 | 1.250 | within |
| tpch-small | tpch.orders_of | 10 | 94.3 | 9.8 | 9.629 (9.531 to 9.795) | 0.000183 | 14.3 | 6.8 | 2.102 (2.073 to 2.121) | 0.000181 | 3.935 | within |
| tpch-small | tpch.orders_with_part | 10 | 135.9 | 21.8 | 6.245 (6.203 to 6.279) | 0.000183 | 26.8 | 18.4 | 1.458 (1.448 to 1.472) | 0.000183 | 2.087 | within |
| tpch-small | tpch.point | 10 | 54.2 | 5.8 | 9.281 (9.073 to 9.344) | 0.000183 | 4.5 | 4.0 | 1.107 (1.021 to 1.204) | 0.00911 | 5.958 | within |
| tpch-small | tpch.revenue_of | 10 | 130.0 | 14.3 | 9.073 (8.954 to 9.138) | 0.000183 | 19.5 | 10.9 | 1.790 (1.775 to 1.808) | 0.000183 | 2.838 | within |
| tpch-small | tpch.segment_scan | 10 | 116.5 | 63.8 | 1.827 (1.798 to 1.836) | 0.000183 | 68.6 | 69.1 | 0.992 (0.973 to 1.019) | 0.427 | 1.250 | within |
| tpch-small | tpch.top_orders | 10 | 618.2 | 573.8 | 1.077 (1.072 to 1.085) | 0.000183 | 632.6 | 635.9 | 0.995 (0.927 to 1.063) | 0.791 | 1.250 | within |

The warm end-to-end ratios read against R3's limits, in R3's form (a measurement, not a gate):

| figure | limit | checked | within | gray | over | which gray | which over |
|---|---|---|---|---|---|---|---|
| warm end to end, per pair | ≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval | 105 | 98 | 3 | 4 | `agent.recall_topic` (agent-corpus/agent, 1.703), `ldbc.friends_of_friends` (ldbc-small, 1.657), `tpch.by_region` (tpch-large, 1.241) | `agent.thread_after` (agent-corpus/agent, 5.234), `ldbc.friends_of_friends` (ldbc-large, 1.463), `ldbc.reach2` (ldbc-large, 1.385), `ldbc.friend_post_tags` (ldbc-small, 1.305) |
| warm end to end, geometric mean | 16 large TPC-H and LDBC pairs ≤ 1.10×, whole 95% interval | 1 | 0 | 0 | 1 |  | 1.385 |

Its parts, µs, median over the repetitions (results = end-to-end step and results minus step alone; routing and the DuckDB copy are not on this path); pages = warm page reads:

| workload | pair | c compile | c prepare | c execute | c results | h prepare | h execute | h results | c pages | h pages |
|---|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 101.0 | 17.4 | 4.1 | 5.7 | 7.8 | 4.2 | 2.5 | 4 | 4 |
| agent-corpus/agent | agent.count_per_topic | 79.3 | 12.3 | 4.8 | 5.3 | 7.5 | 4.8 | 2.0 | 3 | 4 |
| agent-corpus/agent | agent.default_role | 44.3 | 6.4 | 3.9 | 3.5 | 2.9 | 3.8 | 1.3 | 2 | 2 |
| agent-corpus/agent | agent.friends_of_friends | 161.3 | 33.9 | 4.6 | 7.0 | 19.0 | 4.5 | 2.9 | 8 | 8 |
| agent-corpus/agent | agent.importance_bucket | 63.2 | 7.3 | 3.9 | 3.8 | 3.5 | 3.9 | 1.4 | 2 | 2 |
| agent-corpus/agent | agent.important | 53.1 | 6.6 | 3.6 | 3.4 | 3.2 | 3.6 | 1.1 | 2 | 2 |
| agent-corpus/agent | agent.last_messages | 79.5 | 12.9 | 5.3 | 5.2 | 7.2 | 5.2 | 1.5 | 4 | 4 |
| agent-corpus/agent | agent.mentions_between | 136.9 | 56.1 | 4.6 | 6.3 | 49.4 | 4.6 | 2.8 | 9 | 9 |
| agent-corpus/agent | agent.people_on_topic | 97.7 | 16.4 | 5.0 | 5.4 | 16.1 | 5.0 | 2.0 | 6 | 7 |
| agent-corpus/agent | agent.preferences | 78.2 | 11.9 | 3.8 | 4.3 | 6.7 | 3.8 | 1.4 | 4 | 4 |
| agent-corpus/agent | agent.recall_topic | 121.1 | 29.1 | 4.6 | 5.7 | 22.4 | 4.6 | 2.2 | 7 | 7 |
| agent-corpus/agent | agent.recent_memories | 85.2 | 13.1 | 5.6 | 5.2 | 7.3 | 5.5 | 1.6 | 4 | 4 |
| agent-corpus/agent | agent.search_text | 54.2 | 7.3 | 3.5 | 3.4 | 3.6 | 3.5 | 1.2 | 2 | 2 |
| agent-corpus/agent | agent.thread_after | 396.4 | 143.7 | 7.3 | 10.5 | 24.4 | 7.9 | 9.1 | 33 | 8 |
| agent-corpus/agent | agent.topics_without_memories | 77.6 | 10.7 | 3.3 | 3.8 | 5.6 | 3.6 | 1.4 | 6 | 12 |
| agent-corpus/agent | agent.who_do_i_know | 80.0 | 11.9 | 3.8 | 4.4 | 6.7 | 3.8 | 1.4 | 4 | 4 |
| graph-ab/memory0 | own.s12 | 119.7 | 14.1 | 3.9 | 5.2 | 6.8 | 3.8 | 1.6 | 4 | 4 |
| graph-ab/memory0 | own.s13 | 122.2 | 19.6 | 5.3 | 6.6 | 9.3 | 4.2 | 2.1 | 7 | 7 |
| graph-ab/memory0 | own.s14 | 236.4 | 108.9 | 4.4 | 5.4 | 36.1 | 5.0 | 5.6 | 21 | 6 |
| graph-ab/memory0 | own.used | 81.8 | 8.9 | 3.0 | 3.4 | 3.7 | 3.0 | 1.0 | 3 | 3 |
| graph-ab/toy | agg.empty | 64.1 | 9.3 | 3.0 | 3.4 | 4.4 | 3.0 | 1.1 | 2 | 2 |
| graph-ab/toy | dir.selfloop | 106.9 | 12.4 | 3.4 | 4.0 | 4.7 | 3.4 | 1.2 | 5 | 5 |
| graph-ab/toy | dir.two_hop | 243.4 | 44.9 | 6.0 | 6.3 | 36.9 | 5.9 | 3.4 | 17 | 17 |
| graph-ab/toy | null.in | 40.8 | 5.7 | 3.3 | 2.9 | 2.4 | 3.3 | 1.0 | 2 | 2 |
| graph-ab/toy | null.literals | 25.1 | 2.2 | 0.1 | 0.4 | 1.3 | 0.1 | 0.1 | 0 | 0 |
| graph-ab/toy | null.neq | 35.0 | 5.1 | 3.0 | 2.6 | 2.0 | 3.0 | 0.9 | 2 | 2 |
| graph-ab/toy | null.order | 36.6 | 5.5 | 3.9 | 2.9 | 2.4 | 3.9 | 1.0 | 2 | 2 |
| graph-ab/toy | opt.count | 95.2 | 13.3 | 4.6 | 4.8 | 5.4 | 4.5 | 1.6 | 3 | 3 |
| graph-ab/toy | opt.where | 98.4 | 11.5 | 4.1 | 4.2 | 4.2 | 4.0 | 1.4 | 4 | 4 |
| graph-ab/toy | opt.whole | 107.1 | 14.7 | 8.0 | 5.7 | 9.5 | 8.1 | 2.0 | 4 | 5 |
| graph-ab/toy | param.list | 35.8 | 7.2 | 5.1 | 3.8 | 4.0 | 5.1 | 1.3 | 2 | 2 |
| graph-ab/toy | param.quote | 32.8 | 5.3 | 3.0 | 2.4 | 2.2 | 2.9 | 0.8 | 2 | 2 |
| graph-ab/toy | str.contains | 35.8 | 5.9 | 3.1 | 2.9 | 2.6 | 3.1 | 1.0 | 2 | 2 |
| graph-ab/toy | type.int_string | 36.4 | 5.9 | 2.9 | 2.5 | 1.8 | 2.7 | 0.6 | 2 | 1 |
| graph-ab/toy | uniq.comma | 83.4 | 8.5 | 4.3 | 3.5 | 3.1 | 4.3 | 1.0 | 3 | 3 |
| graph-ab/toy | uniq.nodes_repeat | 97.2 | 10.9 | 5.0 | 4.1 | 4.6 | 5.0 | 1.5 | 4 | 4 |
| graph-ab/toy | uniq.one_pattern | 101.3 | 10.9 | 4.9 | 4.1 | 4.6 | 4.9 | 1.4 | 4 | 4 |
| graph-ab/toy | uniq.two_clauses | 83.0 | 8.2 | 3.4 | 3.3 | 2.5 | 3.4 | 0.9 | 3 | 3 |
| graph-ab/toy | var.cycle | 160.6 | 30.5 | 5.9 | 5.2 | 17.4 | 10.3 | 6.0 | 13 | 15 |
| graph-ab/toy | var.undirected | 264.9 | 58.9 | 6.5 | 7.3 | 30.9 | 13.0 | 9.9 | 21 | 3 |
| graph-ab/toy | var.zero | 75.2 | 11.8 | 3.0 | 3.7 | 3.0 | 2.9 | 0.9 | 4 | 2 |
| labels-large-n1 | labels.filter_count | 49.7 | 8.9 | 4,810.0 | 120.1 | 4.8 | 4,803.3 | 164.2 | 954 | 954 |
| labels-large-n1 | labels.hop_count | 55.9 | 8.5 | 84.4 | -5.6 | 4.7 | 84.4 | -8.3 | 16 | 16 |
| labels-large-n1 | labels.point | 34.0 | 4.6 | 2.9 | 2.6 | 1.8 | 2.9 | 0.9 | 4 | 4 |
| labels-large-n1 | labels.top10 | 66.5 | 10.8 | 7,877.8 | -385.2 | 5.9 | 7,859.2 | -247.2 | 954 | 954 |
| labels-large-n2 | labels.filter_count | 55.6 | 10.9 | 5,606.2 | -258.9 | 9.8 | 5,854.2 | -304.5 | 957 | 957 |
| labels-large-n2 | labels.hop_count | 167.5 | 50.5 | 262.4 | -27.1 | 23.5 | 94,062 | -335.3 | 18 | 958 |
| labels-large-n2 | labels.point | 39.5 | 6.0 | 3.1 | 2.8 | 5.0 | 3.1 | 1.1 | 7 | 7 |
| labels-large-n2 | labels.top10 | 75.5 | 15.1 | 8,393.3 | -696.3 | 13.0 | 8,222.4 | -551.4 | 957 | 957 |
| labels-large-n4 | labels.filter_count | 64.1 | 12.9 | 5,840.8 | -524.4 | 12.5 | 5,966.9 | -449.6 | 957 | 957 |
| labels-large-n4 | labels.hop_count | 199.4 | 60.4 | 269.9 | -19.8 | 26.7 | 95,034 | 17.1 | 24 | 958 |
| labels-large-n4 | labels.point | 48.7 | 8.1 | 3.4 | 2.8 | 7.1 | 3.4 | 1.1 | 9 | 9 |
| labels-large-n4 | labels.top10 | 91.4 | 21.5 | 8,363.9 | -677.6 | 19.5 | 8,147.1 | -628.3 | 957 | 957 |
| labels-large-n8 | labels.filter_count | 84.2 | 17.0 | 5,492.7 | -158.1 | 19.9 | 5,680.8 | -296.3 | 961 | 961 |
| labels-large-n8 | labels.hop_count | 292.9 | 75.8 | 291.7 | -14.2 | 35.1 | 94,321 | -583.0 | 36 | 962 |
| labels-large-n8 | labels.point | 68.2 | 13.6 | 4.0 | 2.8 | 13.9 | 4.0 | 1.1 | 17 | 17 |
| labels-large-n8 | labels.top10 | 118.8 | 40.5 | 8,347.8 | -433.7 | 35.9 | 8,116.3 | -484.7 | 961 | 961 |
| labels-small-n1 | labels.filter_count | 37.5 | 5.6 | 502.9 | -43.9 | 2.6 | 503.0 | -41.5 | 89 | 89 |
| labels-small-n1 | labels.hop_count | 55.9 | 8.4 | 11.1 | 3.6 | 4.6 | 11.2 | 0.9 | 5 | 5 |
| labels-small-n1 | labels.point | 34.1 | 4.6 | 2.9 | 2.6 | 1.8 | 2.9 | 0.8 | 3 | 3 |
| labels-small-n1 | labels.top10 | 51.8 | 7.4 | 780.2 | -47.7 | 3.5 | 748.9 | -42.1 | 89 | 89 |
| labels-small-n2 | labels.filter_count | 42.7 | 7.3 | 554.0 | -47.9 | 6.3 | 578.0 | -52.9 | 91 | 91 |
| labels-small-n2 | labels.hop_count | 97.0 | 21.0 | 29.0 | 3.4 | 17.9 | 7,690.1 | 0.3 | 8 | 92 |
| labels-small-n2 | labels.point | 39.4 | 6.0 | 3.0 | 2.8 | 4.9 | 3.0 | 1.0 | 5 | 5 |
| labels-small-n2 | labels.top10 | 60.3 | 11.2 | 802.8 | -57.3 | 8.9 | 785.3 | -63.7 | 91 | 91 |
| labels-small-n4 | labels.filter_count | 51.2 | 9.1 | 506.7 | -22.6 | 8.6 | 525.4 | -30.2 | 93 | 93 |
| labels-small-n4 | labels.hop_count | 124.1 | 26.5 | 33.0 | 3.3 | 20.6 | 7,666.5 | -15.5 | 13 | 94 |
| labels-small-n4 | labels.point | 48.7 | 8.2 | 3.2 | 2.9 | 7.1 | 3.3 | 1.1 | 9 | 9 |
| labels-small-n4 | labels.top10 | 73.6 | 17.1 | 860.4 | -43.1 | 14.5 | 839.3 | -47.0 | 93 | 93 |
| labels-small-n8 | labels.filter_count | 68.8 | 12.8 | 496.8 | -7.3 | 15.0 | 508.1 | -13.0 | 97 | 97 |
| labels-small-n8 | labels.hop_count | 177.2 | 40.6 | 40.0 | 3.6 | 26.5 | 7,634.3 | -52.8 | 25 | 98 |
| labels-small-n8 | labels.point | 68.1 | 13.7 | 3.8 | 2.8 | 13.9 | 3.8 | 1.1 | 17 | 17 |
| labels-small-n8 | labels.top10 | 99.9 | 34.9 | 948.5 | -51.9 | 28.8 | 928.0 | -47.0 | 97 | 97 |
| ldbc-large | ldbc.fans | 114.2 | 15.7 | 15.5 | 6.6 | 8.6 | 15.5 | 2.2 | 88 | 88 |
| ldbc-large | ldbc.friend_post_tags | 175.4 | 32.7 | 383.7 | 32.6 | 21.6 | 336.0 | 22.4 | 1542 | 1542 |
| ldbc-large | ldbc.friends | 146.5 | 23.4 | 18.9 | 10.9 | 12.6 | 17.6 | 6.3 | 110 | 110 |
| ldbc-large | ldbc.friends_of_friends | 125.6 | 19.0 | 76.9 | 19.3 | 9.4 | 60.1 | 15.3 | 407 | 407 |
| ldbc-large | ldbc.long_posts | 47.4 | 8.7 | 3,360.2 | -383.9 | 4.5 | 3,364.2 | -348.1 | 876 | 876 |
| ldbc-large | ldbc.profile | 83.5 | 9.6 | 3.2 | 3.5 | 4.7 | 3.2 | 1.1 | 4 | 4 |
| ldbc-large | ldbc.reach2 | 122.7 | 24.1 | 74.6 | 12.1 | 14.3 | 62.9 | 7.8 | 443 | 443 |
| ldbc-large | ldbc.recent_posts | 81.6 | 10.3 | 9.0 | 5.9 | 4.5 | 8.7 | 2.2 | 35 | 35 |
| ldbc-small | ldbc.fans | 113.5 | 15.7 | 17.2 | 6.6 | 8.5 | 17.1 | 2.1 | 57 | 57 |
| ldbc-small | ldbc.friend_post_tags | 166.6 | 29.2 | 74.8 | 28.1 | 19.3 | 66.3 | 19.2 | 158 | 158 |
| ldbc-small | ldbc.friends | 143.5 | 22.5 | 13.6 | 8.9 | 11.9 | 12.6 | 4.8 | 59 | 59 |
| ldbc-small | ldbc.friends_of_friends | 119.0 | 17.1 | 28.5 | 8.0 | 8.0 | 22.3 | 5.2 | 94 | 94 |
| ldbc-small | ldbc.long_posts | 37.5 | 5.5 | 284.1 | -37.9 | 2.6 | 284.7 | -38.1 | 85 | 85 |
| ldbc-small | ldbc.profile | 83.1 | 9.6 | 3.1 | 3.6 | 4.7 | 3.1 | 1.1 | 4 | 4 |
| ldbc-small | ldbc.reach2 | 116.5 | 21.8 | 27.2 | 7.9 | 12.7 | 22.3 | 4.4 | 107 | 107 |
| ldbc-small | ldbc.recent_posts | 81.3 | 10.3 | 7.8 | 5.9 | 4.5 | 7.6 | 1.9 | 17 | 17 |
| tpch-large | tpch.by_nation | 212.6 | 40.4 | 18,304 | -611.9 | 28.5 | 17,103 | -172.3 | 22676 | 22676 |
| tpch-large | tpch.by_region | 95.1 | 14.9 | 2,443.3 | -110.5 | 9.1 | 1,947.6 | -125.8 | 40 | 40 |
| tpch-large | tpch.orders_of | 75.9 | 9.2 | 4.4 | 4.1 | 3.6 | 4.2 | 1.3 | 19 | 17 |
| tpch-large | tpch.orders_with_part | 104.3 | 12.2 | 14.8 | 6.3 | 6.1 | 14.5 | 3.0 | 126 | 126 |
| tpch-large | tpch.point | 43.0 | 5.2 | 3.0 | 2.7 | 2.0 | 3.0 | 0.9 | 3 | 3 |
| tpch-large | tpch.revenue_of | 103.6 | 12.6 | 6.3 | 4.6 | 5.9 | 6.1 | 1.4 | 30 | 30 |
| tpch-large | tpch.segment_scan | 47.8 | 7.2 | 629.1 | -51.6 | 3.5 | 628.8 | -50.4 | 176 | 176 |
| tpch-large | tpch.top_orders | 63.0 | 10.4 | 6,525.2 | -228.6 | 5.9 | 6,534.0 | -183.5 | 1221 | 1221 |
| tpch-small | tpch.by_nation | 151.8 | 26.4 | 1,558.6 | -59.7 | 17.7 | 1,448.6 | -61.2 | 2298 | 2298 |
| tpch-small | tpch.by_region | 91.3 | 13.9 | 237.4 | 0.9 | 8.2 | 189.5 | -16.0 | 8 | 8 |
| tpch-small | tpch.orders_of | 75.9 | 9.2 | 4.8 | 4.3 | 3.7 | 4.6 | 1.3 | 15 | 14 |
| tpch-small | tpch.orders_with_part | 104.6 | 12.1 | 13.1 | 6.1 | 6.1 | 12.8 | 2.9 | 98 | 98 |
| tpch-small | tpch.point | 43.2 | 5.3 | 2.9 | 2.7 | 2.0 | 2.9 | 0.9 | 3 | 3 |
| tpch-small | tpch.revenue_of | 105.4 | 12.8 | 7.1 | 4.7 | 5.9 | 6.8 | 1.5 | 35 | 35 |
| tpch-small | tpch.segment_scan | 47.1 | 7.0 | 61.4 | 0.9 | 3.4 | 61.4 | -1.0 | 20 | 20 |
| tpch-small | tpch.top_orders | 45.8 | 6.7 | 609.6 | -42.5 | 3.2 | 612.0 | -39.3 | 120 | 120 |

Execution alone, the figure R3 decides on (step every row, prepared statement), with R3's limit as a ratio for the pair and the reading of its interval:

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p | R3 limit | R3 |
|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 4.1 | 4.2 | 0.968 | 0.951 to 0.984 | 0.000245 | 5.765 | within |
| agent-corpus/agent | agent.count_per_topic | 10 | 4.8 | 4.8 | 1.003 | 0.993 to 1.030 | 0.14 | 5.148 | within |
| agent-corpus/agent | agent.default_role | 10 | 3.9 | 3.8 | 1.015 | 0.987 to 1.033 | 0.0889 | 6.267 | within |
| agent-corpus/agent | agent.friends_of_friends | 10 | 4.6 | 4.5 | 1.023 | 1.008 to 1.048 | 0.00131 | 5.483 | within |
| agent-corpus/agent | agent.importance_bucket | 10 | 3.9 | 3.9 | 1.009 | 0.997 to 1.023 | 0.0587 | 6.183 | within |
| agent-corpus/agent | agent.important | 10 | 3.6 | 3.6 | 1.002 | 0.989 to 1.020 | 0.427 | 6.593 | within |
| agent-corpus/agent | agent.last_messages | 10 | 5.3 | 5.2 | 1.009 | 0.983 to 1.029 | 0.13 | 4.835 | within |
| agent-corpus/agent | agent.mentions_between | 10 | 4.6 | 4.6 | 1.010 | 0.994 to 1.019 | 0.14 | 5.356 | within |
| agent-corpus/agent | agent.people_on_topic | 10 | 5.0 | 5.0 | 0.995 | 0.977 to 1.017 | 0.734 | 5.021 | within |
| agent-corpus/agent | agent.preferences | 10 | 3.8 | 3.8 | 0.995 | 0.988 to 1.018 | 0.791 | 6.273 | within |
| agent-corpus/agent | agent.recall_topic | 10 | 4.6 | 4.6 | 1.000 | 0.990 to 1.011 | 1 | 5.354 | within |
| agent-corpus/agent | agent.recent_memories | 10 | 5.6 | 5.5 | 1.010 | 0.999 to 1.024 | 0.0452 | 4.618 | within |
| agent-corpus/agent | agent.search_text | 10 | 3.5 | 3.5 | 1.005 | 0.994 to 1.018 | 0.326 | 6.785 | within |
| agent-corpus/agent | agent.thread_after | 10 | 7.3 | 7.9 | 0.922 | 0.907 to 0.928 | 0.000183 | 3.521 | within |
| agent-corpus/agent | agent.topics_without_memories | 10 | 3.3 | 3.6 | 0.898 | 0.884 to 0.905 | 0.000181 | 6.495 | within |
| agent-corpus/agent | agent.who_do_i_know | 10 | 3.8 | 3.8 | 1.006 | 0.993 to 1.035 | 0.14 | 6.284 | within |
| graph-ab/memory0 | own.s12 | 10 | 3.9 | 3.8 | 1.012 | 0.993 to 1.028 | 0.0757 | 6.219 | within |
| graph-ab/memory0 | own.s13 | 10 | 5.3 | 4.2 | 1.267 | 1.248 to 1.280 | 0.000182 | 5.784 | within |
| graph-ab/memory0 | own.s14 | 10 | 4.4 | 5.0 | 0.887 | 0.875 to 0.907 | 0.000182 | 5.037 | within |
| graph-ab/memory0 | own.used | 10 | 3.0 | 3.0 | 1.009 | 0.996 to 1.022 | 0.14 | 7.727 | within |
| graph-ab/toy | agg.empty | 10 | 3.0 | 3.0 | 1.003 | 0.995 to 1.020 | 0.273 | 7.629 | within |
| graph-ab/toy | dir.selfloop | 10 | 3.4 | 3.4 | 1.003 | 0.986 to 1.024 | 0.65 | 6.901 | within |
| graph-ab/toy | dir.two_hop | 10 | 6.0 | 5.9 | 1.029 | 1.006 to 1.048 | 0.00808 | 4.415 | within |
| graph-ab/toy | null.in | 10 | 3.3 | 3.3 | 1.006 | 0.990 to 1.018 | 0.307 | 7.064 | within |
| graph-ab/toy | null.literals | 10 | 0.1 | 0.1 | 1.000 | 0.982 to 1.037 | 0.968 | 186.185 | within |
| graph-ab/toy | null.neq | 10 | 3.0 | 3.0 | 0.999 | 0.989 to 1.023 | 0.678 | 7.579 | within |
| graph-ab/toy | null.order | 10 | 3.9 | 3.9 | 1.003 | 0.994 to 1.010 | 0.705 | 6.181 | within |
| graph-ab/toy | opt.count | 10 | 4.6 | 4.5 | 1.010 | 0.991 to 1.025 | 0.104 | 5.412 | within |
| graph-ab/toy | opt.where | 10 | 4.1 | 4.0 | 1.025 | 1.012 to 1.045 | 0.00115 | 6.061 | within |
| graph-ab/toy | opt.whole | 10 | 8.0 | 8.1 | 0.997 | 0.984 to 1.003 | 0.186 | 3.481 | within |
| graph-ab/toy | param.list | 10 | 5.1 | 5.1 | 1.000 | 0.977 to 1.022 | 0.791 | 4.911 | within |
| graph-ab/toy | param.quote | 10 | 3.0 | 2.9 | 1.003 | 0.983 to 1.022 | 0.623 | 7.798 | within |
| graph-ab/toy | str.contains | 10 | 3.1 | 3.1 | 1.008 | 0.986 to 1.024 | 0.406 | 7.551 | within |
| graph-ab/toy | type.int_string | 10 | 2.9 | 2.7 | 1.087 | 1.069 to 1.099 | 0.000182 | 8.493 | within |
| graph-ab/toy | uniq.comma | 10 | 4.3 | 4.3 | 1.008 | 0.984 to 1.026 | 0.212 | 5.685 | within |
| graph-ab/toy | uniq.nodes_repeat | 10 | 5.0 | 5.0 | 1.000 | 0.994 to 1.017 | 0.65 | 4.972 | within |
| graph-ab/toy | uniq.one_pattern | 10 | 4.9 | 4.9 | 1.001 | 0.976 to 1.020 | 0.85 | 5.087 | within |
| graph-ab/toy | uniq.two_clauses | 10 | 3.4 | 3.4 | 1.004 | 0.991 to 1.023 | 0.173 | 6.914 | within |
| graph-ab/toy | var.cycle | 10 | 5.9 | 10.3 | 0.579 | 0.570 to 0.585 | 0.000182 | 2.946 | within |
| graph-ab/toy | var.undirected | 10 | 6.5 | 13.0 | 0.498 | 0.489 to 0.507 | 0.000183 | 2.543 | within |
| graph-ab/toy | var.zero | 10 | 3.0 | 2.9 | 1.042 | 1.036 to 1.061 | 0.000183 | 8.003 | within |
| labels-large-n1 | labels.filter_count | 10 | 4,810.0 | 4,803.3 | 1.001 | 0.908 to 1.076 | 0.85 | 1.250 | within |
| labels-large-n1 | labels.hop_count | 10 | 84.4 | 84.4 | 1.000 | 0.924 to 1.068 | 0.791 | 1.250 | within |
| labels-large-n1 | labels.point | 10 | 2.9 | 2.9 | 1.001 | 0.983 to 1.028 | 0.762 | 7.821 | within |
| labels-large-n1 | labels.top10 | 10 | 7,877.8 | 7,859.2 | 1.002 | 0.947 to 1.106 | 0.427 | 1.250 | within |
| labels-large-n2 | labels.filter_count | 10 | 5,606.2 | 5,854.2 | 0.958 | 0.849 to 1.150 | 0.473 | 1.250 | within |
| labels-large-n2 | labels.hop_count | 10 | 262.4 | 94,062 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n2 | labels.point | 10 | 3.1 | 3.1 | 1.002 | 0.985 to 1.015 | 0.97 | 7.483 | within |
| labels-large-n2 | labels.top10 | 10 | 8,393.3 | 8,222.4 | 1.021 | 0.998 to 1.101 | 0.089 | 1.250 | within |
| labels-large-n4 | labels.filter_count | 10 | 5,840.8 | 5,966.9 | 0.979 | 0.883 to 1.063 | 0.345 | 1.250 | within |
| labels-large-n4 | labels.hop_count | 10 | 269.9 | 95,034 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n4 | labels.point | 10 | 3.4 | 3.4 | 1.006 | 0.985 to 1.015 | 0.97 | 6.965 | within |
| labels-large-n4 | labels.top10 | 10 | 8,363.9 | 8,147.1 | 1.027 | 0.973 to 1.058 | 0.186 | 1.250 | within |
| labels-large-n8 | labels.filter_count | 10 | 5,492.7 | 5,680.8 | 0.967 | 0.852 to 1.117 | 0.307 | 1.250 | within |
| labels-large-n8 | labels.hop_count | 10 | 291.7 | 94,321 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n8 | labels.point | 10 | 4.0 | 4.0 | 0.999 | 0.990 to 1.006 | 0.623 | 6.028 | within |
| labels-large-n8 | labels.top10 | 10 | 8,347.8 | 8,116.3 | 1.029 | 0.994 to 1.058 | 0.121 | 1.250 | within |
| labels-small-n1 | labels.filter_count | 10 | 502.9 | 503.0 | 1.000 | 0.863 to 1.154 | 1 | 1.250 | within |
| labels-small-n1 | labels.hop_count | 10 | 11.1 | 11.2 | 0.999 | 0.974 to 1.029 | 0.571 | 2.793 | within |
| labels-small-n1 | labels.point | 10 | 2.9 | 2.9 | 1.004 | 0.984 to 1.021 | 0.678 | 7.849 | within |
| labels-small-n1 | labels.top10 | 10 | 780.2 | 748.9 | 1.042 | 0.948 to 1.117 | 0.345 | 1.250 | within |
| labels-small-n2 | labels.filter_count | 10 | 554.0 | 578.0 | 0.959 | 0.816 to 1.132 | 0.345 | 1.250 | within |
| labels-small-n2 | labels.hop_count | 10 | 29.0 | 7,690.1 | 0.004 | 0.004 to 0.004 | 0.000183 | 1.250 | within |
| labels-small-n2 | labels.point | 10 | 3.0 | 3.0 | 1.004 | 0.981 to 1.022 | 0.705 | 7.645 | within |
| labels-small-n2 | labels.top10 | 10 | 802.8 | 785.3 | 1.022 | 0.988 to 1.062 | 0.162 | 1.250 | within |
| labels-small-n4 | labels.filter_count | 10 | 506.7 | 525.4 | 0.964 | 0.810 to 1.140 | 0.241 | 1.250 | within |
| labels-small-n4 | labels.hop_count | 10 | 33.0 | 7,666.5 | 0.004 | 0.004 to 0.004 | 0.000183 | 1.250 | within |
| labels-small-n4 | labels.point | 10 | 3.2 | 3.3 | 0.994 | 0.985 to 1.002 | 0.121 | 7.135 | within |
| labels-small-n4 | labels.top10 | 10 | 860.4 | 839.3 | 1.025 | 0.962 to 1.089 | 0.186 | 1.250 | within |
| labels-small-n8 | labels.filter_count | 10 | 496.8 | 508.1 | 0.978 | 0.827 to 1.099 | 0.104 | 1.250 | within |
| labels-small-n8 | labels.hop_count | 10 | 40.0 | 7,634.3 | 0.005 | 0.005 to 0.005 | 0.000183 | 1.250 | within |
| labels-small-n8 | labels.point | 10 | 3.8 | 3.8 | 1.000 | 0.988 to 1.014 | 0.82 | 6.247 | within |
| labels-small-n8 | labels.top10 | 10 | 948.5 | 928.0 | 1.022 | 0.923 to 1.118 | 0.186 | 1.250 | within |
| ldbc-large | ldbc.fans | 10 | 15.5 | 15.5 | 0.998 | 0.977 to 1.027 | 0.734 | 2.289 | within |
| ldbc-large | ldbc.friend_post_tags | 10 | 383.7 | 336.0 | 1.142 | 1.117 to 1.151 | 0.000183 | 1.250 | within |
| ldbc-large | ldbc.friends | 10 | 18.9 | 17.6 | 1.071 | 1.055 to 1.081 | 0.000183 | 2.134 | within |
| ldbc-large | ldbc.friends_of_friends | 10 | 76.9 | 60.1 | 1.279 | 1.233 to 1.373 | 0.000183 | 1.250 | gray |
| ldbc-large | ldbc.long_posts | 10 | 3,360.2 | 3,364.2 | 0.999 | 0.904 to 1.102 | 0.734 | 1.250 | within |
| ldbc-large | ldbc.profile | 10 | 3.2 | 3.2 | 0.994 | 0.985 to 1.013 | 0.596 | 7.309 | within |
| ldbc-large | ldbc.reach2 | 10 | 74.6 | 62.9 | 1.187 | 1.099 to 1.257 | 0.000183 | 1.250 | gray |
| ldbc-large | ldbc.recent_posts | 10 | 9.0 | 8.7 | 1.027 | 1.006 to 1.048 | 0.0022 | 3.291 | within |
| ldbc-small | ldbc.fans | 10 | 17.2 | 17.1 | 1.009 | 0.983 to 1.031 | 0.678 | 2.172 | within |
| ldbc-small | ldbc.friend_post_tags | 10 | 74.8 | 66.3 | 1.128 | 1.097 to 1.157 | 0.000183 | 1.250 | within |
| ldbc-small | ldbc.friends | 10 | 13.6 | 12.6 | 1.078 | 1.052 to 1.093 | 0.000183 | 2.581 | within |
| ldbc-small | ldbc.friends_of_friends | 10 | 28.5 | 22.3 | 1.280 | 1.216 to 1.353 | 0.000183 | 1.897 | within |
| ldbc-small | ldbc.long_posts | 10 | 284.1 | 284.7 | 0.998 | 0.956 to 1.044 | 0.791 | 1.250 | within |
| ldbc-small | ldbc.profile | 10 | 3.1 | 3.1 | 1.003 | 0.975 to 1.024 | 1 | 7.530 | within |
| ldbc-small | ldbc.reach2 | 10 | 27.2 | 22.3 | 1.218 | 1.149 to 1.319 | 0.000183 | 1.895 | within |
| ldbc-small | ldbc.recent_posts | 10 | 7.8 | 7.6 | 1.016 | 0.997 to 1.032 | 0.00911 | 3.616 | within |
| tpch-large | tpch.by_nation | 10 | 18,304 | 17,103 | 1.070 | 1.018 to 1.136 | 0.00728 | 1.250 | within |
| tpch-large | tpch.by_region | 10 | 2,443.3 | 1,947.6 | 1.255 | 1.052 to 1.436 | 0.0022 | 1.250 | gray |
| tpch-large | tpch.orders_of | 10 | 4.4 | 4.2 | 1.049 | 1.039 to 1.058 | 0.000182 | 5.759 | within |
| tpch-large | tpch.orders_with_part | 10 | 14.8 | 14.5 | 1.023 | 1.006 to 1.040 | 0.00283 | 2.382 | within |
| tpch-large | tpch.point | 10 | 3.0 | 3.0 | 0.995 | 0.982 to 1.016 | 1 | 7.739 | within |
| tpch-large | tpch.revenue_of | 10 | 6.3 | 6.1 | 1.034 | 1.009 to 1.056 | 0.000765 | 4.277 | within |
| tpch-large | tpch.segment_scan | 10 | 629.1 | 628.8 | 1.001 | 0.975 to 1.027 | 0.85 | 1.250 | within |
| tpch-large | tpch.top_orders | 10 | 6,525.2 | 6,534.0 | 0.999 | 0.930 to 1.056 | 0.85 | 1.250 | within |
| tpch-small | tpch.by_nation | 10 | 1,558.6 | 1,448.6 | 1.076 | 1.011 to 1.152 | 0.00911 | 1.250 | within |
| tpch-small | tpch.by_region | 10 | 237.4 | 189.5 | 1.253 | 1.147 to 1.325 | 0.000183 | 1.250 | gray |
| tpch-small | tpch.orders_of | 10 | 4.8 | 4.6 | 1.043 | 1.032 to 1.053 | 0.000183 | 5.317 | within |
| tpch-small | tpch.orders_with_part | 10 | 13.1 | 12.8 | 1.026 | 1.014 to 1.039 | 0.00044 | 2.564 | within |
| tpch-small | tpch.point | 10 | 2.9 | 2.9 | 1.000 | 0.992 to 1.018 | 0.82 | 7.817 | within |
| tpch-small | tpch.revenue_of | 10 | 7.1 | 6.8 | 1.035 | 1.015 to 1.047 | 0.000667 | 3.933 | within |
| tpch-small | tpch.segment_scan | 10 | 61.4 | 61.4 | 1.000 | 0.919 to 1.090 | 0.791 | 1.250 | within |
| tpch-small | tpch.top_orders | 10 | 609.6 | 612.0 | 0.996 | 0.908 to 1.092 | 0.791 | 1.250 | within |

R3's verdicts:

| rule | limit | checked | within | gray | over | which gray | which over |
|---|---|---|---|---|---|---|---|
| R3 time, per pair | ≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval | 105 | 101 | 4 | 0 | `ldbc.friends_of_friends` (ldbc-large, 1.279), `ldbc.reach2` (ldbc-large, 1.187), `tpch.by_region` (tpch-large, 1.255), `tpch.by_region` (tpch-small, 1.253) | none |
| R3 geometric mean | 16 large TPC-H and LDBC pairs ≤ 1.10×, whole 95% interval | 1 | 1 | 0 | 0 |  |  |

A/A check: 32 of 32 intervals contain 1.

<details><summary>The A/A arm, end to end and execution alone</summary>

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 23.8 | 23.7 | 1.001 | 0.991 to 1.009 | 0.821 |
| ldbc-large | ldbc.friend_post_tags | 10 | 332.0 | 332.1 | 1.000 | 0.982 to 1.020 | 0.91 |
| ldbc-large | ldbc.friends | 10 | 30.5 | 30.5 | 1.000 | 0.994 to 1.005 | 0.94 |
| ldbc-large | ldbc.friends_of_friends | 10 | 68.7 | 68.8 | 0.998 | 0.957 to 1.042 | 0.678 |
| ldbc-large | ldbc.long_posts | 10 | 3,076.4 | 3,092.6 | 0.995 | 0.943 to 1.043 | 1 |
| ldbc-large | ldbc.profile | 10 | 8.0 | 8.1 | 0.998 | 0.993 to 1.006 | 0.571 |
| ldbc-large | ldbc.reach2 | 10 | 69.3 | 69.2 | 1.001 | 0.984 to 1.018 | 0.85 |
| ldbc-large | ldbc.recent_posts | 10 | 13.7 | 13.7 | 0.999 | 0.987 to 1.009 | 0.762 |
| tpch-large | tpch.by_nation | 10 | 16,864 | 17,194 | 0.981 | 0.931 to 1.049 | 0.791 |
| tpch-large | tpch.by_region | 10 | 2,210.0 | 2,209.1 | 1.000 | 0.963 to 1.039 | 0.91 |
| tpch-large | tpch.orders_of | 10 | 8.1 | 8.1 | 0.999 | 0.980 to 1.020 | 0.734 |
| tpch-large | tpch.orders_with_part | 10 | 21.7 | 21.8 | 0.998 | 0.989 to 1.012 | 1 |
| tpch-large | tpch.point | 10 | 5.4 | 5.4 | 1.000 | 0.972 to 1.028 | 0.88 |
| tpch-large | tpch.revenue_of | 10 | 11.6 | 11.6 | 1.000 | 0.985 to 1.018 | 1 |
| tpch-large | tpch.segment_scan | 10 | 658.0 | 657.9 | 1.000 | 0.963 to 1.044 | 0.91 |
| tpch-large | tpch.top_orders | 10 | 7,068.8 | 7,072.2 | 1.000 | 0.875 to 1.147 | 0.85 |

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 15.4 | 15.2 | 1.012 | 0.976 to 1.027 | 1 |
| ldbc-large | ldbc.friend_post_tags | 10 | 314.5 | 312.6 | 1.006 | 0.976 to 1.037 | 0.623 |
| ldbc-large | ldbc.friends | 10 | 17.2 | 17.2 | 0.999 | 0.985 to 1.014 | 0.762 |
| ldbc-large | ldbc.friends_of_friends | 10 | 55.5 | 55.5 | 1.000 | 0.939 to 1.063 | 0.97 |
| ldbc-large | ldbc.long_posts | 10 | 3,059.7 | 3,075.6 | 0.995 | 0.896 to 1.124 | 0.85 |
| ldbc-large | ldbc.profile | 10 | 3.1 | 3.1 | 0.997 | 0.979 to 1.015 | 0.52 |
| ldbc-large | ldbc.reach2 | 10 | 59.1 | 59.1 | 1.001 | 0.942 to 1.063 | 0.97 |
| ldbc-large | ldbc.recent_posts | 10 | 8.6 | 8.6 | 0.997 | 0.985 to 1.011 | 0.597 |
| tpch-large | tpch.by_nation | 10 | 16,661 | 16,593 | 1.004 | 0.925 to 1.107 | 0.473 |
| tpch-large | tpch.by_region | 10 | 2,327.3 | 2,324.5 | 1.001 | 0.824 to 1.213 | 1 |
| tpch-large | tpch.orders_of | 10 | 4.2 | 4.2 | 0.998 | 0.985 to 1.015 | 0.91 |
| tpch-large | tpch.orders_with_part | 10 | 14.5 | 14.4 | 1.004 | 0.971 to 1.033 | 0.97 |
| tpch-large | tpch.point | 10 | 2.9 | 2.9 | 0.998 | 0.993 to 1.002 | 0.256 |
| tpch-large | tpch.revenue_of | 10 | 6.1 | 6.1 | 1.001 | 0.980 to 1.017 | 0.97 |
| tpch-large | tpch.segment_scan | 10 | 640.1 | 641.5 | 0.998 | 0.940 to 1.032 | 0.85 |
| tpch-large | tpch.top_orders | 10 | 6,704.3 | 6,694.9 | 1.001 | 0.933 to 1.069 | 0.91 |

</details>

Peak RSS of each part's process, MiB (largest over the repetitions; the warm arm's processes beside the cold arm's):

| part | peak RSS MiB | warm arm |
|---|---|---|
| conformance | 10.2 | 9.8 |
| labels-large | 13.7 | 13.6 |
| labels-small | 8.9 | 9.1 |
| ldbc-large | 11.4 | 11.7 |
| ldbc-small | 9.0 | 10.0 |
| tpch-large | 12.4 | 12.4 |
| tpch-small | 8.6 | 9.2 |

Load time and file size of each workload (median over the repetitions):

| workload | loads | load ms | file bytes |
|---|---|---|---|
| labels-large-n1 | 10 | 260.6 | 6168576 |
| labels-large-n2 | 10 | 298.8 | 6230016 |
| labels-large-n4 | 10 | 396.9 | 6111232 |
| labels-large-n8 | 10 | 573.3 | 6148096 |
| labels-small-n1 | 10 | 101.5 | 573440 |
| labels-small-n2 | 10 | 135.4 | 585728 |
| labels-small-n4 | 10 | 203.3 | 602112 |
| labels-small-n8 | 10 | 335.2 | 647168 |
| ldbc-large | 10 | 1637.8 | 31825920 |
| ldbc-small | 10 | 420.9 | 2932736 |
| tpch-large | 10 | 2074.1 | 45916160 |
| tpch-small | 10 | 409.7 | 4395008 |
<!-- study:end -->

## Sources

The compiler at the commit named in the results, `crates/humemdb-conformance/fixtures`, and `docs/research/experiments/graph-ab/results/raw/cases.json` for the A/B's hand-written SQL. The report script is [`experiments/overhead/report.py`](experiments/overhead/report.py), and the raw results are in [`experiments/overhead/results`](experiments/overhead/results/) (CI runs in `ci-*`, the timed study of 2026-12-01 in `timed-laptop-20261201`).
