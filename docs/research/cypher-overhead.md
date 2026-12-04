# Overhead of humemdb-cypher against hand-written SQL

Research note for [#96](https://github.com/humemai/humemdb/issues/96), 2026-11-30. It asks what `humemdb-cypher` adds over the SQL a developer would write by hand for the same question on the same SQLite tables, and what one label over several tables costs against the same rows in one table (the `UNION ALL` of the [decision of 2026-11-30](../README.md#decided-on-2026-11-30)).

## Answer

Compile time is not the cost: every statement compiles far under the 1 ms limit (the largest median is 746.1 µs, the largest peak allocation 149 KiB), so R1 holds.

The first run crossed R3 where SQLite could not flatten the compiled SQL: its inner subqueries carried every property and id of the path, and it joined node tables whose key was all it read. The renderer now carries only the columns read, skips the join to a node table whose key alone is read when the reference is enforced, and drops a last projection that only renames ([#115](https://github.com/humemai/humemdb/issues/115)). The geometric mean over the 16 large TPC-H and LDBC pairs went from 1.12 to 1.06, within the 1.10 of R3. `ldbc.friends_of_friends` went from 1.65 to 1.25, `ldbc.reach2` from 1.53 to 1.03, and `labels.top10` from about 1.5 to 1.01, with the same VM steps as the hand-written `UNION ALL`. One pair stays over R3: `tpch.by_region` at 1.30 in the latest run, with the same plan and pages as by hand and 1.06 times the VM steps. Cypher groups by the region name, a text, where the hand-written SQL groups by the integer key; that this is the cause is inferred, not measured.

A second round of #115 brought R4 within its limit. `RETURN DISTINCT ... ORDER BY` kept its rows in a temporary B-tree and sorted them again, because SQLite turns `DISTINCT` under the same `ORDER BY` into one `GROUP BY` only when the sort carries no `NULLS LAST`; the renderer now writes that `GROUP BY` itself, with a null test before each sort key so that nulls stay where Cypher puts them. `count(DISTINCT f)` over the lengths of a variable-length path is now `count(f)` over a `UNION`, as written by hand, when the filters fix every other column to one value. Memory went from 101 to 4 KiB for both `friends_of_friends` pairs and from 96 to 8 KiB for `ldbc.reach2`, the same as by hand. It costs VM steps: `ldbc.reach2` runs 7,045 against 4,878 by hand (3,388 before) and its time went from 1.03 to 1.19, `ldbc.friends_of_friends` 5,996 against 4,648 (3,300 before) at 1.26, within R3 since the hand-written median is under 50 µs; the geometric mean is 1.07. The 96 KiB was the same at both sizes, so it is SQLite's fixed page cache of a temporary B-tree (inferred, not measured), not a cost that grows with the rows. The timed study decides whether the memory is worth these steps. `own.s12` now reads the foreign key column of the fact itself in place of a correlated `NOT EXISTS`, as by hand (52 VM steps against 46).

Still over a limit: R3 for `tpch.by_region` (kept, decided in [#115](https://github.com/humemai/humemdb/issues/115)) and R5 for the variable-length and undirected forms below. The memory and page counts do not depend on the runner. The times come from shared CI runners and are indicative until the timed study.

One label over several tables: the compiled form pushes filters and joins into each branch, so over 8 tables a point lookup costs 1.15 times one table, a filtered scan 1.09, and the top 10 by a sort 1.03. A hop with a filter on the far end costs 3.46 times (eight index probes in place of one), within the page limit, and the hand-written `UNION ALL` view is slower than the compiled form there. By rule L the mapping stays as decided, and the documentation should state the cost per table.

The timed study ran four times on the laptop ([below](#run-of-2026-12-01-on-the-laptop)). The first run, beside a DuckDB study with growing throttle counters, decides nothing; its files stay in [`timed-laptop-20261201`](experiments/overhead/results/timed-laptop-20261201/). The second run ([`timed-laptop-20261201-r2`](experiments/overhead/results/timed-laptop-20261201-r2/)) and the third, which added a warm arm through the cache of compiled programs ([#131](https://github.com/humemai/humemdb/issues/131); [`timed-laptop-20261201-warm`](experiments/overhead/results/timed-laptop-20261201-warm/)), were valid by the rule written before them (each lane ran alone and its throttle counters did not grow): execution alone, the geometric mean over the 16 large TPC-H and LDBC pairs was 1.064 (bootstrap 95% 1.053 to 1.081) and 1.066 (1.054 to 1.078), with no pair over R3. Both ran at commits before [#219](https://github.com/humemai/humemdb/pull/219), so no pair had a check step. The fourth run ([`timed-laptop-20261202-r3`](experiments/overhead/results/timed-laptop-20261202-r3/), generated below) is the first at a commit that times the check steps with their query ([#224](https://github.com/humemai/humemdb/issues/224)), and the second with the warm arm. It ran alone on its lane for 39 minutes, its throttle counters did not grow, and it is valid. It supersedes the runs of `7a9ef3c091` (not kept) and `5b4f1cae6e` (the third run; its files stay as they were). Execution alone, the geometric mean over the 16 large pairs is 1.067 (bootstrap 95% 1.056 to 1.077), within 1.10, so R3 holds on the geometric mean. One pair is over its per-pair limit, which no earlier valid run had: `ldbc.friends_of_friends` at 1.297 (95% 1.270 to 1.316, limit 1.250); 2 more are gray (`tpch.by_region` at tpch-large (1.235), `tpch.by_region` at tpch-small (1.255)), and 102 of 105 pairs are within. So R3 holds on this host for the geometric mean and not for every pair. 32 of 32 A/A intervals contain 1. End to end, for the 66 pairs whose hand-written median is under 50 µs, the compiled side takes 4.5 to 19.7 times as long when every call compiles (median 8.2) and 0.27 to 3.42 times as long with a warm cache (median 1.12); every timed warm call hit the cache (803,801 of 803,801). Warm end to end, the geometric mean over the 16 large pairs is 1.451 (bootstrap 95% 1.441 to 1.465), and read against R3's limits as a measurement, not a gate, 96 of 105 pairs are within, 2 gray, and 7 over; the pairs that are over are listed in the tables below. R3 itself decides on execution alone.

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
- Fifth run, written on 2026-12-04 before it ran. The same kit and arms as the fourth run (cold, A/A, and warm, 10 repetitions, the same parts, the same rules and limits), on a laptop compare lane with no cell class, with the harness built from `a8ddfed7e9` (main after the 0.2.0 release) where the fourth run used `a27bb7a0fd`. Between them are 113 commits: read-side changes of the compiler (the parser moved to decypher 0.5.0, the plan choice for `SEARCH`, refusals past 64 hops, and the typed columns of `RETURN n`), the whole write path, and the fixed cost of a cached call (the statement cache, the savepoint and schema-version reads, the column names shared with the program, one flat buffer of cells for the rows, [#347](https://github.com/humemai/humemdb/issues/347), [#161](https://github.com/humemai/humemdb/issues/161), [#331](https://github.com/humemai/humemdb/issues/331)). So every rule is read again, not only the warm arm. What I expect, stated before the data: R1 holds (compile under 1 ms); R3 on execution alone does not move beyond the noise of the A/A arm, so the geometric mean over the 16 large pairs stays within 1.10, and `ldbc.friends_of_friends` is the pair to read first; the warm end-to-end figures fall, because the fixed cost of the cached call is what #347 removed (the median over the 66 small pairs below the fourth run's 1.12, the geometric mean over the 16 large pairs below its 1.451). The comparison with the fourth run uses the same figures with the same bootstrap, and only valid runs count (the rule above). Nothing here changes a limit: R3 is still decided on execution alone, the warm arm is still a measurement, and a result against these expectations is reported as it is.

### Run of 2026-12-01 on the laptop

The study ran on the laptop's compare lane `compare1` (two efficiency cores), with 10 repetitions and 10 A/A repetitions, four times: at commit `cc55efb6f9` first beside a DuckDB study on the other compare lane (raw outputs in [`experiments/overhead/results/timed-laptop-20261201`](experiments/overhead/results/timed-laptop-20261201/), not valid), then alone (raw outputs in [`experiments/overhead/results/timed-laptop-20261201-r2`](experiments/overhead/results/timed-laptop-20261201-r2/)); at commit `5b4f1cae6e` alone with 10 warm repetitions as well (raw outputs in [`experiments/overhead/results/timed-laptop-20261201-warm`](experiments/overhead/results/timed-laptop-20261201-warm/)); and at commit `a27bb7a0fd` ([#225](https://github.com/humemai/humemdb/pull/225)), alone, with the warm repetitions and with the check steps timed ([#224](https://github.com/humemai/humemdb/issues/224)) (raw outputs in [`experiments/overhead/results/timed-laptop-20261202-r3`](experiments/overhead/results/timed-laptop-20261202-r3/)), the run generated below. A run of `7a9ef3c091` is superseded by the fourth and not kept. Each folder holds the study's files as written, the lane's evidence and samples, and the per-process samples of the lane's sidecar packed as `sc.tar.gz`. Local paths in them are shortened to `$OUT`, `$CHECKOUT`, `$CARGO_TARGET_DIR`, and `~/`. Everything between the markers below is generated by `report.py --timed`.

How to read it:

- The cold end-to-end figures call `compile` on every call, so for a query that SQLite answers in a few microseconds, compile is most of the latency. The warm figures go through the `Database` connection's `cypher()` with its cache of compiled programs ([#131](https://github.com/humemai/humemdb/issues/131), built in [#136](https://github.com/humemai/humemdb/pull/136)) warmed by one untimed call per statement, and the report checks that every timed call hit the cache.
- R3 decides on execution alone, read with the host conditions in the first lines below. The fourth run is the one generated below: it ran alone on the host, its throttle counters did not grow, and it is valid. The second and third runs, also valid, gave 1.064 (1.053 to 1.081) and 1.066 (1.054 to 1.078) for execution alone, with no pair over R3; they ran before the check steps were timed. In the first run the throttle counters grew while a DuckDB study ran on the other lane, so that run decides nothing; its execution-alone geometric mean was 1.069 (1.056 to 1.081).
- `ldbc.friends_of_friends` is over its per-pair limit in this run (1.297, 95% 1.270 to 1.316), and `ldbc.reach2` is within (1.179, 95% 1.099 to 1.249). The open decision above names `ldbc.reach2`; `ldbc.friends_of_friends` has the same `UNION` form of `count(DISTINCT)` (5,996 VM steps against 4,648 by hand), so this result bears on it. The decision stays open in [#96](https://github.com/humemai/humemdb/issues/96).

<!-- study:begin -->
Generated by `report.py --timed results/timed-laptop-20261202-r3`: 10 repetitions of 7 parts and 10 A/A repetitions and 10 warm repetitions, commit a27bb7a0fd, SQLite 3.54.1, release build, budget 1000 ms per pair, on Intel(R) Core(TM) Ultra X9 388H.

Host: lane `compare1`, cores 6-7 (`Cpus_allowed_list` 6-7), governor `powersave`, turbo on, 2026-12-01T20:32:23Z to 2026-12-01T21:11:02Z (39 min). Package temperature 45 °C at the start and 42 °C at the end. Beside it on the host: nothing. Throttle counters of the lane's cores during the run: cpu6: core +0 events (+0.0 s), package +0 events (+0.0 s); cpu7: core +0 events (+0.0 s), package +0 events (+0.0 s).

Validity by the rule written before the run: the cores are the lane's own, yes; the throttle counters did not grow, yes. The run is valid.

- End to end and cold (every call compiles; this path has no cache of compiled programs): for the 66 pairs whose hand-written end-to-end median is under 50 µs, the compiled side takes 4.5 to 19.7 times as long (median 8.2), and compile alone is 25.6 to 470.1 µs of it (median per pair).
- End to end and warm (the compiled side through the `Database` connection's `cypher()`, its cache of compiled programs warmed by one untimed call per statement): for the same 66 pairs, the compiled side takes 0.27 to 3.42 times as long (median 1.12). The geometric mean over the 16 large TPC-H and LDBC pairs is 1.451 (bootstrap 95% 1.441 to 1.465). Read against R3's limits, as a measurement and not a gate: 96 of 105 pairs within, 2 gray, 7 over; the geometric mean over.
- The cache in the warm arm: 803,801 hits in 803,801 compiled calls after the warm-up (1,050 pair runs), 0 misses, 0 evictions, 0 bypasses; every timed call hit the cache: yes.
- Execution alone (R3): the geometric mean over the 16 large TPC-H and LDBC pairs is 1.067 (bootstrap 95% 1.056 to 1.077, limit 1.10), within. Large pairs whose ratio of medians is over 1.25: `ldbc.friends_of_friends` 1.297 (95% 1.270 to 1.316, limit 1.250, over).
- A/A arm (hand-written SQL on both sides, large TPC-H and LDBC, end to end and execution): 32 of 32 intervals contain 1.

End to end, query in and results out (rows to owned values), cold and warm side by side. Cold: every call compiles (compile, prepare and bind, step), on the harness's connection. Warm: the compiled side is one `cypher()` call on a `Database` connection whose cache holds the program; the hand-written side is the same as cold. Ratio of the medians over the repetitions with its bootstrap 95% interval, the Mann-Whitney p, and the warm ratio read against R3's limit for the pair (a measurement, not a gate):

| workload | pair | reps | cold c µs | cold h µs | cold ratio (95%) | cold p | warm c µs | warm h µs | warm ratio (95%) | warm p | R3 limit | warm reading |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 128.1 | 14.8 | 8.673 (8.554 to 8.747) | 0.000183 | 6.2 | 9.9 | 0.621 (0.610 to 0.630) | 0.000181 | 3.014 | within |
| agent-corpus/agent | agent.count_per_topic | 10 | 102.4 | 14.8 | 6.915 (6.863 to 6.959) | 0.000183 | 7.2 | 10.7 | 0.677 (0.664 to 0.684) | 0.000183 | 2.870 | within |
| agent-corpus/agent | agent.default_role | 10 | 60.2 | 8.1 | 7.454 (7.399 to 7.479) | 0.000183 | 5.8 | 5.6 | 1.046 (1.036 to 1.060) | 0.000183 | 4.578 | within |
| agent-corpus/agent | agent.friends_of_friends | 10 | 211.7 | 27.6 | 7.673 (7.657 to 7.720) | 0.000183 | 6.8 | 15.4 | 0.442 (0.437 to 0.445) | 0.000183 | 2.296 | within |
| agent-corpus/agent | agent.importance_bucket | 10 | 79.4 | 8.9 | 8.905 (8.840 to 8.960) | 0.000183 | 6.0 | 6.2 | 0.968 (0.947 to 0.979) | 0.000246 | 4.215 | within |
| agent-corpus/agent | agent.important | 10 | 68.2 | 8.2 | 8.357 (8.174 to 8.490) | 0.000183 | 5.9 | 5.4 | 1.076 (1.063 to 1.096) | 0.000183 | 4.676 | within |
| agent-corpus/agent | agent.last_messages | 10 | 461.5 | 24.5 | 18.832 (18.405 to 18.962) | 0.000183 | 27.7 | 11.5 | 2.417 (2.393 to 2.442) | 0.000183 | 2.744 | within |
| agent-corpus/agent | agent.mentions_between | 10 | 206.0 | 58.1 | 3.549 (3.516 to 3.568) | 0.000183 | 7.0 | 25.8 | 0.269 (0.269 to 0.271) | 0.000183 | 1.775 | within |
| agent-corpus/agent | agent.people_on_topic | 10 | 125.0 | 23.7 | 5.270 (5.217 to 5.394) | 0.000183 | 22.8 | 15.7 | 1.445 (1.430 to 1.453) | 0.000183 | 2.270 | within |
| agent-corpus/agent | agent.preferences | 10 | 98.4 | 12.0 | 8.199 (8.167 to 8.249) | 0.000182 | 5.7 | 8.9 | 0.641 (0.638 to 0.651) | 0.000182 | 3.241 | within |
| agent-corpus/agent | agent.recall_topic | 10 | 517.9 | 43.7 | 11.855 (11.808 to 11.879) | 0.000183 | 82.3 | 38.2 | 2.155 (1.952 to 2.381) | 0.000769 | 1.524 | over |
| agent-corpus/agent | agent.recent_memories | 10 | 461.0 | 24.4 | 18.916 (18.767 to 19.019) | 0.000183 | 28.5 | 11.8 | 2.406 (2.388 to 2.437) | 0.000182 | 2.689 | within |
| agent-corpus/agent | agent.search_text | 10 | 70.7 | 8.6 | 8.238 (8.131 to 8.292) | 0.000183 | 6.1 | 5.8 | 1.043 (1.025 to 1.056) | 0.000183 | 4.434 | within |
| agent-corpus/agent | agent.thread_after | 10 | 921.0 | 46.7 | 19.739 (14.171 to 20.056) | 0.000183 | 139.5 | 40.8 | 3.417 (3.382 to 3.468) | 0.000183 | 1.490 | over |
| agent-corpus/agent | agent.topics_without_memories | 10 | 96.1 | 11.2 | 8.601 (8.503 to 8.661) | 0.000183 | 5.0 | 7.5 | 0.672 (0.666 to 0.679) | 0.000182 | 3.677 | within |
| agent-corpus/agent | agent.who_do_i_know | 10 | 312.7 | 18.9 | 16.510 (16.394 to 16.568) | 0.000183 | 10.0 | 9.2 | 1.090 (1.077 to 1.119) | 0.000183 | 3.170 | within |
| graph-ab/memory0 | own.s12 | 10 | 143.4 | 12.4 | 11.539 (11.385 to 11.655) | 0.000183 | 15.5 | 22.8 | 0.682 (0.667 to 0.697) | 0.000183 | 1.879 | within |
| graph-ab/memory0 | own.s13 | 10 | 157.0 | 16.1 | 9.736 (9.624 to 9.793) | 0.000183 | 22.8 | 30.1 | 0.758 (0.716 to 0.794) | 0.000183 | 1.664 | within |
| graph-ab/memory0 | own.s14 | 10 | 358.9 | 47.8 | 7.507 (7.465 to 7.549) | 0.000183 | 11.8 | 43.3 | 0.273 (0.264 to 0.296) | 0.000183 | 1.462 | within |
| graph-ab/memory0 | own.used | 10 | 98.1 | 8.0 | 12.303 (12.242 to 12.426) | 0.000183 | 4.7 | 5.3 | 0.894 (0.888 to 0.922) | 0.000183 | 4.781 | within |
| graph-ab/toy | agg.empty | 10 | 81.3 | 8.6 | 9.493 (9.381 to 9.536) | 0.000182 | 4.9 | 6.0 | 0.817 (0.805 to 0.826) | 0.000182 | 4.326 | within |
| graph-ab/toy | dir.selfloop | 10 | 128.5 | 9.5 | 13.532 (13.473 to 13.668) | 0.000182 | 5.2 | 6.4 | 0.802 (0.793 to 0.813) | 0.000183 | 4.113 | within |
| graph-ab/toy | dir.two_hop | 10 | 304.6 | 47.9 | 6.357 (6.317 to 6.457) | 0.000183 | 8.7 | 29.9 | 0.292 (0.290 to 0.298) | 0.000182 | 1.670 | within |
| graph-ab/toy | null.in | 10 | 53.2 | 6.8 | 7.790 (7.711 to 7.841) | 0.000183 | 5.1 | 4.5 | 1.127 (1.120 to 1.137) | 0.000182 | 5.403 | within |
| graph-ab/toy | null.literals | 10 | 28.4 | 1.6 | 17.909 (17.285 to 18.140) | 0.000182 | 4.2 | 1.9 | 2.181 (2.164 to 2.214) | 0.000183 | 11.444 | within |
| graph-ab/toy | null.neq | 10 | 46.7 | 6.0 | 7.721 (7.675 to 7.827) | 0.000183 | 4.6 | 3.7 | 1.229 (1.211 to 1.247) | 0.000183 | 6.386 | within |
| graph-ab/toy | null.order | 10 | 49.6 | 7.3 | 6.813 (6.770 to 6.867) | 0.000183 | 5.5 | 4.9 | 1.122 (1.117 to 1.152) | 0.000182 | 5.054 | within |
| graph-ab/toy | opt.count | 10 | 119.7 | 11.7 | 10.246 (10.160 to 10.380) | 0.000183 | 6.9 | 8.6 | 0.797 (0.786 to 0.804) | 0.000183 | 3.320 | within |
| graph-ab/toy | opt.where | 10 | 119.5 | 9.8 | 12.226 (12.174 to 12.347) | 0.000183 | 6.1 | 6.9 | 0.885 (0.876 to 0.894) | 0.000183 | 3.911 | within |
| graph-ab/toy | opt.whole | 10 | 137.1 | 20.0 | 6.868 (6.830 to 6.953) | 0.000183 | 10.4 | 15.8 | 0.659 (0.655 to 0.668) | 0.000182 | 2.262 | within |
| graph-ab/toy | param.list | 10 | 53.6 | 10.4 | 5.136 (5.044 to 5.195) | 0.000183 | 7.8 | 7.8 | 1.001 (0.981 to 1.010) | 0.791 | 3.563 | within |
| graph-ab/toy | param.quote | 10 | 44.0 | 6.1 | 7.158 (7.066 to 7.262) | 0.000183 | 4.9 | 3.8 | 1.286 (1.263 to 1.312) | 0.000182 | 6.218 | within |
| graph-ab/toy | str.contains | 10 | 48.2 | 6.8 | 7.141 (7.065 to 7.304) | 0.000183 | 4.6 | 4.3 | 1.076 (1.058 to 1.099) | 0.000183 | 5.631 | within |
| graph-ab/toy | type.int_string | 10 | 48.4 | 5.3 | 9.073 (9.040 to 9.192) | 0.000182 | 4.3 | 3.0 | 1.438 (1.421 to 1.463) | 0.000181 | 7.642 | within |
| graph-ab/toy | uniq.comma | 10 | 101.5 | 8.6 | 11.859 (11.730 to 11.889) | 0.000183 | 6.0 | 6.0 | 1.000 (0.982 to 1.009) | 0.734 | 4.345 | within |
| graph-ab/toy | uniq.nodes_repeat | 10 | 119.0 | 11.4 | 10.413 (10.328 to 10.442) | 0.000182 | 7.6 | 8.5 | 0.894 (0.882 to 0.905) | 0.000183 | 3.346 | within |
| graph-ab/toy | uniq.one_pattern | 10 | 123.3 | 11.2 | 10.991 (10.917 to 11.058) | 0.000183 | 7.3 | 8.3 | 0.885 (0.873 to 0.903) | 0.000183 | 3.423 | within |
| graph-ab/toy | uniq.two_clauses | 10 | 99.6 | 6.9 | 14.408 (14.294 to 14.500) | 0.000183 | 5.0 | 4.4 | 1.122 (1.113 to 1.155) | 0.000182 | 5.527 | within |
| graph-ab/toy | var.cycle | 10 | 204.6 | 34.4 | 5.951 (5.905 to 6.002) | 0.000183 | 20.8 | 55.2 | 0.376 (0.232 to 0.651) | 0.000246 | 1.250 | within |
| graph-ab/toy | var.undirected | 10 | 338.6 | 55.0 | 6.158 (6.120 to 6.235) | 0.000183 | 9.8 | 31.3 | 0.314 (0.180 to 0.510) | 0.000183 | 1.638 | within |
| graph-ab/toy | var.zero | 10 | 95.1 | 7.0 | 13.511 (13.481 to 13.598) | 0.000182 | 4.6 | 4.1 | 1.102 (1.087 to 1.118) | 0.000182 | 5.824 | within |
| labels-large-n1 | labels.filter_count | 10 | 4,709.3 | 4,660.6 | 1.010 (1.005 to 1.027) | 0.0173 | 4,816.4 | 4,840.4 | 0.995 (0.947 to 1.065) | 1 | 1.250 | within |
| labels-large-n1 | labels.hop_count | 10 | 143.9 | 80.0 | 1.799 (1.787 to 1.807) | 0.000183 | 96.2 | 88.0 | 1.093 (1.003 to 1.208) | 0.00728 | 1.250 | within |
| labels-large-n1 | labels.point | 10 | 44.6 | 5.6 | 7.961 (7.766 to 8.013) | 0.000183 | 5.9 | 4.0 | 1.459 (1.275 to 1.647) | 0.00171 | 5.960 | within |
| labels-large-n1 | labels.top10 | 10 | 7,526.1 | 7,347.1 | 1.024 (0.995 to 1.038) | 0.104 | 7,646.3 | 7,504.5 | 1.019 (0.924 to 1.139) | 0.186 | 1.250 | within |
| labels-large-n2 | labels.filter_count | 10 | 5,368.4 | 5,387.3 | 0.996 (0.964 to 1.019) | 0.385 | 6,022.8 | 5,646.8 | 1.067 (0.861 to 1.137) | 0.623 | 1.250 | within |
| labels-large-n2 | labels.hop_count | 10 | 462.6 | 93,304 | 0.005 (0.005 to 0.006) | 0.000183 | 334.3 | 93,516 | 0.004 (0.003 to 0.004) | 0.000183 | 1.250 | within |
| labels-large-n2 | labels.point | 10 | 52.1 | 9.1 | 5.699 (5.637 to 5.745) | 0.000183 | 5.7 | 7.2 | 0.791 (0.763 to 0.811) | 0.0022 | 3.759 | within |
| labels-large-n2 | labels.top10 | 10 | 7,465.2 | 7,301.6 | 1.022 (1.011 to 1.065) | 0.00171 | 7,619.4 | 7,449.2 | 1.023 (0.990 to 1.052) | 0.0312 | 1.250 | within |
| labels-large-n4 | labels.filter_count | 10 | 5,375.7 | 5,437.4 | 0.989 (0.963 to 1.010) | 0.14 | 5,572.5 | 5,586.1 | 0.998 (0.979 to 1.036) | 0.734 | 1.250 | within |
| labels-large-n4 | labels.hop_count | 10 | 567.1 | 94,696 | 0.006 (0.005 to 0.006) | 0.000183 | 359.3 | 95,015 | 0.004 (0.004 to 0.004) | 0.000183 | 1.250 | within |
| labels-large-n4 | labels.point | 10 | 63.7 | 11.6 | 5.465 (5.423 to 5.525) | 0.000183 | 5.9 | 9.5 | 0.620 (0.615 to 0.631) | 0.000183 | 3.095 | within |
| labels-large-n4 | labels.top10 | 10 | 7,631.1 | 7,400.8 | 1.031 (1.018 to 1.045) | 0.00033 | 7,698.6 | 7,535.9 | 1.022 (0.997 to 1.050) | 0.121 | 1.250 | within |
| labels-large-n8 | labels.filter_count | 10 | 5,429.7 | 5,466.1 | 0.993 (0.967 to 1.014) | 0.385 | 5,607.4 | 5,660.7 | 0.991 (0.971 to 1.030) | 1 | 1.250 | within |
| labels-large-n8 | labels.hop_count | 10 | 636.5 | 93,773 | 0.007 (0.007 to 0.007) | 0.000183 | 364.9 | 93,776 | 0.004 (0.004 to 0.004) | 0.000183 | 1.250 | within |
| labels-large-n8 | labels.point | 10 | 90.1 | 19.4 | 4.648 (4.610 to 4.683) | 0.000183 | 6.5 | 16.4 | 0.393 (0.389 to 0.399) | 0.000183 | 2.218 | within |
| labels-large-n8 | labels.top10 | 10 | 7,878.3 | 7,569.4 | 1.041 (1.021 to 1.049) | 0.00033 | 7,752.6 | 7,675.4 | 1.010 (0.972 to 1.035) | 0.385 | 1.250 | within |
| labels-small-n1 | labels.filter_count | 10 | 452.3 | 409.4 | 1.105 (1.095 to 1.109) | 0.000183 | 490.6 | 483.7 | 1.014 (0.897 to 1.116) | 0.571 | 1.250 | within |
| labels-small-n1 | labels.hop_count | 10 | 80.5 | 17.1 | 4.702 (4.660 to 4.739) | 0.000183 | 22.7 | 15.4 | 1.472 (1.439 to 1.525) | 0.000183 | 2.297 | within |
| labels-small-n1 | labels.point | 10 | 44.2 | 5.6 | 7.845 (7.782 to 8.001) | 0.000183 | 10.7 | 7.3 | 1.470 (1.437 to 1.525) | 0.000183 | 3.755 | within |
| labels-small-n1 | labels.top10 | 10 | 777.1 | 703.1 | 1.105 (1.100 to 1.108) | 0.000183 | 802.9 | 821.5 | 0.977 (0.942 to 1.094) | 0.473 | 1.250 | within |
| labels-small-n2 | labels.filter_count | 10 | 531.0 | 497.8 | 1.067 (1.055 to 1.078) | 0.000183 | 577.1 | 595.6 | 0.969 (0.845 to 1.111) | 0.186 | 1.250 | within |
| labels-small-n2 | labels.hop_count | 10 | 152.1 | 7,709.6 | 0.020 (0.020 to 0.020) | 0.000183 | 57.0 | 7,739.2 | 0.007 (0.007 to 0.007) | 0.000183 | 1.250 | within |
| labels-small-n2 | labels.point | 10 | 52.0 | 9.0 | 5.760 (5.661 to 5.791) | 0.000183 | 9.4 | 12.0 | 0.777 (0.755 to 0.809) | 0.000183 | 2.660 | within |
| labels-small-n2 | labels.top10 | 10 | 810.7 | 727.9 | 1.114 (1.109 to 1.118) | 0.000183 | 789.9 | 774.7 | 1.020 (0.978 to 1.061) | 0.162 | 1.250 | within |
| labels-small-n4 | labels.filter_count | 10 | 540.9 | 502.4 | 1.077 (1.067 to 1.088) | 0.000183 | 572.5 | 595.5 | 0.961 (0.897 to 1.057) | 0.089 | 1.250 | within |
| labels-small-n4 | labels.hop_count | 10 | 187.4 | 7,681.4 | 0.024 (0.024 to 0.025) | 0.000183 | 69.3 | 7,667.9 | 0.009 (0.009 to 0.009) | 0.000183 | 1.250 | within |
| labels-small-n4 | labels.point | 10 | 63.5 | 11.6 | 5.494 (5.438 to 5.543) | 0.000183 | 8.8 | 14.5 | 0.606 (0.399 to 0.939) | 0.000769 | 2.379 | within |
| labels-small-n4 | labels.top10 | 10 | 884.0 | 786.3 | 1.124 (1.113 to 1.131) | 0.000183 | 825.6 | 825.6 | 1.000 (0.965 to 1.052) | 0.385 | 1.250 | within |
| labels-small-n8 | labels.filter_count | 10 | 563.3 | 508.9 | 1.107 (1.092 to 1.122) | 0.0022 | 587.0 | 610.1 | 0.962 (0.853 to 1.077) | 0.162 | 1.250 | within |
| labels-small-n8 | labels.hop_count | 10 | 262.8 | 7,638.2 | 0.034 (0.034 to 0.035) | 0.000183 | 91.1 | 7,593.9 | 0.012 (0.012 to 0.012) | 0.000183 | 1.250 | within |
| labels-small-n8 | labels.point | 10 | 89.9 | 19.2 | 4.691 (4.641 to 4.728) | 0.000183 | 14.1 | 37.1 | 0.379 (0.346 to 0.409) | 0.000183 | 1.539 | within |
| labels-small-n8 | labels.top10 | 10 | 1,030.3 | 902.8 | 1.141 (1.134 to 1.150) | 0.000183 | 855.0 | 857.6 | 0.997 (0.914 to 1.087) | 0.85 | 1.250 | within |
| ldbc-large | ldbc.fans | 10 | 153.0 | 26.2 | 5.831 (5.743 to 5.885) | 0.000183 | 33.5 | 22.3 | 1.501 (1.487 to 1.512) | 0.000183 | 1.897 | within |
| ldbc-large | ldbc.friend_post_tags | 10 | 629.8 | 384.6 | 1.638 (1.630 to 1.642) | 0.000183 | 440.2 | 371.9 | 1.184 (1.165 to 1.199) | 0.000183 | 1.250 | within |
| ldbc-large | ldbc.friends | 10 | 205.6 | 37.9 | 5.426 (5.353 to 5.460) | 0.000183 | 49.5 | 29.8 | 1.660 (1.653 to 1.672) | 0.000183 | 1.671 | gray |
| ldbc-large | ldbc.friends_of_friends | 10 | 244.1 | 84.4 | 2.893 (2.876 to 2.899) | 0.000183 | 107.9 | 73.0 | 1.479 (1.473 to 1.496) | 0.000183 | 1.250 | over |
| ldbc-large | ldbc.long_posts | 10 | 2,960.1 | 2,904.0 | 1.019 (1.013 to 1.025) | 0.00044 | 3,083.3 | 3,074.8 | 1.003 (0.967 to 1.043) | 0.571 | 1.250 | within |
| ldbc-large | ldbc.profile | 10 | 101.8 | 9.1 | 11.131 (11.071 to 11.275) | 0.000183 | 16.5 | 6.4 | 2.579 (2.572 to 2.617) | 0.000183 | 4.132 | within |
| ldbc-large | ldbc.reach2 | 10 | 237.5 | 84.6 | 2.807 (2.795 to 2.821) | 0.000183 | 98.8 | 69.8 | 1.417 (1.394 to 1.427) | 0.000183 | 1.250 | over |
| ldbc-large | ldbc.recent_posts | 10 | 108.2 | 15.4 | 7.044 (6.971 to 7.067) | 0.000183 | 21.9 | 12.3 | 1.788 (1.775 to 1.794) | 0.000182 | 2.631 | within |
| ldbc-small | ldbc.fans | 10 | 154.9 | 27.5 | 5.625 (5.594 to 5.663) | 0.000183 | 35.1 | 24.0 | 1.463 (1.445 to 1.476) | 0.000183 | 1.833 | within |
| ldbc-small | ldbc.friend_post_tags | 10 | 301.1 | 104.5 | 2.881 (2.875 to 2.895) | 0.000183 | 109.9 | 83.0 | 1.325 (1.304 to 1.337) | 0.000183 | 1.250 | over |
| ldbc-small | ldbc.friends | 10 | 193.6 | 30.3 | 6.396 (6.370 to 6.409) | 0.000183 | 43.2 | 24.0 | 1.798 (1.791 to 1.807) | 0.000183 | 1.832 | within |
| ldbc-small | ldbc.friends_of_friends | 10 | 175.3 | 35.3 | 4.969 (4.942 to 5.001) | 0.000183 | 51.3 | 29.8 | 1.720 (1.702 to 1.729) | 0.000183 | 1.671 | over |
| ldbc-small | ldbc.long_posts | 10 | 288.1 | 243.7 | 1.182 (1.170 to 1.189) | 0.000183 | 288.5 | 286.9 | 1.006 (0.956 to 1.057) | 0.473 | 1.250 | within |
| ldbc-small | ldbc.profile | 10 | 101.3 | 9.1 | 11.074 (11.028 to 11.283) | 0.000183 | 16.5 | 6.4 | 2.583 (2.564 to 2.620) | 0.000183 | 4.128 | within |
| ldbc-small | ldbc.reach2 | 10 | 176.9 | 39.2 | 4.511 (4.468 to 4.532) | 0.000182 | 53.2 | 31.6 | 1.684 (1.659 to 1.700) | 0.000183 | 1.633 | over |
| ldbc-small | ldbc.recent_posts | 10 | 107.9 | 14.3 | 7.535 (7.519 to 7.603) | 0.000183 | 20.9 | 11.1 | 1.878 (1.869 to 1.892) | 0.000182 | 2.801 | within |
| tpch-large | tpch.by_nation | 10 | 17,782 | 16,480 | 1.079 (1.062 to 1.123) | 0.000183 | 18,310 | 17,152 | 1.068 (1.035 to 1.111) | 0.00283 | 1.250 | within |
| tpch-large | tpch.by_region | 10 | 2,401.0 | 1,796.1 | 1.337 (1.249 to 1.399) | 0.000183 | 2,579.3 | 2,048.4 | 1.259 (1.161 to 1.382) | 0.000246 | 1.250 | gray |
| tpch-large | tpch.orders_of | 10 | 96.0 | 9.4 | 10.243 (9.906 to 10.363) | 0.000183 | 15.5 | 6.5 | 2.408 (2.395 to 2.452) | 0.000182 | 4.097 | within |
| tpch-large | tpch.orders_with_part | 10 | 140.0 | 23.9 | 5.866 (5.834 to 5.916) | 0.000183 | 30.8 | 20.2 | 1.527 (1.520 to 1.537) | 0.000183 | 1.991 | within |
| tpch-large | tpch.point | 10 | 55.4 | 6.0 | 9.268 (9.156 to 9.387) | 0.000183 | 5.2 | 3.8 | 1.388 (1.372 to 1.432) | 0.000182 | 6.329 | within |
| tpch-large | tpch.revenue_of | 10 | 132.2 | 13.7 | 9.656 (9.428 to 9.733) | 0.000183 | 20.6 | 10.1 | 2.038 (2.015 to 2.056) | 0.000183 | 2.974 | within |
| tpch-large | tpch.segment_scan | 10 | 624.6 | 573.4 | 1.089 (1.072 to 1.123) | 0.000183 | 607.7 | 617.6 | 0.984 (0.937 to 1.034) | 0.427 | 1.250 | within |
| tpch-large | tpch.top_orders | 10 | 6,167.7 | 6,151.2 | 1.003 (0.971 to 1.044) | 0.734 | 6,484.7 | 6,579.8 | 0.986 (0.924 to 1.062) | 0.521 | 1.250 | within |
| tpch-small | tpch.by_nation | 10 | 1,678.7 | 1,408.5 | 1.192 (1.185 to 1.203) | 0.000183 | 1,566.0 | 1,443.0 | 1.085 (1.047 to 1.141) | 0.000183 | 1.250 | within |
| tpch-small | tpch.by_region | 10 | 338.2 | 182.7 | 1.851 (1.827 to 1.862) | 0.000183 | 255.1 | 214.1 | 1.191 (1.152 to 1.237) | 0.000183 | 1.250 | within |
| tpch-small | tpch.orders_of | 10 | 96.6 | 9.8 | 9.870 (9.793 to 9.950) | 0.000183 | 16.1 | 6.9 | 2.318 (2.298 to 2.347) | 0.000183 | 3.883 | within |
| tpch-small | tpch.orders_with_part | 10 | 137.2 | 21.8 | 6.280 (6.230 to 6.336) | 0.000183 | 29.1 | 18.7 | 1.557 (1.551 to 1.569) | 0.000182 | 2.068 | within |
| tpch-small | tpch.point | 10 | 54.8 | 5.9 | 9.268 (9.210 to 9.369) | 0.000183 | 5.7 | 4.1 | 1.392 (1.317 to 1.426) | 0.000182 | 5.919 | within |
| tpch-small | tpch.revenue_of | 10 | 132.2 | 14.4 | 9.151 (9.057 to 9.201) | 0.000182 | 21.6 | 11.0 | 1.973 (1.955 to 1.980) | 0.000183 | 2.825 | within |
| tpch-small | tpch.segment_scan | 10 | 117.6 | 62.9 | 1.871 (1.863 to 1.881) | 0.000183 | 67.7 | 66.3 | 1.021 (0.965 to 1.066) | 0.473 | 1.250 | within |
| tpch-small | tpch.top_orders | 10 | 620.0 | 571.3 | 1.085 (1.077 to 1.090) | 0.000183 | 635.0 | 638.1 | 0.995 (0.913 to 1.085) | 0.85 | 1.250 | within |

The warm end-to-end ratios read against R3's limits, in R3's form (a measurement, not a gate):

| figure | limit | checked | within | gray | over | which gray | which over |
|---|---|---|---|---|---|---|---|
| warm end to end, per pair | ≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval | 105 | 96 | 2 | 7 | `ldbc.friends` (ldbc-large, 1.660), `tpch.by_region` (tpch-large, 1.259) | `agent.recall_topic` (agent-corpus/agent, 2.155), `agent.thread_after` (agent-corpus/agent, 3.417), `ldbc.friends_of_friends` (ldbc-large, 1.479), `ldbc.reach2` (ldbc-large, 1.417), `ldbc.friend_post_tags` (ldbc-small, 1.325), `ldbc.friends_of_friends` (ldbc-small, 1.720), `ldbc.reach2` (ldbc-small, 1.684) |
| warm end to end, geometric mean | 16 large TPC-H and LDBC pairs ≤ 1.10×, whole 95% interval | 1 | 0 | 0 | 1 |  | 1.451 |

Its parts, µs, median over the repetitions (results = end-to-end step and results minus step alone; routing and the DuckDB copy are not on this path); pages = warm page reads:

| workload | pair | c compile | c prepare | c execute | c results | h prepare | h execute | h results | c pages | h pages |
|---|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 101.0 | 17.4 | 4.1 | 5.5 | 8.0 | 4.2 | 2.5 | 4 | 4 |
| agent-corpus/agent | agent.count_per_topic | 79.7 | 12.6 | 4.9 | 5.2 | 7.9 | 4.8 | 2.0 | 3 | 4 |
| agent-corpus/agent | agent.default_role | 46.3 | 6.6 | 3.8 | 3.6 | 2.9 | 3.7 | 1.3 | 2 | 2 |
| agent-corpus/agent | agent.friends_of_friends | 164.3 | 35.8 | 4.6 | 7.0 | 19.9 | 4.5 | 3.1 | 8 | 8 |
| agent-corpus/agent | agent.importance_bucket | 63.9 | 7.7 | 3.9 | 4.0 | 3.6 | 3.8 | 1.5 | 2 | 2 |
| agent-corpus/agent | agent.important | 53.9 | 7.2 | 3.6 | 3.5 | 3.4 | 3.6 | 1.2 | 2 | 2 |
| agent-corpus/agent | agent.last_messages | 163.0 | 249.3 | 14.1 | 33.8 | 15.5 | 5.3 | 3.6 | 11 | 4 |
| agent-corpus/agent | agent.mentions_between | 137.0 | 57.9 | 4.6 | 6.4 | 50.5 | 4.6 | 3.0 | 9 | 9 |
| agent-corpus/agent | agent.people_on_topic | 97.9 | 16.6 | 5.0 | 5.6 | 16.5 | 5.0 | 2.0 | 6 | 7 |
| agent-corpus/agent | agent.preferences | 78.1 | 12.2 | 3.8 | 4.3 | 6.7 | 3.8 | 1.5 | 4 | 4 |
| agent-corpus/agent | agent.recall_topic | 202.6 | 281.8 | 13.1 | 20.2 | 35.2 | 4.6 | 3.7 | 14 | 7 |
| agent-corpus/agent | agent.recent_memories | 169.5 | 252.2 | 14.2 | 20.5 | 15.2 | 5.6 | 3.4 | 11 | 4 |
| agent-corpus/agent | agent.search_text | 55.7 | 7.9 | 3.7 | 3.4 | 3.7 | 3.6 | 1.2 | 2 | 2 |
| agent-corpus/agent | agent.thread_after | 470.1 | 409.8 | 16.4 | 23.7 | 27.5 | 8.2 | 10.2 | 40 | 8 |
| agent-corpus/agent | agent.topics_without_memories | 78.0 | 11.0 | 3.3 | 3.9 | 6.1 | 3.7 | 1.4 | 6 | 12 |
| agent-corpus/agent | agent.who_do_i_know | 132.6 | 154.6 | 11.8 | 12.9 | 12.7 | 3.8 | 2.3 | 11 | 4 |
| graph-ab/memory0 | own.s12 | 120.1 | 14.2 | 3.9 | 5.3 | 6.8 | 3.9 | 1.7 | 4 | 4 |
| graph-ab/memory0 | own.s13 | 124.2 | 20.6 | 5.3 | 6.9 | 9.5 | 4.2 | 2.3 | 7 | 7 |
| graph-ab/memory0 | own.s14 | 237.7 | 111.3 | 4.4 | 5.5 | 36.8 | 5.0 | 5.7 | 21 | 6 |
| graph-ab/memory0 | own.used | 82.3 | 9.2 | 3.0 | 3.5 | 3.9 | 3.0 | 1.1 | 3 | 3 |
| graph-ab/toy | agg.empty | 65.4 | 9.6 | 3.1 | 3.3 | 4.4 | 3.1 | 1.1 | 2 | 2 |
| graph-ab/toy | dir.selfloop | 108.3 | 13.0 | 3.4 | 4.0 | 4.9 | 3.4 | 1.2 | 5 | 5 |
| graph-ab/toy | dir.two_hop | 245.5 | 46.1 | 6.0 | 6.4 | 38.3 | 5.8 | 3.6 | 17 | 17 |
| graph-ab/toy | null.in | 41.1 | 5.9 | 3.3 | 2.8 | 2.4 | 3.3 | 1.1 | 2 | 2 |
| graph-ab/toy | null.literals | 25.6 | 2.2 | 0.1 | 0.4 | 1.3 | 0.1 | 0.1 | 0 | 0 |
| graph-ab/toy | null.neq | 35.7 | 5.4 | 3.1 | 2.6 | 2.1 | 3.0 | 0.9 | 2 | 2 |
| graph-ab/toy | null.order | 37.2 | 5.6 | 3.9 | 2.9 | 2.4 | 3.9 | 1.0 | 2 | 2 |
| graph-ab/toy | opt.count | 96.5 | 13.7 | 4.6 | 4.9 | 5.5 | 4.6 | 1.6 | 3 | 3 |
| graph-ab/toy | opt.where | 99.4 | 11.9 | 4.1 | 4.2 | 4.4 | 4.0 | 1.3 | 4 | 4 |
| graph-ab/toy | opt.whole | 108.0 | 15.2 | 7.9 | 5.8 | 9.7 | 8.0 | 2.0 | 4 | 5 |
| graph-ab/toy | param.list | 36.9 | 7.4 | 5.1 | 4.2 | 4.0 | 5.1 | 1.3 | 2 | 2 |
| graph-ab/toy | param.quote | 33.2 | 5.5 | 3.0 | 2.4 | 2.4 | 3.0 | 0.8 | 2 | 2 |
| graph-ab/toy | str.contains | 36.2 | 6.1 | 3.1 | 2.8 | 2.6 | 3.1 | 1.0 | 2 | 2 |
| graph-ab/toy | type.int_string | 36.9 | 6.2 | 2.9 | 2.4 | 1.9 | 2.7 | 0.6 | 2 | 1 |
| graph-ab/toy | uniq.comma | 84.6 | 9.0 | 4.3 | 3.5 | 3.3 | 4.3 | 1.0 | 3 | 3 |
| graph-ab/toy | uniq.nodes_repeat | 98.5 | 11.2 | 5.1 | 4.3 | 4.8 | 5.1 | 1.6 | 4 | 4 |
| graph-ab/toy | uniq.one_pattern | 102.8 | 11.2 | 4.9 | 4.3 | 4.8 | 4.9 | 1.5 | 4 | 4 |
| graph-ab/toy | uniq.two_clauses | 84.3 | 8.6 | 3.4 | 3.3 | 2.6 | 3.4 | 0.9 | 3 | 3 |
| graph-ab/toy | var.cycle | 161.4 | 31.6 | 5.9 | 5.3 | 18.2 | 10.1 | 6.0 | 13 | 15 |
| graph-ab/toy | var.undirected | 265.5 | 59.5 | 6.5 | 7.4 | 31.9 | 12.9 | 10.0 | 21 | 3 |
| graph-ab/toy | var.zero | 76.4 | 12.2 | 3.0 | 3.7 | 3.2 | 2.9 | 0.9 | 4 | 2 |
| labels-large-n1 | labels.filter_count | 49.4 | 9.3 | 4,701.2 | -55.6 | 4.9 | 4,712.1 | -22.8 | 954 | 954 |
| labels-large-n1 | labels.hop_count | 56.8 | 9.0 | 75.9 | 2.8 | 4.9 | 75.9 | -0.1 | 16 | 16 |
| labels-large-n1 | labels.point | 34.1 | 4.8 | 2.9 | 2.7 | 1.8 | 2.9 | 0.9 | 4 | 4 |
| labels-large-n1 | labels.top10 | 65.8 | 11.4 | 7,841.8 | -475.6 | 6.2 | 7,774.2 | -358.9 | 954 | 954 |
| labels-large-n2 | labels.filter_count | 56.3 | 11.5 | 5,400.2 | -124.7 | 9.9 | 5,534.7 | -143.6 | 957 | 957 |
| labels-large-n2 | labels.hop_count | 169.7 | 45.9 | 250.5 | -2.1 | 25.1 | 94,194 | -844.7 | 18 | 958 |
| labels-large-n2 | labels.point | 39.8 | 6.2 | 3.1 | 2.9 | 5.0 | 3.1 | 1.0 | 7 | 7 |
| labels-large-n2 | labels.top10 | 76.7 | 15.4 | 7,749.5 | -312.7 | 13.2 | 7,623.1 | -418.1 | 957 | 957 |
| labels-large-n4 | labels.filter_count | 67.4 | 13.6 | 5,630.5 | -266.9 | 12.8 | 5,743.0 | -186.0 | 957 | 957 |
| labels-large-n4 | labels.hop_count | 245.4 | 67.1 | 258.5 | -9.5 | 28.0 | 94,702 | 344.4 | 24 | 958 |
| labels-large-n4 | labels.point | 49.1 | 8.4 | 3.4 | 2.9 | 7.2 | 3.4 | 1.0 | 9 | 9 |
| labels-large-n4 | labels.top10 | 89.9 | 22.3 | 7,818.0 | -266.6 | 20.2 | 7,666.9 | -281.5 | 957 | 957 |
| labels-large-n8 | labels.filter_count | 84.6 | 17.4 | 5,488.5 | -47.0 | 20.7 | 5,631.9 | -119.7 | 961 | 961 |
| labels-large-n8 | labels.hop_count | 265.6 | 78.9 | 275.6 | -4.8 | 33.2 | 94,034 | -118.6 | 36 | 962 |
| labels-large-n8 | labels.point | 68.7 | 14.4 | 4.0 | 3.0 | 14.2 | 4.0 | 1.2 | 17 | 17 |
| labels-large-n8 | labels.top10 | 121.5 | 41.3 | 8,143.8 | -466.0 | 36.7 | 8,075.0 | -343.4 | 961 | 961 |
| labels-small-n1 | labels.filter_count | 38.1 | 5.9 | 423.0 | -14.5 | 2.7 | 423.1 | -15.8 | 89 | 89 |
| labels-small-n1 | labels.hop_count | 56.6 | 8.9 | 11.4 | 3.6 | 4.8 | 11.2 | 1.1 | 5 | 5 |
| labels-small-n1 | labels.point | 34.1 | 4.7 | 2.9 | 2.5 | 1.8 | 2.9 | 0.8 | 3 | 3 |
| labels-small-n1 | labels.top10 | 52.2 | 7.6 | 765.6 | -44.0 | 3.6 | 750.5 | -42.3 | 89 | 89 |
| labels-small-n2 | labels.filter_count | 43.4 | 7.8 | 500.8 | -15.6 | 6.4 | 517.0 | -11.8 | 91 | 91 |
| labels-small-n2 | labels.hop_count | 98.2 | 21.3 | 31.0 | 1.4 | 17.9 | 7,853.8 | -103.3 | 8 | 92 |
| labels-small-n2 | labels.point | 39.9 | 6.2 | 3.0 | 2.7 | 5.0 | 3.0 | 1.0 | 5 | 5 |
| labels-small-n2 | labels.top10 | 60.8 | 11.3 | 835.6 | -96.2 | 9.1 | 826.6 | -92.1 | 91 | 91 |
| labels-small-n4 | labels.filter_count | 51.7 | 9.5 | 505.8 | -20.5 | 8.7 | 521.0 | -17.8 | 93 | 93 |
| labels-small-n4 | labels.hop_count | 124.7 | 26.8 | 32.8 | 3.1 | 20.2 | 7,704.4 | -16.0 | 13 | 94 |
| labels-small-n4 | labels.point | 49.1 | 8.4 | 3.3 | 2.8 | 7.2 | 3.3 | 1.0 | 9 | 9 |
| labels-small-n4 | labels.top10 | 74.2 | 17.9 | 908.2 | -112.0 | 15.2 | 890.4 | -118.7 | 93 | 93 |
| labels-small-n8 | labels.filter_count | 69.7 | 13.3 | 516.8 | -37.2 | 15.6 | 532.9 | -37.7 | 97 | 97 |
| labels-small-n8 | labels.hop_count | 178.8 | 41.2 | 41.0 | 3.5 | 27.0 | 7,633.8 | -16.2 | 25 | 98 |
| labels-small-n8 | labels.point | 68.8 | 14.4 | 3.9 | 2.9 | 14.1 | 3.9 | 1.2 | 17 | 17 |
| labels-small-n8 | labels.top10 | 100.8 | 35.5 | 999.8 | -91.7 | 29.5 | 986.8 | -77.1 | 97 | 97 |
| ldbc-large | ldbc.fans | 114.7 | 16.0 | 15.4 | 7.0 | 8.5 | 15.4 | 2.4 | 88 | 88 |
| ldbc-large | ldbc.friend_post_tags | 177.8 | 33.6 | 385.3 | 34.3 | 21.7 | 338.7 | 26.9 | 1542 | 1542 |
| ldbc-large | ldbc.friends | 149.9 | 24.9 | 19.0 | 11.6 | 13.1 | 17.7 | 6.9 | 110 | 110 |
| ldbc-large | ldbc.friends_of_friends | 128.9 | 20.0 | 77.3 | 17.8 | 9.6 | 59.6 | 15.5 | 407 | 407 |
| ldbc-large | ldbc.long_posts | 48.9 | 9.1 | 3,018.3 | -113.3 | 4.7 | 3,013.0 | -113.5 | 876 | 876 |
| ldbc-large | ldbc.profile | 85.1 | 10.0 | 3.1 | 3.6 | 4.8 | 3.1 | 1.2 | 4 | 4 |
| ldbc-large | ldbc.reach2 | 125.2 | 25.5 | 69.8 | 17.2 | 14.7 | 59.2 | 11.3 | 443 | 443 |
| ldbc-large | ldbc.recent_posts | 82.5 | 10.6 | 8.9 | 6.2 | 4.6 | 8.7 | 2.1 | 35 | 35 |
| ldbc-small | ldbc.fans | 115.1 | 16.0 | 16.9 | 6.7 | 8.6 | 16.8 | 2.2 | 57 | 57 |
| ldbc-small | ldbc.friend_post_tags | 169.2 | 29.9 | 72.7 | 29.4 | 19.5 | 64.5 | 20.8 | 158 | 158 |
| ldbc-small | ldbc.friends | 146.7 | 23.8 | 13.8 | 9.1 | 12.2 | 12.8 | 5.0 | 59 | 59 |
| ldbc-small | ldbc.friends_of_friends | 121.0 | 17.8 | 28.6 | 7.5 | 8.3 | 22.1 | 4.8 | 94 | 94 |
| ldbc-small | ldbc.long_posts | 38.5 | 5.9 | 256.6 | -11.6 | 2.7 | 256.9 | -14.1 | 85 | 85 |
| ldbc-small | ldbc.profile | 84.6 | 10.0 | 3.1 | 3.5 | 4.8 | 3.1 | 1.1 | 4 | 4 |
| ldbc-small | ldbc.reach2 | 118.6 | 22.8 | 27.1 | 7.9 | 12.9 | 22.4 | 3.9 | 107 | 107 |
| ldbc-small | ldbc.recent_posts | 83.4 | 10.6 | 7.8 | 6.2 | 4.6 | 7.6 | 2.1 | 17 | 17 |
| tpch-large | tpch.by_nation | 215.9 | 40.4 | 18,239 | -844.5 | 28.4 | 17,141 | -723.1 | 22676 | 22676 |
| tpch-large | tpch.by_region | 95.1 | 15.0 | 2,458.4 | -97.0 | 9.0 | 1,990.3 | -133.5 | 40 | 40 |
| tpch-large | tpch.orders_of | 77.8 | 9.6 | 4.5 | 4.2 | 3.8 | 4.3 | 1.3 | 19 | 17 |
| tpch-large | tpch.orders_with_part | 106.0 | 12.5 | 14.8 | 6.7 | 6.2 | 14.5 | 3.2 | 126 | 126 |
| tpch-large | tpch.point | 44.3 | 5.4 | 2.9 | 2.8 | 2.1 | 2.9 | 0.9 | 3 | 3 |
| tpch-large | tpch.revenue_of | 107.7 | 13.3 | 6.3 | 4.8 | 6.1 | 6.1 | 1.4 | 30 | 30 |
| tpch-large | tpch.segment_scan | 49.1 | 7.6 | 574.5 | 0.9 | 3.5 | 573.5 | 1.7 | 176 | 176 |
| tpch-large | tpch.top_orders | 66.2 | 10.9 | 6,376.4 | -281.2 | 6.1 | 6,418.5 | -196.3 | 1221 | 1221 |
| tpch-small | tpch.by_nation | 154.7 | 26.9 | 1,517.9 | -18.6 | 17.8 | 1,406.1 | -21.4 | 2298 | 2298 |
| tpch-small | tpch.by_region | 92.1 | 14.2 | 236.6 | -7.9 | 8.3 | 188.6 | -9.6 | 8 | 8 |
| tpch-small | tpch.orders_of | 77.9 | 9.6 | 4.9 | 4.2 | 3.8 | 4.7 | 1.2 | 15 | 14 |
| tpch-small | tpch.orders_with_part | 105.4 | 12.4 | 13.0 | 6.4 | 6.1 | 12.7 | 3.1 | 98 | 98 |
| tpch-small | tpch.point | 43.8 | 5.4 | 2.9 | 2.6 | 2.1 | 2.9 | 0.9 | 3 | 3 |
| tpch-small | tpch.revenue_of | 107.2 | 13.3 | 7.1 | 4.7 | 6.1 | 6.8 | 1.5 | 35 | 35 |
| tpch-small | tpch.segment_scan | 48.3 | 7.4 | 62.7 | -0.1 | 3.5 | 61.3 | -1.5 | 20 | 20 |
| tpch-small | tpch.top_orders | 46.6 | 7.0 | 605.0 | -34.4 | 3.3 | 608.3 | -35.2 | 120 | 120 |

Execution alone, the figure R3 decides on (step every row, prepared statement), with R3's limit as a ratio for the pair and the reading of its interval:

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p | R3 limit | R3 |
|---|---|---|---|---|---|---|---|---|---|
| agent-corpus/agent | agent.active_topics | 10 | 4.1 | 4.2 | 0.982 | 0.958 to 0.999 | 0.0113 | 5.819 | within |
| agent-corpus/agent | agent.count_per_topic | 10 | 4.9 | 4.8 | 1.014 | 0.994 to 1.029 | 0.089 | 5.169 | within |
| agent-corpus/agent | agent.default_role | 10 | 3.8 | 3.7 | 1.017 | 0.998 to 1.022 | 0.014 | 6.339 | within |
| agent-corpus/agent | agent.friends_of_friends | 10 | 4.6 | 4.5 | 1.027 | 1.021 to 1.039 | 0.000182 | 5.494 | within |
| agent-corpus/agent | agent.importance_bucket | 10 | 3.9 | 3.8 | 1.011 | 0.997 to 1.032 | 0.0539 | 6.238 | within |
| agent-corpus/agent | agent.important | 10 | 3.6 | 3.6 | 1.003 | 0.985 to 1.024 | 0.384 | 6.596 | within |
| agent-corpus/agent | agent.last_messages | 10 | 14.1 | 5.3 | 2.642 | 2.611 to 2.675 | 0.000183 | 4.761 | within |
| agent-corpus/agent | agent.mentions_between | 10 | 4.6 | 4.6 | 1.006 | 0.982 to 1.023 | 0.596 | 5.383 | within |
| agent-corpus/agent | agent.people_on_topic | 10 | 5.0 | 5.0 | 0.989 | 0.974 to 1.015 | 0.173 | 4.986 | within |
| agent-corpus/agent | agent.preferences | 10 | 3.8 | 3.8 | 1.001 | 0.987 to 1.024 | 0.791 | 6.311 | within |
| agent-corpus/agent | agent.recall_topic | 10 | 13.1 | 4.6 | 2.853 | 2.827 to 2.880 | 0.000182 | 5.351 | within |
| agent-corpus/agent | agent.recent_memories | 10 | 14.2 | 5.6 | 2.561 | 2.521 to 2.575 | 0.000183 | 4.600 | within |
| agent-corpus/agent | agent.search_text | 10 | 3.7 | 3.6 | 1.038 | 1.024 to 1.045 | 0.000182 | 6.566 | within |
| agent-corpus/agent | agent.thread_after | 10 | 16.4 | 8.2 | 2.010 | 0.782 to 2.020 | 0.0257 | 3.452 | within |
| agent-corpus/agent | agent.topics_without_memories | 10 | 3.3 | 3.7 | 0.896 | 0.887 to 0.906 | 0.000181 | 6.473 | within |
| agent-corpus/agent | agent.who_do_i_know | 10 | 11.8 | 3.8 | 3.096 | 3.054 to 3.124 | 0.000182 | 6.229 | within |
| graph-ab/memory0 | own.s12 | 10 | 3.9 | 3.9 | 1.006 | 0.996 to 1.028 | 0.082 | 6.189 | within |
| graph-ab/memory0 | own.s13 | 10 | 5.3 | 4.2 | 1.267 | 1.247 to 1.282 | 0.000182 | 5.760 | within |
| graph-ab/memory0 | own.s14 | 10 | 4.4 | 5.0 | 0.885 | 0.874 to 0.892 | 0.000182 | 5.032 | within |
| graph-ab/memory0 | own.used | 10 | 3.0 | 3.0 | 1.008 | 1.003 to 1.016 | 0.0255 | 7.691 | within |
| graph-ab/toy | agg.empty | 10 | 3.1 | 3.1 | 1.007 | 0.995 to 1.015 | 0.162 | 7.553 | within |
| graph-ab/toy | dir.selfloop | 10 | 3.4 | 3.4 | 1.007 | 0.994 to 1.027 | 0.0819 | 6.910 | within |
| graph-ab/toy | dir.two_hop | 10 | 6.0 | 5.8 | 1.030 | 1.014 to 1.046 | 0.000583 | 4.441 | within |
| graph-ab/toy | null.in | 10 | 3.3 | 3.3 | 1.011 | 1.003 to 1.022 | 0.0101 | 7.062 | within |
| graph-ab/toy | null.literals | 10 | 0.1 | 0.1 | 0.991 | 0.925 to 1.081 | 0.618 | 181.180 | within |
| graph-ab/toy | null.neq | 10 | 3.1 | 3.0 | 1.015 | 1.000 to 1.023 | 0.0155 | 7.581 | within |
| graph-ab/toy | null.order | 10 | 3.9 | 3.9 | 1.006 | 0.992 to 1.017 | 0.496 | 6.156 | within |
| graph-ab/toy | opt.count | 10 | 4.6 | 4.6 | 1.013 | 0.997 to 1.027 | 0.0493 | 5.391 | within |
| graph-ab/toy | opt.where | 10 | 4.1 | 4.0 | 1.018 | 1.011 to 1.036 | 0.00459 | 6.000 | within |
| graph-ab/toy | opt.whole | 10 | 7.9 | 8.0 | 0.993 | 0.976 to 1.003 | 0.186 | 3.498 | within |
| graph-ab/toy | param.list | 10 | 5.1 | 5.1 | 1.006 | 0.977 to 1.031 | 0.449 | 4.949 | within |
| graph-ab/toy | param.quote | 10 | 3.0 | 3.0 | 1.009 | 0.990 to 1.024 | 0.0639 | 7.775 | within |
| graph-ab/toy | str.contains | 10 | 3.1 | 3.1 | 1.008 | 0.989 to 1.025 | 0.473 | 7.398 | within |
| graph-ab/toy | type.int_string | 10 | 2.9 | 2.7 | 1.084 | 1.073 to 1.091 | 0.00018 | 8.449 | within |
| graph-ab/toy | uniq.comma | 10 | 4.3 | 4.3 | 0.999 | 0.979 to 1.029 | 0.65 | 5.630 | within |
| graph-ab/toy | uniq.nodes_repeat | 10 | 5.1 | 5.1 | 1.008 | 0.989 to 1.022 | 0.496 | 4.952 | within |
| graph-ab/toy | uniq.one_pattern | 10 | 4.9 | 4.9 | 0.998 | 0.980 to 1.011 | 0.52 | 5.072 | within |
| graph-ab/toy | uniq.two_clauses | 10 | 3.4 | 3.4 | 1.006 | 1.001 to 1.016 | 0.0451 | 6.882 | within |
| graph-ab/toy | var.cycle | 10 | 5.9 | 10.1 | 0.586 | 0.577 to 0.595 | 0.000183 | 2.973 | within |
| graph-ab/toy | var.undirected | 10 | 6.5 | 12.9 | 0.501 | 0.497 to 0.508 | 0.000183 | 2.547 | within |
| graph-ab/toy | var.zero | 10 | 3.0 | 2.9 | 1.044 | 1.036 to 1.057 | 0.000182 | 7.923 | within |
| labels-large-n1 | labels.filter_count | 10 | 4,701.2 | 4,712.1 | 0.998 | 0.959 to 1.034 | 0.85 | 1.250 | within |
| labels-large-n1 | labels.hop_count | 10 | 75.9 | 75.9 | 1.000 | 0.881 to 1.123 | 1 | 1.250 | within |
| labels-large-n1 | labels.point | 10 | 2.9 | 2.9 | 1.003 | 0.992 to 1.015 | 0.427 | 7.812 | within |
| labels-large-n1 | labels.top10 | 10 | 7,841.8 | 7,774.2 | 1.009 | 0.979 to 1.070 | 0.212 | 1.250 | within |
| labels-large-n2 | labels.filter_count | 10 | 5,400.2 | 5,534.7 | 0.976 | 0.858 to 1.100 | 0.345 | 1.250 | within |
| labels-large-n2 | labels.hop_count | 10 | 250.5 | 94,194 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n2 | labels.point | 10 | 3.1 | 3.1 | 1.004 | 0.982 to 1.017 | 1 | 7.477 | within |
| labels-large-n2 | labels.top10 | 10 | 7,749.5 | 7,623.1 | 1.017 | 0.948 to 1.091 | 0.212 | 1.250 | within |
| labels-large-n4 | labels.filter_count | 10 | 5,630.5 | 5,743.0 | 0.980 | 0.861 to 1.079 | 0.385 | 1.250 | within |
| labels-large-n4 | labels.hop_count | 10 | 258.5 | 94,702 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n4 | labels.point | 10 | 3.4 | 3.4 | 1.001 | 0.992 to 1.009 | 0.733 | 6.940 | within |
| labels-large-n4 | labels.top10 | 10 | 7,818.0 | 7,666.9 | 1.020 | 0.959 to 1.042 | 0.241 | 1.250 | within |
| labels-large-n8 | labels.filter_count | 10 | 5,488.5 | 5,631.9 | 0.975 | 0.841 to 1.109 | 0.307 | 1.250 | within |
| labels-large-n8 | labels.hop_count | 10 | 275.6 | 94,034 | 0.003 | 0.003 to 0.003 | 0.000183 | 1.250 | within |
| labels-large-n8 | labels.point | 10 | 4.0 | 4.0 | 1.000 | 0.992 to 1.006 | 0.734 | 6.010 | within |
| labels-large-n8 | labels.top10 | 10 | 8,143.8 | 8,075.0 | 1.009 | 0.977 to 1.066 | 0.241 | 1.250 | within |
| labels-small-n1 | labels.filter_count | 10 | 423.0 | 423.1 | 1.000 | 0.849 to 1.116 | 0.97 | 1.250 | within |
| labels-small-n1 | labels.hop_count | 10 | 11.4 | 11.2 | 1.017 | 0.950 to 1.082 | 0.257 | 2.791 | within |
| labels-small-n1 | labels.point | 10 | 2.9 | 2.9 | 1.008 | 0.986 to 1.028 | 0.406 | 7.854 | within |
| labels-small-n1 | labels.top10 | 10 | 765.6 | 750.5 | 1.020 | 0.984 to 1.052 | 0.104 | 1.250 | within |
| labels-small-n2 | labels.filter_count | 10 | 500.8 | 517.0 | 0.969 | 0.859 to 1.115 | 0.307 | 1.250 | within |
| labels-small-n2 | labels.hop_count | 10 | 31.0 | 7,853.8 | 0.004 | 0.004 to 0.004 | 0.000183 | 1.250 | within |
| labels-small-n2 | labels.point | 10 | 3.0 | 3.0 | 1.001 | 0.984 to 1.016 | 0.88 | 7.649 | within |
| labels-small-n2 | labels.top10 | 10 | 835.6 | 826.6 | 1.011 | 0.983 to 1.055 | 0.186 | 1.250 | within |
| labels-small-n4 | labels.filter_count | 10 | 505.8 | 521.0 | 0.971 | 0.928 to 1.012 | 0.064 | 1.250 | within |
| labels-small-n4 | labels.hop_count | 10 | 32.8 | 7,704.4 | 0.004 | 0.004 to 0.005 | 0.000183 | 1.250 | within |
| labels-small-n4 | labels.point | 10 | 3.3 | 3.3 | 1.000 | 0.981 to 1.015 | 0.91 | 7.139 | within |
| labels-small-n4 | labels.top10 | 10 | 908.2 | 890.4 | 1.020 | 0.971 to 1.064 | 0.345 | 1.250 | within |
| labels-small-n8 | labels.filter_count | 10 | 516.8 | 532.9 | 0.970 | 0.857 to 1.092 | 0.212 | 1.250 | within |
| labels-small-n8 | labels.hop_count | 10 | 41.0 | 7,633.8 | 0.005 | 0.005 to 0.006 | 0.000183 | 1.250 | within |
| labels-small-n8 | labels.point | 10 | 3.9 | 3.9 | 0.998 | 0.985 to 1.012 | 0.677 | 6.173 | within |
| labels-small-n8 | labels.top10 | 10 | 999.8 | 986.8 | 1.013 | 0.974 to 1.063 | 0.273 | 1.250 | within |
| ldbc-large | ldbc.fans | 10 | 15.4 | 15.4 | 1.003 | 0.984 to 1.022 | 0.521 | 2.302 | within |
| ldbc-large | ldbc.friend_post_tags | 10 | 385.3 | 338.7 | 1.138 | 1.121 to 1.154 | 0.000183 | 1.250 | within |
| ldbc-large | ldbc.friends | 10 | 19.0 | 17.7 | 1.075 | 1.048 to 1.099 | 0.000183 | 2.132 | within |
| ldbc-large | ldbc.friends_of_friends | 10 | 77.3 | 59.6 | 1.297 | 1.270 to 1.316 | 0.000183 | 1.250 | over |
| ldbc-large | ldbc.long_posts | 10 | 3,018.3 | 3,013.0 | 1.002 | 0.966 to 1.050 | 0.734 | 1.250 | within |
| ldbc-large | ldbc.profile | 10 | 3.1 | 3.1 | 1.003 | 0.993 to 1.023 | 0.226 | 7.416 | within |
| ldbc-large | ldbc.reach2 | 10 | 69.8 | 59.2 | 1.179 | 1.099 to 1.249 | 0.000183 | 1.250 | within |
| ldbc-large | ldbc.recent_posts | 10 | 8.9 | 8.7 | 1.029 | 1.011 to 1.041 | 0.00219 | 3.304 | within |
| ldbc-small | ldbc.fans | 10 | 16.9 | 16.8 | 1.003 | 0.982 to 1.033 | 0.273 | 2.190 | within |
| ldbc-small | ldbc.friend_post_tags | 10 | 72.7 | 64.5 | 1.127 | 1.114 to 1.135 | 0.000183 | 1.250 | within |
| ldbc-small | ldbc.friends | 10 | 13.8 | 12.8 | 1.078 | 1.060 to 1.092 | 0.000183 | 2.566 | within |
| ldbc-small | ldbc.friends_of_friends | 10 | 28.6 | 22.1 | 1.291 | 1.278 to 1.305 | 0.000183 | 1.903 | within |
| ldbc-small | ldbc.long_posts | 10 | 256.6 | 256.9 | 0.999 | 0.906 to 1.105 | 1 | 1.250 | within |
| ldbc-small | ldbc.profile | 10 | 3.1 | 3.1 | 1.006 | 0.981 to 1.029 | 0.385 | 7.481 | within |
| ldbc-small | ldbc.reach2 | 10 | 27.1 | 22.4 | 1.208 | 1.156 to 1.279 | 0.000183 | 1.891 | within |
| ldbc-small | ldbc.recent_posts | 10 | 7.8 | 7.6 | 1.030 | 1.004 to 1.050 | 0.0058 | 3.646 | within |
| tpch-large | tpch.by_nation | 10 | 18,239 | 17,141 | 1.064 | 1.000 to 1.130 | 0.00911 | 1.250 | within |
| tpch-large | tpch.by_region | 10 | 2,458.4 | 1,990.3 | 1.235 | 1.136 to 1.344 | 0.000183 | 1.250 | gray |
| tpch-large | tpch.orders_of | 10 | 4.5 | 4.3 | 1.052 | 1.040 to 1.067 | 0.000183 | 5.701 | within |
| tpch-large | tpch.orders_with_part | 10 | 14.8 | 14.5 | 1.023 | 1.011 to 1.042 | 0.00101 | 2.382 | within |
| tpch-large | tpch.point | 10 | 2.9 | 2.9 | 1.003 | 0.983 to 1.025 | 0.45 | 7.835 | within |
| tpch-large | tpch.revenue_of | 10 | 6.3 | 6.1 | 1.033 | 1.013 to 1.039 | 0.00044 | 4.267 | within |
| tpch-large | tpch.segment_scan | 10 | 574.5 | 573.5 | 1.002 | 0.960 to 1.045 | 0.734 | 1.250 | within |
| tpch-large | tpch.top_orders | 10 | 6,376.4 | 6,418.5 | 0.993 | 0.850 to 1.064 | 0.734 | 1.250 | within |
| tpch-small | tpch.by_nation | 10 | 1,517.9 | 1,406.1 | 1.079 | 1.060 to 1.086 | 0.000183 | 1.250 | within |
| tpch-small | tpch.by_region | 10 | 236.6 | 188.6 | 1.255 | 1.240 to 1.301 | 0.000183 | 1.250 | gray |
| tpch-small | tpch.orders_of | 10 | 4.9 | 4.7 | 1.035 | 1.030 to 1.047 | 0.000181 | 5.230 | within |
| tpch-small | tpch.orders_with_part | 10 | 13.0 | 12.7 | 1.025 | 1.020 to 1.032 | 0.000246 | 2.579 | within |
| tpch-small | tpch.point | 10 | 2.9 | 2.9 | 1.006 | 0.991 to 1.018 | 0.121 | 7.856 | within |
| tpch-small | tpch.revenue_of | 10 | 7.1 | 6.8 | 1.038 | 1.031 to 1.044 | 0.000183 | 3.926 | within |
| tpch-small | tpch.segment_scan | 10 | 62.7 | 61.3 | 1.023 | 0.937 to 1.069 | 0.623 | 1.250 | within |
| tpch-small | tpch.top_orders | 10 | 605.0 | 608.3 | 0.995 | 0.973 to 1.023 | 0.623 | 1.250 | within |

R3's verdicts:

| rule | limit | checked | within | gray | over | which gray | which over |
|---|---|---|---|---|---|---|---|
| R3 time, per pair | ≤ 1.25× (≤ +20 µs when the hand-written median is under 50 µs), whole 95% interval | 105 | 102 | 2 | 1 | `tpch.by_region` (tpch-large, 1.235), `tpch.by_region` (tpch-small, 1.255) | `ldbc.friends_of_friends` (ldbc-large, 1.297) |
| R3 geometric mean | 16 large TPC-H and LDBC pairs ≤ 1.10×, whole 95% interval | 1 | 1 | 0 | 0 |  |  |

A/A check: 32 of 32 intervals contain 1.

<details><summary>The A/A arm, end to end and execution alone</summary>

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 23.7 | 23.7 | 1.000 | 0.990 to 1.007 | 0.571 |
| ldbc-large | ldbc.friend_post_tags | 10 | 328.0 | 327.4 | 1.002 | 0.997 to 1.007 | 0.427 |
| ldbc-large | ldbc.friends | 10 | 30.8 | 30.8 | 1.000 | 0.993 to 1.007 | 0.791 |
| ldbc-large | ldbc.friends_of_friends | 10 | 69.3 | 69.3 | 1.000 | 0.989 to 1.011 | 1 |
| ldbc-large | ldbc.long_posts | 10 | 3,216.3 | 3,211.7 | 1.001 | 0.938 to 1.063 | 0.91 |
| ldbc-large | ldbc.profile | 10 | 8.0 | 8.0 | 0.999 | 0.987 to 1.011 | 0.678 |
| ldbc-large | ldbc.reach2 | 10 | 69.4 | 69.4 | 1.000 | 0.975 to 1.022 | 0.791 |
| ldbc-large | ldbc.recent_posts | 10 | 13.8 | 13.8 | 1.000 | 0.989 to 1.011 | 1 |
| tpch-large | tpch.by_nation | 10 | 17,517 | 17,230 | 1.017 | 0.957 to 1.044 | 0.734 |
| tpch-large | tpch.by_region | 10 | 2,160.7 | 2,173.2 | 0.994 | 0.935 to 1.062 | 0.791 |
| tpch-large | tpch.orders_of | 10 | 8.1 | 8.1 | 1.000 | 0.989 to 1.007 | 0.427 |
| tpch-large | tpch.orders_with_part | 10 | 21.9 | 21.9 | 0.999 | 0.997 to 1.002 | 0.91 |
| tpch-large | tpch.point | 10 | 5.4 | 5.4 | 1.000 | 0.985 to 1.012 | 0.496 |
| tpch-large | tpch.revenue_of | 10 | 11.6 | 11.6 | 0.998 | 0.990 to 1.008 | 0.91 |
| tpch-large | tpch.segment_scan | 10 | 636.7 | 636.6 | 1.000 | 0.907 to 1.103 | 0.91 |
| tpch-large | tpch.top_orders | 10 | 6,605.2 | 6,587.9 | 1.003 | 0.922 to 1.088 | 0.791 |

| workload | pair | reps | compiled µs | hand µs | ratio of medians | bootstrap 95% | Mann-Whitney p |
|---|---|---|---|---|---|---|---|
| ldbc-large | ldbc.fans | 10 | 15.2 | 15.2 | 1.001 | 0.982 to 1.020 | 0.97 |
| ldbc-large | ldbc.friend_post_tags | 10 | 310.7 | 312.1 | 0.996 | 0.968 to 1.025 | 0.623 |
| ldbc-large | ldbc.friends | 10 | 17.3 | 17.3 | 0.999 | 0.988 to 1.010 | 0.821 |
| ldbc-large | ldbc.friends_of_friends | 10 | 55.7 | 55.5 | 1.003 | 0.962 to 1.045 | 0.791 |
| ldbc-large | ldbc.long_posts | 10 | 2,929.3 | 2,936.4 | 0.998 | 0.914 to 1.094 | 0.97 |
| ldbc-large | ldbc.profile | 10 | 3.1 | 3.1 | 0.996 | 0.989 to 1.016 | 0.734 |
| ldbc-large | ldbc.reach2 | 10 | 56.9 | 56.9 | 1.000 | 0.966 to 1.034 | 0.91 |
| ldbc-large | ldbc.recent_posts | 10 | 8.5 | 8.5 | 1.000 | 0.993 to 1.008 | 0.82 |
| tpch-large | tpch.by_nation | 10 | 17,359 | 17,295 | 1.004 | 0.953 to 1.036 | 0.85 |
| tpch-large | tpch.by_region | 10 | 2,120.7 | 2,124.0 | 0.998 | 0.883 to 1.141 | 0.678 |
| tpch-large | tpch.orders_of | 10 | 4.1 | 4.1 | 1.000 | 0.986 to 1.011 | 0.91 |
| tpch-large | tpch.orders_with_part | 10 | 14.4 | 14.4 | 1.001 | 0.989 to 1.013 | 0.705 |
| tpch-large | tpch.point | 10 | 2.9 | 2.9 | 0.998 | 0.992 to 1.007 | 0.791 |
| tpch-large | tpch.revenue_of | 10 | 6.0 | 6.0 | 1.003 | 0.986 to 1.014 | 0.705 |
| tpch-large | tpch.segment_scan | 10 | 580.6 | 578.3 | 1.004 | 0.922 to 1.088 | 0.791 |
| tpch-large | tpch.top_orders | 10 | 6,471.0 | 6,463.7 | 1.001 | 0.963 to 1.044 | 0.97 |

</details>

Peak RSS of each part's process, MiB (largest over the repetitions; the warm arm's processes beside the cold arm's):

| part | peak RSS MiB | warm arm |
|---|---|---|
| conformance | 11.1 | 11.0 |
| labels-large | 13.9 | 14.0 |
| labels-small | 9.1 | 9.4 |
| ldbc-large | 11.6 | 12.0 |
| ldbc-small | 9.3 | 10.4 |
| tpch-large | 12.7 | 12.9 |
| tpch-small | 8.8 | 9.5 |

Load time and file size of each workload (median over the repetitions):

| workload | loads | load ms | file bytes |
|---|---|---|---|
| labels-large-n1 | 10 | 266.7 | 6168576 |
| labels-large-n2 | 10 | 313.5 | 6230016 |
| labels-large-n4 | 10 | 416.6 | 6111232 |
| labels-large-n8 | 10 | 576.5 | 6148096 |
| labels-small-n1 | 10 | 102.5 | 573440 |
| labels-small-n2 | 10 | 137.0 | 585728 |
| labels-small-n4 | 10 | 200.8 | 602112 |
| labels-small-n8 | 10 | 335.1 | 647168 |
| ldbc-large | 10 | 1632.2 | 31825920 |
| ldbc-small | 10 | 406.3 | 2932736 |
| tpch-large | 10 | 2107.0 | 45916160 |
| tpch-small | 10 | 416.3 | 4395008 |
<!-- study:end -->

## Sources

The compiler at the commit named in the results, `crates/humemdb-conformance/fixtures`, and `docs/research/experiments/graph-ab/results/raw/cases.json` for the A/B's hand-written SQL. The report script is [`experiments/overhead/report.py`](experiments/overhead/report.py), and the raw results are in [`experiments/overhead/results`](experiments/overhead/results/) (CI runs in `ci-*`, the timed study of 2026-12-01 in `timed-laptop-20261201`).
