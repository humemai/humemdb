# Paths on three dialects, checked against a breadth-first search

Research note, 2026-11-30, for issue #37. It follows [dialects and paths](cypher-dialects-and-paths.md), which measured speed on one graph shape. This note asks whether the SQL returns the right rows, and where each form blows up. This file is written by `experiments/paths/render.py` from `experiments/paths/results/`; change the script, not the file.

Versions: SQLite 3.54.1 (apsw), DuckDB 2.0.1, and PostgreSQL 19.0. Row counts and work counters repeat exactly. **Times are indicative only**: one run each, on a laptop that was doing other work, with the scripts at the lowest priority.

## Short answer

1. The forms agree with the Python reference: 80,500 comparisons on 49 small graphs (40 of them random, with self loops and parallel relationships), 0 differences. The row counts of the recursion also matched in 381 further cases.
2. The cheap "reach" form is **wrong for a lower bound of 2 or more** (274 of 1,002 answers differ). The [earlier note](cypher-dialects-and-paths.md) did not state this condition.
3. **A depth cap does not bound the work.** `*1..6` builds 126 trails on a grid and 1,109,122 on a graph with 10 relationships per node. From a leaf of a hub of degree 1,000, `*1..4` already builds 1,000,001.
4. An outer `LIMIT` stops the recursion early in all three databases, so a row budget can be written in SQL.
5. Without a bound, a walk never ends on a cycle. Trails always end, but 12 relationships (complete graph of 4) already give 5,250 trails from one node, and 20 relationships (a hub of degree 10) give 19,728,200.

## Method

- Reference: `oracle.py`, plain breadth-first searches in Python, with no SQL.
- Same graphs and indexes in every database (`graphs.py`, `engines.py`): chains, rings, complete graphs, diamonds, parallel relationships, grids, hubs, skewed "social" graphs, and tiny random multigraphs.
- Forms in `forms.py`: walk, trail (no relationship twice, Cypher's default), acyclic (no node twice), fixed join chains ("unroll"), reach (distinct end nodes), and shortest paths.
- Directions: `out` follows a relationship, `any` is an undirected pattern.
- DuckDB ran with 4 threads and 3 GB. PostgreSQL ran in a container limited to 4 CPUs and 4 GB, with `temp_file_limit` 4 GB. SQLite ran in memory.

## Agreement

| form (compared / different) | SQLite | DuckDB | PostgreSQL |
|---|---|---|---|
| CYCLE clause (trail) |  |  | 2,338 / 0 |
| JSON guard (trail) | 2,338 / 0 |  |  |
| acyclic | 2,338 / 0 | 2,338 / 0 | 2,338 / 0 |
| all shortest paths counted (USING KEY) |  | 536 / 0 |  |
| reach, lower bound 0 or 1 | 835 / 0 | 835 / 0 | 835 / 0 |
| reach, undirected, plus the closed-trail check | 501 / 0 | 501 / 0 | 501 / 0 |
| shortest: USING KEY (path) |  | 2,392 / 0 |  |
| shortest: enumerate trails (path) | 2,320 / 0 | 2,320 / 0 | 2,320 / 0 |
| shortest: first arrival, LIMIT 1 (length) | 2,392 / 0 | 2,392 / 0 | 2,392 / 0 |
| shortest: host search from both ends (path) | 1,906 / 0 | 1,906 / 0 | 1,906 / 0 |
| shortest: minimum depth (length) | 2,392 / 0 | 2,392 / 0 | 2,392 / 0 |
| shortest: parents in one statement (path) | 2,392 / 0 | 2,392 / 0 | 2,392 / 0 |
| trail | 2,338 / 0 | 2,338 / 0 | 2,338 / 0 |
| two variable parts, disjoint | 167 / 0 | 167 / 0 | 167 / 0 |
| unbounded reach | 161 / 0 | 161 / 0 | 161 / 0 |
| unbounded reach, undirected, plus the closed-trail check | 155 / 0 | 155 / 0 | 155 / 0 |
| undirected, OR in the join (trail) | 1,169 / 0 | 1,169 / 0 | 1,169 / 0 |
| undirected, two recursive terms (trail) | 1,169 / 0 |  |  |
| unroll (trail) | 2,338 / 0 | 2,338 / 0 | 2,338 / 0 |
| variable then fixed, excluded | 167 / 0 | 167 / 0 | 167 / 0 |
| walk | 2,338 / 0 | 2,338 / 0 | 2,338 / 0 |

Forms used outside their range, to show that the condition is needed:

| form (compared / different) | SQLite | DuckDB | PostgreSQL |
|---|---|---|---|
| reach, lower bound 2 or more | 1,002 / 274 | 1,002 / 274 | 1,002 / 274 |
| reach, undirected, lower bound 1 | 501 / 78 | 501 / 78 | 501 / 78 |
| unbounded reach, undirected | 155 / 27 | 155 / 27 | 155 / 27 |
| variable then fixed, not excluded | 167 / 85 | 167 / 85 | 167 / 85 |

- **Reach and the lower bound.** On two nodes with one relationship each way, `*3..4` from node 0 has no trail (there are only two relationships), but the reach form walks around the ring and returns both nodes. A walk can always be shortened to a path when the lower bound is 0 or 1, and not when it is higher.
- **Undirected start node.** A walk may go out and come back over the same relationship. One extra statement (`closed_trail`: leave by each relationship of the start node and search back without it) fixed every case, bounded and unbounded.
- **Two patterns in one `MATCH`.** Cypher also forbids reuse between `()-[*1..2]->()` and the next `-[r]->`. The recursion must return its list of used relationships, and the outer query must exclude them. Leaving that out gave wrong counts in 85 of 167 cases. Two variable parts need a disjointness test (`list_has_any` on DuckDB, `&&` on PostgreSQL, two `json_each` calls over the text list on SQLite).

## What each database offers

| on a ring of 3 nodes | SQLite | DuckDB | PostgreSQL |
|---|---|---|---|
| walk, no bound | **does not end** | **does not end** | **does not end** |
| walk, outer LIMIT | ends: 5 rows | ends: 5 rows | ends: 5 rows |
| walk, LIMIT in a sub-query under an aggregate | ends: 1000, 999 | ends: 1000, 999 | ends: 1000, 999 |
| walk, outer ORDER BY and LIMIT | **does not end** | **does not end** | **does not end** |
| walk, LIMIT inside the recursive term | ends: 100, 99 | refused | refused |
| walk, ORDER BY inside the recursive term | ends: 5 | refused | refused |
| UNION on the node only, no bound | ends: 3 | ends: 3 | ends: 3 |
| UNION on node and depth, no bound | **does not end** | **does not end** | **does not end** |
| CYCLE clause on the relationship id | refused | refused | ends: 4, 1 |
| SEARCH BREADTH FIRST clause | refused | refused | ends: 5 |
| two recursive terms (out and in) | ends: 3 | refused | refused |
| USING KEY | refused | ends: 3, 2 | refused |
| create property graph | not run | not run | refused |
| GRAPH_TABLE, one hop | not run | not run | refused |
| GRAPH_TABLE, quantifier {1,3} | not run | not run | refused |
| GRAPH_TABLE, ANY SHORTEST | not run | not run | refused |

- `CYCLE` and `SEARCH` exist on PostgreSQL only. `CYCLE` on the relationship id gives the same rows as the array guard; it did not do less work here.
- `USING KEY` exists on DuckDB only. SQLite alone accepts `ORDER BY` and `LIMIT` inside the recursive term, and two recursive terms.
- PostgreSQL 19.0 refused `CREATE PROPERTY GRAPH` and `GRAPH_TABLE`. The DuckPGQ extension was not tested.
- The one-statement "first arrival, `LIMIT 1`" form and the outer `LIMIT` rely on the databases producing rows lazily and level by level. That is how these versions behaved; SQL does not promise it.

## Where it blows up

Rows the recursion has to build, counted by the reference (lengths 1 to k, from one start node):

| graph | rows | `*1..2` | `*1..4` | `*1..6` | `*1..8` | `*1..10` |
|---|---|---|---|---|---|---|
| grid 20 x 20 | walk | 6 | 30 | 126 | 510 | 2,046 |
| grid 20 x 20 | trail | 6 | 30 | 126 | 510 | 2,046 |
| grid 20 x 20 | acyclic | 6 | 30 | 126 | 510 | 2,046 |
| grid 20 x 20 | reach (node, depth) | 5 | 14 | 27 | 44 | 65 |
| ring, either direction | walk | 6 | 30 | 126 | 510 | 2,046 |
| ring, either direction | trail | 4 | 8 | 12 | 16 | 20 |
| ring, either direction | acyclic | 4 | 8 | 12 | 16 | 20 |
| ring, either direction | reach (node, depth) | 5 | 14 | 27 | 44 | 65 |
| complete graph of 10 | walk | 90 | 7,380 | 597,870 | 48,427,560 | 3,922,632,450 |
| complete graph of 10 | trail | 90 | 7,146 | 537,282 | over 3 million | over 3 million |
| complete graph of 10 | acyclic | 81 | 3,609 | 79,209 | 623,529 | 986,409 |
| complete graph of 10 | reach (node, depth) | 19 | 39 | 59 | 79 | 99 |
| hub of degree 100, from a leaf | walk | 101 | 10,201 | 1,020,201 | 102,020,201 | 10,202,020,201 |
| hub of degree 100, from a leaf | trail | 101 | 10,001 | 970,499 | over 3 million | over 3 million |
| hub of degree 100, from a leaf | acyclic | 100 | 100 | 100 | 100 | 100 |
| hub of degree 100, from a leaf | reach (node, depth) | 101 | 202 | 303 | 404 | 505 |
| hub of degree 1,000, from a leaf | walk | 1,001 | 1,002,001 | 1,002,002,001 | 1,002,002,002,001 | 1,002,002,002,002,001 |
| hub of degree 1,000, from a leaf | trail | 1,001 | 1,000,001 | over 3 million | over 3 million | over 3 million |
| hub of degree 1,000, from a leaf | acyclic | 1,000 | 1,000 | 1,000 | 1,000 | 1,000 |
| hub of degree 1,000, from a leaf | reach (node, depth) | 1,001 | 2,002 | 3,003 | 4,004 | 5,005 |
| social 1,000 x 10 | walk | 110 | 11,110 | 1,111,110 | 111,111,110 | 11,111,111,110 |
| social 1,000 x 10 | trail | 110 | 11,105 | 1,109,122 | over 3 million | over 3 million |
| social 1,000 x 10 | acyclic | 110 | 11,001 | 1,078,912 | over 3 million | over 3 million |
| social 1,000 x 10 | reach (node, depth) | 97 | 1,442 | 3,416 | 5,396 | 7,376 |
| social 1,000 x 10, either direction | walk | 455 | 333,251 | 248,968,637 | 186,527,557,248 | 139,800,489,226,169 |
| social 1,000 x 10, either direction | trail | 443 | 290,761 | over 3 million | over 3 million | over 3 million |
| social 1,000 x 10, either direction | acyclic | 443 | 287,787 | over 3 million | over 3 million | over 3 million |
| social 1,000 x 10, either direction | reach (node, depth) | 343 | 2,343 | 4,343 | 6,343 | 8,343 |

A walk and a trail are the same on a graph without cycles (grid, diamonds). On an undirected ring walks double with every step while trails grow by a constant. On a hub, acyclic paths stop after two steps (nothing new to visit) while trails keep growing.

With no bound at all: complete graph of 3, 32 trails; of 4, 5,250; of 5, more than 20,000,000; 16 diamonds, 262,140; ring of 1,000, 1,000.

How far each database got when the bound was raised one step at a time (limit 10 s; a statement predicted above 60,000,000 rows was not started):

| series | database | deepest bound finished | rows | ms | next bound |
|---|---|---|---|---|---|
| social 1,000 x 10, trails | SQLite | 7 | 11,078,654 | 3,965 | `8`: not run |
| social 1,000 x 10, trails | DuckDB | 7 | 11,078,654 | 301 | `8`: not run |
| social 1,000 x 10, trails | PostgreSQL | 7 | 11,078,654 | 6,035 | `8`: not run |
| social 1,000 x 10, either direction, trails | SQLite | 5 | 7,468,580 | 2,367 | `6`: not run |
| social 1,000 x 10, either direction, trails | DuckDB | 5 | 7,468,580 | 165 | `6`: not run |
| social 1,000 x 10, either direction, trails | PostgreSQL | 5 | 7,468,580 | 3,389 | `6`: not run |
| hub of degree 1,000, trails | SQLite | 5 | 1,997,004 | 724 | `6`: not run |
| hub of degree 1,000, trails | DuckDB | 5 | 1,997,004 | 88 | `6`: not run |
| hub of degree 1,000, trails | PostgreSQL | 5 | 1,997,004 | 1,602 | `6`: not run |
| complete graph of 10, trails | SQLite | 7 | 4,583,395 | 1,594 | `8`: time limit |
| complete graph of 10, trails | DuckDB | 8 | 38,671,939 | 2,247 | `9`: not run |
| complete graph of 10, trails | PostgreSQL | 7 | 4,583,395 | 2,249 | `8`: time limit |
| complete graph of 10, acyclic | SQLite | 10 | 986,410 | 966 | every bound tried finished |
| complete graph of 10, acyclic | DuckDB | 10 | 986,410 | 39 | every bound tried finished |
| complete graph of 10, acyclic | PostgreSQL | 10 | 986,410 | 1,188 | every bound tried finished |
| social 1,000 x 10, reach | SQLite | 2000 | 1,977,477 | 9,704 | every bound tried finished |
| social 1,000 x 10, reach | DuckDB | 2000 | 1,977,477 | 361 | every bound tried finished |
| social 1,000 x 10, reach | PostgreSQL | 2000 | 1,977,477 | 3,179 | every bound tried finished |

At bound 7 on the social graph (11,078,654 trails) the times were 3,965 ms on SQLite, 301 on DuckDB, and 6,035 on PostgreSQL. Reach grows with nodes times depth, so it survives any bound here, but it keeps working long after the set of end nodes has stopped changing.

## Work per form

10,000 nodes with 10 relationships each. Directed forms use bound 4, undirected ones bound 3. Counters are per database and cannot be compared across databases.

| database | form | direction | k | ms | work |
|---|---|---|---|---|---|
| SQLite | walk | out | 4 | 2.9 | 248,901 VM steps |
| SQLite | trail | out | 4 | 4.0 | 371,115 VM steps |
| SQLite | acyclic | out | 4 | 4.1 | 370,593 VM steps |
| SQLite | unroll (trail) | out | 4 | 3.9 | 396,132 VM steps |
| SQLite | reach | out | 4 | 3.3 | 142,629 VM steps |
| SQLite | trail | any: UNION ALL of both directions | 3 | 87 | 4,062,588 VM steps |
| SQLite | trail | any: OR in the join | 3 | 11 | 1,209,599 VM steps |
| SQLite | unroll (trail) | any: UNION ALL of both directions | 3 | 8.5 | 968,335 VM steps |
| SQLite | trail, JSON guard | out | 4 | 8.7 | 753,229 VM steps |
| SQLite | trail | any: two recursive terms | 3 | 10 | 1,113,339 VM steps |
| SQLite | trail, join order forced with CROSS JOIN | out | 4 | 3.9 | 371,115 VM steps |
| DuckDB | walk | out | 4 | 5.1 | 156,667 intermediate rows, 100,000 scanned |
| DuckDB | trail | out | 4 | 5.8 | 156,667 intermediate rows, 100,000 scanned |
| DuckDB | acyclic | out | 4 | 3.6 | 156,562 intermediate rows, 100,000 scanned |
| DuckDB | unroll (trail) | out | 4 | 3.6 | 64,992 intermediate rows, 300,120 scanned |
| DuckDB | reach | out | 4 | 4.7 | 132,022 intermediate rows, 100,000 scanned |
| DuckDB | trail | any: UNION ALL of both directions | 3 | 15 | 544,796 intermediate rows, 200,000 scanned |
| DuckDB | trail | any: OR in the join | 3 | 129 | 446,844 intermediate rows, 302,048 scanned |
| DuckDB | unroll (trail) | any: UNION ALL of both directions | 3 | 5.6 | 195,239 intermediate rows, 200,860 scanned |
| PostgreSQL | walk | out | 4 | 5.4 | 11,111 recursion rows, 3,381 buffer pages |
| PostgreSQL | trail | out | 4 | 5.6 | 11,111 recursion rows, 4,642 buffer pages |
| PostgreSQL | acyclic | out | 4 | 4.9 | 11,090 recursion rows, 3,381 buffer pages |
| PostgreSQL | unroll (trail) | out | 4 | 4.8 | 0 recursion rows, 5,165 buffer pages |
| PostgreSQL | reach | out | 4 | 2.4 | 4,632 recursion rows, 2,624 buffer pages |
| PostgreSQL | trail | any: UNION ALL of both directions | 3 | 35 | 28,794 recursion rows, 3,822 buffer pages |
| PostgreSQL | trail | any: OR in the join | 3 | 19 | 28,794 recursion rows, 23,946 buffer pages |
| PostgreSQL | unroll (trail) | any: UNION ALL of both directions | 3 | 26 | 0 recursion rows, 3,865 buffer pages |
| PostgreSQL | trail, CYCLE clause | out | 4 | 11 | 11,111 recursion rows, 4,642 buffer pages |

- **SQLite, undirected.** Joining a `UNION ALL` of both directions took 4,062,588 VM steps, against 1,113,339 with two recursive terms and 1,209,599 with `OR` in the join. Per row of the recursion the first and second cost 141 and 39 steps here, and 61 and 39 on a graph a tenth the size, so the first grows with the graph and the second does not. I infer that SQLite builds the union of all relationships once per statement.
- **DuckDB, undirected.** The reverse choice: `OR` in the join took 129 ms against 15 for `UNION ALL`.
- **DuckDB, any recursion.** It scanned 100,000 rows, the whole relationship table, for one start node.
- **SQLite guard.** A JSON array instead of the delimited text took 2.0 times the VM steps.

## Is there a longer path? The price of "reaching the cap is an error"

A silently shorter answer is avoided by asking whether any trail longer than the cap exists. Social graph with 1,000 nodes, where one always does:

| database | cap | statement | ms | work |
|---|---|---|---|---|
| SQLite | 3 | count to the cap | 1.3 | 37,115 VM steps |
| SQLite | 3 | exists beyond the cap | 3.9 | 222,184 VM steps |
| SQLite | 3 | exists beyond the cap, depth first | 0.2 | 917 VM steps |
| SQLite | 4 | count to the cap | 5.3 | 370,989 VM steps |
| SQLite | 4 | exists beyond the cap | 32 | 2,220,634 VM steps |
| SQLite | 4 | exists beyond the cap, depth first | 0.2 | 1,137 VM steps |
| SQLite | 5 | count to the cap | 38 | 3,707,959 VM steps |
| SQLite | 5 | exists beyond the cap | 222 | 22,191,295 VM steps |
| SQLite | 5 | exists beyond the cap, depth first | 0.2 | 1,357 VM steps |
| DuckDB | 3 | count to the cap | 2.0 | 15,667 intermediate rows, 10,000 scanned |
| DuckDB | 3 | exists beyond the cap | 2.8 | 39,644 intermediate rows, 10,000 scanned |
| DuckDB | 4 | count to the cap | 2.3 | 66,642 intermediate rows, 10,000 scanned |
| DuckDB | 4 | exists beyond the cap | 6.3 | 269,421 intermediate rows, 10,000 scanned |
| DuckDB | 5 | count to the cap | 5.6 | 576,117 intermediate rows, 10,000 scanned |
| DuckDB | 5 | exists beyond the cap | 66 | 2,565,351 intermediate rows, 10,000 scanned |
| PostgreSQL | 3 | count to the cap | 1.8 | 1,111 recursion rows, 348 buffer pages |
| PostgreSQL | 3 | exists beyond the cap | 1.0 | 1,112 recursion rows, 351 buffer pages |
| PostgreSQL | 4 | count to the cap | 7.1 | 11,106 recursion rows, 3,582 buffer pages |
| PostgreSQL | 4 | exists beyond the cap | 6.7 | 11,107 recursion rows, 3,585 buffer pages |
| PostgreSQL | 5 | count to the cap | 62 | 111,002 recursion rows, 35,344 buffer pages |
| PostgreSQL | 5 | exists beyond the cap | 53 | 111,003 recursion rows, 35,347 buffer pages |

- PostgreSQL stops at the first deeper row: 111,003 rows against 111,002 for the query itself, so the check costs about as much as the query again.
- SQLite in its default order builds the whole next level: 6.0 times the query's VM steps at cap 5. With `ORDER BY` depth descending inside the recursion it took 1,357 steps.
- DuckDB builds the next level: 4.5 times the intermediate rows at cap 5.
- When no longer path exists, the check has to explore everything up to the cap in any database (not measured separately).

## A row budget

`LIMIT` of one row more than a budget of 100,000, over a recursion that would build far more:

| graph | database | form | ms | deepest row | other |
|---|---|---|---|---|---|
| complete graph of 12, trails, bound 8 | SQLite | outer LIMIT | 196 | 5 | 2.0 MiB more memory |
| complete graph of 12, trails, bound 8 | SQLite | outer LIMIT, depth first (ORDER BY d DESC in the recursion) | 32 | 8 | 0.1 MiB more memory |
| complete graph of 12, trails, bound 8 | SQLite | LIMIT inside the recursion | 202 | 5 | 2.0 MiB more memory |
| hub of degree 2,000, trails, bound 6 | SQLite | outer LIMIT | 628 | 4 | 2.0 MiB more memory |
| hub of degree 2,000, trails, bound 6 | SQLite | outer LIMIT, depth first (ORDER BY d DESC in the recursion) | 51 | 6 | 0.3 MiB more memory |
| hub of degree 2,000, trails, bound 6 | SQLite | LIMIT inside the recursion | 668 | 4 | 2.0 MiB more memory |
| complete graph of 12, trails, bound 8 | DuckDB | outer LIMIT | 9.0 | 5 | 772,865 intermediate rows |
| hub of degree 2,000, trails, bound 6 | DuckDB | outer LIMIT | 276 | 4 | 8,412,523 intermediate rows |
| complete graph of 12, trails, bound 8 | PostgreSQL | outer LIMIT | 47 | 5 |  |
| hub of degree 2,000, trails, bound 6 | PostgreSQL | outer LIMIT | 41 | 4 |  |

- All three stopped. The outer `LIMIT` only works while nothing between it and the recursion sorts or aggregates (see the probes above).
- SQLite was faster depth first (51 ms against 628 on the hub), I infer because the default order keeps a long queue.
- DuckDB goes far past the budget: 8,412,523 intermediate rows on the hub for a budget of 100,000. I infer it finishes the level it is on.
- How a statement reports that the budget was hit (so that it becomes an error) is not built or tested here.

## Shortest paths

| case | length | cap | rows (node, depth) up to the cap | nodes reachable |
|---|---|---|---|---|
| social 10,000 x 10, 3 hops | 3 | 15 | 110,917 | 9,812 |
| social 10,000 x 10, 8 hops (farthest) | 8 | 15 | 110,917 | 9,812 |
| social 10,000 x 10, no path | no path | 15 | 110,917 | 9,812 |
| 16 diamonds in a row | 32 | 32 | 49 | 49 |
| 18 diamonds in a row | 36 | 36 | 55 | 55 |
| chain of 2,000 | 1999 | 2000 | 2,000 | 2,000 |
| chain of 4,000 | 3999 | 4000 | 4,000 | 4,000 |

| case | form (ms) | SQLite | DuckDB | PostgreSQL |
|---|---|---|---|---|
| social 10,000 x 10, 3 hops | minimum depth (length) | 258 | 53 | 187 |
| social 10,000 x 10, 3 hops | first arrival, LIMIT 1 (length) | 2.7 | 10 | 1.1 |
| social 10,000 x 10, 3 hops | parents in one statement (path) | 322 | 84 | 209 |
| social 10,000 x 10, 3 hops | parents, join written y.d = x.d + 1 (path) | 322 | 395 | 11,907 |
| social 10,000 x 10, 3 hops | host search from both ends (path) | 1.5 | 13 | 5.4 |
| social 10,000 x 10, 3 hops | USING KEY (path) |  | 5.5 |  |
| social 10,000 x 10, 8 hops (farthest) | minimum depth (length) | 274 | 71 | 185 |
| social 10,000 x 10, 8 hops (farthest) | first arrival, LIMIT 1 (length) | 114 | 12 | 59 |
| social 10,000 x 10, 8 hops (farthest) | parents in one statement (path) | 345 | 70 | 216 |
| social 10,000 x 10, 8 hops (farthest) | parents, join written y.d = x.d + 1 (path) | 333 | 212 | 12,436 |
| social 10,000 x 10, 8 hops (farthest) | host search from both ends (path) | 3.3 | 29 | 11 |
| social 10,000 x 10, 8 hops (farthest) | USING KEY (path) |  | 13 |  |
| social 10,000 x 10, no path | minimum depth (length) | 276 | 17 | 187 |
| social 10,000 x 10, no path | first arrival, LIMIT 1 (length) | 278 | 25 | 184 |
| social 10,000 x 10, no path | parents in one statement (path) | 311 | 67 | 194 |
| social 10,000 x 10, no path | parents, join written y.d = x.d + 1 (path) | 309 | 248 | 194 |
| social 10,000 x 10, no path | host search from both ends (path) | 0.9 | 11 | 4.2 |
| social 10,000 x 10, no path | USING KEY (path) |  | 13 |  |
| 16 diamonds in a row | minimum depth (length) | 0.1 | 1.2 | 0.5 |
| 16 diamonds in a row | first arrival, LIMIT 1 (length) | 0.1 | 1.2 | 0.3 |
| 16 diamonds in a row | parents in one statement (path) | 0.2 | 2.8 | 0.6 |
| 16 diamonds in a row | parents, join written y.d = x.d + 1 (path) | 0.2 | 2.8 | 0.6 |
| 16 diamonds in a row | host search from both ends (path) | 6.9 | 86 | 20 |
| 16 diamonds in a row | enumerate trails (path) | 132 | 23 | 234 |
| 16 diamonds in a row | USING KEY (path) |  | 3.4 |  |
| 18 diamonds in a row | minimum depth (length) | 0.1 | 1.2 | 0.5 |
| 18 diamonds in a row | first arrival, LIMIT 1 (length) | 0.1 | 1.2 | 0.4 |
| 18 diamonds in a row | parents in one statement (path) | 0.3 | 2.8 | 0.7 |
| 18 diamonds in a row | parents, join written y.d = x.d + 1 (path) | 0.2 | 2.9 | 0.7 |
| 18 diamonds in a row | host search from both ends (path) | 8.2 | 93 | 26 |
| 18 diamonds in a row | enumerate trails (path) | 567 | 64 | 963 |
| 18 diamonds in a row | USING KEY (path) |  | 3.4 |  |
| chain of 2,000 | minimum depth (length) | 0.7 | 13 | 1.9 |
| chain of 2,000 | first arrival, LIMIT 1 (length) | 0.8 | 25 | 1.5 |
| chain of 2,000 | parents in one statement (path) | 4.3 | 42 | 126 |
| chain of 2,000 | parents, join written y.d = x.d + 1 (path) | 4.3 | 38 | 23 |
| chain of 2,000 | host search from both ends (path) | not run | not run | not run |
| chain of 2,000 | USING KEY (path) |  | 1,214 |  |
| chain of 4,000 | minimum depth (length) | 1.4 | 68 | 3.2 |
| chain of 4,000 | first arrival, LIMIT 1 (length) | 1.3 | 72 | 2.9 |
| chain of 4,000 | parents in one statement (path) | 10 | 71 | 488 |
| chain of 4,000 | parents, join written y.d = x.d + 1 (path) | 10 | 60 | 90 |
| chain of 4,000 | host search from both ends (path) | not run | not run | not run |
| chain of 4,000 | USING KEY (path) |  | 2,002 |  |

- The search from both ends, driven by the host, agreed everywhere and took 0.9 to 29 ms on the social graph. It was not run on the chains.
- The "minimum depth" form always explores up to the cap. "First arrival" stops early when there is a path, and explores up to the cap when there is none (SQLite: 2.7 ms for a 3 hop path, 278 for no path).
- Enumerating trails and keeping the shortest grows with the number of paths: 567 ms on SQLite, 64 on DuckDB, and 963 on PostgreSQL for 55 nodes (18 diamonds).
- **PostgreSQL join estimates.** Returning the path in one statement joins the recursion's output to itself. Written `y.d = x.d + 1` it took 11,907 ms on PostgreSQL for a 3 hop path; written `y.d - x.d = 1` it took 209 ms. `EXPLAIN ANALYZE` of the first showed it joining the two copies to each other before the relationship table, a join of millions of rows, because it can only guess how large they are. Neither spelling wins everywhere: on the chain of 4,000 the second was slower (488 ms against 90).
- DuckDB `USING KEY` is good on short paths and slow on long ones: 2,002 ms on a chain of 4,000, against 68 for the plain recursion.
- `allShortestPaths` can be exponential in its result: 20 diamonds (80 relationships) have 1,048,576 shortest paths. DuckDB can count them level by level with `USING KEY` (checked); listing them needs the same row budget as trails.

## What this means for version 0 (recommendations, nothing decided)

| open point | recommendation | why |
|---|---|---|
| cap on bounded paths | keep the proposed default of 6 as a compile-time rule, but do not treat it as a safety limit | item 3 above |
| row budget (new) | add one per statement, default 10 million rows of the recursion, settable, exceeding it is an error; keep the time limit as the backstop | the social graph at `*1..6` needs 1,109,122 rows, so 1 million would refuse it; at bound 7 the three databases built 11,078,654 in the times above |
| unbounded `*` | later, as proposed: a cap that raises; run the "longer path" check as its own statement, depth first on SQLite | the check costs up to a whole extra level |
| `count(DISTINCT end)` and existence | use reach only for a lower bound of 0 or 1; add the start-node check for undirected patterns; these need no cap even when unbounded (`UNION` on the node ends on any graph) | agreement tables |
| uniqueness | one trail guard per dialect that returns the used list, so other patterns of the same `MATCH` can exclude it | 85 of 167 wrong without |
| undirected step | two recursive terms on SQLite, `UNION ALL` on DuckDB; PostgreSQL either | work table |
| `shortestPath` | later, the host search from both ends; no trail enumeration | shortest path tables |

Not decided and not measured here: the budget's default on a server-sized machine, memory use on DuckDB and PostgreSQL, weighted paths, filters on relationships inside the path, and graphs larger than these.

## Run it

```
cd docs/research/experiments/paths
docker run -d --name paths-pg --cpus 4 --memory 4g --shm-size 1g -e POSTGRES_PASSWORD=hdb37 -p 127.0.0.1:55437:5432 postgres:19 -c shared_buffers=1GB -c work_mem=64MB -c temp_file_limit=4GB -c fsync=off
W=(--with 'apsw==3.54.1.0' --with 'duckdb==2.0.1' --with 'psycopg[binary]==3.3.9')
uv run "${W[@]}" python features.py results/features.json
uv run "${W[@]}" python agree.py results/agree.json
uv run "${W[@]}" python blowup.py results
uv run --no-project python render.py
docker rm -f -v paths-pg
```
