# SQLite, DuckDB, and PostgreSQL for a Cypher translator, and the cost of paths

Research note, 2026-11-30, for issues #41 and #37.

**Decided, 2026-11-30 (the current decision, open to change):** bounded paths are capped at 6 by default, and unbounded paths come later with an error at the cap. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged. The path proposals are extended by [the paths check](cypher-paths-checked.md) ([#37](https://github.com/humemai/humemdb/issues/37)):

- A cap of 6 does not bound the work: from a leaf of a hub of degree 1,000, `*1..4` already builds 1,000,001 trails. The check recommends a budget of 10 million rows of the recursion per statement, with an error when it is exceeded.
- For undirected recursion it recommends two recursive terms on SQLite and `UNION ALL` on DuckDB.
- DuckDB `USING KEY` is good on short paths and slow on long ones: 2,002 ms on a chain of 4,000, against 68 for the plain recursion.

## Feature table

`experiments/cypher/dialect_probe.py` runs 93 small probes against SQLite 3.38.5, 3.44.2, and 3.54.1, DuckDB 1.1.3, 1.4.5, and 2.0.1, and PostgreSQL 14, 18, and 19. A cell shows the returned rows, `error`, or what happened. The full results are in `experiments/cypher/results/`.

| feature or expression | SQLite 3.54.1 | DuckDB 2.0.1 | PostgreSQL 19 | older versions that behave differently |
|---|---|---|---|---|
| recursive CTE | `[[5]]` | `[[5]]` | `[[5]]` |  |
| `CYCLE` clause | error | error | `[[4]]` |  |
| `USING KEY` | not run | `[[3]]` | not run | DuckDB 1.1.3 |
| `ORDER BY` inside recursion | `[[4]]` | error | error |  |
| aggregate inside recursion | error | ran until interrupted | error |  |
| two references to the recursive table | error | `[[3]]` | error |  |
| `UPDATE ... RETURNING` | `[[1, "z"]]` | `[[1, "z"]]` | `[[1, "z"]]` | DuckDB 1.1.3 |
| `INSERT` inside a CTE | error | `[[7]]` | `[[7]]` | DuckDB 1.1.3, DuckDB 1.4.5 |
| `ON CONFLICT DO UPDATE` | `[[1, "b"]]` | `[[1, "b"]]` | `[[1, "b"]]` |  |
| partial unique index upsert | `[[1]]` | error | `[[1]]` |  |
| SQL `MERGE` | error | `[[1]]` | `[[1]]` | DuckDB 1.1.3, PostgreSQL 14.25 |
| savepoints | `[[1]]` | error | `[[1]]` |  |
| integer key fills itself | `[[1]]` | error | error |  |
| identity column | error | error | `[[1]]` |  |
| foreign keys enforced by default (an orphan insert) | `[[1]]` | error | error |  |
| `ON DELETE CASCADE` | `[]` | error | `[]` |  |
| delete referencing rows then target, one transaction | `[[1]]` | error | `[[1]]` |  |
| `7/2` | `[[3]]` | `[[3.5]]` | `[[3]]` |  |
| `1/0` | `[[null]]` | `[["inf"]]` | error |  |
| `round(-2.5)` on a double | `[[-3.0]]` | `[[-3.0]]` | `[[-2.0]]` |  |
| int64 overflow | `[[9.223372036854776e+18]]` | error | error |  |
| `upper('é')` | `[["é"]]` | `[["É"]]` | `[["É"]]` |  |
| `'Alice' LIKE 'a%'` | `[[1]]` | `[[false]]` | `[[false]]` |  |
| `CAST('abc' AS INTEGER)` | `[[0]]` | error | error |  |
| integer column = `'abc'` | `[[0]]` | error | error |  |
| nulls in ascending order | `[[null], [1], [2]]` | `[[1], [2], [null]]` | `[[1], [2], [null]]` |  |
| nulls in descending order | `[[2], [1], [null]]` | `[[2], [1], [null]]` | `[[null], [2], [1]]` |  |
| `ORDER BY` in a list aggregate | `[["[2,1]"]]` | `[[[2, 1]]]` | `[[[2, 1]]]` | SQLite 3.38.5 |
| list aggregate of nothing | `[["[]"]]` | `[[null]]` | `[[null]]` |  |
| `IS NOT DISTINCT FROM` | `[[1]]` | `[[true]]` | `[[true]]` | SQLite 3.38.5 |
| `LATERAL` | error | `[[1, 2]]` | `[[1, 2]]` |  |
| `VALUES ... AS t(a,b)` | error | `[[2]]` | `[[2]]` |  |
| `RIGHT JOIN` | `[[1]]` | `[[1]]` | `[[1]]` | SQLite 3.38.5 |
| left join of a joined group | `[[1, 2], [2, null]]` | `[[1, 2], [2, null]]` | `[[1, 2], [2, null]]` |  |
| JSON of boolean, float, int64 | ok | ok | ok |  |
| `->>` on an integer | `[[1]]` | `[["1"]]` | `[["1"]]` |  |
| binary JSON | `[["blob"]]` | `[["JSON"]]` | `[["jsonb"]]` | SQLite 3.38.5, SQLite 3.44.2 |
| mixed-type list | `[["[1,\"a\",1]"]]` | error | error |  |
| `$name` parameter | `[[5]]` | `[[5]]` | error |  |
| unknown name in double quotes | `[["nosuch"]]` | error | error |  |
| unknown name in backticks | error | error | error |  |
| quoted names ignore case | `[["x"]]` | `[["x"]]` | error |  |
| two long names equal in 63 bytes | `[["both created"]]` | `[["both created"]]` | error |  |
| write refused in read-only mode | error | error | error |  |
| `CREATE PROPERTY GRAPH` | error | error | error |  |

## Version floors

| database | floor to support | why | tested |
|---|---|---|---|
| SQLite | 3.45 | `ORDER BY` inside aggregates (not in 3.38.5), `jsonb`; `RETURNING` needs 3.35, `IS NOT DISTINCT FROM` and `RIGHT JOIN` 3.39 ([release notes](https://sqlite.org/changes.html)) | 3.38.5, 3.44.2, 3.54.1; 3.45 itself was not run |
| DuckDB | 1.4 | needs nothing newer for the read forms; `USING KEY` (not in 1.1.3) is optional | 1.1.3, 1.4.5, 2.0.1 |
| PostgreSQL | 14 | nothing in the read forms needs more | 14, 18, 19 |

HumemDB bundles its engines (#16), so the floors matter for users of `humemdb-cypher` alone.

## Where the renderer branches

| topic | decision |
|---|---|
| identifiers | one quoting function: backticks on SQLite (an unknown double-quoted name silently becomes a string), double quotes elsewhere; refuse names over 63 bytes for PostgreSQL |
| parameters | named on SQLite and DuckDB, numbered `$1` on PostgreSQL; a list is one parameter |
| nulls | always write `NULLS LAST` or `NULLS FIRST` |
| integers, floats | `//` on DuckDB; cast decimal literals to double; cast `sum` back to a 64-bit integer |
| strings | no `LIKE`; own `upper` and `lower` on SQLite |
| lists | JSON functions on SQLite, native lists on DuckDB, arrays on PostgreSQL; always `coalesce` an empty aggregate |
| recursion guard | text with `instr` on SQLite, `list_contains` on DuckDB, `<> ALL` on PostgreSQL |
| join order | `CROSS JOIN` on SQLite where the small side must drive (see below) |
| writes | `ON CONFLICT` and `RETURNING` are common ground; no writable CTE and no SQL `MERGE` |

## Paths

Graph: persons with 10 outgoing relationships each, skewed targets, fixed seed, indexes on both directions. `experiments/cypher/paths.py`. Times are milliseconds, median over 5 start persons, on a laptop that was doing other work at the same time, so read them as orders of magnitude. DuckDB used 4 threads. A time under a tenth of a millisecond is mostly statement overhead.

- **trails:** one row per path without a repeated relationship (Cypher's `*1..k`), recursive CTE.
- **unroll:** the same rows as a `UNION ALL` of fixed join chains.
- **reach:** distinct end nodes only.

| persons | hops | paths (median start) | SQLite: trails / unroll / reach | DuckDB | PostgreSQL |
|---|---|---|---|---|---|
| 1,000 | 1..2 | 110 | 0.08 / 0.06 / 0.13 | 1.14 / 0.83 / 1.13 | 0.50 / 0.39 / 0.29 |
| 1,000 | 1..3 | 1,110 | 0.94 / 0.22 / 0.58 | 1.20 / 1.34 / 1.24 | 1.12 / 0.80 / 0.59 |
| 1,000 | 1..4 | 11,106 | 3.19 / 0.75 / 1.43 | 1.96 / 2.22 / 1.31 | 5.49 / 2.14 / 1.38 |
| 1,000 | 1..5 | 110,984 | 33 / 8.11 / 3.35 | 14 / 7.61 / 1.74 | 61 / 11 / 2.66 |
| 1,000 | 1..6 | 1,108,796 | 325 / 92 / 5.36 | 34 / 16 / 1.55 | 595 / 85 / 4.66 |
| 10,000 | 1..2 | 110 | 0.03 / 0.02 / 0.04 | 8.67 / 1.16 / 3.51 | 0.24 / 0.19 / 0.16 |
| 10,000 | 1..3 | 1,110 | 0.33 / 0.10 / 0.46 | 6.89 / 3.37 / 7.68 | 0.87 / 0.56 / 0.48 |
| 10,000 | 1..4 | 11,110 | 3.26 / 0.83 / 3.89 | 9.26 / 2.48 / 8.13 | 5.38 / 2.89 / 2.37 |
| 10,000 | 1..5 | 111,096 | 34 / 9.16 / 16 | 14 / 6.48 / 11 | 63 / 18 / 11 |
| 10,000 | 1..6 | 1,110,736 | 339 / 102 / 39 | 39 / 24 / 5.99 | 619 / 104 / 26 |
| 100,000 | 1..2 | 110 | 0.04 / 0.02 / 0.04 | 21 / 0.87 / 19 | 0.37 / 0.27 / 0.23 |
| 100,000 | 1..3 | 1,110 | 0.37 / 0.11 / 0.55 | 21 / 1.86 / 19 | 3.18 / 1.20 / 0.70 |
| 100,000 | 1..4 | 11,110 | 3.84 / 1.10 / 6.46 | 24 / 5.00 / 23 | 12 / 5.00 / 4.86 |
| 100,000 | 1..5 | 111,107 | 39 / 10 / 45 | 26 / 7.41 / 25 | 67 / 44 / 24 |
| 100,000 | 1..6 | 1,111,016 | 383 / 119 / 181 | 51 / 19 / 34 | 668 / 123 / 102 |

Shortest path between 5 fixed pairs, bound 15, median (worst) in milliseconds. One pair has no path in the largest graph, and it sets the worst case.

| persons | form | SQLite | DuckDB | PostgreSQL |
|---|---|---|---|---|
| 1,000 | recursive CTE with `LIMIT 1` | 0.43 (2.46) | 0.96 (1.35) | 0.50 (1.14) |
| 1,000 | DuckDB `USING KEY` |  | 1.89 (2.62) |  |
| 1,000 | host loop, one side | 0.42 (1.25) | 4.69 (7.45) | 7.93 (13) |
| 1,000 | host loop, both sides | 0.19 (0.24) | 6.83 (9.16) | 11 (16) |
| 10,000 | recursive CTE with `LIMIT 1` | 28 (30) | 7.29 (9.30) | 7.06 (12) |
| 10,000 | DuckDB `USING KEY` |  | 5.93 (7.98) |  |
| 10,000 | host loop, one side | 13 (14) | 13 (29) | 30 (31) |
| 10,000 | host loop, both sides | 0.42 (0.68) | 10 (12) | 9.38 (12) |
| 100,000 | recursive CTE with `LIMIT 1` | 131 (4911) | 22 (147) | 19 (2174) |
| 100,000 | DuckDB `USING KEY` |  | 41 (53) |  |
| 100,000 | host loop, one side | 47 (341) | 30 (94) | 87 (631) |
| 100,000 | host loop, both sides | 0.89 (1.20) | 18 (19) | 24 (26) |

## Reading the numbers

- Cost follows the number of paths, which grows about tenfold per hop here. With 100,000 persons and 6 hops, trails take 383 ms on SQLite, 51 on DuckDB, and 668 on PostgreSQL.
- At 100,000 persons the unrolled form was faster than the recursive one at every depth from 1 to 6 on all three databases (SQLite at 6 hops: 119 against 383 ms). On DuckDB the recursive form costs tens of milliseconds even for one hop.
- `count(DISTINCT end)` does not need paths. The reach form is bounded by nodes times depth. It is only valid when the query cannot see how many paths there are, and the start node needs its own check in undirected patterns.
- One recursive statement is fine for a typical shortest path and bad when there is none. The host-driven search from both sides stays flat: 0.89 ms median on SQLite and 24 on PostgreSQL at 100,000 persons.
- **SQLite needs the join order forced.** The same two-sided search without `CROSS JOIN` took 387 ms (median) at 100,000 persons.

## Length and shortestPath, built (2026-12-18)

`length(path)`, `size(relationships(path))`, and `shortestPath()` with an upper bound run on SQLite ([#668](https://github.com/humemai/humemdb/issues/668)). One recursive SQL statement does the search, so no host loop and no new step kind are needed: the search is a clause like any other, and a later `WHERE`, `WITH`, or `ORDER BY` composes with it. The state row is the node, its key, and the depth. The recursive select is ordered by the depth when the search can stop early (SQLite leaves the order of its queue undefined without an `ORDER BY`), so the rows leave the queue level by level and a `LIMIT 1` stops at the first arrival. `UNION` drops a row that was already reached at the same depth, so a node is expanded at most once for each depth (at most `bound` times), never once for each path to it. A pure SQL search that expands a node exactly once is not possible, because `UNION` compares the whole row and the depth is part of it; the bound on the work is `bound * nodes`, and the test below holds it.

Rows visited, counted by the test `crates/humemdb-conformance/tests/paths_work.rs` (SQLite's own VM step counter for the statements; no timing). The graph has a hub of degree 2,000 (1,000 leaves joined both ways) and a chain of 20 nodes that nothing else reaches.

| Statement | Paths it lists | Rows of the search | VM steps |
|---|---|---|---|
| list from a leaf, `*1..3` | 2,000 | | 38,053 |
| list from a leaf, `*1..4` | 1,000,001 | | 19,030,080 |
| list from the hub, `*1..3` | 1,001,000 | | 16,034,042 |
| `min(length(path))` from a leaf, `*1..3` | | 1,003 | 128,254 |
| `min(length(path))` from a leaf, `*0..3` | | 2,002 | 182,200 |
| `min(length(path))` from a leaf, `*1..8` | | 4,005 | 322,360 |
| `shortestPath` leaf to leaf, bound 8, stop at the first arrival | | | 35,133 |
| the same without the stop | | | 221,281 |
| `shortestPath` with no path, bound 8 | | 4,005 | 205,239 |

The benchmark's G02 (`min(size(relationships(path)))` grouped by the end node, bound 3) and G03 (the same for one end, bound 8) both compile to the search. The listing grows with the paths: one more hop takes a leaf from 2,000 paths to 1,000,001. The rows of the search grow with the nodes and the bound: 1,003 at bound 3 and 4,005 at bound 8. On this small ball the search takes more VM steps than the listing at bound 3 (128,254 against 38,053), because it carries the depth and runs a second pass; it is the form that does not blow up. It is exact: the nine benchmark queries (G01 to G09) give the same rows as the SQL answers on a 60-person graph, and of the 109 cases of the conformance suite `paths` that Neo4j 2026.10.2 answered, 92 agree, 6 raise the same error, and 11 are refused with the fix.

What the search does not do, and falls back to listing paths (which is correct, only costlier): an undirected `min(length(path))` (a closed walk over one relationship is not a trail), a lower bound above 1, a path read in `WHERE` or `ORDER BY`, and an aggregate that counts paths. `shortestPath()` is refused, with the fix, when the nodes were matched in an earlier clause, when the bound is above 64, and when a relationship does not hold the whole key of both tables under an enforced reference.

The search also needs each reference column of a relationship to have the same type affinity as the key it references: SQLite compares an integer with a text that looks like it by the affinity of the column, and a state of the search is not a column, so a mismatch gives missing pairs, or one pair twice with two lengths. When a column is declared with another type than its key, `min(length(path))` lists the trails and `shortestPath()` is refused with the fix.

## Supported forms and limits (proposal)

| form | version | plan | limit |
|---|---|---|---|
| `*m..n`, `*0..n` | 0 | unroll up to 6 hops, recursive CTE above | `n` at most a cap, default 6; a larger bound is a compile error |
| `count(DISTINCT end)` over a bounded path | later | reach, only for a lower bound of 0 or 1 | as above |
| `*`, `*m..` | later | recursive CTE with a cap, or reach for `*0..` and `*1..` | reaching the cap is an error, never a silently shorter answer |
| `shortestPath` | later | two-sided host search | default depth 15 |
| `allShortestPaths` | later | the same search, keeping predecessors | not measured |

Every statement runs under a timeout through the database's interrupt call. A depth cap alone does not bound the work: DuckDB also accepts an aggregate inside recursion that never ends.

The conditions on reach come from [a later check](cypher-paths-checked.md), which compared these forms with a breadth-first search, found that undirected patterns also need a check for the start node, and recommends a row budget.

## Open for decision

The default cap for bounded paths (recommended: 6, raised by an option), and whether unbounded paths should ever run (recommended: yes, later, with a cap that raises an error).
