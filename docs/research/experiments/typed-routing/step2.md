# Step 2: the typed verdict replaces the token rules

`Database::query` now asks `crates/humemdb/src/routing/walk.rs`, and the token rules are gone. The counts of old against new and the costs below were measured at commit `9901fb11` of the pull request, where both verdicts were still in the tree (`routing/compare.rs`). After it came the removal of the old rules, `min(x)` and `max(x)` before `IS NULL` (no longer held to be decided from statistics), and the refusals that a review asked for, listed below.

## Which statements may use the copy

The coverage of agents' statements was measured again at `34cef4c5`, with DuckDB resolving no name and the third review's refusals (below), and the size at `fd9286fb`; the counts of allowed statements did not change.

| texts | compared | old rules allow | typed verdict allows | only typed | only old |
|---|---:|---:|---:|---:|---:|
| `sql-extras` | 1,197 | 281 | 390 | 109 | 0 |
| `differential.rs` | 552 | 142 | 145 | 8 | 5 |
| `routing.rs` | 120 | 48 | 55 | 8 | 1 |

Counts include repeats. The same 1,200 agent-written statements on a database (`route-coverage/`, forced to DuckDB):

| database | ran on SQLite | allowed before | allowed now | answers of the allowed |
|---|---:|---:|---:|---|
| the task's tables | 1,197 | 281 (23.5%) | 390 (32.6%) | 390 of 390 identical |
| all 12 tables | 1,197 | 214 (17.9%) | 390 (32.6%) | 390 of 390 identical |

## What only the typed verdict allows, and how it is checked

| the old rules' reason | statements |
|---|---:|
| a result name that is also a numeric column | 53 |
| a comparison compares a number with something that may be text | 50 |
| IN of a subquery compares a number with something that may be text | 20 |
| a REAL written as text has another form in DuckDB | 1 |
| a REAL column or value beside an INTEGER is compared exactly in SQLite and as DOUBLE in DuckDB | 1 |

Each shape that types allow is generated with random columns, operators, and values over tables with `NULL`, `-0.0`, integers past 2^53, number-like and empty text, BLOBs, and one column name in several tables with several types, and run forced on DuckDB and on SQLite (`the_classes_that_types_allow_answer_as_sqlite_does` in `tests/differential.rs`; the same shapes are part of the seeded random comparison). No routed statement differed.

| class | statements | run on the copy | rows compared | kept on SQLite | refused by both |
|---|---:|---:|---:|---:|---:|
| sum and avg of a column of a subquery | 300 | 197 | 753 | 74 | 29 |
| a type known per table, not by name | 300 | 241 | 9,596 | 59 | 0 |
| an aggregate or a subquery in a comparison | 300 | 94 | 511 | 165 | 41 |
| a column of a subquery in a comparison | 300 | 220 | 1,424 | 80 | 0 |
| a result name that is also a column | 300 | 299 | 3,474 | 1 | 0 |
| integer division of typed values | 300 | 227 | 1,823 | 35 | 38 |
| a number as a condition | 300 | 275 | 3,889 | 25 | 0 |
| written in a way the token rules did not read | 300 | 275 | 3,205 | 25 | 0 |
| a BLOB or DATE column of another table | 300 | 232 | 857 | 68 | 0 |
| min and max of typed values | 300 | 287 | 287 | 13 | 0 |

SQLite stores an infinity and no `NaN` (it keeps `NULL`), so the tables hold infinities only; an expression of `+ - *` that would make a `NaN` on the copy is wrapped to give `NULL` (#737).

## What only the old rules allowed

- Three reads of a view (`SELECT avg(w) FROM v`, two over `renamed`). The copy has no views, so DuckDB failed on each and SQLite answered: no read lost the copy. The exception is a view named like one of DuckDB's system views, which was answered from DuckDB's catalog ([#902](https://github.com/humemai/humemdb/issues/902)).
- `SELECT sum(j) FROM e HAVING max(r) IS NULL` and two like it. The old answer was right, and the typed verdict allows them too.

## Found while replacing them

- A double-quoted name that no source declares, and a view named like a DuckDB system view, gave other answers on the copy under the old rules (#902).
- `HAVING max(r) > 1000000` beside a sum of integers: DuckDB knows `max(r)` from the table's statistics, drops the groups, and never adds the sum, where SQLite raises on an overflow. The old rules refused the comparison for another reason; the typed verdict refuses `min` and `max` in such a `HAVING`.
- `IS` and `IS NOT` with a value that is not `NULL` are refused: DuckDB does not read them.
- `ORDER BY (+2)` and `ORDER BY + +2` sort by column 2 in SQLite and not at all on DuckDB; an `ON` condition that names a column of a table joined later reads it in SQLite, and DuckDB takes a column of the outer query. Both were on the copy under the old rules (#904). Both are refused.
- A review of the typed verdict found three more that only it had: in `HAVING`, DuckDB takes a result name for a text column that is not grouped; an aggregate inside a subquery in `HAVING` does not stop DuckDB from filtering the groups before a sum; and `sum(i) / 0` is folded to `NULL` without adding the sum. All are refused and pinned in `tests/differential.rs`.

## DuckDB resolves no name

A second review found wrong answers with one cause: the text for DuckDB still held bare names, and DuckDB resolved them again by its own rules (`user` as a function where SQLite found the outer column; a result name in `ON` or `HAVING` where SQLite found a column). The walk now writes what each name means in SQLite: a column with its source, a result name as its expression or its column number, and every name in quotes. It replaces the refusals of a name that is both a column and a result name, and the list of 28 words that were no name (`rowid`, `true`, `false`, and the current date words are still refused).

| statement, on `origin/main` or on the pull request before this change | on `main` | before this change |
|---|---|---|
| `SELECT user FROM p WHERE EXISTS (SELECT 1 FROM t WHERE t.s = user)` | other answer | other answer |
| `SELECT o.id, (SELECT b.id AS k FROM a JOIN b ON b.id = k ...) FROM o` | SQLite's | other answer |
| `SELECT (SELECT o.x AS x FROM i GROUP BY i.g HAVING x > 0 LIMIT 1) FROM o` | SQLite's | other answer |
| `SELECT o.z AS "k", (SELECT "k" + a.x FROM a0 AS a ...) FROM o0 AS o` | other answer | SQLite's |
| `SELECT o.z, (SELECT a.x AS k FROM ... ON ... AND k > 0 ...) FROM o1 AS o` | SQLite's | other answer |

A sign on a text (`+'05'`) is refused too; it gave no wrong answer, DuckDB raised and SQLite answered.

`tests/differential.rs` runs each clause (result column, `ON`, `WHERE`, `GROUP BY`, `HAVING`, an `ORDER BY` name, an `ORDER BY` expression; at the top and inside a correlated subquery) against each set of places where the name exists (a column of the first source, of a second, a result name, an outer column, an outer result name), for an ordinary name and for `user`, `current_user`, and `current_schema`: 1,888 statements run on the copy, 1,080 on SQLite, 1,064 are refused by both, and none differs. A second test gives columns, tables, and aliases the names of 27 words: 332 run on the copy, none differs.

## A third review

It found shapes that `main` may have too. Run with the engine forced:

| statement | on `main` | on this branch before the refusal |
|---|---|---|
| `SELECT count(*) FROM a, b RIGHT JOIN c ON b.id = c.id` (also `FULL`) | other answer | other answer |
| `SELECT o.id, (SELECT count(*) FROM u AS o, (SELECT v.id FROM v WHERE v.k = o.k) d) FROM t AS o` | SQLite's | other answer |
| `SELECT d.x * d.b FROM (SELECT a * 2 AS x, b FROM r) d` | SQLite's | SQLite's (DuckDB raised) |

SQLite joins from left to right, DuckDB joins what follows a comma first, so a `RIGHT` or `FULL JOIN` after a comma is refused; `a, b LEFT JOIN c` gives the same rows either way and stays. A subquery in `FROM` sees no source beside it in SQLite and does in DuckDB, so their names count as taken inside it. A product behind a result name or a subquery's column was not counted by the rule on factors; no such statement gave another answer here, and an integer product of such a name is refused. `IS` with a bound `NULL` and arithmetic on a condition, which DuckDB raises on, are refused before the copy is asked.

## Cost

The verdict alone, 312 distinct statements without parameters, release build on an efficiency core of a shared server, best of 20 runs of each:

| microseconds | median | 90th percentile | largest |
|---|---:|---:|---:|
| old rules | 5.38 | 9.72 | 21.92 |
| typed, first time | 6.79 | 10.44 | 16.46 |
| typed, kept by the text | 0.11 | 0.14 | 0.15 |

A release program that uses the library with `analytics`, stripped, went from 61,532,472 to 61,696,696 bytes: 164 kB more, with the parser added and the token rules removed.

## Still open

- `WITH` is still refused, so the hole of a CTE that names a later CTE stays closed; typing `WITH` needs all its names bound first.
- `FILTER`, `OVER`, `WITH`, `round`, the set operations, `CAST`, `LIKE`, `substr`, and `group_concat` are now the largest refusals of agents' statements (#857).
- `LIMIT a, b` is refused from the tokens until `sqlite3-parser` releases its fix.
