# Query routing and the SQL dialect

Research note, 2026-11-30, for [#11](https://github.com/humemai/humemdb/issues/11). Follow-up the same day: the [DuckDB integration note](duckdb-integration.md) scores six routing approaches against a 30-statement oracle. A recommendation; the dialect is a product choice that the maintainer confirms.

## Recommendation

1. **Users write SQLite's SQL.** SQLite holds the data, every program that opens the file speaks it, and without an explicit request every statement behaves exactly as in SQLite.
2. **Replaced on 2026-11-30 by the owner ([#11](https://github.com/humemai/humemdb/issues/11#issuecomment-7281633154)): users write one SQL dialect, SQLite's, plus Cypher, and never choose an engine.** Everyday reads and writes run on SQLite untranslated. When the router sends a query to DuckDB, HumemDB parses the SQLite statement and writes DuckDB SQL that keeps SQLite's meaning (for example `5 / 2` as integer division, `NULL` first in ascending order, `LIKE` without case), over the maintained copy. A statement whose meaning cannot be kept runs on SQLite instead, slower but with the same answer, and the result says which engine ran it. Each translated query is checked in the tests by running it on both engines, the way the Cypher compiler is checked against Neo4j. Point 3 and the `engine` rows of the decision table below predate this and are read with it. The point it replaces: no automatic routing in the first version, and a read went to DuckDB only when the caller asked, per query, written in DuckDB's SQL.
3. **No silent fallback.** If the chosen engine cannot run a query, the error comes back with the engine's name. A fallback would change the answer's meaning without telling anyone.
4. **The chosen engine is visible** in every result and in an `explain` call that also gives the reason.

**Added on 2026-12-01 (the owner), the per-query part of the W2 rule:** the router sends a query to DuckDB only when its expected time saved over SQLite is larger than the catch-up wait it pays under writes; otherwise the query stays on SQLite ([W2 row of the Decided table](../README.md#decided-on-2026-11-30)). How the router estimates the saving is not decided; the [DuckDB note](duckdb-integration.md#4-routing-measured) scores candidate approaches, and its [first timed run](duckdb-integration.md#w2-against-the-break-even-rule) has 21 of 22 analytical statements saving more than the largest catch-up wait.

## Why not automatic routing

The same SQL text over the same SQLite file, run by SQLite 3.54.1 and by DuckDB 2.0.1 with the file attached ([script](experiments/m0/dialects.py), [raw output](experiments/m0/results/dialects.txt); these answers do not depend on the machine). The cases were chosen to probe known dialect differences, so the count says nothing about how often real queries differ. What matters is that several differ **without an error**.

| case | query | SQLite | DuckDB on the attached file | same |
|---|---|---|---|---|
| integer division | `SELECT 5 / 2` | `2` | `2.5` | no |
| division by zero | `SELECT 1 / 0` | `NULL` | `inf` | no |
| decimal literals | `SELECT 0.1 + 0.2 = 0.3` | `0` | `True` | no |
| LIKE and case | `SELECT count(*) FROM t WHERE name LIKE 'a%'` | `1` | `0` | no |
| declared NOCASE collation | `SELECT count(*) FROM t WHERE tag = 'work'` | `2` | `1` | no |
| NULL ordering | `SELECT n FROM t ORDER BY n` | `NULL; 5; 7` | `5; 7; NULL` | no |
| two-argument max | `SELECT max(1, 2)` | `2` | `[1]` | no |
| double-quoted unknown name | `SELECT "nosuch" FROM t LIMIT 1` | `nosuch` | binder error | no |
| text plus number | `SELECT '3' + 4` | `7` | binder error | no |
| date formatting | `SELECT strftime('%Y', '2026-11-30')` | `2026` | binder error | no |
| integer overflow | `SELECT 9223372036854775807 + 1` | `9.223372036854776e+18` | out of range error | no |
| bare column with aggregate | `SELECT name, max(n) FROM t` | `carol, 7` | binder error | no |
| rowid | `SELECT rowid FROM t ORDER BY rowid LIMIT 1` | `1` | `1` | yes |
| view | `SELECT count(*) FROM v` | `2` | `2` | yes |
| FTS5 table | `SELECT body FROM docs WHERE docs MATCH 'memory'` | `agent memory` | parser error | no |
| text stored in an INTEGER column | `SELECT count(*) FROM loose WHERE x IS NOT NULL` | `2` | type mismatch error | no |
| sum of that column | `SELECT sum(x) FROM loose` | `1.0` | type mismatch error | no |

15 of 17 answers differ.

These runs attached the file, which the [analytics note](analytics-path.md) rejects in favour of a maintained copy. The probes were not repeated on a copy. Differences in how DuckDB evaluates SQL, such as integer division, can be expected there too, and a value of the wrong type becomes a problem for whatever loads the copy.

Several of these are silent: integer division, division by zero, decimal arithmetic, `LIKE`, declared collations, `NULL` ordering, and `max` with two arguments all return an answer, and a different one. Type affinity is a second problem: SQLite accepts text in an `INTEGER` column, and one such value makes DuckDB refuse to scan the column.

An automatic router is therefore only safe for a query that has been shown to mean the same in both engines. That needs a verified subset and a translator, which is a project of its own. The `humemdb-cypher` renderers ([#41](https://github.com/humemai/humemdb/issues/41), [#49](https://github.com/humemai/humemdb/issues/49)) produce SQL per dialect from a plan, so **Cypher** reads are a better first candidate for routing than hand-written SQL.

## Speed says the same

From the [analytics note](analytics-path.md) (TPC-H scale factor 1 and one million memory rows, GitHub runner): a point read by primary key took a median of 0.007 ms in SQLite, 0.629 ms in a native DuckDB table, and 0.843 ms through the attached file. Large aggregates ran 32 to 105 times faster in a native DuckDB table than in SQLite. Sending a query to the wrong engine costs one or two orders of magnitude in either direction.

## Decision table

| request | engine | if it cannot run |
|---|---|---|
| write, schema change, `PRAGMA`, transaction control | SQLite | error |
| any statement inside an open write transaction | SQLite (it must see its own writes) | error; asking for another engine here is an error |
| read, no engine named | SQLite | error |
| read, `engine = "sqlite"` | SQLite | error |
| read, `engine = "analytics"` | DuckDB on the derived copy, after it has caught up | error, no fallback |
| Cypher write | `humemdb-cypher`, SQLite output | error |
| Cypher read | `humemdb-cypher` for the engine chosen by the rows above | error |
| vector search | the vector path of [#14](https://github.com/humemai/humemdb/issues/14) | error |

The hint is an argument of the call, not a comment inside the SQL text: it is typed, it cannot be lost by a query builder, and the SQL stays valid in other tools. The name `analytics` rather than `duckdb` leaves room to change what stands behind it.

## How others do it

[pg_duckdb](https://github.com/duckdb/pg_duckdb/blob/main/docs/settings.md) leaves `duckdb.force_execution` off by default and uses DuckDB automatically only when a query uses something only DuckDB has, such as its tables or functions. That is routing by what the query names, not by guessing its shape.

## Later: an `auto` mode

Only after a published list of constructs that are verified equal in both engines, with a differential test in CI; anything outside the list stays in SQLite. `auto` would be opt-in and would still report the engine used.

## Test

A table of example statements with the expected engine and expected error, run in CI: every row of the decision table, plus each differing case above asserting that SQLite's answer comes back when no engine is named.
