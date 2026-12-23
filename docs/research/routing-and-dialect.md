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
| read, with the feature `analytics` | chosen by `query` per read: DuckDB on the derived copy when the statement is shown to mean the same there and the predicted time saved exceeds the predicted catch-up wait, else SQLite (decided 2026-12-15, #616) | SQLite, with the reason in `Routed` |
| read, forced engine | `query_on`, for tests and benchmarks only | SQLite, with the reason |
| Cypher write | `humemdb-cypher`, SQLite output | error |
| Cypher read | `humemdb-cypher` for the engine chosen by the rows above | error |
| vector search | the vector path of [#14](https://github.com/humemai/humemdb/issues/14) | error |

Users never name an engine (decided 2026-12-15, #616; it replaces the engine argument of the table above, decided earlier): `query` chooses, and `query_routed` says which engine ran and why. The choice is that check (a closed list of tokens until #857, a typed check of the parsed statement since), then the rows SQLite's plan touches, then the break-even rule of W2 (`crates/humemdb/src/worth.rs`, constants from the calibration study in `bench/route-calibration/`). A copy that is missing or due for a rebuild is never waited for: the read runs on SQLite, and when the savings that reads missed (those DuckDB would have made with a fresh copy) pass the predicted price of the build (#861; before that, the first read that DuckDB would win started it), the router starts ONE background build of the copy (single-flight: never two at once; none after a failed build until the schema changes or a forced read runs, and the failure is kept in the `reason`). The build runs on a thread of its own, on its own read transaction of a reader connection, holding the copy's lock; the writer is not held, so writes wait for nothing beyond the catch-up they already cost. Reads that arrive meanwhile run on SQLite with the reason "copy building"; later reads use the copy once it is ready and caught up. The thread holds a handle of the database: when every other handle is dropped it stops at the next page and ends, so closing never hangs and nothing is left running. The copy syncs lazily: triggers log each change, and a catch-up runs only when a routed read needs it, with no background thread; the catch-up is charged wholly to the read that triggers it, although later reads then find the copy fresh (conservative on purpose). Catch-up in idle time is added only if the calibration shows that catch-up keeps sending reads that DuckDB would win to SQLite.

## How others do it

[pg_duckdb](https://github.com/duckdb/pg_duckdb/blob/main/docs/settings.md) leaves `duckdb.force_execution` off by default and uses DuckDB automatically only when a query uses something only DuckDB has, such as its tables or functions. That is routing by what the query names, not by guessing its shape.

## The automatic mode

Built with #616 behind the feature `analytics`: a published list of constructs that are verified equal in both engines, with a differential test in CI; anything outside the list stays in SQLite. It always reports the engine used.

## How much of agents' SQL the closed list routes (2026-12-23)

The 1,200 statements of the [SQL extras count](sql-extras-agents.md) were run through `query_on` with the engine forced to DuckDB, which answers from the copy only when the closed list allows the statement. No model was called. Every statement the list refused was also run unchanged on a plain DuckDB database with the same rows, to see what routing it as written would give. `heavy` statements aggregate, use a window, or join or correlate over a whole table; `lookup` statements filter, project, or start from one given entity (the split is by task, listed in [`measure.py`](experiments/route-coverage/measure.py)). `own tables` means the database holds only the task's tables; `12 tables` means the four schemas of the study are in one database.

<!-- route-coverage: written by experiments/route-coverage/report.py -->

| statements | run on SQLite | allowed on the copy | refused, plain DuckDB gives SQLite's answer | refused, plain DuckDB differs without an error | refused, plain DuckDB raises |
|---|---:|---:|---:|---:|---:|
| heavy, own tables | 877 | 236 (26.9%) | 552 (62.9%) | 54 (6.2%) | 35 (4.0%) |
| lookup, own tables | 320 | 45 (14.1%) | 205 (64.1%) | 32 (10.0%) | 38 (11.9%) |
| all, own tables | 1197 | 281 (23.5%) | 757 (63.2%) | 86 (7.2%) | 73 (6.1%) |
| all, 12 tables | 1197 | 214 (17.9%) | 824 (68.8%) | 86 (7.2%) | 73 (6.1%) |

Measured on `origin/main` at `2216c049`: 1200 statements for 60 tasks, 312 distinct texts. Of the allowed runs in both layouts, 495 of 495 gave SQLite's rows, identical in type and value.

<!-- route-coverage: end -->

Since #857 replaced the closed list by the typed check, the same statements give 390 of 1,197 (32.6%) allowed with the task's tables and 390 (32.6%) with all 12, every one identical to SQLite's answer ([step 2](experiments/typed-routing/step2.md), [`outcomes-typed.jsonl`](experiments/route-coverage/results/outcomes-typed.jsonl)). The table above is the closed list's.

What follows from this is in #857. The ranking of the rules that refuse, the constructs behind them, and the per-task results are in [`results/tables.md`](experiments/route-coverage/results/tables.md).

Limits:

- The statements are answers of two Claude models to a fixed set of tasks, many of them near copies of each other. They are not traffic, and a share of statements here is not a share of real reads.
- The tables are tiny. `heavy` describes the shape of a statement, not its cost: this says what may run on DuckDB, not what would be faster there. Speed was not measured.
- The same answer on these rows does not prove the same meaning. A statement that agrees here can differ on other data (ties, `NULL`, letter case, overflow, mixed types). Rows of a statement without `ORDER BY` were compared as a multiset, and "the same answer" allows an integer for an equal real and differences past the sixth decimal.
- The plain DuckDB run uses the statement as written. The copy rewrites some forms first (integer `/`, decimal literals, `sum`, `avg`), so it is not what a wider list would give; that was not measured.
- A check looks up a column's type by name across all tables, so a name that is text in one table and an integer in another has no known type. The two layouts show the size of that effect.
- "Allowed if only this rule were lifted" counts the checks of `meaning_kept` alone. It assumes nothing about what the later gates or DuckDB would do, and a rule that is lifted in real code needs its own rewrite or type information.
- Counting every failed rule needs [`all-reasons.patch`](experiments/route-coverage/all-reasons.patch), which is applied for the count only; its output is [`results/rules.jsonl`](experiments/route-coverage/results/rules.jsonl). Reproduce the rest with `uv run --no-project --with duckdb==2.0.1 python measure.py measure`, then `... measure.py tables`, in `experiments/route-coverage/`.

## Test

A table of example statements with the expected engine and expected error, run in CI: every row of the decision table, plus each differing case above asserting that SQLite's answer comes back whichever engine `query` chose.
