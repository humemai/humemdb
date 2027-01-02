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

## Coverage with the typed check (2027-01-01)

Measured on `origin/main` at `1b36f188` with the scripts of [`bench/route-coverage`](../../bench/route-coverage/README.md), engine forced to DuckDB, small tables. Speed was not measured.

### The 1,200 statements again

710 of 877 heavy statements (81.0%) may use DuckDB, up from 236 (26.9%) with the closed list at `2216c049` and 305 (34.8%) at `34cef4c5`. All 710 give SQLite's values and types: 672 identically, and 38 (`UNION ALL` without `ORDER BY`) with the rows in another order. Of the 167 refused, plain DuckDB gives SQLite's answer on 127, another answer on 15, and raises on 25.

| why SQL is refused | statements | freed by this change alone |
|---|---:|---:|
| `group_concat` (also `ORDER BY` inside it) | 40 | 40 |
| date functions (`julianday`, `date`, `strftime` with `unixepoch`) | 35 | 33 |
| `SUM` of a condition or `CASE` of 0/1 | 30 | 30 |
| moving window frame (`2 PRECEDING`) | 20 | 20 |
| INTEGER compared with REAL | 20 | 20 |
| `%` operator | 14 | 14 |
| `CASE`/`coalesce` mixing INTEGER and REAL | 7 | 7 |
| `WITH RECURSIVE` | 1 | 0 |

The three changes that free most are `group_concat`, the date functions, and `SUM` of a condition: together 103 statements, to 813 of 877 (92.7%). "Freed" is an estimate: the construct was replaced with an allowed stand-in and the router asked again, so it shows that nothing else blocks the statement, not that a safe rule exists.

### Cypher and documents

| reads MMDBBench has for HumemDB | reads | on DuckDB | why not |
|---|---:|---:|---|
| SNB interactive complex, Cypher | 13 | 0 | all start from one node given by `id` |
| SNB BI, Cypher | 13 | 0 | 7 read a datetime property (the read gets a check step), 6 match several tables or an undirected relationship |
| graph lane G01 to G09 | 9 | 3 | 5 start from one node, 1 (G08) casts to `BLOB` |
| SNB statements sent as SQL | 6 | 1 | `CAST` to INTEGER, `WITH RECURSIVE`, `substr` of a non-column, `json_each` |

All datetime reads of BI also match several tables, so fixing only one of the two frees none of them. Small reads confirm three causes: `(m:Post|Comment)`, `-[:K]-` between one label, and any `TIMESTAMPTZ` property (even `RETURN d.at, count(d)` with no filter) stay on SQLite, while a directed type with two label pairs and a named target may use DuckDB. BI15, BI19, and BI20 are writes and path procedures and are not counted. The SNB graph is declared with `CREATE NODE TABLE` and `CREATE REL TABLE`, with `:Message`, `:Place`, and `:Organisation` written as label alternations.

| statements over JSON | count | on DuckDB |
|---|---:|---:|
| the analytic SQL set above that reads JSON | 0 of 877 | n/a |
| MMDBBench document reads that aggregate | 6 | 0 |
| all MMDBBench document reads | 13 | 1 (D01, by primary key) |

Every aggregating document read is refused for `json_extract` or `json_each` (D18 as `substr` of one), as [limits](../limits.md) says.

### Generated statements on hard data

3,827 generated statements found one difference among those the router allowed: `min`/`max` of a `REAL` could give the other signed zero on DuckDB (all 8 SQL and 10 Cypher differences), fixed since in [#1407](https://github.com/humemai/humemdb/issues/1407). SQL: 2,946 ran, 602 used DuckDB, 2,344 were refused. Each refused one also ran on plain DuckDB 2.0.1, as written and in a rewrite written by hand. "Same rows" ignores order. A full score on this data is evidence for a rule, not a proof.

Rule candidates that the model-written set needs, by how often it is refused there:

| refused | model set (of 167) | generated | plain DuckDB, same rows | rewrite, identical | safe if |
|---|---:|---:|---:|---:|---|
| `group_concat` | 40 | 590 | 557 | 557/590 | the text is `string_agg` with a total `ORDER BY` inside it (the subquery's order does not carry over by itself), the column is TEXT or INTEGER, and the separator is a written text: every mismatch was a REAL, which DuckDB prints another way. A `group_concat` with no order matched here too, on small data, which says nothing about large data |
| `date`, `julianday` difference, `strftime` of an epoch | 35 | 176 | 24 | 172/172 | every stored text is a valid date or NULL (check at run time, give up otherwise, as `strftime` does now); the epoch is in range. Rewrites use `substr`, `date_diff`, `make_timestamp`. Not covered: date modifiers such as `'+1 month'` and time zone offsets, which need their own rules |
| `SUM` of a condition, `SUM(CASE ... THEN 1)` | 30 | 420 | 420 | 420/420 | it is written as `count(*) FILTER (WHERE c)`. It was tested only inside `coalesce(..., 0)`: a bare `SUM` is NULL where `count` is 0, so the rule has to keep that. No overflow is possible |
| moving frame: `count`, `min`, `max` | 20 | 107 | 32 | 85/107 | the order is total (or the tie check runs); `min`/`max` of REAL wait for the signed-zero fix |
| moving frame: `sum`, `avg` of INTEGER | (in the row above) | 61 | 16 | 43/43 | the exact aggregates of `exact_sum.rs` work over a frame, or the sum is shown not to overflow |
| moving frame: `sum`, `avg` of REAL | (in the row above) | 32 | 0 | 0/23 | an aggregate that repeats SQLite's add-and-remove arithmetic exists. Without it the last digits differ: keep refused |
| INTEGER compared with REAL | 20 | 136 | 136 | 136/136 | no integer in the comparison is past 2^53 (`9007199254740993 > 9007199254740992.0` is true in SQLite, and false in DuckDB against a `DOUBLE`), known from column statistics or checked at run time. The generated data did not catch this; a direct probe did |
| `%` with INTEGER left side and a written non-zero integer | 14 | 68 | 68 | 68/68 | exactly that shape (`-2^63 % -1` still to be checked); `NULLS FIRST` as usual |
| `CASE`/`coalesce` mixing types | 7 | 23 | 2 | 2/23 | only INTEGER 0 beside a REAL sum, written as `0.0` where `round` or arithmetic takes it. TEXT mixed with numbers: keep refused |
| `WITH RECURSIVE` | 1 | 27 | 27 | 27/27 | a number series from integer literals with a bounded step. Walks over edges are another question and were not generated |

Candidates the model-written set did not need (SQL functions and windows):

| refused | model set (of 167) | generated | plain DuckDB, same rows | rewrite, identical | safe if |
|---|---:|---:|---:|---:|---|
| `length`, `trim`, `ltrim`, `replace`, `instr`, `nullif`, `sign`, `iif`, `min`/`max` of several | 0 | 47 | 34 | 47/47 | arguments of one known type; `instr` as `strpos`, `min(a, b)` with its NULL rule; `length` of a text with a NUL still to be checked |
| `ntile`, `percent_rank`, `cume_dist`, `first_value`, `last_value`, `nth_value`, unique order | 0 | 50 | 37 | 50/50 | the order ends in a unique column; `NULLS FIRST`/`LAST` written out |
| the same and `row_number`, `lag`, `lead`, with ties possible | 0 | 50 | 5 | 22/50 | the tie check that exists gives up (`percent_rank` and `cume_dist` need none) |
| `sum`/`avg` of `DISTINCT`, `total` | 0 | 48 | 21 | 21/24 | `DISTINCT` goes through the exact aggregates; `total` is a `sum` that adds as `REAL`: 0.0 for none, and no integer overflow |
| `GLOB`, `LIKE ... ESCAPE` | 0 | 24 | 19 | 23/24 | `GLOB` on a TEXT column (all matched); `ESCAPE` needs the ASCII-only case folding that `LIKE` has now |
| `%` by zero, by a column, or of a REAL | 0 | 82 | 4 | 4/82 | SQLite turns both sides into integers first; a function of our own, or keep refused |
| `upper`, `lower`, `hex`, `unicode`, `printf`, `CAST` to or from TEXT/BLOB | 0 | 35 | 3 | 3/35 | a function of our own that repeats SQLite. DuckDB's give other answers: keep refused |
| `substr`, `LIKE` on an expression | 0 | 22 | 8 | 14/22 | the inner expression is allowed TEXT by itself |
| `abs`, bit operators, `IS` value, TEXT compared with numbers, `i * big`, `r / i`, `HAVING` beside an integer sum | 0 | 77 | 40 | 44/77 | mostly keep refused: DuckDB raises, overflows, or compares otherwise |

JSON:

| refused | model set (of 167) | generated | plain DuckDB, same rows | rewrite, identical | safe if |
|---|---:|---:|---:|---:|---|
| `json_extract` or `->>` compared with a written text | 20 lookups | 6 | 3 | 6/6 | for `json_extract` the rewrite also checks `json_type` is a string; `->>` also matches an array or object by its text, which was not tested |
| `json_array_length` | 0 | 48 | 48 | 48/48 | every document is valid JSON (SQLite raises otherwise) |
| `json_extract` grouped, summed, or counted | 0 | 192 | 12 | 24/192 | a reader of our own, or a typed copy column: one field holds integers, REALs, texts, and booleans, and DuckDB returns text or JSON |
| `json_each`, `json_type` | 20 lookups (`json_each`) | 23 | 0 | 0/23 | a reader of our own: both gave other rows |

Cypher: 881 generated reads, 113 used DuckDB, 768 refused. Plain DuckDB cannot run Cypher, so only the first refusal reason is counted. The mix was chosen for the test, so the counts rank causes within this set, not real traffic.

| refused for | reads | would need |
|---|---:|---|
| a `DATE` or datetime property used by the read | 259 | the check that the values have the standard form runs before the copy is asked, and the read still routes |
| a target that may be one of several labels | 106 | the planner's `Union` counts for the copy (`may_scan`), and the union of the tables is checked like any compound read |
| a `BOOL` or list property | 102 | the copy holds the column with SQLite's type, or the rule reads the other one |
| a variable-length path | 66 | a DuckDB form of the walk with the same rows |
| an undirected relationship between one label | 57 | the same, with the self-loop counted once as SQLite's plan does |
| a start from one node by `id` | 54 | nothing for a lookup; a multi-hop aggregate from one node could be priced instead of excluded |
| `%` (the compiler writes `humemdb_mod`) | 37 | the router has a rule for `humemdb_mod` |
| a whole node returned | 26 | low value: rows come from SQLite |
| `STARTS WITH` | 21 | a rule for its compiled `substr` |
| `collect()` | 20 | an ordered list aggregate that gives the same JSON text |
| `toLower` (`humemdb_lower`) | 20 | the copy registers `humemdb_lower` |

The hard data: `NULL`s, ties, integers past 2^53, `-0.0`, unicode, number-like and empty text, leap days, two datetime spellings, and JSON fields that change type from row to row. Not in it: BLOBs, infinities, NUL characters, invalid dates, invalid JSON, and columns that mix storage types, so a rule built from this list needs those added to `tests/differential.rs`.

## Test

A table of example statements with the expected engine and expected error, run in CI: every row of the decision table, plus each differing case above asserting that SQLite's answer comes back whichever engine `query` chose.
