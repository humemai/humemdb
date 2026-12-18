# The maintained DuckDB copy (groundwork for routing)

Status: built behind the cargo feature `analytics` (off by default). The call is `Database::query` (it chooses the engine, #616) with a routing rule that keeps SQLite's meaning (below); `analytical_internal` stays for the tests and the smoke. This page is for people working on HumemDB. Users write one SQL dialect, SQLite's, plus Cypher, and never choose an engine ([#11](https://github.com/humemai/humemdb/issues/11)). The translation of [#49](https://github.com/humemai/humemdb/issues/49) will widen what is routed. `Database::analytical_internal`, a `#[doc(hidden)]` method that exists with the feature, runs DuckDB's dialect as it is (`5 / 2` is 2.5 there and 2 in SQLite) and is used by the tests and the smoke.

## What it keeps

The SQLite file stays the only truth. The copy is the file `<file>-duckdb` beside it, as `-wal` is, and it can be deleted at any time: the next call builds it again from the file.

- Three triggers on each rowid table (insert, update, delete) write the rowid of a changed row to `humemdb_analytics_log`, in the same transaction as the change. A commit and its log entry are one write, so a write from any program is logged, and a rolled-back transaction leaves nothing. The mapping inference skips the `humemdb_analytics_` tables.
- Each call first catches the copy up: in one SQLite read transaction it reads the log after the copy's watermark (the last entry applied), deletes those rows from the copy, reads them again from SQLite, and moves the watermark, in one DuckDB transaction. Applying an entry twice gives the same copy, so a crash at any point leaves a copy that the next call catches up and never one that is wrong, and a failed catch-up changes nothing. The call then removes the entries the copy has taken.
- In DuckDB each table is `hdb."t"` with the SQLite rowid as a column named `_rid` (with `_` added until no column of the table has the name; no index on it, decided on #22: an index made applying slower), and a view `"t"` without it so `SELECT *` shows the table as SQLite has it. The key is SQLite's `rowid`, or `oid` or `_rowid_` when a column is called `rowid`. `humemdb_analytics.meta`, in a schema of its own, holds the format, the epoch of the SQLite file, its schema version, and the watermark. Triggers, reads, and counts name the `main` schema, so a temp table of the same name takes none of them. Generated columns are copied as values.
- A query is one statement, counted by DuckDB's own parser (a batch is refused before anything is prepared), and runs in a read only DuckDB transaction. A call inside a transaction block is refused.

## When it is rebuilt from SQLite

The new file is built as `<file>-duckdb.building` under the lock file `<file>-duckdb.lock` (which stays on disk, empty) and renamed over the old one; a staging file or staging log that is not shown to be this code's stops the call and stays; a second process that wants to build gets `Busy` and touches nothing.

HumemDB changes or deletes a file at those paths only when it can show it is its own: it opens as DuckDB and has a format row in `humemdb_analytics.meta`. Anything else (bytes of no database, a SQLite or DuckDB file that is not a copy) stops the call with an error that names the path, and stays as it is. A copy that cannot be opened (damaged), or that has no format row, is such a file too: move or delete it by hand, and the next call builds a new one. A rebuild happens by itself when the copy is missing, has a format row of this code that names another format or a build that did not finish, belongs to another file (epoch), was made at another schema version (any DDL, and `VACUUM`, which moves SQLite's schema version), is further on than the log reaches, or has a different row count than SQLite in a table with a unique index (a program that replaces rows without recursive triggers does not log the removed row). DuckDB holds a file lock, so a second process that opens the copy gets `Busy`.

## Limits

| limit | what happens |
|---|---|
| a table with no rowid (`WITHOUT ROWID`), a virtual table, a table named `humemdb_*`, a table with columns named `rowid`, `oid`, and `_rowid_` all three | not in the copy |
| a value that does not fit its column's type under SQLite's affinity rules (text in an `INTEGER` column, an integer in a `NUMERIC` column that a double would round) | the call stops with an error that names `table.column`, and the copy stays as it was |
| a database in memory, a transaction block | no copy; the copy holds committed data |
| the log | grows until a call catches up |
| a restored SQLite backup | delete the copy |
| the first call, and the first call after a schema change | builds the copy, about 4.8 s per million rows ([#22](https://github.com/humemai/humemdb/issues/22)) |

## Routing a read to the copy

`Database::query` (feature `analytics`) runs a read on the copy when it can show that DuckDB gives SQLite's answer and the read is worth it (`worth.rs`: the rows SQLite's plan touches against the predicted catch-up wait, the W2 rule), and otherwise on SQLite; `Database::query_routed` returns a `Routed`: the rows, the engine that ran them, and `reason`. `Database::query_on(sql, params, Engine::DuckDb)` forces an engine and is for tests and benchmarks only; a forced read builds a missing copy and waits for it; an automatic read never waits: it runs on SQLite and, when DuckDB would pay, starts one background build ([routing note](routing-and-dialect.md)).

No SQL is translated in this slice. The statement goes to DuckDB as written, so the rule is a closed list of what means the same in both, and everything else stays on SQLite. A refused statement costs speed and never an answer.

| rule | what stays on SQLite |
|---|---|
| shape | anything but one `SELECT`; a comment; a named or numbered parameter (`?` is fine); a hex number, a blob literal, a backtick or bracket name; an integer literal beyond 18 digits |
| operators | `/` and `%` (integer division and remainder), bit operators, `==`, `->`, `->>` |
| words | `UNION`, `EXCEPT`, `INTERSECT` (SQLite keeps `1` and `'1'` apart), a quoted function name, `LIKE`, `GLOB`, `COLLATE`, `CAST`, `WITH`, `VALUES`, `NATURAL`, window functions, `true`, `false`, `rowid`, current date words |
| functions | everything but `count`, `sum`, `avg`, `min`, `max` (one argument for the last two: with two they are scalar functions in SQLite); `LIMIT a, b` |
| comparison | a comparison, `IN`, or `BETWEEN` with a number (a literal or a numeric parameter) unless the other side is a number, an INTEGER or REAL column, or `count`, `sum`, `avg` (SQLite turns the number into text for a text column, DuckDB the text into a number: `'05' = 5` is true there) |
| schema | any collation in the schema (found by `instr(lower(sql), 'collate')`, not `LIKE`, which `PRAGMA case_sensitive_like` changes); a column with no declared type, NUMERIC affinity or DATE that the statement names (or `*` while one exists), since the copy holds those as text, double or a parsed date |
| numbers | a `NaN` or infinite `Real` parameter (SQLite binds NaN as NULL); any decimal literal (a point or an exponent), since it is a REAL in SQLite and an exact DECIMAL in DuckDB (`0.1 + 0.2 = 0.3`, `hits = 9007199254740993.0` differ); `sum` of anything (a REAL sum is added in another order by DuckDB, so its last digits differ and `inf` can appear on one side only; an integer sum raises `integer overflow` in SQLite where DuckDB widens), `avg` of anything but one INTEGER column (a REAL average is a REAL sum); `avg` of an INTEGER column is asked of the copy as an exact sum and one division, and raises there, so that SQLite answers, when a partial sum could pass 64 bits; text compared with a number or a numeric column (`hits = '5.5'`, `IN`, `BETWEEN`) |
| the call | a database in memory; a transaction block on the thread; temp objects or attached databases on the connection; a statement that SQLite does not prepare as one read only |
| the copy | a copy that cannot be brought up to date (another program's file at its path, a value that does not fit, `Busy`; a copy of an older format is rebuilt, format 3), and any error DuckDB raises on the statement |

DuckDB sorts NULL as SQLite does (first ascending, last descending: `default_null_order` is set before every call). The columns of the result carry the names SQLite gives them, a comparison is `0` or `1`, and a date is the text SQLite holds. Two things differ and are not hidden: without `ORDER BY` the order of the rows is unspecified on both engines, and a floating-point sum may differ in its last digits because DuckDB adds in parallel. A blob or invalid UTF-8 text in a TEXT column makes the copy refuse the value (as one that does not fit), so reads stay on SQLite. The number-against-text check reads comparisons with a literal or a numeric parameter: a text column compared with another numeric expression (`code = hits + 1`, a numeric subquery) is not seen, and DuckDB would convert the text; closing it needs the types of expressions, which is the translation of #49.

The schema facts (a collation, the columns with no faithful type) are read once per schema version. The copy reports the schema version it answered from; if it differs from the facts' version after one retry (the first call sets up the log and triggers, a schema change of its own), the read runs on SQLite.

`crates/humemdb/tests/routing.rs` runs 14 statements (and one with parameters) on SQLite and on the copy after random writes, deletes and updates and compares columns and values; checks that statements whose meaning differs (`5 / 2`, `max(1, 2)`, `LIKE`, an untyped column, a collation) stay on SQLite with the reason and the answer SQLite gives; checks a `NaN` parameter, decimal arithmetic, a DATE column, a blob in a TEXT column and a collation under `case_sensitive_like` on both engines; and checks the fallbacks (memory, temp table, a file that is not the copy's, an error, a transaction block).

### Differential tests and shadow mode (#651)

Every statement that the router sends to DuckDB must give the answer SQLite gives, cell by cell (type and value, a REAL by its bits, the sign of a zero aside), and a statement SQLite refuses must not be answered by the copy. `crates/humemdb/tests/differential.rs` checks this with the review cases of #645, a seeded fuzz of type edges (integers past 2^53 beside REALs, overflow, affinity, NULLs, text order and case, `IS DISTINCT FROM`, `BETWEEN`, `IN`, `LIMIT`), a table that mixes types in a column, a declared collation, and JSON functions over documents (SQLite's `json_extract` against hand-written DuckDB SQL). The pull-request tier runs 3 seeds of 300 statements (`analytics.yml`); `.github/workflows/differential-soak.yml` runs many seeds in shards, and the whole suite of `humemdb` with `HUMEMDB_SHADOW=1`: `Database::query` then tries the copy for every read, whatever it is worth, and a difference from SQLite is an error in the test that made the call.

What the first runs found, each now a refusal (the safe direction is always SQLite): an INTEGER column against a value that may be REAL (a scalar subquery, `avg`), `IS [NOT] DISTINCT FROM`, a column inside an `IN` list, `BETWEEN` with computed or text operands, text beside `+ - *` or against a subquery, `LIMIT` and `OFFSET` that are not an integer literal or an integer parameter (`LIMIT NULL` raised in SQLite and answered in DuckDB), a REAL written as text with `||`, and `sqlite_schema` and the other `sqlite_` tables (DuckDB has views of those names with its own catalog). `sum` and `avg` of a REAL column stay on SQLite (#678): SQLite adds with compensation in the order of the rows, DuckDB in another order and in parallel, and DuckDB's `fsum` (which compensates too) gave SQLite's bits on ordinary data but not on values of mixed extremes (`inf` on one side only, or the last digit). The one rule that proves the two equal needs the count of the values times their sum of absolute values to stay below 2^106 times the unit of the smallest value, which a large sum of ordinary prices does not meet, so it would send the large sums, the ones that pay, back to SQLite. The `avg` of an INTEGER column beyond 2^53 differed too (DuckDB adds integers as doubles); it is asked as an exact sum with a guard on the partial sums.

For documents, the pairs in `JSON_PAIRS` show which translations of a JSON read give SQLite's answer (`json_extract` of a number or text field, `json_array_length`, `json_each`, `->>`, with `NULLS FIRST` written out and the field tested for a numeric `json_type` before it is summed). A string in a numeric field does not translate: SQLite adds its numeric prefix (0 for `abc`), DuckDB raises.

## Costs measured before the build

From the timed run of 2026-12-01 ([the note](duckdb-integration.md)): catching up made a query wait 7.5 to 22.3 ms (p50) under writes, a write with the triggers took 1.49 times as long for one row in its own transaction and about 1.0 times for 10,000 rows, and the copy was about a quarter of the SQLite file. The binary grows by about 52 MiB with the feature.

## Tests and smoke

`crates/humemdb/tests/analytics.rs` compares the copy with SQLite on eight aggregates after random inserts, updates, deletes, `REPLACE`, rollbacks, and a second handle writing; deletes, damages, and half-builds the copy; kills a child process between the commit and the catch-up; and fails a catch-up. `cargo run -p humemdb --features analytics --example analytics_smoke` times three TPC-H-style aggregates through the copy and through DuckDB alone on the same rows and prints the ratio; it is a smoke in CI (the job `analytics`), not a figure.
