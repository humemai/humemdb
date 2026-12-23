# Scopes and types for the router (part 2 of #857)

A prototype, outside the shipped code: it parses a `SELECT` with `sqlite3-parser` 0.17.0, resolves
names per scope, gives each expression a type, and asks today's routing rules of those types instead
of the schema-wide name sets. `query` does not use it. It adds no rule and translates nothing.

The answer in short: nearly every expression of the measured statements gets a type, and the typed
rules allow more statements. **Some of the newly allowed ones would get the wrong aggregate if the
rules were swapped as they are**, because `exact_form` still reads types from names (below).

## What the copy guarantees

A column's type is taken from its own table's declaration, only as far as the copy enforces it
(`convert` in `analytics.rs`, which a build and a catch-up both use):

| declared type holds | the copy accepts | type here |
|---|---|---|
| `INT` | integer, NULL | INTEGER |
| `REAL`, `FLOA`, `DOUB` | real, an integer that a double holds exactly (becomes real), NULL | REAL |
| `CHAR`, `CLOB`, `TEXT` | UTF-8 text, an integer or real (becomes text), NULL | TEXT |
| `BLOB` | blob, NULL | BLOB |
| `DATE`, `NUMERIC`, `DECIMAL`, `BOOLEAN`, none | something, but not as SQLite holds it | unknown |

Any other value makes the build fail, so no read runs on such a copy. The copy does not check
`NOT NULL`, so every column can be NULL.

## Types and rules

- Each expression is INTEGER, REAL, TEXT, BLOB, always NULL, or unknown, with "can be NULL" and
  "made by a condition" (DuckDB holds that one as BOOLEAN). INTEGER arithmetic stays INTEGER: where
  SQLite turns an overflow into a REAL, DuckDB raises.
- Scopes: the tables and subqueries of each `FROM`, result names, CTEs, outer scopes. A column of a
  subquery or CTE has the type of its expression.
- [`src/rules.rs`](src/rules.rs) has one rule per operator and function.
- Rules that look at tokens only (refused words, function names, `LIMIT`, grouping of operators,
  integer `sum`) are today's own functions, taken from `routing.rs` when the prototype is built
  ([`build.rs`](build.rs)). "Today" in the tables is `meaning_kept`, taken the same way.
- The walk carries its depth and stops at 200. [`tests/depth.rs`](tests/depth.rs) runs twelve shapes to
  the limit, and 100,000 levels past it, on a 2 MiB stack in a debug build.
- The tree has no source positions, so a `?` has a type only when all parameters have the same one.
- [`tests/rules.rs`](tests/rules.rs) holds the cases that a review of the prototype found.

## Numbers

The statements are the 1,197 of [`../../sql-extras`](../../sql-extras) that run on SQLite. The test
texts are the query literals of `routing.rs` and `differential.rs` and the traps of part 1.

<!-- numbers -->
### Coverage of the sql-extras statements

|  | statements | every expression typed |
|---|---|---|
| all | 1,197 | 1,130 |
| analytic | 877 | 870 |

17,927 expressions; the deepest tree is 14 levels.

### What leaves an unknown

| cause | statements | analytic | analytic with no other cause |
|---|---|---|---|
| `coalesce` of values of different types | 7 | 7 | 7 |
| the function `json_extract` | 20 | 0 | 0 |
| the table function `json_each` | 20 | 0 | 0 |
| `max` of values of different types | 16 | 0 | 0 |
| `CASE` with arms of different types | 2 | 0 | 0 |
| `min` of values of different types | 2 | 0 | 0 |

### Cost per statement, release build, microseconds

|  | median | p99 | max |
|---|---|---|---|
| parse, types, and the rules on the tree | 5.1 | 12.4 | 12.9 |
| the whole typed verdict, with the token rules | 8.3 | 18.3 | 18.7 |
| today's `meaning_kept` | 5.1 | 12.0 | 16.5 |

### Verdicts

| texts | SQLite reads | today allows | only typed allows | only today allows |
|---|---|---|---|---|
| sql-extras (with repeats) | 1,197 | 281 | 109 | 0 |
| differential.rs | 474 | 124 | 14 | 0 |
| routing.rs | 108 | 43 | 8 | 1 |
| traps | 113 | 0 | 0 | 0 |

Distinct texts where only the typed rules allow, by class:

| class | texts |
|---|---|
| `min` or `max` in `HAVING` beside an integer `sum` (needs a DuckDB run) | 6 |
| `sum` or `avg` over a derived column named like a column elsewhere (**wrong without a typed rewrite**) | 10 |
| a name that is both a result name and a column, told apart by scope | 13 |
| `NOT IN (SELECT ...)` | 2 |
| `min` or `max` in a comparison (subquery or derived column) | 11 |
| `ORDER BY ... LIMIT 1` scalar subquery in a comparison | 1 |
| a computed column of a derived table in a comparison | 2 |
| `avg` column of a derived table in a comparison | 2 |
| a type known per table or expression, not by name | 2 |
<!-- /numbers -->

Every differing text is listed in [`results/exceptions.md`](results/exceptions.md).

## The dangerous direction: allowed by types, refused today

1. **Wrong as it stands: `SELECT sum(r) FROM (SELECT i AS r FROM e) q`.** The typed rules know that
   `r` is an INTEGER there. `exact_form` still picks the aggregate by name and would ask for the REAL
   sum. The rewrite has to take its types from the same walk as the rules.
2. **To be run: `SELECT sum(j) FROM e HAVING max(r) > 1000000`.** Today it stays on SQLite because
   `max(r)` has no known kind. The integer-sum rule itself lets it through, and its comment says that
   `HAVING` on `min` and `max` was probed in #768 and did not skip the sum. The test of #768 compares
   answers for these texts, so it can tell once the typed rules route them.
3. **Held on SQLite by a test today.** Tests assert that some newly allowed texts do not reach the
   copy, among them the `avg(w)` and `avg(score)` texts of `routing.rs`, and `i + 0.5 = r`, `w || 'x'`,
   and `c0 > 3` over a computed column in `differential.rs`. Each needs a decision.

**None of the newly allowed texts was run on DuckDB.** A scalar subquery without an aggregate or
`LIMIT 1` also needs DuckDB to raise on a second row.

Found by probing, not in the measured texts: today allows `s + 1` and `-s` on a TEXT column and
`i IN t`, which the typed rules refuse. Neither rule set checks `x IS y`.

## Cost per statement

A read is routed every time: today `meaning_kept` and `exact_form` run again on each read that is not
remembered as staying on SQLite. The typed result depends on the text, the schema version, and the
types of the parameters, so it can be kept in `Facts` next to the column names and paid once per text.

## Proposal: layout and order of changes

```text
routing/
  mod.rs        route, try_copy, the memo, the break-even rule
  parse.rs      the only caller of sqlite3-parser; after SQLite has prepared the text
  scope.rs      names per SELECT, column types per table (from Facts)
  types.rs      T and Ex; what a column can be comes from one function beside `convert`
  walk.rs       the depth-limited walk: a refusal, or the typed tree
  rules/        one rule per node kind and function: operand types accepted, DuckDB text
  print.rs      the DuckDB text, printed from the typed tree
```

The shipped code has one rule set at every step:

1. Add parse, scope, types, and walk under `#[cfg(test)]`, with the parser as a dev-dependency, and a
   test that compares both verdicts over the test texts. Each difference is written down.
2. Add the rules, still under test. Each class of newly allowed text is proven by a test that compares
   answers on DuckDB, with edge values, and by the random comparison.
3. Add the printer and its rules, under test, checked by answers.
4. One change swaps: the parser becomes a dependency, `try_copy` calls the walk, and `meaning_kept`,
   `exact_form`, `lex`, and the name sets are deleted.

## Decided (2026-12-23)

The DuckDB text is printed from the typed tree by HumemDB's own printer. The source text is not
rewritten, and the parser's printer is not used.

- Every node kind and every function has one explicit rule that names the operand types it accepts
  and prints the DuckDB text. A node without a rule means SQLite.
- No source positions and no lexer are needed. Parameters are printed with their numbers (`?1`), so a
  `?` takes the type of its own position.
- What `exact_form` does moves into those rules and takes its types from the same walk. That removes
  the wrong `sum` and `avg` cases above.
- A test that asserts SQLite for a class changes only with the proof of step 2. The swap allows what
  is allowed today plus the classes proven by then, nothing on reading alone.

## How to repeat it

```sh
W=/some/scratch/dir
uv run --no-project python statements.py $W
cargo run --release -- $W results
cargo test --test depth --test rules
uv run --no-project python report.py
```

## Not checked

- No answer was compared with DuckDB: this compares verdicts.
- Parameters (the measured statements have none), views, virtual tables, and windows are typed
  roughly.
- The function types cover what the statements use and some more; the rest is unknown.
- Cost was measured once, on a busy laptop (load about 10 on 16 threads): an indication only.
