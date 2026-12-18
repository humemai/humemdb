# Which DuckDB and PostgreSQL syntax do agents write? A count to choose the next SQL extras

Research note, 2026-12-18, for [#697](https://github.com/humemai/humemdb/issues/697). **Recommendations only; nothing is implemented here.** This section is the plan, committed before any model call. The results are added below it by a later commit.

## Plan (written before the run)

**Question.** HumemDB's SQL is SQLite's SQL plus a few extras. When a model is told the SQL is SQLite's, or is told only "HumemDB", which syntax from DuckDB and PostgreSQL does it still write, and what does HumemDB do with it? The counts choose the next extras.

**What counts as an extra** (the owner's rule, from #697): (1) it is an error in SQLite today in every form, (2) PostgreSQL and DuckDB agree on its meaning or only one has it, (3) HumemDB gives the same answer on SQLite and on DuckDB, (4) agents really write it. On a collision SQLite wins.

**Tasks.** 60 tasks, 15 over each of four schemas (agent memory, events, time series, graph tables), in [`experiments/sql-extras/tasks.py`](experiments/sql-extras/tasks.py). Each task is a plain sentence that states the columns and the order wanted and names no syntax, so the model picks its own tools. Each has a reference statement in SQLite's SQL. The data are fixed by a seeded generator (seed 697). The reference answer is what the reference statement returns on that data, computed by [`run_sql.py`](experiments/sql-extras/run_sql.py) and never typed. Values that could tie are unique by construction, and a task that could tie says how to break it.

The tasks are written so that DuckDB or PostgreSQL has a shorter form for most of them: latest row per group, as-of lookup, rows to columns, subtotals, case-insensitive match, casts, date truncation, list aggregation, clamping, a generated series, percentiles. A few have no such form (plain joins, `NOT EXISTS`, recursion), so the baseline for "model uses only SQLite syntax" is visible too. Because the tasks invite the syntax, a share of statements is not a prevalence in real use. The count of distinct tasks that draw a piece of syntax is the more robust figure, and the share of statements is reported next to it.

**Models.** `claude-haiku-5-5` and `claude-sonnet-5-5`. No other model. Default sampling (no temperature set), effort `low`, up to 3,000 output tokens, 5 samples per task and cell.

**Two prompt versions** (system prompt; the user prompt is the same in both and holds the tables and the task):

| version | system prompt |
|---|---|
| `sqlite` | You write SQL for HumemDB, an embedded database. HumemDB's SQL is SQLite's SQL. |
| `plain` | You write SQL for HumemDB, an embedded database. |

The user prompt is in [`prompts.py`](experiments/sql-extras/prompts.py): the `CREATE TABLE` statements with a comment on the text formats, the task, and "Reply with exactly one SQL statement in a ```sql block, and nothing else."

**Size.** 60 tasks x 2 prompts x 2 models x 5 samples = 1,200 calls, one statement each. Spending limit 15 USD, enforced in the script from the token counts of the responses (list prices times 1.5). Every raw response is written to a file as it arrives, so nothing is called twice.

**Judging a statement.** Each statement runs on `humemdb==0.4.0` from PyPI (the release users have), on the build of `origin/main` at the head of this branch (which refuses `ASOF`, `SEMI`, `ANTI` and `POSITIONAL` joins, [#696](https://github.com/humemai/humemdb/issues/696)), and for the answer on DuckDB (the `duckdb` Python package, same rows) as the third point of the rule. The result is compared with the reference answer: columns by position, floats to 6 places, rows as a list when the task fixes the order and as a sorted list otherwise. Outcomes:

| outcome | meaning |
|---|---|
| `right` | runs and equals the reference |
| `wrong` | runs and differs from the reference (the most harmful: no error) |
| `refused` | HumemDB returns an error; the error text decides the syntax class |
| `no_sql` | the reply has no statement, or more than one |

**Syntax class.** A script finds, per statement, which DuckDB or PostgreSQL pieces it uses: a tokenizer that drops string literals, comments and quoted identifiers, then rules on the token stream (for example `ASOF` before `JOIN`, `::` outside a string, `QUALIFY`, `DISTINCT ON`, `ILIKE`, `GROUP BY ALL`, `PIVOT`, `EXCLUDE` after `*`, `ROLLUP`, `CUBE`, `GROUPING SETS`, and function names such as `greatest`, `date_trunc`, `string_agg`, `generate_series`). The rules are tested on hand-written examples, and I read 50 random classified statements and report how many the script got wrong. For a refused statement, the SQLite error text is also kept, because it names the first thing SQLite did not accept.

**Limit for "common".** A piece of syntax is **common** when, under the `sqlite` prompt, it appears in statements for at least 3 different tasks in both models. It is **seen** when it appears at all, and **rare** otherwise. Why 3 tasks and both models: 60 tasks, so 3 is 5% of them, and one task alone can draw a form because of its wording; two models agreeing rules out one model's habit. The `plain` prompt is reported next to it and does not change the class, because the documented sentence is the one users can be asked to follow. A form seen only under `plain` is noted as such.

**How the count is used** (from #697):

| Result | What happens |
|---|---|
| common, and it passes the four points | candidate extra, with tests on both engines and a docs entry |
| common, and it collides | the error names the SQLite form |
| rare | nothing changes |

What this note does not do: run PostgreSQL itself (no server here, so point 2 rests on the documented behaviour of both and on DuckDB's answer), cover more than two models, or measure real traffic.

## Answer

- **Two models told "HumemDB" wrote DuckDB or PostgreSQL syntax in 2 of 1,200 statements.** Both statements are `GROUP BY ROLLUP (...)`, from Haiku 5.5 under the `plain` prompt, for one task (m04). Under the `sqlite` prompt neither model wrote any of the 25 pieces looked for (`ASOF JOIN`, `PIVOT`, `GROUP BY ALL`, `QUALIFY`, `DISTINCT ON`, `ILIKE`, `::`, `* EXCLUDE`, `CUBE`, `GROUPING SETS`, `SEMI` and `ANTI JOIN`, `generate_series`, `date_trunc`, `to_char`, `greatest`, `least`, intervals, typed literals, and others in the table).
- **No piece is common** by the limit written above (3 tasks, both models, `sqlite` prompt). So the count adds no extra, and no common piece collides. `ROLLUP` is rare: HumemDB 0.4.0 refuses it with `no such function: ROLLUP`, DuckDB answers it, and the SQLite form is a `UNION ALL` of the three groupings.
- **1,186 of 1,200 statements (98.8%) ran and gave the reference answer on `humemdb==0.4.0`**, and the same on main (0 statements differ between the two). 3 were refused (the 2 `ROLLUP`, and 1 reference to a column that does not exist) and 11 ran with a wrong answer.
- **None of the 11 wrong answers comes from other databases' syntax.** 10 are one Sonnet mistake: for task e06 it wrote the country codes in upper case (`'NL'`), while the data hold `nl`, in 5 of 5 samples under each prompt. The 11th is Haiku on t06, one statement of 300 under the `sqlite` prompt. The harmful case this study looked for, a DuckDB-only form that SQLite reads as something else and runs, did not occur: 0 statements in 1,200. (The four joins of [#696](https://github.com/humemai/humemdb/issues/696) are of that kind; no model wrote one.)
- **The prompt sentence matters little here.** Statements that are not right on 0.4.0: 1 and 5 of 300 for Haiku and Sonnet with the sentence, 3 and 5 without it.

## Method as run

- 1,200 calls on 2026-12-18 (60 tasks x 2 prompts x 2 models x 5 samples), every one ended with `end_turn` and held one statement. The raw responses, with token counts, are in [`results/raw-responses.jsonl.gz`](experiments/sql-extras/results/raw-responses.jsonl.gz) (28 KB, no key or personal data in them). Spent: 1.35 USD at list price, the smoke run of 16 calls and the 20 superseded calls included (the script counts 1.5 times list price, 2.02 USD in all, against the 15 USD limit).
- Each statement ran on `humemdb==0.4.0`, on a wheel built from this branch (`origin/main` at f5f3da8 plus these files; 0 statements got another outcome than on 0.4.0, since none used one of the four joins of #696), and on DuckDB 2.0.1 through its Python package (tables with `DOUBLE` for SQLite's `REAL`, since DuckDB's `REAL` has 4 bytes). The classified statements, with the outcome on each engine, are in [`results/classified.jsonl`](experiments/sql-extras/results/classified.jsonl); the script is [`analyze.py`](experiments/sql-extras/analyze.py), the syntax rules are [`classify.py`](experiments/sql-extras/classify.py).
- One change to the plan after the first run: the text of task t02 began "The same, but", which the model could not resolve because each call holds one task. I made t02 stand alone, asked its 20 calls again, and kept the 20 first responses in [`results/superseded-t02-responses.jsonl.gz`](experiments/sql-extras/results/superseded-t02-responses.jsonl.gz). The counts did not change.
- The tables below are written by `analyze.py` and pasted here unchanged.

## Tables

### Outcomes of all statements

| model | prompt | engine | statements | right | wrong | refused | no statement |
|---|---:|---:|---:|---:|---:|---:|---:|
| haiku | sqlite | 0.4.0 | 300 | 299 | 1 | 0 | 0 |
| haiku | sqlite | main | 300 | 299 | 1 | 0 | 0 |
| haiku | sqlite | DuckDB | 300 | 257 | 24 | 19 | 0 |
| sonnet | sqlite | 0.4.0 | 300 | 295 | 5 | 0 | 0 |
| sonnet | sqlite | main | 300 | 295 | 5 | 0 | 0 |
| sonnet | sqlite | DuckDB | 300 | 247 | 28 | 25 | 0 |
| haiku | plain | 0.4.0 | 300 | 297 | 0 | 3 | 0 |
| haiku | plain | main | 300 | 297 | 0 | 3 | 0 |
| haiku | plain | DuckDB | 300 | 264 | 19 | 17 | 0 |
| sonnet | plain | 0.4.0 | 300 | 295 | 5 | 0 | 0 |
| sonnet | plain | main | 300 | 295 | 5 | 0 | 0 |
| sonnet | plain | DuckDB | 300 | 262 | 25 | 13 | 0 |

### Syntax pieces: statements (tasks) by model and prompt

| piece | haiku sqlite | sonnet sqlite | haiku plain | sonnet plain | class | 0.4.0 right/wrong/refused | DuckDB right/wrong/refused |
|---|---:|---:|---:|---:|---:|---:|---:|
| `rollup` | 0 (0) | 0 (0) | 2 (1) | 0 (0) | seen only with plain | 0/0/2 | 2/0/0 |
| `anti_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `asof_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `cast_colon` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `cube` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `distinct_on` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:array_agg` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:date_trunc` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:greatest` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:least` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:string_agg` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:time_bucket` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:to_char` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `from_generate_series` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `group_by_all` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `grouping_sets` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `ilike` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `interval_literal` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `pivot` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `positional_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `qualify` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `semi_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `star_exclude` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `typed_literal` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `unpivot` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |

### What HumemDB 0.4.0 refused, by the first thing SQLite did not accept

| error | statements |
|---|---:|
| `fn:rollup` | 2 |
| `err:sqlite no such column a agent in select` | 1 |

### Statements right on 0.4.0 that DuckDB does not answer the same (point 3 of the rule)

| DuckDB outcome | cause or task | statements |
|---|---:|---:|
| wrong | `m10` | 20 |
| refused | `Conversion Error: Malformed JSON at byte 0 of input: unexpected charac` | 20 |
| refused | `Catalog Error: Scalar Function with name julianday does not exist! Did` | 20 |
| wrong | `t03` | 20 |
| wrong | `m15` | 19 |
| refused | `Binder Error: aggregate function calls cannot be nested LINE 1: SELEC` | 17 |
| wrong | `t06` | 14 |
| refused | `Binder Error: Could not choose a best candidate function for the funct` | 10 |
| wrong | `e01` | 7 |
| wrong | `m01` | 5 |
| refused | `Binder Error: No function matches the given name and argument types 's` | 5 |
| refused | `Binder Error: aggregate function calls cannot be nested LINE 2: ` | 1 |

158 of 1186 statements that are right on 0.4.0 are not right on DuckDB.

### Runs but gives a wrong answer on 0.4.0

| piece in the statement | wrong statements |
|---|---:|
| `(sqlite syntax only)` | 11 |

Of 11 wrong statements, 0 contain a DuckDB or PostgreSQL piece from the list.

### 0.4.0 against main

0 statements get another outcome on main than on 0.4.0.


## Checks of the classifier

- `classify.py` passes its 29 hand-written examples (`uv run python classify.py`), among them a word inside a string or comment, a quoted name, and `AS asof`.
- I read a random sample of 50 of the 1,200 classified statements ([`results/sample50.txt`](experiments/sql-extras/results/sample50.txt), seed 1697, drawn from the final set): **0 were classified wrong**. All 50 are SQLite syntax and the classifier found no piece in any. This sample cannot say much about a piece that is rare, so the check that matters is the one below.
- A statement that runs on HumemDB is valid SQLite by definition, so a missed piece could only hide in a statement that runs and has another meaning in DuckDB. Every refused statement (3) was read: 2 `ROLLUP`, 1 an ordinary mistake with an alias.
- A first version of the splitter rewrote `1e-9` as `1 e - 9` and made 6 statements fail; it kept the text of the statement from a token list. The fix cuts the original text at the semicolons, and every number in this note is from the run after it.

## What the table says about the four points

No piece reached "common", so none is chosen. For the one piece that was seen:

| piece | 1. error in SQLite | 2. PostgreSQL and DuckDB agree | 3. same answer on both engines | 4. written | decision |
|---|---|---|---|---|---|
| `GROUP BY ROLLUP (a, b)` | yes, `no such function: ROLLUP` | yes (both give subtotals, with NULL) | not tested here; DuckDB answered both statements right | 2 of 1,200, one task | rare: nothing changes |

The same table also shows what DuckDB does with the statements agents write for SQLite: 158 of the 1,186 statements that are right on 0.4.0 are not right on DuckDB (for instance `ts / 600 * 600` is integer division in SQLite and a float in DuckDB, and `julianday` does not exist in DuckDB). I did not diagnose each. That is the other side of point 3, for the routing work of [#616](https://github.com/humemai/humemdb/issues/616): it is the SQLite forms that need care on DuckDB, more than DuckDB forms on SQLite.

## Recommendation

1. Add no extra from this count: told "HumemDB" or "SQLite's SQL", Haiku 5.5 and Sonnet 5.5 wrote only SQLite syntax, in 1,198 of 1,200 statements, so there is no demand to build for.
2. Keep the refusals of #696 and the message for `::` as they are, since they cost one scan and a model that does write them gets a named SQLite form; add the `ROLLUP` and `GROUPING SETS` forms to the refusal text only if a later run sees them again.
3. If the owner wants a stronger test, the next version should drop the schema and the task wording (agents in the wild send partial context, and memory of other databases then shows), use more models, and use the statements of real agent frameworks, as the [Cypher corpus](experiments/agent-cypher/README.md) did.

## Not verified

- PostgreSQL was not run (no server here); point 2 for `ROLLUP` rests on the documentation of both. Only two models, 60 tasks, one run, effort `low`, default sampling.
- Tasks that name the columns and the order leave a model little room, and the tasks do not ask for dialect features outright; a prompt that asks for "the idiomatic DuckDB way" would draw other counts. The result is for the question a user asks, not for what a model can write.
- The `main` wheel is this branch's tree, not a later main; DuckDB's answers come from the `duckdb` Python package, not from HumemDB's own DuckDB copy, which is behind a build feature.
- The causes of the 158 DuckDB differences are only grouped by task and error text, not read one by one.
