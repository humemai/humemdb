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
