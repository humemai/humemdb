# Pre-registration: which SQL form do agents write correctly (#480), 2026-12-15

Written and committed before any model is asked. Issue: [#480](https://github.com/humemai/humemdb/issues/480). Nothing is built in HumemDB by this run: it measures statements that agents write for forms that do not exist yet, except form C, which is `vec1` as shipped.

## Question

For the three search forms of #480 and the paired index statements of its 2026-12-09 comment, which form do agents write correctly most often, for searching and for creating the index, given a short schema and a task, with and without a short reference of the form?

| | search | index |
|---|---|---|
| A | pgvector: `ORDER BY embedding <=> :v LIMIT k` | `CREATE INDEX name ON memory USING hnsw (embedding vector_cosine_ops)` |
| B | `ORDER BY vector_distance(embedding, :v, 'cosine') LIMIT k` | `CREATE VECTOR INDEX name ON memory(embedding) WITH (metric = 'cosine')` |
| C | `FROM memory_embedding(vec1_from_json(:v), k) v JOIN memory m ON m.id = v.rowid` | vec1's own setup (today `CREATE VECTOR INDEX ... FOR (n:memory) ...` through Cypher) |

## Tasks (`kit.py`)

One table `memory(id INTEGER PRIMARY KEY, owner, kind, created, text, embedding)`, 120 rows of 8 dimensions, four owners, three kinds, seeded. Eight search tasks (S1 to S8): the 10 nearest memories of all rows, of one owner (the wording of the issue), with a second filter on kind, with the distance returned, with a date filter, over two owners, with one id left out, and the single nearest. Three index tasks: a cosine index, an L2 index, and a cosine index that must survive a second run. 11 tasks, x 3 forms, x 2 documentation conditions = 66 prompts per model and run. Integer keys only: text keys need the key table of the `vec1` form and are left out; this is a limit of the measurement.

## Conditions

- **Prompt:** the database, the schema, one sentence that names the form, then (in the `docs` condition) a short reference of the form (written for this run in `kit.py`, `DOC_TEXT`; A is a summary of the pgvector README, B and C describe the form as the issue proposes it, C as the wheel does today), the parameters the caller binds (`:v` as JSON array text, the filters), the task, and the reply format. Not the HumemDB documentation site: the forms B and A are not in it, and its 38,000 tokens a prompt would cost ten times as much. This differs from the 0.3.0 gate (`gate.sh`), whose prompts carry the pinned site.
- **Models:** `claude-sonnet-5-5` at high effort and `claude-haiku-5-5` at its default effort. No other model.
- **Attempts:** one first try per prompt, fresh context, no retry or hint; `ask_model.py` of the gate harness unchanged. Three runs, all asked before any is scored, all reported.
- **Cost:** a limit of 2.2 USD per Sonnet run and 0.8 USD per Haiku run, 15 USD for the whole task; the real spend per model is reported.

## Scoring (`score.py`), mechanical

The reply is read with the prose rule of the gate (the first top-level JSON object with a `statements` list). Verdicts: `right`, `wrong` (ran, wrong rows or no usable index), `error` (a statement failed; the message is kept), `invalid_reply`.

| | search is right when | index is right when |
|---|---|---|
| A | the rows of the last statement run on PostgreSQL 18 with pgvector 1.0.0 (`pgvector/pgvector` image pinned by digest, no ANN index, so exact) have the ids of the exact nearest rows in order, and the distance column where asked, within 1e-3 | after the statements (twice for I3) an index of that name exists on `memory` with `hnsw` or `ivfflat` and the operator class of the metric, and `EXPLAIN` of a search with that operator, sequential scans off, uses it |
| B | the same, on SQLite with a stand-in `vector_distance(column, vector, metric)` UDF that scans exactly (the issue says that is the result without an index) | the single statement matches `CREATE VECTOR INDEX [IF NOT EXISTS] name ON memory(embedding) WITH (metric = 'cosine' or 'l2')` with the right name and metric (and `IF NOT EXISTS` for I3). **Shape only: nothing runs it** |
| C | the same, on the HumemDB 0.3.0 wheel with a cosine `vec1` index made by `CREATE VECTOR INDEX`; the issue's name `memory_embedding(...)` is rewritten to the table the wheel makes (`humemdb_vec_memory_embedding(...)`) | after the statements (SQL or Cypher, twice for I3), a `vec1` table of that name answers a table-valued search with the ids of the exact nearest rows of the metric |

The scorer is tested on its own: the reference statements of the kit (`score.py --reference`) all score `right`.

Known asymmetries, stated before the run: B's index is judged by shape, A's and C's by execution; in the `none` condition the metric names of B (`'l2'`) and C's table naming cannot be known from the prompt, which is the point of the condition, and pgvector's form is in every model's training data.

## Decision rule (from the issue: the form with the most right answers is built)

Primary: the `docs` condition, all 11 tasks, both models, three runs (33 statements per form and model, 66 per form). A form wins when its share of right statements leads the second by 5 percentage points or more, and it is first or tied first for each model separately. Otherwise the result is a tie or too close, and no form is picked. The same is reported for search tasks and for index tasks alone, and for the `none` condition, as secondary figures: they do not change the pick, and a disagreement between conditions is reported as one.

## Amendment, 2026-12-15 (before the counted run)

A first full run (void, kept in `results/void-run-1/`, 0.89 USD) showed a defect in the prompts, not a result: the one sentence that names the form also named the index statement ("plus a `CREATE VECTOR INDEX` statement"), so on search tasks, where the index already exists, agents prepended it, and form B's stand-in refused it (26 of 66 statements of B with the reference, mostly Haiku). The sentence is now split: search tasks name only the search form, index tasks only the index form. The scorer also treats an idempotent `CREATE VECTOR INDEX IF NOT EXISTS memory_embedding ... 'cosine'` before a B search as a no-op, as `CREATE INDEX IF NOT EXISTS` is for A and `CREATE VECTOR INDEX IF NOT EXISTS` through Cypher is for C. The counted run is a new run of all three runs with the corrected prompts; the void run is not used in any figure. Nothing else changes, including the decision rule, which was fixed before either run.

## Amendment, 2026-12-15 (after the counted run, from the review of PR #565)

The scorer and fixture were tightened and the saved answers rescored, with no new model call: the rows now have lengths of 0.4 to 2.5, so cosine and L2 rank differently (checked by `kit.check_fixture()` before scoring); S7 leaves out id 97, the nearest memory of bob, so the exclusion changes the result; S8 must return exactly the id and the kind of that memory; C accepts an idempotent Cypher `CREATE VECTOR INDEX IF NOT EXISTS memory_embedding ... 'cosine'` before a search as a no-op; `report.py` names no pick unless all 396 cells (3 forms, 2 conditions, 2 models, 11 tasks, 3 runs) are present once. The prompts do not mention vector length or the excluded id, so the answers did not change. All 396 verdicts and every figure are identical before and after; the decision rule outcome (no pick) is the same.
