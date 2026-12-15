# Form A statements replayed on HumemDB (#566)

The 132 form A (pgvector) answers recorded in `statements.jsonl` of the counted run (the two models, three runs, the short reference and none) are run again with no model call on HumemDB (the wheel built from the branch `feat/pgvector-ops-566`), with `replay_a_on_humemdb.py`. A search is scored by the kit's own check (`score.check_rows`: the exact nearest ids, the distance column, S8's two columns) on a copy of the fixture with the cosine vector index. An index task runs on a copy without the index. Per-answer verdicts and statements: `replay-a-humemdb.jsonl` (the current run).

The same answers scored on PostgreSQL were 66/66 in both arms.

## After the `CAST(.. AS vector)` fix (the rerun, see the commit that adds this section)

| arm | all | search | index |
|---|---|---|---|
| with the short reference | 48/66 | 48/48 | 0/18 |
| without it | 46/66 | 46/48 | 0/18 |

Failures left: the 18 index answers per arm (pgvector's `CREATE INDEX ... USING hnsw`, a syntax error: HumemDB's statement is `CREATE VECTOR INDEX`; tracked apart from #566), and 2 searches without the reference that write `created::date` (a PostgreSQL cast of a column, not of a vector).

## Before the CAST fix, at c626a77

| arm | all | search | index |
|---|---|---|---|
| with the short reference | 31/66 | 31/48 | 0/18 |
| without it | 13/66 | 13/48 | 0/18 |

| cause | with reference | without |
|---|---|---|
| `CAST(:v AS vector)`: SQLite's `CAST` makes an integer, `vector_distance` refuses it | 17 | 33 |
| pgvector's `CREATE INDEX ... USING hnsw (...)` | 18 | 18 |
| `created::date` / `::date` | 0 | 2 |
