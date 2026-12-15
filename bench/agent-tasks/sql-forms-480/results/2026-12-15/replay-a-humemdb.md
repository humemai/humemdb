# Form A statements replayed on HumemDB (#566)

The 132 form A (pgvector) answers recorded in `statements.jsonl` of the counted run (the two models, three runs, the short reference and none) were run again with no model call on HumemDB at `c626a77` of `feat/pgvector-ops-566` (wheel built from that tree), with `replay_a_on_humemdb.py`. A search is scored by the kit's own check (`score.check_rows`: the exact nearest ids, the distance column, S8's two columns) on a copy of the fixture with the cosine vector index. An index task runs on a copy without the index. Per-answer verdicts and statements: `replay-a-humemdb.jsonl`.

Right answers, per arm (the PostgreSQL scoring of the same answers was 66/66 in both):

| arm | all | search | index |
|---|---|---|---|
| with the short reference | 31/66 | 31/48 | 0/18 |
| without it | 13/66 | 13/48 | 0/18 |

Why the rest fail:

| cause | with reference | without |
|---|---|---|
| `CAST(:v AS vector)` (pgvector's other cast spelling): SQLite's `CAST` makes an integer, `vector_distance` refuses it | 17 | 33 |
| pgvector's `CREATE INDEX ... USING hnsw (...)`: not HumemDB's index statement (`CREATE VECTOR INDEX`), a syntax error | 18 | 18 |
| `created::date` / `::date` (PostgreSQL casts that are not on a vector) | 0 | 2 |

Every search answer that spells the cast `(:v)::vector` or leaves it out is right.
