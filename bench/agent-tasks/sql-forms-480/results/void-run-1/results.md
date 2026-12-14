**VOID RUN: not counted, not used in any figure.** The prompts named the index statement on search tasks, so agents prepended it and the stand-in of form B refused it (26 of 66 statements of B with the reference). See the section on the first full run in preregistration.md. The counted run is results/2026-12-15.

### With the short reference of the form (the primary condition)

Right statements of all, search and index tasks together, both models, three runs each:

| form | all | search | index | claude-haiku-5-5 | claude-sonnet-5-5 |
|---|---|---|---|---|---|
| A pgvector `<=>` | 66/66 (100%) | 48/48 (100%) | 18/18 (100%) | 33/33 (100%) | 33/33 (100%) |
| B `vector_distance` | 40/66 (61%) | 22/48 (46%) | 18/18 (100%) | 9/33 (27%) | 31/33 (94%) |
| C vec1 table-valued | 66/66 (100%) | 48/48 (100%) | 18/18 (100%) | 33/33 (100%) | 33/33 (100%) |

By the rule: no pick: the leader A (100.0%) is 0.0 points ahead of C (100.0%), and first for every model: True.

### Without it (secondary)

Right statements of all, search and index tasks together, both models, three runs each:

| form | all | search | index | claude-haiku-5-5 | claude-sonnet-5-5 |
|---|---|---|---|---|---|
| A pgvector `<=>` | 66/66 (100%) | 48/48 (100%) | 18/18 (100%) | 33/33 (100%) | 33/33 (100%) |
| B `vector_distance` | 46/66 (70%) | 29/48 (60%) | 17/18 (94%) | 13/33 (39%) | 33/33 (100%) |
| C vec1 table-valued | 28/66 (42%) | 28/48 (58%) | 0/18 (0%) | 5/33 (15%) | 23/33 (70%) |

By the rule: A wins: 100.0% against 69.7% for B (lead 30.3 points, first for every model).

### Verdicts

| form | docs | model | right | wrong | error | invalid_reply |
|---|---|---|---:|---:|---:|---:|
| A | docs | claude-haiku-5-5 | 33 | 0 | 0 | 0 |
| A | docs | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| A | none | claude-haiku-5-5 | 33 | 0 | 0 | 0 |
| A | none | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| B | docs | claude-haiku-5-5 | 9 | 0 | 24 | 0 |
| B | docs | claude-sonnet-5-5 | 31 | 0 | 2 | 0 |
| B | none | claude-haiku-5-5 | 13 | 1 | 19 | 0 |
| B | none | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| C | docs | claude-haiku-5-5 | 33 | 0 | 0 | 0 |
| C | docs | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| C | none | claude-haiku-5-5 | 5 | 0 | 28 | 0 |
| C | none | claude-sonnet-5-5 | 23 | 0 | 10 | 0 |

### Right statements per task (both models, three runs: out of 6)

| task | A docs | A none | B docs | B none | C docs | C none |
|---|---:|---:|---:|---:|---:|---:|
| S1 | 6 | 6 | 3 | 3 | 6 | 4 |
| S2 | 6 | 6 | 3 | 4 | 6 | 3 |
| S3 | 6 | 6 | 3 | 4 | 6 | 3 |
| S4 | 6 | 6 | 3 | 3 | 6 | 4 |
| S5 | 6 | 6 | 3 | 3 | 6 | 2 |
| S6 | 6 | 6 | 3 | 3 | 6 | 3 |
| S7 | 6 | 6 | 1 | 4 | 6 | 5 |
| S8 | 6 | 6 | 3 | 5 | 6 | 4 |
| I1 | 6 | 6 | 6 | 6 | 6 | 0 |
| I2 | 6 | 6 | 6 | 6 | 6 | 0 |
| I3 | 6 | 6 | 6 | 5 | 6 | 0 |

### Spend

| model | calls | cost (USD) |
|---|---:|---:|
| claude-haiku-5-5 | 198 | 0.0571 |
| claude-sonnet-5-5 | 198 | 0.8320 |
| total | 396 | 0.8892 |

### Most common errors and wrong results

| form | docs | verdict | message | count |
|---|---|---|---|---:|
| B | docs | error | `OperationalError: near "VECTOR": syntax error` | 26 |
| B | none | error | `OperationalError: near "VECTOR": syntax error` | 19 |
| C | none | error | `OperationalError: SQLite: vec1: trailing characters after column name` | 11 |
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 75 bytes, expected 32` | 8 |
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 76 bytes, expected 32` | 5 |
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 73 bytes, expected 32` | 2 |
| C | none | error | `OperationalError: SQLite: vec1: near "=": syntax error` | 2 |
| B | none | wrong | `not the shape CREATE VECTOR INDEX name ON memory(embedding) WITH (metric = '...')` | 1 |
| C | none | error | `OperationalError: SQLite: no such column: k.id` | 1 |
| C | none | error | `OperationalError: SQLite: no such column: knn.id` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: libsql_vector_idx in CREATE INDEX IF NOT EXISTS memory_embedding O` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: libsql_vector_idx in CREATE INDEX memory_embedding_l2 ON memory(li` | 1 |
| C | none | error | `OperationalError: SQLite: no such column: n.id` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: vec1_idx in CREATE INDEX memory_embedding ON memory(vec1_idx(embed` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: vec1_idx in CREATE INDEX IF NOT EXISTS memory_embedding ON memory ` | 1 |
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 77 bytes, expected 32` | 1 |
| C | none | error | `OperationalError: SQLite: no such column: t.id` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: vec1_index in CREATE INDEX memory_embedding_l2 ON memory (vec1_ind` | 1 |
