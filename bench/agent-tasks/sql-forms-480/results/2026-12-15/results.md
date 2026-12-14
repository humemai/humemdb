### With the short reference of the form (the primary condition)

Right statements of all, search and index tasks together, both models, three runs each:

| form | all | search | index | claude-haiku-5-5 | claude-sonnet-5-5 |
|---|---|---|---|---|---|
| A pgvector `<=>` | 66/66 (100%) | 48/48 (100%) | 18/18 (100%) | 33/33 (100%) | 33/33 (100%) |
| B `vector_distance` | 66/66 (100%) | 48/48 (100%) | 18/18 (100%) | 33/33 (100%) | 33/33 (100%) |
| C vec1 table-valued | 61/66 (92%) | 48/48 (100%) | 13/18 (72%) | 28/33 (85%) | 33/33 (100%) |

By the rule: no pick: the leader A (100.0%) is 0.0 points ahead of B (100.0%), and first for every model: True.

### Without it (secondary)

Right statements of all, search and index tasks together, both models, three runs each:

| form | all | search | index | claude-haiku-5-5 | claude-sonnet-5-5 |
|---|---|---|---|---|---|
| A pgvector `<=>` | 66/66 (100%) | 48/48 (100%) | 18/18 (100%) | 33/33 (100%) | 33/33 (100%) |
| B `vector_distance` | 65/66 (98%) | 48/48 (100%) | 17/18 (94%) | 33/33 (100%) | 32/33 (97%) |
| C vec1 table-valued | 28/66 (42%) | 28/48 (58%) | 0/18 (0%) | 4/33 (12%) | 24/33 (73%) |

By the rule: no pick: the leader A (100.0%) is 1.5 points ahead of B (98.5%), and first for every model: True.

### Verdicts

| form | docs | model | right | wrong | error | invalid_reply |
|---|---|---|---:|---:|---:|---:|
| A | docs | claude-haiku-5-5 | 33 | 0 | 0 | 0 |
| A | docs | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| A | none | claude-haiku-5-5 | 33 | 0 | 0 | 0 |
| A | none | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| B | docs | claude-haiku-5-5 | 33 | 0 | 0 | 0 |
| B | docs | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| B | none | claude-haiku-5-5 | 33 | 0 | 0 | 0 |
| B | none | claude-sonnet-5-5 | 32 | 1 | 0 | 0 |
| C | docs | claude-haiku-5-5 | 28 | 0 | 5 | 0 |
| C | docs | claude-sonnet-5-5 | 33 | 0 | 0 | 0 |
| C | none | claude-haiku-5-5 | 4 | 0 | 29 | 0 |
| C | none | claude-sonnet-5-5 | 24 | 0 | 9 | 0 |

### Right statements per task (both models, three runs: out of 6)

| task | A docs | A none | B docs | B none | C docs | C none |
|---|---:|---:|---:|---:|---:|---:|
| S1 | 6 | 6 | 6 | 6 | 6 | 4 |
| S2 | 6 | 6 | 6 | 6 | 6 | 3 |
| S3 | 6 | 6 | 6 | 6 | 6 | 3 |
| S4 | 6 | 6 | 6 | 6 | 6 | 3 |
| S5 | 6 | 6 | 6 | 6 | 6 | 3 |
| S6 | 6 | 6 | 6 | 6 | 6 | 3 |
| S7 | 6 | 6 | 6 | 6 | 6 | 5 |
| S8 | 6 | 6 | 6 | 6 | 6 | 4 |
| I1 | 6 | 6 | 6 | 6 | 4 | 0 |
| I2 | 6 | 6 | 6 | 5 | 4 | 0 |
| I3 | 6 | 6 | 6 | 6 | 5 | 0 |

### Spend

| model | calls | cost (USD) |
|---|---:|---:|
| claude-haiku-5-5 | 198 | 0.0453 |
| claude-sonnet-5-5 | 198 | 0.7833 |
| total | 396 | 0.8287 |

### Most common errors and wrong results

| form | docs | verdict | message | count |
|---|---|---|---|---:|
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 75 bytes, expected 32` | 9 |
| C | none | error | `OperationalError: SQLite: vec1: trailing characters after column name` | 5 |
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 76 bytes, expected 32` | 5 |
| C | docs | error | `OperationalError: SQLite: vec1: near "table": syntax error` | 3 |
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 73 bytes, expected 32` | 3 |
| C | none | error | `OperationalError: SQLite: vec1: near "=": syntax error` | 2 |
| C | docs | error | `OperationalError: SQLite: vec1: near "=": syntax error` | 2 |
| C | none | error | `OperationalError: SQLite: vec1: near "(": syntax error` | 2 |
| C | none | error | `OperationalError: SQLite: vec1: unexpected vector blob size 77 bytes, expected 32` | 2 |
| B | none | wrong | `not the shape CREATE VECTOR INDEX name ON memory(embedding) WITH (metric = '...')` | 1 |
| C | none | error | `OperationalError: SQLite: no such column: nn.id` | 1 |
| C | none | error | `OperationalError: SQLite: near "USING": syntax error in CREATE INDEX memory_embedding ON memory(embedding) USI` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: libsql_vector_idx in CREATE INDEX memory_embedding_l2 ON memory (l` | 1 |
| C | none | error | `OperationalError: SQLite: near "USING": syntax error in CREATE INDEX IF NOT EXISTS memory_embedding ON memory ` | 1 |
| C | none | error | `OperationalError: SQLite: near "USING": syntax error in CREATE INDEX memory_embedding_l2 ON memory USING vec1 ` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: libsql_vector_idx in CREATE INDEX memory_embedding ON memory(libsq` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: vec1_idx in CREATE INDEX IF NOT EXISTS memory_embedding ON memory ` | 1 |
| C | none | error | `OperationalError: SQLite: near "USING": syntax error in CREATE INDEX memory_embedding ON memory USING vec1(emb` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: vec1_index in CREATE INDEX memory_embedding_l2 ON memory (vec1_ind` | 1 |
| C | none | error | `OperationalError: SQLite: no such function: vec1_cosine_distance in CREATE INDEX IF NOT EXISTS memory_embeddin` | 1 |
