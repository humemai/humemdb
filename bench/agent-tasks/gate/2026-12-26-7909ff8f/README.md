# Tasks gate on `main` at `7909ff8f`, three runs on each set, 2026-12-26, for 0.7.0

The run that [the pre-registration](../../preregistration-gate-0.7.0.md) fixed: the code and the documentation of `main` at `7909ff8ff1d0c7d8a6640b30848af9a391169a05`, the prose rule (`AGENT_TASKS_PROSE=1`), the documentation cached as a first block, scored by `run_humemdb.py` on the manylinux x86-64 wheel of that commit (run 51950000232 of `wheels.yml`, it reports `0.7.0`), `run_neo4j.py` on Neo4j 2026.10.2, and `score.py`. The kit is `gate.sh`, run once per model (`claude-sonnet-5-5` at high effort decides the gate; `claude-haiku-5-5` with its defaults is reported beside it). Every task of every run has one reply, every reply ended with `end_turn`, nobody was asked again, and no reply was dropped. The tables are written by `gate_report.py` from the files of the two folders.

**The gate is met.** No reply was refused by HumemDB or raised an error, and no Cypher reply was answered differently from Neo4j.

**What this run says little about:** only 67 of the 1,188 replies were Cypher. The rest were SQL, which SQLite itself answers and which is not compared with Neo4j. So the run is weak evidence about HumemDB's Cypher.

### claude-sonnet-5-5

| set | run 1 | run 2 | run 3 | median | gate (80%) | other verdicts | divergences from Neo4j |
|---|---:|---:|---:|---:|---|---|---:|
| first set (100 tasks) | 100 of 100 | 100 of 100 | 100 of 100 | 100 of 100 | met | none | 0 |
| held-out set (98 tasks) | 98 of 98 | 98 of 98 | 98 of 98 | 98 of 98 | met | none | 0 |

Cost: 9.46 USD for the 594 calls: 532,269 uncached input tokens, 112,631 written to the cache, 66,790,183 read from it, 143,649 output tokens.

### claude-haiku-5-5

| set | run 1 | run 2 | run 3 | median | gate (80%) | other verdicts | divergences from Neo4j |
|---|---:|---:|---:|---:|---|---|---:|
| first set (100 tasks) | 100 of 100 | 99 of 100 | 100 of 100 | 100 of 100 | not evaluated | wrong 1 | 0 |
| held-out set (98 tasks) | 95 of 98 | 94 of 98 | 95 of 98 | 95 of 98 | not evaluated | wrong 10 | 0 |

Cost: 4.57 USD for the 594 calls: 532,269 uncached input tokens, 112,631 written to the cache, 66,790,183 read from it, 357,999 output tokens.

## The 11 wrong results

All are from `claude-haiku-5-5`. In each, HumemDB ran the statements as written; none is a fault of HumemDB or of its documentation.

| task | runs wrong | what the statement did | what came back, and what was expected | cause |
|---|---|---|---|---|
| C23 | 2 | `DELETE FROM has_message WHERE src = ? AND dst = ?`, with `src` bound to `''` | no relationship matched: the message is gone, its `HAS_MESSAGE` row stayed | the model |
| HF03 | 2, 3 | filtered the episodes by `source = 'm8'` (run 2 in Cypher, run 3 in SQL), where `m8` is the episode's `id` | no rows, expected 4 names | the model; the task calls an episode whose `source` is `email` a "conversation" |
| HF16 | 1, 2, 3 | inserted the new episode with `source` null or left out | expected `source` = `email` | the model, on a task whose schema text does not say what `source` holds |
| HF17 | 1, 2, 3 | the same | expected `source` = `meeting` | the same |
| HF23 | 1, 2 | "Forget the fact f16": set `invalid_at` to the time of the run | the fact stayed, expected it deleted | the model; in a graph of dated facts, the task's "forget" can be read either way |

C23, HF16, and HF17 were also wrong for `claude-haiku-5-5` at 0.3.0. HF03 and HF23 were right then; three runs cannot tell chance from the longer documentation. The tasks stay as they are, as the protocol says.

| file | what |
|---|---|
| `claude-sonnet-5-5/`, `claude-haiku-5-5/` | one folder per model, each with `first/` and `heldout/` |
| `first/`, `heldout/` | `statements.jsonl` (every reply, verbatim, three runs), `usage.jsonl` (tokens and cost of each call), `results.humemdb.jsonl`, `results.neo4j.jsonl`, `score.json`, `score.md`, `estimate.json` (the cost estimate and its limit; the limit of the Haiku runs was set to 1.2 USD a run with `GATE_MAX_COST`) |

Cost of the gate: 14.03 USD.
