# Pre-registration: the held-out task set (2026-12-03)

Written and merged before any model is asked about the held-out tasks. It follows the protocol in [../README.md](../README.md#protocol-for-the-statements) and the [first pre-registration](../preregistration-2026-12-03.md). Issue: [#226](https://github.com/humemai/humemdb/issues/226).

## Question

Is the first-try rate of the first run (99 of 100 for `claude-haiku-5-5`) a result of the first set being written for this compiler? The held-out set was written by a model that saw neither the code, nor the documentation, nor the first 100 tasks, over fresh data. If the rate stays near the first, the first set did not flatter the package; if it drops, the errors by class say where.

## What is fixed

| item | value |
|---|---|
| the tasks | `heldout/tasks.jsonl`, `answers.jsonl`, `fixtures.json`: 98 tasks, built and reviewed as `heldout/README.md` says. Set digest (`validate.py` with `AGENT_TASKS_SET=heldout`) `380c7aee802b4642d67da686e073c9559f9b8c7ba697c14efbd5aba6cc83fea6` |
| the prompts | `prompt.py` with `AGENT_TASKS_SET=heldout` at the pin of `docs_pin.json`, commit `a384f9b` (the code under test, which includes #310). Digest of the 98 prompt hashes (sha-256 of `task_id:prompt_sha256` lines in task order) `5f05ad7e0409c7f03199674af0dab8c4b1ef5f7f4ec7e911a577c890ab456f3b`; 7,271,272 characters in all |
| context, model, attempts, runs | as the first pre-registration: one user message with the prompt unchanged, `claude-haiku-5-5` with its defaults and `max_tokens` 16,000, one first try per task per run, no retry, three runs asked before any is scored, all reported, the median decides |
| scoring | `run_humemdb.py` on a wheel of the same commit, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply (its answer is the second condition, as before), and `score.py`, unchanged. The expected results are those written with the tasks and checked by SQLite. The reference statements of the set are also run through the wheel and reported (`reference_table.py`), since they too were written without the compiler in view |
| no change after the data | the set, the checkers, and the prompts are not changed after a model has answered. A task that turns out to be wrong stays in and is reported as such |

## Cost

Real numbers from the first run: a prompt of this size is about 29,400 input tokens and a reply about 730 output tokens; Haiku 5.5 at 0.10 USD per million input tokens and 0.50 per million output tokens.

| part | estimate |
|---|---|
| input of one run | 98 prompts at 29,400 tokens, 2.88 million tokens, 0.29 USD |
| output of one run | 98 replies at 730 tokens, 0.07 million tokens, 0.04 USD |
| one run | 0.33 USD |
| three runs | 0.98 USD |
| generation of the set (real, already spent) | 1.05 USD, four calls of `claude-sonnet-5-5` |
| this step in all | 2.03 USD; the limit is 6 USD |

A run stops asking at 25 percent over its estimate (0.41 USD). Sonnet is not asked for the answers: Haiku missed one task of 100 on the first set.

## How it is reported

On [#226](https://github.com/humemai/humemdb/issues/226) as a small table: the model, the tasks right on the first try out of 98 (the three runs and the median), the errors by verdict and by class, the cost in USD, and the date, with the plain statement that this is the held-out set. The statements, usage, and scores are kept in `heldout/results/2026-12-03/`.
