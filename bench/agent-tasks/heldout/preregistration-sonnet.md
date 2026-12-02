# Pre-registration: one run of claude-sonnet-5-5 on the held-out set (2026-12-03)

Written and merged before the model is asked. It follows the [protocol](../README.md#protocol-for-the-statements), the [first pre-registration](../preregistration-2026-12-03.md), and the [held-out pre-registration](preregistration.md). Issue: [#226](https://github.com/humemai/humemdb/issues/226).

## Question

The README names `claude-sonnet-5-5` at high effort for the tasks gate. Haiku 5.5 got 99 of 100 on the first set and 96 of 98 on the held-out set. Does the model that the gate names, on the stronger of the two sets, also pass the 80 percent bar, and does it fail the two tasks that Haiku failed in every run (HF16, HF17)?

## What is fixed

| item | value |
|---|---|
| the tasks | the 98 tasks of `heldout/` as they were merged in [#311](https://github.com/humemai/humemdb/pull/311) |
| the prompts | `prompt.py` with `AGENT_TASKS_SET=heldout` at the new pin of `docs_pin.json`, commit `9f9f2b9` (current `main`: the code under test, which includes #317 and #318 and the documentation of them). Set digest `e922a81cf93de46aa06b6c41b1291ad82d18458f09f8e830eff8570f7808c403`; digest of the 98 prompt hashes `b9887cae8f1267f7e807b16fd75b35f01338499f1e00abf6dd6488c76b09700d`; 7,447,280 characters. These prompts differ from the Haiku run's by the documentation pages that changed since `a384f9b` |
| model and settings | `claude-sonnet-5-5`, effort `high` as the README says, adaptive thinking (its default), no sampling parameter, `max_tokens` 16,000 |
| attempts | one first try per task, one run, in a fresh context, no retry, follow-up, or hint. A reply that stops at `max_tokens` is scored as it is |
| the prompt cache | each prompt is sent as the same text in two blocks, cut after the documentation that every prompt shares, with a cache breakpoint on the first block (`ask_model.py --cache`). The model reads the same text; the input costs less. A test on two tasks (not part of the run) read 29,380 of 30,111 input tokens from the cache on the second call |
| scoring | `run_humemdb.py` on a wheel of the same commit, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply, and `score.py`, unchanged |
| no second run | the set, the checkers, and the prompts are not changed after the model has answered, and a second Sonnet run needs a new decision |

## Cost

Real numbers from the Haiku runs and the test: a prompt is 29,400 input tokens, 29,380 of them the shared documentation, and a Haiku reply is 560 tokens; prices (the price list cached 2026-11-03) for Sonnet 5.5 are 2.00 USD per million input tokens, 10.00 output, 2.50 to write the cache, 0.10 to read it.

| part | estimate |
|---|---|
| write the cache once | 29,380 tokens, 0.07 USD |
| read the cache | 97 calls at 29,380 tokens, 0.28 USD |
| the rest of the input | 98 calls at about 730 tokens, 0.14 USD |
| output | 98 replies at 1,500 tokens (more than twice Haiku's, for high effort and thinking), 1.47 USD |
| the run | 2.0 USD |

The run stops asking at 25 percent over the estimate, 2.5 USD. Without the cache the input alone would be 5.8 USD. With the 2.0 USD, the total of the held-out step is below the 6 USD that was set, and the real figure is reported.

## How it is reported

On [#226](https://github.com/humemai/humemdb/issues/226) as a table: the model, the effort, the tasks right on the first try out of 98, the errors by verdict, the cost, the date, and the tasks that failed, with the plain statement that it is one run on the held-out set. The statements, usage, and scores are kept in `heldout/results/2026-12-03/claude-sonnet-5-5/`.
