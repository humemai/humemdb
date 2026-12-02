# Pre-registration: a Cypher-only run of claude-haiku-5-5 on the held-out set (2026-12-03)

Written and merged before the model is asked. It follows the [protocol](../README.md#protocol-for-the-statements) and the earlier pre-registrations ([first](../preregistration-2026-12-03.md), [held-out](preregistration.md), [Sonnet](preregistration-sonnet.md)). Issue: [#226](https://github.com/humemai/humemdb/issues/226).

## Question

When the model is free to choose, it wrote SQL in about 80 percent of its replies, so Cypher, the part that was built most, is measured on 13 to 22 replies a run. When it must write Cypher, how many of the 98 held-out tasks are right on the first try, and what do the errors look like?

## What is fixed

| item | value |
|---|---|
| the tasks | the 98 tasks of `heldout/`, unchanged |
| the one change to the prompt | in the introduction, the sentence "Write either SQL (SQLite's dialect) or Cypher." becomes "Write Cypher." (`prompt.py` with `AGENT_TASKS_LANGUAGE=cypher`). Nothing else changes: the reply format still allows `"language": "sql" or "cypher"`, and a reply in SQL is scored like any other, with the number of such replies reported. A check on all 98 prompts: replacing the new sentence by the old one gives exactly the prompts of the other runs |
| the prompts | at the pin of `docs_pin.json`, commit `b499ec95f747b0f13c7c40f3db3249a51d4017c3` (current `main`, the code under test). Set digest of the held-out set (`validate.py` with `AGENT_TASKS_SET=heldout`) `b4bc84050163977f600ab98209f0d08704763de3259177425331eab1e18c344f`; digest of the 98 prompt hashes of this variant `00e48e4226ccae4f94fc65f55720687c80e151c37fab6090acacd8b249e744c1`; 7,444,046 characters |
| replies | the prose rule of #322: `AGENT_TASKS_PROSE=1` for `run_humemdb.py`, `run_neo4j.py`, and `score.py`; the reply may carry prose around one JSON object, and the first top-level object is the reply |
| model and settings | `claude-haiku-5-5`, its defaults, `max_tokens` 16,000, the shared documentation sent as two blocks of the same text with the cache breakpoint on the first (`ask_model.py --cache`) |
| attempts and runs | one first try per task per run, no retry, three runs all asked before any is scored, all reported, the median decides |
| scoring | `run_humemdb.py` on a wheel of the same commit, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply, and `score.py`, with the prose rule |
| no change after the data | the set, the checkers, and the prompts are not changed after a model has answered |

## Cost

Real numbers from the earlier runs: a prompt is 29,400 input tokens, 29,380 of them the shared documentation; a Haiku reply was 560 tokens; Haiku 5.5 costs 0.10 USD per million input tokens, 0.50 output, 0.125 to write the cache, 0.01 to read it.

| part | estimate for one run |
|---|---|
| write the cache once | 0.004 USD |
| read the cache | 97 calls at 29,380 tokens, 0.029 USD |
| the rest of the input | 98 calls at about 730 tokens, 0.007 USD |
| output | 98 replies at 800 tokens (more than Haiku's 560 on the open choice, since a Cypher reply is longer), 0.039 USD |
| one run | 0.08 USD |
| three runs | 0.24 USD |

A run stops asking at 25 percent over its estimate (0.10 USD). The whole step stays far under the 3 USD set for it, and the real figure is reported.

## How it is reported

On [#226](https://github.com/humemai/humemdb/issues/226) as a table: the model, the language the prompt asked for, the tasks right on the first try out of 98 (the three runs and the median), the errors by verdict and by class, the number of replies in SQL, the cost in USD, and the date. The statements, usage, and scores are kept in `heldout/results/2026-12-03/claude-haiku-5-5-cypher/`.
