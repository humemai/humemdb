# Pre-registration: the tasks gate on `main` at `4fbd1c1`, for 0.2.0.dev0 (2026-12-03)

Written and merged before the model is asked. It follows the [protocol](README.md#protocol-for-the-statements), the [first pre-registration](preregistration-2026-12-03.md), and the [held-out pre-registration](heldout/preregistration.md). Issue: [#226](https://github.com/humemai/humemdb/issues/226).

## Question

The README names `claude-sonnet-5-5` at high effort as the model that decides the tasks gate. Its one earlier run (held-out set, 2026-12-03, strict reply rule) got 55 of 98 as pre-registered, since 43 replies had a paragraph before the JSON, and 98 of 98 by an analysis chosen after the fact. Does that model pass the 80 percent bar on both sets, with the documentation and the code of `main` at `4fbd1c1`, under the rule that allows prose around the JSON?

## What is fixed

| item | value |
|---|---|
| the code under test and the documentation | `main` at `4fbd1c1068f03bf65d00f5746574c2cdcabd87f2` (the install check of #356). `docs_pin.json` names it. `0.2.0.dev0` on PyPI was built from `420c240`; the code differs by the statement-cache changes #355 and #357, which change no answer |
| the prompts | `prompt.py` at that pin, for each set. First set: task set digest `891ebedf2202b2ab3bb4f62dd139beedc0aa5f18b708548e9cad59dc991bc6b8`, digest of the 100 prompt hashes (sha-256 of `task_id:prompt_sha256` lines in task order) `52956f8a3688a2b17461edc4431804b65305315fe5eb1877d94248342e6531d1`, 9,381,910 characters. Held-out set (`AGENT_TASKS_SET=heldout`): set digest `ba5d3b713b3f7a537a357614e6a8716c392d1d6d0b94a297d1ae71e2e70a2d6c`, digest of the 98 prompt hashes `6535e03be5755894f29e7fa03009dd92e2746e06da1a5d192b2fc66c070e51d7`, 9,191,484 characters |
| model and settings | `claude-sonnet-5-5`, effort `high`, adaptive thinking (its default), no sampling parameter, `max_tokens` 16,000 |
| the prompt cache | each prompt is the same text in two blocks, cut after the documentation that every prompt shares, with a cache breakpoint on the first block (`ask_model.py --cache`); the model reads the same text |
| replies | the prose rule: the reply may carry prose around one JSON object, and the checker takes the first top-level JSON object (`AGENT_TASKS_PROSE=1` for `run_humemdb.py`, `run_neo4j.py`, and `score.py`). A reply with no such object is an `invalid_reply` |
| attempts | one first try per task per run, in a fresh context, no retry, follow-up, or hint. A reply that stops at `max_tokens` is scored as it is |
| runs | three on each set, all asked before any is scored; all are reported, none is dropped; the median of each set decides. The gate passes when the median is at least 80 percent on both sets |
| scoring | `run_humemdb.py` on a wheel built from `4fbd1c1`, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply, and `score.py`, unchanged. The kit is `gate.sh`: one command from the wheel and the commit |
| second reading | none. A second run needs a new decision. Haiku 5.5's results stay reported beside this one |

## Cost

Estimated by `estimate.py` from the token counts of the last Sonnet run (`heldout/results/2026-12-03/claude-sonnet-5-5/usage.jsonl`: 282 output tokens a reply, 2.515 characters a token), with the prices of `ask_model.py` and the cache written once and read by every other call of a run. The documentation is 36,484 tokens of every prompt, which is more than the 29,380 of the earlier run because the pages grew.

| part | first set, one run | held-out set, one run |
|---|---|---|
| estimate | 0.899 USD | 0.881 USD |
| limit (25 percent over) | 1.124 USD | 1.101 USD |

Three runs on each set: 5.34 USD estimated, 6.68 USD as the limit. A run stops asking at its limit, and the tasks it did not ask are `missing`. The real cost is reported.

## How it is reported

On [#226](https://github.com/humemai/humemdb/issues/226) as a table with the date, the commit, and the model: the tasks right on the first try of each run and the median, the other verdicts, the cost, and the failing tasks. The statements, usage, and scores of every run are kept in `gate/2026-12-03-4fbd1c1/`. The same command runs the gate again on the commit of 0.2.0, with a new pin and a new pre-registration.
