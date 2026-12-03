# Pre-registration: the tasks gate on `main` at `34595a3`, for 0.2.0 (2026-12-03)

Written and merged before the model is asked. It follows the [protocol](README.md#protocol-for-the-statements), the [first pre-registration](preregistration-2026-12-03.md), and the [held-out pre-registration](heldout/preregistration.md). Issue: [#226](https://github.com/humemai/humemdb/issues/226).

## Question

The README names `claude-sonnet-5-5` at high effort as the model that decides the tasks gate. Its run on `4fbd1c1` (the gate of `0.2.0.dev0`) met the 80 percent bar on both sets, with medians of 100 of 100 and 98 of 98. The code has changed since: the durability setting, the atomic batch, and the `humemdb` command (#362), and the query-path speedups #367 to #373. Does that model still pass the 80 percent bar on both sets, with the documentation and the code of `main` at `34595a3`, the commit that 0.2.0 is meant to be cut from, under the same rule that allows prose around the JSON?

## What is fixed

| item | value |
|---|---|
| the code under test and the documentation | `main` at `34595a37a6350eaafe5489f7166215eba59042dc` (the Python `fetchall` change #373). `docs_pin.json` names it. The wheel is built from it. `0.2.0.dev0` on PyPI was built from `420c240` and the gate of `4fbd1c1` ran before the pull requests #362 and #367 to #373 |
| the prompts | `prompt.py` at that pin, for each set. First set: task set digest `12bd5ff8a62fad328b7eb712a76cd9982a603ad076edfd09963a2cc2eb46b2f0`, digest of the 100 prompt hashes (sha-256 of `task_id:prompt_sha256` lines in task order) `a8a311cdbd597cff47433f1e70856917ef937240b8677af25356bbb9d132d961`, 9,710,610 characters. Held-out set (`AGENT_TASKS_SET=heldout`): set digest `e5c3722f6470c6c6a32f2a8115ae0a012f5161d033f739115aadc8298040357d`, digest of the 98 prompt hashes `8ef6955801a97441bbe161dd3a84e1de32b211e5378b86bd81b8df4a66fef1f4`, 9,513,610 characters |
| model and settings | `claude-sonnet-5-5`, effort `high`, adaptive thinking (its default), no sampling parameter, `max_tokens` 16,000 |
| the prompt cache | each prompt is the same text in two blocks, cut after the documentation that every prompt shares, with a cache breakpoint on the first block (`ask_model.py --cache`); the model reads the same text |
| replies | the prose rule: the reply may carry prose around one JSON object, and the checker takes the first top-level JSON object (`AGENT_TASKS_PROSE=1` for `run_humemdb.py`, `run_neo4j.py`, and `score.py`). A reply with no such object is an `invalid_reply` |
| attempts | one first try per task per run, in a fresh context, no retry, follow-up, or hint. A reply that stops at `max_tokens` is scored as it is |
| runs | three on each set, all asked before any is scored; all are reported, none is dropped; the median of each set decides. The gate passes when the median is at least 80 percent on both sets |
| scoring | `run_humemdb.py` on a wheel built from `34595a3`, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply, and `score.py`, unchanged. The kit is `gate.sh`: one command from the wheel and the commit |
| second reading | none. A second run needs a new decision. Haiku 5.5's results stay reported beside this one |

## Cost

Estimated by `estimate.py` from the token counts of the last Sonnet run (`heldout/results/2026-12-03/claude-sonnet-5-5/usage.jsonl`: 282 output tokens a reply, 2.515 characters a token), with the prices of `ask_model.py` and the cache written once and read by every other call of a run. The documentation is 37,791 tokens of every prompt, which is more than the 29,380 of the earlier Sonnet run on the held-out set because the pages grew.

| part | first set, one run | held-out set, one run |
|---|---|---|
| estimate | 0.915 USD | 0.896 USD |
| limit (25 percent over) | 1.144 USD | 1.121 USD |

Three runs on each set: 5.43 USD estimated, 6.79 USD as the limit. A run stops asking at its limit, and the tasks it did not ask are `missing`. The real cost is reported.

## How it is reported

On [#226](https://github.com/humemai/humemdb/issues/226) as a table with the date, the commit, and the model: the tasks right on the first try of each run and the median, the other verdicts, the cost, and the failing tasks. The statements, usage, and scores of every run are kept in `gate/2026-12-03-34595a3/`. The same command runs the gate again if the commit of 0.2.0 differs from this one, with a new pin and a new pre-registration.
