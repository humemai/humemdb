# Pre-registration: the tasks gate on `main` at `7909ff8f`, for 0.7.0 (2026-12-26)

Written and committed before the model is asked. It follows the [protocol](README.md#protocol-for-the-statements) and the [pre-registration of the gate for 0.3.0](preregistration-gate-0.3.0.md), unchanged except for what the text below says. Issue: [#1100](https://github.com/humemai/humemdb/issues/1100).

## Question

The gate of 0.3.0 (`claude-sonnet-5-5` at high effort on `458090f`) met the 80 percent bar on both sets, with medians of 100 of 100 and 98 of 98, and no reply answered differently from Neo4j. It was not repeated for a later release. Since then 304 commits have merged: DuckDB is inside the Python package and may answer a heavy read, the Cypher subset grew (date maths, `UNION`, list comprehensions, `length` and `shortestPath()` of a path, writes that go on after a write), and the [changelog](https://github.com/humemai/humemdb/blob/7909ff8ff1d0c7d8a6640b30848af9a391169a05/CHANGELOG.md) lists the rest. Does the same model still pass the 80 percent bar on both sets with the documentation and the code of `main` at `7909ff8f`, the release commit of 0.7.0, under the same rules?

## What is fixed

| item | value |
|---|---|
| the code under test and the documentation | `main` at `7909ff8ff1d0c7d8a6640b30848af9a391169a05`. `docs_pin.json` names it. The wheel is the manylinux x86-64 one that `wheels.yml` built on `main` at that commit (run 51950000232), which reports `0.7.0` |
| the prompts | `prompt.py` at that pin, for each set: the first set (100 tasks) and the held-out set (`AGENT_TASKS_SET=heldout`, 98 tasks). The task, answer, data, and schema files are those of 0.3.0. The documentation gained one page, `docs/data-models.md`, since the site did, and the other pages changed with the releases |
| models and settings | `claude-sonnet-5-5`, effort `high`, adaptive thinking, no sampling parameter, `max_tokens` 16,000: this model decides the gate. `claude-haiku-5-5` with its defaults, the same prompts and rules: reported beside it, it does not decide |
| the prompt cache | as for 0.3.0 (`ask_model.py --cache`), for both models |
| replies | the prose rule (`AGENT_TASKS_PROSE=1`), as for 0.3.0 |
| attempts | one first try per task per run, in a fresh context, no retry, follow-up, or hint |
| runs | three per model on each set, all asked before any is scored, all reported, none dropped; the median of each set decides. The gate passes when the median of `claude-sonnet-5-5` is at least 80 percent on both sets |
| scoring | `run_humemdb.py` on that wheel, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply, and `score.py`. `prompt.py`, `common.py`, `score.py`, and the two runners are unchanged since 0.3.0. The kit is `gate.sh` |
| second reading | none. A second run needs a new decision |

## Cost

The documentation is now about 113,000 tokens of every prompt (53,553 at 0.3.0). `claude-haiku-5-5` charges five times its usual prices for a request over 100,000 tokens, so this change adds that tier to `ask_model.py` and `estimate.py`: it changes the cost that is counted and its limit, not what is asked or how it is scored. Expected for the six runs of each model: about 10 USD for `claude-sonnet-5-5` and 5 USD for `claude-haiku-5-5`. The limit of a Sonnet run is the one `estimate.py` writes, and that of a Haiku run is set to 1.2 USD with `GATE_MAX_COST`, since its replies are longer than the Sonnet mean that the estimate uses.

## How it is reported

On [#1100](https://github.com/humemai/humemdb/issues/1100) and in the pull request with the results, as a table of the tasks right on the first try of each run and the median, the other verdicts, every failed task with its cause, and the cost. Statements, usage, and scores of every run are kept in `gate/2026-12-26-7909ff8f/`.
