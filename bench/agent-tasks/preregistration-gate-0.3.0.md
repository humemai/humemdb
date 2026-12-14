# Pre-registration: the tasks gate on `main` at `458090f`, for 0.3.0 (2026-12-14)

Written and committed before the model is asked. It follows the [protocol](README.md#protocol-for-the-statements) and the [pre-registration of the gate for 0.2.0](preregistration-gate-0.2.0.md), unchanged except for what the table below says. Issue: [#556](https://github.com/humemai/humemdb/issues/556).

## Question

The gate of 0.2.0 (`claude-sonnet-5-5` at high effort on `34595a3`) met the 80 percent bar on both sets, with medians of 100 of 100 and 98 of 98. Since then 104 pull requests have merged, among them a breaking storage change (vectors as float32 blobs, #484 and #497), graph schema DDL (#519), traversal indexes (#517), relationship vector indexes (#483), and Neo4j `VECTOR` values (#536 and #555). Does the same model still pass the 80 percent bar on both sets with the documentation and the code of `main` at `458090f`, the commit that 0.3.0 is meant to be cut from, under the same rule that allows prose around the JSON?

## What is fixed

| item | value |
|---|---|
| the code under test and the documentation | `main` at `458090f03edfca7b31802bd0c82764a163d56627`. `docs_pin.json` names it. The wheel is built from it (`maturin build --release --locked`) |
| the prompts | `prompt.py` at that pin, for each set, as for 0.2.0: the first set (100 tasks) and the held-out set (`AGENT_TASKS_SET=heldout`, 98 tasks). The task files are those of 0.2.0 (nothing under `tasks.jsonl`, `heldout/tasks.jsonl` changes) |
| models and settings | `claude-sonnet-5-5`, effort `high`, adaptive thinking, no sampling parameter, `max_tokens` 16,000: this model decides the gate. `claude-haiku-5-5` with its defaults, the same prompts and rules: reported beside it, it does not decide |
| the prompt cache | as for 0.2.0 (`ask_model.py --cache`), for both models. The 0.2.0 Haiku runs of 2026-12-03 ran without it; the model reads the same text |
| replies | the prose rule (`AGENT_TASKS_PROSE=1`), as for 0.2.0 |
| attempts | one first try per task per run, in a fresh context, no retry, follow-up, or hint |
| runs | three per model on each set, all asked before any is scored, all reported, none dropped; the median of each set decides. The gate passes when the median of `claude-sonnet-5-5` is at least 80 percent on both sets |
| scoring | `run_humemdb.py` on the wheel built from `458090f`, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply, and `score.py` at `458090f`. Since the tag `0.2.0` three commits touched them: the code-style gate #546 (formatting), the float32 blob storage #484 (the runner reads and writes vectors the new way), and the mapping syntax #449; the verdict rules are not changed. The kit is `gate.sh` (it takes `GATE_MODEL`, `GATE_EFFORT`, and `GATE_MAX_COST` for the second model) |
| second reading | none. A second run needs a new decision |

## Cost

Estimated by `estimate.py` per run, from the token counts of the Sonnet run of 2026-12-03 as for 0.2.0, with the prices of `ask_model.py`; the estimate of each run is written to `estimate.json` beside its results. The documentation is now 53,553 tokens of every prompt (37,791 at 0.2.0).

## How it is reported

On [#556](https://github.com/humemai/humemdb/issues/556) and in the release pull request as a table of the tasks right on the first try of each run and the median, the other verdicts, and the cost. Statements, usage, and scores of every run are kept in `gate/2026-12-14-458090f/`.
