# Tasks gate on `main` at `458090f`, three runs on each set, 2026-12-14, for 0.3.0

The run that [the pre-registration](../../preregistration-gate-0.3.0.md) fixed: the code and the documentation of `main` at `458090f03edfca7b31802bd0c82764a163d56627`, the prose rule (`AGENT_TASKS_PROSE=1`), the documentation cached as a first block, scored by `run_humemdb.py` on a wheel built from that commit (it reports `0.2.0`, since the workspace version stays `0.2.0` until the release pull request), `run_neo4j.py` on Neo4j 2026.10.2, and `score.py`. The kit is `gate.sh`, run once per model (`claude-sonnet-5-5` at high effort decides the gate; `claude-haiku-5-5` with its defaults is reported beside it). Nobody was asked again and no reply was dropped. Every reply ended with `end_turn`. The tables below are written by `gate_report.py` from the files of the two folders.

### claude-sonnet-5-5

| set | run 1 | run 2 | run 3 | median | gate (80%) | other verdicts | divergences from Neo4j |
|---|---:|---:|---:|---:|---|---|---:|
| first set (100 tasks) | 100 of 100 | 100 of 100 | 100 of 100 | 100 of 100 | met | none | 0 |
| held-out set (98 tasks) | 98 of 98 | 98 of 98 | 98 of 98 | 98 of 98 | met | none | 0 |

Cost: 5.73 USD for the 594 calls: 532,269 uncached input tokens, 53,656 written to the cache, 31,818,008 read from it, 134,577 output tokens.

### claude-haiku-5-5

| set | run 1 | run 2 | run 3 | median | gate (80%) | other verdicts | divergences from Neo4j |
|---|---:|---:|---:|---:|---|---|---:|
| first set (100 tasks) | 100 of 100 | 100 of 100 | 99 of 100 | 100 of 100 | not evaluated | wrong 1 | 0 |
| held-out set (98 tasks) | 96 of 98 | 96 of 98 | 96 of 98 | 96 of 98 | not evaluated | wrong 6 | 0 |

Cost: 0.55 USD for the 594 calls: 532,269 uncached input tokens, 53,656 written to the cache, 31,818,008 read from it, 349,726 output tokens.


The wrong results of `claude-haiku-5-5` (it does not decide the gate): C23 in run 3 of the first set (the statement `DELETE FROM has_message WHERE src = ? AND dst = ?` bound `src` to the empty string, so the relationship stayed), and HF16 and HF17 in all three runs of the held-out set, the two tasks that were also wrong in all three Haiku runs of 2026-12-03: both ask to remember a new email or meeting as an episode, the expected row has `source` set to `email` or `meeting`, and the model left it null or out.

| file | what |
|---|---|
| `claude-sonnet-5-5/`, `claude-haiku-5-5/` | one folder per model, each with `first/` and `heldout/` |
| `first/`, `heldout/` | `statements.jsonl` (every reply, verbatim, three runs), `usage.jsonl` (tokens and cost of each call), `results.humemdb.jsonl`, `results.neo4j.jsonl`, `score.json`, `score.md`, `estimate.json` (the cost estimate and its limit; the limit of the Haiku runs was set to 0.5 USD a run with `GATE_MAX_COST`) |
