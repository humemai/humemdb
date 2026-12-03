# Tasks gate, `claude-sonnet-5-5` at high effort, three runs on each set, 2026-12-03, for 0.2.0

The run that [the pre-registration](../../preregistration-gate-0.2.0.md) fixed: the code and the documentation of `main` at `34595a37a6350eaafe5489f7166215eba59042dc`, the prose rule (`AGENT_TASKS_PROSE=1`), the documentation cached as a first block, scored by `run_humemdb.py` on a wheel built from that commit (it reports `0.2.0.dev0`, since the workspace version stays `0.2.0.dev0` until the tag), `run_neo4j.py` on Neo4j 2026.10.2, and `score.py`, unchanged. The kit is `gate.sh`; the run asked the model for both sets first and scored afterwards, with the same commands. Nobody was asked again and no reply was dropped.

| set | run 1 | run 2 | run 3 | median | gate (80%) | divergences from Neo4j |
|---|---:|---:|---:|---:|---|---:|
| first set (100 tasks) | 100 of 100 | 100 of 100 | 100 of 100 | 100 of 100 | met | 0 |
| held-out set (98 tasks) | 98 of 98 | 97 of 98 | 98 of 98 | 98 of 98 | met | 0 |

Run 2 of the held-out set (98 tasks): HF17 `wrong`. The task says "a new meeting" and "make exactly this change"; the reply wrote `source` as NULL, and the reference sets `source` to `'meeting'`. HumemDB ran the statements as written; the other two runs set `meeting`.

Cost: 4.92 USD for the 594 calls (the estimate was 5.43 USD, the limit 6.79): 501,975 uncached input tokens, 37,657 written to the cache, 22,330,601 read from it, 159,009 output tokens. Every reply ended with `end_turn`.

| file | what |
|---|---|
| `first/`, `heldout/` | `statements.jsonl` (every reply, verbatim, three runs), `usage.jsonl` (tokens and cost of each call), `results.humemdb.jsonl`, `results.neo4j.jsonl`, `score.json`, `score.md`, `estimate.json` (the cost estimate and its limit) |
