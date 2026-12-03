# Tasks gate, `claude-sonnet-5-5` at high effort, three runs on each set, 2026-12-03

The run that [the pre-registration](../../preregistration-gate-0.2.0.dev0.md) fixed, started with `gate.sh` (the same command runs the gate again): the code and the documentation of `main` at `4fbd1c1068f03bf65d00f5746574c2cdcabd87f2`, the prose rule (`AGENT_TASKS_PROSE=1`), the documentation cached as a first block, scored by `run_humemdb.py` on a wheel built from that commit, `run_neo4j.py` on Neo4j 2026.10.2, and `score.py`, unchanged. Nobody was asked again and no reply was dropped.

| set | run 1 | run 2 | run 3 | median | gate (80%) | divergences from Neo4j |
|---|---:|---:|---:|---:|---|---:|
| first set (100 tasks) | 100 of 100 | 100 of 100 | 98 of 100 | 100 of 100 | met | 0 |
| held-out set (98 tasks) | 98 of 98 | 98 of 98 | 98 of 98 | 98 of 98 | met | 0 |

Run 3 of the first set (100 tasks): C10 refused, M03 neo4j_error.

- C10, `refused`: the reply holds two JSON objects. The first has an SQL statement with a `?` and no parameters; the model then writes "Wait, params are missing; the corrected reply is:" and a second object. The checker takes the first object, as the prose rule says, so HumemDB got a statement with one `?` and no value and raised `ProgrammingError`.
- M03, `neo4j_error`: a vector search with `WHERE m.user_id = $user` inside it. HumemDB answered (the filter may name any property of the table); Neo4j refuses it, since `user_id` is not an additional property declared on that vector index. There is no reference answer, so the task counts as not passed.

Cost: 4.78 USD for the 594 calls (the estimate was 5.34 USD, the limit 6.68): 501,975 uncached input tokens, 36,463 written to the cache, 21,622,559 read from it, 152,180 output tokens. Every reply ended with `end_turn`. The earlier Sonnet run on the held-out set (55 of 98, 43 replies with a paragraph before the JSON) was under the strict reply rule; this one is under the prose rule, as pre-registered.

| file | what |
|---|---|
| `first/`, `heldout/` | `statements.jsonl` (every reply, verbatim, three runs), `usage.jsonl` (tokens and cost of each call), `results.humemdb.jsonl`, `results.neo4j.jsonl`, `score.json`, `score.md`, `estimate.json` (the cost estimate and its limit) |
