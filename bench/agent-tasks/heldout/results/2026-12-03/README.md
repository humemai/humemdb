# Held-out set, `claude-haiku-5-5`, 2026-12-03

The three runs that [the pre-registration](../../preregistration.md) fixed, on the held-out set ([how it was made](../../README.md)): the same model, settings, checkers, and wheel as the [first run](../../../results/2026-12-03/README.md), with the tasks, data, and expected results of the held-out set.

| run | right first try | other verdicts |
|---|---:|---|
| 1 | 96 of 98 | wrong 2 |
| 2 | 96 of 98 | wrong 2 |
| 3 | 96 of 98 | wrong 2 |

Median of the three runs: 96 of 98. Divergences from Neo4j: 0. Replies in each language: run 1: 83 SQL, 15 Cypher; run 2: 85 SQL, 13 Cypher; run 3: 85 SQL, 13 Cypher. Cost: 0.95 USD for the three runs (8,659,830 input tokens, 165,005 output tokens; the estimate was 0.98 USD); with the 1.05 USD that generating the set cost, 2.00 USD in all.

The two wrong results are the same two tasks in all three runs, HF16 and HF17. Both ask to remember a new `email` or a new `meeting` as an episode and the expected row has `source` set to `email` or `meeting`; the model left `source` null (HF16) or out (HF17). It is the model's omission of a column that the wording implies, and the wording does not say it outright, so it is the one place where the task text is arguable. The tasks stay in, as the pre-registration says.

The reference statements of the set (written by the model that wrote the tasks, without the compiler in view), run through the same wheel: SQL 98 of 98 and Cypher 98 of 98 give a result and are right (`reference-results.*.jsonl`).

| file | what |
|---|---|
| `statements.jsonl`, `usage.jsonl` | every reply, verbatim, and the tokens and cost of each call |
| `results.humemdb.jsonl`, `results.neo4j.jsonl`, `score.json`, `score.md` | what the two databases did, and the verdicts |
| `reference-results.sql.humemdb.jsonl`, `reference-results.cypher.humemdb.jsonl` | the reference statements of the set through the wheel |
