# First model-written statements, 2026-12-03

Model `claude-haiku-5-5` (its defaults, one first try per task, three runs), the 100 prompts of the pre-registration ([preregistration-2026-12-03.md](../../../preregistration-2026-12-03.md)), scored by `run_humemdb.py`, `run_neo4j.py`, and `score.py` unchanged. This measures what a small model writes on its first try against the documentation of the commit under test; it is not the release gate, which names `claude-sonnet-5-5`.

| run | right first try | other verdicts |
|---|---:|---|
| 1 | 99 of 100 | wrong 1 |
| 2 | 100 of 100 | none |
| 3 | 99 of 100 | wrong 1 |

Median of the three runs: 99 of 100. Divergences from Neo4j: 0. Replies in each language: run 1: 84 SQL, 16 Cypher; run 2: 78 SQL, 22 Cypher; run 3: 83 SQL, 17 Cypher. Cost: 0.99 USD for the three runs (8,820,255 input tokens, 217,773 output tokens; the estimate was 1.1 USD, with fewer input tokens than were used, since a prompt is about 29,000 tokens, 2.5 characters per token, and not 21,000; the output was a quarter of the estimate, about 730 tokens a reply and not 3,000).

The two wrong results are mistakes in the statements, not refusals of the package: C18 (run 1) wrote the user's name `Bo` where the key `u2` is wanted, and C05 (run 3) wrote the label `message` where the label is `Message`, which matches nothing in Cypher.

| file | what |
|---|---|
| `statements.jsonl` | every reply, verbatim, with the hash of its prompt |
| `usage.jsonl` | tokens, stop reason, and cost of each call |
| `results.humemdb.jsonl`, `results.neo4j.jsonl` | what the two databases did with the replies |
| `score.json`, `score.md` | the verdicts, by task and by group |
