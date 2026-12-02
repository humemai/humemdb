# Held-out set, `claude-sonnet-5-5` at high effort, one run, 2026-12-03

The run that [the pre-registration](../../../preregistration-sonnet.md) fixed: one first try per task, the prompts unchanged (the shared documentation sent as a cached first block), the pin at `9f9f2b9`, scored by `run_humemdb.py`, `run_neo4j.py`, and `score.py` unchanged.

| scoring | right first try | other verdicts |
|---|---:|---|
| **as pre-registered** (the reply must be the JSON object, with at most one code fence around it) | 55 of 98 | invalid_reply 43 |
| after the fact, not pre-registered: the JSON object taken out of the reply wherever it stands (`statements.lenient.jsonl`) | 98 of 98 | none |

In 43 of the 98 replies the model wrote a paragraph about its choice before the JSON object, although the prompt says "Reply with one JSON object and nothing else". The README's rule counts such a reply as `invalid_reply`, so the pre-registered result is the first row. The second row takes the object out of each reply by the first `{"language"` and runs the same checkers on it: the statements of all 98 replies give the expected result, including HF16 and HF17, which Haiku missed in every run, and no model was asked again. The second row is an analysis made after seeing the first, and the extraction rule was chosen then.

Cost: 0.73 USD (the estimate was 2.0 USD, the limit 2.5): 82,340 uncached input tokens, none written to the cache (the prefix was already cached) and 2,879,240 read from it, 27,591 output tokens (282 a reply, against 1,500 estimated). Divergences from Neo4j: 0. All replies ended with `end_turn`.

| file | what |
|---|---|
| `statements.jsonl`, `usage.jsonl` | every reply, verbatim, and the tokens and cost of each call |
| `results.humemdb.jsonl`, `results.neo4j.jsonl`, `score.json`, `score.md` | what the two databases did, and the verdicts as pre-registered |
| `statements.lenient.jsonl` and the files with `lenient` in the name | the same replies with the JSON object taken out, and their results and scores |
