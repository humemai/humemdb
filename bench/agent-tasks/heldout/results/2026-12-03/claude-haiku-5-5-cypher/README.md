# Held-out set, Cypher asked for, `claude-haiku-5-5`, 2026-12-03

The three runs that [the pre-registration](../../../preregistration-cypher.md) fixed: the held-out set, the prompt with the one sentence "Write either SQL (SQLite's dialect) or Cypher." changed to "Write Cypher.", the prose rule of the [README](../../../../README.md#replies) (`AGENT_TASKS_PROSE=1`), the pin at `b499ec95f`.

| run | right first try | other verdicts |
|---|---:|---|
| 1 | 96 of 98 | wrong 2 |
| 2 | 91 of 98 | refused 4, wrong 3 |
| 3 | 95 of 98 | refused 1, wrong 2 |

Median of the three runs: 95 of 98. Divergences from Neo4j: 0. Replies in each language, although the prompt asked for Cypher: run 1: 76 Cypher, 22 SQL; run 2: 86 Cypher, 12 SQL; run 3: 81 Cypher, 17 SQL. Cost: 0.23 USD for the three runs (247,020 uncached input tokens, 29,365 written to and 8,603,945 read from the cache, 235,854 output tokens; the estimate was 0.24 USD).

What failed, over the three runs:

| task | runs | verdict | what happened |
|---|---|---|---|
| HF16, HF17 | 1, 2, 3 | wrong | the `source` column of a new episode left out, as in every earlier run |
| HK03 | 2 | wrong | the labels written in lower case (`entity`, `observation`), which match nothing |
| HM17, HM18, HC20 | 2 | refused | the 4-number vector passed as the text `"[0.0, 0.6, 0.8, 0.0]"` to a property that is a list |
| HC15 | 2 | refused | a datetime property compared with a text parameter |
| HC21 | 3 | refused | a datetime property written from a text parameter |

The five refusals are of one kind: a list or a datetime given as text, which a JSON reply cannot carry as such. The refusal named a fix that a JSON reply could not use, for the list ("takes a list ...") and for the datetime ("pass a datetime parameter value").

| file | what |
|---|---|
| `statements.jsonl`, `usage.jsonl` | every reply, verbatim, and the tokens and cost of each call |
| `results.humemdb.jsonl`, `results.neo4j.jsonl`, `score.json`, `score.md` | what the two databases did, and the verdicts (scored with `AGENT_TASKS_PROSE=1` and `AGENT_TASKS_LANGUAGE=cypher`) |
