# Pre-registration: the first model-written statements (2026-12-03)

Written before any model was asked. It follows the protocol in [README.md](README.md#protocol-for-the-statements) and fixes the numbers it leaves open. Issue: [#226](https://github.com/humemai/humemdb/issues/226).

## Question

How many of the 100 tasks does a small model get right on the first try, when it sees only the HumemDB documentation, the schema, and the task? "Right" is `pass` in the verdict table of the README: HumemDB gives the expected rows or end state, and for Cypher so does Neo4j with the same statements.

## What is fixed

| item | value |
|---|---|
| the 100 prompts | the output of `prompt.py` at the pin in `docs_pin.json`, commit `d8713d5fafb61b53eb89258e98d328f88edd6dd3` (the code under test). Task set digest `79c7963552ca725ad2c8566db88c8f187cacb0dd410b31ae2abe82e6a75e1fc7`; digest of the 100 prompt hashes (sha-256 of `task_id:prompt_sha256` lines in task order) `25473be13f49a6609b174068395e414284f0b47daa1b74506c7b3abb8c820f80`; 7,401,010 characters in all |
| context | one user message, the prompt unchanged: no system prompt, tool, example, repository, or other task |
| model | `claude-haiku-5-5`, the model's defaults (adaptive thinking, effort `medium`, no sampling parameter), `max_tokens` 16,000 |
| attempts | one per task per run, in a fresh context, no retry, follow-up, or hint. A call is repeated only by the client's own retry when the service returned no reply, and the report says if it happened |
| runs | three, all asked before any is scored; all are reported, none is dropped; the median decides |
| scoring | `run_humemdb.py` on a wheel built from the same commit, `run_neo4j.py` on the pinned Neo4j 2026.10.2 image for every Cypher reply, and `score.py`, unchanged. The reference run of the same wheel gives 100 of 100 (`reference_table.py`) |
| second model | `claude-sonnet-5-5` is asked afterwards, for one run, only if the Haiku result shows what Sonnet would add (for example, that the failures are mistakes in the statements and not refusals of what the package does not build) and the total stays under 8 USD |

## Cost

The prices are those of the Anthropic price list as cached on 2026-11-03: Haiku 5.5 at 0.10 USD per million input tokens and 0.50 per million output tokens (prompts up to 100,000 tokens).

| part | estimate |
|---|---|
| input of one run | 7.40 million characters at 3.5 characters per token, 2.11 million tokens, 0.21 USD |
| output of one run | 100 replies of about 3,000 tokens each (thinking counts), 0.30 million tokens, 0.15 USD |
| one run | 0.36 USD |
| three runs | 1.1 USD |

The run stops asking once the cost, counted from the token counts the service returns, passes 25 percent over the estimate (0.45 USD per run, 1.35 USD for the three). The whole of this work, Sonnet included, stays under 8 USD, and the real figure is reported.

## How the result is reported

On [#226](https://github.com/humemai/humemdb/issues/226) as a small table: the model, the tasks right on the first try out of 100 (all three runs and the median), the errors by verdict, the cost in USD, and the date. The statements, the token counts, and the scores of every run are kept in `results/2026-12-03/` (the prompts are not, since `prompt.py` renders them from the pin; their hashes are in the statements files).
