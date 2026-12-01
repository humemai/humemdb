# Agent memory tasks (first draft)

100 tasks that an agent does with its memory, each with a schema, a plain-language request, and the expected rows or end state. They are meant to measure the release bar of [#226](https://github.com/humemai/humemdb/issues/226): at least 80% right on the first try through the installed package. **This is a draft, not frozen, and nothing has been scored.** No model was asked to write statements, and HumemDB was not run.

## Files

| file | what it holds |
|---|---|
| `schema.json`, `fixtures.json` | four mapped schemas (SQL tables and the property graph over them) and their data |
| `tasks.jsonl` | `id`, `schema`, `op`, `task`: all a prompt may use |
| `answers.jsonl` | expected rows or change, reference SQL and Cypher, ability, search kind, and the source each task is modelled on |
| `prompt.py` | renders the prompt of a task from `schema.json` and `tasks.jsonl` only |
| `validate.py` | checks the set on SQLite (standard library only) |
| `run_neo4j.py` | checks the reference Cypher on Neo4j, and runs model-written Cypher there; it wipes that database |
| `score.py`, `common.py` | the verdicts and the comparison rules |

```
uv run --no-project python bench/agent-tasks/validate.py
uv run --no-project python bench/agent-tasks/prompt.py --task K01
```

The `agent-tasks` workflow runs both checks and the reference Cypher on Neo4j 2026.10.2.

| schema | modelled on |
|---|---|
| `knowledge` | the [MCP memory server](https://github.com/modelcontextprotocol/servers/tree/main/src/memory): entities, observations, typed relations |
| `facts` | [Graphiti](https://github.com/getzep/graphiti): episodes, entities, facts with `valid_at` and `invalid_at` |
| `chat` | [LongMemEval](https://arxiv.org/abs/2410.10813), [LoCoMo](https://arxiv.org/abs/2402.17753), and [Letta](https://github.com/letta-ai/letta) conversation search: users, sessions, messages |
| `store` | [Mem0](https://github.com/mem0ai/mem0) memories with history, and Letta core memory blocks |

## Mix, and why

| split | tasks | basis |
|---|---|---|
| reads / writes | 65 / 35 | In #226, 143 of 417 framework statements (34.3%) write. The tool lists below write more often (27 of 41 operations), but they count operations, not calls, and the two question benchmarks only read |
| reads by ability | extraction 19, multi-session 16, temporal 17, update 9, abstention 4 | LongMemEval's 500 questions: single-session 150, multi-session 121, temporal 127, knowledge update 72, abstention 30, scaled to 65 (largest remainders) |
| writes by kind | add 12, update 12, delete 11 | the 27 write operations below fall 9, 9, and 9 |
| reads that search | 28 of 65 | 6 of the 14 read operations below search |
| search by kind | text 14, vector 11, both 3 | judgement: the MCP server matches text, Letta archival search is by meaning, and Graphiti and Letta conversation search use both. No source gives a ratio |
| schemas | 25 each | judgement |

LoCoMo was used for the kinds of question (multi-hop and temporal), not for a ratio: its released file has 1,986 questions, and its categories do not cover updates or writes.

### Operations counted

| source (version read) | writes | reads |
|---|---|---|
| MCP memory server (`b502fd9`) | `create_entities`, `create_relations`, `add_observations`, `delete_entities`, `delete_observations`, `delete_relations` | `read_graph`, `search_nodes`*, `open_nodes` |
| Mem0 `Memory` class (`cae3d8c`) | `add`, `update`, `delete`, `delete_all`, `reset` | `get`, `get_all`, `search`*, `history` |
| Graphiti MCP server (`48e0c33`), without `get_status` | `add_memory`, `add_triplet`, `summarize_saga`, `build_communities`, `delete_entity_edge`, `delete_episode`, `clear_graph` | `search_nodes`*, `search_memory_facts`*, `get_entity_edge`, `get_episodes`, `get_episode_entities` |
| Letta base tools (release `0.16.8`), without `send_message` and `memory_finish_edits` | `memory`, `archival_memory_insert`, `core_memory_append`, `core_memory_replace`, `rethink_memory`, `memory_replace`, `memory_insert`, `memory_apply_patch`, `memory_rethink` | `conversation_search`*, `archival_memory_search`* |

`*` searches. Add: `create_*`, `add*`, `*_insert`, `core_memory_append`. Delete: `delete*`, `clear_graph`, `reset`. The rest of the writes are updates.

### How far to trust the sources

Read on 2026-12-01. Stars show attention, not quality, and citation counts were not checked.

| source | evidence | caution |
|---|---|---|
| LongMemEval | ICLR 2025; code and data MIT, about 1,300 stars | questions over chats, no database statements |
| LoCoMo | ACL 2024; about 1,300 stars | CC BY-NC 4.0; last push 2024-08; the paper's first version counts 7,512 questions, the released file 1,986 |
| MCP memory server | reference server of the protocol's organisation | the stars are for the whole servers repository; a demonstration of a design, not usage data |
| Graphiti, Mem0 | about 33,000 and 70,000 stars, released in the last three months | vendor projects |
| Letta | about 25,600 stars | the default branch no longer holds the tool source; last release 2026-05; several tools overlap, which inflates its write count |
| Cognee (about 33,800 stars) | looked at, not counted | its calls (`add`, `cognify`, `search`) are pipeline steps more than memory operations |

All task text and data were written for this set. No benchmark question, dialogue, or tool description was copied.

## How the set was chosen

I (a Claude model) did not read HumemDB's compiler, its refused list, its conformance statements, its agent Cypher corpus, or its Cypher and limits pages while choosing tasks. The choice was not fully blind: I had read #226, including its table of missing features, and the opening of the repository README, and I took the Neo4j image digest from the conformance workflow. Tasks were not added or removed to suit what HumemDB does.

## Protocol for the statements

The statements are written later, by agents that see only the schema and the task.

- **Input:** the output of `prompt.py` for one task, unchanged. No HumemDB documentation, examples, database access, tools, repository, instruction files, agent memory, or other tasks. (#226 proposed also giving the published docs. This protocol leaves them out.)
- **Model:** `claude-sonnet-5-5` at high effort. Another model may be reported beside it but does not decide the bar.
- **Attempts:** one per task per run, in a fresh context. No retry, follow-up, error message, or hint. A call may be repeated only when the service returned no reply, before anything is scored, and the report says so.
- **Runs:** three, all written before any is scored. All are reported and none is dropped. The median decides.
- **Timing:** the code under test is fixed first. Replies that were used to change HumemDB are spent: the next gate run needs new ones.

A command that should give this isolation, run from an empty directory. **It has not been run.** Before the first gate run, check that the context holds nothing but these two prompts.

```
env -u ANTHROPIC_API_KEY claude -p --safe-mode --tools "" --strict-mcp-config --no-session-persistence \
  --model claude-sonnet-5-5 --effort high --system-prompt "You write database statements." < prompt.txt
```

## Scoring

```
uv run --no-project python prompt.py --out prompts.jsonl
# write statements.jsonl as above, then:
NEO4J_PASSWORD=... uv run --no-project --with neo4j==6.4.1 python run_neo4j.py --statements statements.jsonl --out results.neo4j.jsonl
# produce results.humemdb.jsonl (see below), then:
uv run --no-project python score.py --statements statements.jsonl --humemdb results.humemdb.jsonl \
  --neo4j results.neo4j.jsonl --out score.json --md score.md
```

| input | one JSON line per task and run |
|---|---|
| `statements.jsonl` | `task_id`, `run`, `model`, `prompt_sha256`, `response` (the reply, verbatim) |
| `results.humemdb.jsonl`, `results.neo4j.jsonl` | `task_id`, `run`, `status` (`ok` or `error`), then `rows` (read), `state` (write: `{table: [{column: value}]}` for every table of the schema), or `error` |

`score.json` holds the set digest, the models, each run's pass count, share, verdict per task, and counts by operation, ability, search kind, schema, and language, the median share, the task gate (`met`, `not met`, or `not evaluated` unless all three runs of the named model are complete), and every divergence. `--md` writes the same as tables.

| verdict | meaning | passes |
|---|---|---|
| `pass` | HumemDB gives the expected rows or end state, and for Cypher so does Neo4j with the same statements | yes |
| `wrong` | the statement is wrong: HumemDB differs from the expected result (for Cypher, Neo4j agrees with HumemDB) | no |
| `divergence` | Cypher: HumemDB answered without an error and differs from Neo4j. Any one is a candidate silent wrong answer, the second condition of #226 | no |
| `neo4j_error` | Cypher: HumemDB answered, Neo4j refused the statement, so there is no reference. Read these by hand | no |
| `refused` | HumemDB raised an error | no |
| `invalid_reply` | the reply is not the JSON asked for (one code fence around it is allowed) | no |
| `missing` | no reply for the task in this run | no |

Comparison: columns by position (names are ignored), rows in order only where the task asks for an order, numbers within 0.000001, datetimes as UTC instants (`Z` and `+00:00` are the same), a string never equal to a number, and nothing equal to null but null. A write is judged by the whole end state of the schema's tables: an extra node, relationship, property, or changed row fails it. All statements of a reply run in one transaction on a fresh copy of the data.

**Not written yet:** the program that produces `results.humemdb.jsonl`. For each task and run it must create a new file with the schema, data, mapping, and search indexes, run the reply through the installed Python package in one transaction, and write the rows or the table contents (vectors as lists of floats). Before the set is frozen, the schema text in `prompt.py` must also show how HumemDB names its vector and full-text indexes in SQL, if that differs from what it shows now.

## Checks against ambiguity

`validate.py` fails unless the reference SQL gives the hand-written expected result (also with SQLite's unordered scans reversed), every read expects at least one row with a value a wrong name could not produce, every write changes the data and leaves no dangling relationship, each searched word matches the same rows as a word and as a substring, and each vector search has clear gaps between neighbours on unit vectors, so cosine and Euclidean order agree. CI also requires the reference Cypher to give the same results on Neo4j. These checks do not prove that a sentence has one reading. That still needs a human or a second reader.

## Limits

- Small hand-written data (tens of rows) and 4-dimensional vectors. Nothing about scale, speed, ranking quality, or extracting memories from text.
- The tasks name relations, ids, columns, and times. A real agent starts from vaguer words, so a score here is likely higher than in use.
- Writes give every id and time, so generated ids and the current time are not tested. No task creates a new label, relationship type, or property.
- Every relationship is its own table. No relationship is a foreign key column.
- No task depends on full-text ranking, since SQLite and Neo4j score text differently.
- Abstention is only a shape here (a zero or null beside a real value), because an empty answer would also pass with a wrong name.
- The tasks and reference statements were written by a Claude model, and the model of the protocol is also Claude.
