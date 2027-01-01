# Agent memory tasks

100 tasks that an agent does with its memory, each with a schema, a plain-language request, and the expected rows or end state. They are meant to measure the release bar of [#226](https://github.com/humemai/humemdb/issues/226): at least 80% right on the first try through the installed package. The last run, for 0.7.0, met the bar: [its results](gate/2026-12-26-7909ff8f/README.md). CI runs only the reference statements, to test the runner. That run was on an [earlier version of the set](#versions-of-the-set).

## Versions of the set

Scores of one version are not comparable with scores of another. A result record names its set digest, and the records in `gate/`, `heldout/results/`, and `sql-forms-480/` stay as they were scored.

| version | how the graph is declared |
|---|---|
| first | `CREATE PROPERTY GRAPH` over SQL tables without foreign keys. HumemDB removed that statement after 0.11.0 ([#1333](https://github.com/humemai/humemdb/issues/1333)); every gate run up to 0.7.0 used this version |
| second (2027-01-01, [#1345](https://github.com/humemai/humemdb/issues/1345)) | `CREATE NODE TABLE` for each label; a join table with two foreign keys for a relationship without properties; `CREATE REL TABLE` for one with properties ([tables as a graph](../../docs/mapping.md)) |

The questions, the expected results, the data, and the reference Cypher are unchanged. What changed:

- Two SQL tables have the name of their label, since a label is the table's name: `user_account` is `User`, and `history_entry` is `HistoryEntry`. The others differ from their label or type in case only, which SQL ignores.
- Foreign keys are enforced, so a reply must delete a relationship before its nodes, or defer the check. The reference SQL of K23, C24, and M23 now starts with `PRAGMA defer_foreign_keys = ON`. Nothing else in the reference statements changed but the two table names.
- `fact` and `relates_to` have the column `humemdb_id`, which HumemDB adds, and the key they had is now `UNIQUE`.
- The schema text of the prompt says all of this, so every prompt differs. The documentation pin (`docs_pin.json`) is unchanged and predates these statements: the next gate run sets a new one, as every gate run does.

## Files

| file | what it holds |
|---|---|
| `schema.json`, `fixtures.json` | four schemas (SQL tables and the graph over them) and their data |
| `tasks.jsonl` | `id`, `schema`, `op`, `task`: with the schema and the documentation, all a prompt may use |
| `answers.jsonl` | expected rows or change, reference SQL and Cypher, ability, search kind, and the source each task is modelled on |
| `docs_pin.json` | the commit and the documentation pages that go into every prompt |
| `prompt.py` | renders the prompt of a task from the pinned pages, `schema.json`, and `tasks.jsonl` only |
| `validate.py` | checks the set on SQLite (standard library only) |
| `run_humemdb.py` | runs model-written statements through the installed HumemDB package |
| `ask_model.py` | asks a model for the statements, one first try per task, and counts the cost; the first run is [pre-registered](preregistration-2026-12-03.md) |
| `make_heldout.py`, `heldout/` | the held-out set, written by a model that saw neither the code nor the first 100 tasks; use it with `AGENT_TASKS_SET=heldout` ([how it was made](heldout/README.md), [pre-registration](heldout/preregistration.md)) |
| `gate.sh`, `estimate.py` | the tasks gate in one command (`gate.sh WHEEL COMMIT OUTDIR`: Sonnet 5.5 at high effort, cached documentation, the prose rule, three runs on both sets, the checkers) and the cost estimate it takes its limits from; the pre-registrations of the runs on `4fbd1c1` ([0.2.0.dev0](preregistration-gate-0.2.0.dev0.md)) and `34595a3` ([0.2.0](preregistration-gate-0.2.0.md)), `458090f` ([0.3.0](preregistration-gate-0.3.0.md), results in `gate/2026-12-14-458090f/`, tables by `gate_report.py`), and `7909ff8f` ([0.7.0](preregistration-gate-0.7.0.md), results in `gate/2026-12-26-7909ff8f/`) |
| `sql-forms-480/` | the measurement of #480: which SQL form for a vector index (pgvector `<=>`, `vector_distance` in `ORDER BY`, vec1's table-valued) agents write correctly, with its pre-registration, kit, scorer, and results |
| `run_neo4j.py` | checks the reference Cypher on Neo4j, and runs model-written Cypher there; it wipes that database |
| `score.py`, `common.py` | the verdicts and the comparison rules |

```
uv run --no-project python bench/agent-tasks/validate.py
uv run --no-project python bench/agent-tasks/prompt.py --task K01
```

Both read the pinned documentation from git, so a shallow clone needs `git fetch --depth=1 origin <commit of docs_pin.json>` first. The `agent-tasks` workflow runs both checks and the reference Cypher on Neo4j 2026.10.2. The `ci` workflow runs `run_humemdb.py` on the wheel it builds, with the reference SQL and the reference Cypher as the replies.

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

A second Claude session read all 100 tasks once for ambiguity on 2026-12-02, with their reference answers and data. It had read HumemDB's documentation and parts of its compiler and Python binding to write the runner, so it was independent of the author but not blind to HumemDB. It changed no task, answer, or row of data. It changed the shared text of the prompt where a task could be answered in two ways, or only in a way the package does not accept:

| in the prompt | before | now |
|---|---|---|
| how an SQL table stores a vector | not said (`VECTOR(4)`) | `BLOB (vector)`: 32-bit floats, written with `vector_from_json('[...]')` |
| SQL parameters | `:name`, with an object, which the package refuses | `?`, with a list |
| which database answers | "an embedded database" | HumemDB, through its Python package |

## Protocol for the statements

The statements are written later, by agents that see only the HumemDB documentation, the schema, and the task.

- **Input:** the output of `prompt.py` for one task, unchanged: the documentation pages below, the schema, and the task. No other documentation or examples, no database access, tools, repository, instruction files, agent memory, or other tasks. Giving the documentation was decided on 2026-12-01 ([#226](https://github.com/humemai/humemdb/issues/226)), as a real agent would have it.
- **Model:** `claude-sonnet-5-5` at high effort. Another model may be reported beside it but does not decide the bar.
- **Attempts:** one per task per run, in a fresh context. No retry, follow-up, error message, or hint. A call may be repeated only when the service returned no reply, before anything is scored, and the report says so.
- **Runs:** three, all written before any is scored. All are reported and none is dropped. The median decides.
- **Timing:** the code under test is fixed first, and `docs_pin.json` then names that same commit, so that the pages describe the code that answers. Replies that were used to change HumemDB or its documentation are spent: the next gate run needs new ones.

### Replies

Until 2026-12-03 a reply had to be the JSON object and nothing else, with at most one code fence around it; anything else was an `invalid_reply`. That rule produced the first Sonnet result of the [held-out set](heldout/results/2026-12-03/claude-sonnet-5-5/README.md): 55 of 98 as pre-registered, since 43 replies had a paragraph before the object, and 98 of 98 when the object was taken out afterwards. That second figure is an analysis chosen after the first and stays labelled as one.

**From the next pre-registration on**, the reply may carry prose around one JSON object, and the checker takes the first top-level JSON object of the reply, as an agent framework does with model output. A run opts in by setting `AGENT_TASKS_PROSE=1` for `run_humemdb.py`, `run_neo4j.py`, and `score.py` and saying so in its pre-registration; without it nothing changes, so no earlier result is scored again by this rule. A reply with no object, or whose object is not the JSON asked for, is still an `invalid_reply`. The set digest of both sets changed on this date, since `score.py` is part of it.

### The documentation in the prompt

The sources of every page of the documentation site (the `nav` of `mkdocs.yml`), whole and unchanged, in the order of the site, at the commit in [`docs_pin.json`](docs_pin.json) (today `7909ff8ff1d0c7d8a6640b30848af9a391169a05`):

`docs/index.md`, `docs/install.md`, `docs/quickstart-python.md`, `docs/quickstart-rust.md`, `docs/data-models.md`, `docs/mapping.md`, `docs/cypher.md`, `docs/dates.md`, `docs/transactions.md`, and `docs/limits.md`.

Nothing that a page links to goes in: no research note, support matrix, or source file. `validate.py` fails if the list differs from the site's pages at that commit. A new pin changes every prompt and the set digest.

The schema text names each search index as the Cypher search procedures take it. It gives no SQL table name for an index, since the reference SQL needs none. The prompt's conventions name `vec1_cos_distance` and `vec1_from_json`, and the pinned pages describe searching from SQL too (`docs/data-models.md`, `docs/cypher.md`).

A command that should give this isolation, run from an empty directory. **It has not been run.** Before the first gate run, check that the context holds nothing but these two prompts.

```
env -u ANTHROPIC_API_KEY claude -p --safe-mode --tools "" --strict-mcp-config --no-session-persistence \
  --model claude-sonnet-5-5 --effort high --system-prompt "You write database statements." < prompt.txt
```

## What the reference statements give today

The reference SQL and Cypher of the 100 tasks, run through the wheel of `main` by `run_humemdb.py` (run 1 of the reference replies). "Gives a result" means HumemDB did not refuse. This is a ceiling: a model's first try can only be worse. `reference_table.py` writes the table, so no number here is typed ([#226](https://github.com/humemai/humemdb/issues/226)).

<!-- reference-table:begin -->
| statements | give a result | right | what the others stop on |
|---|---:|---:|---|
| SQL | 100 of 100 | 100 of 100 | nothing |
| Cypher | 100 of 100 | 100 of 100 | nothing |
<!-- reference-table:end -->

## Scoring

```
uv run --no-project python prompt.py --out prompts.jsonl
# write statements.jsonl as above, then:
uv run --no-project --with <humemdb wheel> python run_humemdb.py --statements statements.jsonl --out results.humemdb.jsonl
NEO4J_PASSWORD=... uv run --no-project --with neo4j==6.4.1 python run_neo4j.py --statements statements.jsonl --out results.neo4j.jsonl
uv run --no-project python score.py --statements statements.jsonl --humemdb results.humemdb.jsonl \
  --neo4j results.neo4j.jsonl --out score.json --md score.md
```

| input | one JSON line per task and run |
|---|---|
| `statements.jsonl` | `task_id`, `run`, `model`, `prompt_sha256`, `response` (the reply, verbatim) |
| `results.humemdb.jsonl`, `results.neo4j.jsonl` | `task_id`, `run`, `status` (`ok` or `error`), then `rows` (read), `state` (write: `{table: [{column: value}]}` for every table of the schema), or `error`. HumemDB's lines also hold `humemdb_version`, `setup_gaps`, `error_type`, and the Cypher `notices` |

`score.json` holds the set digest, the models, each run's pass count, share, verdict per task, and counts by operation, ability, search kind, schema, and language, the HumemDB version and set-up gaps, the median share, the task gate (`met`, `not met`, or `not evaluated` unless all three runs of the named model are complete), and every divergence. `--md` writes the same as tables.

| verdict | meaning | passes |
|---|---|---|
| `pass` | HumemDB gives the expected rows or end state, and for Cypher so does Neo4j with the same statements | yes |
| `wrong` | the statement is wrong: HumemDB differs from the expected result (for Cypher, Neo4j agrees with HumemDB) | no |
| `divergence` | Cypher: HumemDB answered without an error and differs from Neo4j. Any one is a candidate silent wrong answer, the second condition of #226 | no |
| `neo4j_error` | Cypher: HumemDB answered, Neo4j refused the statement, so there is no reference. Read these by hand | no |
| `refused` | HumemDB raised an error, crashed, or gave no result within 60 seconds | no |
| `invalid_reply` | the reply is not the JSON asked for (one code fence around it is allowed) | no |
| `missing` | no reply for the task in this run | no |

Comparison: columns by position (names are ignored), rows in order only where the task asks for an order, numbers within 0.000001, datetimes as UTC instants (`Z` and `+00:00` are the same), a string never equal to a number, and nothing equal to null but null. A write is judged by the whole end state of the schema's tables: an extra node, relationship, property, or changed row fails it. All statements of a reply run in one transaction on a fresh copy of the data.

### The HumemDB runner

`run_humemdb.py` gives each task and run a new file in a process of its own and runs the reply through the installed package in one transaction. It reads `schema.json`, `fixtures.json`, `tasks.jsonl`, and the statements, never the answers, and it judges nothing. The file holds:

| part | how |
|---|---|
| tables and data | as the prompt lists them. Each node table is declared with `CREATE NODE TABLE` (`id STRING` as its key, `TIMESTAMPTZ` for a datetime, `BLOB` for a vector), and the data is loaded with SQL |
| relationships | a table without properties is `CREATE TABLE` with `src` and `dst` as foreign keys and `PRIMARY KEY (src, dst)`, from which HumemDB infers the type. `fact` and `relates_to` are declared with `CREATE REL TABLE` and get a unique index on the key that the prompt shows (`common.relationship_key`) |
| datetime checks | the index that HumemDB asks for before it compares a datetime column ([Dates and datetimes](../../docs/dates.md)), created in advance for every such property |
| search indexes | HumemDB's `CREATE FULLTEXT INDEX` and `CREATE VECTOR INDEX` |

In CI the reference statements stand in for the replies. Every reference SQL statement must give the expected result. The 14 vector searches order by HumemDB's own `vector_distance(column, vector_from_json('[...]'), 'cosine')`, which `validate.py` also defines for SQLite. While no reference Cypher write gives the expected state, which is so until writes are built, every one must be refused with `NotSupportedError`. These checks test the runner. They are not a score.

### What HumemDB cannot set up today

Nothing. The runner records a refused command in `setup_gaps`, and the statements run without it, so a score would count a refusal as a failure. Until [#238](https://github.com/humemai/humemdb/issues/238) was built, HumemDB refused all 7 search indexes (4 full-text, 3 vector) of the four schemas, since every `id` here is text. It now creates them, with a key table beside each. `validate.py --check-results` fails when any result has a set-up gap, so a regression shows in CI.

A change to the runner changes the set digest but no prompt, and a report after such a change names both digests.

`compare_results.py BEFORE.jsonl AFTER.jsonl` lists the cases that went from wrong or refused to right (or back) between two runs of the runner on the same statements, as JSON. Both runs must be of the same version of the task set: the table names differ between versions, so compare older results from a checkout of their own time.

## Checks against ambiguity

`validate.py` fails unless the reference SQL gives the hand-written expected result (also with SQLite's unordered scans reversed), every read expects at least one row with a value a wrong name could not produce, every write changes the data and leaves no dangling relationship, each searched word matches the same rows as a word and as a substring, and each vector search has clear gaps between neighbours on unit vectors, so cosine and Euclidean order agree. CI also requires the reference Cypher to give the same results on Neo4j. These checks do not prove that a sentence has one reading. A second reader has read every task once ([above](#how-the-set-was-chosen)); no human has.

## Limits

- Small hand-written data (tens of rows) and 4-dimensional vectors. Nothing about scale, speed, ranking quality, or extracting memories from text.
- The tasks name relations, ids, columns, and times. A real agent starts from vaguer words, so a score here is likely higher than in use.
- Writes give every id and time, so generated ids and the current time are not tested. No task creates a new label, relationship type, or property.
- Every relationship is its own table. No relationship is a foreign key column of a node table.
- No task depends on full-text ranking, since SQLite and Neo4j score text differently.
- Abstention is only a shape here (a zero or null beside a real value), because an empty answer would also pass with a wrong name.
- The tasks and reference statements were written by a Claude model, and the model of the protocol is also Claude.
