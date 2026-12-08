# What agents send: a Cypher corpus

Research note, 2026-11-30, for issue [#39](https://github.com/humemai/humemdb/issues/39). HumemDB will be used mostly by agents, so its Cypher has to work on what agent frameworks and coding agents really send. This folder holds that corpus, the answers Neo4j gives on small fixtures, and a classification against the design decided on 2026-11-30 ([state of the research](../../../README.md)). Nothing is decided here.

## Answer

- The corpus has 468 statements: 417 that 9 framework sources send to Neo4j at pinned releases, 10 few-shot examples from 1 source of prompts and tutorials, and 41 that I wrote as a coding agent would for typical memory tasks.
- Against the decided design (a mapping over existing tables, standard openCypher, search as `CALL` procedures with Neo4j's names, refusals that name the fix, writes later), version 0 runs 131 of 417 framework statements (31%), 156 work later, and 130 never work as sent. Of the agent-written ones, 19 of 41 run in version 0.
- A large share writes: 143 of 417 framework statements (34%) contain a write clause. With the version 0 writes of the decision on writes counted, version 0 runs 173 of 417.
- The refusals come from a few Neo4j features: `ext.schema` (58), `read.call` (38), `ext.element_id` (20), `ext.apoc_function` (11), `ext.in_transactions` (11). Each refusal can name a fix, listed below.
- To build first, by statements made expressible: `write.delete` (176), then `call.search` (193), then `read.match.unlabeled_free` (207), then `write.detach_delete` (221), then `write.set.property` (235). The count after each step is the total of statements that run, version 0 included.
- Neo4j 2026.10.2 (community) ran all 468 statements over the fixtures: 441 without error, 248 of them with at least one row. The answers are in `results/neo4j.jsonl`.

## Sources

One row per source. Statements are the complete ones, after the branches for other databases and the fragments of larger strings are left out. All 10 licences allow keeping the statements here, with the notice in `NOTICE`.

| source | release | licence | statements | v0 | later | never | Neo4j ran ok |
|---|---|---|---|---|---|---|---|
| [getzep/graphiti](https://github.com/getzep/graphiti/tree/b22ae9eb76e7caeb285396f1838c85ef1c35494e) | `v0.32.1` | Apache-2.0 | 118 | 47 | 22 | 49 | 111 |
| [langchain-ai/langchain](https://github.com/langchain-ai/langchain/tree/58c7414e10a00bb33f45ad5d1965ed44b3b4f0df) | `langchain==0.3.0` | MIT | 10 | 8 | 1 | 1 | 10 |
| [langchain-ai/langchain-neo4j](https://github.com/langchain-ai/langchain-neo4j/tree/664226bd558d8cbe7514c01a5709362f64684dd0) | `libs/neo4j/v0.11.0` | MIT | 10 | 0 | 1 | 9 | 6 |
| [mem0ai/mem0](https://github.com/mem0ai/mem0/tree/144627c4ce5bc4db6acac17cbd158065f2b27a8d) | `v1.0.11` | Apache-2.0 | 13 | 1 | 3 | 9 | 12 |
| [microsoft/graphrag](https://github.com/microsoft/graphrag/tree/fdb7e3835badc483f50605db476d8636aeea7156) | `v2.7.0` | MIT | 7 | 0 | 5 | 2 | 6 |
| [neo4j-contrib/mcp-neo4j](https://github.com/neo4j-contrib/mcp-neo4j/tree/d477c092e6184f34c5f87271063b96813f2746dd) | `mcp-neo4j-memory-v0.4.5` | MIT | 10 | 2 | 6 | 2 | 10 |
| [neo4j-labs/agent-memory](https://github.com/neo4j-labs/agent-memory/tree/4866fdc917f61899efcfd7fdebe459cbc2a02450) | `python-v0.7.0` | Apache-2.0 | 142 | 49 | 71 | 22 | 140 |
| [neo4j/neo4j-graphrag-python](https://github.com/neo4j/neo4j-graphrag-python/tree/edbdf09f14f678b5c3c63b2accf46e9d27f52af6) | `1.24.0` | Apache-2.0 | 15 | 0 | 4 | 11 | 8 |
| [run-llama/llama_index](https://github.com/run-llama/llama_index/tree/3aaab93a2e823b9637ce3c6f0611e5e18a4a7a5b) | `v0.14.26` | MIT | 29 | 1 | 9 | 19 | 26 |
| [topoteretes/cognee](https://github.com/topoteretes/cognee/tree/c78a56ff4a705a6f46090a1fe6a3a9737f45e17b) | `v1.6.11` | Apache-2.0 | 73 | 31 | 35 | 7 | 71 |
| agent-written (this note) | | Apache-2.0 | 41 | 19 | 19 | 3 | 41 |

## Features by frequency

Statements of each kind that use a feature. `only` counts the statements for which this feature is the one thing outside version 0, so building it alone makes them work. Matrix ids are from [`cypher-support-matrix.csv`](../../cypher-support-matrix.csv); `ext.*` ids are features the matrix has no row for.

| feature | verdict | framework | prompt | agent | only |
|---|---|---|---|---|---|
| `read.match.node` | v0 | 301 | 9 | 39 | 0 |
| `read.return` | v0 | 299 | 9 | 40 | 0 |
| `read.params` | v0 | 315 | 1 | 24 | 0 |
| `read.match.rel` | v0 | 171 | 10 | 25 | 0 |
| `read.where` | v0 | 179 | 3 | 11 | 0 |
| `read.match.unlabeled` | v0 | 126 | 5 | 12 | 0 |
| `read.order` | v0 | 100 | 2 | 20 | 0 |
| `read.with` | v0 | 95 | 3 | 4 | 0 |
| `read.aggregation` | v0 | 74 | 5 | 7 | 0 |
| `write.set.property` | later | 77 | 0 | 5 | 14 |
| `read.functions.graph` | v0 | 64 | 1 | 2 | 0 |
| `read.unwind` | v0 | 62 | 0 | 1 | 0 |
| `ext.schema` | never | 58 | 0 | 0 | 57 |
| `read.map_list` | v0 | 51 | 1 | 1 | 0 |
| `write.create.node` | later | 49 | 0 | 3 | 0 |
| `read.match.untyped_rel` | v0 | 44 | 0 | 1 | 0 |
| `read.temporal` | later | 35 | 0 | 5 | 3 |
| `read.call` | never | 38 | 0 | 1 | 13 |
| `write.merge.rel` | later | 36 | 1 | 2 | 6 |
| `write.merge.node` | later | 34 | 0 | 2 | 1 |
| `read.match.unlabeled_free` | later | 29 | 0 | 2 | 14 |
| `read.match.undirected` | v0 | 27 | 1 | 2 | 0 |
| `read.optional` | v0 | 29 | 0 | 1 | 0 |
| `read.case` | v0 | 24 | 0 | 2 | 0 |
| `write.detach_delete` | later | 23 | 0 | 1 | 10 |
| `call.search` | later | 21 | 0 | 1 | 17 |
| `ext.call_subquery` | later | 22 | 0 | 0 | 1 |
| `ext.element_id` | never | 20 | 0 | 1 | 0 |
| `read.where.string` | v0 | 17 | 2 | 1 | 0 |
| `write.delete` | later | 20 | 0 | 0 | 18 |
| `read.list_comprehension` | later | 15 | 0 | 2 | 2 |
| `write.create.rel` | later | 14 | 0 | 2 | 0 |
| `ext.apoc_function` | never | 11 | 0 | 0 | 0 |
| `ext.in_transactions` | never | 11 | 0 | 0 | 0 |
| `ext.timestamp` | later | 11 | 0 | 0 | 0 |
| `write.set.label` | never | 11 | 0 | 0 | 0 |
| `ext.vector_function` | never | 8 | 0 | 1 | 4 |
| `read.match.comma` | v0 | 3 | 2 | 4 | 0 |
| `write.set.replace` | later | 9 | 0 | 0 | 0 |
| `read.var_length.bounded` | v0 | 7 | 0 | 1 | 0 |

The full list (64 features) is `results/features.csv`.

## Build order

Each step adds the later feature that makes the most further statements expressible. Statements with a refused feature are left out of this count.

| step | add | statements that run |
|---|---|---|
| 0 | version 0 | 158 |
| 1 | `write.delete` | 176 |
| 2 | `call.search` | 193 |
| 3 | `read.match.unlabeled_free` | 207 |
| 4 | `write.detach_delete` | 221 |
| 5 | `write.set.property` | 235 |
| 6 | `write.merge.rel` | 246 |
| 7 | `read.list_comprehension` | 253 |
| 8 | `write.merge.node` | 260 |
| 9 | `read.temporal` | 268 |
| 10 | `write.create.node` | 283 |

## The fixes the refusals name

| fix | statements |
|---|---|
| create indexes and constraints in SQL on the mapped tables | 58 |
| use id(), which is the same opaque id | 21 |
| SET n.embedding = $vector (a write, later) | 19 |
| use CALL db.index.vector.queryNodes, the search procedure | 13 |
| read the mapping through the HumemDB schema API | 12 |
| send the batches from the host, one transaction each | 11 |
| the label is the table: write to the other table | 11 |
| write the expression in Cypher or in the host | 11 |
| write the MERGE or CREATE with the label and type in the text | 9 |
| graph algorithms are out of scope; run them in the host | 2 |
| the label is the table: name it in the query text | 1 |
| read the file in the host and send UNWIND $rows | 1 |

Procedures called, by name:

| procedure | statements |
|---|---|
| `db.index.vector.queryNodes` | 14 |
| `db.create.setNodeVectorProperty` | 12 |
| `db.create.setRelationshipVectorProperty` | 7 |
| `db.index.fulltext.queryNodes` | 6 |
| `apoc.meta.data` | 6 |
| `apoc.merge.relationship` | 5 |
| `apoc.create.addLabels` | 4 |
| `db.indexes` | 1 |
| `db.index.fulltext.queryRelationships` | 1 |
| `apoc.merge.node` | 1 |
| `db.index.vector.queryRelationships` | 1 |
| `apoc.schema.nodes` | 1 |
| `apoc.meta.subGraph` | 1 |
| `apoc.schema.properties.distinct` | 1 |
| `gds.graph.list` | 1 |

## What Neo4j said

Neo4j `neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0` in a container that was removed afterwards, Python driver 6.4.1, APOC core from the image. Every statement ran in its own transaction over its fixture, and the transaction was rolled back. Errors by code:

| error | statements |
|---|---|
| `Neo.ClientError.Statement.SyntaxError` | 19 |
| `Neo.ClientError.Statement.TypeError` | 3 |
| `Neo.ClientError.Procedure.ProcedureCallFailed` | 2 |
| `Neo.ClientError.Procedure.ProcedureNotFound` | 2 |
| `Neo.ClientError.Statement.SemanticError` | 1 |

An error is still an expected answer: a translation must fail where Neo4j fails. Some errors come from my fixtures or parameters and not from the statement; `results/neo4j.jsonl` has the message of each.

## How the corpus was made

1. `fetch.sh` reads the files that hold Cypher at the pinned commits through the GitHub API. Nothing is installed or run. `extract.py` parses them with Python's `ast` (notebooks as JSON) and keeps every string expression that starts with a Cypher clause, with its function and the `if` or `match` branch it sits in.
2. `build.py` drops the branches for other databases (FalkorDB, Neptune, Memgraph, and Relate), fills each f-string field with what the framework puts there for Neo4j with default settings (`concretize.json`), and keeps identical statements once. 35 strings are fragments of larger statements and are kept but not run.
3. `fixtures.cypher` has one small graph per source, with the labels, types, properties, and index names the framework uses. `run.sh` starts Neo4j, and `run_neo4j.py` runs each statement with parameters from `concretize.json` or a default by name.
4. `classify.py` tags features with regular expressions after string literals are removed, as the TCK census does, so it is a census and not a parser. `render.py` writes this page.

Limits: the parameters and fixtures are mine, so many reads return few rows; a framework may send a statement this extraction does not see (built at run time from several strings); the agent-written statements are my own and not a sample of model output; the tags were checked by hand on 12 random statements, where I fixed two mistakes (pattern property maps and schema commands).

## Credibility of the sources

| source | stars | contributors | commits in the 30 days to the run | pinned commit dated |
|---|---|---|---|---|
| getzep/graphiti | 33183 | 66 | 67 | 2026-11-24 |
| langchain-ai/langchain-neo4j | 40 | 20 | 2 | 2026-10-09 |
| mem0ai/mem0 | 69638 | 412 | 9 | 2026-04-06 |
| microsoft/graphrag | 36781 | 51 | 2 | 2025-10-09 |
| neo4j-contrib/mcp-neo4j | 994 | 24 | 0 | 2026-02-23 |
| neo4j-labs/agent-memory | 618 | 18 | 0 | 2026-10-07 |
| neo4j/neo4j-graphrag-python | 1344 | 43 | 41 | 2026-11-10 |
| run-llama/llama_index | 53075 | 2012 | 23 | 2026-11-13 |
| topoteretes/cognee | 33722 | 339 | 100 or more | 2026-11-26 |

Flags: `mcp-neo4j` and `agent-memory` had no commit on the default branch in the last 30 days, and `langchain-neo4j` has 40 stars, so their share of the corpus says more about Neo4j's own style than about wide use. Mem0's graph memory is gone: [v2.0.0](https://github.com/mem0ai/mem0/releases/tag/v2.0.0) (2026-04-16) "replaces graph memory with no external store to manage", so its rows describe what Mem0 sent until then.

## What this changes

1. **`elementId()`.** 20 framework statements use it, and the design refuses it with "use id()". Recommendation: accept `elementId()` as Neo4j's name for the same opaque id, as the decision does for search procedures; it is one function.
2. **Vector similarity in expressions.** 8 framework statements rank with `vector.similarity.cosine()` and 4 use Neo4j's new `SEARCH ... IN (VECTOR INDEX ...)` clause, while 21 call the search procedures. Recommendation: keep the procedures as the one way in, and let the refusal name `db.index.vector.queryNodes`.
3. **Schema commands at start-up.** 58 framework statements create, drop, or list indexes and constraints. Where a framework sends one before its first query, a refusal stops it there (inferred, not checked per framework). Recommendation: decide whether `CREATE ... IF NOT EXISTS` on a mapped table may succeed as a no-op with a notice; that choice belongs to the open graph decision.
4. **Writes.** 34% of framework statements write, so with writes later these frameworks could read from HumemDB but not ingest into it (inferred from the counts). Recommendation: none here; this is the open writes decision, and the counts above give its size.
5. **Nodes with neither label nor typed relationship.** 29 framework statements use a node with neither label nor typed relationship, for example `MATCH (n {uuid: $uuid})` or `MATCH (n) DETACH DELETE n`. Recommendation: refuse with the fix "add the label", and count how many of them have only one possible table in the mapping before building a scan over every table.

## The case against

These frameworks talk to Neo4j through a driver of their own, and several already have drivers for other stores: Graphiti has FalkorDB and Neptune branches beside Neo4j, and users asked for more ([embedded FalkorDB Lite](https://github.com/getzep/graphiti/issues/1240), [Postgres with Apache AGE](https://github.com/getzep/graphiti/issues/1095)). A HumemDB driver per framework could send SQL and skip Cypher compatibility. Mem0 went further and dropped its graph store. The corpus also shows how much of what frameworks send is Neo4j and not openCypher (procedures, APOC, schema commands, `elementId()`), so "works with the frameworks" and "standard openCypher" pull in different directions.

## Reproduce

```
./fetch.sh ~/build-scratch/agent-cypher-src
uv run --no-project python -I extract.py ~/build-scratch/agent-cypher-src > ~/build-scratch/extracted.jsonl
uv run --no-project python -I build.py ~/build-scratch/agent-cypher-src ~/build-scratch/extracted.jsonl
./run.sh
uv run --no-project python -I classify.py
uv run --no-project python -I render.py
```
