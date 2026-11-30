# Conformance on a fixed schema, and how translations are tested

Research note, 2026-11-30, for issues #38 and #43.

**Decided, 2026-11-30 (the current decision, open to change):** four outcomes per TCK group and no single percentage, and Neo4j runs nightly in CI as the reference. See the [state of the research](../README.md#decided-on-2026-11-30).

**Later findings, added 2026-11-30 from notes written after this one.** The text below is unchanged.

- [Engine prior work](engine-prior-work.md): ClickGraph reports 402 of 402 TCK read scenarios passing, yet its own comparison with Neo4j scored 353 correct and 94 wrong or failing. It recommends committing Neo4j results as expected files, so that pull requests compare without a server, and never reporting a TCK count without the differential result.
- Strategy B is said below to test a mapping users do not have. With the open graph of [graph first use](graph-first-use.md) they would have it, and that note recommends running both strategies ([#38](https://github.com/humemai/humemdb/issues/38)).

## The openCypher TCK

3878 scenarios after expanding outlines (`experiments/cypher/tck_census.py`). 919 of them build a graph first, 2959 do not. 694 expect an error. 318 run a writing query. 442 of the setups create a node without a label, 18 create a node with several labels.

| strategy | scenarios it can represent | what the number means |
|---|---|---|
| A: the harness creates one table per label from each scenario's setup | 3812 | the product's mapping model before #102; no multi-label node, no property with two types, no list property in setup |
| A, also without unlabeled nodes | 3410 | if there is no catch-all table for them |
| B: one dynamic label column and a JSON property column | 3856 | tests a mapping users do not have; hides type and key behavior |
| C: read queries only, data loaded outside the library | 3560 | says nothing about writes |

These counts say what each strategy can hold, not what passes.

## What counts as a passing scenario (proposal)

1. The harness builds tables and a mapping from the scenario's setup with its own small loader (strategy A). The setup never goes through the translator. Unlabeled nodes go to one catch-all node table.
2. The query is compiled against that mapping and run on SQLite. It passes only if the result matches (in order where the TCK says so), the side effects computed by comparing the tables before and after match, or the expected error is raised in the expected phase.
3. Every scenario gets exactly one outcome: passed, failed, unsupported (a matrix id), or not representable (with the reason). Nothing leaves the denominator.
4. Publish a table per TCK group with those four counts, split by with and without graph data. No single percentage. For scale: the temporal and quantifier groups alone hold 1608 of 3878 scenarios, and a large part of the rest never touches a table.
5. A new failure fails CI. An unsupported scenario that starts to pass must be moved by updating the matrix.

## Test layers

| layer | what it catches | when |
|---|---|---|
| golden SQL per dialect for the supported matrix rows | unintended changes of the output | every pull request |
| the same query on SQLite, DuckDB, and PostgreSQL must give the same rows | dialect bugs, without a graph database | pull request (SQLite, DuckDB), nightly (PostgreSQL) |
| differential against Neo4j on fixed and random graphs | wrong meaning | nightly |
| TCK harness | coverage and errors | every pull request, SQLite |
| random queries generated from the supported grammar | combinations nobody wrote by hand | nightly |
| parser and compiler fuzzing | panics and hangs | nightly |
| mapping inference on the sample schemas | catalog reading | every pull request |

A translation **fails** when the multiset of rows differs, the order differs under `ORDER BY` (ties aside), one side raises and the other does not, or the graph after a write differs. Random graphs include parallel relationships, self loops, nulls, and non-ASCII text on purpose, because each of these separated a simple translation from a correct one.

Neo4j is the reference. A second engine is useful only as a prompt to read the specification: in the first run Memgraph differed on 4 cases, of which 3 came from how it names result columns and 1 from behavior (`UNWIND null` raises there). The answer digests of the benchmark harness can compare larger results later.

## The first differential test

`experiments/cypher/diff.py`: 38 read rules and 16 write statements on a toy schema.

| cases | database | proposed SQL agrees with Neo4j | simple translation differs |
|---|---|---|---|
| reads | sqlite | 37 of 38 | 19 of 22 |
| reads | duckdb | 38 of 38 | 19 of 22 |
| reads | postgres | 38 of 38 | 17 of 22 |
| writes | sqlite | 16 of 16 | 1 of 3 |
| writes | duckdb | 16 of 16 | 3 of 3 |
| writes | postgres | 16 of 16 | 2 of 3 |

It compares **hand-written** SQL, because the compiler does not exist. With #47 the same cases become the first tests of the crate, with the SQL coming from `compile`.

## Equivalence checking

Graphiti verifies translated queries for a subset of Cypher. I recommend not trying it now: it needs a formal statement of our subset, covers reads, and the failures found here (nulls, ordering, uniqueness, type rules, write order) show up in small differential tests. Revisit for the read core once it is stable.

## Open for decision

1. Count conformance as above: four outcomes per group, SQLite, no percentage (recommended)?
2. Run Neo4j nightly in CI as the reference (recommended), or only by hand before releases?
