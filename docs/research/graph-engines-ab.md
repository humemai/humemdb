# Graph engines that exist, run on the agent memory workload

Research note, 2026-11-30, for [#20](https://github.com/humemai/humemdb/issues/20) (with [#32](https://github.com/humemai/humemdb/issues/32), [#61](https://github.com/humemai/humemdb/issues/61), [#8](https://github.com/humemai/humemdb/issues/8)). Nothing here is in the product and nothing is decided. This file is written by `experiments/graph-ab/render.py` from `experiments/graph-ab/results/`; change the script or the template, not the file.

**Question.** Before HumemDB builds a Cypher layer, how do the tools that already exist behave on the same agent memory statements, against a reference, and how well can an agent use them? The earlier notes only read them ([landscape](landscape.md), [engine prior work](engine-prior-work.md)); this note installs and runs them.

## Answer

Marks: **observed** means it is in the results of this run; **inferred** is my reading; **not run** is what I did not test.

- **Observed: every tool answers some cases silently otherwise than Neo4j, and the silent differences are the main finding.** Memory statements, outcome by arm: cypher-to-sql 19 same, 1 same-error of 20; GraphQLite 19 same, 1 same-error of 20; LadybugDB typed tables 5 same, 1 same-error, 11 refused, 1 different, 2 cannot-load of 20; SQLite by hand 10 same, 1 same-error, 9 refused of 20. Awkward cases: cypher-to-sql 39 same, 6 same-error, 1 different of 46; GraphQLite 39 same, 3 same-error, 4 different of 46; LadybugDB typed tables 21 same, 4 same-error, 7 refused, 14 different of 46; SQLite by hand 35 same, 5 same-error, 4 refused, 1 different, 1 no-sql of 46.
- **Observed: cypher-to-sql's one silent difference is a depth cap.** On `MATCH (:Step {i: 0})-[:NEXT*]->(x) RETURN count(*), max(x.i)` over a chain of 39 relationships, Neo4j returns 39 and 39, cypher-to-sql 10 and 10. The cause, read in its code and not isolated by a run: an unbounded `*` takes the default `maxPathDepth` of 10 without an error, while an explicit bound over 10 raises `LimitExceededError` (`resolvePathDepth` in `dist/plan.js`). cypher-to-sql is new and has one author, so these figures hold for version 1.2.0 only.
- **Observed: the tools differ in kind.** The two closest on correctness keep the graph in tables of their own: cypher-to-sql (1 silent difference) and GraphQLite (4). The one that reads the application's own tables in place (LadybugDB over an attached file) has the most silent differences on variable-length and untyped patterns, and a lock problem inside one process (below). cypher-to-sql over two views of the application's tables (my mapping, reads only) answered as on its own tables: awkward reads 28 same, 2 same-error, 1 different of 31, own reads 4 same of 4, and the one difference is the same depth cap.
- **Observed: for reads, only cypher-to-sql runs Cypher over the application's own tables inside the application's transaction, and only with two parts I wrote: views over the tables and an executor that uses savepoints.** The two were run apart: the views arm ran the read cases above, and the transaction probe read the application's uncommitted rows through such views. Writes through views were not tested. GraphQLite joins the application's transaction but over its own tables. LadybugDB reads the application's tables but cannot see uncommitted rows, and opening the file in the application's process released the application's write lock.
- **Inferred:** the plan's one narrow gap (Cypher over the user's own tables, in the user's transaction, with refusals instead of silent differences) is narrower after this run but still open: cypher-to-sql over hand-written views covers reads only, and its unbounded `*` stops at depth 10 without an error, so it does not pass the "own tables" rule of `rules.py` (no `different` outcome). What exists is worth borrowing from, not building on: see the last section.
- **Recommendation:** keep the first release as planned, take the checks below as tests the engine must pass (each silent difference is a regression test), and decide nothing about generic tables for invented names from this run alone.

## What ran

Every tool ran in a throwaway container with no network, no capabilities, and only this repository's `experiments` folder (read-only) and an output folder mounted. Neo4j and its client shared an internal Docker network with no route out, because Neo4j does not start with `--network none`. Images were built once with the network to fetch the locked packages; the lock files hold the checksums.

| arm | what it is |
|---|---|
| reference | Neo4j Community 2026.10.2 (image `neo4j@sha256:eedb3ace…`), default language version `CYPHER 25` |
| SQLite, SQL by hand | design A of the [graph storage note](graph-storage-designs.md) (the statements of the 20 steps) and hand-written SQL for the other cases, on the application's own tables |
| LadybugDB, typed tables | `ladybug` 0.23.1, its own storage, one node table per label and one relationship table per type, declared from the graph |
| LadybugDB, open graph | the same package, `CREATE GRAPH g ANY`, no schema |
| LadybugDB over attached tables | the same package and its `sqlite` extension, reading the application's SQLite file in place |
| GraphQLite | `graphqlite` 1.0.0, a SQLite extension, `SELECT cypher(...)` |
| cypher-to-sql | npm `cypher-to-sql` 1.2.0 (new, one author) on `node:sqlite`, its own two tables; and over two views of the application's tables (my mapping, not a feature) |

| tool | version | source | checksum |
|---|---|---|---|
| ladybug (PyPI) | 0.23.1 | https://pypi.org/simple | `sha256:56698f909df71469…` |
| graphqlite (PyPI) | 1.0.0 | https://pypi.org/simple | `sha256:b81a0626ef0bc426…` |
| neo4j (PyPI) | 6.4.1 | https://pypi.org/simple | `sha256:f56a281c74355522…` |
| apsw (PyPI) | 3.54.1.0 | https://pypi.org/simple | `sha256:b50eb2a95ee5f734…` |
| cypher-to-sql (npm) | 1.2.0 | https://registry.npmjs.org/cypher-to-sql | `sha512-0XoqNNZqKnAoUAaKt3hNKN+…` |
| antlr4ng (npm) | 3.0.16 | https://registry.npmjs.org/antlr4ng | `sha512-DQuJkC7kX3xunfF4K2KsWTS…` |

The native files: LadybugDB's `sqlite` extension 0.23.0 from its extension server, sha256 `87d1d40aeedd004a553f8527dd51f5f9ca7bb609ce771efa34bf16000a7905fa`; `_lbug.cpython-314-x86_64-linux-gnu.so` `43405c74…`; GraphQLite `graphqlite.so` `d7b4a5b7…`. Image digests and the rest are in `results/versions-images.txt` and `results/versions.json`.

## Rules, written before the first run

[`rules.py`](experiments/graph-ab/rules.py) was committed before any engine ran and the judge applies it as code. In short: a case is **same** when the rows and the graph read back afterwards equal Neo4j's (value types compared, so `true` is not `1`); **same-error** when both raise and the graph is unchanged; **refused** when only the arm raises (its message is recorded); **different** when the arm raises nothing and answers otherwise (silent), or raises and leaves a changed graph; **cannot load** when the arm cannot hold the starting graph. Each case starts from a fresh database loaded with the graph that Neo4j held at that point, so one refusal does not spoil the next case. One rewrite in the arm's own dialect may follow a refusal or a difference; it is reported beside the verbatim result and never replaces it.

## Results

Three groups: **memory** (the 20 statements of the graph storage experiment), **awkward** (46 cases: variable length over cycles, relationship uniqueness, `OPTIONAL MATCH`, nulls and types, `MERGE`, `DELETE`, unknown names, parameters, an error half way through a write), and **own** (4 reads of the agent memory's own tables, below).

| arm | statements | same | refused | different (silent) | cannot load | same after one rewrite |
|---|---|---|---|---|---|---|
| SQLite, SQL by hand, memory | 20 | 11 | 9 | 0 | 0 | 9 |
| SQLite, SQL by hand, awkward | 46 | 40 | 4 | 1 | 0 | 0 |
| LadybugDB, typed tables, memory | 20 | 6 | 11 | 1 | 2 | 10 |
| LadybugDB, typed tables, awkward | 46 | 25 | 7 | 14 | 0 | 2 |
| LadybugDB, open graph, memory | 20 | 0 | 0 | 0 | 20 | 10 |
| LadybugDB, open graph, awkward | 46 | 0 | 1 | 0 | 45 | 13 |
| GraphQLite, memory | 20 | 20 | 0 | 0 | 0 | 0 |
| GraphQLite, awkward | 46 | 42 | 0 | 4 | 0 | 0 |
| cypher-to-sql, memory | 20 | 20 | 0 | 0 | 0 | 0 |
| cypher-to-sql, awkward | 46 | 45 | 0 | 1 | 0 | 0 |

"Same after one rewrite" counts the refused or different cases whose adapted form was the same: for SQLite the schema change a person writes first, for LadybugDB typed tables the dialect rewrites and a schema that already holds the names, for the open graph the rename of the property `id`.

<details><summary>Every case on every arm</summary>

S same, E same-error, R refused, D different (silent), L cannot load, `-` no SQL written. `R>S` means refused verbatim and the same after one rewrite.

| case | SQLite, SQL by hand | LadybugDB, typed tables | LadybugDB, open graph | GraphQLite | cypher-to-sql |
|---|---|---|---|---|---|
| `s01` | R>S | R>S | L>R | S | S |
| `s02` | R>S | R>S | L>S | S | S |
| `s03` | S | S | L>S | S | S |
| `s04` | R>S | R>S | L>S | S | S |
| `s05` | R>S | R>S | L>R | S | S |
| `s06` | R>S | R>S | L>S | S | S |
| `s07` | R>S | R>S | L>S | S | S |
| `s08` | R>S | R>S | L>R | S | S |
| `s09` | R>S | R>R | L>R | S | S |
| `s10` | S | L>L | L>S | S | S |
| `s11` | R>S | R>S | L>R | S | S |
| `s12` | S | S | L>D | S | S |
| `s13` | S | R>S | L>R | S | S |
| `s14` | S | S | L>D | S | S |
| `s15` | S | D>S | L>S | S | S |
| `s16` | S | R>R | L>R | S | S |
| `s17` | S | L>L | L>D | S | S |
| `s18` | S | S | L>S | S | S |
| `s19` | S | S | L>S | S | S |
| `s20` | E | E | L>E | E | E |
| `var.cycle` | S | D>D | L>D | S | S |
| `var.undirected` | S | D>D | L>D | S | S |
| `var.unbounded` | S | R>R | L>R | S | S |
| `var.zero` | S | S | L>D | S | S |
| `var.rel_list` | S | R>R | L>R | S | S |
| `var.long_chain` | S | D>D | R>R | S | D |
| `uniq.one_pattern` | S | D>D | L>D | S | S |
| `uniq.comma` | S | D>D | L>D | D | S |
| `uniq.two_clauses` | S | S | L>D | S | S |
| `uniq.nodes_repeat` | S | D>D | L>D | S | S |
| `dir.selfloop` | S | D>D | L>D | S | S |
| `dir.two_hop` | S | D>D | L>D | S | S |
| `opt.whole` | S | S | L>D | S | S |
| `opt.where` | S | S | L>D | S | S |
| `opt.count` | S | S | L>D | S | S |
| `null.neq` | S | S | L>D | S | S |
| `null.in` | S | D>D | L>D | S | S |
| `null.order` | S | S | L>D | S | S |
| `null.literals` | S | S | L>S | S | S |
| `type.int_string` | S | D>D | L>D | S | S |
| `type.cross` | S | D>D | L>D | S | S |
| `num.arithmetic` | S | S | L>S | S | S |
| `num.div_zero` | D | E | L>E | D | E |
| `str.contains` | S | S | L>D | S | S |
| `agg.empty` | S | D>D | L>R | S | S |
| `unknown.label` | R | R>R | L>S | S | S |
| `unknown.type` | R | R>R | L>D | S | S |
| `unknown.property` | R | R>R | L>S | S | S |
| `param.list` | S | S | L>D | S | S |
| `param.quote` | S | S | L>S | S | S |
| `param.missing` | E | D>D | L>D | D | E |
| `merge.match` | S | S | L>R | S | S |
| `merge.create` | S | S | L>R | S | S |
| `merge.rows` | S | S | L>R | S | S |
| `merge.rel` | S | S | L>R | S | S |
| `merge.whole` | - | R>S | L>S | S | S |
| `merge.null` | E | D>D | L>D | E | E |
| `set.null` | S | S | L>R | S | S |
| `set.order` | S | S | L>R | S | S |
| `create.rel` | S | S | L>D | S | S |
| `create.new_label` | R | R>S | L>S | S | S |
| `write.error_midway` | E | E | L>E | D | E |
| `delete.detach` | S | S | L>S | S | S |
| `delete.connected` | E | E | L>E | E | E |
| `delete.fk_only` | E | E | L>E | E | E |
| `delete.target` | S | S | L>S | S | S |

</details>

### Silent differences

These ran without an error and answered otherwise than Neo4j.

**GraphQLite**

| case | what differs |
|---|---|
| `uniq.comma` | Neo4j `[[42]]`, here `[[49]]` |
| `num.div_zero` | no error where the reference raised (reference error: "ClientError: {neo4j_code: Neo.ClientError.Statement.ArithmeticError}…) |
| `param.missing` | no error where the reference raised (reference error: "ClientError: {neo4j_code: Neo.ClientError.Statement.ParameterMissing…) |
| `write.error_midway` | no error where the reference raised (reference error: "ClientError: {neo4j_code: Neo.ClientError.Statement.ArithmeticError}…) |

**cypher-to-sql**

| case | what differs |
|---|---|
| `var.long_chain` | Neo4j `[[39, 39]]`, here `[[10, 10]]` |

**LadybugDB, typed tables**

| case | what differs |
|---|---|
| `s15` | Neo4j `[[["Message"], "I moved to Delft and I am allergic to peanu…`, here `[["Message", "Book a train"], ["Fact", "Leiden"], ["Message…` |
| `var.cycle` | Neo4j `[[2], [3], [1], [3], [1], [2], [2], [3], [1], [3], [1], [2]]`, here `[[3], [3], [3], [3], [1], [1], [1], [1], [2], [2], [2], [2]…` |
| `var.undirected` | Neo4j `[[2], [1], [1], [1], [1], [2], [2], [2], [4], [3], [2], [1]]`, here `[[4], [2], [2], [2], [2], [2], [2], [1], [1], [1], [1], [1]…` |
| `var.long_chain` | Neo4j `[[39, 39]]`, here `[[30, 30]]` |
| `uniq.one_pattern` | Neo4j `[[4, 1, 2], [3, 1, 2], [2, 1, 4], [3, 1, 4], [2, 1, 3], [4,…`, here `[[1, 2, 1], [1, 2, 1], [1, 2, 1], [1, 2, 1], [2, 1, 2], [4,…` |
| `uniq.comma` | Neo4j `[[42]]`, here `[[49]]` |
| `uniq.nodes_repeat` | Neo4j `[[4, 1, 2], [2, 1, 2], [3, 1, 2], [4, 1, 2], [2, 1, 2], [3,…`, here `[[1, 2, 1], [1, 2, 1], [1, 2, 3], [1, 2, 3], [2, 1, 2], [4,…` |
| `dir.selfloop` | Neo4j `[[12, 2], [14, 3], [13, 1]]`, here `[[14, 3], [13, 1], [14, 3], [12, 2]]` |
| `dir.two_hop` | Neo4j `[[3], [1], [1], [3], [1], [1], [2], [3], [3], [1], [1]]`, here `[[1], [3], [1], [3], [1], [1], [1], [1], [1], [3], [1], [3]…` |
| `null.in` | Neo4j `[[1, true], [2, null], [3, null], [4, true], [5, null], [6,…`, here `[[5, false], [6, false], [2, null], [1, true], [4, true], […` |
| `type.int_string` | Neo4j `[]`, here `[[1], [4]]` |
| `type.cross` | Neo4j `[[null, false, true]]`, here `[[true, true, true]]` |
| `agg.empty` | Neo4j `[[0, null, 0, []]]`, here `[[null, null, 0, []]]` |
| `param.missing` | no error where the reference raised (reference error: "ClientError: {neo4j_code: Neo.ClientError.Statement.ParameterMissing…) |
| `merge.null` | no error where the reference raised (reference error: "ClientError: {neo4j_code: Neo.ClientError.Statement.SemanticError} {…) |

**LadybugDB, open graph** (after the rename of `id`)

| case | what differs |
|---|---|

**SQLite by hand** (the baseline is not a Cypher engine; this is where SQLite's own rules differ)

| case | what differs |
|---|---|
| `num.div_zero` | no error where the reference raised (reference error: "ClientError: {neo4j_code: Neo.ClientError.Statement.ArithmeticError}…) |

### What the refusals say

<details><summary>LadybugDB, typed tables</summary>

| case | message |
|---|---|
| `s01` | RuntimeError: Binder exception: Cannot find property last_seen for p. |
| `s02` | RuntimeError: Binder exception: Table Allergen does not exist. |
| `s04` | RuntimeError: Binder exception: Cannot find property confidence for f. |
| `s05` | RuntimeError: Binder exception: Cannot find property valid_to for old. |
| `s06` | RuntimeError: Binder exception: Table ALLERGIC_TO does not exist. |
| `s07` | RuntimeError: Binder exception: Table MENTIONS does not exist. |
| `s08` | RuntimeError: Binder exception: Table PREFERS does not exist. |
| `s09` | RuntimeError: Binder exception: Table Agent does not exist. |
| `s11` | RuntimeError: Parser exception: Invalid input <MATCH (p:Person {name: 'Ada'}) SET p +>: expected rule oC_SingleQuery (line: 1, offset: 37) "MATCH (p:Person {name: 'Ada'}) |
| `s13` | RuntimeError: Catalog exception: function TYPE does not exist. |
| `s16` | RuntimeError: Binder exception: Expression certain has data type STRING but expected DOUBLE. Implicit cast is not supported. |
| `var.unbounded` | RuntimeError: Interrupted. |
| `var.rel_list` | RuntimeError: Binder exception: Variable r is not in scope. |
| `unknown.label` | RuntimeError: Binder exception: Table Persn does not exist. |
| `unknown.type` | RuntimeError: Binder exception: Table KNOW does not exist. |
| `unknown.property` | RuntimeError: Binder exception: Cannot find property agee for p. |
| `merge.whole` | RuntimeError: Binder exception: Query node b violates schema. Expected labels are Person. |

</details>

<details><summary>LadybugDB, open graph</summary>

| case | message |
|---|---|
| `var.long_chain` | RuntimeError: Binder exception: Function MAX did not receive correct arguments: Actual: (JSON) Expected: DISTINCT (BOOL) -> BOOL (BOOL) -> BOOL DISTINCT (INT64) -> INT64  |

</details>

<details><summary>GraphQLite</summary>

| case | message |
|---|---|
| (none) | no case was refused |

</details>

<details><summary>cypher-to-sql</summary>

| case | message |
|---|---|
| (none) | no case was refused |

</details>

## Reads over the application's own tables

| arm | statements | same | refused | different (silent) | cannot load | same after one rewrite |
|---|---|---|---|---|---|---|
| SQLite, SQL by hand, own | 4 | 4 | 0 | 0 | 0 | 0 |
| SQLite, SQL by hand, awkward | 46 | 40 | 4 | 1 | 0 | 0 |
| LadybugDB over attached tables, own | 4 | 0 | 3 | 1 | 0 | 0 |
| LadybugDB over attached tables, awkward | 31 | 7 | 18 | 6 | 0 | 0 |
| same, junction tables renamed, own | 4 | 0 | 3 | 1 | 0 | 0 |
| same, junction tables renamed, awkward | 31 | 7 | 5 | 19 | 0 | 0 |
| same, end columns copied, own | 4 | 0 | 1 | 3 | 0 | 0 |
| same, end columns copied, awkward | 31 | 7 | 4 | 20 | 0 | 0 |
| cypher-to-sql over views, own | 4 | 4 | 0 | 0 | 0 | 0 |
| cypher-to-sql over views, awkward | 31 | 30 | 0 | 1 | 0 | 0 |

Observed, over the application's own tables:

- **SQLite by hand** reads them in place by construction. It is the baseline, not a Cypher engine.
- **GraphQLite** has no mapping: its graph lives in its own tables, so its "own" group above ran on a loaded copy and says nothing about reading the application's tables.
- **cypher-to-sql** has a table and column renaming (`mapping`) for its two generic tables, not a mapping of other tables. The "over views" arm is mine: two `CREATE VIEW`s that show the application's tables as its `nodes` and `edges`, over a copy of the baseline's file for each case, reads only. It read the application's tables in place: awkward reads 28 same, 2 same-error, 1 different of 31, own reads 4 same of 4. The one difference is `var.long_chain`, the depth cap it also has on its own tables, and by the "own tables" rule of `rules.py` that one difference is enough to fail. The "own" row of cypher-to-sql in the first table ran on a loaded copy in its own tables, like GraphQLite's. The transaction probe read uncommitted rows through such views: they were visible.
- **LadybugDB over attached tables** reads the application's `person` table in place as the label `Person` (names are case-insensitive), and sees rows that another connection committed later. For relationships it needs `CREATE REL TABLE ... WITH (storage = 'u.table')`, and observed limits are: a view is refused (`Table 'knows_v' does not exist in attached database 'u'`); a relationship type with the name of an attached table is refused (`KNOWS already exists in catalog`); a column named `from` fails inside SQLite; the first two columns of the table are the two ends, so a table in the natural order (`id`, `a`, `b`, `since`) answers a fixed-length pattern with no rows and no error (`results/ladybug-columns.txt`), and a table with the ends first answers it correctly; a variable-length pattern over such a table answered with no rows in that probe and in the arms (cause not isolated); a foreign key column cannot be a relationship (`LIVES_IN`, `ABOUT` and the others are refused or need a copied table); a flag column stored as 0 and 1 reads back as an integer; a write to an attached table fails with `std::bad_alloc`. The three arms are: tables as the application has them, junction tables renamed, and renamed with the end columns copied (a copy, which the plan wants to avoid).

## Inside the application's transaction

Observed, on the application's own SQLite connection (rollback journal and WAL gave the same results):

| tool | joins the application's transaction | what happened |
|---|---|---|
| GraphQLite | yes, as an extension on the same connection | a `CREATE` inside the application's `BEGIN` is visible to the next Cypher call, a `ROLLBACK` removed the application's row and the node, the application's transaction stayed open, and another process was refused (`database is locked`) |
| cypher-to-sql | only with an executor that uses savepoints | the executor of its examples starts its own transaction and fails inside the application's (`cannot start a transaction within a transaction`); the savepoint executor I wrote joined it: a `CREATE` was visible inside, a failing statement rolled back its own writes and left the application's transaction open, `ROLLBACK` removed everything, and views over the application's tables saw rows that were not yet committed |
| LadybugDB over an attached file | no | it opens the file with its own copy of SQLite, did not see the application's uncommitted row, and (flag F6) while it had the file open in the application's process another process could write although the application still held its write lock; with the rollback journal the application's later `COMMIT` failed with `disk I/O error` |

Inferred: the lock loss is the two-copies hazard of the [analytics note](analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits) (a second copy of SQLite in one process drops the first copy's POSIX locks). This run shows the effect, not the cause. Not run: the same test with a second copy of SQLite and no LadybugDB.

<details><summary>What each tool did, word for word</summary>

| probe | sql | neo4j | ladybug | graphqlite | c2s |
|---|---|---|---|---|---|
| `app_transaction_alive_after_error` |  |  |  |  | true |
| `app_transaction_alive_after_error_savepoint` |  |  |  |  | true |
| `delete` |  |  | {"second_process_before_ladybug": "second process refused: database is locked", "attach_while_app_wr | {"cypher_create_in_app_transaction": {"ok": true, "result": [["{\"nodes_created\":1,\"relationships_ |  |
| `example_executor_inside_app_transaction` |  |  |  |  | error: Error: cannot start a transaction within a transaction |
| `graph_after_rollback_savepoint` |  |  |  |  | ok: [{"c":"0n"}] |
| `notes_after_rollback` |  |  |  |  | 0 |
| `notes_after_rollback_savepoint` |  |  |  |  | 0 |
| `savepoint_create` |  |  |  |  | ok: [] |
| `savepoint_failing_statement` |  |  |  |  | error: CypherArgumentError: Division by zero (line 1, column 34) |
| `savepoint_sees_in_transaction` |  |  |  |  | ok: [{"c":"1n"}] |
| `views_after_rollback` |  |  |  |  | ok: [{"c":"0n"}] |
| `views_see_uncommitted_rows` |  |  |  |  | ok: [{"a.i":"1n","b.i":"2n"}] |
| `wal` |  |  | {"second_process_before_ladybug": "second process refused: database is locked", "attach_while_app_wr | {"cypher_create_in_app_transaction": {"ok": true, "result": [["{\"nodes_created\":1,\"relationships_ |  |
| `y_after_failed_statement` |  |  |  |  | ok: [{"c":"0n"}] |

</details>

## Agent use

Judged by hand from the messages in the tables below, with the levels defined in `rules.py`. Neo4j is the reference, not a candidate: its row is there to compare with. Its warnings for unknown names quoted below are from the log of the run; the probe tables record only the empty answer.

| | schema catalog | read-only mode that refuses a write | limit that raises | named parameters, all types | error level 2 on mistake probes |
|---|---|---|---|---|---|
| Neo4j (reference) | yes (`db.labels()`, `db.schema.nodeTypeProperties()` and others) | yes, a `READ` session refuses a write (`Writing in read access mode not allowed`) | not tested: my script passed `timeout` to `session.run`, which takes it as a query parameter, so no limit was set; 40,000 rows returned | yes | 0 of 8: a syntax error, an unknown function, a wrong argument type and a missing parameter name the token or the position (level 1; the syntax error lists every keyword it expected, which I counted as level 1); an unknown label, type or property returns no rows with a warning that gives the position (level 0, the rule counts errors); `COUNT { }` is valid in Neo4j and ran |
| SQLite by hand | yes (`sqlite_schema`, `PRAGMA`) | yes (`query_only`) | no | yes | see table |
| GraphQLite | no procedure; a scan with `MATCH (n) RETURN DISTINCT labels(n)` | refuses a write, message `Failed to create node` (level 0), reads work on a read-only file | no (40,000 rows and an 8,000,000 row product returned) | yes | 0 of 8: syntax and unknown function name the place or token (level 1); an unknown label, type or property, a wrong argument type and a missing parameter raise nothing |
| LadybugDB | yes (`show_tables`, `table_info`) | yes (`read_only=True`, level 1) | the one second timeout did not fire on a count that returned at once; no row limit | yes | 0 of 8: 6 name the token or the position (level 1), a wrong argument type and a missing parameter raise nothing |
| cypher-to-sql | no procedure; a scan, as above | yes, by default, before any SQL, and the message names the fix | yes for rows (`maxResultRows`, message says `Add LIMIT to the query`); the time limit is checked between statements and did not stop one | yes | 3 of 8 (`Did you mean RETURN?`, the list of supported functions, the rewrite for `COUNT { }`); 5 of 8 at level 1 or 2 |

By the rule written before the run, no tool passes agent use: the closest is cypher-to-sql (read-only, a limit that raises, hints), which has no catalog and reaches level 2 on 3 of 8 probes, under the half the rule asks for. An unknown label, relationship type or property raises no error in GraphQLite and cypher-to-sql, as in Neo4j (which adds a warning notification: `The label ... does not exist ... Verify that the spelling is correct`); LadybugDB and SQLite raise an error that names the unknown word, which is the more useful behaviour for an agent.

<details><summary>Mistakes an agent makes, and the message it gets back</summary>

| probe | sql | neo4j | ladybug | graphqlite | c2s |
|---|---|---|---|---|---|
| `later Cypher construct` | error: SQLError: unrecognized token: "{" | ok: {'rows': 6, 'first': [[2], [2], [2]]} | error: RuntimeError: Parser exception: Invalid input <COUNT { (>: expected rule oC_ProjectionItem (line: 1, offset: 32) "MATCH (p:Person) RETURN COUNT { (p)- | ok: {'rows': 6, 'first': [[2], [2], [2]]} | error: CypherSyntaxError: Invalid Cypher: no viable alternative at input 'COUNT { (' (line 1, column 32) [hint: COUNT { ... } and COLLECT { ... } are not sup |
| `missing parameter` | error: KeyError: 'id' | error: ClientError: {neo4j_code: Neo.ClientError.Statement.ParameterMissing} {message: Expected parameter(s): id} {gql_status: 42001} {gql_status_description | ok: {'rows': 0, 'first': []} | ok: {'rows': 0, 'first': []} | error: SemanticError: Missing parameter $id (line 1, column 21) |
| `syntax` | error: SQLError: near "SELEC": syntax error | error: CypherSyntaxError: {neo4j_code: Neo.ClientError.Statement.SyntaxError} {message: Invalid input 'RETRUN': expected a graph pattern, ',', 'ORDER BY', 'C | error: RuntimeError: Parser exception: Invalid input <MATCH (p:Person) RETRUN>: expected rule oC_SingleQuery (line: 1, offset: 17) "MATCH (p:Person) RETRUN p | error: SQLError: {"error":"SyntaxError: UnexpectedSyntax: Line 1, Col 18: syntax error, unexpected IDENTIFIER, expecting end of file","code":"PARSE_ERROR","l | error: CypherSyntaxError: Invalid Cypher: no viable alternative at input 'MATCH (p:Person) RETRUN' (line 1, column 17) [hint: Did you mean RETURN?] |
| `unknown function` | error: SQLError: no such function: lenght | error: CypherSyntaxError: {neo4j_code: Neo.ClientError.Statement.SyntaxError} {message: Unknown function 'lenght' (line 1, column 25 (offset: 24)) "MATCH (p: | error: RuntimeError: Catalog exception: function LENGHT does not exist. | error: SQLError: {"error":"SyntaxError: UnknownFunction: lenght","code":"EXECUTION_ERROR"} | error: SemanticError: Unknown function lenght() (line 1, column 24) [hint: Supported functions: abs, acos, asin, atan, atan2, ceil, coalesce, cos, date, date |
| `unknown label` | error: SQLError: no such table: persn | ok: {'rows': 0, 'first': []} | error: RuntimeError: Binder exception: Table Persn does not exist. | ok: {'rows': 0, 'first': []} | ok: [] |
| `unknown property` | error: SQLError: no such column: agee | ok: {'rows': 0, 'first': []} | error: RuntimeError: Binder exception: Cannot find property agee for p. | ok: {'rows': 0, 'first': []} | ok: [] |
| `unknown relationship type` | error: SQLError: no such table: know | ok: {'rows': 0, 'first': []} | error: RuntimeError: Binder exception: Table KNOW does not exist. | ok: {'rows': 0, 'first': []} | ok: [] |
| `wrong argument type` | ok: {'rows': 1, 'first': [[1]]} | error: CypherSyntaxError: {neo4j_code: Neo.ClientError.Statement.SyntaxError} {message: Type mismatch: expected String, Vector or List<T> but was Integer (li | ok: {'rows': 1, 'first': [[1]]} | ok: {'rows': 1, 'first': [[1]]} | error: SemanticError: Type mismatch: expected string or list but was an integer (line 1, column 12) |

</details>

<details><summary>Reading the schema</summary>

| probe | sql | neo4j | ladybug | graphqlite | c2s |
|---|---|---|---|---|---|
| `CALL db.labels()` |  | ok: {'rows': 2, 'first': [['City'], ['Person']]} |  | error: SQLError: {"error":"ProcedureError: ProcedureNotFound: there is no procedure db.labels","code":"EXECUTION_ERROR"} | error: SemanticError: There is no procedure `db.labels` (line 1, column 0) [hint: Register it with createGraph({ procedures: { ... } }).] |
| `CALL db.propertyKeys()` |  | ok: {'rows': 4, 'first': [['name'], ['id'], ['age'], ['since']]} |  | error: SQLError: {"error":"ProcedureError: ProcedureNotFound: there is no procedure db.propertyKeys","code":"EXECUTION_ERROR"} |  |
| `CALL db.relationshipTypes()` |  | ok: {'rows': 2, 'first': [['LIVES_IN'], ['KNOWS']]} |  | error: SQLError: {"error":"ProcedureError: ProcedureNotFound: there is no procedure db.relationshipTypes","code":"EXECUTION_ERROR"} |  |
| `CALL db.schema.nodeTypeProperties()` |  | ok: {'rows': 5, 'first': [[':`Person`', ['Person'], 'name', ['STRING NOT NULL'], True], [':`Person`', [' |  |  |  |
| `CALL show_tables() RETURN *` |  |  | ok: {'rows': 4, 'first': [[0, 'City', 'NODE', 'main(graph)', ''], [1, 'Person', 'NODE', 'main(graph)', ' |  |  |
| `CALL table_info('Person') RETURN *` |  |  | ok: {'rows': 4, 'first': [[0, '_pk', 'SERIAL', '', True], [1, 'id', 'INT64', 'NULL', False], [2, 'name', |  |  |
| `MATCH (n) RETURN DISTINCT labels(n)` |  |  |  | ok: {'rows': 2, 'first': [[['City']], [['Person']]]} | ok: [{"labels(n)":["City"]},{"labels(n)":["Person"]}] |
| `PRAGMA table_info(person)` | ok: {'rows': 4, 'first': [[0, 'id', 'INTEGER', 0, None, 1], [1, 'name', 'TEXT', 1, None, 0], [2, 'age',  |  |  |  |  |
| `SELECT name, sql FROM sqlite_schema` | ok: {'rows': 6, 'first': [['city', 'CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE) |  |  |  |  |
| `sqlite_schema` |  |  |  |  | ok: ["nodes","edges","edges_start_id_type","edges_end_id_type","edges_type","cypher_to_sql_schema"] |

</details>

<details><summary>Read-only mode</summary>

| probe | sql | neo4j | ladybug | graphqlite | c2s |
|---|---|---|---|---|---|
| `default_graph_read` |  |  |  |  | ok: [{"c":"6n"}] |
| `default_graph_write` |  |  |  |  | error: ReadOnlyViolationError: CREATE is not allowed on a read-only graph (line 1, column 0) [hint: Remove the write clause, or run the query on a graph crea |
| `read` |  | ok: {'rows': 1, 'first': [[6]]} | ok: {'rows': 1, 'first': [[6]]} |  |  |
| `read_query_only` |  |  |  | ok: {'rows': 1, 'first': [[12]]} |  |
| `read_readonly_file` |  |  |  | ok: {'rows': 1, 'first': [[6]]} |  |
| `write` | error: ReadOnlyError: attempt to write a readonly database | error: ClientError: {neo4j_code: Neo.ClientError.Statement.AccessMode} {message: Writing in read access mode not allowed. Attempted write to neo4j} {gql_stat | error: RuntimeError: Connection exception: Cannot execute write operations in a read-only database! |  |  |
| `write_query_only` |  |  |  | error: SQLError: {"error":"Failed to create node","code":"EXECUTION_ERROR"} |  |
| `write_readonly_file` |  |  |  | error: SQLError: {"error":"Failed to create node","code":"EXECUTION_ERROR"} |  |

</details>

<details><summary>Limits (200 nodes: 40,000 rows, a three-way product, a one second timeout)</summary>

| probe | sql | neo4j | ladybug | graphqlite | c2s |
|---|---|---|---|---|---|
| `cross3_timeout_1ms` |  |  |  |  | ok: [{"c":"8000000n"}] |
| `defaults` |  |  |  |  | {"maxPathDepth": 10, "maxRowsPerStep": 100000, "maxResultRows": 10000, "maxFrontierSize": 100000, "m |
| `no_limit_cross3` | ok: {'rows': 1, 'first': [[8000000]]} |  |  | ok: {'rows': 1, 'first': [[8000000]]} |  |
| `rows_40000` | ok: {'rows': 40000} | ok: {'rows': 40000} | ok: {'rows': 40000} | ok: {'rows': 40000} |  |
| `rows_40000_default` |  |  |  |  | error: LimitExceededError: The query returned more than 10000 records (maxResultRows) [hint: Add LIMIT to the query.] |
| `timeout_1s` |  | ok: {'rows': 1, 'first': [[1600000000]]} | ok: {'rows': 1, 'first': [[1600000000]]} |  |  |
| `unbounded_var_length` |  |  |  |  | ok: [{"c":"0n"}] |

</details>

<details><summary>Parameter types (`RETURN $x`)</summary>

| probe | sql | neo4j | ladybug | graphqlite | c2s |
|---|---|---|---|---|---|
| `bool` |  | ok: {'rows': 1, 'first': [[True]]} | ok: {'rows': 1, 'first': [[True]]} | ok: {'rows': 1, 'first': [[True]]} | ok: [{"x":true}] |
| `float` |  | ok: {'rows': 1, 'first': [[1.5]]} | ok: {'rows': 1, 'first': [[1.5]]} | ok: {'rows': 1, 'first': [[1.5]]} | ok: [{"x":1.5}] |
| `int` |  | ok: {'rows': 1, 'first': [[1]]} | ok: {'rows': 1, 'first': [[1]]} | ok: {'rows': 1, 'first': [[1]]} | ok: [{"x":"1n"}] |
| `list` |  | ok: {'rows': 1, 'first': [[[1, 2]]]} | ok: {'rows': 1, 'first': [[[1, 2]]]} | ok: {'rows': 1, 'first': [[[1, 2]]]} | ok: [{"x":["1n","2n"]}] |
| `map` |  | ok: {'rows': 1, 'first': [[{'a': 1}]]} | ok: {'rows': 1, 'first': [[{'a': 1}]]} | ok: {'rows': 1, 'first': [[{'a': 1}]]} | ok: [{"x":{"a":"1n"}}] |
| `null` |  | ok: {'rows': 1, 'first': [[None]]} | ok: {'rows': 1, 'first': [[None]]} | ok: {'rows': 1, 'first': [[None]]} | ok: [{"x":null}] |
| `string` |  | ok: {'rows': 1, 'first': [['s']]} | ok: {'rows': 1, 'first': [['s']]} | ok: {'rows': 1, 'first': [['s']]} | ok: [{"x":"s"}] |

</details>

## What to borrow, and what to test next

**What to borrow**

| from | take | why (observed unless marked) |
|---|---|---|
| Neo4j | the warning for an unknown name, with its position | an agent that mistypes `Persn` gets an empty answer from three of the tools and nothing says why |
| cypher-to-sql | errors with a hint that names the fix; read-only by default, refused before any SQL; `compile()` and `explain()` without a database; limits that raise (`LimitExceededError`) with the way out in the message; the executor as the only door to the database; a savepoint executor for the application's transaction | the best agent-use probe results of the four, and it joins a transaction without owning it |
| cypher-to-sql | its test approach: the TCK allow-list and a differential run against Neo4j | its own claims of a pass rate were not checked here; on this run's cases it matched Neo4j on more cases than the other Cypher tools (counts above) |
| GraphQLite | an extension on the application's connection, rows as JSON, parameters as JSON; its variable-length and relationship uniqueness behaviour (all the variable-length cases matched Neo4j) | closest correctness on the awkward cases, and it keeps the application's transaction |
| LadybugDB | the catalog calls (`show_tables`, `table_info`), `read_only` as an open flag, and column types that refuse `'certain'` in a number column | the clearest typed refusals |
| SQLite by hand | the host-side conversion of flags and JSON using the declared column types; refusal as an error for unknown names | an unknown name is an error, never an empty answer |

**What each one teaches HumemDB not to do** (observed): do not return walks for variable-length patterns or cap them at a depth without an error (LadybugDB; cypher-to-sql caps an unbounded `*` at its default `maxPathDepth` of 10); do not give 1/0 a null in a write (GraphQLite wrote a city without a name); do not skip relationship uniqueness across comma patterns (GraphQLite, LadybugDB); do not coerce a text to a number in a comparison (LadybugDB); do not name a property `id` in a schemaless store and lose it silently (LadybugDB open graph); do not open the application's file with a second SQLite in the same process (LadybugDB).

**What to test next**

1. LadybugDB over SQLite: why a variable-length pattern over an attached relationship table returns no rows and why untyped end nodes return none; the first-two-columns rule against a table where the ids coincide (a wrong link instead of an empty answer); the lock loss with a second plain SQLite copy and no LadybugDB, in the rollback journal and in WAL mode, because the application's `COMMIT` failed in one of them.
2. cypher-to-sql over views: writes through `INSTEAD OF` triggers, views with indexes and with declared property types, and its speed over views, which is not measured here.
3. The combination the [graph storage note](graph-storage-designs.md) recommends (the mapping plus generic tables for invented names) against GraphQLite and cypher-to-sql on the same cases, so that generic tables are judged by the same table.
4. Scale: graphs of thousands of nodes, to see whether the correct tools stay correct and what the `maxRowsPerStep` and depth limits do to a deep path.
5. The cases where Neo4j on `CYPHER 5` and `CYPHER 25` differ, so that the reference is not a moving target.
6. Each silent difference above as a named test in the engine's own suite, with the Neo4j answer stored as the expected file ([#43](https://github.com/humemai/humemdb/issues/43)).

## Method and limits

- The reference is Neo4j itself, and its answers on the 20 steps agree with the hand-written Python model of the graph storage experiment at every step (checked by `arm_neo4j.py`).
- One case is one fresh database. A case with several statements runs them in order and stops at the first error; writes of earlier statements stay.
- The baseline converts `0`/`1` to booleans and JSON text to lists in host code where it knows the column type. A tool that maps tables without that knowledge cannot.
- Timing is a laptop doing other work, inside containers limited to two CPUs. The medians in `summary.json` are of a few milliseconds on graphs of tens of nodes and say nothing about scale. No claim here rests on them.
- Not run: graphs of any size, concurrent writers, Windows or macOS, the tools' own test suites, and LadybugDB's change capture from SQLite.
- **Two runs.** The results are from a second run of all of "Run it" on the same images and a fresh output folder, because two parts of the first run were lost to faults in my scripts (the views arm of cypher-to-sql and the probes of Neo4j). Every verbatim outcome of the other arms came out the same in the second. One rewrite changed: `s02` (a `MERGE` with the new label `Allergen`) on LadybugDB typed tables was refused in the first run and the same in the second. The cause was in my script: it built the rewrite's schema by matching nodes of two loads by their Neo4j ids, and Neo4j reuses ids, so in the first run the new node had the id of an old one and its label was left out. `arm_ladybug.py` now keeps the two graphs apart; rerun with that fix, every LadybugDB outcome is as in the first run except `s02`.
- Weak points of this run: one rewrite per case, written by me after reading the first error; Neo4j's default is `CYPHER 25`, and a different language version may answer a few cases differently.

## Run it

```bash
cd docs/research/experiments/graph-ab
(cd docker && for g in neo4j ladybug graphqlite sql; do docker build --build-arg GROUP=$g -f Dockerfile.python -t hdbab-$g .; done; docker build -f Dockerfile.node -t hdbab-c2s .)
bash run.sh /path/to/scratch/out
uv run --no-project python judge.py /path/to/scratch/out results
uv run --no-project python render.py
```
