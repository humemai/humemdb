@@ ANSWER
Marks: **observed** means it is in the results of this run; **inferred** is my reading; **not run** is what I did not test.

- **Observed: every tool answers some cases silently otherwise than Neo4j, and the silent differences are the main finding.** Memory statements, outcome by arm: cypher-to-sql {{FIG:c2s:memory}}; GraphQLite {{FIG:graphqlite:memory}}; LadybugDB typed tables {{FIG:ladybug-typed:memory}}; SQLite by hand {{FIG:sql:memory}}. Awkward cases: cypher-to-sql {{FIG:c2s:awkward}}; GraphQLite {{FIG:graphqlite:awkward}}; LadybugDB typed tables {{FIG:ladybug-typed:awkward}}; SQLite by hand {{FIG:sql:awkward}}.
- **Observed: cypher-to-sql's one silent difference is a depth cap.** On `MATCH (:Step {i: 0})-[:NEXT*]->(x) RETURN count(*), max(x.i)` over a chain of 39 relationships, Neo4j returns 39 and 39, cypher-to-sql 10 and 10. The cause, read in its code and not isolated by a run: an unbounded `*` takes the default `maxPathDepth` of 10 without an error, while an explicit bound over 10 raises `LimitExceededError` (`resolvePathDepth` in `dist/plan.js`). cypher-to-sql is new and has one author, so these figures hold for version 1.2.0 only.
- **Observed: the tools differ in kind.** The two closest on correctness keep the graph in tables of their own: cypher-to-sql (1 silent difference) and GraphQLite (4). The one that reads the application's own tables in place (LadybugDB over an attached file) has the most silent differences on variable-length and untyped patterns, and a lock problem inside one process (below).
- **Observed: none of them runs Cypher over the application's own tables inside the application's transaction.** GraphQLite and cypher-to-sql join the application's transaction but over their own tables. LadybugDB reads the application's tables but cannot see uncommitted rows, and opening the file in the application's process released the application's write lock.
- **Inferred:** the plan's one narrow gap (Cypher over the user's own tables, in the user's transaction, with refusals instead of silent differences) is still open after this run. What exists is worth borrowing from, not building on: see the last section.
- **Recommendation:** keep the first release as planned, take the checks below as tests the engine must pass (each silent difference is a regression test), and decide nothing about generic tables for invented names from this run alone.

@@ OWN_TEXT
Observed, over the application's own tables:

- **SQLite by hand** reads them in place by construction. It is the baseline, not a Cypher engine.
- **GraphQLite** has no mapping: its graph lives in its own tables, so its "own" group above ran on a loaded copy and says nothing about reading the application's tables.
- **cypher-to-sql** has a table and column renaming (`mapping`) for its two generic tables, not a mapping of other tables. I wrote an "over views" arm (two `CREATE VIEW`s over the application's tables). Not obtained: all 35 of its cases failed before the first statement with `view nodes already exists`. The fault is in my harness, not the tool: the first run of the arm had left its two views in the baseline's database files (the file of `var.cycle` holds the views `nodes` and `edges`). `arm_c2s.mjs` now opens a copy of each file; it was not rerun, and the failed output is kept apart as `results/c2s-views-failed.json` so that it counts nowhere. The "own" row of cypher-to-sql in the first table ran on a loaded copy in its own tables, like GraphQLite's. Only the probe of reading uncommitted rows through such views ran: they were visible.
- **LadybugDB over attached tables** reads the application's `person` table in place as the label `Person` (names are case-insensitive), and sees rows that another connection committed later. For relationships it needs `CREATE REL TABLE ... WITH (storage = 'u.table')`, and observed limits are: a view is refused (`Table 'knows_v' does not exist in attached database 'u'`); a relationship type with the name of an attached table is refused (`KNOWS already exists in catalog`); a column named `from` fails inside SQLite; the first two columns of the table are the two ends, so a table in the natural order (`id`, `a`, `b`, `since`) answers a fixed-length pattern with no rows and no error (`results/ladybug-columns.txt`), and a table with the ends first answers it correctly; a variable-length pattern over such a table answered with no rows in that probe and in the arms (cause not isolated); a foreign key column cannot be a relationship (`LIVES_IN`, `ABOUT` and the others are refused or need a copied table); a flag column stored as 0 and 1 reads back as an integer; a write to an attached table fails with `std::bad_alloc`. The three arms are: tables as the application has them, junction tables renamed, and renamed with the end columns copied (a copy, which the plan wants to avoid).

@@ TRANSACTIONS
Observed, on the application's own SQLite connection (rollback journal and WAL gave the same results):

| tool | joins the application's transaction | what happened |
|---|---|---|
| GraphQLite | yes, as an extension on the same connection | a `CREATE` inside the application's `BEGIN` is visible to the next Cypher call, a `ROLLBACK` removed the application's row and the node, the application's transaction stayed open, and another process was refused (`database is locked`) |
| cypher-to-sql | only with an executor that uses savepoints | the executor of its examples starts its own transaction and fails inside the application's (`cannot start a transaction within a transaction`); the savepoint executor I wrote joined it: a `CREATE` was visible inside, a failing statement rolled back its own writes and left the application's transaction open, `ROLLBACK` removed everything, and views over the application's tables saw rows that were not yet committed |
| LadybugDB over an attached file | no | it opens the file with its own copy of SQLite, did not see the application's uncommitted row, and (flag F6) while it had the file open in the application's process another process could write although the application still held its write lock; with the rollback journal the application's later `COMMIT` failed with `disk I/O error` |

Inferred: the lock loss is the two-copies hazard of the [analytics note](analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits) (a second copy of SQLite in one process drops the first copy's POSIX locks). This run shows the effect, not the cause. Not run: the same test with a second copy of SQLite and no LadybugDB.

@@ AGENT_USE
Judged by hand from the messages in the tables below, with the levels defined in `rules.py`. The Neo4j columns of the probe tables are empty: that probe run stopped on an error in my script (see Method and limits). The Neo4j warning for an unknown name quoted below is from the log of that run, written before it stopped.

| | schema catalog | read-only mode that refuses a write | limit that raises | named parameters, all types | error level 2 on mistake probes |
|---|---|---|---|---|---|
| SQLite by hand | yes (`sqlite_schema`, `PRAGMA`) | yes (`query_only`) | no | yes | see table |
| GraphQLite | no procedure; a scan with `MATCH (n) RETURN DISTINCT labels(n)` | refuses a write, message `Failed to create node` (level 0), reads work on a read-only file | no (40,000 rows and an 8,000,000 row product returned) | yes | 0 of 8: syntax and unknown function name the place or token (level 1); an unknown label, type or property, a wrong argument type and a missing parameter raise nothing |
| LadybugDB | yes (`show_tables`, `table_info`) | yes (`read_only=True`, level 1) | the one second timeout did not fire on a count that returned at once; no row limit | yes | 0 of 8: 6 name the token or the position (level 1), a wrong argument type and a missing parameter raise nothing |
| cypher-to-sql | no procedure; a scan, as above | yes, by default, before any SQL, and the message names the fix | yes for rows (`maxResultRows`, message says `Add LIMIT to the query`); the time limit is checked between statements and did not stop one | yes | 3 of 8 (`Did you mean RETURN?`, the list of supported functions, the rewrite for `COUNT { }`); 5 of 8 at level 1 or 2 |

By the rule written before the run, no tool passes agent use: the closest is cypher-to-sql (read-only, a limit that raises, hints), which has no catalog and reaches level 2 on 3 of 8 probes, under the half the rule asks for. An unknown label, relationship type or property raises no error in GraphQLite and cypher-to-sql, as in Neo4j (which adds a warning notification: `The label ... does not exist ... Verify that the spelling is correct`); LadybugDB and SQLite raise an error that names the unknown word, which is the more useful behaviour for an agent.

@@ BORROW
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
2. cypher-to-sql over views: first the rerun of its views arm with the fixed harness, then views with indexes, with `INSTEAD OF` triggers for writes, and with declared property types; its speed over views is not measured.
3. The combination the [graph storage note](graph-storage-designs.md) recommends (the mapping plus generic tables for invented names) against GraphQLite and cypher-to-sql on the same cases, so that generic tables are judged by the same table.
4. Scale: graphs of thousands of nodes, to see whether the correct tools stay correct and what the `maxRowsPerStep` and depth limits do to a deep path.
5. The cases where Neo4j on `CYPHER 5` and `CYPHER 25` differ, so that the reference is not a moving target.
6. Each silent difference above as a named test in the engine's own suite, with the Neo4j answer stored as the expected file ([#43](https://github.com/humemai/humemdb/issues/43)).
