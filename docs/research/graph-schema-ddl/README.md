# Declaring a graph schema in graph terms

Research note for [#511](https://github.com/humemai/humemdb/issues/511), written 2026-12-11. Related: #510 (traversal indexes), the open graph rows of the [decision table](../../README.md#decided-on-2026-11-30) ([graph first use](../graph-first-use.md), [graph storage designs](../graph-storage-designs.md)). No engine code. The recommendations are open until the owner decides.

## The answer

- Accept LadybugDB-style graph-table DDL as the one primary form: `CREATE NODE TABLE`, `CREATE REL TABLE`, `ALTER TABLE`, `DROP TABLE`. It is the only candidate that declares types, keys and relationship endpoints in one statement per label, so each statement compiles to one SQLite table plus the foreign keys and #510 indexes.
- Accept the Neo4j constraint statements `CREATE CONSTRAINT ... IS UNIQUE | NODE KEY | IS :: TYPE` as a second form, but only as an alias that adds a key or a type to a label that is already declared, because agents write them unprompted (23 of 30 samples) and they are how a key is added later. Where one names a label with no declaration, the refusal gives the `CREATE NODE TABLE` statement that fixes it.
- Do not accept a graph type (`ALTER CURRENT GRAPH TYPE SET`, ISO GQL `CREATE GRAPH TYPE`) now. Agents write it correctly with a hint, but never unprompted (0 of 30), the standard form is not verifiable without the paid standard, and it restates the whole schema on every change.

## Survey

Read on 2026-12-11 from each project's own current documentation unless marked. "Impl." is whether the syntax runs in a shipping system.

| system | schema DDL | types and keys | relationship endpoints | evolution | impl. |
| --- | --- | --- | --- | --- | --- |
| Neo4j constraints ([docs](https://neo4j.com/docs/cypher-manual/current/schema/constraints/create-constraints/)) | `CREATE CONSTRAINT n FOR (p:L) REQUIRE ...`, per rule | `IS :: TYPE` (also unions), `IS NODE KEY`, `IS RELATIONSHIP KEY`, `IS UNIQUE`, `IS NOT NULL`; type, existence and key are Enterprise only | none on that page (every relationship example uses `()-[r:T]-()`) | a constraint is dropped and recreated (my inference); the page says nothing on changing a type | yes |
| Neo4j graph type ([docs](https://neo4j.com/docs/cypher-manual/current/schema/graph-types/), [element types](https://neo4j.com/docs/cypher-manual/current/schema/graph-types/set-graph-types/)) | `ALTER CURRENT GRAPH TYPE SET { (p:Person => {id :: INTEGER NOT NULL}) REQUIRE (p.id) IS KEY, ... }` | `prop :: TYPE`, `IS KEY`, `IS UNIQUE`, `NOT NULL` | `(:Resident)-[:LIVES_IN => {since :: DATE NOT NULL}]->(c)` | [alter element types](https://neo4j.com/docs/cypher-manual/current/schema/graph-types/alter-element-types/): restate the element type with the added property, or `DATE` to `ANY`; open by default (undeclared names stay free) | yes, Cypher 25, Enterprise; introduced 2026.02, "generally available starting in 2026.06" per the docs page (the 2026.02 launch post still called it preview, older source) |
| ISO GQL 39075:2024 | graph types (`CREATE GRAPH TYPE`) with node and edge types | key label sets, property types | edge types name source and destination | standard text not read (paywalled) | the one open-source implementation I found, `selene-db-gql`, is a small crate of unknown authorship and shows `CREATE NODE TYPE` and `CREATE EDGE TYPE`, not `CREATE GRAPH TYPE` (weak source); the syntax I recall comes from the [PG-Schema paper](https://arxiv.org/abs/2211.10962) (2022, a proposal that says it goes beyond GQL) |
| SQL/PGQ ISO 9075-16:2023 | `CREATE PROPERTY GRAPH` over existing tables | keys and columns are the tables' | `SOURCE KEY ... REFERENCES` | none: redefine (`CREATE OR REPLACE`) | Oracle 23ai, Spanner Graph, DuckPGQ; PostgreSQL reverted it on 2026-09-07 (from [graph first use](../graph-first-use.md), code-read there); it declares nothing a graph user can create tables from |
| LadybugDB ([create table](https://docs.ladybugdb.com/cypher/data-definition/create-table/), [alter](https://docs.ladybugdb.com/cypher/data-definition/alter/)) | `CREATE NODE TABLE User(name STRING, age INT64 DEFAULT 0, PRIMARY KEY (name))`; `CREATE REL TABLE Knows(FROM User TO User, FROM User TO City, since DATE)` | `STRING`, `INT64`, `DATE`, `TIMESTAMP`, `BLOB`, `SERIAL`; a primary key is required on a node table (`STRING`, numeric, `DATE`, `BLOB`); none on relationships | `FROM a TO b`, several pairs allowed; multiplicity `MANY_ONE` and so on | `ALTER TABLE User ADD grade INT64 [DEFAULT 40]`, `DROP age`, `RENAME age TO grade`; changing a type is not documented | yes (official project LadybugDB, package `ladybug`) |
| Memgraph ([constraints](https://memgraph.com/docs/fundamentals/constraints)) | `CREATE CONSTRAINT ON (n:L) ASSERT ...` | `EXISTS`, `IS UNIQUE` (composite), `IS TYPED INTEGER` (one type per label and property) | none | drop and create (inferred); `schema.assert()` for existence and unique, not types | yes |
| FalkorDB ([constraint create](https://docs.falkordb.com/commands/graph.constraint-create.html)) | `GRAPH.CONSTRAINT CREATE g UNIQUE\|MANDATORY NODE L PROPERTIES 1 p` | unique (needs an exact-match index first), mandatory; no types | none | asynchronous creation; no alter documented on the page | yes |
| Apache AGE ([graphs](https://age.apache.org/age-manual/master/intro/graphs.html)) | `create_vlabel('g','L')`, `create_elabel`, or implicit on write | `agtype` JSON-like, no property types or keys on that page | none | not covered | yes |
| DuckPGQ | `CREATE PROPERTY GRAPH` (SQL/PGQ) | the tables' | `SOURCE`/`DESTINATION ... REFERENCES` | `CREATE OR REPLACE`; `ALTER` "to be supported" (from the [graph first use](../graph-first-use.md) note; the docs URL I tried now returns 404, not re-read) | yes (extension) |
| openCypher | no schema DDL in the openCypher language; constraints are vendor syntax. An [LDBC proposal](https://ldbcouncil.org/docs/papers/LDBC-Open-Access-External-Paper-OAEP-2023-03--Cypher-schema-constraints-proposal.DOI.10.54285_ldbc.KKHM1756.pdf) (2023) exists, seen only as a search hit, not read | | | | not verified |

What the survey says: two families. Constraint systems (Neo4j, Memgraph, FalkorDB) add rules to names that come into being by writing, so they have no endpoints and no table to compile. Declaration systems (LadybugDB, Neo4j graph type, GQL graph type) name each label, its typed properties, its key and its endpoints. Only LadybugDB's is one statement per label with an incremental `ALTER`.

## Agent measurement

Five graph tasks ([tasks.py](tasks.py): people and cities, documents, agent memories, shop, projects), each stated in plain words with property types, a key per label and the relationships. Models `claude-haiku-5-5` and `claude-sonnet-5-5`, default temperature, 3 samples per cell, system prompt "The database speaks Cypher. Declare the schema first." Cell (a): no syntax hint, record the form chosen. Cell (b): one paragraph of hint for one form ([hints.py](hints.py)), 3 forms. Raw outputs are in [raw/](raw/), the scorer in [score.py](score.py), the ledger in [ledger.jsonl](ledger.jsonl).

### Forms with a one-paragraph hint

| form | model | well-formed | typed (mean share of properties) | keyed | endpoints declared |
| --- | --- | --- | --- | --- | --- |
| graph type (`ALTER CURRENT GRAPH TYPE SET`) | haiku-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| graph type (`ALTER CURRENT GRAPH TYPE SET`) | sonnet-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| graph-table DDL (`CREATE NODE TABLE`) | haiku-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| graph-table DDL (`CREATE NODE TABLE`) | sonnet-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| Neo4j constraints | haiku-5-5 | 15/15 | 1.00 | 15/15 | not expressible |
| Neo4j constraints | sonnet-5-5 | 15/15 | 1.00 | 15/15 | not expressible |

### Unprompted choice

| model | graph-table DDL | Neo4j constraints | samples |
| --- | --- | --- | --- |
| haiku-5-5 | 0 | 15 | 15 |
| sonnet-5-5 | 7 | 8 | 15 |

Quality of the unprompted statements, by the same scorer:

| model | chosen form | samples | well-formed | typed (mean) | keyed |
| --- | --- | --- | --- | --- | --- |
| sonnet-5-5 | graph-table DDL | 7 | 7/7 | 1.00 | 7/7 |
| haiku-5-5 | Neo4j constraints | 15 | 15/15 | 0.98 | 15/15 |
| sonnet-5-5 | Neo4j constraints | 8 | 8/8 | 1.00 | 8/8 |

Scorer rules (statements are the code block split on `;`, comments and backticks removed):

- well-formed: every statement matches the form's grammar (regexes in `score.py`), no statement of another form, at least one node and one relationship declaration.
- typed: share of the task's properties (node and relationship) declared with a type of the form's type list. The family (`DATE` against `INT64`) is not checked.
- keyed: every node label of the task has a key (`PRIMARY KEY`, `NODE KEY` or `UNIQUE`, `IS KEY`).
- endpoints: every relationship type declared with the right source and target labels, both declared as nodes. Neo4j constraints have no endpoint syntax, so that cell is "not expressible" by construction.
- Choice: the first DDL keyword found (`CREATE NODE|REL TABLE`, `GRAPH TYPE`, `CREATE CONSTRAINT`, and so on). No sample chose a form with no DDL, so the "no DDL, just CREATE" path of the open graph never came up here: the prompt asks for a declaration.

How to read it, observed against inferred:

- Observed: with a one-paragraph hint all three forms are written correctly by both models, in every sample, so well-formedness does not separate the forms (ceiling effect, 5 tasks of 2 to 3 labels each). Haiku never reached for graph-table DDL unprompted and always wrote Neo4j constraints; Sonnet split between the two. Nobody wrote a graph type, SQL tables, or SQL/PGQ unprompted.
- Observed: the one thing the hint cannot change is what the form can say. Constraints cannot name relationship endpoints, so for them the endpoint column is empty whatever the model does.
- Inferred, not measured: a statement in a form with training data (constraints) is the likelier unprompted guess, so HumemDB should recognise it and answer with the fix instead of a syntax error.
- Not measured: evolution tasks (add a property, change a type, add a key later), multi-label nodes, harder schemas, a refusal-driven repair loop. The hints were written by me, so the scores show the forms are easy to follow, not that the hint wording is neutral.

Spend of the first measurement: 0.51 USD of the 10 USD cap; the repair loop adds 0.15 USD (total 0.66 USD, `ledger.jsonl`) (haiku 0.10/0.50 and sonnet 2/10 USD per million tokens, input/output, from the Claude API skill table dated 2026-11-03; usage counts come from the API responses).

## Repair loop: what an agent does after a refusal (added 2026-12-11)

Question: agents write Neo4j constraints unprompted. If HumemDB answers them, does one round get the agent to a full graph-table schema (typed properties, keys, endpoints)? Two designs, wording fixed before the run (`repair.py` builds these texts from each agent's own constraints):

Variant A, a constraint on an undeclared label is refused, each statement gets one line:

```
Refused: `<the statement>`. The label `<L>` has no declaration, so a constraint on it has nothing to attach to. Declare the label first: `CREATE NODE TABLE <L>(<column> <type>, ..., PRIMARY KEY (<key>));` Then run the constraint again if you still want it.
Refused: `<the statement>`. The relationship type `<T>` has no declaration. Declare it with the node tables at its two ends: `CREATE REL TABLE <T>(FROM <source label> TO <target label>, <property> <type>, ...);`
```

The columns come from the agent's `IS :: TYPE` constraints (`INTEGER` is `INT64`, `FLOAT` is `DOUBLE`, `BOOLEAN` is `BOOL`, the date and time types are `DATE` or `TIMESTAMP`), the key from its `IS UNIQUE` or `NODE KEY`. The endpoints cannot come from a constraint, so they stay as the placeholders `<source label>` and `<target label>`.

Variant B, a constraint on a node label is accepted and declares the node table (the first accepted statement of a label also reports the `CREATE NODE TABLE` it made, same text as above); only a relationship constraint is refused with the second line above. A relationship type that the agent never wrote a constraint for is never mentioned, because nothing was refused.

Method: the 23 unprompted samples that chose constraints (Haiku 15, Sonnet 8) get the feedback as a user turn after their own answer and answer once. The 7 Sonnet samples that already wrote graph-table DDL are counted as full with no repair. In the repaired output a `CREATE CONSTRAINT` is accepted and ignored, `ALTER TABLE ... ADD` adds a column, a second `CREATE NODE TABLE` for a table variant B already made is ignored, and any other statement makes the schema not well-formed. "Full" means the scorer above gives well-formed, every property typed, every label keyed and every relationship with endpoints. Raw feedback and answers: [raw_repair/](raw_repair/), scores [repair_scores.json](repair_scores.json).

| variant | model | samples | started from constraints | refused statements per such sample | full schema with no repair (started with graph-table DDL) | full after one round | not full after one round | share full within one round |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | haiku-5-5 | 15 | 15 | 10.2 of 10.2 | 0 | 13 | 2 | 87% |
| A | sonnet-5-5 | 15 | 8 | 13.4 of 13.4 | 7 | 8 | 0 | 100% |
| B | haiku-5-5 | 15 | 15 | 1.1 of 10.2 | 0 | 9 | 6 | 60% |
| B | sonnet-5-5 | 15 | 8 | 1.5 of 13.4 | 7 | 8 | 0 | 100% |

| variant | model | not full: endpoints missing | not full: a property untyped or renamed |
| --- | --- | --- | --- |
| A | haiku-5-5 | 0 | 2 |
| A | sonnet-5-5 | 0 | 0 |
| B | haiku-5-5 | 4 | 2 |
| B | sonnet-5-5 | 0 | 0 |

What the table shows (observed): with variant A both models repair in one round in 21 of the 23 constraint samples; the two Haiku failures are `shop` samples where the agent had itself renamed `joined` to `date_joined`, so the refusal text copied a property the task did not name (an agent-side deviation that the repair could not see). With variant B, Sonnet gets there equally, but Haiku misses 4 samples on endpoints: in `people` and `projects` the agent wrote no constraint for a property-less relationship (`LIVES_IN`, `OWNS`), so B had nothing to refuse and the schema stayed without that relationship. B also makes the agent read 1.1 and 1.5 refusals per sample instead of 10.2 and 13.4 lines (A repeats the same fix once per statement of a label), so a per-label refusal in A would shrink that text too; that variant was not run.

Inferred: a design that accepts a node constraint is cheaper to talk to but leaves relationships to luck, because only a refusal triggers the endpoint declaration. A refusal that names the whole schema to declare is what makes the agent restate it with endpoints.

## Recommendation

### Primary form

```
CREATE NODE TABLE person(id INT64, name STRING, birth_year INT64, PRIMARY KEY (id));
CREATE NODE TABLE city(id INT64, name STRING, PRIMARY KEY (id));
CREATE REL TABLE lives_in(FROM person TO city);
CREATE REL TABLE knows(FROM person TO person, since DATE);
```

Why this one: it is the only candidate where one statement per label states type, key and endpoints, which is exactly what a SQLite table with a foreign key needs; the constraint family cannot say endpoints and the graph type restates everything per change. Both models wrote it correctly with a paragraph. Its keywords are LadybugDB's, a peer engine whose users and agents will bring them. "Table" in the keyword is the engine's word for a label; HumemDB documents it as "the label's table", and the user never writes SQL. v1 limits, each refused with the fix named: one `FROM ... TO` pair per relationship type (several pairs: declare one type per pair, or use the open graph), a primary key required on node tables (as LadybugDB), no primary key on relationships.

### Mapping onto SQLite

| declaration | compiled to |
| --- | --- |
| `CREATE NODE TABLE person(id INT64, name STRING, PRIMARY KEY (id))` | `CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)` (a single `INT64` key is the rowid alias; other key types get `UNIQUE NOT NULL`). `INT64` is INTEGER, `DOUBLE` REAL, `STRING` TEXT, `BOOL` INTEGER with a check, `DATE` and `TIMESTAMP` as the [dates](../../dates.md) note says |
| `CREATE REL TABLE knows(FROM person TO person, since DATE)` | `CREATE TABLE knows(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id), since TEXT)`, edge identity is the rowid, so parallel edges are allowed as in Cypher |
| traversal indexes (#510) | `CREATE INDEX` on `src` and on `dst`, both made by the same statement, recorded in `humemdb_objects` as HumemDB's own, dropped with the label |
| the mapping | a `CREATE PROPERTY GRAPH` record is written in the same transaction, so `Connection.property_graph()` reads back what was declared and mapped reads are unchanged |

All of it runs in one transaction. Foreign keys are enforced (`PRAGMA foreign_keys` on), so a `CREATE` of a relationship to a missing node fails with an error that names the missing endpoint. `DROP TABLE person` is refused while a relationship type references it, naming those types.

### Second form: Neo4j constraints as an alias

`CREATE CONSTRAINT p FOR (n:person) REQUIRE n.email IS UNIQUE` adds a unique index to a declared label (the way to add a key after the fact, since SQLite cannot add a primary key later); `REQUIRE n.age IS :: INTEGER` is accepted when it matches the declared type and refused with the `ALTER TABLE` that changes it otherwise; `IS NODE KEY` on a declared key is a no-op. On an undeclared label the statement is refused (variant A of the repair loop) with the `CREATE NODE TABLE` that would make it, built from the agent's own constraints; I chose refusing over accepting the constraint and creating the table (variant B) because one repair round reached a full schema in 28 of 30 samples with A against 24 of 30 with B, the B misses being relationships that no constraint mentioned. The open graph stays the answer for a user who wants no table. I do not recommend more aliases: every extra form is another set of refusal paths.

### Coexistence with the open graph

Declared names win and are never in the open graph. A declaration for a name that already has open nodes is refused with the count and two fixes (another name, or delete the open ones); moving open nodes into the new table is a separate design, and the decided row says the move may change ids, so it must not be implicit. A `MATCH` on a declared name reads the table; on an undeclared name it reads the open graph if one exists, else returns nothing with the notice the decided row requires. A relationship between a declared label and an open node is the open question the decision table already lists (the mixed edge is not built or measured); declaring both ends removes it.

### Schema evolution

| change | statement | compiled to |
| --- | --- | --- |
| add a property | `ALTER TABLE person ADD grade INT64 [DEFAULT 0]` | `ALTER TABLE ... ADD COLUMN` (cheap in SQLite) |
| drop or rename a property | `ALTER TABLE person DROP grade`, `RENAME grade TO level` | `DROP COLUMN`, `RENAME COLUMN` (SQLite 3.35+) |
| add a key later | `CREATE CONSTRAINT ... IS UNIQUE` | unique index (a primary key cannot be added) |
| change a type | not in v1: refused naming the fix, add a new property, copy with a `SET`, drop the old one. LadybugDB does not document a type change either; Neo4j graph types do (`DATE` to `ANY`) | a later `ALTER ... TYPE` would be SQLite's table rebuild in a transaction |
| add a label or type | another `CREATE` statement | new table, FKs, indexes |

Open items for the owner, not decided here: whether `ALTER ... TYPE` as a rebuild is in v1, and whether the migration of open nodes into a declared table (and its id change) is built.

## Sources and weak points

- Read 2026-12-11, official docs: Neo4j (constraints, create constraints, graph types, set and alter element types), LadybugDB create table and alter, Memgraph constraints, FalkorDB constraint create, Apache AGE graphs. The Neo4j constraints overview page and create page were read through a page summariser, so exact wording is its quote of the page.
- Not read: the ISO standards (paywalled), the LDBC proposal, DuckPGQ docs (404), the PostgreSQL reversal (taken from the earlier note).
- Weak: `selene-db-gql` (small crate, unknown authorship, in a search excerpt), the PG-Schema paper is a 2022 proposal.
- Hint text, tasks and scorer are mine; the scorer was fixed once after a first run (backtick-quoted identifiers, and a property-less relationship written without `=>`, both accepted) and the results above are from the final scorer on the unchanged raw outputs.
