# Thinking in graphs over one SQLite file: three designs, tried

Research note, 2026-11-30, for [#32](https://github.com/humemai/humemdb/issues/32) (with [#15](https://github.com/humemai/humemdb/issues/15), [#33](https://github.com/humemai/humemdb/issues/33), and [#35](https://github.com/humemai/humemdb/issues/35)). The SQL is written by hand and run on SQLite 3.54.1. Nothing here is in the product and nothing is decided. This file is written by `experiments/graph-storage/render.py` from `experiments/graph-storage/results/`; change the script, not the file.

**Question.** How can a user think in graphs while the source of truth stays one SQLite file that is also good to use from SQL? I tried three designs on an agent memory (people, sessions, messages, facts that get superseded, tools, and relationship types a model makes up). The user starts with six tables of their own.

The [graph-first use note](graph-first-use.md) ([#62](https://github.com/humemai/humemdb/issues/62)) weighs the same choice from other systems' documents and code; this note runs it. The [storage prior art note](storage-prior-art.md) ([#430](https://github.com/humemai/humemdb/issues/430)) surveys how other systems store a graph on relational and embedded engines, and lists designs this note does not measure. **The letters differ:** its B (a table per new name) is C here, its C (generic tables only) is B here, and its D (mapped tables and an open graph) is the combination I recommend below.

## The choice

|  | A: mapping over your tables ([today's plan](cypher-mapping.md)) | B: generic tables | C: graph first, typed tables |
|---|---|---|---|
| A label or relationship type the agent invents | refused until a person adds a table and a mapping entry | rows in `node`, `node_label`, and `edge`; no schema change | a new table, made by the compiler |
| What a SQL user reads | their own tables | three generic tables and JSON paths | typed tables, joined through a registry (`_node`, which numbers every node) |
| What the database checks | your keys and constraints (references only with foreign keys on) | relationship ends exist, properties are a JSON object | your tables as in A, relationship ends, flags and lists; no unique names for invented labels |
| What fails first | the agent cannot say anything new | no types and no unique name per label; a renamed key gives an empty answer, not an error | SQLite's naming rules, then the size of the schema |

I also measured **C2**, a variant of C: a new label still makes a table, all relationships live in one `_edge` table, and a new type makes a table for its properties only.

### One request, three designs

`Allergen` appeared a moment ago and `ALLERGIC_TO` is new.

```cypher
MATCH (p:Person {name: 'Ada'}), (a:Allergen {name: 'peanut'})
CREATE (p)-[:ALLERGIC_TO {severity: 'high', confirmed: true, tags: ['food', 'epipen']}]->(a)
```

**A.** On the starting tables the SQL does not compile (`no such table: allergen`). A person writes this first, and declares the two new mapping entries:

```sql
CREATE TABLE allergen (name TEXT PRIMARY KEY);
CREATE TABLE allergic_to (id INTEGER PRIMARY KEY, person_id INTEGER NOT NULL REFERENCES person(id), allergen_name TEXT NOT NULL REFERENCES allergen(name), severity TEXT, confirmed INTEGER CHECK (confirmed IN (0, 1)), tags TEXT CHECK (tags IS NULL OR json_valid(tags)));
CREATE INDEX allergic_to_person ON allergic_to(person_id);
CREATE INDEX allergic_to_allergen ON allergic_to(allergen_name);
```

Then it compiles to:

```sql
SELECT p.id, a.name
  FROM person p, allergen a
  WHERE p.name = 'Ada' AND a.name = 'peanut';
INSERT INTO allergic_to (person_id, allergen_name, severity, confirmed, tags)
  VALUES (?, ?, 'high', 1, json_array('food', 'epipen'));
```

A SQL user asks who is allergic to what:

```sql
SELECT p.name, a.allergen_name, a.severity
FROM allergic_to a JOIN person p ON p.id = a.person_id
```

**B.** No schema change. The statement compiles to:

```sql
SELECT p.id, a.id
  FROM node p
  JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person', node a
  JOIN node_label l_a ON l_a.node_id = a.id AND l_a.label = 'Allergen'
  WHERE p.props ->> 'name' = 'Ada' AND a.props ->> 'name' = 'peanut';
INSERT INTO edge (type, src, dst, props)
  VALUES ('ALLERGIC_TO', ?, ?, json_object( 'severity', 'high', 'confirmed', json('true'), 'tags', json_array('food', 'epipen')));
```

The SQL user:

```sql
SELECT p.props ->> 'name', a.props ->> 'name', e.props ->> 'severity'
FROM edge e JOIN node p ON p.id = e.src JOIN node a ON a.id = e.dst
WHERE e.type = 'ALLERGIC_TO'
```

**C.** The compiler changes the schema, then writes (`_kind` and `_edge_type` are its own catalog):

```sql
INSERT INTO _kind (tbl, col, kind)
  VALUES (?, ?, ?);
INSERT INTO _kind (tbl, col, kind)
  VALUES (?, ?, ?);
CREATE TABLE "ALLERGIC_TO" (eid INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, "severity" ANY, "confirmed" ANY CHECK ("confirmed" IN (0, 1)), "tags" ANY CHECK (json_valid("tags"))) STRICT;
CREATE INDEX "ALLERGIC_TO.src" ON "ALLERGIC_TO"(src);
CREATE INDEX "ALLERGIC_TO.dst" ON "ALLERGIC_TO"(dst);
CREATE TRIGGER "_ends_ALLERGIC_TO" BEFORE INSERT ON "ALLERGIC_TO" ...;  -- body in results/
CREATE TRIGGER "_cut_ALLERGIC_TO" AFTER DELETE ON _node ...;  -- body in results/
INSERT INTO _edge_type (type)
  VALUES (?);
SELECT np.nid, na.nid
  FROM person p
  JOIN _node np ON np.tbl = 'person' AND np.key = p.id, "Allergen" a
  JOIN _node na ON na.tbl = 'Allergen' AND na.key = a._id
  WHERE p.name = 'Ada' AND a.name = 'peanut';
INSERT INTO "ALLERGIC_TO" ("src", "dst", "severity", "confirmed", "tags")
  VALUES (?, ?, ?, ?, ?);
```

The SQL user (`src` and `dst` are registry numbers, not the ids of the tables):

```sql
SELECT p.name, a.name, e.severity FROM "ALLERGIC_TO" e
JOIN _node s ON s.nid = e.src AND s.tbl = 'person' JOIN person p ON p.id = s.key
JOIN _node d ON d.nid = e.dst AND d.tbl = 'Allergen' JOIN "Allergen" a ON a._id = d.key
```

## Recommendation (open)

1. Keep **A** as the model for every label and type that a person declared. It is the only design where existing rows stay the truth with no copy, no trigger on the user's tables, and ids a SQL user already knows.
2. A alone is not enough if the agent may invent names: 10 of the 14 writes in this workload needed schema that did not exist.
3. For invented names I would add **B's generic tables as a second source in the same mapping**, and move a name into a typed table only when a person asks. Model output then never becomes schema, so it never meets SQLite's naming rules or limits. This is design D of the graph-first use note, which I reach here from measurements of its parts. As there, the tables should exist only when someone asks for them.
4. I would **not take C** as written: its schema grows with every invention (7,542 objects at 1,000 types), and untyped patterns outgrow one statement. **C2** is the better typed form if readable per-type tables matter more than accepting every name.

**Not built, not measured:** the combination in item 3. Its parts are measured here, the joins between them are not. A relationship in a generic table that points at a row of your table needs a way to name that row (C's registry and its triggers, or a table and key pair on the relationship), so it inherits part of C's cost and the wrong-node mistake below. The graph-first use note asks for a prototype of it before it is built, and this note covers only a part: one of its two ways to join a mapped row (a registry with triggers), under writes from plain SQL. The table and key pair, and a comparison with GraphQLite or LadybugDB, are not done.

**To decide:**

- May a Cypher write create a label, type, or property that the schema does not have? I recommend yes, into generic tables.
- Is that compatible with "the graph is a mapping over your tables" in the [product note](product-note.md)? I recommend yes for invented data only, with the generic tables listed as HumemDB's own.

## What I measured

|  | A | B | C | C2 |
|---|---|---|---|---|
| Steps (of 20) that need a person to change the schema first | 13 (10 writes, 3 reads) | 0 | 0 | 0 |
| Results equal to the in-memory graph | 15 of 20 with `confidence REAL`; 20 with an untyped column | 20 of 20 | 20 of 20 | 20 of 20 |
| Schema statements during the 20 steps | 21 by a person, plus 8 mapping entries | 0 | 24 by the compiler | 12 by the compiler |
| SQL statements that are not schema statements | 47 | 46 | 63 | 71 |
| Table accesses in the query plans (a join of k tables counts k) | 111 | 132 | 317 | 193 |
| Rows changed, trigger work included | 24 | 35 | 35 | 40 |
| Virtual machine steps (16 nodes, so mostly fixed costs) | 10,311 | 8,513 | 9,769 | 10,772 |
| SQL user, who is allergic to what: table accesses | 2 | 3 | 5 | 6 |
| SQL user, add a message: statements / VM steps | 1 / 44 | 4 / 306 | 1 / 95 | 1 / 97 |
| Invented names refused (of 7 cases) | not run: the mapping can rename | 0 | 6 | 6 |
| At 1,000 types: schema objects | 10,015 | 12 | 7,542 | 3,548 |
| At 1,000 types: schema memory per connection, KB | 3,080 | 13 | 5,405 | 2,129 |
| At 1,000 types: first query on a new connection, ms (indicative) | 11.56 | 0.05 | 9.77 | 3.77 |
| At 1,000 types: untyped path `*1..3`, VM steps | host loop only: 72,746 (3 statements) | 17,550 (1 statement) | host loop only: 948,615 (12 statements) | 17,550 (1 statement) |
| At 1,000 types: delete one node, VM steps | 449 | 457 | 19,181 | 432 |

The A columns of the 1,000 type rows assume that a person already wrote the 10,000 schema statements (500 labels, one table for every type and label pair).

## Where each design fails

### A: mapping over your tables

- The agent cannot add anything. In the 20 steps a person wrote 21 schema statements and 8 mapping entries. A type between three label pairs (`MENTIONS`) needed three tables.
- Declared column types change values. The text `'0.95'` written to the `REAL` column became the number 0.95, and the later numeric filter returned one row too many. A column without a type kept it.
- Plain SQL connections have foreign keys off. Deleting a person then left 10 relationships pointing nowhere, and Cypher silently stops seeing them.
- Labels beyond one per table need tables that share a key, which is outside the [version 0 subset](cypher-subset.md) (steps 9 and 10 go beyond it). With foreign keys off, a reused id inherits the old label.
- A relationship stored as a foreign key column holds one target. Cypher allows a second `SUPERSEDED_BY` from the same fact; this design has to refuse it (by construction, not run).
- Triggers on the user's tables could close the dangling references, as they do in B. Today's plan adds none, and I added none.
- Strengths: a SQL user reads and writes the tables they know, and their own ids work as relationship ends.

### B: generic tables

- No unique name per label. A second Ada was accepted. While labels live in their own table, SQLite refuses the obvious partial unique index (`subqueries prohibited in partial index WHERE clauses`). A trigger or a label column on the node row could do it; I built neither.
- No types. Plain SQL stored `'yes'` in a flag. A renamed property key made the query return no rows and no error.
- An expression index serves only the same expression: `props ->> 'name'` took 13 VM steps on 10,000 nodes, `json_extract(props, '$.name')` took 40,010 (a full scan).
- SQL users work harder: current facts took 5 table accesses against 2, and adding a message took 4 statements.
- `node.id` is not the `id` property. Linking "person 2 to tool 1" by number linked the wrong node.
- Tables that already exist are not in the graph unless they are copied (by construction), which is the main reason it cannot replace A.
- It needs its triggers: they, not foreign keys, kept plain SQL deletes clean.
- Strengths: all 7 invented names stored, booleans, lists, and mixed value types kept, no schema change, and the same schema memory at 1,000 types as at 10 (its steps follow the neighbourhood, not the number of names).

### C: graph first, typed tables

- SQLite names are not Cypher names. 6 of 7 cases were refused: types that differ in case, a label that differs in case from a table, a label and a type with one name, `Name` beside `name`, a property called `src` (a column name my design takes for itself), and a label starting with `sqlite_`. Mangled table names or reserved prefixes would fix most, and cost the readable tables that are the point of C.
- One label takes at most 1,999 properties (`too many columns on sqlite_altertab_Note`). B stored 2,500 keys on one node.
- Model output becomes schema, including new columns on the user's own tables (`last_seen` and `pronouns` on `person`). Every name has to be quoted correctly in table definitions and trigger bodies; one hostile name was tested and stayed a name.
- One `DROP TABLE` of a relationship type from plain SQL broke every later node delete and column rename, because a trigger still names the table.
- Cost grows with names: a node delete runs one trigger per type (19,181 VM steps and 1,188 KB for the prepared statement at 1,000 types, against 457 steps in B).
- An untyped pattern is a `UNION ALL` over every type. At 1,000 types one hop needs 4 statements, and the untyped path needs a loop in the host program.
- A second label lives in `_label`, not in a table: a SQL user finds no `Agent` table, and which tables a label query reads depends on the data.
- Triggers go on the user's tables. The identity of a node is a registry number, and using a table's own id as a relationship end silently linked the wrong node.
- Trigger details matter: with the obvious registry trigger, `INSERT OR REPLACE` of a person lost 3 relationships. The version used here keeps them, but a replace that gives a new id still disconnects the person.
- Strengths: one typed table per label and type, `CHECK` constraints on flags and lists, and a failed statement rolls its schema changes back (tested).

### C2: typed tables over one relationship table

- Same naming limits and registry as C. The schema still grows with every name.
- A SQL user needs two inserts for one relationship with properties, and one more join to read it.
- `DROP TABLE` of a type silently drops its properties; the relationships stay.
- A plain SQL delete leaves property rows behind (by construction, not counted). Relationship ids are never reused, so they stay invisible.
- Strength: untyped patterns and paths are the same single statements as in B.

**A design change the growth test forced.** My first C and C2 declared a foreign key on each per-type table. SQLite then visits every such table when a node goes: at 1,000 types one delete took 33,396 VM steps in C and 90,549 in C2. Without those declarations it takes 19,181 and 432, with triggers (C) or the compiler (C2) doing the cleanup. The price is that SQL tools no longer see the references.

## One rule for every design

After `confidence` held `0.9`, `'certain'`, and `'0.95'`, the plain filter `confidence > 0.5` returned facts [1, 2, 3] in all four designs, where Cypher returns [3]: SQLite orders every text above every number. A compiler has to add a type test (`typeof` or `json_type`), and a SQL user has to know to.

## The twenty steps

An agent memory: people, sessions, messages, facts that get superseded, tools, and relationship types a model makes up. The steps run in order. Cells are SQL statements / schema statements / table accesses / VM steps. For A, `+n` is what a person wrote first.

| step | A | B | C | C2 |
|---|---|---|---|---|
| 1. MERGE a node that exists, set a new property | 2 / 0 / 2 / 29 (+1) | 2 / 0 / 3 / 77 | 2 / 1 / 2 / 221 | 2 / 1 / 2 / 243 |
| 2. MERGE a node with a new label | 2 / 0 / 1 / 25 (+1) | 3 / 0 / 5 / 85 | 3 / 5 / 1 / 199 | 3 / 5 / 1 / 201 |
| 3. CREATE a node and two relationships | 2 / 0 / 2 / 57 | 4 / 0 / 8 / 295 | 2 / 0 / 4 / 108 | 2 / 0 / 4 / 110 |
| 4. CREATE a node with a new property | 2 / 0 / 2 / 66 (+1) | 4 / 0 / 8 / 307 | 2 / 1 / 3 / 325 | 2 / 1 / 3 / 349 |
| 5. Supersede a fact | 3 / 0 / 6 / 153 (+1) | 3 / 0 / 9 / 260 | 3 / 1 / 6 / 360 | 3 / 1 / 6 / 382 |
| 6. A relationship type the model invented, with a boolean and a list | 2 / 0 / 2 / 67 (+3) | 2 / 0 / 4 / 128 | 5 / 5 / 4 / 261 | 6 / 1 / 4 / 234 |
| 7. One relationship type between three label pairs | 4 / 0 / 4 / 135 (+9) | 2 / 0 / 9 / 349 | 5 / 5 / 8 / 329 | 6 / 1 / 8 / 399 |
| 8. MERGE a relationship (run twice) | 4 / 0 / 7 / 110 (+2) | 4 / 0 / 11 / 233 | 5 / 5 / 11 / 269 | 6 / 1 / 11 / 248 |
| 9. Two labels: create a node with both, add one to another node | 4 / 0 / 1 / 70 (+2) | 4 / 0 / 6 / 172 | 4 / 0 / 5 / 151 | 4 / 0 / 5 / 153 |
| 10. Read by label | 2 / 0 / 7 / 68 | 2 / 0 / 6 / 76 | 3 / 0 / 10 / 90 | 3 / 0 / 10 / 90 |
| 11. SET += a map that holds a null | 2 / 0 / 2 / 28 (+1) | 2 / 0 / 3 / 83 | 2 / 1 / 2 / 288 | 2 / 1 / 2 / 274 |
| 12. Current facts (a pattern predicate) | 1 / 0 / 3 / 79 | 1 / 0 / 6 / 132 | 1 / 0 / 3 / 79 | 1 / 0 / 3 / 79 |
| 13. Untyped pattern, both directions | 1 / 0 / 13 / 114 | 1 / 0 / 10 / 412 | 6 / 0 / 96 / 1,027 | 6 / 0 / 43 / 1,717 |
| 14. Variable length, one type | 1 / 0 / 7 / 102 | 1 / 0 / 7 / 206 | 1 / 0 / 7 / 102 | 1 / 0 / 7 / 102 |
| 15. Variable length, untyped | 1 / 0 / 27 / 8,812 | 1 / 0 / 13 / 4,965 | 8 / 0 / 130 / 5,538 | 8 / 0 / 56 / 5,627 |
| 16. The same property, now with text | 2 / 0 / 2 / 44 differs | 3 / 0 / 6 / 170 | 2 / 0 / 2 / 44 | 2 / 0 / 2 / 44 |
| 17. A numeric filter over that property | 1 / 0 / 1 / 43 differs | 1 / 0 / 2 / 55 | 1 / 0 / 1 / 33 | 1 / 0 / 1 / 33 |
| 18. DELETE a relationship | 2 / 0 / 4 / 47 differs | 2 / 0 / 6 / 73 | 2 / 0 / 6 / 51 | 3 / 0 / 7 / 71 |
| 19. DETACH DELETE a node | 7 / 0 / 12 / 228 differs | 2 / 0 / 6 / 377 | 4 / 0 / 6 / 243 | 8 / 0 / 12 / 369 |
| 20. DELETE a connected node (Cypher requires an error) | 2 / 0 / 6 / 34 differs | 2 / 0 / 4 / 58 | 2 / 0 / 10 / 51 | 2 / 0 / 6 / 47 |

A differs from step 16 on only because of the converted value. The Cypher and the exact SQL of every step are in `experiments/graph-storage/results/compiled-*.sql`, and the schema each design ends with is in `results/schema-*.sql`.

<details><summary>The Cypher of the twenty steps</summary>

```cypher
// 1. MERGE a node that exists, set a new property
MERGE (p:Person {name: 'Ada'}) ON CREATE SET p.id = 9 ON MATCH SET p.last_seen = '2026-11-30'

// 2. MERGE a node with a new label
MERGE (a:Allergen {name: 'peanut'})

// 3. CREATE a node and two relationships
MATCH (s:Session {id: 2}), (p:Person {name: 'Ada'})
CREATE (m:Message {id: 10, seq: 2, text: 'I moved to Delft and I am allergic to peanuts'}),
       (m)-[:IN_SESSION]->(s), (m)-[:AUTHOR]->(p)

// 4. CREATE a node with a new property
MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'})
CREATE (f:Fact {id: 3, predicate: 'lives_in', object: 'Delft', confidence: 0.9}),
       (f)-[:ABOUT]->(p), (f)-[:SOURCE]->(m)

// 5. Supersede a fact
MATCH (old:Fact {predicate: 'lives_in'})-[:ABOUT]->(:Person {name: 'Ada'}), (new:Fact {id: 3})
WHERE old.id <> 3 AND NOT (old)-[:SUPERSEDED_BY]->()
CREATE (old)-[:SUPERSEDED_BY]->(new) SET old.valid_to = '2026-11-30'

// 6. A relationship type the model invented, with a boolean and a list
MATCH (p:Person {name: 'Ada'}), (a:Allergen {name: 'peanut'})
CREATE (p)-[:ALLERGIC_TO {severity: 'high', confirmed: true, tags: ['food', 'epipen']}]->(a)

// 7. One relationship type between three label pairs
MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'}),
      (a:Allergen {name: 'peanut'}), (t:Tool {name: 'calendar'})
CREATE (m)-[:MENTIONS]->(p), (m)-[:MENTIONS {span: 'peanuts'}]->(a), (m)-[:MENTIONS]->(t)

// 8. MERGE a relationship (run twice)
MATCH (p:Person {name: 'Ada'}), (t:Tool {name: 'calendar'})
MERGE (p)-[r:PREFERS]->(t) ON CREATE SET r.times = 1 ON MATCH SET r.times = r.times + 1

// 9. Two labels: create a node with both, add one to another node
CREATE (:Person:Agent {id: 3, name: 'Botty'});
MATCH (p:Person {name: 'Ada'}) SET p:Customer

// 10. Read by label
MATCH (x:Person:Customer) RETURN x.name, labels(x);
MATCH (x:Agent) RETURN x.name

// 11. SET += a map that holds a null
MATCH (p:Person {name: 'Ada'}) SET p += {city: 'Delft', pronouns: 'she', last_seen: null}

// 12. Current facts (a pattern predicate)
MATCH (:Person {name: 'Ada'})<-[:ABOUT]-(f:Fact) WHERE NOT (f)-[:SUPERSEDED_BY]->()
RETURN f.predicate, f.object ORDER BY f.predicate, f.object

// 13. Untyped pattern, both directions
MATCH (:Person {name: 'Ada'})-[r]-(x)
RETURN type(r), labels(x), coalesce(x.name, x.object, x.text)

// 14. Variable length, one type
MATCH (:Fact {id: 4})-[:SUPERSEDED_BY*1..5]->(g) RETURN g.id, g.object

// 15. Variable length, untyped
MATCH (:Allergen {name: 'peanut'})-[*1..3]-(x)
RETURN DISTINCT labels(x), coalesce(x.name, x.object, x.text, x.title)

// 16. The same property, now with text
MATCH (a:Fact {id: 1}), (b:Fact {id: 2}) SET a.confidence = 'certain', b.confidence = '0.95'

// 17. A numeric filter over that property
MATCH (f:Fact) WHERE f.confidence > 0.5 RETURN f.id

// 18. DELETE a relationship
MATCH (:Person {name: 'Ada'})-[r:ALLERGIC_TO]->(:Allergen {name: 'peanut'}) DELETE r

// 19. DETACH DELETE a node
MATCH (m:Message {id: 10}) DETACH DELETE m

// 20. DELETE a connected node (Cypher requires an error)
MATCH (p:Person {name: 'Ada'}) DELETE p
```

</details>

## What a SQL user sees and writes

| after the 20 steps | A | B | C | C2 |
|---|---|---|---|---|
| tables | 14 | 3 | 15 | 17 |
| indexes | 20 | 5 | 22 | 18 |
| triggers | 0 | 4 | 25 | 21 |

Statements / table accesses / VM steps. Every result matched the reference graph.

| task | A | B | C | C2 |
|---|---|---|---|---|
| current facts about Ada | 1 / 2 / 36 | 1 / 5 / 100 | 1 / 2 / 36 | 1 / 2 / 36 |
| who is allergic to what | 1 / 2 / 14 | 1 / 3 / 93 | 1 / 5 / 46 | 1 / 6 / 58 |
| add a message by Bo | 1 / 0 / 44 | 4 / 4 / 306 | 1 / 2 / 95 | 1 / 2 / 97 |
| add an allergy for Bo | 1 / 0 / 47 | 1 / 4 / 137 | 1 / 4 / 99 | 2 / 4 / 149 |

<details><summary>SQL: current facts about Ada</summary>

A:

```sql
SELECT f.predicate, f.object FROM fact f JOIN person p ON p.id = f.subject_id
WHERE p.name = 'Ada' AND f.superseded_by IS NULL;
```
B:

```sql
SELECT f.props ->> 'predicate', f.props ->> 'object' FROM node p
JOIN node_label pl ON pl.node_id = p.id AND pl.label = 'Person'
JOIN edge a ON a.dst = p.id AND a.type = 'ABOUT'
JOIN node f ON f.id = a.src
WHERE p.props ->> 'name' = 'Ada'
  AND NOT EXISTS (SELECT 1 FROM edge s WHERE s.src = f.id AND s.type = 'SUPERSEDED_BY');
```
C:

```sql
SELECT f.predicate, f.object FROM fact f JOIN person p ON p.id = f.subject_id
WHERE p.name = 'Ada' AND f.superseded_by IS NULL;
```
C2:

```sql
SELECT f.predicate, f.object FROM fact f JOIN person p ON p.id = f.subject_id
WHERE p.name = 'Ada' AND f.superseded_by IS NULL;
```

</details>

<details><summary>SQL: who is allergic to what</summary>

A:

```sql
SELECT p.name, a.allergen_name, a.severity
FROM allergic_to a JOIN person p ON p.id = a.person_id;
```
B:

```sql
SELECT p.props ->> 'name', a.props ->> 'name', e.props ->> 'severity'
FROM edge e JOIN node p ON p.id = e.src JOIN node a ON a.id = e.dst
WHERE e.type = 'ALLERGIC_TO';
```
C:

```sql
SELECT p.name, a.name, e.severity FROM "ALLERGIC_TO" e
JOIN _node s ON s.nid = e.src AND s.tbl = 'person' JOIN person p ON p.id = s.key
JOIN _node d ON d.nid = e.dst AND d.tbl = 'Allergen' JOIN "Allergen" a ON a._id = d.key;
```
C2:

```sql
SELECT p.name, a.name, x.severity FROM _edge e JOIN "ALLERGIC_TO" x ON x.eid = e.eid
JOIN _node s ON s.nid = e.src AND s.tbl = 'person' JOIN person p ON p.id = s.key
JOIN _node d ON d.nid = e.dst AND d.tbl = 'Allergen' JOIN "Allergen" a ON a._id = d.key;
```

</details>

<details><summary>SQL: add a message by Bo</summary>

A:

```sql
INSERT INTO message (id, seq, text, session_id, author_id)
VALUES (11, 2, 'See you', 2, 2);
```
B:

```sql
INSERT INTO node (id, props) VALUES (1000, json_object('id', 11, 'seq', 2, 'text', 'See you'));
INSERT INTO node_label (label, node_id) VALUES ('Message', 1000);
INSERT INTO edge (type, src, dst) SELECT 'IN_SESSION', 1000, s.id FROM node s
JOIN node_label l ON l.node_id = s.id AND l.label = 'Session' WHERE s.props ->> 'id' = 2;
INSERT INTO edge (type, src, dst) SELECT 'AUTHOR', 1000, p.id FROM node p
JOIN node_label l ON l.node_id = p.id AND l.label = 'Person' WHERE p.props ->> 'name' = 'Bo';
```
C:

```sql
INSERT INTO message (id, seq, text, session_id, author_id)
VALUES (11, 2, 'See you', 2, 2);
```
C2:

```sql
INSERT INTO message (id, seq, text, session_id, author_id)
VALUES (11, 2, 'See you', 2, 2);
```

</details>

<details><summary>SQL: add an allergy for Bo</summary>

A:

```sql
INSERT INTO allergic_to (person_id, allergen_name, severity)
VALUES (2, 'peanut', 'low');
```
B:

```sql
INSERT INTO edge (type, src, dst, props)
SELECT 'ALLERGIC_TO', p.id, a.id, json_object('severity', 'low')
FROM node p JOIN node_label pl ON pl.node_id = p.id AND pl.label = 'Person',
     node a JOIN node_label al ON al.node_id = a.id AND al.label = 'Allergen'
WHERE p.props ->> 'name' = 'Bo' AND a.props ->> 'name' = 'peanut';
```
C:

```sql
INSERT INTO "ALLERGIC_TO" (src, dst, severity) SELECT s.nid, d.nid, 'low' FROM person p JOIN _node s ON s.tbl = 'person' AND s.key = p.id,
     "Allergen" a JOIN _node d ON d.tbl = 'Allergen' AND d.key = a._id
WHERE p.name = 'Bo' AND a.name = 'peanut';
```
C2:

```sql
INSERT INTO _edge (type, src, dst) SELECT 'ALLERGIC_TO', s.nid, d.nid FROM person p JOIN _node s ON s.tbl = 'person' AND s.key = p.id,
     "Allergen" a JOIN _node d ON d.tbl = 'Allergen' AND d.key = a._id
WHERE p.name = 'Bo' AND a.name = 'peanut';
INSERT INTO "ALLERGIC_TO" (eid, severity) VALUES (last_insert_rowid(), 'low');
```

</details>

## SQL writes against the graph's assumptions

Plain SQL on a connection with foreign keys off, which is SQLite's default. Where turning them on changes the result, the cell says so. Each case starts from the state after step 12. "Nowhere" means a relationship whose end no longer exists.

| plain SQL does | A | B | C | C2 |
|---|---|---|---|---|
| DELETE a person | **accepted: 10 relationships point nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed | clean: the node and 10 relationships go | **accepted: 7 relationships point nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed | **accepted: 7 relationships point nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed |
| Add a relationship to a row that does not exist | **accepted: 1 relationship points nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed | refused: relationship end does not exist | refused: relationship end does not exist | refused: relationship end does not exist |
| INSERT OR REPLACE a person, same id | relationships kept | relationships kept | relationships kept | relationships kept |
| INSERT OR REPLACE a person by name, with a new id | **accepted: 10 relationships point nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed | no such operation | **accepted: 10 relationships point nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed | **accepted: 10 relationships point nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed |
| Change the key of a person | **accepted: 10 relationships point nowhere**; foreign keys on: refused: FOREIGN KEY constraint failed | refused: the id is the identity of a node | refused: the key is the identity of a node | refused: the key is the identity of a node |
| Add a second person named Ada | refused: UNIQUE constraint failed | **accepted: two people named Ada** | refused: UNIQUE constraint failed | refused: UNIQUE constraint failed |
| Add a second node of an invented label with the same name | refused: UNIQUE constraint failed | **accepted: a second peanut** | **accepted: a second peanut** | **accepted: a second peanut** |
| Delete the newest person (an Agent), then add Eve | **Eve takes the old id and is an Agent**; foreign keys on: refused: FOREIGN KEY constraint failed | clean | clean | clean |
| Link person 2 (Bo) to tool 1 (calendar) by the ids you know | right: `Bo -PREFERS-> calendar` | **wrong node: `Bo -PREFERS-> Ada`** | **wrong node: `Bo -PREFERS-> Ada`** | **wrong node: `Bo -PREFERS-> Ada`** |
| Write the text 'yes' into a boolean | refused: CHECK constraint failed | **accepted: wrong value stored** | refused: CHECK constraint failed | refused: CHECK constraint failed |
| Write text that is not JSON where a list is stored | refused: CHECK constraint failed | refused: CHECK constraint failed | refused: CHECK constraint failed | refused: CHECK constraint failed |
| Rename the column or key `name` of people | Cypher fails: no such column: p.name | **query returns 0 rows, no error** | Cypher fails: no such column: p.name | Cypher fails: no such column: p.name |
| Rename the table `person`, then add a person | Cypher fails: no such table: person | no such operation | Cypher fails: no such table: person | Cypher fails: no such table: person |
| Remove one relationship type, then do unrelated work | the mapping is stale: queries on that type fail | clean: only those relationships go | later node deletes and column renames fail: `no such table` | the relationships stay, their properties are gone |

## Names a model invents

A is left out: its table and column names are the user's choice, and the mapping declares the Cypher name.

| the agent writes | B | C | C2 |
|---|---|---|---|
| relationship types LIKES and Likes | stored | refused | refused |
| label PERSON beside Person | stored | refused | refused |
| a label Prefers beside the type PREFERS | stored | refused | refused |
| property Name beside name | stored | refused | refused |
| a relationship property called src | stored | refused | refused |
| label sqlite_notes | stored | refused | refused |
| type `x'"; DROP TABLE person; --` | stored | stored | stored |
| boolean property `confirmed` set to the text 'maybe' | stored | refused | refused |

## Schema growth

The size of the data stays the same (10,000 nodes, 30,000 relationships) and the number of names changes: T relationship types and T / 2 labels, each type between three label pairs. The wiring changes with T, so compare designs within one column. VM steps and memory repeat exactly. **Times are indicative only** (a laptop doing other work).


**Schema statements needed for the names (A: written by a person)**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 94 | 997 | 5,000 | 10,000 |
| B | 0 | 0 | 0 | 0 |
| C | 75 | 750 | 3,750 | 7,500 |
| C2 | 35 | 350 | 1,750 | 3,500 |

**Schema objects (tables, indexes, triggers)**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 109 | 1,012 | 5,015 | 10,015 |
| B | 12 | 12 | 12 | 12 |
| C | 117 | 792 | 3,792 | 7,542 |
| C2 | 83 | 398 | 1,798 | 3,548 |

**Schema memory per connection, KB**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 36 | 313 | 1,541 | 3,080 |
| B | 13 | 13 | 13 | 13 |
| C | 81 | 565 | 2,716 | 5,405 |
| C2 | 52 | 242 | 1,081 | 2,129 |

**First query on a new connection, ms (indicative)**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 0.24 | 0.77 | 4.52 | 11.56 |
| B | 0.04 | 0.04 | 0.04 | 0.05 |
| C | 0.18 | 0.99 | 4.61 | 9.77 |
| C2 | 0.13 | 0.47 | 1.89 | 3.77 |

**One more relationship type: schema statements, ms (indicative)**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 3, 0.2 | 3, 0.9 | 3, 5.1 | 3, 12.5 |
| B | 0, 0.0 | 0, 0.0 | 0, 0.0 | 0, 0.0 |
| C | 5, 0.4 | 5, 1.3 | 5, 5.7 | 5, 11.6 |
| C2 | 1, 0.2 | 1, 0.6 | 1, 2.2 | 1, 4.3 |

**One hop of one type, VM steps**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 42 (1 statement) | 38 (1 statement) | 38 (1 statement) | 37 (1 statement) |
| B | 34 (1 statement) | 34 (1 statement) | 34 (1 statement) | 34 (1 statement) |
| C | 33 (1 statement) | 33 (1 statement) | 33 (1 statement) | 33 (1 statement) |
| C2 | 34 (1 statement) | 34 (1 statement) | 34 (1 statement) | 34 (1 statement) |

**One hop of any type, as one statement**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 164 (1 statement) | 100 (1 statement) | 176 (1 statement) | 117 (1 statement) |
| B | 102 (1 statement) | 66 (1 statement) | 108 (1 statement) | 65 (1 statement) |
| C | 174 (1 statement) | 858 (1 statement) | 4,100 (1 statement) | fails: too many terms in compound SELECT |
| C2 | 102 (1 statement) | 66 (1 statement) | 108 (1 statement) | 65 (1 statement) |

**One hop of any type, split at 500 terms**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 164 (1 statement) | 100 (1 statement) | 176 (1 statement) | 117 (1 statement) |
| B | 102 (1 statement) | 66 (1 statement) | 108 (1 statement) | 65 (1 statement) |
| C | 174 (1 statement) | 858 (1 statement) | 4,104 (2 statements) | 8,069 (4 statements) |
| C2 | 102 (1 statement) | 66 (1 statement) | 108 (1 statement) | 65 (1 statement) |

**Any-type path `*1..3`, one statement with a union of all types (B and C2: their one table)**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 1,042,905 (1 statement) | 1,021,554 (1 statement) | fails: too many terms in compound SELECT | fails: too many terms in compound SELECT |
| B | 42,923 (1 statement) | 24,805 (1 statement) | 40,960 (1 statement) | 17,550 (1 statement) |
| C | 853,709 (1 statement) | 836,379 (1 statement) | fails: nested too deep | fails: too many terms in compound SELECT |
| C2 | 42,923 (1 statement) | 24,805 (1 statement) | 40,960 (1 statement) | 17,550 (1 statement) |

**The same path, one recursive branch per table**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 261,673 (1 statement) | fails: too many terms in compound SELECT | fails: too many terms in compound SELECT | fails: too many terms in compound SELECT |
| B | as above | as above | as above | as above |
| C | 115,027 (1 statement) | 486,638 (1 statement) | fails: too many terms in compound SELECT | fails: too many terms in compound SELECT |
| C2 | as above | as above | as above | as above |

**The same path, recursion in the host program**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 50,424 (3 statements) | 112,805 (3 statements) | 310,526 (4 statements) | 72,746 (3 statements) |
| B | not needed | not needed | not needed | not needed |
| C | 29,128 (3 statements) | 146,415 (3 statements) | 993,314 (6 statements) | 948,615 (12 statements) |
| C2 | not needed | not needed | not needed | not needed |

**Delete one node with its relationships, VM steps**

| design | T = 10 | T = 100 | T = 500 | T = 1,000 |
|---|---|---|---|---|
| A | 601 (19 statements) | 368 (10 statements) | 658 (20 statements) | 449 (16 statements) |
| B | 657 (1 statement) | 497 (1 statement) | 737 (1 statement) | 457 (1 statement) |
| C | 443 (1 statement) | 2,093 (1 statement) | 9,787 (1 statement) | 19,181 (1 statement) |
| C2 | 638 (1 statement) | 478 (1 statement) | 712 (1 statement) | 432 (1 statement) |

Every form that ran returned the same answer at each size. A is cheap on one hop because the mapping says which tables touch a label, so it reads only those. C could keep such a record per type; I did not build that, and plain SQL writes would have to keep it true. The union form of the path in C copies every relationship before it recurses (its query plan says `MATERIALIZE e`), so its cost follows the size of the data and not the neighbourhood. A's union form costs about as many steps.

## Method and limits

- The reference is a small graph model in plain Python (`common.py`, `statements.py`) with the meaning of each step written by hand. After every step the whole graph read back from the database is compared with it, with value types (true is not 1, the text `'0.95'` is not 0.95). Reads are compared as rows.
- All SQL is hand-written and parameterized per design. A compiler could do better or worse. Every design got the guards I would ship with it (B: four triggers; C and C2: registry and check triggers), so the SQL tests judge the design and not a missing trigger. A has only the constraints of the user's tables.
- Counted: SQL statements and schema statements sent (not transaction control, and not the compiler's reads of the catalog), `SCAN` and `SEARCH` lines of `EXPLAIN QUERY PLAN`, VM steps from `sqlite3_stmt_status`, trigger programs included. C and C2 read their catalog more often than A and B; only the lookup that depends on data (which tables hold a second label) is counted.
- A `MERGE` here is a read followed by a write inside one write transaction. That is enough with SQLite's single writer; it is not a uniqueness guarantee against plain SQL.
- Not measured: concurrent readers during schema changes, `ANALYZE`, statement caches, other SQLite versions, larger neighbourhoods, a Cypher parser or compiler, and the combination recommended above.

## Run it

```bash
cd docs/research/experiments/graph-storage
W=(--with 'apsw==3.54.1.0')
uv run --no-project $W python run.py
uv run --no-project $W python sqlside.py
uv run --no-project $W python growth.py /path/to/a/scratch/directory
uv run --no-project python render.py
```
