-- Design A. SQLite 3.54.1. Written by run.py from the statements that ran.
-- Every Cypher statement runs in one transaction. Catalog reads of a compiler are not shown.

-- s01  MERGE a node that exists, set a new property
--   MERGE (p:Person {name: 'Ada'}) ON CREATE SET p.id = 9 ON MATCH SET p.last_seen = '2026-11-30'
-- written by the user before the statement compiles:
ALTER TABLE person ADD COLUMN last_seen TEXT;
-- compiled:
SELECT id FROM person WHERE name = ?;  -- params ["Ada"]
UPDATE person SET last_seen = ? WHERE id = ?;  -- params ["2026-11-30", 1]

-- s02  MERGE a node with a new label
--   MERGE (a:Allergen {name: 'peanut'})
-- written by the user before the statement compiles:
CREATE TABLE allergen (name TEXT PRIMARY KEY);
-- compiled:
SELECT name FROM allergen WHERE name = ?;  -- params ["peanut"]
INSERT INTO allergen (name) VALUES (?);  -- params ["peanut"]

-- s03  CREATE a node and two relationships
--   MATCH (s:Session {id: 2}), (p:Person {name: 'Ada'})
--   CREATE (m:Message {id: 10, seq: 2, text: 'I moved to Delft and I am allergic to peanuts'}),
--          (m)-[:IN_SESSION]->(s), (m)-[:AUTHOR]->(p)
SELECT s.id, p.id FROM session s, person p WHERE s.id = 2 AND p.name = 'Ada';
INSERT INTO message (id, seq, text, session_id, author_id) VALUES (10, 2, ?, ?, ?);  -- params ["I moved to Delft and I am allergic to peanuts", 2, 1]

-- s04  CREATE a node with a new property
--   MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'})
--   CREATE (f:Fact {id: 3, predicate: 'lives_in', object: 'Delft', confidence: 0.9}),
--          (f)-[:ABOUT]->(p), (f)-[:SOURCE]->(m)
-- written by the user before the statement compiles:
ALTER TABLE fact ADD COLUMN confidence REAL;
-- compiled:
SELECT m.id, p.id FROM message m, person p WHERE m.id = 10 AND p.name = 'Ada';
INSERT INTO fact (id, predicate, object, confidence, subject_id, source_id) VALUES (3, 'lives_in', 'Delft', 0.9, ?, ?);  -- params [1, 10]

-- s05  Supersede a fact
--   MATCH (old:Fact {predicate: 'lives_in'})-[:ABOUT]->(:Person {name: 'Ada'}), (new:Fact {id: 3})
--   WHERE old.id <> 3 AND NOT (old)-[:SUPERSEDED_BY]->()
--   CREATE (old)-[:SUPERSEDED_BY]->(new) SET old.valid_to = '2026-11-30'
-- written by the user before the statement compiles:
ALTER TABLE fact ADD COLUMN valid_to TEXT;
-- compiled:
SELECT old.id, new.id FROM fact old JOIN person p ON p.id = old.subject_id, fact new WHERE old.predicate = 'lives_in' AND p.name = 'Ada' AND new.id = 3 AND old.id <> 3 AND NOT EXISTS (SELECT 1 FROM fact g WHERE g.id = old.superseded_by);
UPDATE fact SET superseded_by = ? WHERE id = ? AND superseded_by IS NULL;  -- params [3, 1]
UPDATE fact SET valid_to = '2026-11-30' WHERE id = ?;  -- params [1]

-- s06  A relationship type the model invented, with a boolean and a list
--   MATCH (p:Person {name: 'Ada'}), (a:Allergen {name: 'peanut'})
--   CREATE (p)-[:ALLERGIC_TO {severity: 'high', confirmed: true, tags: ['food', 'epipen']}]->(a)
-- written by the user before the statement compiles:
CREATE TABLE allergic_to (id INTEGER PRIMARY KEY, person_id INTEGER NOT NULL REFERENCES person(id), allergen_name TEXT NOT NULL REFERENCES allergen(name), severity TEXT, confirmed INTEGER CHECK (confirmed IN (0, 1)), tags TEXT CHECK (tags IS NULL OR json_valid(tags)));
CREATE INDEX allergic_to_person ON allergic_to(person_id);
CREATE INDEX allergic_to_allergen ON allergic_to(allergen_name);
-- compiled:
SELECT p.id, a.name FROM person p, allergen a WHERE p.name = 'Ada' AND a.name = 'peanut';
INSERT INTO allergic_to (person_id, allergen_name, severity, confirmed, tags) VALUES (?, ?, 'high', 1, json_array('food', 'epipen'));  -- params [1, "peanut"]

-- s07  One relationship type between three label pairs
--   MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'}),
--         (a:Allergen {name: 'peanut'}), (t:Tool {name: 'calendar'})
--   CREATE (m)-[:MENTIONS]->(p), (m)-[:MENTIONS {span: 'peanuts'}]->(a), (m)-[:MENTIONS]->(t)
-- written by the user before the statement compiles:
CREATE TABLE mentions_person (id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL REFERENCES message(id), person_id INTEGER NOT NULL REFERENCES person(id));
CREATE INDEX mentions_person_message ON mentions_person(message_id);
CREATE INDEX mentions_person_person_id ON mentions_person(person_id);
CREATE TABLE mentions_allergen (id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL REFERENCES message(id), allergen_name TEXT NOT NULL REFERENCES allergen(name), span TEXT);
CREATE INDEX mentions_allergen_message ON mentions_allergen(message_id);
CREATE INDEX mentions_allergen_allergen_name ON mentions_allergen(allergen_name);
CREATE TABLE mentions_tool (id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL REFERENCES message(id), tool_id INTEGER NOT NULL REFERENCES tool(id));
CREATE INDEX mentions_tool_message ON mentions_tool(message_id);
CREATE INDEX mentions_tool_tool_id ON mentions_tool(tool_id);
-- compiled:
SELECT m.id, p.id, a.name, t.id FROM message m, person p, allergen a, tool t WHERE m.id = 10 AND p.name = 'Ada' AND a.name = 'peanut' AND t.name = 'calendar';
INSERT INTO mentions_person (message_id, person_id) VALUES (?, ?);  -- params [10, 1]
INSERT INTO mentions_allergen (message_id, allergen_name, span) VALUES (?, ?, 'peanuts');  -- params [10, "peanut"]
INSERT INTO mentions_tool (message_id, tool_id) VALUES (?, ?);  -- params [10, 1]

-- s08  MERGE a relationship (run twice)
--   MATCH (p:Person {name: 'Ada'}), (t:Tool {name: 'calendar'})
--   MERGE (p)-[r:PREFERS]->(t) ON CREATE SET r.times = 1 ON MATCH SET r.times = r.times + 1
-- written by the user before the statement compiles:
CREATE TABLE prefers (person_id INTEGER NOT NULL REFERENCES person(id), tool_id INTEGER NOT NULL REFERENCES tool(id), times INTEGER, PRIMARY KEY (person_id, tool_id));
CREATE INDEX prefers_tool ON prefers(tool_id);
-- compiled:
SELECT p.id, t.id, r.person_id FROM person p JOIN tool t LEFT JOIN prefers r ON r.person_id = p.id AND r.tool_id = t.id WHERE p.name = 'Ada' AND t.name = 'calendar';
INSERT INTO prefers (person_id, tool_id, times) VALUES (?, ?, 1);  -- params [1, 1]
SELECT p.id, t.id, r.person_id FROM person p JOIN tool t LEFT JOIN prefers r ON r.person_id = p.id AND r.tool_id = t.id WHERE p.name = 'Ada' AND t.name = 'calendar';
UPDATE prefers SET times = times + 1 WHERE person_id = ? AND tool_id = ?;  -- params [1, 1]

-- s09  Two labels: create a node with both, add one to another node
--   CREATE (:Person:Agent {id: 3, name: 'Botty'});
--   MATCH (p:Person {name: 'Ada'}) SET p:Customer
-- written by the user before the statement compiles:
CREATE TABLE agent (id INTEGER PRIMARY KEY REFERENCES person(id));
CREATE TABLE customer (id INTEGER PRIMARY KEY REFERENCES person(id));
-- compiled:
INSERT INTO person (id, name) VALUES (3, 'Botty');
INSERT INTO agent (id) VALUES (3);
SELECT id FROM person WHERE name = 'Ada';
INSERT OR IGNORE INTO customer (id) VALUES (?);  -- params [1]

-- s10  Read by label
--   MATCH (x:Person:Customer) RETURN x.name, labels(x);
--   MATCH (x:Agent) RETURN x.name
SELECT p.name, (SELECT json_group_array(l) FROM (SELECT 'Person' AS l UNION ALL SELECT 'Agent' FROM agent WHERE id = p.id UNION ALL SELECT 'Customer' FROM customer WHERE id = p.id)) FROM person p JOIN customer c ON c.id = p.id;
SELECT p.name FROM agent a JOIN person p ON p.id = a.id;

-- s11  SET += a map that holds a null
--   MATCH (p:Person {name: 'Ada'}) SET p += {city: 'Delft', pronouns: 'she', last_seen: null}
-- written by the user before the statement compiles:
ALTER TABLE person ADD COLUMN pronouns TEXT;
-- compiled:
SELECT id FROM person WHERE name = 'Ada';
UPDATE person SET city = 'Delft', pronouns = 'she', last_seen = NULL WHERE id = ?;  -- params [1]

-- s12  Current facts (a pattern predicate)
--   MATCH (:Person {name: 'Ada'})<-[:ABOUT]-(f:Fact) WHERE NOT (f)-[:SUPERSEDED_BY]->()
--   RETURN f.predicate, f.object ORDER BY f.predicate, f.object
SELECT f.predicate, f.object FROM person p JOIN fact f ON f.subject_id = p.id WHERE p.name = 'Ada' AND NOT EXISTS (SELECT 1 FROM fact g WHERE g.id = f.superseded_by) ORDER BY 1, 2;

-- s13  Untyped pattern, both directions
--   MATCH (:Person {name: 'Ada'})-[r]-(x)
--   RETURN type(r), labels(x), coalesce(x.name, x.object, x.text)
WITH p AS (SELECT id FROM person WHERE name = 'Ada') SELECT 'AUTHOR', '["Message"]', m.text FROM p JOIN message m ON m.author_id = p.id UNION ALL SELECT 'ABOUT', '["Fact"]', f.object FROM p JOIN fact f ON f.subject_id = p.id UNION ALL SELECT 'ALLERGIC_TO', '["Allergen"]', a.name FROM p JOIN allergic_to r ON r.person_id = p.id JOIN allergen a ON a.name = r.allergen_name UNION ALL SELECT 'PREFERS', '["Tool"]', t.name FROM p JOIN prefers r ON r.person_id = p.id JOIN tool t ON t.id = r.tool_id UNION ALL SELECT 'MENTIONS', '["Message"]', m.text FROM p JOIN mentions_person r ON r.person_id = p.id JOIN message m ON m.id = r.message_id;

-- s14  Variable length, one type
--   MATCH (:Fact {id: 4})-[:SUPERSEDED_BY*1..5]->(g) RETURN g.id, g.object
WITH RECURSIVE walk(id, d, used) AS ( SELECT f.superseded_by, 1, ',' || f.id || ',' FROM fact f JOIN fact g ON g.id = f.superseded_by WHERE f.id = 4 UNION ALL SELECT f.superseded_by, w.d + 1, w.used || f.id || ',' FROM walk w JOIN fact f ON f.id = w.id JOIN fact g ON g.id = f.superseded_by WHERE w.d < 5 AND instr(w.used, ',' || f.id || ',') = 0) SELECT g.id, g.object FROM walk w JOIN fact g ON g.id = w.id;

-- s15  Variable length, untyped
--   MATCH (:Allergen {name: 'peanut'})-[*1..3]-(x)
--   RETURN DISTINCT labels(x), coalesce(x.name, x.object, x.text, x.title)
WITH RECURSIVE e(rid, sl, sk, dl, dk) AS (SELECT 'IN_SESSION:' || id, 'Message', id, 'Session', session_id FROM message WHERE session_id IS NOT NULL UNION ALL SELECT 'AUTHOR:' || id, 'Message', id, 'Person', author_id FROM message WHERE author_id IS NOT NULL UNION ALL SELECT 'ABOUT:' || id, 'Fact', id, 'Person', subject_id FROM fact WHERE subject_id IS NOT NULL UNION ALL SELECT 'SOURCE:' || id, 'Fact', id, 'Message', source_id FROM fact WHERE source_id IS NOT NULL UNION ALL SELECT 'SUPERSEDED_BY:' || id, 'Fact', id, 'Fact', superseded_by FROM fact WHERE superseded_by IS NOT NULL UNION ALL SELECT 'message_tool:' || rowid, 'Message', message_id, 'Tool', tool_id FROM message_tool UNION ALL SELECT 'allergic_to:' || rowid, 'Person', person_id, 'Allergen', allergen_name FROM allergic_to UNION ALL SELECT 'mentions_person:' || rowid, 'Message', message_id, 'Person', person_id FROM mentions_person UNION ALL SELECT 'mentions_allergen:' || rowid, 'Message', message_id, 'Allergen', allergen_name FROM mentions_allergen UNION ALL SELECT 'mentions_tool:' || rowid, 'Message', message_id, 'Tool', tool_id FROM mentions_tool UNION ALL SELECT 'prefers:' || rowid, 'Person', person_id, 'Tool', tool_id FROM prefers), walk(l, k, d, used) AS ( SELECT dl, dk, 1, ',' || rid || ',' FROM e WHERE sl = 'Allergen' AND sk = 'peanut' UNION ALL SELECT sl, sk, 1, ',' || rid || ',' FROM e WHERE dl = 'Allergen' AND dk = 'peanut' AND NOT (sl = dl AND sk = dk) UNION ALL SELECT e.dl, e.dk, w.d + 1, w.used || e.rid || ',' FROM walk w JOIN e ON e.sl = w.l AND e.sk = w.k WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0 UNION ALL SELECT e.sl, e.sk, w.d + 1, w.used || e.rid || ',' FROM walk w JOIN e ON e.dl = w.l AND e.dk = w.k AND NOT (e.sl = e.dl AND e.sk = e.dk) WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0) SELECT DISTINCT CASE w.l WHEN 'Person' THEN (SELECT json_group_array(l) FROM (SELECT 'Person' AS l UNION ALL SELECT 'Agent' FROM agent WHERE id = p.id UNION ALL SELECT 'Customer' FROM customer WHERE id = p.id)) ELSE json_array(w.l) END, coalesce(p.name, a.name, m.text, f.object, t.name, s.title) FROM walk w LEFT JOIN person p ON w.l = 'Person' AND p.id = w.k LEFT JOIN message m ON w.l = 'Message' AND m.id = w.k LEFT JOIN fact f ON w.l = 'Fact' AND f.id = w.k LEFT JOIN allergen a ON w.l = 'Allergen' AND a.name = w.k LEFT JOIN tool t ON w.l = 'Tool' AND t.id = w.k LEFT JOIN session s ON w.l = 'Session' AND s.id = w.k;

-- s16  The same property, now with text
--   MATCH (a:Fact {id: 1}), (b:Fact {id: 2}) SET a.confidence = 'certain', b.confidence = '0.95'
UPDATE fact SET confidence = 'certain' WHERE id = 1;
UPDATE fact SET confidence = '0.95' WHERE id = 2;

-- s17  A numeric filter over that property
--   MATCH (f:Fact) WHERE f.confidence > 0.5 RETURN f.id
SELECT id FROM fact WHERE typeof(confidence) IN ('integer', 'real') AND confidence > 0.5;

-- s18  DELETE a relationship
--   MATCH (:Person {name: 'Ada'})-[r:ALLERGIC_TO]->(:Allergen {name: 'peanut'}) DELETE r
SELECT r.id FROM person p JOIN allergic_to r ON r.person_id = p.id JOIN allergen a ON a.name = r.allergen_name WHERE p.name = 'Ada' AND a.name = 'peanut';
DELETE FROM allergic_to WHERE id = ?;  -- params [1]

-- s19  DETACH DELETE a node
--   MATCH (m:Message {id: 10}) DETACH DELETE m
SELECT id FROM message WHERE id = 10;
UPDATE fact SET source_id = NULL WHERE source_id = ?;  -- params [10]
DELETE FROM message_tool WHERE message_id = ?;  -- params [10]
DELETE FROM mentions_person WHERE message_id = ?;  -- params [10]
DELETE FROM mentions_allergen WHERE message_id = ?;  -- params [10]
DELETE FROM mentions_tool WHERE message_id = ?;  -- params [10]
DELETE FROM message WHERE id = ?;  -- params [10]

-- s20  DELETE a connected node (Cypher requires an error)
--   MATCH (p:Person {name: 'Ada'}) DELETE p
SELECT id FROM person WHERE name = 'Ada';
SELECT EXISTS (SELECT 1 FROM message WHERE author_id = ?1) OR EXISTS (SELECT 1 FROM fact WHERE subject_id = ?1) OR EXISTS (SELECT 1 FROM allergic_to WHERE person_id = ?1) OR EXISTS (SELECT 1 FROM prefers WHERE person_id = ?1) OR EXISTS (SELECT 1 FROM mentions_person WHERE person_id = ?1);  -- params [1]
