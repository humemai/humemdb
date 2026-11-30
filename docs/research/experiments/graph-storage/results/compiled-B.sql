-- Design B. SQLite 3.54.1. Written by run.py from the statements that ran.
-- Every Cypher statement runs in one transaction. Catalog reads of a compiler are not shown.

-- s01  MERGE a node that exists, set a new property
--   MERGE (p:Person {name: 'Ada'}) ON CREATE SET p.id = 9 ON MATCH SET p.last_seen = '2026-11-30'
SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Person' WHERE n.props ->> 'name' = ?;  -- params ["Ada"]
UPDATE node SET props = json_set(props, '$.last_seen', '2026-11-30') WHERE id = ?;  -- params [1]

-- s02  MERGE a node with a new label
--   MERGE (a:Allergen {name: 'peanut'})
SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Allergen' WHERE n.props ->> 'name' = ?;  -- params ["peanut"]
INSERT INTO node (props) VALUES (?) RETURNING id;  -- params ["{\"name\": \"peanut\"}"]
INSERT INTO node_label (label, node_id) VALUES (?, ?);  -- params ["Allergen", 13]

-- s03  CREATE a node and two relationships
--   MATCH (s:Session {id: 2}), (p:Person {name: 'Ada'})
--   CREATE (m:Message {id: 10, seq: 2, text: 'I moved to Delft and I am allergic to peanuts'}),
--          (m)-[:IN_SESSION]->(s), (m)-[:AUTHOR]->(p)
SELECT s.id, p.id FROM node s JOIN node_label l_s ON l_s.node_id = s.id AND l_s.label = 'Session', node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person' WHERE s.props ->> 'id' = 2 AND p.props ->> 'name' = 'Ada';
INSERT INTO node (props) VALUES (?) RETURNING id;  -- params ["{\"id\": 10, \"seq\": 2, \"text\": \"I moved to Delft and I am allergic to peanuts\"}"]
INSERT INTO node_label (label, node_id) VALUES (?, ?);  -- params ["Message", 14]
INSERT INTO edge (type, src, dst) VALUES ('IN_SESSION', ?1, ?2), ('AUTHOR', ?1, ?3);  -- params [14, 4, 1]

-- s04  CREATE a node with a new property
--   MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'})
--   CREATE (f:Fact {id: 3, predicate: 'lives_in', object: 'Delft', confidence: 0.9}),
--          (f)-[:ABOUT]->(p), (f)-[:SOURCE]->(m)
SELECT m.id, p.id FROM node m JOIN node_label l_m ON l_m.node_id = m.id AND l_m.label = 'Message', node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person' WHERE m.props ->> 'id' = 10 AND p.props ->> 'name' = 'Ada';
INSERT INTO node (props) VALUES (?) RETURNING id;  -- params ["{\"id\": 3, \"predicate\": \"lives_in\", \"object\": \"Delft\", \"confidence\": 0.9}"]
INSERT INTO node_label (label, node_id) VALUES (?, ?);  -- params ["Fact", 15]
INSERT INTO edge (type, src, dst) VALUES ('ABOUT', ?1, ?2), ('SOURCE', ?1, ?3);  -- params [15, 1, 14]

-- s05  Supersede a fact
--   MATCH (old:Fact {predicate: 'lives_in'})-[:ABOUT]->(:Person {name: 'Ada'}), (new:Fact {id: 3})
--   WHERE old.id <> 3 AND NOT (old)-[:SUPERSEDED_BY]->()
--   CREATE (old)-[:SUPERSEDED_BY]->(new) SET old.valid_to = '2026-11-30'
SELECT old.id, new.id FROM node old JOIN node_label l_old ON l_old.node_id = old.id AND l_old.label = 'Fact' JOIN edge a ON a.src = old.id AND a.type = 'ABOUT' JOIN node p ON p.id = a.dst JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person', node new JOIN node_label l_new ON l_new.node_id = new.id AND l_new.label = 'Fact' WHERE old.props ->> 'predicate' = 'lives_in' AND p.props ->> 'name' = 'Ada' AND new.props ->> 'id' = 3 AND old.props ->> 'id' <> 3 AND NOT EXISTS (SELECT 1 FROM edge s WHERE s.src = old.id AND s.type = 'SUPERSEDED_BY');
INSERT INTO edge (type, src, dst) VALUES ('SUPERSEDED_BY', ?, ?);  -- params [10, 15]
UPDATE node SET props = json_set(props, '$.valid_to', '2026-11-30') WHERE id = ?;  -- params [10]

-- s06  A relationship type the model invented, with a boolean and a list
--   MATCH (p:Person {name: 'Ada'}), (a:Allergen {name: 'peanut'})
--   CREATE (p)-[:ALLERGIC_TO {severity: 'high', confirmed: true, tags: ['food', 'epipen']}]->(a)
SELECT p.id, a.id FROM node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person', node a JOIN node_label l_a ON l_a.node_id = a.id AND l_a.label = 'Allergen' WHERE p.props ->> 'name' = 'Ada' AND a.props ->> 'name' = 'peanut';
INSERT INTO edge (type, src, dst, props) VALUES ('ALLERGIC_TO', ?, ?, json_object( 'severity', 'high', 'confirmed', json('true'), 'tags', json_array('food', 'epipen')));  -- params [1, 13]

-- s07  One relationship type between three label pairs
--   MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'}),
--         (a:Allergen {name: 'peanut'}), (t:Tool {name: 'calendar'})
--   CREATE (m)-[:MENTIONS]->(p), (m)-[:MENTIONS {span: 'peanuts'}]->(a), (m)-[:MENTIONS]->(t)
SELECT m.id, p.id, a.id, t.id FROM node m JOIN node_label l_m ON l_m.node_id = m.id AND l_m.label = 'Message', node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person', node a JOIN node_label l_a ON l_a.node_id = a.id AND l_a.label = 'Allergen', node t JOIN node_label l_t ON l_t.node_id = t.id AND l_t.label = 'Tool' WHERE m.props ->> 'id' = 10 AND p.props ->> 'name' = 'Ada' AND a.props ->> 'name' = 'peanut' AND t.props ->> 'name' = 'calendar';
INSERT INTO edge (type, src, dst, props) VALUES ('MENTIONS', ?1, ?2, '{}'), ('MENTIONS', ?1, ?3, json_object('span', 'peanuts')), ('MENTIONS', ?1, ?4, '{}');  -- params [14, 1, 13, 8]

-- s08  MERGE a relationship (run twice)
--   MATCH (p:Person {name: 'Ada'}), (t:Tool {name: 'calendar'})
--   MERGE (p)-[r:PREFERS]->(t) ON CREATE SET r.times = 1 ON MATCH SET r.times = r.times + 1
SELECT p.id, t.id, r.id FROM node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person' JOIN node t JOIN node_label l_t ON l_t.node_id = t.id AND l_t.label = 'Tool' LEFT JOIN edge r ON r.src = p.id AND r.dst = t.id AND r.type = 'PREFERS' WHERE p.props ->> 'name' = 'Ada' AND t.props ->> 'name' = 'calendar';
INSERT INTO edge (type, src, dst, props) VALUES ('PREFERS', ?, ?, json_object('times', 1));  -- params [1, 8]
SELECT p.id, t.id, r.id FROM node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person' JOIN node t JOIN node_label l_t ON l_t.node_id = t.id AND l_t.label = 'Tool' LEFT JOIN edge r ON r.src = p.id AND r.dst = t.id AND r.type = 'PREFERS' WHERE p.props ->> 'name' = 'Ada' AND t.props ->> 'name' = 'calendar';
UPDATE edge SET props = json_set(props, '$.times', (props ->> 'times') + 1) WHERE id = ?;  -- params [23]

-- s09  Two labels: create a node with both, add one to another node
--   CREATE (:Person:Agent {id: 3, name: 'Botty'});
--   MATCH (p:Person {name: 'Ada'}) SET p:Customer
INSERT INTO node (props) VALUES (?) RETURNING id;  -- params ["{\"id\": 3, \"name\": \"Botty\"}"]
INSERT INTO node_label (label, node_id) VALUES (?, ?), (?, ?);  -- params ["Person", 16, "Agent", 16]
SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Person' WHERE n.props ->> 'name' = ?;  -- params ["Ada"]
INSERT OR IGNORE INTO node_label (label, node_id) VALUES ('Customer', ?);  -- params [1]

-- s10  Read by label
--   MATCH (x:Person:Customer) RETURN x.name, labels(x);
--   MATCH (x:Agent) RETURN x.name
SELECT n.props ->> 'name', (SELECT json_group_array(label) FROM node_label WHERE node_id = n.id) FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Person' JOIN node_label c ON c.node_id = n.id AND c.label = 'Customer';
SELECT n.props ->> 'name' FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Agent';

-- s11  SET += a map that holds a null
--   MATCH (p:Person {name: 'Ada'}) SET p += {city: 'Delft', pronouns: 'she', last_seen: null}
SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Person' WHERE n.props ->> 'name' = ?;  -- params ["Ada"]
UPDATE node SET props = json_patch(props, '{"city": "Delft", "pronouns": "she", "last_seen": null}') WHERE id = ?;  -- params [1]

-- s12  Current facts (a pattern predicate)
--   MATCH (:Person {name: 'Ada'})<-[:ABOUT]-(f:Fact) WHERE NOT (f)-[:SUPERSEDED_BY]->()
--   RETURN f.predicate, f.object ORDER BY f.predicate, f.object
SELECT f.props ->> 'predicate', f.props ->> 'object' FROM node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person' JOIN edge a ON a.dst = p.id AND a.type = 'ABOUT' JOIN node f ON f.id = a.src JOIN node_label l_f ON l_f.node_id = f.id AND l_f.label = 'Fact' WHERE p.props ->> 'name' = 'Ada' AND NOT EXISTS (SELECT 1 FROM edge s WHERE s.src = f.id AND s.type = 'SUPERSEDED_BY') ORDER BY 1, 2;

-- s13  Untyped pattern, both directions
--   MATCH (:Person {name: 'Ada'})-[r]-(x)
--   RETURN type(r), labels(x), coalesce(x.name, x.object, x.text)
WITH p AS (SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Person' WHERE n.props ->> 'name' = 'Ada') SELECT e.type, (SELECT json_group_array(label) FROM node_label WHERE node_id = x.id), coalesce(x.props ->> 'name', x.props ->> 'object', x.props ->> 'text') FROM p JOIN edge e ON e.src = p.id JOIN node x ON x.id = e.dst UNION ALL SELECT e.type, (SELECT json_group_array(label) FROM node_label WHERE node_id = x.id), coalesce(x.props ->> 'name', x.props ->> 'object', x.props ->> 'text') FROM p JOIN edge e ON e.dst = p.id AND e.src <> e.dst JOIN node x ON x.id = e.src;

-- s14  Variable length, one type
--   MATCH (:Fact {id: 4})-[:SUPERSEDED_BY*1..5]->(g) RETURN g.id, g.object
WITH RECURSIVE walk(n, d, used) AS ( SELECT e.dst, 1, ',' || e.id || ',' FROM node f JOIN node_label l_f ON l_f.node_id = f.id AND l_f.label = 'Fact' JOIN edge e ON e.src = f.id AND e.type = 'SUPERSEDED_BY' WHERE f.props ->> 'id' = 4 UNION ALL SELECT e.dst, w.d + 1, w.used || e.id || ',' FROM walk w JOIN edge e ON e.src = w.n AND e.type = 'SUPERSEDED_BY' WHERE w.d < 5 AND instr(w.used, ',' || e.id || ',') = 0) SELECT g.props ->> 'id', g.props ->> 'object' FROM walk w JOIN node g ON g.id = w.n;

-- s15  Variable length, untyped
--   MATCH (:Allergen {name: 'peanut'})-[*1..3]-(x)
--   RETURN DISTINCT labels(x), coalesce(x.name, x.object, x.text, x.title)
WITH RECURSIVE start(n) AS ( SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Allergen' WHERE n.props ->> 'name' = 'peanut'), walk(n, d, used) AS ( SELECT e.dst, 1, ',' || e.id || ',' FROM start JOIN edge e ON e.src = start.n UNION ALL SELECT e.src, 1, ',' || e.id || ',' FROM start JOIN edge e ON e.dst = start.n AND e.src <> e.dst UNION ALL SELECT e.dst, w.d + 1, w.used || e.id || ',' FROM walk w JOIN edge e ON e.src = w.n WHERE w.d < 3 AND instr(w.used, ',' || e.id || ',') = 0 UNION ALL SELECT e.src, w.d + 1, w.used || e.id || ',' FROM walk w JOIN edge e ON e.dst = w.n AND e.src <> e.dst WHERE w.d < 3 AND instr(w.used, ',' || e.id || ',') = 0) SELECT DISTINCT (SELECT json_group_array(label) FROM node_label WHERE node_id = x.id), coalesce(x.props ->> 'name', x.props ->> 'object', x.props ->> 'text', x.props ->> 'title') FROM walk JOIN node x ON x.id = walk.n;

-- s16  The same property, now with text
--   MATCH (a:Fact {id: 1}), (b:Fact {id: 2}) SET a.confidence = 'certain', b.confidence = '0.95'
SELECT a.id, b.id FROM node a JOIN node_label l_a ON l_a.node_id = a.id AND l_a.label = 'Fact', node b JOIN node_label l_b ON l_b.node_id = b.id AND l_b.label = 'Fact' WHERE a.props ->> 'id' = 1 AND b.props ->> 'id' = 2;
UPDATE node SET props = json_set(props, '$.confidence', 'certain') WHERE id = ?;  -- params [10]
UPDATE node SET props = json_set(props, '$.confidence', '0.95') WHERE id = ?;  -- params [11]

-- s17  A numeric filter over that property
--   MATCH (f:Fact) WHERE f.confidence > 0.5 RETURN f.id
SELECT f.props ->> 'id' FROM node f JOIN node_label l_f ON l_f.node_id = f.id AND l_f.label = 'Fact' WHERE json_type(f.props, '$.confidence') IN ('integer', 'real') AND f.props ->> 'confidence' > 0.5;

-- s18  DELETE a relationship
--   MATCH (:Person {name: 'Ada'})-[r:ALLERGIC_TO]->(:Allergen {name: 'peanut'}) DELETE r
SELECT r.id FROM node p JOIN node_label l_p ON l_p.node_id = p.id AND l_p.label = 'Person' JOIN edge r ON r.src = p.id AND r.type = 'ALLERGIC_TO' JOIN node a ON a.id = r.dst JOIN node_label l_a ON l_a.node_id = a.id AND l_a.label = 'Allergen' WHERE p.props ->> 'name' = 'Ada' AND a.props ->> 'name' = 'peanut';
DELETE FROM edge WHERE id = ?;  -- params [19]

-- s19  DETACH DELETE a node
--   MATCH (m:Message {id: 10}) DETACH DELETE m
SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Message' WHERE n.props ->> 'id' = ?;  -- params [10]
DELETE FROM node WHERE id = ?;  -- params [14]

-- s20  DELETE a connected node (Cypher requires an error)
--   MATCH (p:Person {name: 'Ada'}) DELETE p
SELECT n.id FROM node n JOIN node_label l_n ON l_n.node_id = n.id AND l_n.label = 'Person' WHERE n.props ->> 'name' = ?;  -- params ["Ada"]
SELECT EXISTS (SELECT 1 FROM edge WHERE src = ?1 OR dst = ?1);  -- params [1]
