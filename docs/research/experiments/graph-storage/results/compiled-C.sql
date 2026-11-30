-- Design C. SQLite 3.54.1. Written by run.py from the statements that ran.
-- Every Cypher statement runs in one transaction. Catalog reads of a compiler are not shown.

-- s01  MERGE a node that exists, set a new property
--   MERGE (p:Person {name: 'Ada'}) ON CREATE SET p.id = 9 ON MATCH SET p.last_seen = '2026-11-30'
ALTER TABLE "person" ADD COLUMN "last_seen";
SELECT id FROM person WHERE name = ?;  -- params ["Ada"]
UPDATE person SET last_seen = ? WHERE id = ?;  -- params ["2026-11-30", 1]

-- s02  MERGE a node with a new label
--   MERGE (a:Allergen {name: 'peanut'})
CREATE TABLE "Allergen" (_id INTEGER PRIMARY KEY, "name" ANY) STRICT;
CREATE TRIGGER "_reg_Allergen" AFTER INSERT ON "Allergen" BEGIN INSERT INTO _node (tbl, key) SELECT 'Allergen', NEW."_id" WHERE NOT EXISTS (SELECT 1 FROM _node WHERE tbl = 'Allergen' AND key = NEW."_id"); END;
CREATE TRIGGER "_unreg_Allergen" AFTER DELETE ON "Allergen" BEGIN DELETE FROM _node WHERE tbl = 'Allergen' AND key = OLD."_id"; END;
CREATE TRIGGER "_key_Allergen" BEFORE UPDATE OF "_id" ON "Allergen" WHEN NEW."_id" <> OLD."_id" BEGIN SELECT RAISE(ABORT, 'the key is the identity of a node'); END;
INSERT INTO _node_table (label, tbl, key) VALUES (?, ?, '_id');  -- params ["Allergen", "Allergen"]
CREATE INDEX IF NOT EXISTS "Allergen.name" ON "Allergen"("name");
SELECT _id FROM "Allergen" WHERE name = ?;  -- params ["peanut"]
INSERT INTO "Allergen" (name) VALUES (?);  -- params ["peanut"]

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
ALTER TABLE "fact" ADD COLUMN "confidence";
SELECT m.id, p.id FROM message m, person p WHERE m.id = 10 AND p.name = 'Ada';
INSERT INTO fact (id, predicate, object, confidence, subject_id, source_id) VALUES (3, 'lives_in', 'Delft', 0.9, ?, ?);  -- params [1, 10]

-- s05  Supersede a fact
--   MATCH (old:Fact {predicate: 'lives_in'})-[:ABOUT]->(:Person {name: 'Ada'}), (new:Fact {id: 3})
--   WHERE old.id <> 3 AND NOT (old)-[:SUPERSEDED_BY]->()
--   CREATE (old)-[:SUPERSEDED_BY]->(new) SET old.valid_to = '2026-11-30'
ALTER TABLE "fact" ADD COLUMN "valid_to";
SELECT old.id, new.id FROM fact old JOIN person p ON p.id = old.subject_id, fact new WHERE old.predicate = 'lives_in' AND p.name = 'Ada' AND new.id = 3 AND old.id <> 3 AND NOT EXISTS (SELECT 1 FROM fact g WHERE g.id = old.superseded_by);
UPDATE fact SET superseded_by = ? WHERE id = ? AND superseded_by IS NULL;  -- params [3, 1]
UPDATE fact SET valid_to = '2026-11-30' WHERE id = ?;  -- params [1]

-- s06  A relationship type the model invented, with a boolean and a list
--   MATCH (p:Person {name: 'Ada'}), (a:Allergen {name: 'peanut'})
--   CREATE (p)-[:ALLERGIC_TO {severity: 'high', confirmed: true, tags: ['food', 'epipen']}]->(a)
INSERT INTO _kind (tbl, col, kind) VALUES (?, ?, ?);  -- params ["ALLERGIC_TO", "confirmed", "bool"]
INSERT INTO _kind (tbl, col, kind) VALUES (?, ?, ?);  -- params ["ALLERGIC_TO", "tags", "list"]
CREATE TABLE "ALLERGIC_TO" (eid INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, "severity" ANY, "confirmed" ANY CHECK ("confirmed" IN (0, 1)), "tags" ANY CHECK (json_valid("tags"))) STRICT;
CREATE INDEX "ALLERGIC_TO.src" ON "ALLERGIC_TO"(src);
CREATE INDEX "ALLERGIC_TO.dst" ON "ALLERGIC_TO"(dst);
CREATE TRIGGER "_ends_ALLERGIC_TO" BEFORE INSERT ON "ALLERGIC_TO" WHEN NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.src) OR NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.dst) BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END;
CREATE TRIGGER "_cut_ALLERGIC_TO" AFTER DELETE ON _node BEGIN DELETE FROM "ALLERGIC_TO" WHERE src = OLD.nid OR dst = OLD.nid; END;
INSERT INTO _edge_type (type) VALUES (?);  -- params ["ALLERGIC_TO"]
SELECT np.nid, na.nid FROM person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id, "Allergen" a JOIN _node na ON na.tbl = 'Allergen' AND na.key = a._id WHERE p.name = 'Ada' AND a.name = 'peanut';
INSERT INTO "ALLERGIC_TO" ("src", "dst", "severity", "confirmed", "tags") VALUES (?, ?, ?, ?, ?);  -- params [1, 13, "high", 1, "[\"food\", \"epipen\"]"]

-- s07  One relationship type between three label pairs
--   MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'}),
--         (a:Allergen {name: 'peanut'}), (t:Tool {name: 'calendar'})
--   CREATE (m)-[:MENTIONS]->(p), (m)-[:MENTIONS {span: 'peanuts'}]->(a), (m)-[:MENTIONS]->(t)
CREATE TABLE "MENTIONS" (eid INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, "span" ANY) STRICT;
CREATE INDEX "MENTIONS.src" ON "MENTIONS"(src);
CREATE INDEX "MENTIONS.dst" ON "MENTIONS"(dst);
CREATE TRIGGER "_ends_MENTIONS" BEFORE INSERT ON "MENTIONS" WHEN NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.src) OR NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.dst) BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END;
CREATE TRIGGER "_cut_MENTIONS" AFTER DELETE ON _node BEGIN DELETE FROM "MENTIONS" WHERE src = OLD.nid OR dst = OLD.nid; END;
INSERT INTO _edge_type (type) VALUES (?);  -- params ["MENTIONS"]
SELECT nm.nid, np.nid, na.nid, nt.nid FROM message m JOIN _node nm ON nm.tbl = 'message' AND nm.key = m.id, person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id, "Allergen" a JOIN _node na ON na.tbl = 'Allergen' AND na.key = a._id, tool t JOIN _node nt ON nt.tbl = 'tool' AND nt.key = t.id WHERE m.id = 10 AND p.name = 'Ada' AND a.name = 'peanut' AND t.name = 'calendar';
INSERT INTO "MENTIONS" ("src", "dst") VALUES (?, ?);  -- params [14, 1]
INSERT INTO "MENTIONS" ("src", "dst", "span") VALUES (?, ?, ?);  -- params [14, 13, "peanuts"]
INSERT INTO "MENTIONS" ("src", "dst") VALUES (?, ?);  -- params [14, 8]

-- s08  MERGE a relationship (run twice)
--   MATCH (p:Person {name: 'Ada'}), (t:Tool {name: 'calendar'})
--   MERGE (p)-[r:PREFERS]->(t) ON CREATE SET r.times = 1 ON MATCH SET r.times = r.times + 1
CREATE TABLE "PREFERS" (eid INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, "times" ANY) STRICT;
CREATE INDEX "PREFERS.src" ON "PREFERS"(src);
CREATE INDEX "PREFERS.dst" ON "PREFERS"(dst);
CREATE TRIGGER "_ends_PREFERS" BEFORE INSERT ON "PREFERS" WHEN NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.src) OR NOT EXISTS (SELECT 1 FROM _node WHERE nid = NEW.dst) BEGIN SELECT RAISE(ABORT, 'relationship end does not exist'); END;
CREATE TRIGGER "_cut_PREFERS" AFTER DELETE ON _node BEGIN DELETE FROM "PREFERS" WHERE src = OLD.nid OR dst = OLD.nid; END;
INSERT INTO _edge_type (type) VALUES (?);  -- params ["PREFERS"]
SELECT np.nid, nt.nid, r.eid FROM person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id JOIN tool t JOIN _node nt ON nt.tbl = 'tool' AND nt.key = t.id LEFT JOIN "PREFERS" r ON r.src = np.nid AND r.dst = nt.nid WHERE p.name = 'Ada' AND t.name = 'calendar';
INSERT INTO "PREFERS" ("src", "dst", "times") VALUES (?, ?, ?);  -- params [1, 8, 1]
SELECT np.nid, nt.nid, r.eid FROM person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id JOIN tool t JOIN _node nt ON nt.tbl = 'tool' AND nt.key = t.id LEFT JOIN "PREFERS" r ON r.src = np.nid AND r.dst = nt.nid WHERE p.name = 'Ada' AND t.name = 'calendar';
UPDATE "PREFERS" SET times = times + 1 WHERE eid = ?;  -- params [1]

-- s09  Two labels: create a node with both, add one to another node
--   CREATE (:Person:Agent {id: 3, name: 'Botty'});
--   MATCH (p:Person {name: 'Ada'}) SET p:Customer
INSERT INTO person (id, name) VALUES (3, 'Botty');
INSERT INTO _label (label, nid) SELECT 'Agent', nid FROM _node WHERE tbl = 'person' AND key = 3;
SELECT id FROM person WHERE name = 'Ada';
INSERT OR IGNORE INTO _label (label, nid) SELECT 'Customer', nid FROM _node WHERE tbl = 'person' AND key = ?;  -- params [1]

-- s10  Read by label
--   MATCH (x:Person:Customer) RETURN x.name, labels(x);
--   MATCH (x:Agent) RETURN x.name
SELECT p.name, (SELECT json_group_array(l) FROM (SELECT 'Person' AS l UNION ALL SELECT label FROM _label WHERE nid = np.nid)) FROM person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id JOIN _label c ON c.label = 'Customer' AND c.nid = np.nid;
SELECT DISTINCT n.tbl FROM _label l JOIN _node n ON n.nid = l.nid WHERE l.label = 'Agent';
SELECT t.name FROM _label l JOIN _node n ON n.nid = l.nid AND n.tbl = 'person' JOIN "person" t ON t.id = n.key WHERE l.label = 'Agent';

-- s11  SET += a map that holds a null
--   MATCH (p:Person {name: 'Ada'}) SET p += {city: 'Delft', pronouns: 'she', last_seen: null}
ALTER TABLE "person" ADD COLUMN "pronouns";
SELECT id FROM person WHERE name = 'Ada';
UPDATE person SET city = 'Delft', pronouns = 'she', last_seen = NULL WHERE id = ?;  -- params [1]

-- s12  Current facts (a pattern predicate)
--   MATCH (:Person {name: 'Ada'})<-[:ABOUT]-(f:Fact) WHERE NOT (f)-[:SUPERSEDED_BY]->()
--   RETURN f.predicate, f.object ORDER BY f.predicate, f.object
SELECT f.predicate, f.object FROM person p JOIN fact f ON f.subject_id = p.id WHERE p.name = 'Ada' AND NOT EXISTS (SELECT 1 FROM fact g WHERE g.id = f.superseded_by) ORDER BY 1, 2;

-- s13  Untyped pattern, both directions
--   MATCH (:Person {name: 'Ada'})-[r]-(x)
--   RETURN type(r), labels(x), coalesce(x.name, x.object, x.text)
WITH p AS (SELECT np.nid FROM person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id WHERE p.name = 'Ada'), e(rid, type, s, d) AS (SELECT 'IN_SESSION:' || f.id AS rid, 'IN_SESSION' AS type, a.nid AS s, b.nid AS d FROM message f JOIN _node a ON a.tbl = 'message' AND a.key = f.id JOIN _node b ON b.tbl = 'session' AND b.key = f.session_id UNION ALL SELECT 'AUTHOR:' || f.id AS rid, 'AUTHOR' AS type, a.nid AS s, b.nid AS d FROM message f JOIN _node a ON a.tbl = 'message' AND a.key = f.id JOIN _node b ON b.tbl = 'person' AND b.key = f.author_id UNION ALL SELECT 'ABOUT:' || f.id AS rid, 'ABOUT' AS type, a.nid AS s, b.nid AS d FROM fact f JOIN _node a ON a.tbl = 'fact' AND a.key = f.id JOIN _node b ON b.tbl = 'person' AND b.key = f.subject_id UNION ALL SELECT 'SOURCE:' || f.id AS rid, 'SOURCE' AS type, a.nid AS s, b.nid AS d FROM fact f JOIN _node a ON a.tbl = 'fact' AND a.key = f.id JOIN _node b ON b.tbl = 'message' AND b.key = f.source_id UNION ALL SELECT 'SUPERSEDED_BY:' || f.id AS rid, 'SUPERSEDED_BY' AS type, a.nid AS s, b.nid AS d FROM fact f JOIN _node a ON a.tbl = 'fact' AND a.key = f.id JOIN _node b ON b.tbl = 'fact' AND b.key = f.superseded_by UNION ALL SELECT 'message_tool:' || j.rowid, 'USED', a.nid, b.nid FROM message_tool j JOIN _node a ON a.tbl = 'message' AND a.key = j.message_id JOIN _node b ON b.tbl = 'tool' AND b.key = j.tool_id UNION ALL SELECT 'ALLERGIC_TO:' || eid, 'ALLERGIC_TO', src, dst FROM "ALLERGIC_TO" UNION ALL SELECT 'MENTIONS:' || eid, 'MENTIONS', src, dst FROM "MENTIONS" UNION ALL SELECT 'PREFERS:' || eid, 'PREFERS', src, dst FROM "PREFERS") SELECT e.type, e.d FROM p JOIN e ON e.s = p.nid UNION ALL SELECT e.type, e.s FROM p JOIN e ON e.d = p.nid AND e.s <> e.d;
SELECT DISTINCT tbl FROM _node WHERE nid IN (SELECT value FROM json_each(?));  -- params ["[5, 6, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."text" FROM _node n JOIN "message" t ON t."id" = n.key WHERE n.tbl = 'message' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[5, 6, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."name" FROM _node n JOIN "tool" t ON t."id" = n.key WHERE n.tbl = 'tool' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[5, 6, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."object" FROM _node n JOIN "fact" t ON t."id" = n.key WHERE n.tbl = 'fact' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[5, 6, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."name" FROM _node n JOIN "Allergen" t ON t."_id" = n.key WHERE n.tbl = 'Allergen' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[5, 6, 8, 10, 11, 12, 13, 14, 15]"]

-- s14  Variable length, one type
--   MATCH (:Fact {id: 4})-[:SUPERSEDED_BY*1..5]->(g) RETURN g.id, g.object
WITH RECURSIVE walk(id, d, used) AS ( SELECT f.superseded_by, 1, ',' || f.id || ',' FROM fact f JOIN fact g ON g.id = f.superseded_by WHERE f.id = 4 UNION ALL SELECT f.superseded_by, w.d + 1, w.used || f.id || ',' FROM walk w JOIN fact f ON f.id = w.id JOIN fact g ON g.id = f.superseded_by WHERE w.d < 5 AND instr(w.used, ',' || f.id || ',') = 0) SELECT g.id, g.object FROM walk w JOIN fact g ON g.id = w.id;

-- s15  Variable length, untyped
--   MATCH (:Allergen {name: 'peanut'})-[*1..3]-(x)
--   RETURN DISTINCT labels(x), coalesce(x.name, x.object, x.text, x.title)
WITH RECURSIVE start(n) AS ( SELECT na.nid FROM "Allergen" a JOIN _node na ON na.tbl = 'Allergen' AND na.key = a._id WHERE a.name = 'peanut'), e(rid, type, s, d) AS (SELECT 'IN_SESSION:' || f.id AS rid, 'IN_SESSION' AS type, a.nid AS s, b.nid AS d FROM message f JOIN _node a ON a.tbl = 'message' AND a.key = f.id JOIN _node b ON b.tbl = 'session' AND b.key = f.session_id UNION ALL SELECT 'AUTHOR:' || f.id AS rid, 'AUTHOR' AS type, a.nid AS s, b.nid AS d FROM message f JOIN _node a ON a.tbl = 'message' AND a.key = f.id JOIN _node b ON b.tbl = 'person' AND b.key = f.author_id UNION ALL SELECT 'ABOUT:' || f.id AS rid, 'ABOUT' AS type, a.nid AS s, b.nid AS d FROM fact f JOIN _node a ON a.tbl = 'fact' AND a.key = f.id JOIN _node b ON b.tbl = 'person' AND b.key = f.subject_id UNION ALL SELECT 'SOURCE:' || f.id AS rid, 'SOURCE' AS type, a.nid AS s, b.nid AS d FROM fact f JOIN _node a ON a.tbl = 'fact' AND a.key = f.id JOIN _node b ON b.tbl = 'message' AND b.key = f.source_id UNION ALL SELECT 'SUPERSEDED_BY:' || f.id AS rid, 'SUPERSEDED_BY' AS type, a.nid AS s, b.nid AS d FROM fact f JOIN _node a ON a.tbl = 'fact' AND a.key = f.id JOIN _node b ON b.tbl = 'fact' AND b.key = f.superseded_by UNION ALL SELECT 'message_tool:' || j.rowid, 'USED', a.nid, b.nid FROM message_tool j JOIN _node a ON a.tbl = 'message' AND a.key = j.message_id JOIN _node b ON b.tbl = 'tool' AND b.key = j.tool_id UNION ALL SELECT 'ALLERGIC_TO:' || eid, 'ALLERGIC_TO', src, dst FROM "ALLERGIC_TO" UNION ALL SELECT 'MENTIONS:' || eid, 'MENTIONS', src, dst FROM "MENTIONS" UNION ALL SELECT 'PREFERS:' || eid, 'PREFERS', src, dst FROM "PREFERS"), walk(n, d, used) AS ( SELECT e.d, 1, ',' || e.rid || ',' FROM start JOIN e ON e.s = start.n UNION ALL SELECT e.s, 1, ',' || e.rid || ',' FROM start JOIN e ON e.d = start.n AND e.s <> e.d UNION ALL SELECT e.d, w.d + 1, w.used || e.rid || ',' FROM walk w JOIN e ON e.s = w.n WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0 UNION ALL SELECT e.s, w.d + 1, w.used || e.rid || ',' FROM walk w JOIN e ON e.d = w.n AND e.s <> e.d WHERE w.d < 3 AND instr(w.used, ',' || e.rid || ',') = 0) SELECT DISTINCT n FROM walk;
SELECT DISTINCT tbl FROM _node WHERE nid IN (SELECT value FROM json_each(?));  -- params ["[1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."name" FROM _node n JOIN "person" t ON t."id" = n.key WHERE n.tbl = 'person' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."title" FROM _node n JOIN "session" t ON t."id" = n.key WHERE n.tbl = 'session' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."text" FROM _node n JOIN "message" t ON t."id" = n.key WHERE n.tbl = 'message' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."name" FROM _node n JOIN "tool" t ON t."id" = n.key WHERE n.tbl = 'tool' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."object" FROM _node n JOIN "fact" t ON t."id" = n.key WHERE n.tbl = 'fact' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15]"]
SELECT n.nid, (SELECT json_group_array(label) FROM _label WHERE nid = n.nid), t."name" FROM _node n JOIN "Allergen" t ON t."_id" = n.key WHERE n.tbl = 'Allergen' AND n.nid IN (SELECT value FROM json_each(?));  -- params ["[1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15]"]

-- s16  The same property, now with text
--   MATCH (a:Fact {id: 1}), (b:Fact {id: 2}) SET a.confidence = 'certain', b.confidence = '0.95'
UPDATE fact SET confidence = 'certain' WHERE id = 1;
UPDATE fact SET confidence = '0.95' WHERE id = 2;

-- s17  A numeric filter over that property
--   MATCH (f:Fact) WHERE f.confidence > 0.5 RETURN f.id
SELECT id FROM fact WHERE typeof(confidence) IN ('integer', 'real') AND confidence > 0.5;

-- s18  DELETE a relationship
--   MATCH (:Person {name: 'Ada'})-[r:ALLERGIC_TO]->(:Allergen {name: 'peanut'}) DELETE r
SELECT r.eid FROM person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id JOIN "ALLERGIC_TO" r ON r.src = np.nid JOIN _node na ON na.nid = r.dst AND na.tbl = 'Allergen' JOIN "Allergen" a ON a._id = na.key WHERE p.name = 'Ada' AND a.name = 'peanut';
DELETE FROM "ALLERGIC_TO" WHERE eid = ?;  -- params [1]

-- s19  DETACH DELETE a node
--   MATCH (m:Message {id: 10}) DETACH DELETE m
SELECT id FROM message WHERE id = 10;
UPDATE fact SET source_id = NULL WHERE source_id = ?;  -- params [10]
DELETE FROM message_tool WHERE message_id = ?;  -- params [10]
DELETE FROM message WHERE id = ?;  -- params [10]

-- s20  DELETE a connected node (Cypher requires an error)
--   MATCH (p:Person {name: 'Ada'}) DELETE p
SELECT p.id, np.nid FROM person p JOIN _node np ON np.tbl = 'person' AND np.key = p.id WHERE p.name = 'Ada';
SELECT EXISTS (SELECT 1 FROM message WHERE author_id = ?1) OR EXISTS (SELECT 1 FROM fact WHERE subject_id = ?1) OR EXISTS (SELECT 1 FROM "ALLERGIC_TO" WHERE src = ?2 OR dst = ?2) OR EXISTS (SELECT 1 FROM "MENTIONS" WHERE src = ?2 OR dst = ?2) OR EXISTS (SELECT 1 FROM "PREFERS" WHERE src = ?2 OR dst = ?2) OR (?1 IS NULL AND ?2 IS NULL);  -- params [1, 1]
