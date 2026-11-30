INSERT INTO "memory_organization" ("_key", "name", "observations", "type") VALUES (1, 'Acme', '["a company"]', 'organization');
INSERT INTO "memory_person" ("_key", "name", "observations", "type") VALUES (1, 'Alice', '["likes coffee", "works at Acme"]', 'person');
INSERT INTO "memory_person" ("_key", "name", "observations", "type") VALUES (2, 'Bob', '["plays chess"]', 'person');
INSERT INTO "knows" ("_key", "_from", "_to") VALUES (1, 1, 2);
INSERT INTO "works_at" ("_key", "_from", "_to") VALUES (1, 1, 1);
