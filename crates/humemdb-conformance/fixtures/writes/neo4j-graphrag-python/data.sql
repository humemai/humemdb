INSERT INTO "chunk" ("_key", "embedding", "id", "text") VALUES (1, '[0.1, 0.2, 0.3, 0.4]', 'k1', 'Alice met Bob');
INSERT INTO "chunk" ("_key", "embedding", "id", "text") VALUES (2, '[0.4, 0.3, 0.2, 0.1]', 'k2', 'Bob plays chess');
INSERT INTO "person_entity_kgbuilder" ("_key", "__tmp_internal_id", "name") VALUES (1, 'x1', 'Alice');
INSERT INTO "person_entity_kgbuilder" ("_key", "__tmp_internal_id", "name") VALUES (2, 'x2', 'Bob');
INSERT INTO "from_chunk" ("_key", "_from", "_to") VALUES (1, 1, 1);
INSERT INTO "from_chunk" ("_key", "_from", "_to") VALUES (2, 2, 1);
INSERT INTO "knows" ("_key", "_from", "_to") VALUES (1, 1, 2);
