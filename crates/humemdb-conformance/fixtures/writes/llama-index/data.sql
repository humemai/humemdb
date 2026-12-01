INSERT INTO "chunk_node" ("_key", "embedding", "id", "text") VALUES (1, '[0.1, 0.2, 0.3, 0.4]', 'chunk1', 'Alice met Bob at the chess club');
INSERT INTO "organization_entity_node" ("_key", "embedding", "id", "name") VALUES (1, '[0.2, 0.2, 0.2, 0.2]', 'chess club', 'chess club');
INSERT INTO "person_entity_node" ("_key", "embedding", "id", "name", "triplet_source_id") VALUES (1, '[0.1, 0.2, 0.3, 0.4]', 'alice', 'alice', 'chunk1');
INSERT INTO "person_entity_node" ("_key", "embedding", "id", "name", "triplet_source_id") VALUES (2, '[0.4, 0.3, 0.2, 0.1]', 'bob', 'bob', 'chunk1');
INSERT INTO "knows" ("_key", "_from", "_to", "triplet_source_id") VALUES (1, 1, 2, 'chunk1');
INSERT INTO "member_of" ("_key", "_from", "_to", "triplet_source_id") VALUES (1, 2, 1, 'chunk1');
INSERT INTO "mentions__chunk_node__organization_entity_node" ("_key", "_from", "_to") VALUES (1, 1, 1);
INSERT INTO "mentions__chunk_node__person_entity_node" ("_key", "_from", "_to") VALUES (1, 1, 1);
INSERT INTO "mentions__chunk_node__person_entity_node" ("_key", "_from", "_to") VALUES (2, 1, 2);
