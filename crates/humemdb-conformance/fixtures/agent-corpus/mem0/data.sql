INSERT INTO "entity" ("_key", "created", "embedding", "mentions", "name", "user_id") VALUES (1, 1767225600000, '[0.1, 0.2, 0.3, 0.4]', 2, 'alice', 'u1');
INSERT INTO "entity" ("_key", "created", "embedding", "mentions", "name", "user_id") VALUES (2, 1767225600000, '[0.4, 0.3, 0.2, 0.1]', 1, 'pizza', 'u1');
INSERT INTO "entity" ("_key", "created", "embedding", "mentions", "name", "user_id") VALUES (3, 1767225600000, '[0.11, 0.2, 0.3, 0.4]', 1, 'bob', 'u1');
INSERT INTO "entity" ("_key", "created", "embedding", "mentions", "name", "user_id") VALUES (4, 1767225600000, '[0.1, 0.2, 0.3, 0.4]', 1, 'carol', 'u2');
INSERT INTO "knows" ("_key", "_from", "_to", "created_at", "mentions", "valid") VALUES (1, 1, 3, 1767225600000, 1, 1);
INSERT INTO "likes" ("_key", "_from", "_to", "created_at", "invalidated_at", "mentions", "valid") VALUES (1, 1, 2, 1767225600000, NULL, 1, 1);
INSERT INTO "likes" ("_key", "_from", "_to", "created_at", "invalidated_at", "mentions", "valid") VALUES (2, 3, 2, 1767225600000, '2026-02-01T00:00:00.000000000+00:00', 1, 0);
