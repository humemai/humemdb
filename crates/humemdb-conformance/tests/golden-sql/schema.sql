-- case schema.index_twice (fixture agent)
-- setup 1
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'RANGE', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'RANGE', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");

-- case schema.index_composite_unnamed (fixture agent)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'humemdb_memory_kind_importance', 'RANGE', 'Memory', 'memory', '["kind","importance"]', NULL, NULL, NULL, 'index', 'humemdb_memory_kind_importance', 'CREATE INDEX IF NOT EXISTS main."humemdb_memory_kind_importance" ON "memory" ("kind", "importance")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'humemdb_memory_kind_importance');
-- execute
CREATE INDEX IF NOT EXISTS main."humemdb_memory_kind_importance" ON "memory" ("kind", "importance");

-- case schema.index_relationship (fixture agent)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'knows_since', 'RANGE', 'KNOWS', 'knows__user__person', '["since"]', NULL, NULL, NULL, 'index', 'knows_since', 'CREATE INDEX IF NOT EXISTS main."knows_since" ON "knows__user__person" ("since")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'knows_since');
-- execute
CREATE INDEX IF NOT EXISTS main."knows_since" ON "knows__user__person" ("since");

-- case schema.index_without_if_not_exists (fixture agent)
-- refused: schema.index.create

-- case schema.index_unmapped_property (fixture agent)
-- refused: schema.index.create

-- case schema.constraint_duplicates (fixture agent)
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'kind' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'UNIQUENESS', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");

-- case schema.constraint_nulls (fixture agent)
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'person' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('person', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'role' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'person_role', 'UNIQUENESS', 'Person', 'person', '["role"]', NULL, NULL, NULL, 'index', 'person_role', 'CREATE UNIQUE INDEX IF NOT EXISTS main."person_role" ON "person" ("role")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'person_role');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."person_role" ON "person" ("role");

-- case schema.constraint_composite (fixture agent)
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 2 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'kind' AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 1) = 'importance' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind_importance', 'UNIQUENESS', 'Memory', 'memory', '["kind","importance"]', NULL, NULL, NULL, 'index', 'memory_kind_importance', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_kind_importance" ON "memory" ("kind", "importance")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind_importance');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_kind_importance" ON "memory" ("kind", "importance");

-- case schema.constraint_twice (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'id' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id', 'UNIQUENESS', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id");
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'id' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id', 'UNIQUENESS', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id");

-- case schema.constraint_then_index (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'id' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id', 'UNIQUENESS', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id");
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id_index', 'RANGE', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id_index', 'CREATE INDEX IF NOT EXISTS main."memory_id_index" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id_index');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_id_index" ON "memory" ("id");

-- case schema.index_then_constraint (fixture agent)
-- setup 1
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id_index', 'RANGE', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id_index', 'CREATE INDEX IF NOT EXISTS main."memory_id_index" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id_index');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_id_index" ON "memory" ("id");
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'id' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id', 'UNIQUENESS', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id");

-- case schema.drop_if_exists (fixture agent)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_kind' LIMIT 1", binds: [] }

-- case schema.drop_index (fixture agent)
-- setup 1
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'RANGE', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_kind' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `memory_kind`. There is no such index.' AS message", binds: [] }

-- case schema.drop_index_if_exists_created (fixture agent)
-- setup 1
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'RANGE', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_kind' LIMIT 1", binds: [] }

-- case schema.drop_index_missing (fixture agent)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_kind' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `memory_kind`. There is no such index.' AS message", binds: [] }

-- case schema.drop_constraint (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'id' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id', 'UNIQUENESS', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id");
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_id' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.ConstraintDropFailed' AS code, 'Unable to drop constraint `memory_id`: No such constraint memory_id.' AS message", binds: [] }

-- case schema.drop_constraint_missing (fixture agent)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_id' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.ConstraintDropFailed' AS code, 'Unable to drop constraint `memory_id`: No such constraint memory_id.' AS message", binds: [] }

-- case schema.drop_constraint_if_exists (fixture agent)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_id' LIMIT 1", binds: [] }

-- case schema.drop_index_of_constraint (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory', 'main') AS l WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' ESCAPE '!' AND (SELECT count(*) FROM pragma_index_info(l.name, 'main')) = 1 AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = 0) = 'id' LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_id', 'UNIQUENESS', 'Memory', 'memory', '["id"]', NULL, NULL, NULL, 'index', 'memory_id', 'CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_id');
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS main."memory_id" ON "memory" ("id");
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_id' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `memory_id`. There is no such index.' AS message", binds: [] }

-- case schema.drop_constraint_of_index (fixture agent)
-- setup 1
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'RANGE', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_kind' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.ConstraintDropFailed' AS code, 'Unable to drop constraint `memory_kind`: No such constraint memory_kind.' AS message", binds: [] }

-- case schema.drop_then_create (fixture agent)
-- setup 1
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'RANGE', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");
-- setup 2
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_kind' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `memory_kind`. There is no such index.' AS message", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_kind', 'RANGE', 'Memory', 'memory', '["kind"]', NULL, NULL, NULL, 'index', 'memory_kind', 'CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'memory_kind');
-- execute
CREATE INDEX IF NOT EXISTS main."memory_kind" ON "memory" ("kind");

-- case schema.fulltext (fixture agent)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content='memory', content_rowid='_key', tokenize='porter unicode61');
-- execute
INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_text' AND object = 'humemdb_fts_memory_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'table', 'humemdb_fts_memory_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content=''memory'', content_rowid=''_key'', tokenize=''porter unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';

-- case schema.fulltext_twice (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content='memory', content_rowid='_key', tokenize='porter unicode61');
-- execute
INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_text' AND object = 'humemdb_fts_memory_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'table', 'humemdb_fts_memory_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content=''memory'', content_rowid=''_key'', tokenize=''porter unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content='memory', content_rowid='_key', tokenize='porter unicode61');
-- execute
INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_text' AND object = 'humemdb_fts_memory_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'table', 'humemdb_fts_memory_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content=''memory'', content_rowid=''_key'', tokenize=''porter unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';

-- case schema.fulltext_cjk (fixture agent)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", content='memory', content_rowid='_key', tokenize='trigram');
-- execute
INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_text' AND object = 'humemdb_fts_memory_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text") VALUES (new."_key", new."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text") VALUES ('delete', old."_key", old."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text") VALUES ('delete', old."_key", old."text"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text") VALUES (new."_key", new."text"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'trigram', 'table', 'humemdb_fts_memory_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", content=''memory'', content_rowid=''_key'', tokenize=''trigram'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_memory_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text") VALUES (new."_key", new."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_memory_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text") VALUES (''delete'', old."_key", old."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_memory_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text") VALUES (''delete'', old."_key", old."text"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text") VALUES (new."_key", new."text"); END';

-- case schema.drop_fulltext (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content='memory', content_rowid='_key', tokenize='porter unicode61');
-- execute
INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_text' AND object = 'humemdb_fts_memory_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'table', 'humemdb_fts_memory_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content=''memory'', content_rowid=''_key'', tokenize=''porter unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `memory_text`. There is no such index.' AS message", binds: [] }

-- case schema.drop_constraint_of_fulltext (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content='memory', content_rowid='_key', tokenize='porter unicode61');
-- execute
INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_text' AND object = 'humemdb_fts_memory_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES ('delete', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'table', 'humemdb_fts_memory_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_memory_text" USING fts5("text", "kind", content=''memory'', content_rowid=''_key'', tokenize=''porter unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_text', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_memory_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_memory_text_update" AFTER UPDATE OF "_key", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_memory_text"("humemdb_fts_memory_text", rowid, "text", "kind") VALUES (''delete'', old."_key", old."text", old."kind"); INSERT INTO "humemdb_fts_memory_text"(rowid, "text", "kind") VALUES (new."_key", new."text", new."kind"); END';
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.ConstraintDropFailed' AS code, 'Unable to drop constraint `memory_text`: No such constraint memory_text.' AS message", binds: [] }

-- case schema.vector (fixture agent)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT "_key", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_memory_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';

-- case schema.vector_twice (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT "_key", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_memory_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT "_key", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_memory_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';

-- case schema.drop_vector (fixture agent)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT "_key", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
INSERT INTO "humemdb_vec_memory_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'memory_embedding' AND object = 'humemdb_vec_memory_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_memory_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_memory_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'memory_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_memory_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_memory_embedding_update" AFTER UPDATE OF "_key", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_memory_embedding" WHERE rowid = old."_key"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_memory_embedding"(rowid, vector) SELECT new."_key", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'memory_embedding' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `memory_embedding`. There is no such index.' AS message", binds: [] }

-- case agent-memory.module.1703 (fixture agent-memory)
-- refused: schema.index.create

-- case agent-memory.module.1709 (fixture agent-memory)
-- refused: schema.index.create

-- case agent-memory.create_constraint_query.1734 (fixture agent-memory)
-- refused: schema.constraint.unique

-- case agent-memory.create_index_query.1752 (fixture agent-memory)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_name', 'RANGE', 'Entity', 'entity_object', '["id"]', NULL, NULL, NULL, 'index', 'entity_name_entity_object', 'CREATE INDEX IF NOT EXISTS main."entity_name_entity_object" ON "entity_object" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_name_entity_object');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_name_entity_object" ON "entity_object" ("id");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_name', 'RANGE', 'Entity', 'entity_person', '["id"]', NULL, NULL, NULL, 'index', 'entity_name_entity_person', 'CREATE INDEX IF NOT EXISTS main."entity_name_entity_person" ON "entity_person" ("id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_name_entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_name_entity_person" ON "entity_person" ("id");

-- case agent-memory.create_text_index_query.1770 (fixture agent-memory)
-- refused: ext.schema

-- case agent-memory.create_vector_index_query.1791 (fixture agent-memory)
-- refused: schema.index.vector_fulltext

-- case agent-memory.create_point_index_query.1815 (fixture agent-memory)
-- refused: ext.schema

-- case agent-memory.drop_constraint_query.1831 (fixture agent-memory)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'entity_id' LIMIT 1", binds: [] }

-- case agent-memory.drop_index_query.1843 (fixture agent-memory)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'entity_id' LIMIT 1", binds: [] }

-- case agent-memory.module.1847 (fixture agent-memory)
-- refused: schema.show

-- case agent-memory.module.1848 (fixture agent-memory)
-- refused: schema.show

-- case agent-memory.module.1849 (fixture agent-memory)
-- refused: schema.show

-- case agent-memory.module.1850 (fixture agent-memory)
-- refused: schema.show

-- case agent-memory.module.1852 (fixture agent-memory)
-- refused: schema.show

-- case cognee.initialize.221 (fixture cognee)
-- refused: schema.constraint.unique

-- case graphiti.delete_all_indexes.73 (fixture graphiti)
-- error: SyntaxError

-- case graphiti.get_range_indices.45 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_uuid', 'RANGE', 'Entity', 'entity', '["uuid"]', NULL, NULL, NULL, 'index', 'entity_uuid_entity', 'CREATE INDEX IF NOT EXISTS main."entity_uuid_entity" ON "entity" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_uuid_entity');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_uuid_entity" ON "entity" ("uuid");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_uuid', 'RANGE', 'Entity', 'entity_person', '["uuid"]', NULL, NULL, NULL, 'index', 'entity_uuid_entity_person', 'CREATE INDEX IF NOT EXISTS main."entity_uuid_entity_person" ON "entity_person" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_uuid_entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_uuid_entity_person" ON "entity_person" ("uuid");

-- case graphiti.get_range_indices.46 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'episode_uuid', 'RANGE', 'Episodic', 'episodic', '["uuid"]', NULL, NULL, NULL, 'index', 'episode_uuid', 'CREATE INDEX IF NOT EXISTS main."episode_uuid" ON "episodic" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'episode_uuid');
-- execute
CREATE INDEX IF NOT EXISTS main."episode_uuid" ON "episodic" ("uuid");

-- case graphiti.get_range_indices.47 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'community_uuid', 'RANGE', 'Community', 'community', '["uuid"]', NULL, NULL, NULL, 'index', 'community_uuid', 'CREATE INDEX IF NOT EXISTS main."community_uuid" ON "community" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'community_uuid');
-- execute
CREATE INDEX IF NOT EXISTS main."community_uuid" ON "community" ("uuid");

-- case graphiti.get_range_indices.48 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'saga_uuid', 'RANGE', 'Saga', 'saga', '["uuid"]', NULL, NULL, NULL, 'index', 'saga_uuid', 'CREATE INDEX IF NOT EXISTS main."saga_uuid" ON "saga" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'saga_uuid');
-- execute
CREATE INDEX IF NOT EXISTS main."saga_uuid" ON "saga" ("uuid");

-- case graphiti.get_range_indices.49 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'relation_uuid', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity', '["uuid"]', NULL, NULL, NULL, 'index', 'relation_uuid_relates_to__entity_person__entity', 'CREATE INDEX IF NOT EXISTS main."relation_uuid_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'relation_uuid_relates_to__entity_person__entity');
-- execute
CREATE INDEX IF NOT EXISTS main."relation_uuid_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("uuid");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'relation_uuid', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity_person', '["uuid"]', NULL, NULL, NULL, 'index', 'relation_uuid_relates_to__entity_person__entity_person', 'CREATE INDEX IF NOT EXISTS main."relation_uuid_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'relation_uuid_relates_to__entity_person__entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."relation_uuid_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("uuid");

-- case graphiti.get_range_indices.50 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'mention_uuid', 'RANGE', 'MENTIONS', 'mentions__episodic__entity', '["uuid"]', NULL, NULL, NULL, 'index', 'mention_uuid_mentions__episodic__entity', 'CREATE INDEX IF NOT EXISTS main."mention_uuid_mentions__episodic__entity" ON "mentions__episodic__entity" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'mention_uuid_mentions__episodic__entity');
-- execute
CREATE INDEX IF NOT EXISTS main."mention_uuid_mentions__episodic__entity" ON "mentions__episodic__entity" ("uuid");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'mention_uuid', 'RANGE', 'MENTIONS', 'mentions__episodic__entity_person', '["uuid"]', NULL, NULL, NULL, 'index', 'mention_uuid_mentions__episodic__entity_person', 'CREATE INDEX IF NOT EXISTS main."mention_uuid_mentions__episodic__entity_person" ON "mentions__episodic__entity_person" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'mention_uuid_mentions__episodic__entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."mention_uuid_mentions__episodic__entity_person" ON "mentions__episodic__entity_person" ("uuid");

-- case graphiti.get_range_indices.51 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'has_member_uuid', 'RANGE', 'HAS_MEMBER', 'has_member', '["uuid"]', NULL, NULL, NULL, 'index', 'has_member_uuid', 'CREATE INDEX IF NOT EXISTS main."has_member_uuid" ON "has_member" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'has_member_uuid');
-- execute
CREATE INDEX IF NOT EXISTS main."has_member_uuid" ON "has_member" ("uuid");

-- case graphiti.get_range_indices.52 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'has_episode_uuid', 'RANGE', 'HAS_EPISODE', 'has_episode', '["uuid"]', NULL, NULL, NULL, 'index', 'has_episode_uuid', 'CREATE INDEX IF NOT EXISTS main."has_episode_uuid" ON "has_episode" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'has_episode_uuid');
-- execute
CREATE INDEX IF NOT EXISTS main."has_episode_uuid" ON "has_episode" ("uuid");

-- case graphiti.get_range_indices.53 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'next_episode_uuid', 'RANGE', 'NEXT_EPISODE', 'next_episode', '["uuid"]', NULL, NULL, NULL, 'index', 'next_episode_uuid', 'CREATE INDEX IF NOT EXISTS main."next_episode_uuid" ON "next_episode" ("uuid")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'next_episode_uuid');
-- execute
CREATE INDEX IF NOT EXISTS main."next_episode_uuid" ON "next_episode" ("uuid");

-- case graphiti.get_range_indices.54 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_group_id', 'RANGE', 'Entity', 'entity', '["group_id"]', NULL, NULL, NULL, 'index', 'entity_group_id_entity', 'CREATE INDEX IF NOT EXISTS main."entity_group_id_entity" ON "entity" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_group_id_entity');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_group_id_entity" ON "entity" ("group_id");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_group_id', 'RANGE', 'Entity', 'entity_person', '["group_id"]', NULL, NULL, NULL, 'index', 'entity_group_id_entity_person', 'CREATE INDEX IF NOT EXISTS main."entity_group_id_entity_person" ON "entity_person" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_group_id_entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_group_id_entity_person" ON "entity_person" ("group_id");

-- case graphiti.get_range_indices.55 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'episode_group_id', 'RANGE', 'Episodic', 'episodic', '["group_id"]', NULL, NULL, NULL, 'index', 'episode_group_id', 'CREATE INDEX IF NOT EXISTS main."episode_group_id" ON "episodic" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'episode_group_id');
-- execute
CREATE INDEX IF NOT EXISTS main."episode_group_id" ON "episodic" ("group_id");

-- case graphiti.get_range_indices.56 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'community_group_id', 'RANGE', 'Community', 'community', '["group_id"]', NULL, NULL, NULL, 'index', 'community_group_id', 'CREATE INDEX IF NOT EXISTS main."community_group_id" ON "community" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'community_group_id');
-- execute
CREATE INDEX IF NOT EXISTS main."community_group_id" ON "community" ("group_id");

-- case graphiti.get_range_indices.57 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'saga_group_id', 'RANGE', 'Saga', 'saga', '["group_id"]', NULL, NULL, NULL, 'index', 'saga_group_id', 'CREATE INDEX IF NOT EXISTS main."saga_group_id" ON "saga" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'saga_group_id');
-- execute
CREATE INDEX IF NOT EXISTS main."saga_group_id" ON "saga" ("group_id");

-- case graphiti.get_range_indices.58 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'relation_group_id', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity', '["group_id"]', NULL, NULL, NULL, 'index', 'relation_group_id_relates_to__entity_person__entity', 'CREATE INDEX IF NOT EXISTS main."relation_group_id_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'relation_group_id_relates_to__entity_person__entity');
-- execute
CREATE INDEX IF NOT EXISTS main."relation_group_id_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("group_id");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'relation_group_id', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity_person', '["group_id"]', NULL, NULL, NULL, 'index', 'relation_group_id_relates_to__entity_person__entity_person', 'CREATE INDEX IF NOT EXISTS main."relation_group_id_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'relation_group_id_relates_to__entity_person__entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."relation_group_id_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("group_id");

-- case graphiti.get_range_indices.59 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'mention_group_id', 'RANGE', 'MENTIONS', 'mentions__episodic__entity', '["group_id"]', NULL, NULL, NULL, 'index', 'mention_group_id_mentions__episodic__entity', 'CREATE INDEX IF NOT EXISTS main."mention_group_id_mentions__episodic__entity" ON "mentions__episodic__entity" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'mention_group_id_mentions__episodic__entity');
-- execute
CREATE INDEX IF NOT EXISTS main."mention_group_id_mentions__episodic__entity" ON "mentions__episodic__entity" ("group_id");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'mention_group_id', 'RANGE', 'MENTIONS', 'mentions__episodic__entity_person', '["group_id"]', NULL, NULL, NULL, 'index', 'mention_group_id_mentions__episodic__entity_person', 'CREATE INDEX IF NOT EXISTS main."mention_group_id_mentions__episodic__entity_person" ON "mentions__episodic__entity_person" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'mention_group_id_mentions__episodic__entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."mention_group_id_mentions__episodic__entity_person" ON "mentions__episodic__entity_person" ("group_id");

-- case graphiti.get_range_indices.60 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'has_episode_group_id', 'RANGE', 'HAS_EPISODE', 'has_episode', '["group_id"]', NULL, NULL, NULL, 'index', 'has_episode_group_id', 'CREATE INDEX IF NOT EXISTS main."has_episode_group_id" ON "has_episode" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'has_episode_group_id');
-- execute
CREATE INDEX IF NOT EXISTS main."has_episode_group_id" ON "has_episode" ("group_id");

-- case graphiti.get_range_indices.61 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'next_episode_group_id', 'RANGE', 'NEXT_EPISODE', 'next_episode', '["group_id"]', NULL, NULL, NULL, 'index', 'next_episode_group_id', 'CREATE INDEX IF NOT EXISTS main."next_episode_group_id" ON "next_episode" ("group_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'next_episode_group_id');
-- execute
CREATE INDEX IF NOT EXISTS main."next_episode_group_id" ON "next_episode" ("group_id");

-- case graphiti.get_range_indices.62 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'name_entity_index', 'RANGE', 'Entity', 'entity', '["name"]', NULL, NULL, NULL, 'index', 'name_entity_index_entity', 'CREATE INDEX IF NOT EXISTS main."name_entity_index_entity" ON "entity" ("name")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'name_entity_index_entity');
-- execute
CREATE INDEX IF NOT EXISTS main."name_entity_index_entity" ON "entity" ("name");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'name_entity_index', 'RANGE', 'Entity', 'entity_person', '["name"]', NULL, NULL, NULL, 'index', 'name_entity_index_entity_person', 'CREATE INDEX IF NOT EXISTS main."name_entity_index_entity_person" ON "entity_person" ("name")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'name_entity_index_entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."name_entity_index_entity_person" ON "entity_person" ("name");

-- case graphiti.get_range_indices.63 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'saga_name', 'RANGE', 'Saga', 'saga', '["name"]', NULL, NULL, NULL, 'index', 'saga_name', 'CREATE INDEX IF NOT EXISTS main."saga_name" ON "saga" ("name")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'saga_name');
-- execute
CREATE INDEX IF NOT EXISTS main."saga_name" ON "saga" ("name");

-- case graphiti.get_range_indices.64 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_at_entity_index', 'RANGE', 'Entity', 'entity', '["created_at"]', NULL, NULL, NULL, 'index', 'created_at_entity_index_entity', 'CREATE INDEX IF NOT EXISTS main."created_at_entity_index_entity" ON "entity" ("created_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'created_at_entity_index_entity');
-- execute
CREATE INDEX IF NOT EXISTS main."created_at_entity_index_entity" ON "entity" ("created_at");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_at_entity_index', 'RANGE', 'Entity', 'entity_person', '["created_at"]', NULL, NULL, NULL, 'index', 'created_at_entity_index_entity_person', 'CREATE INDEX IF NOT EXISTS main."created_at_entity_index_entity_person" ON "entity_person" ("created_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'created_at_entity_index_entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."created_at_entity_index_entity_person" ON "entity_person" ("created_at");

-- case graphiti.get_range_indices.65 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_at_episodic_index', 'RANGE', 'Episodic', 'episodic', '["created_at"]', NULL, NULL, NULL, 'index', 'created_at_episodic_index', 'CREATE INDEX IF NOT EXISTS main."created_at_episodic_index" ON "episodic" ("created_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'created_at_episodic_index');
-- execute
CREATE INDEX IF NOT EXISTS main."created_at_episodic_index" ON "episodic" ("created_at");

-- case graphiti.get_range_indices.66 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'valid_at_episodic_index', 'RANGE', 'Episodic', 'episodic', '["valid_at"]', NULL, NULL, NULL, 'index', 'valid_at_episodic_index', 'CREATE INDEX IF NOT EXISTS main."valid_at_episodic_index" ON "episodic" ("valid_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'valid_at_episodic_index');
-- execute
CREATE INDEX IF NOT EXISTS main."valid_at_episodic_index" ON "episodic" ("valid_at");

-- case graphiti.get_range_indices.67 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'name_edge_index', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity', '["name"]', NULL, NULL, NULL, 'index', 'name_edge_index_relates_to__entity_person__entity', 'CREATE INDEX IF NOT EXISTS main."name_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("name")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'name_edge_index_relates_to__entity_person__entity');
-- execute
CREATE INDEX IF NOT EXISTS main."name_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("name");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'name_edge_index', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity_person', '["name"]', NULL, NULL, NULL, 'index', 'name_edge_index_relates_to__entity_person__entity_person', 'CREATE INDEX IF NOT EXISTS main."name_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("name")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'name_edge_index_relates_to__entity_person__entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."name_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("name");

-- case graphiti.get_range_indices.68 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_at_edge_index', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity', '["created_at"]', NULL, NULL, NULL, 'index', 'created_at_edge_index_relates_to__entity_person__entity', 'CREATE INDEX IF NOT EXISTS main."created_at_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("created_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'created_at_edge_index_relates_to__entity_person__entity');
-- execute
CREATE INDEX IF NOT EXISTS main."created_at_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("created_at");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_at_edge_index', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity_person', '["created_at"]', NULL, NULL, NULL, 'index', 'created_at_edge_index_relates_to__entity_person__entity_person', 'CREATE INDEX IF NOT EXISTS main."created_at_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("created_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'created_at_edge_index_relates_to__entity_person__entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."created_at_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("created_at");

-- case graphiti.get_range_indices.69 (fixture graphiti)
-- refused: schema.index.create

-- case graphiti.get_range_indices.70 (fixture graphiti)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'valid_at_edge_index', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity', '["valid_at"]', NULL, NULL, NULL, 'index', 'valid_at_edge_index_relates_to__entity_person__entity', 'CREATE INDEX IF NOT EXISTS main."valid_at_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("valid_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'valid_at_edge_index_relates_to__entity_person__entity');
-- execute
CREATE INDEX IF NOT EXISTS main."valid_at_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("valid_at");
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'valid_at_edge_index', 'RANGE', 'RELATES_TO', 'relates_to__entity_person__entity_person', '["valid_at"]', NULL, NULL, NULL, 'index', 'valid_at_edge_index_relates_to__entity_person__entity_person', 'CREATE INDEX IF NOT EXISTS main."valid_at_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("valid_at")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'valid_at_edge_index_relates_to__entity_person__entity_person');
-- execute
CREATE INDEX IF NOT EXISTS main."valid_at_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("valid_at");

-- case graphiti.get_range_indices.71 (fixture graphiti)
-- refused: schema.index.create

-- case graphiti.get_fulltext_indices.102 (fixture graphiti)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_episode_content" USING fts5("content", "source", "source_description", "group_id", content='episodic', content_rowid='_key', tokenize='porter unicode61');
-- execute
INSERT INTO "humemdb_fts_episode_content"("humemdb_fts_episode_content") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'episode_content' AND object = 'humemdb_fts_episode_content');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_episode_content_insert" AFTER INSERT ON "episodic" BEGIN INSERT INTO "humemdb_fts_episode_content"(rowid, "content", "source", "source_description", "group_id") VALUES (new."_key", new."content", new."source", new."source_description", new."group_id"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_episode_content_delete" AFTER DELETE ON "episodic" BEGIN INSERT INTO "humemdb_fts_episode_content"("humemdb_fts_episode_content", rowid, "content", "source", "source_description", "group_id") VALUES ('delete', old."_key", old."content", old."source", old."source_description", old."group_id"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_episode_content_update" AFTER UPDATE OF "_key", "content", "source", "source_description", "group_id" ON "episodic" BEGIN INSERT INTO "humemdb_fts_episode_content"("humemdb_fts_episode_content", rowid, "content", "source", "source_description", "group_id") VALUES ('delete', old."_key", old."content", old."source", old."source_description", old."group_id"); INSERT INTO "humemdb_fts_episode_content"(rowid, "content", "source", "source_description", "group_id") VALUES (new."_key", new."content", new."source", new."source_description", new."group_id"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'episode_content', 'FULLTEXT', 'Episodic', 'episodic', '["content","source","source_description","group_id"]', NULL, NULL, 'porter unicode61', 'table', 'humemdb_fts_episode_content', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_episode_content" USING fts5("content", "source", "source_description", "group_id", content=''episodic'', content_rowid=''_key'', tokenize=''porter unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'episode_content', 'FULLTEXT', 'Episodic', 'episodic', '["content","source","source_description","group_id"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_episode_content_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_episode_content_insert" AFTER INSERT ON "episodic" BEGIN INSERT INTO "humemdb_fts_episode_content"(rowid, "content", "source", "source_description", "group_id") VALUES (new."_key", new."content", new."source", new."source_description", new."group_id"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'episode_content', 'FULLTEXT', 'Episodic', 'episodic', '["content","source","source_description","group_id"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_episode_content_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_episode_content_delete" AFTER DELETE ON "episodic" BEGIN INSERT INTO "humemdb_fts_episode_content"("humemdb_fts_episode_content", rowid, "content", "source", "source_description", "group_id") VALUES (''delete'', old."_key", old."content", old."source", old."source_description", old."group_id"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'episode_content', 'FULLTEXT', 'Episodic', 'episodic', '["content","source","source_description","group_id"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_episode_content_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_episode_content_update" AFTER UPDATE OF "_key", "content", "source", "source_description", "group_id" ON "episodic" BEGIN INSERT INTO "humemdb_fts_episode_content"("humemdb_fts_episode_content", rowid, "content", "source", "source_description", "group_id") VALUES (''delete'', old."_key", old."content", old."source", old."source_description", old."group_id"); INSERT INTO "humemdb_fts_episode_content"(rowid, "content", "source", "source_description", "group_id") VALUES (new."_key", new."content", new."source", new."source_description", new."group_id"); END';

-- case graphiti.get_fulltext_indices.104 (fixture graphiti)
-- refused: schema.index.vector_fulltext

-- case graphiti.get_fulltext_indices.106 (fixture graphiti)
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_community_name" USING fts5("name", "group_id", content='community', content_rowid='_key', tokenize='porter unicode61');
-- execute
INSERT INTO "humemdb_fts_community_name"("humemdb_fts_community_name") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'community_name' AND object = 'humemdb_fts_community_name');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_community_name_insert" AFTER INSERT ON "community" BEGIN INSERT INTO "humemdb_fts_community_name"(rowid, "name", "group_id") VALUES (new."_key", new."name", new."group_id"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_community_name_delete" AFTER DELETE ON "community" BEGIN INSERT INTO "humemdb_fts_community_name"("humemdb_fts_community_name", rowid, "name", "group_id") VALUES ('delete', old."_key", old."name", old."group_id"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_community_name_update" AFTER UPDATE OF "_key", "name", "group_id" ON "community" BEGIN INSERT INTO "humemdb_fts_community_name"("humemdb_fts_community_name", rowid, "name", "group_id") VALUES ('delete', old."_key", old."name", old."group_id"); INSERT INTO "humemdb_fts_community_name"(rowid, "name", "group_id") VALUES (new."_key", new."name", new."group_id"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'community_name', 'FULLTEXT', 'Community', 'community', '["name","group_id"]', NULL, NULL, 'porter unicode61', 'table', 'humemdb_fts_community_name', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_community_name" USING fts5("name", "group_id", content=''community'', content_rowid=''_key'', tokenize=''porter unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'community_name', 'FULLTEXT', 'Community', 'community', '["name","group_id"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_community_name_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_community_name_insert" AFTER INSERT ON "community" BEGIN INSERT INTO "humemdb_fts_community_name"(rowid, "name", "group_id") VALUES (new."_key", new."name", new."group_id"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'community_name', 'FULLTEXT', 'Community', 'community', '["name","group_id"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_community_name_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_community_name_delete" AFTER DELETE ON "community" BEGIN INSERT INTO "humemdb_fts_community_name"("humemdb_fts_community_name", rowid, "name", "group_id") VALUES (''delete'', old."_key", old."name", old."group_id"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'community_name', 'FULLTEXT', 'Community', 'community', '["name","group_id"]', NULL, NULL, 'porter unicode61', 'trigger', 'humemdb_fts_community_name_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_community_name_update" AFTER UPDATE OF "_key", "name", "group_id" ON "community" BEGIN INSERT INTO "humemdb_fts_community_name"("humemdb_fts_community_name", rowid, "name", "group_id") VALUES (''delete'', old."_key", old."name", old."group_id"); INSERT INTO "humemdb_fts_community_name"(rowid, "name", "group_id") VALUES (new."_key", new."name", new."group_id"); END';

-- case graphiti.get_fulltext_indices.108 (fixture graphiti)
-- refused: schema.index.vector_fulltext

-- case llama-index.__init__.93 (fixture llama-index)
-- refused: schema.constraint.unique

-- case llama-index.__init__.100 (fixture llama-index)
-- error: SyntaxError

-- case llama-index.__init__.202 (fixture llama-index)
-- refused: schema.constraint.unique

-- case llama-index.__init__.206 (fixture llama-index)
-- refused: schema.constraint.unique

-- case llama-index.__init__.212 (fixture llama-index)
-- refused: schema.index.vector_fulltext

-- case mcp-neo4j.create_fulltext_index.122 (fixture mcp-neo4j)
-- refused: schema.index.vector_fulltext

-- case mem0.__init__.48 (fixture mem0)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_single', 'RANGE', '__Entity__', 'entity', '["user_id"]', NULL, NULL, NULL, 'index', 'entity_single', 'CREATE INDEX IF NOT EXISTS main."entity_single" ON "entity" ("user_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_single');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_single" ON "entity" ("user_id");

-- case mem0.__init__.53 (fixture mem0)
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'entity_composite', 'RANGE', '__Entity__', 'entity', '["name","user_id"]', NULL, NULL, NULL, 'index', 'entity_composite', 'CREATE INDEX IF NOT EXISTS main."entity_composite" ON "entity" ("name", "user_id")' WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'entity_composite');
-- execute
CREATE INDEX IF NOT EXISTS main."entity_composite" ON "entity" ("name", "user_id");

