-- case ft.alone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c3", "q1"."score" AS "c4" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") ORDER BY "c4" DESC NULLS FIRST;

-- case ft.limit_node (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_set(json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"))), '$._labels', json("w10"."c4")) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", "t2"."embedding" AS "c8", "q1"."score" AS "c9" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT 2) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT 2)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") ORDER BY "c9" DESC NULLS FIRST) AS "w10";

-- case ft.filter (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q, ?2=$kind
SELECT "t2"."text" AS "c3" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") WHERE ("t2"."kind" = ?2) ORDER BY "q1"."score" DESC NULLS FIRST;

-- case ft.standalone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q, ?2=$limit
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_set(json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"))), '$._labels', json("w10"."c4")) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", "t2"."embedding" AS "c8", "q1"."score" AS "c9" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT ?2) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT ?2)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key")) AS "w10";

-- case ft.match_after (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c18", "m17"."c14" AS "c19" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") JOIN (SELECT "n15"."id" AS "c3", "n16"."name" AS "c14" FROM "memory" AS "n15" JOIN "topic" AS "n16" WHERE ("n15"."topic_id" = "n16"."id")) AS "m17" ON ("t2"."id" = "m17"."c3") ORDER BY "q1"."score" DESC NULLS FIRST;

-- case ft.with_count (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "w5"."c3" AS "c6", "w5"."c4" AS "c7" FROM (SELECT "t2"."kind" AS "c3", count(*) AS "c4" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") GROUP BY "t2"."kind") AS "w5";

-- case ft.no_index (fixture memory)
-- error: ProcedureCallFailed

-- case ft.cjk_zh2 (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_cjk` reads the FTS5 table `memory_cjk`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_cjk USING fts5(text, kind, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_cjk(memory_cjk) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c3" FROM (SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", -bm25("memory_cjk") AS "score" FROM "memory_cjk" WHERE "memory_cjk" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_cjk"), "memory_cjk".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", 0.0 AS "score" FROM "memory_cjk" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') AND ("memory_cjk"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\' OR "memory_cjk"."kind" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_cjk".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key");

-- case ft.cjk_zh3 (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_cjk` reads the FTS5 table `memory_cjk`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_cjk USING fts5(text, kind, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_cjk(memory_cjk) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c3" FROM (SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", -bm25("memory_cjk") AS "score" FROM "memory_cjk" WHERE "memory_cjk" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_cjk"), "memory_cjk".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", 0.0 AS "score" FROM "memory_cjk" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') AND ("memory_cjk"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\' OR "memory_cjk"."kind" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_cjk".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key");

-- case ft.cjk_ja (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_cjk` reads the FTS5 table `memory_cjk`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_cjk USING fts5(text, kind, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_cjk(memory_cjk) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c3" FROM (SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", -bm25("memory_cjk") AS "score" FROM "memory_cjk" WHERE "memory_cjk" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_cjk"), "memory_cjk".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", 0.0 AS "score" FROM "memory_cjk" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') AND ("memory_cjk"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\' OR "memory_cjk"."kind" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_cjk".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key");

-- case ft.cjk_ko2 (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_cjk` reads the FTS5 table `memory_cjk`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_cjk USING fts5(text, kind, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_cjk(memory_cjk) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c3" FROM (SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", -bm25("memory_cjk") AS "score" FROM "memory_cjk" WHERE "memory_cjk" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_cjk"), "memory_cjk".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_cjk".rowid AS "key", 0.0 AS "score" FROM "memory_cjk" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_cjk' AND sql LIKE '%trigram%') AND ("memory_cjk"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\' OR "memory_cjk"."kind" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_cjk".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key");

-- case vec.alone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json), ?2=$k
SELECT "t2"."id" AS "c3", "q1"."score" AS "c4" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", vec1_from_json(?1)) / 2.0 AS "score" FROM "memory_vec"(vec1_from_json(?1), '{K:' || CAST(?2 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") ORDER BY "c4" DESC NULLS FIRST;

-- case vec.threshold_filter (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$embedding (json), ?2=$limit, ?3=$threshold, ?4=$kind
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_set(json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"))), '$._labels', json("w10"."c4")) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", "t2"."embedding" AS "c8", "q1"."score" AS "c9" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", vec1_from_json(?1)) / 2.0 AS "score" FROM "memory_vec"(vec1_from_json(?1), '{K:' || CAST(?2 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") WHERE (("q1"."score" >= ?3) AND ("t2"."kind" = ?4)) ORDER BY "c9" DESC NULLS FIRST) AS "w10";

-- case vec.match_after (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json)
SELECT "t2"."id" AS "c18", "m17"."c14" AS "c19", "q1"."score" AS "c20" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", vec1_from_json(?1)) / 2.0 AS "score" FROM "memory_vec"(vec1_from_json(?1), '{K:' || CAST(4 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") JOIN (SELECT "n15"."id" AS "c3", "n16"."name" AS "c14" FROM "memory" AS "n15" JOIN "topic" AS "n16" WHERE ("n15"."topic_id" = "n16"."id")) AS "m17" ON ("t2"."id" = "m17"."c3") ORDER BY "c20" DESC NULLS FIRST;

-- case vec.round (fixture memory)
-- refused: read.functions.scalar

-- case vec.standalone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json)
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_set(json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"))), '$._labels', json("w10"."c4")) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", "t2"."embedding" AS "c8", "q1"."score" AS "c9" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", vec1_from_json(?1)) / 2.0 AS "score" FROM "memory_vec"(vec1_from_json(?1), '{K:' || CAST(2 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key")) AS "w10";

-- case vec.no_index (fixture memory)
-- error: IndexNotFound

-- case created.ft (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_text" USING fts5("text", content='memory', content_rowid='id', tokenize='unicode61');
-- execute
INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_text' AND object = 'humemdb_fts_created_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES ('delete', old."id", old."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_update" AFTER UPDATE OF "id", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES ('delete', old."id", old."text"); INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'table', 'humemdb_fts_created_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_text" USING fts5("text", content=''memory'', content_rowid=''id'', tokenize=''unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES (''delete'', old."id", old."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_update" AFTER UPDATE OF "id", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES (''delete'', old."id", old."text"); INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END';
-- error: ProcedureCallFailed

-- case created.ft_filter (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_text" USING fts5("text", content='memory', content_rowid='id', tokenize='unicode61');
-- execute
INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_text' AND object = 'humemdb_fts_created_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES ('delete', old."id", old."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_update" AFTER UPDATE OF "id", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES ('delete', old."id", old."text"); INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'table', 'humemdb_fts_created_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_text" USING fts5("text", content=''memory'', content_rowid=''id'', tokenize=''unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES (''delete'', old."id", old."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_update" AFTER UPDATE OF "id", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES (''delete'', old."id", old."text"); INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END';
-- error: ProcedureCallFailed

-- case created.cjk_zh3 (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_cjk" USING fts5("text", "kind", content='memory', content_rowid='id', tokenize='trigram');
-- execute
INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_cjk' AND object = 'humemdb_fts_created_cjk');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES ('delete', old."id", old."text", old."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_update" AFTER UPDATE OF "id", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES ('delete', old."id", old."text", old."kind"); INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'table', 'humemdb_fts_created_cjk', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_cjk" USING fts5("text", "kind", content=''memory'', content_rowid=''id'', tokenize=''trigram'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_created_cjk_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_created_cjk_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES (''delete'', old."id", old."text", old."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_created_cjk_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_update" AFTER UPDATE OF "id", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES (''delete'', old."id", old."text", old."kind"); INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END';
-- error: ProcedureCallFailed

-- case created.cjk_ko2 (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_cjk" USING fts5("text", "kind", content='memory', content_rowid='id', tokenize='trigram');
-- execute
INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_cjk' AND object = 'humemdb_fts_created_cjk');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES ('delete', old."id", old."text", old."kind"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_update" AFTER UPDATE OF "id", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES ('delete', old."id", old."text", old."kind"); INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'table', 'humemdb_fts_created_cjk', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_cjk" USING fts5("text", "kind", content=''memory'', content_rowid=''id'', tokenize=''trigram'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_created_cjk_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_created_cjk_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES (''delete'', old."id", old."text", old."kind"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_cjk', 'FULLTEXT', 'Memory', 'memory', '["text","kind"]', NULL, NULL, 'trigram', 'trigger', 'humemdb_fts_created_cjk_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_cjk_update" AFTER UPDATE OF "id", "text", "kind" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_cjk"("humemdb_fts_created_cjk", rowid, "text", "kind") VALUES (''delete'', old."id", old."text", old."kind"); INSERT INTO "humemdb_fts_created_cjk"(rowid, "text", "kind") VALUES (new."id", new."text", new."kind"); END';
-- error: ProcedureCallFailed

-- case created.vec (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `created_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT "id", vec1_from_json("embedding") FROM "memory" WHERE CASE WHEN json_valid("embedding") THEN json_type("embedding") = 'array' AND json_array_length("embedding") = 4 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
INSERT INTO "humemdb_vec_created_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_created_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- error: IndexNotFound

-- case created.vec_match_after (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `created_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT "id", vec1_from_json("embedding") FROM "memory" WHERE CASE WHEN json_valid("embedding") THEN json_type("embedding") = 'array' AND json_array_length("embedding") = 4 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
INSERT INTO "humemdb_vec_created_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_created_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- error: IndexNotFound

-- case created.vec_euclidean (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `created_l2` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_l2" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT "id", vec1_from_json("embedding") FROM "memory" WHERE CASE WHEN json_valid("embedding") THEN json_type("embedding") = 'array' AND json_array_length("embedding") = 4 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_l2' AND object = 'humemdb_vec_created_l2');
-- execute
INSERT INTO "humemdb_vec_created_l2"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"l2"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_l2' AND object = 'humemdb_vec_created_l2');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'table', 'humemdb_vec_created_l2', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_l2" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'trigger', 'humemdb_vec_created_l2_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'trigger', 'humemdb_vec_created_l2_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'trigger', 'humemdb_vec_created_l2_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- error: IndexNotFound

-- case created.dropped (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_text" USING fts5("text", content='memory', content_rowid='id', tokenize='unicode61');
-- execute
INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text") SELECT 'rebuild' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_text' AND object = 'humemdb_fts_created_text');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES ('delete', old."id", old."text"); END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_update" AFTER UPDATE OF "id", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES ('delete', old."id", old."text"); INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'table', 'humemdb_fts_created_text', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_fts_created_text" USING fts5("text", content=''memory'', content_rowid=''id'', tokenize=''unicode61'')';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_delete" AFTER DELETE ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES (''delete'', old."id", old."text"); END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_text', 'FULLTEXT', 'Memory', 'memory', '["text"]', NULL, NULL, 'unicode61', 'trigger', 'humemdb_fts_created_text_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_fts_created_text_update" AFTER UPDATE OF "id", "text" ON "memory" BEGIN INSERT INTO "humemdb_fts_created_text"("humemdb_fts_created_text", rowid, "text") VALUES (''delete'', old."id", old."text"); INSERT INTO "humemdb_fts_created_text"(rowid, "text") VALUES (new."id", new."text"); END';
-- setup 2
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'created_text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `created_text`. There is no such index.' AS message", binds: [] }
-- error: ProcedureCallFailed

-- case created.drop (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `created_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT "id", vec1_from_json("embedding") FROM "memory" WHERE CASE WHEN json_valid("embedding") THEN json_type("embedding") = 'array' AND json_array_length("embedding") = 4 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
INSERT INTO "humemdb_vec_created_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = 'array' AND json_array_length(new."embedding") = 4 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_created_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", vec1_from_json(new."embedding") WHERE CASE WHEN json_valid(new."embedding") THEN json_type(new."embedding") = ''array'' AND json_array_length(new."embedding") = 4 ELSE 0 END; END';
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'created_embedding' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `created_embedding`. There is no such index.' AS message", binds: [] }

