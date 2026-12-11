-- case ft.alone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c3", "q1"."score" AS "c4" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") ORDER BY CASE WHEN ("c4" < CAST('' AS BLOB)) THEN ("c4" < '') END DESC NULLS FIRST, "c4" DESC NULLS FIRST;

-- case ft.limit_node (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"), '_labels', json("w10"."c4"))) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", humemdb_vector_text("t2"."embedding") AS "c8", "q1"."score" AS "c9" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT 2) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT 2)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END DESC NULLS FIRST, "c9" DESC NULLS FIRST) AS "w10";

-- case ft.filter (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q, ?2=$kind
SELECT "t2"."text" AS "c3" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") WHERE ("t2"."kind" = ?2) ORDER BY CASE WHEN ("q1"."score" < CAST('' AS BLOB)) THEN ("q1"."score" < '') END DESC NULLS FIRST, "q1"."score" DESC NULLS FIRST;

-- case ft.standalone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q, ?2=$limit
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"), '_labels', json("w10"."c4"))) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", humemdb_vector_text("t2"."embedding") AS "c8", "q1"."score" AS "c9" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT ?2) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT ?2)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key")) AS "w10";

-- case ft.match_after (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'this SQLite has no FTS5: build it with SQLITE_ENABLE_FTS5 (rusqlite''s bundled feature has it)' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'fts5'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the full-text index `memory_text` reads the FTS5 table `memory_text`, which this database does not have: create it, as in CREATE VIRTUAL TABLE memory_text USING fts5(text, content=''memory'', content_rowid=''<key column>'', tokenize=''trigram''), and fill it with INSERT INTO memory_text(memory_text) VALUES(''rebuild'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%fts5%'))", binds: [] }
-- query, binds ?1=$q
SELECT "t2"."id" AS "c18", "m17"."c14" AS "c19" FROM (SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", -bm25("memory_text") AS "score" FROM "memory_text" WHERE "memory_text" MATCH CASE WHEN length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') THEN '"' || replace(?1, '"', '""') || '"' ELSE ?1 END ORDER BY bm25("memory_text"), "memory_text".rowid LIMIT -1) UNION ALL SELECT "key", "score" FROM (SELECT "memory_text".rowid AS "key", 0.0 AS "score" FROM "memory_text" WHERE length(?1) < 3 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_text' AND sql LIKE '%trigram%') AND ("memory_text"."text" LIKE '%' || replace(replace(replace(?1, '\', '\\'), '%', '\%'), '_', '\_') || '%' ESCAPE '\') ORDER BY "memory_text".rowid LIMIT -1)) AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") JOIN (SELECT "n15"."id" AS "c3", "n16"."name" AS "c14" FROM "memory" AS "n15" JOIN "topic" AS "n16" WHERE ("n15"."topic_id" = "n16"."id")) AS "m17" ON ("t2"."id" = "m17"."c3") ORDER BY CASE WHEN ("q1"."score" < CAST('' AS BLOB)) THEN ("q1"."score" < '') END DESC NULLS FIRST, "q1"."score" DESC NULLS FIRST;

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

-- case fn.cos_round (fixture memory)
-- query, binds ?1=$e (json)
SELECT "m8"."c3" AS "c9", CAST(CASE WHEN abs((humemdb_vector_cosine("m8"."c6", ?1) * 10000) + 0.0) >= 4503599627370496 OR (humemdb_vector_cosine("m8"."c6", ?1) * 10000) = CAST((humemdb_vector_cosine("m8"."c6", ?1) * 10000) AS INTEGER) THEN (humemdb_vector_cosine("m8"."c6", ?1) * 10000) ELSE CAST((humemdb_vector_cosine("m8"."c6", ?1) * 10000) AS INTEGER) - ((humemdb_vector_cosine("m8"."c6", ?1) * 10000) < 0) + ((humemdb_vector_cosine("m8"."c6", ?1) * 10000) - (CAST((humemdb_vector_cosine("m8"."c6", ?1) * 10000) AS INTEGER) - ((humemdb_vector_cosine("m8"."c6", ?1) * 10000) < 0)) >= 0.5) END AS REAL) AS "c10" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST;

-- case fn.cos_order (fixture memory)
-- query, binds ?1=$e (json)
SELECT "m8"."c3" AS "c9" FROM (SELECT "n7"."id" AS "c3", "n7"."kind" AS "c5", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" WHERE ("m8"."c5" = 'fact') ORDER BY CASE WHEN (humemdb_vector_cosine("m8"."c6", ?1) < CAST('' AS BLOB)) THEN (humemdb_vector_cosine("m8"."c6", ?1) < '') END DESC NULLS FIRST, humemdb_vector_cosine("m8"."c6", ?1) DESC NULLS FIRST LIMIT 3;

-- case fn.cos_literal_order (fixture memory)
-- query
SELECT "m8"."c3" AS "c9" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" ORDER BY CASE WHEN (humemdb_vector_cosine("m8"."c6", json_array(0.0, 1.0, 0.0, 0.0)) < CAST('' AS BLOB)) THEN (humemdb_vector_cosine("m8"."c6", json_array(0.0, 1.0, 0.0, 0.0)) < '') END DESC NULLS FIRST, humemdb_vector_cosine("m8"."c6", json_array(0.0, 1.0, 0.0, 0.0)) DESC NULLS FIRST LIMIT 2;

-- case fn.cos_where (fixture memory)
-- query, binds ?1=$e (json)
SELECT "m8"."c3" AS "c9" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" WHERE (humemdb_vector_cosine("m8"."c6", ?1) > 0.8) ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST;

-- case fn.cos_with (fixture memory)
-- query, binds ?1=$e (json)
SELECT "w16"."c11" AS "c17", CASE WHEN ("w16"."c15" < '') THEN ("w16"."c15" > 0.5) END AS "c18" FROM (SELECT "m8"."c3" AS "c11", humemdb_vector_cosine("m8"."c6", ?1) AS "c15" FROM (SELECT "n7"."id" AS "c3", "n7"."kind" AS "c5", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" WHERE ("m8"."c5" = 'task')) AS "w16" ORDER BY CASE WHEN ("c17" < CAST('' AS BLOB)) THEN ("c17" < '') END ASC NULLS LAST, "c17" ASC NULLS LAST;

-- case fn.cos_literals (fixture memory)
-- query
SELECT CAST(CASE WHEN abs((humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) + 0.0) >= 4503599627370496 OR (humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) = CAST((humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) AS INTEGER) THEN (humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) ELSE CAST((humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) AS INTEGER) - ((humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) < 0) + ((humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) - (CAST((humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) AS INTEGER) - ((humemdb_vector_cosine(json_array(1.0, 0.0), json_array(0.0, 1.0)) * 1000000) < 0)) >= 0.5) END AS REAL) AS "c1", CAST(CASE WHEN abs((humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) + 0.0) >= 4503599627370496 OR (humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) = CAST((humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) AS INTEGER) THEN (humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) ELSE CAST((humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) AS INTEGER) - ((humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) < 0) + ((humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) - (CAST((humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) AS INTEGER) - ((humemdb_vector_cosine(json_array(1, 2, 3), json_array(2, 4, 6)) * 1000000) < 0)) >= 0.5) END AS REAL) AS "c2", CAST(CASE WHEN abs((humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) + 0.0) >= 4503599627370496 OR (humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) = CAST((humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) AS INTEGER) THEN (humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) ELSE CAST((humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) AS INTEGER) - ((humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) < 0) + ((humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) - (CAST((humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) AS INTEGER) - ((humemdb_vector_cosine(json_array(1.0, 0.0), json_array((- 1.0), 0.0)) * 1000000) < 0)) >= 0.5) END AS REAL) AS "c3";

-- case fn.cos_params (fixture memory)
-- query, binds ?1=$a (json), ?2=$b (json)
SELECT CAST(CASE WHEN abs((humemdb_vector_cosine(?1, ?2) * 100000) + 0.0) >= 4503599627370496 OR (humemdb_vector_cosine(?1, ?2) * 100000) = CAST((humemdb_vector_cosine(?1, ?2) * 100000) AS INTEGER) THEN (humemdb_vector_cosine(?1, ?2) * 100000) ELSE CAST((humemdb_vector_cosine(?1, ?2) * 100000) AS INTEGER) - ((humemdb_vector_cosine(?1, ?2) * 100000) < 0) + ((humemdb_vector_cosine(?1, ?2) * 100000) - (CAST((humemdb_vector_cosine(?1, ?2) * 100000) AS INTEGER) - ((humemdb_vector_cosine(?1, ?2) * 100000) < 0)) >= 0.5) END AS REAL) AS "c1";

-- case fn.cos_null_left (fixture memory)
-- query
SELECT humemdb_vector_cosine(NULL, json_array(1.0, 0.0)) AS "c1";

-- case fn.cos_null_right (fixture memory)
-- query
SELECT humemdb_vector_cosine("m8"."c6", NULL) AS "c9" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" WHERE ("m8"."c3" = 1);

-- case fn.cos_null_property (fixture memory)
-- query
SELECT humemdb_vector_cosine(NULL, json_array(1.0, 0.0)) AS "c9" FROM (SELECT "n7"."id" AS "c3" FROM "memory" AS "n7") AS "m8" WHERE ("m8"."c3" = 1);

-- case fn.cos_dim (fixture memory)
-- query
SELECT humemdb_vector_cosine(json_array(1.0, 0.0, 0.0), json_array(1.0, 0.0)) AS "c1";

-- case fn.cos_dim_property (fixture memory)
-- query, binds ?1=$e (json)
SELECT humemdb_vector_cosine("m8"."c6", ?1) AS "c9" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" WHERE ("m8"."c3" = 1);

-- case fn.cos_zero (fixture memory)
-- query
SELECT humemdb_vector_cosine(json_array(0.0, 0.0), json_array(1.0, 0.0)) AS "c1";

-- case fn.cos_empty (fixture memory)
-- query
SELECT humemdb_vector_cosine(json_array(), json_array()) AS "c1";

-- case fn.cos_zero_dim (fixture memory)
-- query
SELECT humemdb_vector_cosine(json_array(0.0, 0.0), json_array(1.0)) AS "c1";

-- case fn.cos_empty_dim (fixture memory)
-- query
SELECT humemdb_vector_cosine(json_array(), json_array(1.0)) AS "c1";

-- case fn.euc_zero (fixture memory)
-- query
SELECT humemdb_vector_euclidean(json_array(0.0, 0.0), json_array(0.0, 0.0)) AS "c1";

-- case fn.euc_empty (fixture memory)
-- query
SELECT humemdb_vector_euclidean(json_array(), json_array()) AS "c1";

-- case fn.cos_text (fixture memory)
-- error: SyntaxError

-- case fn.cos_text_element (fixture memory)
-- query
SELECT humemdb_vector_cosine(json_array(1.0, 'a'), json_array(1.0, 2.0)) AS "c1";

-- case fn.cos_one_arg (fixture memory)
-- error: SyntaxError

-- case fn.euc_round (fixture memory)
-- query, binds ?1=$e (json)
SELECT "m8"."c3" AS "c9", CAST(CASE WHEN abs((humemdb_vector_euclidean("m8"."c6", ?1) * 10000) + 0.0) >= 4503599627370496 OR (humemdb_vector_euclidean("m8"."c6", ?1) * 10000) = CAST((humemdb_vector_euclidean("m8"."c6", ?1) * 10000) AS INTEGER) THEN (humemdb_vector_euclidean("m8"."c6", ?1) * 10000) ELSE CAST((humemdb_vector_euclidean("m8"."c6", ?1) * 10000) AS INTEGER) - ((humemdb_vector_euclidean("m8"."c6", ?1) * 10000) < 0) + ((humemdb_vector_euclidean("m8"."c6", ?1) * 10000) - (CAST((humemdb_vector_euclidean("m8"."c6", ?1) * 10000) AS INTEGER) - ((humemdb_vector_euclidean("m8"."c6", ?1) * 10000) < 0)) >= 0.5) END AS REAL) AS "c10" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST;

-- case fn.euc_order (fixture memory)
-- query, binds ?1=$e (json)
SELECT "m8"."c3" AS "c9" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" ORDER BY CASE WHEN (humemdb_vector_euclidean("m8"."c6", ?1) < CAST('' AS BLOB)) THEN (humemdb_vector_euclidean("m8"."c6", ?1) < '') END DESC NULLS FIRST, humemdb_vector_euclidean("m8"."c6", ?1) DESC NULLS FIRST LIMIT 3;

-- case fn.euc_literals (fixture memory)
-- query
SELECT humemdb_vector_euclidean(json_array(1.0, 0.0), json_array(1.0, 0.0)) AS "c1", CAST(CASE WHEN abs((humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) + 0.0) >= 4503599627370496 OR (humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) = CAST((humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) AS INTEGER) THEN (humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) ELSE CAST((humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) AS INTEGER) - ((humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) < 0) + ((humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) - (CAST((humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) AS INTEGER) - ((humemdb_vector_euclidean(json_array(0, 0), json_array(3, 4)) * 1000000) < 0)) >= 0.5) END AS REAL) AS "c2";

-- case fn.euc_null (fixture memory)
-- query
SELECT humemdb_vector_euclidean(json_array(1.0), NULL) AS "c1";

-- case fn.euc_dim (fixture memory)
-- query
SELECT humemdb_vector_euclidean(json_array(1.0, 0.0, 0.0), json_array(1.0, 0.0)) AS "c1";

-- case fn.dot_literals (fixture memory)
-- refused: read.functions.vector_similarity

-- case q.any_literal (fixture memory)
-- query
SELECT CASE WHEN json_array(1, 2, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2, 3)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2, 3)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL ELSE 0 END AS "c1", CASE WHEN json_array(1, 2) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL ELSE 0 END AS "c2", CASE WHEN json_array() IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array()) AS q3 WHERE (("q3"."value" > 2))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array()) AS q3 WHERE (("q3"."value" > 2)) IS NULL) THEN NULL ELSE 0 END AS "c3";

-- case q.all_literal (fixture memory)
-- query
SELECT CASE WHEN json_array(3, 4) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, 4)) AS q1 WHERE NOT (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, 4)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c1", CASE WHEN json_array(1, 4) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 4)) AS q2 WHERE NOT (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 4)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c2", CASE WHEN json_array() IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array()) AS q3 WHERE NOT (("q3"."value" > 2))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array()) AS q3 WHERE (("q3"."value" > 2)) IS NULL) THEN NULL ELSE 1 END AS "c3";

-- case q.none_literal (fixture memory)
-- query
SELECT CASE WHEN json_array(1, 2) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c1", CASE WHEN json_array(1, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 3)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 3)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c2", CASE WHEN json_array() IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array()) AS q3 WHERE (("q3"."value" > 2))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array()) AS q3 WHERE (("q3"."value" > 2)) IS NULL) THEN NULL ELSE 1 END AS "c3";

-- case q.single_literal (fixture memory)
-- query
SELECT CASE WHEN json_array(1, 3) IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(1, 3)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 3)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(1, 3)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) = 1 THEN 1 ELSE 0 END AS "c1", CASE WHEN json_array(3, 4) IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(3, 4)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, 4)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(3, 4)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) = 1 THEN 1 ELSE 0 END AS "c2", CASE WHEN json_array(1, 2) IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(1, 2)) AS q3 WHERE (CASE WHEN ("q3"."value" < '') THEN ("q3"."value" > 2) END)) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q3 WHERE (CASE WHEN ("q3"."value" < '') THEN ("q3"."value" > 2) END) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(1, 2)) AS q3 WHERE (CASE WHEN ("q3"."value" < '') THEN ("q3"."value" > 2) END)) = 1 THEN 1 ELSE 0 END AS "c3", CASE WHEN json_array() IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array()) AS q4 WHERE (("q4"."value" > 2))) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array()) AS q4 WHERE (("q4"."value" > 2)) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array()) AS q4 WHERE (("q4"."value" > 2))) = 1 THEN 1 ELSE 0 END AS "c4";

-- case q.any_nulls (fixture memory)
-- query
SELECT CASE WHEN json_array(1, NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL ELSE 0 END AS "c1", CASE WHEN json_array(3, NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL ELSE 0 END AS "c2", CASE WHEN json_array(NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(NULL)) AS q3 WHERE (("q3"."value" > 2))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(NULL)) AS q3 WHERE (("q3"."value" > 2)) IS NULL) THEN NULL ELSE 0 END AS "c3";

-- case q.all_nulls (fixture memory)
-- query
SELECT CASE WHEN json_array(1, NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, NULL)) AS q1 WHERE NOT (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c1", CASE WHEN json_array(3, NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, NULL)) AS q2 WHERE NOT (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c2", CASE WHEN json_array(NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(NULL)) AS q3 WHERE NOT (("q3"."value" > 2))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(NULL)) AS q3 WHERE (("q3"."value" > 2)) IS NULL) THEN NULL ELSE 1 END AS "c3";

-- case q.none_nulls (fixture memory)
-- query
SELECT CASE WHEN json_array(1, NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c1", CASE WHEN json_array(3, NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL ELSE 1 END AS "c2", CASE WHEN json_array(NULL) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(NULL)) AS q3 WHERE (("q3"."value" > 2))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(NULL)) AS q3 WHERE (("q3"."value" > 2)) IS NULL) THEN NULL ELSE 1 END AS "c3";

-- case q.single_nulls (fixture memory)
-- query
SELECT CASE WHEN json_array(3, NULL) IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(3, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(3, NULL)) AS q1 WHERE (CASE WHEN ("q1"."value" < '') THEN ("q1"."value" > 2) END)) = 1 THEN 1 ELSE 0 END AS "c1", CASE WHEN json_array(1, NULL) IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(1, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(1, NULL)) AS q2 WHERE (CASE WHEN ("q2"."value" < '') THEN ("q2"."value" > 2) END)) = 1 THEN 1 ELSE 0 END AS "c2", CASE WHEN json_array(3, 4, NULL) IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(3, 4, NULL)) AS q3 WHERE (CASE WHEN ("q3"."value" < '') THEN ("q3"."value" > 2) END)) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, 4, NULL)) AS q3 WHERE (CASE WHEN ("q3"."value" < '') THEN ("q3"."value" > 2) END) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(3, 4, NULL)) AS q3 WHERE (CASE WHEN ("q3"."value" < '') THEN ("q3"."value" > 2) END)) = 1 THEN 1 ELSE 0 END AS "c3", CASE WHEN json_array(NULL) IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(NULL)) AS q4 WHERE (("q4"."value" > 2))) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(NULL)) AS q4 WHERE (("q4"."value" > 2)) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(json_array(NULL)) AS q4 WHERE (("q4"."value" > 2))) = 1 THEN 1 ELSE 0 END AS "c4";

-- case q.null_list (fixture memory)
-- query
SELECT CASE WHEN NULL IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(NULL) AS q1 WHERE (("q1"."value" > 2))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(NULL) AS q1 WHERE (("q1"."value" > 2)) IS NULL) THEN NULL ELSE 0 END AS "c1", CASE WHEN NULL IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(NULL) AS q2 WHERE NOT (("q2"."value" > 2))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(NULL) AS q2 WHERE (("q2"."value" > 2)) IS NULL) THEN NULL ELSE 1 END AS "c2", CASE WHEN NULL IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(NULL) AS q3 WHERE (("q3"."value" > 2))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(NULL) AS q3 WHERE (("q3"."value" > 2)) IS NULL) THEN NULL ELSE 1 END AS "c3", CASE WHEN NULL IS NULL THEN NULL WHEN (SELECT count(*) FROM json_each(NULL) AS q4 WHERE (("q4"."value" > 2))) > 1 THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(NULL) AS q4 WHERE (("q4"."value" > 2)) IS NULL) THEN NULL WHEN (SELECT count(*) FROM json_each(NULL) AS q4 WHERE (("q4"."value" > 2))) = 1 THEN 1 ELSE 0 END AS "c4";

-- case q.param (fixture memory)
-- query, binds ?1=$l (json), ?2=$l (json)
SELECT CASE WHEN ?1 IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(?1) AS q1 WHERE (("q1"."value" = 2))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(?1) AS q1 WHERE (("q1"."value" = 2)) IS NULL) THEN NULL ELSE 0 END AS "c1", CASE WHEN ?2 IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(?2) AS q2 WHERE NOT (("q2"."value" = 2))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(?2) AS q2 WHERE (("q2"."value" = 2)) IS NULL) THEN NULL ELSE 1 END AS "c2";

-- case q.strings (fixture memory)
-- query, binds ?1=$l (json)
SELECT CASE WHEN json_array('ab', 'cd') IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array('ab', 'cd')) AS q1 WHERE ((instr("q1"."value", 'd') > 0))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array('ab', 'cd')) AS q1 WHERE ((instr("q1"."value", 'd') > 0)) IS NULL) THEN NULL ELSE 0 END AS "c1", CASE WHEN ?1 IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(?1) AS q2 WHERE NOT ((substr("q2"."value", 1, length('a')) = 'a'))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(?1) AS q2 WHERE ((substr("q2"."value", 1, length('a')) = 'a')) IS NULL) THEN NULL ELSE 1 END AS "c2";

-- case q.outer_variable (fixture memory)
-- query
SELECT CASE WHEN json_array(1, 2, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2, 3)) AS q1 WHERE (("q1"."value" = "m8"."c3"))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2, 3)) AS q1 WHERE (("q1"."value" = "m8"."c3")) IS NULL) THEN NULL ELSE 0 END AS "c9", CASE WHEN json_array(3, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, 3)) AS q2 WHERE NOT (("q2"."value" = "m8"."c3"))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(3, 3)) AS q2 WHERE (("q2"."value" = "m8"."c3")) IS NULL) THEN NULL ELSE 1 END AS "c10" FROM (SELECT "n7"."id" AS "c3" FROM "memory" AS "n7") AS "m8" WHERE ("m8"."c3" = 3);

-- case q.property_list (fixture memory)
-- query
SELECT "m8"."c3" AS "c9" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" WHERE CASE WHEN "m8"."c6" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("m8"."c6") AS q1 WHERE (("q1"."value" > 0.9))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each("m8"."c6") AS q1 WHERE (("q1"."value" > 0.9)) IS NULL) THEN NULL ELSE 0 END ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST;

-- case q.collect_where (fixture memory)
-- query
SELECT "w31"."c26" AS "c32" FROM (SELECT "m8"."c1" AS "c24", "m8"."c2" AS "c25", "m8"."c3" AS "c26", "m8"."c4" AS "c27", "m8"."c5" AS "c28", "m8"."c6" AS "c29", json_group_array("m23"."c20") FILTER (WHERE ("m23"."c20" IS NOT NULL)) AS "c30" FROM (SELECT "n7"."id" AS "c1", '["Memory"]' AS "c2", "n7"."id" AS "c3", "n7"."text" AS "c4", "n7"."kind" AS "c5", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" LEFT JOIN (SELECT "n21"."id" AS "c9", "n22"."name" AS "c20" FROM "memory" AS "n21" JOIN "topic" AS "n22" WHERE ("n21"."topic_id" = "n22"."id")) AS "m23" ON ("m8"."c1" = "m23"."c9") GROUP BY "m8"."c1", "m8"."c2", "m8"."c3", "m8"."c4", "m8"."c5", "m8"."c6") AS "w31" WHERE (("w31"."c28" = 'task') OR CASE WHEN "w31"."c30" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w31"."c30") AS q1 WHERE ((instr("q1"."value", 'cook') > 0))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each("w31"."c30") AS q1 WHERE ((instr("q1"."value", 'cook') > 0)) IS NULL) THEN NULL ELSE 0 END) ORDER BY CASE WHEN ("c32" < CAST('' AS BLOB)) THEN ("c32" < '') END ASC NULLS LAST, "c32" ASC NULLS LAST;

-- case q.collect_all (fixture memory)
-- query
SELECT "w27"."c25" AS "c28" FROM (SELECT "m6"."c1" AS "c22", "m6"."c2" AS "c23", "m6"."c3" AS "c24", "m6"."c4" AS "c25", json_group_array("m21"."c11") FILTER (WHERE ("m21"."c11" IS NOT NULL)) AS "c26" FROM (SELECT "n5"."id" AS "c1", '["Topic"]' AS "c2", "n5"."id" AS "c3", "n5"."name" AS "c4" FROM "topic" AS "n5") AS "m6" LEFT JOIN (SELECT "n20"."kind" AS "c11", "n20"."topic_id" AS "c15" FROM "memory" AS "n20" WHERE ("n20"."topic_id" IS NOT NULL)) AS "m21" ON ("m6"."c1" = "m21"."c15") GROUP BY "m6"."c1", "m6"."c2", "m6"."c3", "m6"."c4") AS "w27" WHERE CASE WHEN "w27"."c26" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("w27"."c26") AS q1 WHERE NOT (("q1"."value" = 'fact'))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each("w27"."c26") AS q1 WHERE (("q1"."value" = 'fact')) IS NULL) THEN NULL ELSE 1 END ORDER BY "c28" ASC NULLS LAST;

-- case q.nested (fixture memory)
-- query
SELECT CASE WHEN json_array(1, 2) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q1 WHERE (CASE WHEN json_array(2, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q2 WHERE (("q1"."value" = "q2"."value"))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q2 WHERE (("q1"."value" = "q2"."value")) IS NULL) THEN NULL ELSE 0 END)) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q1 WHERE (CASE WHEN json_array(2, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q2 WHERE (("q1"."value" = "q2"."value"))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q2 WHERE (("q1"."value" = "q2"."value")) IS NULL) THEN NULL ELSE 0 END) IS NULL) THEN NULL ELSE 0 END AS "c1", CASE WHEN json_array(1, 2) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q3 WHERE NOT (CASE WHEN json_array(2, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q4 WHERE (("q3"."value" = "q4"."value"))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q4 WHERE (("q3"."value" = "q4"."value")) IS NULL) THEN NULL ELSE 0 END)) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q3 WHERE (CASE WHEN json_array(2, 3) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q4 WHERE (("q3"."value" = "q4"."value"))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(2, 3)) AS q4 WHERE (("q3"."value" = "q4"."value")) IS NULL) THEN NULL ELSE 0 END) IS NULL) THEN NULL ELSE 1 END AS "c2";

-- case q.in_return_rows (fixture memory)
-- query
SELECT "m8"."c3" AS "c9", CASE WHEN "m8"."c6" IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each("m8"."c6") AS q1 WHERE (("q1"."value" > 0.9))) THEN 0 WHEN EXISTS (SELECT 1 FROM json_each("m8"."c6") AS q1 WHERE (("q1"."value" > 0.9)) IS NULL) THEN NULL ELSE 1 END AS "c10" FROM (SELECT "n7"."id" AS "c3", humemdb_vector_text("n7"."embedding") AS "c6" FROM "memory" AS "n7") AS "m8" WHERE (("m8"."c3" <= 3) AND ("m8"."c3" < '')) ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST;

-- case q.shadow (fixture memory)
-- query
SELECT CASE WHEN json_array(1, 2) IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q1 WHERE (("q1"."value" = 1))) THEN 1 WHEN EXISTS (SELECT 1 FROM json_each(json_array(1, 2)) AS q1 WHERE (("q1"."value" = 1)) IS NULL) THEN NULL ELSE 0 END AS "c3", "w2"."c1" AS "c4" FROM (SELECT 5 AS "c1") AS "w2";

-- case q.not_a_list (fixture memory)
-- error: SyntaxError

-- case q.predicate_not_bool (fixture memory)
-- error: SyntaxError

-- case q.no_where (fixture memory)
-- refused: read.quantifier

-- case d.dates (fixture memory)
-- query, binds ?1=$humemdb.literal.date:2026-01-01, ?2=$humemdb.literal.date:2026-03-01, ?3=$humemdb.literal.date:2026-03-01, ?4=$humemdb.literal.date:2026-01-01, ?5=$humemdb.literal.date:2026-03-01, ?6=$humemdb.literal.date:2026-03-01
SELECT CAST(round(julianday(?2) - julianday(?1)) AS INTEGER) AS "c1", CAST(round(julianday(?4) - julianday(?3)) AS INTEGER) AS "c2", CAST(round(julianday(?6) - julianday(?5)) AS INTEGER) AS "c3";

-- case d.leap (fixture memory)
-- query, binds ?1=$humemdb.literal.date:2024-02-28, ?2=$humemdb.literal.date:2024-03-01, ?3=$humemdb.literal.date:2023-02-28, ?4=$humemdb.literal.date:2023-03-01
SELECT CAST(round(julianday(?2) - julianday(?1)) AS INTEGER) AS "c1", CAST(round(julianday(?4) - julianday(?3)) AS INTEGER) AS "c2";

-- case d.datetimes (fixture memory)
-- query, binds ?1=$humemdb.literal.datetime:2026-01-31T23:00:00Z, ?2=$humemdb.literal.datetime:2026-02-02T01:00:00Z
SELECT CAST(round(julianday(substr(?2, 1, 10)) - julianday(substr(?1, 1, 10))) AS INTEGER) AS "c1";

-- case d.local (fixture memory)
-- query, binds ?1=$humemdb.literal.localdatetime:2026-01-31T23:00:00, ?2=$humemdb.literal.localdatetime:2026-02-02T01:00:00
SELECT CAST(round(julianday(substr(?2, 1, 10)) - julianday(substr(?1, 1, 10))) AS INTEGER) AS "c1";

-- case d.offset (fixture memory)
-- refused: read.temporal

-- case d.null (fixture memory)
-- query, binds ?1=$humemdb.literal.date:2026-01-01, ?2=$humemdb.literal.date:2026-01-01
SELECT CAST(round(julianday(?1) - julianday(NULL)) AS INTEGER) AS "c1", CAST(round(julianday(NULL) - julianday(?2)) AS INTEGER) AS "c2";

-- case d.where_order (fixture memory)
-- query, binds ?1=$humemdb.literal.date:2026-01-01, ?2=$humemdb.literal.date:2026-01-10, ?3=$humemdb.literal.date:2026-01-01, ?4=$humemdb.literal.date:2026-01-10
SELECT "m8"."c3" AS "c9" FROM (SELECT "n7"."id" AS "c3" FROM "memory" AS "n7") AS "m8" WHERE CASE WHEN ("m8"."c3" < '') THEN (CAST(round(julianday(?2) - julianday(?1)) AS INTEGER) > "m8"."c3") END ORDER BY CASE WHEN (humemdb_sub(CAST(round(julianday(?4) - julianday(?3)) AS INTEGER), "m8"."c3") < CAST('' AS BLOB)) THEN (humemdb_sub(CAST(round(julianday(?4) - julianday(?3)) AS INTEGER), "m8"."c3") < '') END ASC NULLS LAST, humemdb_sub(CAST(round(julianday(?4) - julianday(?3)) AS INTEGER), "m8"."c3") ASC NULLS LAST, CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END ASC NULLS LAST, "c9" ASC NULLS LAST LIMIT 3;

-- case d.not_dates (fixture memory)
-- refused: read.temporal

-- case d.months (fixture memory)
-- refused: read.temporal

-- case vec.alone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json), ?2=$k
SELECT "t2"."id" AS "c3", "q1"."score" AS "c4" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || CAST(?2 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") ORDER BY CASE WHEN ("c4" < CAST('' AS BLOB)) THEN ("c4" < '') END DESC NULLS FIRST, "c4" DESC NULLS FIRST;

-- case vec.threshold_filter (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$embedding (json), ?2=$limit, ?3=$threshold, ?4=$kind
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"), '_labels', json("w10"."c4"))) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", humemdb_vector_text("t2"."embedding") AS "c8", "q1"."score" AS "c9" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || CAST(?2 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") WHERE ((("q1"."score" >= ?3) AND ("q1"."score" < '')) AND ("t2"."kind" = ?4)) ORDER BY CASE WHEN ("c9" < CAST('' AS BLOB)) THEN ("c9" < '') END DESC NULLS FIRST, "c9" DESC NULLS FIRST) AS "w10";

-- case vec.match_after (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json)
SELECT "t2"."id" AS "c18", "m17"."c14" AS "c19", "q1"."score" AS "c20" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || CAST(4 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") JOIN (SELECT "n15"."id" AS "c3", "n16"."name" AS "c14" FROM "memory" AS "n15" JOIN "topic" AS "n16" WHERE ("n15"."topic_id" = "n16"."id")) AS "m17" ON ("t2"."id" = "m17"."c3") ORDER BY CASE WHEN ("c20" < CAST('' AS BLOB)) THEN ("c20" < '') END DESC NULLS FIRST, "c20" DESC NULLS FIRST;

-- case vec.round (fixture memory)
-- refused: read.functions.scalar

-- case vec.standalone (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json)
SELECT CASE WHEN ("w10"."c3" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "w10"."c5", 'text', "w10"."c6", 'kind', "w10"."c7", 'embedding', json("w10"."c8"), '_labels', json("w10"."c4"))) END AS "c11", "w10"."c9" AS "c12" FROM (SELECT "t2"."id" AS "c3", '["Memory"]' AS "c4", "t2"."id" AS "c5", "t2"."text" AS "c6", "t2"."kind" AS "c7", humemdb_vector_text("t2"."embedding") AS "c8", "q1"."score" AS "c9" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || CAST(2 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key")) AS "w10";

-- case vec.no_index (fixture memory)
-- error: IndexNotFound

-- case search.unfiltered (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json)
SELECT "t2"."id" AS "c3", "q1"."score" AS "c4" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || CAST(3 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") ORDER BY CASE WHEN ("c4" < CAST('' AS BLOB)) THEN ("c4" < '') END DESC NULLS FIRST, "c4" DESC NULLS FIRST;

-- case search.filter_literal (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'fact')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'fact')) ORDER BY "score" DESC, "key" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'fact')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;

-- case search.filter_parameter (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe, binds ?1=$kind
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = ?1)) LIMIT 1001);
-- choose scan, binds ?1=$e (json), ?2=$k, ?3=$kind
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = ?3)) ORDER BY "score" DESC, "key" LIMIT CAST(?2 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;
-- choose index, binds ?1=$e (json), ?2=$k, ?3=$kind
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = ?3)) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(?2 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;

-- case search.filter_fewer_than_k (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'event')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'event')) ORDER BY "score" DESC, "key" LIMIT CAST(5 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'event')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(5 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;

-- case search.filter_none (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'nothing')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'nothing')) ORDER BY "score" DESC, "key" LIMIT CAST(5 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key");
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'nothing')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(5 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key");

-- case search.filter_in (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" IN ('task', 'event'))) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" IN ('task', 'event'))) ORDER BY "score" DESC, "key" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" IN ('task', 'event'))) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;

-- case search.filter_and (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE ((("f1"."kind" = 'fact') AND CASE WHEN ("f1"."id" < '') THEN ("f1"."id" > 2) END)) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE ((("f1"."kind" = 'fact') AND CASE WHEN ("f1"."id" < '') THEN ("f1"."id" > 2) END)) ORDER BY "score" DESC, "key" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE ((("f1"."kind" = 'fact') AND CASE WHEN ("f1"."id" < '') THEN ("f1"."id" > 2) END)) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;

-- case search.where_after (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'fact')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'fact')) ORDER BY "score" DESC, "key" LIMIT CAST(4 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") WHERE (("t3"."id" > 2) AND ("t3"."id" < '')) ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4", "q2"."score" AS "c5" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'fact')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(4 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") WHERE (("t3"."id" > 2) AND ("t3"."id" < '')) ORDER BY CASE WHEN ("c5" < CAST('' AS BLOB)) THEN ("c5" < '') END DESC NULLS FIRST, "c5" DESC NULLS FIRST;

-- case search.where_before (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- query, binds ?1=$e (json)
SELECT "t2"."id" AS "c3", "q1"."score" AS "c4" FROM (SELECT "v".rowid AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || CAST(4 AS INTEGER) || '}') AS "v") AS "q1" JOIN "memory" AS "t2" ON ("t2"."id" = "q1"."key") WHERE (("t2"."id" > 2) AND ("t2"."id" < '')) ORDER BY CASE WHEN ("c4" < CAST('' AS BLOB)) THEN ("c4" < '') END DESC NULLS FIRST, "c4" DESC NULLS FIRST;

-- case search.no_score (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'fact')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'fact')) ORDER BY "score" DESC, "key" LIMIT CAST(2 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c4" < CAST('' AS BLOB)) THEN ("c4" < '') END ASC NULLS LAST, "c4" ASC NULLS LAST;
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'fact')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(2 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c4" < CAST('' AS BLOB)) THEN ("c4" < '') END ASC NULLS LAST, "c4" ASC NULLS LAST;

-- case search.return_node (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'task')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT CASE WHEN ("w11"."c4" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "w11"."c6", 'text', "w11"."c7", 'kind', "w11"."c8", 'embedding', json("w11"."c9"), '_labels', json("w11"."c5"))) END AS "c12", "w11"."c10" AS "c13" FROM (SELECT "t3"."id" AS "c4", '["Memory"]' AS "c5", "t3"."id" AS "c6", "t3"."text" AS "c7", "t3"."kind" AS "c8", humemdb_vector_text("t3"."embedding") AS "c9", "q2"."score" AS "c10" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'task')) ORDER BY "score" DESC, "key" LIMIT CAST(2 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c10" < CAST('' AS BLOB)) THEN ("c10" < '') END DESC NULLS FIRST, "c10" DESC NULLS FIRST) AS "w11";
-- choose index, binds ?1=$e (json)
SELECT CASE WHEN ("w11"."c4" IS NULL) THEN NULL ELSE json_patch('{}', json_object('id', "w11"."c6", 'text', "w11"."c7", 'kind', "w11"."c8", 'embedding', json("w11"."c9"), '_labels', json("w11"."c5"))) END AS "c12", "w11"."c10" AS "c13" FROM (SELECT "t3"."id" AS "c4", '["Memory"]' AS "c5", "t3"."id" AS "c6", "t3"."text" AS "c7", "t3"."kind" AS "c8", humemdb_vector_text("t3"."embedding") AS "c9", "q2"."score" AS "c10" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'task')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(2 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") ORDER BY CASE WHEN ("c10" < CAST('' AS BLOB)) THEN ("c10" < '') END DESC NULLS FIRST, "c10" DESC NULLS FIRST) AS "w11";

-- case search.then_match (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'fact')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c19", "m18"."c15" AS "c20", "q2"."score" AS "c21" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'fact')) ORDER BY "score" DESC, "key" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") JOIN (SELECT "n16"."id" AS "c4", "n17"."name" AS "c15" FROM "memory" AS "n16" JOIN "topic" AS "n17" WHERE ("n16"."topic_id" = "n17"."id")) AS "m18" ON ("t3"."id" = "m18"."c4") ORDER BY CASE WHEN ("c21" < CAST('' AS BLOB)) THEN ("c21" < '') END DESC NULLS FIRST, "c21" DESC NULLS FIRST;
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c19", "m18"."c15" AS "c20", "q2"."score" AS "c21" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'fact')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(3 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key") JOIN (SELECT "n16"."id" AS "c4", "n17"."name" AS "c15" FROM "memory" AS "n16" JOIN "topic" AS "n17" WHERE ("n16"."topic_id" = "n17"."id")) AS "m18" ON ("t3"."id" = "m18"."c4") ORDER BY CASE WHEN ("c21" < CAST('' AS BLOB)) THEN ("c21" < '') END DESC NULLS FIRST, "c21" DESC NULLS FIRST;

-- case search.limit_zero (fixture memory)
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', 'the vector index `memory_embedding` reads the vec1 table `memory_vec`, which this database does not have: create it with CREATE VIRTUAL TABLE memory_vec USING vec1(vector), insert each vector with the node key as its rowid, and build it with INSERT INTO memory_vec(cmd, arg) VALUES(''rebuild'', ''{index:\"flat\", distance:\"cos\"}'')' WHERE NOT (EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'memory_vec' AND sql LIKE '%vec1%'))", binds: [] }
-- choose probe
SELECT count(*) FROM (SELECT 1 FROM "memory" AS "f1" WHERE (("f1"."kind" = 'fact')) LIMIT 1001);
-- choose scan, binds ?1=$e (json)
SELECT "t3"."id" AS "c4" FROM (SELECT "f1"."id" AS "key", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory" AS "f1" JOIN "memory_vec" AS "v" ON "v".rowid = "f1"."id" WHERE (("f1"."kind" = 'fact')) ORDER BY "score" DESC, "key" LIMIT CAST(0 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key");
-- choose index, binds ?1=$e (json)
SELECT "t3"."id" AS "c4" FROM (SELECT "f1"."id" AS "key", "h"."score" AS "score" FROM (SELECT "v".rowid AS "rid", 1.0 - vec1_cos_distance("v"."vector", humemdb_vector_blob(?1, NULL)) / 2.0 AS "score" FROM "memory_vec"(humemdb_vector_blob(?1, NULL), '{K:' || (SELECT max(1, count(*)) FROM "memory_vec") || '}') AS "v") AS "h" JOIN "memory" AS "f1" ON "f1"."id" = "h"."rid" WHERE (("f1"."kind" = 'fact')) ORDER BY "h"."score" DESC, "f1"."id" LIMIT CAST(0 AS INTEGER)) AS "q2" JOIN "memory" AS "t3" ON ("t3"."id" = "q2"."key");

-- case search.no_index (fixture memory)
-- error: IndexNotFound

-- case search.wrong_label (fixture memory)
-- refused: read.search_clause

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
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT "id", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
INSERT INTO "humemdb_vec_created_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_created_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- error: IndexNotFound

-- case created.vec_match_after (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `created_embedding` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT "id", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
INSERT INTO "humemdb_vec_created_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_created_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- error: IndexNotFound

-- case created.vec_euclidean (fixture memory)
-- setup 1
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext', 'the vector index `created_l2` needs SQLite''s vec1 extension, which is not loaded on this connection: build ext/vec1/vec1.c of your SQLite release as a loadable extension and load it on this connection before the query (rusqlite: Connection::load_extension with its load_extension feature; SQL: SELECT load_extension(''./vec1''))' WHERE NOT (EXISTS (SELECT 1 FROM pragma_module_list WHERE name = 'vec1'))", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_l2" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT "id", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_l2' AND object = 'humemdb_vec_created_l2');
-- execute
INSERT INTO "humemdb_vec_created_l2"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"l2"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_l2' AND object = 'humemdb_vec_created_l2');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'table', 'humemdb_vec_created_l2', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_l2" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'trigger', 'humemdb_vec_created_l2_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'trigger', 'humemdb_vec_created_l2_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_l2', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'euclidean', 4, NULL, 'trigger', 'humemdb_vec_created_l2_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_l2_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_l2" WHERE rowid = old."id"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_l2"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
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
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(\"embedding\") WHERE typeof(\"embedding\") = ''text''' AS message FROM \"memory\" WHERE typeof(\"memory\".\"embedding\") = 'text' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.index.vector_fulltext' AS code, 'the column embedding of memory holds a blob that is not 16 bytes (4 floats) of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE \"memory\" SET \"embedding\" = NULL WHERE typeof(\"embedding\") = ''blob'' AND (length(\"embedding\") <> 16), or write it again with the right length, as in UPDATE \"memory\" SET \"embedding\" = vec1_from_json(''[...]'') WHERE ...' AS message FROM \"memory\" WHERE typeof(\"embedding\") = 'blob' AND (length(\"embedding\") <> 16) LIMIT 1", binds: [] }
-- execute
CREATE TABLE IF NOT EXISTS humemdb_objects (name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object));
-- execute
CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector);
-- execute
INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT "id", "embedding" FROM "memory" WHERE CASE WHEN typeof("embedding") = 'blob' THEN length("embedding") = 16 ELSE 0 END AND NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
INSERT INTO "humemdb_vec_created_embedding"(cmd, arg) SELECT 'rebuild', '{index:"flat", distance:"cos"}' WHERE NOT EXISTS (SELECT 1 FROM humemdb_objects WHERE name = 'created_embedding' AND object = 'humemdb_vec_created_embedding');
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END;
-- execute
CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; SELECT RAISE(ABORT, 'the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = 'blob' THEN length(new."embedding") = 16 ELSE 0 END; END;
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'table', 'humemdb_vec_created_embedding', 'CREATE VIRTUAL TABLE IF NOT EXISTS "humemdb_vec_created_embedding" USING vec1(vector)';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_insert', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_insert" AFTER INSERT ON "memory" BEGIN SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_delete', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_delete" AFTER DELETE ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; END';
-- execute
INSERT OR IGNORE INTO humemdb_objects (name, kind, entity, tbl, columns, similarity, dimensions, tokenizer, type, object, sql) SELECT 'created_embedding', 'VECTOR', 'Memory', 'memory', '["embedding"]', 'cosine', 4, NULL, 'trigger', 'humemdb_vec_created_embedding_update', 'CREATE TRIGGER IF NOT EXISTS "humemdb_vec_created_embedding_update" AFTER UPDATE OF "id", "embedding" ON "memory" BEGIN DELETE FROM "humemdb_vec_created_embedding" WHERE rowid = old."id"; SELECT RAISE(ABORT, ''the vector column holds 16 bytes (4 floats) of finite 32-bit floats, as a blob: write it with vec1_from_json(''''[...]'''') or bind a float32 blob of that length'') WHERE new."embedding" IS NOT NULL AND NOT (CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END); INSERT INTO "humemdb_vec_created_embedding"(rowid, vector) SELECT new."id", new."embedding" WHERE CASE WHEN typeof(new."embedding") = ''blob'' THEN length(new."embedding") = 16 ELSE 0 END; END';
-- step Check { sql: "SELECT 'HumemDB.Unsupported.schema.drop.user' AS code, 'HumemDB drops only the indexes and constraints that its own schema commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL' AS message FROM sqlite_schema WHERE type IN ('index', 'table') AND name = 'created_embedding' LIMIT 1", binds: [] }
-- step Check { sql: "SELECT 'Neo.DatabaseError.Schema.IndexDropFailed' AS code, 'Unable to drop index called `created_embedding`. There is no such index.' AS message", binds: [] }

