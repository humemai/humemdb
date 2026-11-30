-- case schema.index_twice (fixture agent)
-- setup 1
-- execute
CREATE INDEX IF NOT EXISTS "memory_kind" ON "memory" ("kind");
-- execute
CREATE INDEX IF NOT EXISTS "memory_kind" ON "memory" ("kind");

-- case schema.index_composite_unnamed (fixture agent)
-- execute
CREATE INDEX IF NOT EXISTS "humemdb_memory_kind_importance" ON "memory" ("kind", "importance");

-- case schema.index_relationship (fixture agent)
-- execute
CREATE INDEX IF NOT EXISTS "knows_since" ON "knows__user__person" ("since");

-- case schema.index_without_if_not_exists (fixture agent)
-- refused: schema.index.create

-- case schema.index_unmapped_property (fixture agent)
-- refused: schema.index.create

-- case schema.constraint_duplicates (fixture agent)
-- query
SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory') AS l WHERE l."unique" = 0 AND l.partial = 0 AND (SELECT count(*) FROM pragma_index_info(l.name)) = 1 AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 0) = 'kind' LIMIT 1;
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS "memory_kind" ON "memory" ("kind");

-- case schema.constraint_nulls (fixture agent)
-- query
SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'person' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('person') AS l WHERE l."unique" = 0 AND l.partial = 0 AND (SELECT count(*) FROM pragma_index_info(l.name)) = 1 AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 0) = 'role' LIMIT 1;
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS "person_role" ON "person" ("role");

-- case schema.constraint_composite (fixture agent)
-- query
SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory') AS l WHERE l."unique" = 0 AND l.partial = 0 AND (SELECT count(*) FROM pragma_index_info(l.name)) = 2 AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 0) = 'kind' AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 1) = 'importance' LIMIT 1;
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS "memory_kind_importance" ON "memory" ("kind", "importance");

-- case schema.constraint_twice (fixture agent)
-- setup 1
-- query
SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory') AS l WHERE l."unique" = 0 AND l.partial = 0 AND (SELECT count(*) FROM pragma_index_info(l.name)) = 1 AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 0) = 'id' LIMIT 1;
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS "memory_id" ON "memory" ("id");
-- query
SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory') AS l WHERE l."unique" = 0 AND l.partial = 0 AND (SELECT count(*) FROM pragma_index_info(l.name)) = 1 AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 0) = 'id' LIMIT 1;
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS "memory_id" ON "memory" ("id");

-- case schema.constraint_then_index (fixture agent)
-- setup 1
-- query
SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory') AS l WHERE l."unique" = 0 AND l.partial = 0 AND (SELECT count(*) FROM pragma_index_info(l.name)) = 1 AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 0) = 'id' LIMIT 1;
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS "memory_id" ON "memory" ("id");
-- execute
CREATE INDEX IF NOT EXISTS "memory_id_index" ON "memory" ("id");

-- case schema.index_then_constraint (fixture agent)
-- setup 1
-- execute
CREATE INDEX IF NOT EXISTS "memory_id_index" ON "memory" ("id");
-- query
SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an index ' || l.name || ' on these keys of ' || 'memory' || '; a constraint cannot be created until the index has been dropped' AS message FROM pragma_index_list('memory') AS l WHERE l."unique" = 0 AND l.partial = 0 AND (SELECT count(*) FROM pragma_index_info(l.name)) = 1 AND (SELECT name FROM pragma_index_info(l.name) WHERE seqno = 0) = 'id' LIMIT 1;
-- execute
CREATE UNIQUE INDEX IF NOT EXISTS "memory_id" ON "memory" ("id");

-- case schema.drop_if_exists (fixture agent)
-- refused: schema.drop.own

-- case agent-memory.module.1703 (fixture agent-memory)
-- refused: schema.index.create

-- case agent-memory.module.1709 (fixture agent-memory)
-- refused: schema.index.create

-- case agent-memory.create_constraint_query.1734 (fixture agent-memory)
-- refused: schema.constraint.unique

-- case agent-memory.create_index_query.1752 (fixture agent-memory)
-- execute
CREATE INDEX IF NOT EXISTS "entity_name_entity_object" ON "entity_object" ("id");
-- execute
CREATE INDEX IF NOT EXISTS "entity_name_entity_person" ON "entity_person" ("id");

-- case agent-memory.create_text_index_query.1770 (fixture agent-memory)
-- refused: ext.schema

-- case agent-memory.create_vector_index_query.1791 (fixture agent-memory)
-- refused: schema.index.vector_fulltext

-- case agent-memory.create_point_index_query.1815 (fixture agent-memory)
-- refused: ext.schema

-- case agent-memory.drop_constraint_query.1831 (fixture agent-memory)
-- refused: schema.drop.own

-- case agent-memory.drop_index_query.1843 (fixture agent-memory)
-- refused: schema.drop.own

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
-- refused: read.call

-- case graphiti.get_range_indices.45 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "entity_uuid_entity" ON "entity" ("uuid");
-- execute
CREATE INDEX IF NOT EXISTS "entity_uuid_entity_person" ON "entity_person" ("uuid");

-- case graphiti.get_range_indices.46 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "episode_uuid" ON "episodic" ("uuid");

-- case graphiti.get_range_indices.47 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "community_uuid" ON "community" ("uuid");

-- case graphiti.get_range_indices.48 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "saga_uuid" ON "saga" ("uuid");

-- case graphiti.get_range_indices.49 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "relation_uuid_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("uuid");
-- execute
CREATE INDEX IF NOT EXISTS "relation_uuid_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("uuid");

-- case graphiti.get_range_indices.50 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "mention_uuid_mentions__episodic__entity" ON "mentions__episodic__entity" ("uuid");
-- execute
CREATE INDEX IF NOT EXISTS "mention_uuid_mentions__episodic__entity_person" ON "mentions__episodic__entity_person" ("uuid");

-- case graphiti.get_range_indices.51 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "has_member_uuid" ON "has_member" ("uuid");

-- case graphiti.get_range_indices.52 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "has_episode_uuid" ON "has_episode" ("uuid");

-- case graphiti.get_range_indices.53 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "next_episode_uuid" ON "next_episode" ("uuid");

-- case graphiti.get_range_indices.54 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "entity_group_id_entity" ON "entity" ("group_id");
-- execute
CREATE INDEX IF NOT EXISTS "entity_group_id_entity_person" ON "entity_person" ("group_id");

-- case graphiti.get_range_indices.55 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "episode_group_id" ON "episodic" ("group_id");

-- case graphiti.get_range_indices.56 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "community_group_id" ON "community" ("group_id");

-- case graphiti.get_range_indices.57 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "saga_group_id" ON "saga" ("group_id");

-- case graphiti.get_range_indices.58 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "relation_group_id_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("group_id");
-- execute
CREATE INDEX IF NOT EXISTS "relation_group_id_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("group_id");

-- case graphiti.get_range_indices.59 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "mention_group_id_mentions__episodic__entity" ON "mentions__episodic__entity" ("group_id");
-- execute
CREATE INDEX IF NOT EXISTS "mention_group_id_mentions__episodic__entity_person" ON "mentions__episodic__entity_person" ("group_id");

-- case graphiti.get_range_indices.60 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "has_episode_group_id" ON "has_episode" ("group_id");

-- case graphiti.get_range_indices.61 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "next_episode_group_id" ON "next_episode" ("group_id");

-- case graphiti.get_range_indices.62 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "name_entity_index_entity" ON "entity" ("name");
-- execute
CREATE INDEX IF NOT EXISTS "name_entity_index_entity_person" ON "entity_person" ("name");

-- case graphiti.get_range_indices.63 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "saga_name" ON "saga" ("name");

-- case graphiti.get_range_indices.64 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "created_at_entity_index_entity" ON "entity" ("created_at");
-- execute
CREATE INDEX IF NOT EXISTS "created_at_entity_index_entity_person" ON "entity_person" ("created_at");

-- case graphiti.get_range_indices.65 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "created_at_episodic_index" ON "episodic" ("created_at");

-- case graphiti.get_range_indices.66 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "valid_at_episodic_index" ON "episodic" ("valid_at");

-- case graphiti.get_range_indices.67 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "name_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("name");
-- execute
CREATE INDEX IF NOT EXISTS "name_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("name");

-- case graphiti.get_range_indices.68 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "created_at_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("created_at");
-- execute
CREATE INDEX IF NOT EXISTS "created_at_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("created_at");

-- case graphiti.get_range_indices.69 (fixture graphiti)
-- refused: schema.index.create

-- case graphiti.get_range_indices.70 (fixture graphiti)
-- execute
CREATE INDEX IF NOT EXISTS "valid_at_edge_index_relates_to__entity_person__entity" ON "relates_to__entity_person__entity" ("valid_at");
-- execute
CREATE INDEX IF NOT EXISTS "valid_at_edge_index_relates_to__entity_person__entity_person" ON "relates_to__entity_person__entity_person" ("valid_at");

-- case graphiti.get_range_indices.71 (fixture graphiti)
-- refused: schema.index.create

-- case graphiti.get_fulltext_indices.102 (fixture graphiti)
-- refused: schema.index.vector_fulltext

-- case graphiti.get_fulltext_indices.104 (fixture graphiti)
-- refused: schema.index.vector_fulltext

-- case graphiti.get_fulltext_indices.106 (fixture graphiti)
-- refused: schema.index.vector_fulltext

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
CREATE INDEX IF NOT EXISTS "entity_single" ON "entity" ("user_id");

-- case mem0.__init__.53 (fixture mem0)
-- execute
CREATE INDEX IF NOT EXISTS "entity_composite" ON "entity" ("name", "user_id");

