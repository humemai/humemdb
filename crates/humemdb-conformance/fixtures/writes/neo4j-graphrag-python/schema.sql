CREATE TABLE "chunk" (_key INTEGER PRIMARY KEY, "embedding" TEXT, "id" TEXT, "text" TEXT);
CREATE TABLE "person_entity_kgbuilder" (_key INTEGER PRIMARY KEY, "__tmp_internal_id" TEXT, "name" TEXT);
CREATE TABLE "from_chunk" (_key INTEGER PRIMARY KEY, _from INTEGER NOT NULL REFERENCES "person_entity_kgbuilder"(_key), _to INTEGER NOT NULL REFERENCES "chunk"(_key));
CREATE INDEX "from_chunk_from" ON "from_chunk"(_from);
CREATE INDEX "from_chunk_to" ON "from_chunk"(_to);
CREATE TABLE "knows" (_key INTEGER PRIMARY KEY, _from INTEGER NOT NULL REFERENCES "person_entity_kgbuilder"(_key), _to INTEGER NOT NULL REFERENCES "person_entity_kgbuilder"(_key));
CREATE INDEX "knows_from" ON "knows"(_from);
CREATE INDEX "knows_to" ON "knows"(_to);
