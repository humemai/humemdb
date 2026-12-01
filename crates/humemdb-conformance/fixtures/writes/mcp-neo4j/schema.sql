CREATE TABLE "memory_organization" (_key INTEGER PRIMARY KEY, "name" TEXT, "observations" TEXT, "type" TEXT);
CREATE TABLE "memory_person" (_key INTEGER PRIMARY KEY, "name" TEXT, "observations" TEXT, "type" TEXT);
CREATE TABLE "knows" (_key INTEGER PRIMARY KEY, _from INTEGER NOT NULL REFERENCES "memory_person"(_key), _to INTEGER NOT NULL REFERENCES "memory_person"(_key));
CREATE INDEX "knows_from" ON "knows"(_from);
CREATE INDEX "knows_to" ON "knows"(_to);
CREATE TABLE "works_at" (_key INTEGER PRIMARY KEY, _from INTEGER NOT NULL REFERENCES "memory_person"(_key), _to INTEGER NOT NULL REFERENCES "memory_organization"(_key));
CREATE INDEX "works_at_from" ON "works_at"(_from);
CREATE INDEX "works_at_to" ON "works_at"(_to);
