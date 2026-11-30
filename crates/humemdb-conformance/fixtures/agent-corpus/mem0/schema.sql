CREATE TABLE "entity" (_key INTEGER PRIMARY KEY, "created" INTEGER, "embedding" TEXT, "mentions" INTEGER, "name" TEXT, "user_id" TEXT);
CREATE TABLE "knows" (_key INTEGER PRIMARY KEY, _from INTEGER NOT NULL REFERENCES "entity"(_key), _to INTEGER NOT NULL REFERENCES "entity"(_key), "created_at" INTEGER, "mentions" INTEGER, "valid" INTEGER);
CREATE INDEX "knows_from" ON "knows"(_from);
CREATE INDEX "knows_to" ON "knows"(_to);
CREATE TABLE "likes" (_key INTEGER PRIMARY KEY, _from INTEGER NOT NULL REFERENCES "entity"(_key), _to INTEGER NOT NULL REFERENCES "entity"(_key), "created_at" INTEGER, "invalidated_at" TEXT, "mentions" INTEGER, "valid" INTEGER);
CREATE INDEX "likes_from" ON "likes"(_from);
CREATE INDEX "likes_to" ON "likes"(_to);
