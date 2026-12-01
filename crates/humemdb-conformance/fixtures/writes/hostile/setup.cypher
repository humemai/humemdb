// Neo4j's copy of this fixture: one statement per line. A uniqueness constraint stands for
// each primary key and unique column of schema.sql.
CREATE CONSTRAINT tag_id IF NOT EXISTS FOR (n:Tag) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT tag_name IF NOT EXISTS FOR (n:Tag) REQUIRE n.name IS UNIQUE
CREATE CONSTRAINT slug_id IF NOT EXISTS FOR (n:Slug) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT slug_slug IF NOT EXISTS FOR (n:Slug) REQUIRE n.slug IS UNIQUE
CREATE CONSTRAINT muted_id IF NOT EXISTS FOR (n:Muted) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT shout_id IF NOT EXISTS FOR (n:Shout) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT word_name IF NOT EXISTS FOR (n:Word) REQUIRE n.name IS UNIQUE
CREATE CONSTRAINT loose_code IF NOT EXISTS FOR (n:Loose) REQUIRE n.code IS UNIQUE
CREATE CONSTRAINT folder_id IF NOT EXISTS FOR (n:Folder) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT file_id IF NOT EXISTS FOR (n:File) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT owner_id IF NOT EXISTS FOR (n:Owner) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT task_id IF NOT EXISTS FOR (n:Task) REQUIRE n.id IS UNIQUE
CREATE CONSTRAINT score_id IF NOT EXISTS FOR (n:Score) REQUIRE n.id IS UNIQUE
CREATE (:Tag {id: 1, name: 'alpha'}), (:Tag {id: 2, name: 'beta'})
CREATE (:Slug {id: 1, slug: 'a'}), (:Slug {id: 2, slug: 'b'})
CREATE (:Muted {id: 1, text: 'one'})
CREATE (:Shout {id: 1, text: 'LOUD'})
CREATE (:Word {name: 'alice', uses: 1})
CREATE (:Loose {code: 'x', v: 1})
CREATE (f:Folder {id: 1, name: 'inbox'}), (:Folder {id: 2, name: 'empty'}), (:File {id: 1, name: 'a.txt'})-[:IN_FOLDER]->(f), (:File {id: 2, name: 'b.txt'})-[:IN_FOLDER]->(f)
CREATE (:Task {id: 1, title: 'write'})-[:OWNED_BY]->(:Owner {id: 1, name: 'Ada'})
CREATE (:Score {id: 1, value: 1.5})
