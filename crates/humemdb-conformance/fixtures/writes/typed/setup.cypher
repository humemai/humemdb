// Neo4j's copy of this fixture: one statement per line.
CREATE CONSTRAINT doc_id IF NOT EXISTS FOR (n:Doc) REQUIRE n.id IS UNIQUE
CREATE (:Doc {id: 1, vec: [1.0, 0.0], at: datetime('2026-02-01T00:00:00Z')}), (:Doc {id: 2, vec: [0.0, 1.0], at: datetime('2026-04-01T00:00:00Z')})
