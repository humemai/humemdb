// Neo4j's copy of this fixture: one statement per line. SQLite stores '7' as the integer 7, and
// keeps 'abc' as text; the graph holds the same four values.
CREATE CONSTRAINT person_id IF NOT EXISTS FOR (n:Person) REQUIRE n.id IS UNIQUE
CREATE (:Person {id: 1, age: 5}), (:Person {id: 2, age: 'abc'}), (:Person {id: 3, age: 2}), (:Person {id: 4, age: 7})
