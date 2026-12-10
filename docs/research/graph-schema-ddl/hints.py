HINTS = {
"ladybug": """Form: graph-table DDL. One statement per label or relationship type, each ending with a semicolon.
CREATE NODE TABLE Person(id INT64, name STRING, born DATE, PRIMARY KEY (id));
CREATE REL TABLE KNOWS(FROM Person TO Person, since DATE);
A node table needs a primary key. A relationship table declares its endpoints with FROM <node table> TO <node table> (several FROM..TO pairs separated by commas allowed) followed by its properties. Types: STRING, INT64, DOUBLE, BOOL, DATE, TIMESTAMP.""",
"neo4j_constraints": """Form: Neo4j constraints. Labels and types come into being by writing data; the schema is declared with one CREATE CONSTRAINT statement per rule, each ending with a semicolon.
CREATE CONSTRAINT person_id FOR (p:Person) REQUIRE p.id IS NODE KEY;
CREATE CONSTRAINT person_name_type FOR (p:Person) REQUIRE p.name IS :: STRING;
CREATE CONSTRAINT knows_since_type FOR ()-[r:KNOWS]-() REQUIRE r.since IS :: DATE;
Types: STRING, INTEGER, FLOAT, BOOLEAN, DATE, ZONED DATETIME. A property that has no constraint is untyped.""",
"graph_type": """Form: graph type (Neo4j Cypher 25 / ISO GQL style). One statement declares the whole schema, ending with a semicolon.
ALTER CURRENT GRAPH TYPE SET {
  (p:Person => {id :: INTEGER NOT NULL, name :: STRING, born :: DATE}) REQUIRE (p.id) IS KEY,
  (:Pet => {tag :: STRING IS KEY}),
  (:Person)-[:KNOWS => {since :: DATE}]->(:Person)
};
A node element is (alias:Label => {property :: TYPE, ...}); a key is declared with IS KEY on a property or with REQUIRE (alias.prop, ...) IS KEY; a relationship element names its source and target node types: (:Source)-[:TYPE => {property :: TYPE}]->(:Target). Types: STRING, INTEGER, FLOAT, BOOLEAN, DATE, ZONED DATETIME.""",
}
