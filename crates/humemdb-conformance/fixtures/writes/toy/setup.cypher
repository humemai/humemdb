// Neo4j's copy of this fixture: one statement per line. A uniqueness constraint stands for
// each primary key and unique column of schema.sql.
CREATE CONSTRAINT city_id IF NOT EXISTS FOR (c:City) REQUIRE c.id IS UNIQUE
CREATE CONSTRAINT city_name IF NOT EXISTS FOR (c:City) REQUIRE c.name IS UNIQUE
CREATE CONSTRAINT person_id IF NOT EXISTS FOR (p:Person) REQUIRE p.id IS UNIQUE
CREATE (:City {id:1, name:"Amsterdam"})
CREATE (:City {id:2, name:"Utrecht"})
CREATE (:City {id:3, name:"Delft"})
CREATE (:Person {id:1, name:"Alice", age:30})
CREATE (:Person {id:2, name:"bob", age:null})
CREATE (:Person {id:3, name:"Émile", age:25})
CREATE (:Person {id:4, name:"Dana_100%", age:30})
CREATE (:Person {id:5, name:"Eve", age:41})
CREATE (:Person {id:6, name:"Fay", age:50})
MATCH (p:Person {id:1}), (c:City {id:1}) CREATE (p)-[:LIVES_IN]->(c)
MATCH (p:Person {id:2}), (c:City {id:2}) CREATE (p)-[:LIVES_IN]->(c)
MATCH (p:Person {id:4}), (c:City {id:1}) CREATE (p)-[:LIVES_IN]->(c)
MATCH (p:Person {id:6}), (c:City {id:3}) CREATE (p)-[:LIVES_IN]->(c)
MATCH (a:Person {id:1}), (b:Person {id:2}) CREATE (a)-[:KNOWS {id:10, since:2020}]->(b)
MATCH (a:Person {id:1}), (b:Person {id:2}) CREATE (a)-[:KNOWS {id:11, since:2021}]->(b)
MATCH (a:Person {id:2}), (b:Person {id:3}) CREATE (a)-[:KNOWS {id:12, since:2019}]->(b)
MATCH (a:Person {id:3}), (b:Person {id:1}) CREATE (a)-[:KNOWS {id:13, since:null}]->(b)
MATCH (a:Person {id:3}), (b:Person {id:3}) CREATE (a)-[:KNOWS {id:14, since:2022}]->(b)
MATCH (a:Person {id:4}), (b:Person {id:1}) CREATE (a)-[:KNOWS {id:15, since:2018}]->(b)
MATCH (a:Person {id:2}), (b:Person {id:1}) CREATE (a)-[:KNOWS {id:16, since:2023}]->(b)
