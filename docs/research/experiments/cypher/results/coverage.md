| source | statements the parser must accept | accepted | statements it must reject | rejected |
|---|---|---|---|---|
| openCypher TCK | 3518 | 3518 | 597 | 29 |
| Neo4j Cypher manual | 1650 | 1597 | 80 | 7 |

| feature | failing TCK | failing manual | agent statements using it | of them not parsed | minimal example |
|---|---|---|---|---|---|
| CREATE VECTOR INDEX ... WITH [properties] | 0 | 9 | 0 | 0 | `CREATE VECTOR INDEX i FOR (n:A) ON n.e WITH [n.p]` |
| Query annotations `@Name(...)` | 0 | 6 | 0 | 0 | `@Description("x") MATCH (n) RETURN n` |
| Chronological predicates IS [NOT] BEFORE, AFTER, SAME INSTANT | 0 | 7 | 0 | 0 | `RETURN 1 IS BEFORE 2` |
| SHOW FUNCTIONS, PROCEDURES EXECUTABLE BY | 0 | 2 | 0 | 0 | `SHOW FUNCTIONS EXECUTABLE BY CURRENT USER` |
| SHOW INDEXES, CONSTRAINTS WHERE | 0 | 3 | 0 | 0 | `SHOW INDEXES WHERE name = 'x'` |
| SHOW ... YIELD as a query part (ORDER BY, UNION, no RETURN) | 0 | 2 | 0 | 0 | `SHOW CONSTRAINTS YIELD name ORDER BY name` |
| count(ALL x) | 0 | 1 | 0 | 0 | `MATCH (n) RETURN count(ALL n)` |
| SHORTEST with a parenthesised path pattern that has WHERE or a path variable | 0 | 2 | 1 | 0 | `MATCH SHORTEST 1 (p = (a)--+(b) WHERE length(p) > 1) RETURN b` |
| Keyword `order` as a variable | 0 | 1 | 0 | 0 | `WITH 1 AS order RETURN order` |
| unclassified | 0 | 20 | 0 | 0 | see `failing_ids` in `coverage.json` |
