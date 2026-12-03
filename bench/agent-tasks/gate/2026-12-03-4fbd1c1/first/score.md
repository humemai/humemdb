# Agent memory tasks

Set digest `891ebedf2202b2ab3bb4f62dd139beedc0aa5f18b708548e9cad59dc991bc6b8`. Models: claude-sonnet-5-5.
Task gate (80%, median of 3 runs): met. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 100 of 100 | 100% | pass 100 |
| 2 | 100 of 100 | 100% | pass 100 |
| 3 | 98 of 100 | 98% | neo4j_error 1, pass 98, refused 1 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | 4 of 4 | 4 of 4 | 4 of 4 |
| ability=add | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=delete | 11 of 11 | 11 of 11 | 11 of 11 |
| ability=extraction | 19 of 19 | 19 of 19 | 18 of 19 |
| ability=multi-session | 16 of 16 | 16 of 16 | 16 of 16 |
| ability=temporal | 17 of 17 | 17 of 17 | 16 of 17 |
| ability=update | 21 of 21 | 21 of 21 | 21 of 21 |
| language=cypher | True of 1 | True of 1 | 4 of 5 |
| language=sql | 99 of 99 | 99 of 99 | 94 of 95 |
| op=read | 65 of 65 | 65 of 65 | 63 of 65 |
| op=write | 35 of 35 | 35 of 35 | 35 of 35 |
| schema=chat | 25 of 25 | 25 of 25 | 24 of 25 |
| schema=facts | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=knowledge | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=store | 25 of 25 | 25 of 25 | 24 of 25 |
| search=none | 72 of 72 | 72 of 72 | 71 of 72 |
| search=text | 14 of 14 | 14 of 14 | 14 of 14 |
| search=text+vector | 3 of 3 | 3 of 3 | 3 of 3 |
| search=vector | 11 of 11 | 11 of 11 | 10 of 11 |
