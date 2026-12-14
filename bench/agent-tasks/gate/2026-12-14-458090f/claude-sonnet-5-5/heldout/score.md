# Agent memory tasks

Set digest `609751b3ad024f59d4cca36641485d26d6707063812d13d26c5d77949bb6a77c`. Models: claude-sonnet-5-5.
Task gate (80%, median of 3 runs): met. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 98 of 98 | 100% | pass 98 |
| 2 | 98 of 98 | 100% | pass 98 |
| 3 | 98 of 98 | 100% | pass 98 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | True of 1 | True of 1 | True of 1 |
| ability=add | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=delete | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=extraction | 19 of 19 | 19 of 19 | 19 of 19 |
| ability=multi-session | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=temporal | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=update | 20 of 20 | 20 of 20 | 20 of 20 |
| language=cypher | 4 of 4 | 6 of 6 | 6 of 6 |
| language=sql | 94 of 94 | 92 of 92 | 92 of 92 |
| op=read | 62 of 62 | 62 of 62 | 62 of 62 |
| op=write | 36 of 36 | 36 of 36 | 36 of 36 |
| schema=chat | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=facts | 24 of 24 | 24 of 24 | 24 of 24 |
| schema=knowledge | 24 of 24 | 24 of 24 | 24 of 24 |
| schema=store | 25 of 25 | 25 of 25 | 25 of 25 |
| search=none | 84 of 84 | 84 of 84 | 84 of 84 |
| search=text | 8 of 8 | 8 of 8 | 8 of 8 |
| search=text+vector | 2 of 2 | 2 of 2 | 2 of 2 |
| search=vector | 4 of 4 | 4 of 4 | 4 of 4 |
