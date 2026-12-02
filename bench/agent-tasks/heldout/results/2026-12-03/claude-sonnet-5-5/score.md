# Agent memory tasks

Set digest `e922a81cf93de46aa06b6c41b1291ad82d18458f09f8e830eff8570f7808c403`. Models: claude-sonnet-5-5.
Task gate (80%, median of 3 runs): not evaluated. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 55 of 98 | 56% | invalid_reply 43, pass 55 |

| group | run 1 |
|---|---|
| ability=abstention | True of 1 |
| ability=add | 8 of 12 |
| ability=delete | 9 of 12 |
| ability=extraction | 14 of 19 |
| ability=multi-session | 7 of 17 |
| ability=temporal | 4 of 17 |
| ability=update | 12 of 20 |
| language=cypher | 5 of 5 |
| language=none | 0 of 43 |
| language=sql | 50 of 50 |
| op=read | 32 of 62 |
| op=write | 23 of 36 |
| schema=chat | 17 of 25 |
| schema=facts | 10 of 24 |
| schema=knowledge | 15 of 24 |
| schema=store | 13 of 25 |
| search=none | 46 of 84 |
| search=text | 6 of 8 |
| search=text+vector | 2 of 2 |
| search=vector | 1 of 4 |
