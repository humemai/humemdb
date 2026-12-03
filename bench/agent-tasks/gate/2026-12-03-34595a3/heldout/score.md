# Agent memory tasks

Set digest `e5c3722f6470c6c6a32f2a8115ae0a012f5161d033f739115aadc8298040357d`. Models: claude-sonnet-5-5.
Task gate (80%, median of 3 runs): met. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 98 of 98 | 100% | pass 98 |
| 2 | 97 of 98 | 99% | pass 97, wrong 1 |
| 3 | 98 of 98 | 100% | pass 98 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | True of 1 | True of 1 | True of 1 |
| ability=add | 12 of 12 | 11 of 12 | 12 of 12 |
| ability=delete | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=extraction | 19 of 19 | 19 of 19 | 19 of 19 |
| ability=multi-session | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=temporal | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=update | 20 of 20 | 20 of 20 | 20 of 20 |
| language=cypher | 9 of 9 | 8 of 8 | 8 of 8 |
| language=sql | 89 of 89 | 89 of 90 | 90 of 90 |
| op=read | 62 of 62 | 62 of 62 | 62 of 62 |
| op=write | 36 of 36 | 35 of 36 | 36 of 36 |
| schema=chat | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=facts | 24 of 24 | 23 of 24 | 24 of 24 |
| schema=knowledge | 24 of 24 | 24 of 24 | 24 of 24 |
| schema=store | 25 of 25 | 25 of 25 | 25 of 25 |
| search=none | 84 of 84 | 83 of 84 | 84 of 84 |
| search=text | 8 of 8 | 8 of 8 | 8 of 8 |
| search=text+vector | 2 of 2 | 2 of 2 | 2 of 2 |
| search=vector | 4 of 4 | 4 of 4 | 4 of 4 |
