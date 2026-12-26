# Agent memory tasks

Set digest `3bde428fefff0005ce43b5887cdd787d26f090e3e669a76e24a7f70d46ae898b`. Models: claude-haiku-5-5.
Task gate (80%, median of 3 runs): not evaluated. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 95 of 98 | 97% | pass 95, wrong 3 |
| 2 | 94 of 98 | 96% | pass 94, wrong 4 |
| 3 | 95 of 98 | 97% | pass 95, wrong 3 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | True of 1 | True of 1 | True of 1 |
| ability=add | 10 of 12 | 10 of 12 | 10 of 12 |
| ability=delete | 11 of 12 | 11 of 12 | 12 of 12 |
| ability=extraction | 19 of 19 | 19 of 19 | 19 of 19 |
| ability=multi-session | 17 of 17 | 16 of 17 | 16 of 17 |
| ability=temporal | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=update | 20 of 20 | 20 of 20 | 20 of 20 |
| language=cypher | 13 of 13 | 8 of 9 | 9 of 9 |
| language=sql | 82 of 85 | 86 of 89 | 86 of 89 |
| op=read | 62 of 62 | 61 of 62 | 61 of 62 |
| op=write | 33 of 36 | 33 of 36 | 34 of 36 |
| schema=chat | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=facts | 21 of 24 | 20 of 24 | 21 of 24 |
| schema=knowledge | 24 of 24 | 24 of 24 | 24 of 24 |
| schema=store | 25 of 25 | 25 of 25 | 25 of 25 |
| search=none | 81 of 84 | 80 of 84 | 81 of 84 |
| search=text | 8 of 8 | 8 of 8 | 8 of 8 |
| search=text+vector | 2 of 2 | 2 of 2 | 2 of 2 |
| search=vector | 4 of 4 | 4 of 4 | 4 of 4 |
