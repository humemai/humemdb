# Agent memory tasks

Set digest `380c7aee802b4642d67da686e073c9559f9b8c7ba697c14efbd5aba6cc83fea6`. Models: claude-haiku-5-5.
Task gate (80%, median of 3 runs): not evaluated. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 96 of 98 | 98% | pass 96, wrong 2 |
| 2 | 96 of 98 | 98% | pass 96, wrong 2 |
| 3 | 96 of 98 | 98% | pass 96, wrong 2 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | True of 1 | True of 1 | True of 1 |
| ability=add | 10 of 12 | 10 of 12 | 10 of 12 |
| ability=delete | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=extraction | 19 of 19 | 19 of 19 | 19 of 19 |
| ability=multi-session | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=temporal | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=update | 20 of 20 | 20 of 20 | 20 of 20 |
| language=cypher | 15 of 15 | 13 of 13 | 13 of 13 |
| language=sql | 81 of 83 | 83 of 85 | 83 of 85 |
| op=read | 62 of 62 | 62 of 62 | 62 of 62 |
| op=write | 34 of 36 | 34 of 36 | 34 of 36 |
| schema=chat | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=facts | 22 of 24 | 22 of 24 | 22 of 24 |
| schema=knowledge | 24 of 24 | 24 of 24 | 24 of 24 |
| schema=store | 25 of 25 | 25 of 25 | 25 of 25 |
| search=none | 82 of 84 | 82 of 84 | 82 of 84 |
| search=text | 8 of 8 | 8 of 8 | 8 of 8 |
| search=text+vector | 2 of 2 | 2 of 2 | 2 of 2 |
| search=vector | 4 of 4 | 4 of 4 | 4 of 4 |
