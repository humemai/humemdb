# Agent memory tasks

Set digest `b4bc84050163977f600ab98209f0d08704763de3259177425331eab1e18c344f`. Models: claude-haiku-5-5.
Task gate (80%, median of 3 runs): not evaluated. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 96 of 98 | 98% | pass 96, wrong 2 |
| 2 | 91 of 98 | 93% | pass 91, refused 4, wrong 3 |
| 3 | 95 of 98 | 97% | pass 95, refused 1, wrong 2 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | True of 1 | True of 1 | True of 1 |
| ability=add | 10 of 12 | 7 of 12 | 9 of 12 |
| ability=delete | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=extraction | 19 of 19 | 19 of 19 | 19 of 19 |
| ability=multi-session | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=temporal | 17 of 17 | 16 of 17 | 17 of 17 |
| ability=update | 20 of 20 | 19 of 20 | 20 of 20 |
| language=cypher | 75 of 76 | 79 of 86 | 79 of 81 |
| language=sql | 21 of 22 | 12 of 12 | 16 of 17 |
| op=read | 62 of 62 | 60 of 62 | 62 of 62 |
| op=write | 34 of 36 | 31 of 36 | 33 of 36 |
| schema=chat | 25 of 25 | 23 of 25 | 24 of 25 |
| schema=facts | 22 of 24 | 22 of 24 | 22 of 24 |
| schema=knowledge | 24 of 24 | 23 of 24 | 24 of 24 |
| schema=store | 25 of 25 | 23 of 25 | 25 of 25 |
| search=none | 82 of 84 | 77 of 84 | 81 of 84 |
| search=text | 8 of 8 | 8 of 8 | 8 of 8 |
| search=text+vector | 2 of 2 | 2 of 2 | 2 of 2 |
| search=vector | 4 of 4 | 4 of 4 | 4 of 4 |
