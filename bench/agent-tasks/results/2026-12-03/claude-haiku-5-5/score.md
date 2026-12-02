# Agent memory tasks

Set digest `79c7963552ca725ad2c8566db88c8f187cacb0dd410b31ae2abe82e6a75e1fc7`. Models: claude-haiku-5-5.
Task gate (80%, median of 3 runs): not evaluated. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 99 of 100 | 99% | pass 99, wrong 1 |
| 2 | 100 of 100 | 100% | pass 100 |
| 3 | 99 of 100 | 99% | pass 99, wrong 1 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | 4 of 4 | 4 of 4 | 4 of 4 |
| ability=add | 11 of 12 | 12 of 12 | 12 of 12 |
| ability=delete | 11 of 11 | 11 of 11 | 11 of 11 |
| ability=extraction | 19 of 19 | 19 of 19 | 18 of 19 |
| ability=multi-session | 16 of 16 | 16 of 16 | 16 of 16 |
| ability=temporal | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=update | 21 of 21 | 21 of 21 | 21 of 21 |
| language=cypher | 16 of 16 | 22 of 22 | 16 of 17 |
| language=sql | 83 of 84 | 78 of 78 | 83 of 83 |
| op=read | 65 of 65 | 65 of 65 | 64 of 65 |
| op=write | 34 of 35 | 35 of 35 | 35 of 35 |
| schema=chat | 24 of 25 | 25 of 25 | 24 of 25 |
| schema=facts | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=knowledge | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=store | 25 of 25 | 25 of 25 | 25 of 25 |
| search=none | 71 of 72 | 72 of 72 | 72 of 72 |
| search=text | 14 of 14 | 14 of 14 | 14 of 14 |
| search=text+vector | 3 of 3 | 3 of 3 | 2 of 3 |
| search=vector | 11 of 11 | 11 of 11 | 11 of 11 |
