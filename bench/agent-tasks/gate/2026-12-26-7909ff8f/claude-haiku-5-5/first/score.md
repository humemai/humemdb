# Agent memory tasks

Set digest `471c312fc75bfd34c2e49017a97c1d4641f537ece5da9cfc111e0ffbebe2332f`. Models: claude-haiku-5-5.
Task gate (80%, median of 3 runs): not evaluated. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 100 of 100 | 100% | pass 100 |
| 2 | 99 of 100 | 99% | pass 99, wrong 1 |
| 3 | 100 of 100 | 100% | pass 100 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | 4 of 4 | 4 of 4 | 4 of 4 |
| ability=add | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=delete | 11 of 11 | 10 of 11 | 11 of 11 |
| ability=extraction | 19 of 19 | 19 of 19 | 19 of 19 |
| ability=multi-session | 16 of 16 | 16 of 16 | 16 of 16 |
| ability=temporal | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=update | 21 of 21 | 21 of 21 | 21 of 21 |
| language=cypher | 3 of 3 | 3 of 3 | 4 of 4 |
| language=sql | 97 of 97 | 96 of 97 | 96 of 96 |
| op=read | 65 of 65 | 65 of 65 | 65 of 65 |
| op=write | 35 of 35 | 34 of 35 | 35 of 35 |
| schema=chat | 25 of 25 | 24 of 25 | 25 of 25 |
| schema=facts | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=knowledge | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=store | 25 of 25 | 25 of 25 | 25 of 25 |
| search=none | 72 of 72 | 71 of 72 | 72 of 72 |
| search=text | 14 of 14 | 14 of 14 | 14 of 14 |
| search=text+vector | 3 of 3 | 3 of 3 | 3 of 3 |
| search=vector | 11 of 11 | 11 of 11 | 11 of 11 |
