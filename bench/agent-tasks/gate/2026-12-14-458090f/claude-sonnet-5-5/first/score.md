# Agent memory tasks

Set digest `e9099f9abd65c2522b720a2cd0ee1cb946fbf2ce0faa5ea4310e19ddf41636a3`. Models: claude-sonnet-5-5.
Task gate (80%, median of 3 runs): met. Divergences from Neo4j: 0.

| run | passed | share | verdicts |
|---|---|---|---|
| 1 | 100 of 100 | 100% | pass 100 |
| 2 | 100 of 100 | 100% | pass 100 |
| 3 | 100 of 100 | 100% | pass 100 |

| group | run 1 | run 2 | run 3 |
|---|---|---|---|
| ability=abstention | 4 of 4 | 4 of 4 | 4 of 4 |
| ability=add | 12 of 12 | 12 of 12 | 12 of 12 |
| ability=delete | 11 of 11 | 11 of 11 | 11 of 11 |
| ability=extraction | 19 of 19 | 19 of 19 | 19 of 19 |
| ability=multi-session | 16 of 16 | 16 of 16 | 16 of 16 |
| ability=temporal | 17 of 17 | 17 of 17 | 17 of 17 |
| ability=update | 21 of 21 | 21 of 21 | 21 of 21 |
| language=cypher | 3 of 3 | True of 1 | 2 of 2 |
| language=sql | 97 of 97 | 99 of 99 | 98 of 98 |
| op=read | 65 of 65 | 65 of 65 | 65 of 65 |
| op=write | 35 of 35 | 35 of 35 | 35 of 35 |
| schema=chat | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=facts | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=knowledge | 25 of 25 | 25 of 25 | 25 of 25 |
| schema=store | 25 of 25 | 25 of 25 | 25 of 25 |
| search=none | 72 of 72 | 72 of 72 | 72 of 72 |
| search=text | 14 of 14 | 14 of 14 | 14 of 14 |
| search=text+vector | 3 of 3 | 3 of 3 | 3 of 3 |
| search=vector | 11 of 11 | 11 of 11 | 11 of 11 |
