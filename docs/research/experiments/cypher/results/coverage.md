| source | statements the parser must accept | accepted | statements it must reject | rejected |
|---|---|---|---|---|
| openCypher TCK | 3518 | 3518 | 597 | 29 |
| Neo4j Cypher manual | 1650 | 1631 | 80 | 7 |

| feature | failing TCK | failing manual | agent statements using it | of them not parsed | minimal example |
|---|---|---|---|---|---|
| unclassified | 0 | 19 | 0 | 0 | see `failing_ids` in `coverage.json` |
