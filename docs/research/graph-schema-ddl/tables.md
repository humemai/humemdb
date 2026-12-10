### Forms with a one-paragraph hint

| form | model | well-formed | typed (mean share of properties) | keyed | endpoints declared |
| --- | --- | --- | --- | --- | --- |
| graph type (`ALTER CURRENT GRAPH TYPE SET`) | haiku-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| graph type (`ALTER CURRENT GRAPH TYPE SET`) | sonnet-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| graph-table DDL (`CREATE NODE TABLE`) | haiku-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| graph-table DDL (`CREATE NODE TABLE`) | sonnet-5-5 | 15/15 | 1.00 | 15/15 | 15/15 |
| Neo4j constraints | haiku-5-5 | 15/15 | 1.00 | 15/15 | not expressible |
| Neo4j constraints | sonnet-5-5 | 15/15 | 1.00 | 15/15 | not expressible |

### Unprompted choice

| model | graph-table DDL | Neo4j constraints | samples |
| --- | --- | --- | --- |
| haiku-5-5 | 0 | 15 | 15 |
| sonnet-5-5 | 7 | 8 | 15 |

Quality of the unprompted statements, by the same scorer:

| model | chosen form | samples | well-formed | typed (mean) | keyed |
| --- | --- | --- | --- | --- | --- |
| sonnet-5-5 | graph-table DDL | 7 | 7/7 | 1.00 | 7/7 |
| haiku-5-5 | Neo4j constraints | 15 | 15/15 | 0.98 | 15/15 |
| sonnet-5-5 | Neo4j constraints | 8 | 8/8 | 1.00 | 8/8 |

Total spend: 0.66 USD over 166 calls.
