| variant | model | samples | started from constraints | refused statements per such sample | full schema with no repair (started with graph-table DDL) | full after one round | not full after one round | share full within one round |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | haiku-5-5 | 15 | 15 | 10.2 of 10.2 | 0 | 13 | 2 | 87% |
| A | sonnet-5-5 | 15 | 8 | 13.4 of 13.4 | 7 | 8 | 0 | 100% |
| B | haiku-5-5 | 15 | 15 | 1.1 of 10.2 | 0 | 9 | 6 | 60% |
| B | sonnet-5-5 | 15 | 8 | 1.5 of 13.4 | 7 | 8 | 0 | 100% |

| variant | model | not full: endpoints missing | not full: a property untyped or renamed |
| --- | --- | --- | --- |
| A | haiku-5-5 | 0 | 2 |
| A | sonnet-5-5 | 0 | 0 |
| B | haiku-5-5 | 4 | 2 |
| B | sonnet-5-5 | 0 | 0 |

Total spend, all calls so far: 0.66 USD over 166 calls.
