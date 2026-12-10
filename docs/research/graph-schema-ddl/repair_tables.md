#### Statement by statement (the real shape)

| variant | model | samples | started from constraints | refusals seen per constraint-started sample | full at round 0 | full within 1 round | full within 2 rounds | full within 3 rounds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | haiku-5-5 | 15 | 15 | 1.27 | 0/15 | 12/15 (12/15) | 14/15 (14/15) | 15/15 (15/15) |
| A | sonnet-5-5 | 15 | 8 | 1.00 | 7/15 | 15/15 (8/8) | 15/15 (8/8) | 15/15 (8/8) |
| B | haiku-5-5 | 15 | 15 | 1.00 | 0/15 | 15/15 (15/15) | 15/15 (15/15) | 15/15 (15/15) |
| B | sonnet-5-5 | 15 | 8 | 1.00 | 7/15 | 15/15 (8/8) | 15/15 (8/8) | 15/15 (8/8) |

Each cell is the count over all samples of the model, and in brackets the count over the samples that started from constraints.

#### Simulation of grouped feedback (one refusal message built from all constraints)

| variant | model | samples | started from constraints | refused statements per such sample | full with no repair (started with graph-table DDL) | full after one grouped round, of all samples | full after one grouped round, of constraint-started |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | haiku-5-5 | 15 | 15 | 10.2 of 10.2 | 0 | 15/15 | 15/15 |
| A | sonnet-5-5 | 15 | 8 | 13.4 of 13.4 | 7 | 15/15 | 8/8 |
| B | haiku-5-5 | 15 | 15 | 1.1 of 10.2 | 0 | 11/15 | 11/15 |
| B | sonnet-5-5 | 15 | 8 | 1.5 of 13.4 | 7 | 15/15 | 8/8 |

| variant | model | not full: endpoints missing | not full: a property untyped |
| --- | --- | --- | --- |
| A | haiku-5-5 | 0 | 0 |
| A | sonnet-5-5 | 0 | 0 |
| B | haiku-5-5 | 4 | 0 |
| B | sonnet-5-5 | 0 | 0 |

Total spend, all calls so far: 0.81 USD over 216 calls.
