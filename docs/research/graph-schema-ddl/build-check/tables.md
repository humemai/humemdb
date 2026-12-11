Cell `constraints`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 11 | 11 | 11 | 11 | 4 |
| claude-sonnet-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|

Cell `constraints_only`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 5 | 7 | 7 | 7 | 8 |
| claude-sonnet-5-5 | 15 | 14 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|
| claude-haiku-5-5 | property not declared, ALTER TABLE named | 5 | 4 |
| claude-sonnet-5-5 | relationship constraint refused, CREATE REL TABLE named | 1 | 1 |

Cell `constraints_only_notice`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 6 | 11 | 11 | 11 | 4 |
| claude-sonnet-5-5 | 15 | 14 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|
| claude-haiku-5-5 | notice: key leaves its property untyped, IS :: named | 18 | 18 |
| claude-haiku-5-5 | property not declared, ALTER TABLE named | 3 | 3 |
| claude-haiku-5-5 | not Cypher or not a statement of the page | 3 | 2 |
| claude-sonnet-5-5 | notice: key leaves its property untyped, IS :: named | 5 | 5 |
| claude-sonnet-5-5 | relationship constraint refused, CREATE REL TABLE named | 1 | 1 |

Cell `page`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |
| claude-sonnet-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|

141 calls, 1.3320 USD
