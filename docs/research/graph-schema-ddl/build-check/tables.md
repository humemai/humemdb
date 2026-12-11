Cell `constraints`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 12 | 12 | 12 | 12 | 3 |
| claude-sonnet-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|

Cell `constraints_only`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 6 | 8 | 8 | 8 | 7 |
| claude-sonnet-5-5 | 15 | 14 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|
| claude-haiku-5-5 | property not declared, ALTER TABLE named | 5 | 4 |
| claude-sonnet-5-5 | relationship constraint refused, CREATE REL TABLE named | 1 | 1 |

Cell `constraints_only_notice`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 9 | 15 | 15 | 15 | 0 |
| claude-sonnet-5-5 | 15 | 14 | 14 | 14 | 14 | 1 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|
| claude-haiku-5-5 | notice: key leaves its property untyped, IS :: named | 19 | 16 |
| claude-haiku-5-5 | property not declared, ALTER TABLE named | 2 | 2 |
| claude-sonnet-5-5 | notice: key leaves its property untyped, IS :: named | 9 | 9 |

Cell `page`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |
| claude-sonnet-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|

184 calls, 1.7863 USD
