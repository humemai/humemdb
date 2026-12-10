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

Cell `page`:

| model | samples | full at round 0 | full within 1 round | within 2 | within 3 | never full |
|---|---|---|---|---|---|---|
| claude-haiku-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |
| claude-sonnet-5-5 | 15 | 15 | 15 | 15 | 15 | 0 |

| model | refusal or notice seen | times | followed by the next answer |
|---|---|---|---|

96 calls, 0.8837 USD
