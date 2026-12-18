### Outcomes of all statements

| model | prompt | engine | statements | right | wrong | refused | no statement |
|---|---:|---:|---:|---:|---:|---:|---:|
| haiku | sqlite | 0.4.0 | 300 | 299 | 1 | 0 | 0 |
| haiku | sqlite | main | 300 | 299 | 1 | 0 | 0 |
| haiku | sqlite | DuckDB | 300 | 257 | 24 | 19 | 0 |
| sonnet | sqlite | 0.4.0 | 300 | 295 | 5 | 0 | 0 |
| sonnet | sqlite | main | 300 | 295 | 5 | 0 | 0 |
| sonnet | sqlite | DuckDB | 300 | 247 | 28 | 25 | 0 |
| haiku | plain | 0.4.0 | 300 | 297 | 0 | 3 | 0 |
| haiku | plain | main | 300 | 297 | 0 | 3 | 0 |
| haiku | plain | DuckDB | 300 | 264 | 19 | 17 | 0 |
| sonnet | plain | 0.4.0 | 300 | 295 | 5 | 0 | 0 |
| sonnet | plain | main | 300 | 295 | 5 | 0 | 0 |
| sonnet | plain | DuckDB | 300 | 262 | 25 | 13 | 0 |

### Syntax pieces: statements (tasks) by model and prompt

| piece | haiku sqlite | sonnet sqlite | haiku plain | sonnet plain | class | 0.4.0 right/wrong/refused | DuckDB right/wrong/refused |
|---|---:|---:|---:|---:|---:|---:|---:|
| `rollup` | 0 (0) | 0 (0) | 2 (1) | 0 (0) | seen only with plain | 0/0/2 | 2/0/0 |
| `anti_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `asof_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `cast_colon` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `cube` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `distinct_on` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:array_agg` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:date_trunc` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:greatest` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:least` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:string_agg` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:time_bucket` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `fn:to_char` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `from_generate_series` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `group_by_all` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `grouping_sets` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `ilike` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `interval_literal` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `pivot` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `positional_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `qualify` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `semi_join` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `star_exclude` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `typed_literal` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |
| `unpivot` | 0 (0) | 0 (0) | 0 (0) | 0 (0) | - | 0/0/0 | 0/0/0 |

### What HumemDB 0.4.0 refused, by the first thing SQLite did not accept

| error | statements |
|---|---:|
| `fn:rollup` | 2 |
| `err:sqlite no such column a agent in select` | 1 |

### Statements right on 0.4.0 that DuckDB does not answer the same (point 3 of the rule)

| DuckDB outcome | cause or task | statements |
|---|---:|---:|
| wrong | `m10` | 20 |
| refused | `Conversion Error: Malformed JSON at byte 0 of input: unexpected charac` | 20 |
| refused | `Catalog Error: Scalar Function with name julianday does not exist!
Did` | 20 |
| wrong | `t03` | 20 |
| wrong | `m15` | 19 |
| refused | `Binder Error: aggregate function calls cannot be nested

LINE 1: SELEC` | 17 |
| wrong | `t06` | 14 |
| refused | `Binder Error: Could not choose a best candidate function for the funct` | 10 |
| wrong | `e01` | 7 |
| wrong | `m01` | 5 |
| refused | `Binder Error: No function matches the given name and argument types 's` | 5 |
| refused | `Binder Error: aggregate function calls cannot be nested

LINE 2:      ` | 1 |

158 of 1186 statements that are right on 0.4.0 are not right on DuckDB.

### Runs but gives a wrong answer on 0.4.0

| piece in the statement | wrong statements |
|---|---:|
| `(sqlite syntax only)` | 11 |

Of 11 wrong statements, 0 contain a DuckDB or PostgreSQL piece from the list.

### 0.4.0 against main

0 statements get another outcome on main than on 0.4.0.
