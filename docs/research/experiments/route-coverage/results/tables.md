Library: `origin/main` at `2216c049`. 1200 statements, 1197 of them run on SQLite (3 do not and are left out). `own tables`: the database holds only the task's schema; `12 tables`: all four schemas together. Everything after the first table is for `own tables` unless it says otherwise.

### Allowed on the DuckDB copy (forced engine)

| database, kind | statements | allowed | refused | tasks | tasks all allowed | tasks partly | tasks never |
|---|---:|---:|---:|---:|---:|---:|---:|
| own tables, heavy | 877 | 236 (26.9%) | 641 (73.1%) | 44 | 10 | 6 | 28 |
| own tables, lookup | 320 | 45 (14.1%) | 275 (85.9%) | 16 | 2 | 1 | 13 |
| own tables, all | 1197 | 281 (23.5%) | 916 (76.5%) | 60 | 12 | 7 | 41 |
| 12 tables, heavy | 877 | 169 (19.3%) | 708 (80.7%) | 44 | 8 | 2 | 34 |
| 12 tables, lookup | 320 | 45 (14.1%) | 275 (85.9%) | 16 | 2 | 1 | 13 |
| 12 tables, all | 1197 | 214 (17.9%) | 983 (82.1%) | 60 | 10 | 3 | 47 |

Distinct statement texts: 312.

### Allowed: the copy's answer against SQLite's

| set | statements | identical | same value, other type or last digits | different | raised |
|---|---:|---:|---:|---:|---:|
| heavy, allowed | 236 | 236 | 0 | 0 | 0 |
| lookup, allowed | 45 | 45 | 0 | 0 | 0 |

With 12 tables, 214 of the 214 allowed statements are identical.

### Refused: the same text on a plain DuckDB database

| set | statements | identical to SQLite | same value, other type or last digits | different, no error | raises |
|---|---:|---:|---:|---:|---:|
| heavy, refused | 641 | 514 (80.2%) | 38 (5.9%) | 54 (8.4%) | 35 (5.5%) |
| lookup, refused | 275 | 203 (73.8%) | 2 (0.7%) | 32 (11.6%) | 38 (13.8%) |

### Refused heavy statements on plain DuckDB, by task

| task | SQLite's answer | different | raises |
|---|---:|---:|---:|
| e02 | 20 | 0 | 0 |
| e03 | 10 | 0 | 10 |
| e04 | 20 | 0 | 0 |
| e05 | 20 | 0 | 0 |
| e06 | 20 | 0 | 0 |
| e07 | 20 | 0 | 0 |
| e10 | 0 | 0 | 20 |
| e13 | 20 | 0 | 0 |
| e14 | 20 | 0 | 0 |
| e15 | 19 | 0 | 0 |
| g08 | 20 | 0 | 0 |
| g09 | 20 | 0 | 0 |
| g12 | 20 | 0 | 0 |
| g13 | 20 | 0 | 0 |
| g15 | 19 | 0 | 0 |
| m02 | 20 | 0 | 0 |
| m03 | 20 | 0 | 0 |
| m04 | 18 | 0 | 0 |
| m08 | 12 | 0 | 0 |
| m09 | 20 | 0 | 0 |
| m11 | 20 | 0 | 0 |
| m14 | 20 | 0 | 0 |
| m15 | 0 | 19 | 0 |
| t01 | 15 | 0 | 0 |
| t02 | 1 | 0 | 0 |
| t03 | 0 | 20 | 0 |
| t04 | 18 | 0 | 0 |
| t05 | 20 | 0 | 0 |
| t06 | 0 | 15 | 5 |
| t07 | 20 | 0 | 0 |
| t08 | 20 | 0 | 0 |
| t10 | 20 | 0 | 0 |
| t11 | 20 | 0 | 0 |
| t14 | 20 | 0 | 0 |

### What plain DuckDB raised (all refused statements)

| error, first 90 characters | statements |
|---|---:|
| `ConversionException: Conversion Error: Malformed JSON at byte 0 of input: unexpected chara` | 20 |
| `CatalogException: Catalog Error: Scalar Function with name julianday does not exist!` | 20 |
| `BinderException: Binder Error: aggregate function calls cannot be nested` | 18 |
| `BinderException: Binder Error: Could not choose a best candidate function for the function` | 10 |
| `BinderException: Binder Error: No function matches the given name and argument types 'strf` | 5 |

### Failed rules, ranked by what lifting that one alone would allow

| rule | statements that fail it | tasks | reported as the reason | allowed if only it were lifted | of those heavy | tasks of those |
|---|---:|---:|---:|---:|---:|---:|
| function round() | 231 | 12 | 153 | 40 | 40 | 2 |
| alias spelled like a numeric column | 128 | 11 | 127 | 33 | 13 | 3 |
| function substr() | 40 | 3 | 40 | 25 | 25 | 2 |
| function group_concat() | 39 | 2 | 24 | 24 | 24 | 2 |
| comparison of an operand with unknown type | 374 | 23 | 70 | 21 | 1 | 2 |
| UNION / INTERSECT | 113 | 7 | 36 | 20 | 20 | 1 |
| window functions | 249 | 14 | 113 | 18 | 18 | 1 |
| min() / max() of several values | 18 | 1 | 18 | 18 | 0 | 1 |
| CASE | 71 | 6 | 16 | 15 | 13 | 3 |
| LIKE | 40 | 2 | 12 | 12 | 0 | 2 |
| function strftime() | 15 | 2 | 10 | 10 | 10 | 1 |
| CAST | 46 | 3 | 27 | 6 | 0 | 1 |
| function date() | 30 | 3 | 10 | 5 | 5 | 1 |
| % operator | 15 | 1 | 15 | 2 | 2 | 1 |
| function printf() | 20 | 1 | 20 | 1 | 0 | 1 |
| function string_agg() | 1 | 1 | 1 | 1 | 1 | 1 |
| REAL compared with INTEGER | 147 | 12 | 0 | 0 | 0 | 0 |
| WITH (CTE) | 143 | 13 | 101 | 0 | 0 | 0 |
| sum() of an expression | 86 | 5 | 16 | 0 | 0 | 0 |
| / beyond integers | 71 | 4 | 0 | 0 | 0 | 0 |
| avg() of an expression | 39 | 3 | 18 | 0 | 0 | 0 |
| function coalesce() | 38 | 5 | 31 | 0 | 0 | 0 |
| function lower() | 28 | 2 | 28 | 0 | 0 | 0 |
| function json_each() | 20 | 1 | 10 | 0 | 0 | 0 |
| function json_extract() | 20 | 1 | 20 | 0 | 0 | 0 |
| function julianday() | 20 | 1 | 0 | 0 | 0 | 0 |
| || with a REAL | 19 | 1 | 0 | 0 | 0 | 0 |
| function json_valid() | 11 | 1 | 0 | 0 | 0 | 0 |
| bare value used as a condition | 11 | 1 | 0 | 0 | 0 | 0 |
| function nullif() | 7 | 1 | 0 | 0 | 0 | 0 |
| function json_type() | 5 | 1 | 0 | 0 | 0 | 0 |
| VALUES | 1 | 1 | 0 | 0 | 0 | 0 |

### How many rules a refused statement fails

| rules | statements |
|---|---:|
| 1 | 251 |
| 2 | 396 |
| 3 | 163 |
| 4 | 41 |
| 5 | 10 |
| 6 | 35 |
| 7 | 20 |

### Rules lifted one group at a time, all statements (greedy: most statements per rule added)

| step | rules added | rules lifted in all | statements gained | allowed | tasks with at least one allowed |
|---|---:|---:|---:|---:|---:|
| 1 | comparison of an operand with unknown type, function round(), window functions | 3 | 210 | 491 (41.0%) | 29 |
| 2 | UNION / INTERSECT, WITH (CTE) | 5 | 133 | 624 (52.1%) | 34 |
| 3 | / beyond integers, REAL compared with INTEGER | 7 | 102 | 726 (60.7%) | 40 |
| 4 | alias spelled like a numeric column | 8 | 44 | 770 (64.3%) | 41 |
| 5 | function substr() | 9 | 40 | 810 (67.7%) | 44 |
| 6 | avg() of an expression | 10 | 39 | 849 (70.9%) | 45 |
| 7 | function group_concat() | 11 | 39 | 888 (74.2%) | 47 |
| 8 | CASE, function coalesce(), sum() of an expression | 14 | 102 | 990 (82.7%) | 52 |
| 9 | CAST | 15 | 20 | 1010 (84.4%) | 53 |
| 10 | function json_extract() | 16 | 20 | 1030 (86.0%) | 54 |
| 11 | LIKE, function lower() | 18 | 40 | 1070 (89.4%) | 56 |
| 12 | min() / max() of several values | 19 | 18 | 1088 (90.9%) | 56 |
| 13 | % operator | 20 | 15 | 1103 (92.1%) | 57 |
| 14 | function strftime() | 21 | 15 | 1118 (93.4%) | 57 |
| 15 | function date(), function julianday() | 23 | 30 | 1148 (95.9%) | 58 |
| 16 | function printf(), || with a REAL | 25 | 20 | 1168 (97.6%) | 59 |
| 17 | function json_each() | 26 | 9 | 1177 (98.3%) | 60 |
| 18 | function nullif() | 27 | 7 | 1184 (98.9%) | 60 |
| 19 | bare value used as a condition, function json_type(), function json_valid() | 30 | 11 | 1195 (99.8%) | 60 |
| 20 | VALUES | 31 | 1 | 1196 (99.9%) | 60 |
| 21 | function string_agg() | 32 | 1 | 1197 (100.0%) | 60 |

### Rules lifted one group at a time, heavy statements (greedy: most statements per rule added)

| step | rules added | rules lifted in all | statements gained | allowed | tasks with at least one allowed |
|---|---:|---:|---:|---:|---:|
| 1 | comparison of an operand with unknown type, function round(), window functions | 3 | 190 | 426 (48.6%) | 25 |
| 2 | REAL compared with INTEGER | 4 | 49 | 475 (54.2%) | 28 |
| 3 | function substr() | 5 | 40 | 515 (58.7%) | 31 |
| 4 | UNION / INTERSECT | 6 | 38 | 553 (63.1%) | 33 |
| 5 | / beyond integers, WITH (CTE) | 8 | 61 | 614 (70.0%) | 35 |
| 6 | alias spelled like a numeric column, avg() of an expression | 10 | 63 | 677 (77.2%) | 36 |
| 7 | function group_concat() | 11 | 39 | 716 (81.6%) | 38 |
| 8 | CASE, function coalesce(), sum() of an expression | 14 | 100 | 816 (93.0%) | 42 |
| 9 | % operator | 15 | 14 | 830 (94.6%) | 43 |
| 10 | CAST, function date(), function julianday() | 18 | 31 | 861 (98.2%) | 44 |
| 11 | function strftime() | 19 | 15 | 876 (99.9%) | 44 |
| 12 | function string_agg() | 20 | 1 | 877 (100.0%) | 44 |

### Rules whose counts differ between the two layouts

| rule | fail it, own tables | fail it, 12 tables | alone, own tables | alone, 12 tables |
|---|---:|---:|---:|---:|
| comparison of an operand with unknown type | 374 | 442 | 21 | 124 |
| function round() | 231 | 231 | 40 | 20 |
| alias spelled like a numeric column | 128 | 128 | 33 | 32 |
| REAL compared with INTEGER | 147 | 110 | 0 | 0 |
| / beyond integers | 71 | 94 | 0 | 0 |
| % operator | 15 | 15 | 2 | 0 |

### Constructs and functions in the refused statements

| construct | refused statements that use it | of those heavy | tasks |
|---|---:|---:|---:|
| OVER (window) | 249 | 229 | 14 |
| count() | 231 | 195 | 14 |
| round() | 231 | 197 | 12 |
| avg() | 157 | 157 | 8 |
| WITH | 143 | 83 | 13 |
| row_number() | 140 | 140 | 9 |
| sum() | 126 | 126 | 7 |
| UNION | 98 | 39 | 6 |
| `/` | 94 | 74 | 5 |
| CASE | 71 | 69 | 6 |
| max() | 61 | 43 | 7 |
| min() | 61 | 23 | 4 |
| lag() | 59 | 39 | 3 |
| CAST | 46 | 26 | 3 |
| any date function | 45 | 45 | 5 |
| LIKE | 40 | 0 | 2 |
| substr() | 40 | 40 | 3 |
| group_concat() | 39 | 39 | 2 |
| coalesce() | 38 | 38 | 5 |
| date() | 30 | 30 | 3 |
| lower() | 28 | 0 | 2 |
| json_each() | 20 | 0 | 1 |
| json_extract() | 20 | 0 | 1 |
| julianday() | 20 | 20 | 1 |
| printf() | 20 | 0 | 1 |
| `\|\|` | 19 | 0 | 1 |
| rank() | 17 | 17 | 2 |
| INTERSECT | 15 | 0 | 1 |
| `%` | 15 | 15 | 1 |
| strftime() | 15 | 15 | 2 |
| json_valid() | 11 | 0 | 1 |
| nullif() | 7 | 0 | 1 |
| json_type() | 5 | 0 | 1 |
| EXISTS | 3 | 3 | 2 |
| string_agg() | 1 | 1 | 1 |
