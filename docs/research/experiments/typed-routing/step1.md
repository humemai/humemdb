# Step 1: the typed verdict in the crate

`crates/humemdb/src/routing/` holds the parser, scopes, types, walk, and rules, built by tests only.
`compare.rs` gives today's verdict (`meaning_kept`) and the typed one over the same texts. Nothing is
run on DuckDB here: a statement that only the typed side allows is not proven safe.

| texts | compared | only the typed side allows | only today allows |
|---|---:|---:|---:|
| `sql-extras` | 1,197 | 109 | 0 |
| `differential.rs` | 524 | 14 | 5 |
| `routing.rs` | 114 | 8 | 2 |
| the traps of `harness/traps.sql` | more than 50 | 0 | 0 |

Counts include repeats.

## Only the typed side allows: today's reason

| reason | statements |
|---|---:|
| a comparison compares a number with something that may be text, which SQLite and DuckDB do differently | 56 |
| `id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines | 34 |
| IN of a subquery compares a number with something that may be text, which SQLite and DuckDB do differently | 20 |
| `sensor_id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines | 6 |
| `w` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines | 6 |
| `value` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines | 2 |
| `score` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines | 2 |
| `r` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines | 2 |
| a REAL written as text has another form in DuckDB | 1 |
| a REAL column or value beside an INTEGER is compared exactly in SQLite and as DOUBLE in DuckDB | 1 |
| `i` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines | 1 |

## Only today allows: the typed side's reason

| reason | statements |
|---|---:|
| a REAL or unknown value written as text | 5 |
| `avg` of anything but one INTEGER or REAL column | 1 |
| `max` of an unknown value or a BLOB | 1 |

## One statement for each reason that only today allows

a REAL or unknown value written as text (`routing.rs`):

```sql
SELECT grp, ? || 'x' FROM big GROUP BY grp ORDER BY grp
```

`avg` of anything but one INTEGER or REAL column (`routing.rs`):

```sql
SELECT avg(w) FROM v
```

`max` of an unknown value or a BLOB (`differential.rs`):

```sql
SELECT max(other) FROM renamed
```

## Open before the typed verdict replaces today's

- `sum` and `avg` over a computed column of a subquery (`SELECT sum(x) FROM (SELECT i * 1000 AS x FROM e) q`)
  passes the typed verdict, but `exact_form` cannot rewrite it, so the copy would use DuckDB's own sum.
  It closes when the work of `exact_form` moves into the rules.
- A CTE that names a later CTE of the same `WITH` is typed from a table of that name. `WITH` is still
  refused by the token rules; all names have to be bound before any body is walked.
- Both sides compare verdicts only. Each newly allowed class needs a DuckDB answer test first.

## How to repeat it

`compare.rs` was removed in step 2; it is in the tree up to commit `9901fb11` of that pull request.

```sh
W=/some/scratch/dir
(cd types && uv run --no-project python statements.py $W)
HUMEMDB_TYPED_WORK=$W cargo test -p humemdb --features analytics --lib routing::compare -- --nocapture
```

The run writes `$W/differences.txt`, one line for each difference.
