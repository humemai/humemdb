humemdb-exact-sum-cost (humemai/humemdb#678), commit @COMMIT@

Question: what do the exact aggregates of HumemDB cost against DuckDB's own? The router asks the copy for `humemdb_sum_real(x)`, `humemdb_avg_real(x)` and `humemdb_avg_int(x)` where SQLite's `sum` of a REAL column and `avg` of a REAL or INTEGER column are meant. They return SQLite's bits or raise (and SQLite answers). The claim measures, over 10M rows with 1% NULL, whole table and 1,000 groups, at 1 and 4 threads, 7 timed repeats after one run for the first answer:
  REAL sum:  `sum(x)`, `fsum(x)`, `humemdb_sum_real(x)`
  REAL avg:  `avg(x)`, `fsum(x) / count(x)`, `humemdb_avg_real(x)`
  INTEGER avg: `avg(k)`, the CASE form with the guard that #705 introduced, `humemdb_avg_int(k)`
and first checks on 1,000,000 rows that the exact functions give SQLite's bits (the plain forms are printed beside them). The program is the example `exact_sum_cost` of the crate, built from COMMIT inside HumemDB's own DuckDB (the functions live there), so DuckDB's own forms are measured in the same build. A cell where the exact function raised is marked `raised` and its time is the time until the error.

One claim: `exact-sum-10m-r1` (r2 and r3 only if the median of a form differs between runs by more than 5%). Resources: 4 CPUs, 4 GiB memory, 8 GiB disk (the build; the table is in memory), about 0.3 hours with the build. Needs git, cargo and network to GitHub. Not for the laptop.

Reading rule, fixed before the run: the cost is acceptable when `humemdb_sum_real` takes at most 2 times the median time of `sum` and `humemdb_avg_real` at most 2 times that of `avg`, in every cell (shape and thread count). Above that, the function is kept for correctness anyway (SQLite's meaning wins) and the ratio is reported as a finding.

Output: $OUT/exact-sum-10m.jsonl (versions, check, one `time` line per cell and form with all timings in ns). Run it with `OUT=exact-sum-10m-r1 bash ./run_ab.sh`.
