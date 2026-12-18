humemdb-avg-int-cost (humemai/humemdb#678), commit @COMMIT@

Question: what does the exact `avg` of an INTEGER column cost against DuckDB's own `avg`? The router asks the copy for `(CASE WHEN <guard> THEN CAST(CAST(sum(x) AS BIGINT) AS DOUBLE) / count(x) ELSE error(...) END)` where SQLite's `avg(x)` of an INTEGER column is meant, because DuckDB's `avg` adds integers as doubles and differs from SQLite's in the last digit once the values pass 2^53. The guard (`count`, `min` and `max` in 128 bits) raises, so that SQLite answers, when a partial sum could pass 64 bits. The claim measures `sum`, `avg`, the guard alone and the router form over 10M INTEGER rows with values from -5e8 to 5e8, 1% NULL, whole table and 1,000 groups, at 1 and 4 threads, 7 timed repeats after one warm-up, and first checks on 1,000,000 rows that the router form gives SQLite's bits (plain `avg` is printed beside it).

One claim: `avg-int-10m-r1` (r2 and r3 only if the median of a form differs between runs by more than 5%). Resources: 4 CPUs, 3 GiB memory, 1 GiB disk (none is written: the table is in memory), about 0.05 hours. DuckDB 2.0.1 from PyPI through uv (DUCKDB_PIN), the version of the crate that HumemDB bundles. Not for the laptop.

Reading rule, fixed before the run: the cost is acceptable when `router_avg` takes at most 2 times the median time of `avg` in every cell (shape and thread count). Above that, the form is kept for correctness anyway (SQLite's meaning wins) and the cost is reported as a finding with the ratio.

Output: $OUT/avg-int-10m.jsonl (versions, data, check, one `time` line per cell and form with all timings in ns). Run it with `OUT=avg-int-10m-r1 bash ./run_ab.sh`.
