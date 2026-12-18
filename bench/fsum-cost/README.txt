humemdb-fsum-cost (humemai/humemdb#678), commit @COMMIT@

Question: what does `fsum` cost against `sum` in DuckDB? The router asks the copy for `nullif(fsum(x), 'NaN'::DOUBLE)` where SQLite's `sum(x)` is meant (and `(nullif(fsum(x), 'NaN'::DOUBLE) / count(x))` for `avg`), because plain `sum` does not give SQLite's bits. The claim measures both over 10M REAL rows with magnitudes from 1e-6 to 1e6, 1% NULL, whole table and 1,000 groups, at 1 and 4 threads, 7 timed repeats after one warm-up, and first checks on 1,000,000 rows that the router forms give SQLite's bits (the plain forms are printed beside them).

One claim: `fsum-10m-r1` (r2 and r3 only if the median of a form differs between runs by more than 5%). Resources: 4 CPUs, 3 GiB memory, 1 GiB disk (none is written: the table is in memory), about 0.05 hours. DuckDB 2.0.1 from PyPI through uv (DUCKDB_PIN), the version of the crate that HumemDB bundles. Not for the laptop.

Reading rule, fixed before the run: the cost is acceptable when `router_sum` and `router_avg` take at most 1.25 times the median time of `sum` and `avg` in every cell (shape and thread count). Above that, the rewrite is kept for correctness anyway (SQLite's meaning wins) and the cost is reported as a finding with the ratio.

Output: $OUT/fsum-10m.jsonl (versions, data, check, one `time` line per cell and form with all timings in ns). Run it with `OUT=fsum-10m-r1 bash ./run_ab.sh`.
