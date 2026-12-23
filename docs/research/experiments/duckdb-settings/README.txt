humemdb-duckdb-settings-839 (humemai/humemdb#839), commit @COMMIT@

Question: HumemDB runs inside an agent's program, so DuckDB should not take the whole machine. Are `threads = min(4, cores)`, a memory limit of a quarter of what DuckDB sees by default, and `async_threads = 4` good enough while the copy is built and caught up, and what do they cost against DuckDB's defaults?

Table: `memory`, ten columns of integers, reals, and text with NULLs, one secondary index, 1M and 10M rows.
Arms: `default` (nothing set) and `proposed`. Each arm is one process on its own copy of the base database:
  idle window (5 s); first build; catch-up after 1,000, 100,000, and 1,000,000 changed rows (4/5 scattered updates, 1/5 appends);
  five grouping queries (4 times each on DuckDB, once on SQLite, once through the automatic choice).
Build and catch-up run on HumemDB's background thread while one thread updates one row every 5 ms and another reads one row by key every 1 ms (closed loops, so a stall is one long sample: read `max` with `n`).
At 1M rows the 1,000,000-row step is above HumemDB's rebuild threshold (about 125,000 changes), so it is a rebuild, not a catch-up; the `copy` column says which happened.
The settings reach DuckDB through two test-only hooks of the cargo feature `failpoints` (which is not in a published build).
Tight labels run the two arms in a systemd user scope with MemoryMax 2 GB and 1 GB and no swap. An arm that is killed or times out is a result.

Labels, in order: build; smoke; 1m-r1, 1m-r2, 1m-r3; 10m-r1, 10m-r2, 10m-r3; tight-1m-r1 to r3; tight-10m-r1 to r3; summary. Odd rounds run `default` first, even rounds `proposed` first.

Claims (the time figures are estimates, see below):
  build       cpu 4, 16 GB (DuckDB builds have run out of 8 GB), 30 GB disk in the work folder, about 0.5 h
  smoke       cpu 4,  4 GB, about 0.03 h
  1m-r*       cpu 4, 16 GB, about 0.05 h each
  10m-r*      cpu 4, 16 GB, about 0.15 h each
  tight-1m-r* cpu 4,  4 GB (the scope is outside the job's cap, so the host also needs 2 GB free), about 0.1 h each
  tight-10m-r* cpu 4, 4 GB (same), about 0.3 h each
  summary     cpu 1,  1 GB
Use the SAME memory claim for every 1m and 10m label: DuckDB's default limit is 80% of the job's cgroup limit, so the claim is the "machine" of the `default` arm, and `proposed` takes a quarter of it.
With a 4-core CPU quota DuckDB itself already starts 4 threads, so the two arms then differ only in memory and `async_threads`. To measure the thread cap, claim more cores (for example 16) for one more set of 10m rounds in a second copy of the kit.
Time estimates come from HumemDB's own cost constants (worth.rs, timed on EX63: build 0.6 s at 1M and 5.6 s at 10M rows) plus SQLite's about 450 ns per row for the changes and the SQLite side of the queries. They were not timed with this kit.

Needs: Linux with cgroup v2, `systemd-run --user`, git, cargo, uv, network to GitHub. No sudo, no pinned cores.
Environment: KIT_WORK (work folder, default ~/humem-drill/duckdb-settings-839).
Run: `OUT=<label> bash ./run_ab.sh`. Results: results/<label>/{result.jsonl, console.txt, env.txt}; results/summary/table.md.
