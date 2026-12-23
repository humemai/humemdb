The timing of the two plans of a filtered vector search (humemai/humemdb#160), kit humemdb-filtered-timing. Harness commit: @COMMIT@ (also in COMMIT); src/ is `git archive @COMMIT@ Cargo.toml Cargo.lock rust-toolchain.toml crates bench`.
The test (src/crates/humemdb/tests/filtered_vector_timing.rs), the rules (src/bench/filtered-vector-timing/README.md, with Amendment 1) and the summary script are public in the repository and were written before the timed run.

LABELS, in this order, one after the other: build, smoke, crossover, summary. `bash ./run_ab.sh LABEL` (the Worker gives the label as OUT).
Only crossover is timed. Claim it with core_type performance, never chosen cores. It uses one core. A smoke is not a result.
crossover exits 1 when the summary says INVALID (rule 1 or 3): the run is then repeated, not averaged.
