# Kit: same-host before/after of the Python overhead audit (#575)

Question: did `cypher_unwind_create_10k` and `cypher_create_node_in_txn` come down (20.5 and 20.8 times the same SQL in the committed laptop run, `results/audit-20261215-r2`) after #584, #589 and #599? The kit builds two abi3 wheels, A = the 0.3.0 commit the #575 table used (`fdecb92`) and B = a current main commit, and measures both on the same host in the same run, so every ratio is a same-run ratio and the change is B/A.

The audit runs the operations `cypher` and `cypher2` (every Cypher write row of the #575 table) at `--scale full` with the `audit.py` of B for both wheels; the baseline is the stdlib `sqlite3` of uv's CPython 3.14, as in `../README.md`, inside the same process as the wheel it is compared with. Other operations (reads, vectors, full text) are not rerun.

## Make the kit

```
bash make_kit.sh <40-hex commit A> <40-hex commit B> <target folder>
```

Writes `run_ab.sh`, `summary.py`, the `audit.py` of B, the committed run as `prior-r2.jsonl`, `config.env` (the pins) and `SHA256SUMS`. `run_ab.sh` refuses to start when a file differs from the sums, and every label needs a fresh results folder.

## Labels

Started by the Worker as `OUT=<label> bash ./run_ab.sh` in the kit folder; output goes to `results/<label>/`.

| label | timed | what |
|---|---|---|
| `build` | no | fetches both commits from GitHub, builds both wheels with `uvx maturin==1.16.0` (toolchain from each commit's `rust-toolchain.toml`), writes `build-info.txt` with commits, wheel sha256 and compiler |
| `smoke` | no | the ABBA pass at scale smoke with both wheels; asserts rows were written by every process and both focus operations under both wheels; a setup check, never a result |
| `audit-r1`, `audit-r2`, `audit-r3` | yes | the ABBA pass at full scale. Per operation four processes in the order A, B, B, A (`results/<label>/<op>-<pos>-<arm>/`). Refuses without `HUMEMOPS_RUN_SAMPLES` and unless the process is confined to the cpus of `config.env` (`0-1`, or `K_CPUS=6-7 bash make_kit.sh ...` for another pair); the throttled time of those cpus is read at the start and the end, and an attempt in which one counter grew by more than `HUMEMOPS_THROTTLE_MAX_PCT` percent of the wall time (default 1) is marked `INVALID.txt` (exit 3, to be redone in a new kit folder) |
| `summary` | no | `summary.py` over the three runs: `results/summary/summary.md` |

`build` and `audit-rN` must run on the same host (the wheels stay in `work/`). The three audit labels run one after another, never beside each other.

## Reading the summary

Per operation and size: the ratio under A and under B (medians over the runs; the two halves of an arm averaged inside a run), B/A per run, the median B/A, its spread over the three runs, and the A/A half spread: how far the two halves of the same wheel (positions 1 and 4 for A, 2 and 3 for B) differ from each other in one run, the largest over runs and arms. That is the noise of the host over one ABBA pass.

A change is called readable only when all three hold: `|B/A - 1|` is larger than the A/A half spread, every run's B/A is on the same side of 1, and the spread of B/A over the runs is smaller than `|B/A - 1|`. Otherwise the verdict is "unreadable" and nothing is claimed for that row (a change inside what one wheel does against itself is noise). There are no pass or fail bars: this is a measurement. The committed laptop figures of #575 sit in a side column labelled other host, not compared.

`KIT_DRYRUN=1` skips the Worker-only checks (cpus, run samples) for a setup check on another host; its numbers are never a result. `BUILD_WRAP` replaces the default `nice -n 10` in front of the builds (on the laptop: `flock ~/build-scratch/cargo.lock systemd-run --user --scope -q -p MemoryMax=6G nice -n 10`).
