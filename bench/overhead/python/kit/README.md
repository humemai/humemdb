# Kit: rerun of the Python overhead audit (#575)

Question: did `cypher_unwind_create_10k` and `cypher_create_node_in_txn` come down (they were 20.5 and 20.8 times the same SQL in the committed run, `results/audit-20261215-r2`) after #589 and #599? The kit builds the abi3 wheel from a pinned main commit and runs `../audit.py` of that commit three times on two P cores of EX63, then regenerates the table by script.

The audit runs the operations `cypher` and `cypher2` (every Cypher write row of the #575 table) at `--scale full`; the baseline is the stdlib `sqlite3` of uv's CPython 3.14, as in `../README.md`. Other operations (reads, vectors, full text) are not rerun here.

## Make the kit

```
bash make_kit.sh <40-hex commit> <target folder>
```

Writes `run_ab.sh`, `summary.py`, the `audit.py` of that commit, the committed run as `prior-r2.jsonl`, `config.env` (the pin) and `SHA256SUMS`. `run_ab.sh` refuses to start when a file differs from the sums, and every label needs a fresh results folder.

## Labels

Started by the Worker as `OUT=<label> bash ./run_ab.sh` in the kit folder; output goes to `results/<label>/`.

| label | timed | what |
|---|---|---|
| `build` | no | fetches the commit from GitHub, builds the wheel with `uvx maturin==1.16.0` (toolchain from the commit's `rust-toolchain.toml`), writes `build-info.txt` with the wheel sha256 |
| `smoke` | no | the audit at scale smoke, asserts rows were written for both focus operations; a setup check, never a result |
| `audit-r1`, `audit-r2`, `audit-r3` | yes | the audit at full scale; refuses without `HUMEMOPS_RUN_SAMPLES` and unless the process is confined to the cpus of `config.env` (`0-1`); the throttle counters of those cpus are read at the start and the end, and any growth marks the attempt `INVALID.txt` (exit 3, to be redone in a new kit folder) |
| `summary` | no | `summary.py` over the three runs: `results/summary/summary.md` with medians, ratios per run, run-to-run spread and the change against #575 |

`build` and `audit-rN` must run on the same host (the wheel stays in `work/`). The three audit labels run one after another, never beside each other.

`KIT_DRYRUN=1` skips the Worker-only checks (cpus, run samples) for a setup check on another host; its numbers are never a result. `BUILD_WRAP` replaces the default `nice -n 10` in front of the build (on the laptop: `flock ~/build-scratch/cargo.lock systemd-run --user --scope -q -p MemoryMax=6G nice -n 10`).
