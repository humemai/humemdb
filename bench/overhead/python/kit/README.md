# Kit: the speed test on a bench host (#945)

One run of every operation of `../audit.py` at `--scale full` on one host, against the standard library `sqlite3` (and, for the rows that need `vector_distance`, the SQL on the SQLite inside HumemDB) in the same process. The result is one table sorted by ratio, with every action above 3 times plain SQLite marked. With two commits the same run also compares before and after.

## Make the kit

```
bash make_kit.sh <40-hex commit> <target folder>
bash make_kit.sh <40-hex commit A> <40-hex commit B> <target folder>
```

Both wheels run every operation, and one that fails ends the attempt, so A cannot be older than the actions: 0.5.2 is the oldest release checked. A `(bundled)` row has no verdict, since its plain side runs on each wheel's own SQLite.

Writes `run_ab.sh`, `summary.py`, the `audit.py` of the (last) commit, `config.env` (the commits and the operations) and `SHA256SUMS`. `run_ab.sh` refuses to start when a file differs from the sums, and every label needs a fresh results folder.

## Labels

Started by the Worker as `OUT=<label> bash ./run_ab.sh` in the kit folder; output goes to `results/<label>/`.

| label | timed | what |
|---|---|---|
| `build` | no | fetches the commits from GitHub, builds their wheels with `uvx maturin==1.16.0` (toolchain from each commit's `rust-toolchain.toml`), writes `build-info.txt` with commits, wheel sha256 and compiler |
| `smoke` | no | the pass at scale smoke (with two commits A, B, B, A); fails on an error, an answer that differs, or no rows; a setup check, never a result |
| `audit-r1`, `audit-r2`, `audit-r3` | yes | the pass at full scale, one process per operation and wheel (with two commits in the order A, B, B, A), in `results/<label>/<op>-<pos>-<arm>/`. Refuses without `HUMEMOPS_RUN_SAMPLES`; the throttled time of the allowed cpus is read at the start and the end, and an attempt in which one counter grew by more than `HUMEMOPS_THROTTLE_MAX_PCT` percent of the wall time (default 1) is marked `INVALID.txt` (exit 3, to be redone in a new kit folder) |
| `summary` | no | `summary.py` over the three runs: `results/summary/summary.md` |

The database files are in a folder of their own under `/dev/shm`, removed when the label ends (`AUDIT_DATA` names another, which stays), so the `strict` commit rows cost no disk sync on either side and say nothing about one. Their memory counts against the claim.

`build` and `audit-rN` must run on the same host (the wheels stay in `work/`). The three audit labels run one after another, never beside each other. The kit asks for no particular cpus: the claim gives a core type and a number of cores.

## Reading the summary

Per operation and size: the median and the value the slowest 5% start at, for both sides, and the ratio of the medians, each the median over the runs. With two commits, B/A is called `lower` or `higher` only when `|B/A - 1|` is larger than how far two passes of the same wheel differ in one run, every run is on the same side of 1, and the spread over the runs is smaller than the change; otherwise it is `unreadable`. There are no pass or fail bars: this is a measurement.

`KIT_DRYRUN=1` skips the Worker-only check (run samples) for a setup check on another host; its numbers are never a result. `BUILD_WRAP` replaces the default `nice -n 10` in front of the builds (on the laptop: `flock ~/build-scratch/cargo.lock systemd-run --user --scope -q -p MemoryMax=6G nice -n 10`).
